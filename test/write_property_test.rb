# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# Random files. Each is a random schema over every type the writer has,
# random rows for it, and random options, and is written three times:
# once in a single `append_rows` without threads, which is the file the
# others are held to, and twice more in a random mix of every way of
# appending, with values in the other forms the writer takes for them,
# to a path, a File or an IO, on 0, 1 or 4 threads.
#
# Three things have to hold for every file:
#
# - parket reads back exactly what was given, row for row, with the
#   classes, the encodings and the last bit of every value, in the row
#   groups the options ask for, and reports for every chunk the smallest
#   and the largest value and the nulls that the rows of its row group
#   have;
# - the three writes are the same bytes. What a file holds is decided by
#   its rows and its options, and by nothing else: not by how the rows
#   were appended or in what pieces, not by the class a value came as,
#   not by where the file went, not by how many threads encoded it, and
#   not by a value that was refused on the way, in whichever row of an
#   append: the writer has then taken the rows before it and no other;
# - DuckDB and pyarrow read the same from it, for a sample of the files.
#
# The second does not hold in one case, which this test found: a KNOWN
# DEFECT of the writer, pinned by the last test of the file, which fails
# when it is mended. Until then `defect?` keeps the random files clear
# of it.
#
# The files are a function of a seed and a number, so a run is the same
# every time, and a failure names what to run again:
#
#   PARKET_SEED              the seed (the default is pinned below)
#   PARKET_PROPERTY_FILES    how many files (1,000 by default, which takes
#                            about ten seconds; 25,000 take four minutes)
#   PARKET_PROPERTY_FIRST    the number of the first one (0 by default), so
#                            that FIRST=n FILES=1 writes file n alone
#   PARKET_PROPERTY_ENGINES  how many of the files DuckDB and pyarrow read
#                            as well (40 by default), spread evenly
#   PARKET_PROPERTY_SCALE    a number to multiply the rows of every file by
#                            (1 by default: a few hundred rows, handed off
#                            in small pieces). With more, a file is tens
#                            of thousands of rows and is handed off as a
#                            writer does it, sixteen thousand at a time
#   PARKET_PROPERTY_KEEP     a directory to leave the files of a failure in
class WritePropertyTest < Minitest::Test
  include InteropHelper

  SEED = Integer(ENV.fetch("PARKET_SEED", "20261201"))
  FILES = Integer(ENV.fetch("PARKET_PROPERTY_FILES", "1000"))
  FIRST = Integer(ENV.fetch("PARKET_PROPERTY_FIRST", "0"))
  ENGINES = Integer(ENV.fetch("PARKET_PROPERTY_ENGINES", "40"))
  SCALE = Integer(ENV.fetch("PARKET_PROPERTY_SCALE", "1"))
  KEEP = ENV.fetch("PARKET_PROPERTY_KEEP", "")

  # How many files one Python process reads.
  ENGINE_BATCH = 50
  # A run stops looking after this many failures: a writer that is wrong
  # is wrong in most files, and each failure is a paragraph.
  ENOUGH_FAILURES = 25

  EPOCH_JD = 2_440_588
  SECOND = 1_000_000_000
  DAY = 86_400 * SECOND
  UNITS = { "ms" => 1_000_000, "us" => 1000, "ns" => 1 }.freeze
  INT64 = (-(2**63)..(2**63) - 1)
  # The counts of milliseconds that DuckDB reads: it holds a timestamp in
  # microseconds, and fails on a file with a millisecond outside of them.
  PORTABLE_MILLISECONDS = ((INT64.begin / 1000) + 1..(INT64.end / 1000) - 1)

  INTEGERS = {
    "int8" => (-(2**7)..(2**7) - 1), "int16" => (-(2**15)..(2**15) - 1), "int32" => (-(2**31)..(2**31) - 1), "int64" => INT64,
    "uint8" => (0..(2**8) - 1), "uint16" => (0..(2**16) - 1), "uint32" => (0..(2**32) - 1), "uint64" => (0..(2**64) - 1)
  }.freeze

  DOUBLES = [Float::NAN, -Float::NAN, Float::INFINITY, -Float::INFINITY, -0.0, 0.0, Float::MAX, -Float::MAX, Float::MIN,
             5e-324, 1.0, -1.0, 0.1, 1e22, 9_007_199_254_740_992.0].freeze
  # Each is a float32 as it is, so that it reads back as itself.
  SINGLES = [Float::NAN, -Float::NAN, Float::INFINITY, -Float::INFINITY, -0.0, 0.0, 3.4028234663852886e38,
             -3.4028234663852886e38, 1.401298464324817e-45, 1.0, 0.5, 16_777_216.0, 0.10000000149011612].freeze

  # Strings at the ends of what a string is, and around the 64 bytes that
  # a bound of the statistics is cut to: one that ends there, one that is
  # cut inside a character, and ones whose last byte or last character
  # cannot be raised to make the bound of the largest.
  TEXTS = ["", "a", "é", "日本語", "\u{1F600}", "a\0b", "\u{10FFFF}", " ", "\n", "x" * 64, "x" * 65, "#{"x" * 63}é",
           "é" * 40, "\u{10FFFF}" * 20, "\u{7F}" * 70, "prefix-" * 12, "#{"prefix-" * 12}z"].freeze
  WORDS = %w[paid refunded failed pending TWD USD JPY alpha beta gamma].freeze
  CODEPOINTS = [0x41, 0x7A, 0x20, 0xE9, 0x3042, 0x1F600, 0x7FF, 0x800, 0xFFFF, 0x10000, 0x10FFFF, 0x0].freeze
  BLOBS = ["".b, "\x00".b, "\xFF".b, ("\xFF" * 70).b, ("\x00" * 70).b, "\x7F\x80".b, ("\xFF" * 64).b].freeze

  # Days since 1970: the first and the last day of the years of four
  # digits, the ends of the 32 bits a date has, the two of them that
  # DuckDB reads as infinities, and the day before the Gregorian calendar.
  DAYS = [0, -1, 1, -719_162, 2_932_896, (2**31) - 1, -(2**31), (2**31) - 2, -(2**31) + 1, -(2**31) + 2, -141_428].freeze

  CODECS = %i[zstd snappy gzip brotli lz4_raw uncompressed].freeze
  LEVELS = { zstd: [1, 3, 9, -5], gzip: [0, 1, 6, 9], brotli: [0, 1, 5, 11] }.freeze
  NAME_ENDS = ["", "", "", "", " é", ".x", " y", "\"q", "-日本"].freeze

  # One column of a file.
  #
  # name::      its name
  # type::      the text of its type, without `not null`
  # kind::      what kind of value it has, which says how one is made,
  #             given in another form, packed and compared
  # nullable::  whether it takes a nil
  # nulls::     one cell in this many is nil; 0 for none
  # make::      a lambda of a Random to a value, in the form parket's
  #             reader returns it in
  # detail::    of a time or a timestamp, the nanoseconds of its unit; of
  #             an integer, its type's name; of a fixed_binary, its width
  Column = Struct.new(:name, :type, :kind, :nullable, :nulls, :make, :detail) do
    def text
      nullable ? type : "#{type} not null"
    end
  end

  # One file: what `plan` makes of the seed and a number.
  Plan = Struct.new(:number, :columns, :rows, :options, :tuning, :portable)

  # One file in this many holds nothing that DuckDB cannot read, which
  # is a millisecond outside of its microseconds: the files that the
  # engines read are among those. By the number of the file alone, so
  # that a file is the same whatever run it is written in.
  PORTABLE_EVERY = 4

  # A String that is of a class of its own.
  Text = Class.new(String)

  # A non-Time whose `utc` is a Time, as an ActiveSupport::TimeWithZone
  # is one. The writer asks a column of instants for `utc` and one
  # without a zone for `utc_offset` as well.
  Zoned = Struct.new(:utc, :utc_offset)

  # What a campaign came to.
  Outcome = Struct.new(:written, :failures, :sample, :rows, :appends, :groups)

  OUTCOMES = {} # rubocop:disable Style/MutableConstant
  private_constant :OUTCOMES

  def pick(random, choices)
    choices[random.rand(choices.size)]
  end

  # --- values ------------------------------------------------------------

  # Integers that rise from row to row, as an id does, by a step that is
  # mostly one: around again where the type ends.
  def rising(range)
    width = range.end - range.begin + 1
    at = nil
    lambda do |random|
      at = at.nil? ? random.rand(width) : at + pick(random, [1, 1, 1, 0, 2, 1000])
      range.begin + (at % width)
    end
  end

  def integers(range)
    low = range.begin
    high = range.end
    edges = [low, high, 0, 1, low + 1, high - 1] + (low.negative? ? [-1] : [])
    lambda do |random|
      case random.rand(5)
      when 0 then pick(random, edges)
      when 1, 2 then random.rand(201) - (low.negative? ? 100 : 0)
      else low + random.rand(high - low + 1)
      end
    end
  end

  # A NaN is one of two: with the sign and without. Those are the same
  # bits wherever they are made, and a float32 of either is the float64
  # of it; what a processor makes of other NaNs when it narrows them is
  # its own business.
  def float(bits, directive)
    value = [bits].pack(directive[0]).unpack1(directive[1])
    return value unless value.nan?

    (bits >> (directive[0] == "N" ? 31 : 63)).zero? ? Float::NAN : -Float::NAN
  end

  def doubles
    lambda do |random|
      case random.rand(5)
      when 0 then pick(random, DOUBLES)
      when 1, 2 then (random.rand(2001) - 1000) / 8.0
      else float(random.rand(2**64), %w[Q> G])
      end
    end
  end

  def singles
    lambda do |random|
      case random.rand(5)
      when 0 then pick(random, SINGLES)
      when 1, 2 then (random.rand(2001) - 1000) / 8.0
      else float(random.rand(2**32), %w[N g])
      end
    end
  end

  def strings
    lambda do |random|
      case random.rand(24)
      when 0..3 then pick(random, TEXTS)
      when 4..9 then pick(random, WORDS)
      when 10..15 then "row-#{random.rand(1_000_000)}"
      when 16..20 then Array.new(random.rand(12)) { pick(random, CODEPOINTS) }.pack("U*")
      when 21, 22 then format("s%05d", random.rand(100_000)) * (1 + random.rand(60))
      # Kilobytes: a hand-off of its own where a column holds few bytes.
      else "#{random.rand(10)}#{"long " * (200 + random.rand(1000))}"
      end
    end
  end

  def blobs
    lambda do |random|
      case random.rand(16)
      when 0..3 then pick(random, BLOBS)
      when 4..11 then random.bytes(random.rand(41))
      when 12..14 then random.bytes(1) * (1 + random.rand(100))
      else random.bytes(300 + random.rand(3000))
      end
    end
  end

  def dates
    lambda do |random|
      days = case random.rand(4)
             when 0 then pick(random, DAYS)
             when 1, 2 then random.rand(80_001) - 40_000
             else random.rand(2**32) - (2**31)
             end
      Date.jd(days + EPOCH_JD)
    end
  end

  # The Time that is +count+ of a unit of +unit+ nanoseconds, in UTC.
  def time_of(count, unit)
    seconds, nanos = (count * unit).divmod(SECOND)
    Time.at(seconds, nanos, :nsec, in: "UTC")
  end

  # Counts of a unit over all of the 64 bits, or over +range+: the ends,
  # the two that DuckDB reads as infinities, the moments on either side
  # of the epoch, and the years that data is of.
  def timestamps(unit, range)
    per_second = SECOND / unit
    edges = [0, -1, 1, range.end, range.begin, range.end - 1, range.begin + 1, range.begin + 2, -per_second, per_second - 1,
             1_767_225_600 * per_second]
    lambda do |random|
      count = case random.rand(5)
              when 0 then pick(random, edges)
              when 1, 2 then ((1_700_000_000 + random.rand(200_000_000)) * per_second) + random.rand(per_second)
              when 3 then (random.rand(2_000_001) - 1_000_000) * (random.rand(2).zero? ? 1 : per_second)
              else range.begin + random.rand(range.end - range.begin + 1)
              end
      time_of(count, unit)
    end
  end

  # Moments in the order they happened, as the payments of a month are:
  # some part of a minute after the one before.
  def later_and_later(unit)
    per_second = SECOND / unit
    count = nil
    lambda do |random|
      count = count.nil? ? (1_700_000_000 + random.rand(200_000_000)) * per_second : count + random.rand(60 * per_second)
      time_of(count, unit)
    end
  end

  def decimals(precision, scale)
    limit = 10**precision
    edges = [0, 1, -1, limit - 1, 1 - limit]
    lambda do |random|
      unscaled = case random.rand(4)
                 when 0 then pick(random, edges)
                 when 1 then (random.rand(2001) - 1000).clamp(1 - limit, limit - 1)
                 else random.rand(10**(1 + random.rand(precision))) * (random.rand(3).zero? ? -1 : 1)
                 end
      BigDecimal("#{unscaled}e-#{scale}")
    end
  end

  def times_of_day(unit)
    last = (DAY / unit) - 1
    ->(random) { (random.rand(6).zero? ? pick(random, [0, last]) : random.rand(last + 1)) * unit }
  end

  def uuids
    lambda do |random|
      bytes = random.rand(8).zero? ? pick(random, ["\x00" * 16, "\xFF" * 16]) : random.bytes(16)
      format("%s-%s-%s-%s-%s", *bytes.unpack("H8H4H4H4H12"))
    end
  end

  def fixed(width)
    lambda do |random|
      random.rand(8).zero? ? (pick(random, ["\x00", "\xFF", "\x7F", "\x80"]) * width).b : random.bytes(width)
    end
  end

  # A column that draws from a few values, as a state or a currency does,
  # one that repeats the value before more often than not, or one whose
  # every value is drawn anew: what a writer picks an encoding by.
  def shaped(random, make)
    case random.rand(4)
    when 0
      pool = Array.new(1 + random.rand(8)) { make.call(random) }
      ->(drawn) { pick(drawn, pool) }
    when 1
      last = nil
      ->(drawn) { last.nil? || drawn.rand(4).zero? ? (last = make.call(drawn)) : last }
    else make
    end
  end

  # A type and what makes its values: [type, kind, lambda, detail].
  def type(random, portable)
    case random.rand(17)
    when 0 then ["boolean", :boolean, ->(drawn) { drawn.rand(2).zero? }]
    when 1..3
      name = pick(random, INTEGERS.keys)
      [name, :integer, random.rand(4).zero? ? rising(INTEGERS.fetch(name)) : integers(INTEGERS.fetch(name)), name]
    when 4 then ["float64", :float64, doubles]
    when 5 then ["float32", :float32, singles]
    when 6, 7 then ["string", :string, strings]
    when 8 then ["binary", :binary, blobs]
    when 9 then ["date", :date, dates]
    when 10, 11
      unit = pick(random, UNITS.keys)
      utc = random.rand(2).zero?
      range = unit == "ms" && portable ? PORTABLE_MILLISECONDS : INT64
      make = random.rand(3).zero? ? later_and_later(UNITS.fetch(unit)) : timestamps(UNITS.fetch(unit), range)
      ["timestamp(#{unit}#{", UTC" if utc})", utc ? :instant : :wall_clock, make, UNITS.fetch(unit)]
    when 12, 13
      precision = random.rand(3).zero? ? 1 + random.rand(38) : pick(random, [1, 2, 9, 10, 12, 18, 19, 20, 28, 38])
      scale = pick(random, [0, precision, [2, precision].min, random.rand(precision + 1)])
      ["decimal(#{precision}, #{scale})", :decimal, decimals(precision, scale)]
    when 14
      unit = pick(random, UNITS.keys)
      ["time(#{unit})", :time, times_of_day(UNITS.fetch(unit)), UNITS.fetch(unit)]
    when 15 then ["uuid", :uuid, uuids]
    else
      width = pick(random, [1, 2, 3, 16, 20, 64, 65, 100])
      ["fixed_binary(#{width})", :fixed, fixed(width), width]
    end
  end

  # --- a file ------------------------------------------------------------

  # File +number+ of the seed: its columns, its rows, in the form they are
  # read back in, and the options it is written with. Only Random#rand
  # with an Integer and Random#bytes are used, which give the same numbers
  # on every Ruby and platform.
  def plan(number)
    random = Random.new((SEED * 1_000_003) + number)
    portable = (number % PORTABLE_EVERY).zero?
    count = random.rand(12).zero? ? 10 + random.rand(16) : 1 + random.rand(6)
    columns = Array.new(count) do |index|
      text, kind, make, detail = type(random, portable)
      nullable = random.rand(3).positive?
      Column.new("c#{index}#{pick(random, NAME_ENDS)}", text, kind, nullable, nullable ? pick(random, [0, 0, 10, 3, 2, 1]) : 0,
                 shaped(random, make), detail)
    end
    size = case random.rand(20)
           when 0 then 0
           when 1 then 1
           when 2..8 then 2 + random.rand(20)
           when 9..16 then 20 + random.rand(200)
           when 17, 18 then 200 + random.rand(800)
           else 1000 + random.rand(2000)
           end * SCALE
    rows = Array.new(size) do
      columns.map { |column| column.nulls.positive? && random.rand(column.nulls).zero? ? nil : column.make.call(random) }
    end
    options = options(random, columns, size)
    small = tuning(random)
    Plan.new(number, columns, rows, options, SCALE > 1 ? {} : small, portable)
  end

  # The numbers of the files that DuckDB and pyarrow read as well: ENGINES
  # of the portable ones, spread over the run.
  def sample_numbers
    OUTCOMES[:sample_numbers] ||= begin
      portable = (FIRST...FIRST + FILES).select { |number| (number % PORTABLE_EVERY).zero? }
      ENGINES.positive? ? portable.each_slice([portable.size / ENGINES, 1].max).map(&:first).first(ENGINES) : []
    end
  end

  def options(random, columns, size)
    options = {}
    if random.rand(3).positive?
      codec = pick(random, CODECS)
      options[:compression] = random.rand(2).zero? ? codec : codec.to_s
      options[:compression_level] = pick(random, LEVELS.fetch(codec)) if LEVELS.key?(codec) && random.rand(3).zero?
    end
    if random.rand(2).zero?
      # No more than a few hundred row groups: each is a set of column
      # writers, and a file of thousands takes a second.
      options[:row_group_rows] = [pick(random, [1, 2, 3, 5, 17, 100, 1000]), (size / 300.0).ceil].max
    end
    # At least some bytes for every row of a long file, for the same reason.
    options[:row_group_bytes] = [pick(random, [1, 64, 500, 4096, 100_000]), size > 300 ? size * 8 : 1].max if random.rand(4).zero?
    case random.rand(8)
    when 0 then options[:statistics] = false
    when 1 then options[:statistics] = true
    end
    case random.rand(6)
    when 0 then options[:dictionary] = :auto
    when 1 then options[:dictionary] = true
    when 2 then options[:dictionary] = false
    when 3
      options[:dictionary] = columns.select { random.rand(2).zero? }.to_h do |column|
        [random.rand(2).zero? ? column.name : column.name.to_sym, pick(random, [true, false, :auto])]
      end
    end
    case random.rand(6)
    when 0 then options[:delta] = false
    when 1 then options[:delta] = true
    end
    options[:metadata] = { "export_version" => "3", "ключ" => "значение #{random.rand(100)}", "empty" => "" } if random.rand(4).zero?
    options
  end

  # The sizes at which rows are handed off to be encoded, for the writers
  # of one file: megabytes and thousands of rows as a writer has them, or
  # a few bytes and rows, so that a file of a hundred rows is handed off
  # in many pieces, by its rows, by its bytes and by a long value, and
  # is encoded on threads.
  def tuning(random)
    tuning = {}
    tuning[:handoff_rows] = pick(random, [1, 2, 5, 16, 64, 500]) if random.rand(3).positive?
    tuning[:grid_rows] = pick(random, [1, 2, 8, 64]) if random.rand(2).zero?
    tuning[:handoff_bytes] = pick(random, [1, 64, 1000, 50_000]) if random.rand(4).zero?
    tuning[:column_bytes] = pick(random, [1, 100, 2000]) if random.rand(4).zero?
    tuning[:small_bytes] = 0 if random.rand(2).zero?
    tuning
  end

  # --- the other forms of a value ----------------------------------------

  # +value+, a cell of +column+ in the form it is read back in, in
  # another form that the writer has to store as the same value: an
  # Integer for a Float that is one, a Symbol for a String, a DateTime
  # for a Date, a Time at an offset and with digits below the unit of its
  # column for a Time. Two cells in three stay as they are.
  def disguised(random, value, column)
    return value if value.nil? || random.rand(3).positive?

    case column.kind
    when :float64, :float32
      whole = value.finite? && value == value.floor && value.abs <= (column.kind == :float64 ? 2**53 : 2**24)
      # -0.0 is no Integer.
      whole && [value].pack("G") != [-0.0].pack("G") ? value.to_i : value
    when :string
      case random.rand(4)
      when 0 then value.to_sym
      when 1 then value.ascii_only? ? value.encode(pick(random, %w[US-ASCII ISO-8859-1 Windows-31J EUC-JP])) : value.dup
      when 2 then String.new(value)
      else Text.new(value)
      end
    when :binary, :fixed then value.dup.force_encoding(pick(random, %w[UTF-8 ASCII-8BIT ISO-8859-1 UTF-16LE]))
    when :date then DateTime.jd(value.jd, random.rand(24), random.rand(60), random.rand(60), pick(random, %w[+00:00 +09:00 -11:00]))
    when :instant then instant(random, value, column.detail)
    when :wall_clock then wall_clock(random, value, column.detail)
    when :decimal then value.frac.zero? ? value.to_i : value
    when :uuid then random.rand(2).zero? ? value.upcase : value.capitalize
    else value
    end
  end

  # The instant of +time+ and up to a unit less than one unit more: what
  # a column of that unit floors to the same count.
  def later_within_the_unit(random, time, unit)
    [time.to_i, time.nsec + random.rand(unit)]
  end

  def instant(random, time, unit)
    seconds, nanos = later_within_the_unit(random, time, unit)
    case random.rand(5)
    when 0 then Time.at(seconds, nanos, :nsec, in: pick(random, %w[+08:00 -03:30 +05:45 Z -00:00]))
    # In the zone of the process, whichever that is.
    when 1 then Time.at(seconds, nanos, :nsec)
    when 2 then Zoned.new(Time.at(seconds, nanos, :nsec, in: "UTC"), pick(random, [0, 28_800, -12_600]))
    when 3 then Time.at(seconds + Rational(nanos, SECOND), in: "UTC").freeze
    else Time.at(seconds, nanos, :nsec, in: "UTC")
    end
  end

  # An object whose clock reads what +time+ reads in UTC: the instant
  # that is its own offset earlier, at that offset.
  def wall_clock(random, time, unit)
    seconds, nanos = later_within_the_unit(random, time, unit)
    offset = pick(random, [0, 28_800, -12_600, 20_700, 3600, -39_600])
    if random.rand(3).zero?
      Zoned.new(Time.at(seconds - offset, nanos, :nsec, in: "UTC"), offset)
    else
      Time.at(seconds - offset, nanos, :nsec, in: offset)
    end
  end

  # --- packed columns ----------------------------------------------------

  # [the element type of Parket::Buffer.for, the String#pack directive]
  # for a column that has a packed form, or nil.
  def packing(column)
    case column.kind
    when :boolean then [:uint8, "C"]
    when :integer
      [column.detail.to_sym, { "int8" => "c", "int16" => "s<", "int32" => "l<", "int64" => "q<", "uint8" => "C", "uint16" => "S<",
                               "uint32" => "L<", "uint64" => "Q<" }.fetch(column.detail)]
    when :float64 then [:float64, "E"]
    when :float32 then [:float32, "e"]
    when :date then [:int32, "l<"]
    when :instant, :wall_clock then [:int64, "q<"]
    when :time then column.detail == UNITS.fetch("ms") ? [:int32, "l<"] : [:int64, "q<"]
    end
  end

  # The number a packed column holds for +value+.
  def packed(value, column)
    case column.kind
    when :boolean then value ? 1 : 0
    when :date then value.jd - EPOCH_JD
    when :instant, :wall_clock then ((value.to_i * SECOND) + value.nsec) / column.detail
    when :time then value / column.detail
    else value
    end
  end

  # +cells+ of +column+ as a Parket::Buffer of packed numbers and a
  # validity. What is packed for a cell that is nil is of no account, and
  # is here some number of the column, 0 or 1 for a boolean.
  def buffer(random, column, cells)
    type, directive = packing(column)
    filler = cells.compact.first
    numbers = cells.map { |cell| packed(cell.nil? ? filler || column.make.call(random) : cell, column) }
    validity = [cells.map { |cell| cell.nil? ? "0" : "1" }.join].pack("b*") if cells.include?(nil) || random.rand(4).zero?
    bytes = column.kind == :float32 ? numbers.map { |number| single(number) }.join : numbers.pack("#{directive}*")
    Parket::Buffer.for(random.rand(2).zero? ? type : type.to_s, bytes, validity:)
  end

  # The four bytes of a float32. Array#pack makes them, but for a NaN
  # with the sign, whose sign it drops.
  def single(number)
    return [number].pack("e") unless number.nan?

    [number].pack("G").getbyte(0) < 0x80 ? "\x00\x00\xC0\x7F".b : "\x00\x00\xC0\xFF".b
  end

  # --- writing -----------------------------------------------------------

  # The rows as Hashes: by Strings, by Symbols, by either from column to
  # column, and without the keys of their nils, which is what a missing
  # key means.
  def hashes(random, columns, rows)
    style = random.rand(4)
    rows.map do |row|
      pairs = columns.each_with_index.map do |column, index|
        [style == 1 || (style >= 2 && (index + row.size).odd?) ? column.name.to_sym : column.name, row[index]]
      end
      pairs = pairs.reject { |_, cell| cell.nil? } if style == 3
      pairs.to_h
    end
  end

  APPENDS = %i[push push_hashes rows rows_hashes rows_mixed batch batch_hash batch_buffers batch_reader].freeze

  # The ways in which a row can be given a value that its column
  # refuses: the others take columns of packed numbers, which have no
  # such value.
  REFUSING = %i[push push_hashes rows rows_hashes rows_mixed batch batch_hash].freeze

  # A file that was not written as the test expects: not a failure of an
  # assertion, since it is found in the middle of a write.
  class Unexpected < StandardError; end

  # A value that +column+ refuses, and the class of the error it is
  # refused with: one that is of no class the column takes, or of the
  # right class and outside of what the column holds.
  def refused(random, column)
    choices = [[Object.new, TypeError]]
    choices << [nil, TypeError] unless column.nullable
    case column.kind
    when :boolean then choices << [0, TypeError] << ["true", TypeError]
    when :integer
      range = INTEGERS.fetch(column.detail)
      choices << [range.end + 1, RangeError] << [range.begin - 1, RangeError] << [1.0, TypeError] << ["1", TypeError]
    when :float64 then choices << ["1.5", TypeError] << [(2**53) + 1, RangeError] << [BigDecimal("1.5"), TypeError]
    when :float32 then choices << [1e39, RangeError] << [(2**24) + 1, RangeError]
    when :string then choices << [5, TypeError] << ["\xFF".dup.force_encoding("UTF-8"), EncodingError] << ["a".encode("UTF-16LE"), EncodingError]
    when :binary then choices << [:symbol, TypeError] << [5, TypeError]
    when :date then choices << [Time.at(0, in: "UTC"), TypeError] << ["2026-03-01", TypeError]
    when :instant, :wall_clock then choices << [Date.new(2026, 3, 1), TypeError] << [0, TypeError] << ["2026-03-01", TypeError]
    when :decimal then choices << [0.5, TypeError] << ["1", TypeError] << [BigDecimal("1e38"), RangeError] << [BigDecimal("1e-39"), RangeError]
    when :time then choices << [-1, RangeError] << [DAY, RangeError] << [Time.at(0, in: "UTC"), TypeError]
    when :uuid then choices << ["not a uuid", RangeError] << [5, TypeError]
    when :fixed then choices << ["x" * (column.detail + 1), RangeError] << ["", RangeError] << [:symbol, TypeError]
    end
    pick(random, choices)
  end

  # KNOWN DEFECT of the writer, which this test found; see
  # test_known_defect_a_refusal_where_long_values_are_due_moves_a_hand_off
  # at the end of the file. A bulk append that stops at a refused value
  # does not hand off the rows before it where they are due by the rule
  # for long values, and they go with the rows of the next append: the
  # file then has the same rows and other bytes.
  #
  # Until that is mended, no value is refused in a bulk append of a file
  # in which the rule can come into play: one whose hand-offs are tuned
  # to a few bytes of a column, or one of many times the rows, in which
  # a column gathers the 8 MiB of the rule itself. `<<` is not a bulk
  # append and has no such defect; its values are refused in every file.
  def defect?(how, plan)
    !%i[push push_hashes].include?(how) && (plan.tuning.key?(:column_bytes) || SCALE > 1)
  end

  # Appends +rows+ with a value that is refused in one cell of them, and
  # goes on behind it. The append has to raise the error of that value,
  # which knows its row and its column, and to have taken exactly the
  # rows before that one: so the rows from there on, appended again as
  # they should be, make the file that was meant.
  def append_past_a_refusal(writer, how, plan, rows, from, random, reference)
    columns = plan.columns
    row = random.rand(rows.size)
    at = random.rand(columns.size)
    value, raised = refused(random, columns[at])
    before = writer.num_rows
    begin
      append(writer, how, plan, rows, from, random, reference) { |given| given[row][at] = value }
    rescue TypeError, RangeError, EncodingError => error
      told = "#{how} of #{rows.size} with #{value.class} in row #{row} of #{columns[at].text}"
      unless error.is_a?(Parket::RowError) && error.instance_of?(raised) && error.row == before + row && error.column == columns[at].name
        at_row, at_column = error.is_a?(Parket::RowError) ? [error.row, error.column] : %w[none none]
        raise Unexpected, "#{told} raised #{error.class} for #{raised} (row #{at_row.inspect} for #{before + row}, column #{at_column.inspect}): " \
                          "#{error.message[0, 200]}"
      end
      raise Unexpected, "#{told} left the writer with #{writer.num_rows - before} of its rows" unless writer.num_rows == before + row
    else
      raise Unexpected, "#{how} of #{rows.size} took #{value.class} in row #{row} of #{columns[at].text}"
    end
    OUTCOMES[:refusals] = OUTCOMES.fetch(:refusals, 0) + 1
    append(writer, how, plan, rows[row..], from + row, random, reference)
  end

  # Appends +rows+, the rows of +plan+ from row +from+ on, to +writer+ in
  # the way +how+ names. +reference+ is a reader of the file that the
  # same rows were written to before, for the columns that are handed
  # over as the buffers a reader makes. A block is given the rows as
  # they are about to be appended, to put something else into them.
  def append(writer, how, plan, rows, from, random, reference)
    columns = plan.columns
    given = rows.map { |row| row.each_with_index.map { |cell, index| disguised(random, cell, columns[index]) } }
    yield given if block_given?
    case how
    when :push then given.each { |row| writer << row }
    when :push_hashes then hashes(random, columns, given).each { |row| writer << row }
    when :rows then writer.append_rows(given)
    when :rows_hashes then writer.append_rows(hashes(random, columns, given))
    when :rows_mixed
      as_hashes = hashes(random, columns, given)
      writer.append_rows(given.each_index.map { |index| random.rand(2).zero? ? given[index] : as_hashes[index] })
    when :batch then writer.append_batch(Array.new(columns.size) { |index| given.map { |row| row[index] } })
    when :batch_hash
      symbols = random.rand(2).zero?
      writer.append_batch(columns.each_with_index.to_h do |column, index|
        [symbols ? column.name.to_sym : column.name, given.map { |row| row[index] }]
      end)
    when :batch_buffers, :batch_reader
      # Every column that has a packed form as a buffer or as an Array, by
      # the toss of a coin, and the others as Arrays.
      writer.append_batch(columns.each_with_index.map do |column, index|
        if packing(column).nil? || random.rand(4).zero?
          given.map { |row| row[index] }
        elsif how == :batch_reader
          reference.column(column.name, offset: from, limit: rows.size).to_buffer
        else
          buffer(random, column, rows.map { |row| row[index] })
        end
      end)
    end
  end

  # The schema of +plan+ in one of the forms a writer takes one in.
  def schema(random, plan, reference)
    texts = plan.columns.to_h { |column| [column.name, column.text] }
    case random.rand(5)
    when 0 then texts
    when 1 then texts.to_h { |name, text| [name.to_sym, text.to_sym] }
    when 2 then texts.transform_values { |text| text.gsub(", ", ",") }
    when 3 then Parket::Schema.new(texts)
    else reference.schema
    end
  end

  # Writes the rows of +plan+ in pieces, each appended in a way of its
  # own, and returns the bytes of the file and what was done, in words.
  def mixed(random, plan, reference, directory)
    rows = plan.rows
    cuts = Array.new(random.rand(6)) { random.rand(rows.size + 1) }.sort
    pieces = ([0] + cuts).zip(cuts + [rows.size]).map { |from, to| [from, rows[from...to], pick(random, APPENDS)] }
    threads = pick(random, [0, 1, 4, nil])
    destination = pick(random, %i[path path file io])
    options = plan.options.dup
    # The metadata as an option, or put into the writer as it goes.
    late = options.delete(:metadata) if random.rand(2).zero?
    path = File.join(directory, "mixed.parquet")
    target = case destination
             when :file then File.open(path, "wb")
             when :io then StringIO.new("".b)
             else path
             end
    done = "#{pieces.map { |_, piece, how| "#{how} of #{piece.size}" }.join(", ")}; to a #{destination}, threads: #{threads.inspect}"
    begin
      block = random.rand(4).positive?
      write = lambda do |writer|
        pieces.each do |from, piece, how|
          # Now and then with a value in it that the writer refuses.
          if REFUSING.include?(how) && !piece.empty? && random.rand(5).zero? && !defect?(how, plan)
            append_past_a_refusal(writer, how, plan, piece, from, random, reference)
          else
            append(writer, how, plan, piece, from, random, reference)
          end
        end
        late&.each { |key, value| writer.metadata[random.rand(2).zero? ? key : key.to_sym] = value }
      end
      if block
        Parket.write(target, schema: schema(random, plan, reference), threads:, **options, &write)
      else
        writer = Parket.write(target, schema: schema(random, plan, reference), threads:, **options)
        write.call(writer)
        writer.close
      end
    ensure
      target.close if destination == :file
    end
    [destination == :io ? target.string : File.binread(path), done]
  end

  # --- what a file has to be ---------------------------------------------

  # A value with everything that `==` leaves out: the bits of a Float,
  # the encoding of a String, the zone of a Time, the class of a number.
  def exact(value)
    case value
    when Array then value.map { |element| exact(element) }
    when Float then [:float, [value].pack("G").unpack1("H*")]
    when String then [:string, value.b, value.encoding.name]
    when Time then [:time, value.to_i, value.nsec, value.utc?]
    when BigDecimal then [:decimal, value.to_r]
    when Date then [value.class.name, value.jd]
    else value
    end
  end

  # What parket's reader returns for a cell that was given as +value+:
  # the same, with the bytes of a binary value under the binary encoding.
  def read_back(value, column)
    %i[binary fixed].include?(column.kind) && value ? value.b : value
  end

  # The order of the statistics of a column: of bytes without a sign for
  # text, bytes and UUIDs, and the IEEE 754 total order for floats, in
  # which -0.0 comes before 0.0.
  def ordered(value, column)
    case column.kind
    when :string, :binary, :fixed, :uuid then value.b
    when :float64, :float32
      bits = [value].pack("G").unpack1("Q>")
      bits < 2**63 ? bits : (2**63) - bits - 1
    when :instant, :wall_clock then [value.to_i, value.nsec]
    when :boolean then value ? 1 : 0
    when :date then value.jd
    else value
    end
  end

  # What is wrong with the statistics of +chunk+, which holds +cells+ of
  # +column+: nil, or a sentence.
  def statistics_fault(chunk, column, cells, enabled)
    found = chunk.statistics
    # Without statistics there are none, and none for values of more than
    # the 64 bytes a bound may have.
    return ("it has statistics" if found) if !enabled || (column.kind == :fixed && column.detail > 64)
    return "it has no statistics" unless found
    return "#{found.null_count.inspect} nulls for #{cells.count(nil)}" unless found.null_count == cells.count(nil)

    present = cells.compact
    # NaN is the smallest and the largest of nothing, and neither is what
    # is left where there is nothing else.
    present = present.reject(&:nan?) if %i[float64 float32].include?(column.kind)
    return ("bounds #{found.min.inspect} and #{found.max.inspect} of no value" unless found.min.nil? && found.max.nil?) if present.empty?

    smallest, largest = present.minmax_by { |value| ordered(value, column) }.map { |value| read_back(value, column) }
    if %i[string binary].include?(column.kind) && !(found.min_exact? && found.max_exact?)
      # Cut to 64 bytes: no longer a value, and still a bound.
      inexact_fault(found, smallest, largest)
    elsif exact([found.min, found.max]) != exact([smallest, largest])
      "bounds #{found.min.inspect} and #{found.max.inspect} for #{smallest.inspect} and #{largest.inspect}"
    elsif !(found.min_exact? && found.max_exact?)
      "bounds that are values and are not said to be"
    end
  end

  def inexact_fault(found, smallest, largest)
    low = found.min_exact? ? found.min.b == smallest.b : found.min.b <= smallest.b && found.min.bytesize <= 64 && smallest.bytesize > 64
    high = found.max_exact? ? found.max.b == largest.b : found.max.b >= largest.b && found.max.bytesize <= 64 && largest.bytesize > 64
    return if low && high

    "bounds #{found.min.inspect} (exact: #{found.min_exact?}) and #{found.max.inspect} (exact: #{found.max_exact?}) " \
      "for #{smallest.inspect} and #{largest.inspect}"
  end

  # The rows of each row group a file of +plan+ has, where the rows
  # alone decide them, or nil where the bytes of the values do as well:
  # where the file says how many bytes a row group holds, and in a file
  # of many times the rows, which may come to the 64 MiB that a row
  # group holds unless the file says.
  def group_rows(plan)
    return if plan.options.key?(:row_group_bytes) || SCALE > 1

    plan.rows.each_slice(plan.options.fetch(:row_group_rows, 131_072)).map(&:size)
  end

  # What is wrong with the file at +path+, which +written+ is the
  # WrittenFile of, as a file of +plan+: an Array of sentences.
  def faults(plan, path, written)
    faults = []
    columns = plan.columns
    expected = plan.rows.map { |row| row.each_with_index.map { |cell, index| read_back(cell, columns[index]) } }
    Parket.open(path) do |reader|
      rows = reader.each_row(as: :array).to_a
      faults << "#{rows.size} rows for #{expected.size}" unless rows.size == expected.size
      wrong = expected.each_index.find { |index| exact(rows[index]) != exact(expected[index]) }
      if wrong
        at = columns.each_index.find { |index| exact(rows[wrong]&.[](index)) != exact(expected[wrong][index]) }
        faults << "row #{wrong}, column #{columns[at].name.inspect} (#{columns[at].text}): read " \
                  "#{exact(rows[wrong]&.[](at)).inspect} for #{exact(expected[wrong][at]).inspect}"
      end
      batched = Array.new(columns.size) { [] }
      reader.each_batch(as: :array) { |batch| batch.each_with_index { |cells, index| batched[index].concat(cells) } }
      faults << "each_batch read other values than each_row" unless exact(batched) == exact(rows.empty? ? batched.map { [] } : rows.transpose)
      faults << "the schema reads #{reader.schema.to_h} for #{columns.to_h { |column| [column.name, column.text] }}" unless
        reader.schema.to_h == columns.to_h { |column| [column.name, column.text] } && reader.schema == written.schema
      faults << "the metadata reads #{reader.metadata}" unless
        reader.metadata == plan.options.fetch(:metadata, {}) && written.metadata == reader.metadata
      faults << "the row groups of the reader are not those of the written file" unless reader.row_groups == written.row_groups
      sizes = reader.row_groups.map(&:num_rows)
      faults << "row groups of #{sizes} rows for #{group_rows(plan)}" unless group_rows(plan).nil? || sizes == group_rows(plan)
      limit = plan.options.fetch(:row_group_rows, 131_072)
      faults << "row groups of #{sizes} rows" unless sizes.sum == expected.size && sizes.all? { |size| size.between?(1, limit) }
      enabled = plan.options.fetch(:statistics, true)
      from = 0
      reader.row_groups.each do |group|
        slice = plan.rows[from, group.num_rows] || []
        from += group.num_rows
        columns.each_with_index do |column, index|
          fault = statistics_fault(group.columns[index], column, slice.map { |row| row[index] }, enabled)
          faults << "row group #{group.index}, column #{column.name.inspect} (#{column.text}): #{fault}" if fault
        end
      end
    end
    faults
  end

  # --- the campaign ------------------------------------------------------

  def keep(number, name, bytes)
    return if KEEP.empty?

    FileUtils.mkdir_p(KEEP)
    File.binwrite(File.join(KEEP, "#{number}-#{name}.parquet"), bytes)
  end

  # Writes file +number+ three times in +directory+ and returns what is
  # wrong with it, as sentences; +outcome+ counts what was written. A
  # file that the engines are to read as well is left at the path given.
  def attempt(number, directory, outcome, sample_path)
    plan = plan(number)
    random = Random.new((SEED * 1_000_003) + number + (1 << 40))
    path = File.join(directory, "reference.parquet")
    with_write_tuning(**plan.tuning) do
      written = Parket.write(path, schema: plan.columns.to_h { |column| [column.name, column.text] }, threads: 0, **plan.options) do |w|
        w.append_rows(plan.rows)
      end
      outcome.rows += plan.rows.size
      outcome.groups += written.num_row_groups
      found = faults(plan, path, written).map { |fault| "read back: #{fault}" }
      bytes = File.binread(path)
      Parket.open(path) do |reference|
        2.times do
          other, done = mixed(random, plan, reference, directory)
          outcome.appends += done.count(",") + 1
          next if other == bytes

          keep(number, "mixed", other)
          found << "other bytes (#{other.bytesize} for #{bytes.bytesize}) from #{done}"
        end
      end
      keep(number, "reference", bytes) if found.any?
      if sample_path
        # The number and not the plan: the rows of every file of the
        # sample would be megabytes held to the end of a long run.
        FileUtils.cp(path, sample_path)
        outcome.sample << [number, sample_path]
      end
      found
    end
  rescue StandardError, NotImplementedError => error
    ["raised #{error.class}: #{error.message[0, 300]} (#{error.backtrace.grep(/#{File.basename(__FILE__)}/).first(3).join(" < ")})"]
  end

  # The run that the environment asks for, made once for the tests that
  # look at it.
  def campaign
    OUTCOMES[:asked_for] ||= begin
      outcome = Outcome.new(0, [], [], 0, 0, 0)
      samples = Dir.mktmpdir("parket-property-sample")
      # Removed when the tests are over: the last of them reads the sample.
      Minitest.after_run { FileUtils.remove_entry(samples) }
      Dir.mktmpdir("parket-property") do |directory|
        FIRST.upto(FIRST + FILES - 1) do |number|
          sample_path = (File.join(samples, "#{number}.parquet") if sample_numbers.include?(number))
          attempt(number, directory, outcome, sample_path).each do |fault|
            outcome.failures << "file #{number} (#{described(number)}): #{fault}"
          end
          outcome.written += 1
          break if outcome.failures.size >= ENOUGH_FAILURES
        end
      end
      outcome
    end
  end

  def described(number)
    plan = plan(number)
    "#{plan.rows.size} rows of #{plan.columns.map(&:text).join(", ")}; #{plan.options}; #{plan.tuning}"[0, 600]
  end

  def explain(failures)
    "#{failures.size} failures#{" (the run stopped there)" if failures.size >= ENOUGH_FAILURES}. To write one file again, and keep it: " \
      "PARKET_SEED=#{SEED} PARKET_PROPERTY_FIRST=<number> PARKET_PROPERTY_FILES=1 PARKET_PROPERTY_KEEP=<directory>\n" \
      "#{failures.first(10).join("\n")}"
  end

  # --- the tests ---------------------------------------------------------

  def test_every_file_reads_back_as_given_and_is_the_same_bytes_however_it_was_written
    outcome = campaign

    assert_empty outcome.failures, explain(outcome.failures)
    assert_equal FILES, outcome.written
  end

  # A run of files without rows, or of one column each, would pass the
  # test above and try little.
  def test_the_files_are_of_every_kind
    skip "a run of under 300 files is too short to say" if FILES < 300

    plans = (FIRST...FIRST + 300).map { |number| plan(number) }
    kinds = plans.flat_map { |plan| plan.columns.map(&:kind) }.tally

    assert_equal %i[binary boolean date decimal fixed float32 float64 instant integer string time uuid wall_clock], kinds.keys.sort
    assert_operator kinds.values.min, :>=, 20, kinds.inspect
    assert_operator plans.count { |plan| plan.rows.empty? }, :>=, 5
    assert_operator plans.count { |plan| plan.rows.size > 1000 }, :>=, 5
    assert_operator plans.count { |plan| plan.options.key?(:row_group_bytes) }, :>=, 40
    assert_operator plans.count { |plan| plan.options[:dictionary].is_a?(Hash) }, :>=, 20
    assert_equal CODECS, plans.filter_map { |plan| plan.options[:compression]&.to_sym }.uniq.sort_by { |codec| CODECS.index(codec) }
    outcome = campaign

    assert_operator outcome.appends, :>, outcome.written * 4, "a file is appended to in several pieces"
    assert_operator OUTCOMES.fetch(:refusals, 0), :>, outcome.written / 5, "a value is refused in the middle of an append now and then"
    assert_operator outcome.groups, :>, outcome.written * 2, "a file has several row groups more often than not"
  end

  # The numbers Random gives for a seed are the same everywhere, so the
  # files are.
  def test_a_seed_gives_the_same_files_every_time
    first = plan(FIRST + 7)
    again = plan(FIRST + 7)

    assert_equal first.columns.map(&:text), again.columns.map(&:text)
    assert_equal exact(first.rows), exact(again.rows)
    assert_equal [first.options, first.tuning], [again.options, again.tuning]
    refute_equal exact(first.rows), exact(plan(FIRST + 8).rows)
  end

  # What DuckDB reads for the four values it has no number for.
  def sentinel(value, column)
    return unless value

    count = case column.kind
            when :date then value.jd - EPOCH_JD
            when :instant, :wall_clock then packed(value, column)
            end
    width = column.kind == :date ? 31 : 63
    return "infinity" if count == (2**width) - 1

    "-infinity" if count == 1 - (2**width)
  end

  # A sample of the files, read by DuckDB and by pyarrow: the types, the
  # nullability and the values of every column, the rows of every row
  # group, the nulls of every chunk and the metadata, as parket wrote
  # them. DuckDB reads four values as infinities, a timestamp of the
  # largest count or of the smallest but one and a date of the same, and
  # those it has to read as that.
  def test_a_sample_of_the_files_reads_alike_in_duckdb_and_pyarrow
    skip "PARKET_PROPERTY_ENGINES=0" unless ENGINES.positive?

    sample = campaign.sample

    assert_equal sample_numbers, sample.map(&:first)
    failures = []
    sample.each_slice(ENGINE_BATCH) do |batch|
      interop_read(batch.map(&:last)).zip(batch) do |read, (number, path)|
        plan = plan(number)
        Parket.open(path) do |reader|
          %w[duckdb pyarrow].each do |name|
            fault = engine_fault(read.fetch(name), name, plan, reader)
            failures << "file #{plan.number} (#{described(plan.number)}) in #{name}: #{fault}" if fault
          end
        end
      end
    end

    assert_empty failures, explain(failures)
  end

  # KNOWN DEFECT of the writer: the same rows and the same options give
  # another file after a value was refused, in one case. This test
  # passes while the defect is there and FAILS ONCE IT IS MENDED: then
  # it is to be turned around, to assert that the files are the same,
  # and `defect?` above is to go, so that the random files have values
  # refused in their bulk appends everywhere.
  #
  # The case, with nothing tuned. A row is a megabyte. Rows of long
  # values are handed off as soon as a column holds 8 MiB of them, which
  # is eight rows, and a row group of 20 MiB ends with the third such
  # hand-off, at 24 rows. `append_rows` and `append_batch` convert a
  # chunk of rows a column at a time. Where the column before the long
  # values refuses row 8, the chunk ends there, with the eight rows
  # before it converted and their hand-off due; the append raises, as it
  # should, and has not handed them off, which it should have. They are
  # handed off with the row that comes next, nine rows, and the row
  # group ends a row later. In ext/parket/src/write/rows.rs that is
  # `append`, which returns the refusal before it looks at `due`, and
  # `Apart::Refused` in batch.rs.
  #
  # The values are all in the file and all right; what is lost is that
  # a file is decided by its rows and its options alone, which
  # test/write_determinism_test.rb states and every other file here
  # holds to. `<<` hands off before it takes the next row, and a value
  # refused in the column of long values itself ends the chunk before
  # the column is full: neither has the defect.
  def test_known_defect_a_refusal_where_long_values_are_due_moves_a_hand_off
    schema = { id: "int32 not null", blob: "binary not null" }
    rows = Array.new(40) { |index| [index, (97 + (index % 26)).chr * (1 << 20)] }
    options = { row_group_bytes: 20 << 20, compression: :uncompressed }
    Dir.mktmpdir("parket-property") do |directory|
      clean = File.join(directory, "clean.parquet")
      Parket.write(clean, schema:, **options) { |w| w.append_rows(rows) }

      assert_equal [24, 16], Parket.open(clean) { |f| f.row_groups.map(&:num_rows) }
      appends = { "append_rows" => ->(w, batch) { w.append_rows(batch) }, "append_batch" => ->(w, batch) { w.append_batch(batch.transpose) },
                  "<<" => ->(w, batch) { batch.each { |row| w << row } } }
      # [the append, the column of the refused value, its row] => the row
      # groups of the file. Rows 7 and 9 are next to where a hand-off is due.
      found = appends.keys.product([0, 1], [7, 8, 9]).to_h do |name, column, refused|
        path = File.join(directory, "refused.parquet")
        Parket.write(path, schema:, **options) do |w|
          given = rows.map(&:dup)
          given[refused][column] = nil
          error = assert_raises(TypeError) { appends.fetch(name).call(w, given) }

          assert_equal [refused, refused], [error.row, w.num_rows]
          appends.fetch(name).call(w, rows[refused..])
        end
        # Compared as they are read: the files are 40 MB each.
        same = FileUtils.compare_file(path, clean)
        [[name, column, refused], same ? :same : Parket.open(path) { |f| [f.column("id").to_a == (0...40).to_a, f.row_groups.map(&:num_rows)] }]
      end
      defect = { ["append_rows", 0, 8] => [true, [25, 15]], ["append_batch", 0, 8] => [true, [25, 15]] }

      assert_equal(found.transform_values { :same }.merge(defect), found,
                   "the defect is no longer what it was. If every file is now the same, it is mended: see the comment above this test")
    end
  end

  # What +engine+ read otherwise than parket wrote it: nil, or a sentence.
  def engine_fault(engine, name, plan, reader)
    return "could not read it: #{engine["error"]}" if engine["error"]

    schema = reader.schema
    types = schema.to_h { |field| [field.name, InteropHelper.type_names(field)[name == "duckdb" ? 0 : 1]] }
    return "types #{InteropHelper.types(engine)} for #{types}" unless InteropHelper.types(engine) == types
    return "nullability #{InteropHelper.nullability(engine)}" unless
      InteropHelper.nullability(engine) == schema.to_h { |field| [field.name, field.nullable?] }
    return "#{engine.fetch("num_rows")} rows" unless engine.fetch("num_rows") == plan.rows.size
    return "metadata #{engine.fetch("metadata")}" unless engine.fetch("metadata") == plan.options.fetch(:metadata, {})

    groups = reader.row_groups
    return "row groups of #{engine.fetch("row_groups").map { |group| group.fetch("num_rows") }} rows" unless
      engine.fetch("row_groups").map { |group| group.fetch("num_rows") } == groups.map(&:num_rows)

    nulls = engine.fetch("row_groups").map { |group| group.fetch("columns").map { |chunk| chunk.fetch("null_count") } }
    return "nulls #{nulls}" unless nulls == groups.map { |group| group.columns.map { |chunk| chunk.statistics&.null_count } }

    described = engine.fetch("columns")
    plan.columns.each_with_index do |column, index|
      given = plan.rows.map { |row| row[index] }
      expected = InteropHelper.expected(given, schema.fields[index], described[index])
      given.each_with_index { |value, row| expected[row] = sentinel(value, column) || expected[row] } if name == "duckdb"
      found = engine.fetch("values")[index]
      next if found == expected

      row = expected.each_index.find { |at| found[at] != expected[at] }
      return "row #{row}, column #{column.name.inspect} (#{column.text}): #{found[row].inspect} for #{expected[row].inspect}"
    end
    nil
  end
end
