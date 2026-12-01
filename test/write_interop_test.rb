# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "raw_footer"
require "fileutils"
require "stringio"
require "tmpdir"

# What DuckDB and pyarrow make of the files the writer writes, where
# parket's own reader cannot be the judge: it was written to agree with
# the writer. Here: every type the writer has, at the ends of what it
# holds, with nulls and without, through every way of appending and
# under every codec, with the types each engine gives the columns, their
# values and the statistics of every chunk; the time zones of the
# process that writes and of the session that reads; files of no rows
# and of more row groups than a row group can be numbered; and the
# options of Parket.write as the two engines find them in the file.
#
# One question is open, and the tests that pin what happens today name
# it: FLOAT STATISTICS, at test_float_statistics_are_in_the_total_order.
class WriteInteropTest < Minitest::Test
  include InteropHelper
  include WriteShapes

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # The two engines of one answer of interop_read, by name.
  def engines(read)
    { "duckdb" => read.fetch("duckdb"), "pyarrow" => read.fetch("pyarrow") }
  end

  # The column chunks an engine reports: one Hash of path to chunk per
  # row group.
  def chunks(engine)
    engine.fetch("row_groups").map { |group| group.fetch("columns").to_h { |chunk| [chunk.fetch("path"), chunk] } }
  end

  # Asserts that both engines read +rows+, the rows of the file at
  # +path+ in the order of the Parket::Schema +schema+, with the types
  # and the nullability the schema says.
  def assert_read_alike(read, schema, rows, message = nil)
    engines(read).each do |name, engine|
      assert_equal schema.to_h { |field| [field.name, InteropHelper.type_names(field)[name == "duckdb" ? 0 : 1]] },
                   InteropHelper.types(engine), [message, name].compact.join(", ")
      assert_equal schema.to_h { |field| [field.name, field.nullable?] }, InteropHelper.nullability(engine), [message, name].compact.join(", ")
      assert_equal rows.size, engine.fetch("num_rows"), [message, name].compact.join(", ")
      values = InteropHelper.values(engine)
      described = InteropHelper.described(engine)
      schema.each_with_index do |field, position|
        given = rows.map { |row| row[position] }

        assert_equal InteropHelper.expected(given, field, described.fetch(field.name)), values.fetch(field.name),
                     [message, "#{field.name} in #{name}"].compact.join(", ")
      end
    end
  end

  # --- every type ----------------------------------------------------------

  EPOCH_JD = 2_440_588
  SECOND = 1_000_000_000

  # The Time that is +count+ of a unit of which a second has +per_second+,
  # in UTC.
  def self.at(count, per_second)
    seconds, rest = count.divmod(per_second)
    Time.at(seconds, rest * (SECOND / per_second), :nsec, in: "UTC")
  end

  # Moments in a unit of which a second has +per_second+: on either side
  # of the epoch, in the first and the last year of four digits and
  # before the Gregorian calendar, where the unit reaches that far, and
  # the counts next to the ends of the 64 bits, the ends being what DuckDB
  # reads as infinities. +most+ is the count furthest from the epoch.
  def self.moments(per_second, most = (2**63) - 2)
    years = [Time.utc(1, 1, 1).to_i * per_second, (Time.utc(10_000, 1, 1).to_i * per_second) - 1, Time.utc(1582, 10, 4, 12).to_i * per_second]
    counts = [0, -1, 1, -per_second, per_second - 1, (Time.utc(2026, 3, 8, 10).to_i * per_second) + (per_second / 1000 * 123) + 1, most, -most]
    (counts + years.select { |count| count.abs < most }).map { |count| at(count, per_second) }
  end

  # The largest number a decimal of +precision+ digits holds at +scale+,
  # the smallest, and the steps on either side of zero.
  def self.decimals(precision, scale)
    largest = (10**precision) - 1
    [largest, -largest, 0, 1, -1, largest / 7].map { |unscaled| BigDecimal("#{unscaled}e-#{scale}") }
  end

  # Every type the writer has, with values at the ends of what the type
  # holds. Each is in the form the reader returns it in, which is one of
  # the forms the writer takes.
  #
  # Left out are the values that an engine has no number for, which have
  # tests of their own below: the dates and timestamps that DuckDB reads
  # as infinities, and the milliseconds outside of its microseconds.
  TYPES = {
    "boolean" => [true, false, false],
    "int8" => [-128, 127, 0, -1], "int16" => [-32_768, 32_767, 0, -1], "int32" => [-(2**31), (2**31) - 1, 0, -1],
    "int64" => [-(2**63), (2**63) - 1, 0, -1],
    "uint8" => [0, 255, 128], "uint16" => [0, 65_535, 32_768], "uint32" => [0, (2**32) - 1, 2**31],
    "uint64" => [0, (2**64) - 1, 2**63],
    "float32" => [0.5, -0.0, 0.0, Float::INFINITY, -Float::INFINITY, Float::NAN, 3.4028234663852886e38, 1.401298464324817e-45,
                  -1.5, 16_777_216.0],
    "float64" => [0.1, -0.0, 0.0, Float::INFINITY, -Float::INFINITY, Float::NAN, Float::MAX, -Float::MAX, Float::MIN, 5e-324,
                  9_007_199_254_740_993.0, 1e22],
    "string" => ["", "a", "é", "日本語", "\u{1F600}", "a\0b", "\u{10FFFF}", "x" * 300, " ", "ü̈"],
    "binary" => ["".b, "\x00\xFF".b, (0..255).to_a.pack("C*"), "é".b, "\xFF\xFF".b],
    "date" => [Date.new(1970, 1, 1), Date.new(1969, 12, 31), Date.new(1, 1, 1), Date.new(9999, 12, 31), Date.new(-4712, 1, 1),
               Date.new(1582, 10, 4), Date.new(1582, 10, 15), Date.new(2024, 2, 29), Date.jd(EPOCH_JD + (2**31) - 2),
               Date.jd(EPOCH_JD - (2**31) + 2)],
    # DuckDB reads milliseconds as microseconds: the furthest it reads.
    "timestamp(ms, UTC)" => moments(1000, ((2**63) - 1) / 1000), "timestamp(ms)" => moments(1000, ((2**63) - 1) / 1000),
    "timestamp(us, UTC)" => moments(1_000_000), "timestamp(us)" => moments(1_000_000),
    "timestamp(ns, UTC)" => moments(SECOND), "timestamp(ns)" => moments(SECOND),
    # INT32 up to nine digits, INT64 up to eighteen, bytes from there on.
    "decimal(1, 0)" => decimals(1, 0), "decimal(9, 2)" => decimals(9, 2), "decimal(9, 9)" => decimals(9, 9),
    "decimal(10, 0)" => decimals(10, 0), "decimal(12, 2)" => decimals(12, 2), "decimal(18, 18)" => decimals(18, 18),
    "decimal(19, 0)" => decimals(19, 0), "decimal(38, 10)" => decimals(38, 10), "decimal(38, 38)" => decimals(38, 38),
    "decimal(38, 0)" => decimals(38, 0),
    "time(ms)" => [0, 86_399_999_000_000, 43_200_000_000_000], "time(us)" => [0, 86_399_999_999_000, 1000],
    "time(ns)" => [0, 86_399_999_999_999, 1],
    "uuid" => %w[00000000-0000-0000-0000-000000000000 ffffffff-ffff-ffff-ffff-ffffffffffff 7f000000-0000-4000-8000-000000000000
                 80000000-0000-4000-8000-000000000000],
    "fixed_binary(1)" => ["\x00".b, "\xFF".b, "\x7F".b, "\x80".b], "fixed_binary(20)" => [("\xFF" * 20).b, ("\x00" * 20).b, "0123456789abcdefghij".b]
  }.freeze

  # Each type twice: a column that takes nulls, under the name of the
  # type, and one that does not. A name with a space, parentheses and a
  # comma in it is a name like any other.
  ALL = TYPES.keys.flat_map { |type| [[type, type], ["#{type}!", "#{type} not null"]] }.to_h.freeze
  ALL_ROWS = 250
  GROUP_ROWS = 64

  # Row +index+ of the file of ALL: every value of a type in turn, in the
  # column that takes no nulls from the first row on and in the other one
  # at another pace, with a null every few rows, and nothing but nulls in
  # the second row group.
  def all_row(index)
    TYPES.each_value.with_index.flat_map do |values, position|
      missing = (GROUP_ROWS...2 * GROUP_ROWS).cover?(index) || ((index + position) % 5).zero?
      [(values[(index / 3) % values.size] unless missing), values[index % values.size]]
    end
  end

  # The order that the statistics of a column of +field+ are in: of bytes
  # without a sign for text, bytes and UUIDs, and the IEEE 754 total
  # order for floats, in which -0.0 comes before 0.0.
  def rank(value, field)
    case field.type
    when :string, :binary, :fixed_binary, :uuid then value.b
    when :float32, :float64
      bits = [value].pack("G").unpack1("Q>")
      bits < 2**63 ? bits : (2**63) - bits - 1
    when :timestamp then [value.to_i, value.nsec]
    when :boolean then value ? 1 : 0
    when :date then value.jd
    else value
    end
  end

  # The smallest and the largest of +cells+, the cells of a chunk of a
  # column of +field+, or two nils where it has none: a NaN is neither.
  def bounds(cells, field)
    present = cells.compact
    present = present.reject(&:nan?) if %i[float32 float64].include?(field.type)
    present.empty? ? [nil, nil] : present.minmax_by { |value| rank(value, field) }
  end

  # [element type, String#pack directive] of the packed form of a column
  # of +field+, or nil if it has none.
  def packing(field)
    case field.type
    when :boolean then [:uint8, "C"]
    when :int8 then [:int8, "c"]
    when :int16 then [:int16, "s<"]
    when :int32, :date then [:int32, "l<"]
    when :int64, :timestamp then [:int64, "q<"]
    when :uint8 then [:uint8, "C"]
    when :uint16 then [:uint16, "S<"]
    when :uint32 then [:uint32, "L<"]
    when :uint64 then [:uint64, "Q<"]
    when :float32 then [:float32, "e"]
    when :float64 then [:float64, "E"]
    when :time then field.unit == :ms ? [:int32, "l<"] : [:int64, "q<"]
    end
  end

  # The cells of a column of +field+ as a Parket::Buffer of the numbers
  # the file stores for them.
  def buffer(cells, field)
    type, directive = packing(field)
    per_unit = { ms: 1_000_000, us: 1000, ns: 1 }[field.unit]
    numbers = cells.map do |cell|
      case cell
      when nil then 0
      when true then 1
      when false then 0
      when Date then cell.jd - EPOCH_JD
      when Time then ((cell.to_i * SECOND) + cell.nsec) / per_unit
      else field.type == :time ? cell / per_unit : cell
      end
    end
    validity = [cells.map { |cell| cell.nil? ? "0" : "1" }.join].pack("b*") if cells.include?(nil)
    Parket::Buffer.for(type, numbers.pack("#{directive}*"), validity:)
  end

  # The ways of handing a writer columns of packed numbers, beside the
  # ways of WriteShapes: every column that has a packed form as a buffer
  # made of its numbers, in slices, and every such column as the buffer a
  # reader of the file makes of it.
  def buffer_shapes(reference)
    {
      "append_batch of Parket::Buffer.for, in slices of 100" => lambda { |w, rows|
        rows.each_slice(100) do |slice|
          w.append_batch(w.schema.each_with_index.map do |field, position|
            cells = slice.map { |row| row[position] }
            packing(field) ? buffer(cells, field) : cells
          end)
        end
      },
      "append_batch of Column#to_buffer" => lambda { |w, _rows|
        Parket.open(reference) do |f|
          w.append_batch(f.schema.to_h { |field| [field.name, packing(field) ? f.column(field.name).to_buffer : f.column(field.name).to_a] })
        end
      },
      "append_batch of each_batch" => lambda { |w, _rows|
        Parket.open(reference) { |f| f.each_batch(size: 37) { |columns| w.append_batch(columns) } }
      }
    }
  end

  # Every type, written in every way there is of appending, to a path, a
  # File and an IO: one file, byte for byte, which parket, DuckDB and
  # pyarrow read as the rows that were given, with the types and the
  # nullability of the schema.
  def test_every_type_reads_in_duckdb_and_pyarrow_however_it_was_appended
    rows = Array.new(ALL_ROWS) { |index| all_row(index) }
    file = Parket.write(@out, schema: ALL, row_group_rows: GROUP_ROWS) { |w| w.append_rows(rows) }
    bytes = File.binread(@out)
    other = File.join(@dir, "other.parquet")
    SHAPES.merge(buffer_shapes(@out)).each do |shape, append|
      Parket.write(other, schema: ALL, row_group_rows: GROUP_ROWS) { |w| append.call(w, rows) }

      assert_equal bytes, File.binread(other), "#{shape} wrote another file than append_rows"
    end
    io = StringIO.new("".b)
    Parket.write(io, schema: ALL, row_group_rows: GROUP_ROWS, threads: 0) { |w| rows.each { |row| w << row } }
    File.open(other, "wb") { |target| Parket.write(target, schema: ALL, row_group_rows: GROUP_ROWS, threads: 1) { |w| w.append_rows(rows) } }

    assert_equal bytes, io.string, "a StringIO was given another file"
    assert_equal bytes, File.binread(other), "a File was given another file"
    Parket.open(@out) do |f|
      assert_equal tagged(rows), tagged(f.each_row(as: :array).to_a)
      assert_equal file.schema, f.schema
      assert_equal ALL, f.schema.to_h
    end

    read, = interop_read(@out)

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      assert_equal [64, 64, 64, 58], engine.fetch("row_groups").map { |group| group.fetch("num_rows") }, name
      assert_equal({}, engine.fetch("metadata"), name)
    end
    assert_statistics(read, file, rows)
  end

  # Asserts that both engines report, for every chunk of the file, the
  # nulls of its rows and the smallest and the largest value among them:
  # as values of the column, the way each engine renders one.
  #
  # Not the bounds of the FLOAT and DOUBLE chunks, which
  # test_float_statistics_are_in_the_total_order is about.
  def assert_statistics(read, file, rows)
    engines(read).each do |name, engine|
      described = InteropHelper.described(engine)
      from = 0
      chunks(engine).zip(file.row_groups) do |found, group|
        slice = rows[from, group.num_rows]
        from += group.num_rows
        file.schema.each_with_index do |field, position|
          cells = slice.map { |row| row[position] }
          chunk = found.fetch(field.name)
          where = "#{field.name}, row group #{group.index}, in #{name}"

          assert_equal cells.count(nil), chunk.fetch("null_count"), where
          assert_equal cells.size, chunk.fetch("num_values"), where
          next if %i[float32 float64].include?(field.type)

          assert_equal InteropHelper.expected(bounds(cells, field), field, described.fetch(field.name)),
                       chunk.values_at("min", "max"), where
          # Every bound is a value of its chunk, and DuckDB says so.
          assert_equal [cells.compact.any?] * 2, chunk.values_at("min_exact", "max_exact"), where if name == "duckdb"
        end
      end
    end
  end

  # What each engine calls a codec.
  CODECS = { zstd: %w[ZSTD ZSTD], snappy: %w[SNAPPY SNAPPY], gzip: %w[GZIP GZIP], brotli: %w[BROTLI BROTLI],
             lz4_raw: %w[LZ4_RAW LZ4], uncompressed: %w[UNCOMPRESSED UNCOMPRESSED] }.freeze

  # The two codecs of the issue and the four others, each over every
  # type, statistics and all.
  def test_every_type_under_every_codec
    rows = Array.new(ALL_ROWS) { |index| all_row(index) }
    files = CODECS.keys.to_h do |codec|
      path = File.join(@dir, "#{codec}.parquet")
      [codec, [path, Parket.write(path, schema: ALL, row_group_rows: GROUP_ROWS, compression: codec) { |w| w.append_rows(rows) }]]
    end
    files.zip(interop_read(files.each_value.map(&:first))) do |(codec, (_path, file)), read|
      assert_read_alike(read, file.schema, rows, codec)
      assert_statistics(read, file, rows)
      engines(read).each_with_index do |(name, engine), position|
        codecs = chunks(engine).flat_map { |group| group.each_value.map { |chunk| chunk.fetch("compression") } }

        assert_equal [CODECS.fetch(codec)[position]], codecs.uniq, "#{codec} in #{name}"
      end
    end
    # A codec is no rearrangement of the pages of another: the files differ.
    assert_equal CODECS.size, files.each_value.map { |path, _| File.binread(path) }.uniq.size
  end

  # --- what an engine has no number for -------------------------------------

  # DuckDB keeps four numbers for its infinities: the largest count of a
  # timestamp and the smallest but one, and the same of a date. A file may
  # hold them as moments like any other, parket and pyarrow read them as
  # that, and DuckDB reads `infinity`. The smallest count of all is a
  # moment to DuckDB as well.
  def test_duckdb_reads_four_moments_as_infinities
    last = (2**63) - 1
    schema = { day: "date not null", us: "timestamp(us, UTC)", wall: "timestamp(us) not null", ns: "timestamp(ns, UTC) not null" }
    rows = [[(2**31) - 1, last], [1 - (2**31), -last], [-(2**31), -last - 1], [0, 0]].map do |days, count|
      [Date.jd(EPOCH_JD + days), self.class.at(count, 1_000_000), self.class.at(count, 1_000_000), self.class.at(count, SECOND)]
    end
    file = Parket.write(@out, schema:) { |w| w.append_rows(rows) }
    Parket.open(@out) { |f| assert_equal rows, f.each_row(as: :array).to_a }
    read, = interop_read(@out)
    counts = [[(2**31) - 1, last], [1 - (2**31), -last], [-(2**31), -last - 1], [0, 0]].transpose

    assert_equal [counts[0], counts[1], counts[1], counts[1]], read.fetch("pyarrow").fetch("values")
    assert_equal [["infinity", "-infinity", -(2**31), 0]] + ([["infinity", "-infinity", -last - 1, 0]] * 3),
                 read.fetch("duckdb").fetch("values")
    assert_equal({ "day" => "DATE", "us" => "TIMESTAMP WITH TIME ZONE", "wall" => "TIMESTAMP", "ns" => "TIMESTAMPTZ_NS" },
                 InteropHelper.types(read.fetch("duckdb")))
    # The statistics hold the same numbers, and pyarrow reads them back.
    assert_equal [[-(2**31), (2**31) - 1]] + ([[-last - 1, last]] * 3),
                 chunks(read.fetch("pyarrow"))[0].values.map { |chunk| chunk.values_at("min", "max") }
    assert_equal [Date.jd(EPOCH_JD - (2**31)), Date.jd(EPOCH_JD + (2**31) - 1)],
                 file.row_groups[0]["day"].statistics.then { |found| [found.min, found.max] }
  end

  # A millisecond column holds moments 292 million years from the epoch.
  # DuckDB reads milliseconds into microseconds, which end 292 thousand
  # years from it, and gives up on a file with a moment past that. This
  # is DuckDB's range and nothing the file can help: parket and pyarrow
  # read every moment. (No other test here writes such a moment, and the
  # random files that DuckDB reads in write_property_test.rb have none.)
  def test_duckdb_does_not_read_milliseconds_past_its_microseconds
    furthest = ((2**63) - 1) / 1000
    rows = [furthest, furthest + 1, -furthest - 1, (2**63) - 1, -(2**63)].map { |count| [self.class.at(count, 1000)] }
    paths = rows.each_index.map { |index| File.join(@dir, "ms#{index}.parquet") }
    rows.zip(paths) { |row, path| Parket.write(path, schema: { at: "timestamp(ms, UTC) not null" }) { |w| w << row } }
    reads = interop_read(paths)

    rows.zip(paths, reads).each_with_index do |(row, path, read), index|
      assert_equal [row], Parket.open(path) { |f| f.each_row(as: :array).to_a }
      assert_equal [[InteropHelper.count(row[0], "ms")]], read.fetch("pyarrow").fetch("values"), index
    end
    refused = "ConversionException: Conversion Error: Could not convert Timestamp(MS) to Timestamp(US)"

    # The largest count of all is an infinity in milliseconds as well.
    assert_equal [[[furthest * 1000]], nil, nil, [["infinity"]], nil], reads.map { |read| read.fetch("duckdb")["values"] }
    assert_equal [nil, refused, refused, nil, refused], reads.map { |read| read.fetch("duckdb")["error"] }
  end

  # --- float statistics -------------------------------------------------------

  # FLOAT STATISTICS. An open question, pinned here as it is today.
  #
  # arrow-rs 60.2 declares the order of the statistics of every FLOAT and
  # DOUBLE column as IEEE_754_TOTAL_ORDER, the order that parquet-format
  # 2.13 added and recommends for them, and has no setting for the order
  # of before, TYPE_ORDER. In that order -0.0 comes before 0.0, the
  # bounds of a chunk are its smallest and its largest number that is no
  # NaN, and a count says how many NaN it has besides (`nan_count`).
  #
  # DuckDB 2.0.1 reads all of it: it skips row groups by the bounds, and
  # finds the row group that has a NaN by the count, where it loses the
  # NaN of a file that pyarrow wrote in the old order. pyarrow 26.0.1
  # does not know the order, and does what the format tells a reader to
  # do with an order it does not know: it ignores the bounds. So pyarrow
  # reads every value of such a file and prunes nothing by a float
  # column.
  #
  # Should parket write float statistics that pyarrow 26 can prune by?
  # It cannot with arrow-rs 60.2, short of rewriting the footer. This
  # test fails when one of the three changes what it does: a release of
  # arrow-rs, of DuckDB or of pyarrow.
  def test_float_statistics_are_in_the_total_order
    nan = Float::NAN
    groups = [[1.5, -2.5, nil, 3.25], [-0.0, -0.0, -0.0, -0.0], [0.0, 0.0, 0.0, 0.0], [-0.0, 0.0, nan, nil], [nan, nan, nil, nan],
              [-9.0, nan, -0.0, -1.0], [0.0, 7.0, 8.5, 2.0], [Float::INFINITY, 1.0, nil, 2.0], [-Float::INFINITY, -1.0, -2.0, -3.0],
              [nil, nil, nil, nil], [40.0, 41.0, 42.0, 43.5]]
    rows = groups.flatten.each_with_index.map { |value, index| [index, value, value] }
    file = Parket.write(@out, schema: { id: "int64 not null", d: :float64, f: :float32 }, row_group_rows: 4) { |w| w.append_rows(rows) }
    bytes = File.binread(@out)
    footer = RawFooter.read(bytes)

    # What is in the file. The order of each column:
    assert_equal %i[type_order ieee_754_total_order ieee_754_total_order], footer.column_orders
    packed = { "d" => "E", "f" => "e" }
    footer.row_groups.zip(groups).each_with_index do |(chunks, values), group|
      numbers = values.compact.reject(&:nan?)
      chunks.last(2).each do |chunk|
        found = chunk.statistics
        where = "#{chunk.path}, row group #{group}"

        # The fields of before, `min` and `max`, are not written at all.
        # A chunk of nothing but nulls has no bounds, and no count of
        # its NaN either, where the format asks for one in every chunk
        # of this order: a reader then has to take it that there may be
        # some, and finds none among no values.
        if values.compact.empty?
          assert_equal({ is_max_value_exact: false, is_min_value_exact: false, null_count: values.size }, found, where)
          next
        end
        assert_equal %i[is_max_value_exact is_min_value_exact max_value min_value nan_count null_count], found.keys.sort, where
        assert_equal [values.count(nil), values.compact.count(&:nan?)], found.values_at(:null_count, :nan_count), where

        bounds = found.values_at(:min_value, :max_value).map { |bound| bound.unpack1(packed.fetch(chunk.path)) }
        if numbers.empty?
          # Nothing but NaN: the bounds are NaN, which is how a reader of
          # a page index, which has no count of values, is told.
          assert bounds.all?(&:nan?), where
        else
          # In the total order: -0.0 is the smallest of the zeros.
          assert_equal tagged(numbers.minmax_by { |value| rank(value, file.schema["d"]) }), tagged(bounds), where
        end
      end
      # The pages have no statistics in their headers; the page index
      # has them, with the NaN of each page counted as well.
      chunks.each do |chunk|
        headers = RawFooter.page_headers(bytes, chunk)

        assert_equal [:data_page], headers.map { |header| header[:type] }.uniq - [:dictionary_page], chunk.path
        assert_equal [nil], headers.map { |header| header[:statistics] }.uniq, chunk.path
        refute_nil chunk.column_index, chunk.path
      end
    end

    # parket's reader gives the bounds, and none where they are NaN.
    expected = groups.map { |values| bounds(values, file.schema["d"]) }

    assert_equal tagged(expected), tagged(file.row_groups.map { |group| group["d"].statistics.then { |found| [found.min, found.max] } })
    assert_equal tagged(expected), tagged(file.row_groups.map { |group| group["f"].statistics.then { |found| [found.min, found.max] } })

    # Predicates, each with what it means for a value that is not null.
    # To DuckDB a NaN is larger than every number and equal to itself,
    # and either zero is zero.
    above = ->(limit) { ->(value) { value.nan? || value > limit } }
    below = ->(limit) { ->(value) { !value.nan? && value < limit } }
    predicates = {
      "d > 40" => above.call(40), "d < -2" => below.call(-2), "d = 0" => ->(value) { value.zero? }, "d = -0.0" => ->(value) { value.zero? },
      "d < 0" => below.call(0), "d > 100" => above.call(100), "isnan(d)" => ->(value) { value.nan? },
      "d >= 3.25 AND d <= 7" => ->(value) { value >= 3.25 && value <= 7 }, "f > 40" => above.call(40), "f < 0" => below.call(0),
      "d = 'infinity'::DOUBLE" => ->(value) { value == Float::INFINITY }
    }
    wheres = predicates.keys
    read, = interop_read({ path: @out, where: wheres })

    assert_read_alike(read, file.schema, rows)
    # pyarrow: the nulls of every chunk, and no bound of any.
    assert_equal(groups.map { |values| [nil, nil, values.count(nil)] } * 2,
                 %w[d f].flat_map { |name| chunks(read.fetch("pyarrow")).map { |group| group.fetch(name).values_at("min", "max", "null_count") } })
    assert_equal [[0, 3], [4, 7]], chunks(read.fetch("pyarrow")).first(2).map { |group| group.fetch("id").values_at("min", "max") }
    # DuckDB: the bounds of every chunk, but for a bound that is an
    # infinity, which it has and prints nothing for.
    printed = expected.map { |pair| pair.map { |bound| InteropHelper.float_hex(bound) unless bound.nil? || bound.infinite? } }

    assert_equal printed * 2, %w[d f].flat_map { |name| chunks(read.fetch("duckdb")).map { |group| group.fetch(name).values_at("min", "max") } }
    assert_equal(["3.25", "-0.0", "0.0", "0.0", nil, "-0.0", "8.5", nil, "-1.0", nil, "43.5"],
                 chunks(read.fetch("duckdb")).map { |group| group.fetch("d").fetch("max_text") })

    # And DuckDB prunes by them, to the rows that a scan of everything
    # finds: no NaN is lost, which the count of them is for.
    found = read.fetch("duckdb").fetch("prune").to_h { |pruned| [pruned.fetch("where"), pruned] }

    assert_equal(predicates.transform_values { |predicate| rows.each_index.select { |index| rows[index][1] && predicate.call(rows[index][1]) } },
                 found.transform_values { |pruned| pruned.fetch("row_numbers") })
    assert_equal [14, 16, 17, 19, 21, 28, 41, 42, 43], found.fetch("d > 40").fetch("row_numbers")
    assert_equal [14, 16, 17, 19, 21], found.fetch("isnan(d)").fetch("row_numbers")
    # The row groups it reads, of eleven. Never the one of nothing but
    # nulls. Always the three whose bounds it does not go by: the two
    # with an infinity and the one of nothing but NaN. Of the other
    # seven, those whose bounds or whose count of NaN let the predicate
    # in: "d > 100" is in no bounds, and reads the two that have a NaN.
    assert_equal 11, read.fetch("duckdb").fetch("num_row_groups")
    assert_equal({ "d > 40" => 6, "d < -2" => 5, "d = 0" => 9, "d = -0.0" => 9, "d < 0" => 5, "d > 100" => 5, "isnan(d)" => 5,
                   "d >= 3.25 AND d <= 7" => 5, "f > 40" => 6, "f < 0" => 5, "d = 'infinity'::DOUBLE" => 3 },
                 found.transform_values { |pruned| pruned.fetch("row_groups_scanned") })
  end

  # --- times between two counts, and clocks without a zone -----------------

  # A Time has nanoseconds and a column a unit: what is below the unit is
  # dropped, towards the earlier count, also before the epoch. And a
  # column without a zone stores what the clock of the Time reads at its
  # own offset. Both engines find the counts that parket's reader finds.
  def test_times_are_floored_to_the_unit_and_read_at_their_own_offset
    schema = { ms: "timestamp(ms, UTC)", us: "timestamp(us, UTC)", ns: "timestamp(ns, UTC)", wall_ms: "timestamp(ms)",
               wall_us: "timestamp(us)", wall_ns: "timestamp(ns)" }
    times = [Time.at(0, 1_999_999, :nsec, in: "UTC"), Time.at(-1, 999_999_999, :nsec, in: "UTC"), Time.at(-1, 1, :nsec, in: "+08:00"),
             Time.at(1_772_000_000, 999_999_999, :nsec, in: "-03:30"), Time.at(-2_000_000_000, 500, :nsec, in: "+05:45"),
             Time.at(Rational(-1, 3), in: "UTC"), Time.new(2026, 3, 8, 2, 30, 0.123456789r, "-08:00")]
    Parket.write(@out, schema:) { |w| times.each { |time| w << ([time] * 6) } }
    nanos = times.map { |time| (time.to_i * SECOND) + time.nsec }
    clocks = times.zip(nanos).map { |time, count| count + (time.utc_offset * SECOND) }
    expected = [nanos.map { |count| count.div(1_000_000) }, nanos.map { |count| count.div(1000) }, nanos,
                clocks.map { |count| count.div(1_000_000) }, clocks.map { |count| count.div(1000) }, clocks]

    # 1,999,999 ns, a nanosecond before the epoch, and a second less a
    # nanosecond before it on a clock that is eight hours ahead.
    assert_equal [[1, -1, -1000], [1999, -1, -1_000_000], [1_999_999, -1, -999_999_999], [1, -1, 28_799_000],
                  [1999, -1, 28_799_000_000], [1_999_999, -1, 28_799_000_000_001]], expected.map { |counts| counts.first(3) }
    assert_equal expected, Parket.open(@out) { |f| f.schema.map { |field| f.column(field.name).to_buffer.to_a } }
    read, = interop_read(@out)

    assert_equal expected, read.fetch("pyarrow").fetch("values")
    # DuckDB has the milliseconds as microseconds.
    assert_equal [expected[0].map { |count| count * 1000 }, expected[1], expected[2], expected[3].map { |count| count * 1000 }, expected[4],
                  expected[5]], read.fetch("duckdb").fetch("values")
    assert_equal ["TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ_NS", "TIMESTAMP", "TIMESTAMP", "TIMESTAMP_NS"],
                 InteropHelper.types(read.fetch("duckdb")).values
    assert_equal ["timestamp[ms, tz=UTC]", "timestamp[us, tz=UTC]", "timestamp[ns, tz=UTC]", "timestamp[ms]", "timestamp[us]",
                  "timestamp[ns]"], InteropHelper.types(read.fetch("pyarrow")).values
  end

  # --- time zones ------------------------------------------------------------

  ZONED = { id: "int32 not null", seen: "timestamp(us, UTC) not null", wall: "timestamp(us) not null", day: "date not null" }.freeze

  # An hour apart for four days from 2026-03-07 00:00 UTC: the night in
  # which America/Los_Angeles skips an hour is among them.
  ZONED_FIRST = Time.utc(2026, 3, 7).to_i
  ZONED_ROWS = 96

  # A session of DuckDB in a zone that is not UTC reads the same
  # instants and the same clock readings, and its own notion of a day
  # selects the rows of that day in its zone: nothing in the file moved.
  def test_duckdb_reads_the_same_in_every_time_zone
    rows = Array.new(ZONED_ROWS) do |index|
      time = Time.at(ZONED_FIRST + (index * 3600), in: "UTC")
      [index, time, time, Date.new(2026, 3, 7) + (index / 24)]
    end
    file = Parket.write(@out, schema: ZONED, row_group_rows: 24) { |w| w.append_rows(rows) }
    # A literal without a zone is a moment in the zone of the session for
    # a column of instants, and a reading of the clock for the other.
    wheres = ["seen >= TIMESTAMPTZ '2026-03-08 00:00:00' AND seen < TIMESTAMPTZ '2026-03-09 00:00:00'",
              "wall >= TIMESTAMP '2026-03-08 00:00:00' AND wall < TIMESTAMP '2026-03-09 00:00:00'", "seen::DATE = DATE '2026-03-08'",
              "day = DATE '2026-03-08'", "seen = TIMESTAMPTZ '2026-03-08 10:00:00+00'"]
    # The hours of 2026-03-08 in each zone, as hours after the first row:
    # the day is 23 hours long in Los Angeles.
    days = { "UTC" => (24...48), "Asia/Taipei" => (16...40), "America/Los_Angeles" => (32...55), "Asia/Kathmandu" => (19...43) }
    days.each do |zone, hours|
      read, = interop_read({ path: @out, where: wheres }, time_zone: zone)

      assert_read_alike(read, file.schema, rows, zone)
      found = read.fetch("duckdb").fetch("prune").map { |pruned| pruned.fetch("row_numbers") }
      # Kathmandu is 5:45 ahead: its day starts between two rows.
      local = hours.to_a

      assert_equal [local, (24...48).to_a, local, (24...48).to_a, [34]], found, zone
      assert_equal [[rows[0][1].to_i * 1_000_000, rows[23][1].to_i * 1_000_000]] * 2,
                   chunks(read.fetch("duckdb"))[0].values_at("seen", "wall").map { |chunk| chunk.values_at("min", "max") }, zone
    end
  end

  # ARGV: the file. Writes ZONED_ROWS rows from objects that are in the
  # zone of the process, whatever TZ says it is: Times made of an instant
  # and Times made of a clock reading, and Dates.
  LOCAL_WRITER = <<~'RUBY'
    require "parket"

    first = Integer(ARGV[1])
    rows = Array.new(Integer(ARGV[2])) do |index|
      instant = Time.at(first + (index * 3600))
      reading = Time.at(first + (index * 3600), in: "UTC")
      [index, instant, Time.new(reading.year, reading.month, reading.day, reading.hour, 0, 0, instant.utc_offset),
       Date.new(2026, 3, 7) + (index / 24)]
    end
    schema = { id: "int32 not null", seen: "timestamp(us, UTC) not null", wall: "timestamp(us) not null", day: "date not null" }
    Parket.write(ARGV[0], schema:, row_group_rows: 24) { |w| w.append_rows(rows) }
    puts [rows[40][1].zone, rows[40][1].utc_offset, rows[40][1].hour].join(" ")
  RUBY

  # The zone of the process that writes is no part of the file: a Time
  # is its instant in a column of instants, a Date its day, and a Time
  # in a column without a zone the reading of its own clock. Written
  # under three settings of TZ, from Times in the zone of the process,
  # the file is the same bytes, and they are those of the rows in UTC.
  def test_the_zone_of_the_writing_process_is_not_in_the_file
    rows = Array.new(ZONED_ROWS) do |index|
      time = Time.at(ZONED_FIRST + (index * 3600), in: "UTC")
      [index, time, time, Date.new(2026, 3, 7) + (index / 24)]
    end
    Parket.write(@out, schema: ZONED, row_group_rows: 24) { |w| w.append_rows(rows) }
    zones = { "UTC" => "UTC 0 16", "Asia/Taipei" => "CST 28800 0", "America/Los_Angeles" => "PDT -25200 9" }
    paths = zones.map do |zone, said|
      path = File.join(@dir, "#{zone.tr("/", "-")}.parquet")
      output, status = run_ruby(LOCAL_WRITER, path, ZONED_FIRST, ZONED_ROWS, env: { "TZ" => zone })

      assert_predicate status, :success?, output
      # The process was in that zone: row 40 is 16:00 UTC on the 8th.
      assert_equal said, output.strip, zone
      assert_equal File.binread(@out), File.binread(path), "written under TZ=#{zone}"
      path
    end
    interop_read(paths, time_zone: "America/Los_Angeles").each do |read|
      assert_read_alike(read, Parket::Schema.new(ZONED), rows, read.fetch("path"))
    end
  end

  # --- no rows, and many row groups --------------------------------------------

  # A file of no rows has no row group, and is a file all the same: the
  # columns with their types, and the metadata.
  def test_a_file_of_no_rows_reads_in_duckdb_and_pyarrow
    untouched = File.join(@dir, "untouched.parquet")
    file = Parket.write(untouched, schema: ALL, metadata: { "rows" => "none" }) { |w| w }
    Parket.write(@out, schema: ALL, metadata: { "rows" => "none" }) do |w|
      w.append_rows([])
      w.append_batch(Array.new(ALL.size) { [] })
    end

    assert_equal File.binread(untouched), File.binread(@out)
    assert_equal [0, 0, []], [file.num_rows, file.num_row_groups, file.row_groups]
    read, = interop_read(@out)

    assert_read_alike(read, file.schema, [])
    engines(read).each do |name, engine|
      assert_equal [0, 0, []], engine.values_at("num_rows", "num_row_groups", "row_groups"), name
      assert_equal [[]] * ALL.size, engine.fetch("values"), name
      assert_equal({ "rows" => "none" }, engine.fetch("metadata"), name)
    end
    # The footer says what order the bounds of each column would be in.
    assert_equal ALL.size, RawFooter.read(File.binread(@out)).column_orders.size
  end

  # More row groups than the 16 bits a row group's number in the file has
  # room for. arrow-rs then writes no number for any, which the format
  # allows, and both engines read every row group in its place.
  #
  # One column, to keep it short: every row group is a line of what an
  # engine reports, and a tenth of a second of DuckDB's time for every
  # thousand of them in each of its queries.
  def test_a_file_of_more_row_groups_than_can_be_numbered
    count = 32_770
    file = Parket.write(@out, schema: { id: "int32 not null" }, row_group_rows: 1) { |w| w.append_rows(Array.new(count) { |index| [index] }) }

    assert_equal [count, count], [file.num_rows, file.num_row_groups]
    assert_equal [nil], RawFooter.read(File.binread(@out)).ordinals.uniq
    read, = interop_read({ path: @out, offset: count - 5 })
    engines(read).each do |name, engine|
      assert_equal [count, count], engine.values_at("num_rows", "num_row_groups"), name
      assert_equal [((count - 5)...count).to_a], engine.fetch("values"), name
      assert_equal [1], engine.fetch("row_groups").map { |group| group.fetch("num_rows") }.uniq, name
      assert_equal((0...count).map { |index| [0, index, index] },
                   engine.fetch("row_groups").map { |group| group.fetch("columns")[0].values_at("null_count", "min", "max") }, name)
    end
  end

  # A few thousand row groups of a few rows, as a job that flushes often
  # writes them, with every kind of column: the values in order, and the
  # bounds of every row group.
  def test_a_file_of_many_small_row_groups
    rows = Array.new(3000) { |index| paid_row(index) }
    file = Parket.write(@out, schema: PAID, row_group_rows: 3) { |w| rows.each_slice(7) { |slice| w.append_rows(slice) } }

    assert_equal 1000, file.num_row_groups
    # Each with its number in the file, as long as there is room for it.
    assert_equal (0...1000).to_a, RawFooter.read(File.binread(@out)).ordinals
    read, = interop_read(@out)

    assert_read_alike(read, file.schema, rows)
    assert_statistics(read, file, rows)
  end

  # --- times of day, UUIDs and fixed_binary -------------------------------

  FIXED = {
    "id" => "int64 not null", "at_ms" => "time(ms)", "at_us" => "time(us) not null", "at_ns" => "time(ns)",
    "uuid" => "uuid", "key" => "uuid not null", "code" => "fixed_binary(3) not null", "digest" => "fixed_binary(20)",
    "bound" => "fixed_binary(64)"
  }.freeze

  # Bytes that DuckDB prints as what they are, `\xNN`, each of them:
  # none is a character it would print instead.
  UNPRINTED = [0x00, 0x01, 0x7F, 0x80, 0x90, 0xFE, 0xFF].freeze

  # Rows whose keys rise, for a predicate to prune by, with nulls in the
  # columns that take them, times of day up to the last of each unit, and
  # bytes on both sides of the one that a signed comparison gets wrong.
  def fixed_row(index)
    high = UNPRINTED[index % 7]
    [index, ((index * 7919) % 86_400_000 * 1_000_000 unless (index % 6).zero?),
     index == 5 ? 86_399_999_999_000 : (index * 104_729) % 86_400_000_000 * 1000,
     (index == 9 ? 86_399_999_999_999 : (index * 1_299_709) % 86_400_000_000_000 unless (index % 4).zero?),
     (format("%02x%06x-%04x-4000-8000-%012x", high, index, index % 65_536, index * 11) unless (index % 5).zero?),
     format("%08x-0000-4000-8000-%012x", index * 1000, index), [high, index % 256, 255 - (index % 256)].pack("C*"),
     ([index, index * 3, index * 5, index * 7, index * 11].pack("N*") unless (index % 7).zero?),
     (high.chr * 64 unless (index % 9).zero?)]
  end

  def test_times_uuids_and_fixed_binary_read_in_duckdb_and_pyarrow
    rows = Array.new(3000) { |index| fixed_row(index) }
    file = Parket.write(@out, schema: FIXED, row_group_rows: 1000, metadata: { "made" => "by the test" }) do |w|
      w.append_rows(rows)
    end
    Parket.open(@out) do |f|
      assert_equal rows.map { |row| row[0, 6] + row[6, 3].map { |cell| cell&.b } }, f.each_row(as: :array).to_a
    end
    # The same file from columns, with the times of day as the buffers
    # Parket::Buffer.for makes of their counts.
    packed = File.join(@dir, "packed.parquet")
    Parket.write(packed, schema: FIXED, row_group_rows: 1000, metadata: { "made" => "by the test" }) do |w|
      columns = rows.transpose
      validity = ->(cells) { [cells.map { |cell| cell.nil? ? "0" : "1" }.join].pack("b*") }
      columns[1] = Parket::Buffer.for(:int32, columns[1].map { |nanos| nanos.to_i / 1_000_000 }.pack("l<*"), validity: validity.call(columns[1]))
      columns[2] = Parket::Buffer.for(:int64, columns[2].map { |nanos| nanos / 1000 }.pack("q<*"))
      columns[3] = Parket::Buffer.for(:int64, columns[3].map(&:to_i).pack("q<*"), validity: validity.call(columns[3]))
      w.append_batch(columns)
    end

    assert_equal File.binread(@out), File.binread(packed)

    last_key = "'#{rows[2000][5]}'::UUID"
    read, = interop_read({ path: @out, where: ["key >= #{last_key}", "key < #{last_key}", "at_ns = TIME_NS '23:59:59.999999999'",
                                               "code >= '\\xFF'::BLOB"] })

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      assert_equal 3, engine.fetch("num_row_groups"), name
      assert_equal({ "made" => "by the test" }, engine.fetch("metadata"), name)
      assert_equal [1000] * 3, engine.fetch("row_groups").map { |group| group.fetch("num_rows") }, name
    end
    # The statistics: the smallest and the largest value of every chunk,
    # in the order of the values, and how many are null.
    assert_statistics(read, file, rows)
    # As DuckDB prints them, where it prints a byte as what it is.
    rows.each_slice(1000).with_index do |slice, group|
      file.schema.each_with_index do |field, position|
        smallest, largest = bounds(slice.map { |row| row[position] }, field)
        duckdb = chunks(read.fetch("duckdb"))[group].fetch(field.name)
        case field.type
        when :uuid then assert_equal [smallest, largest], duckdb.values_at("min_text", "max_text"), field.name
        when :fixed_binary
          next unless [smallest, largest].all? { |bound| bound.bytes.all? { |byte| UNPRINTED.include?(byte) } }

          assert_equal([smallest, largest].map { |bound| bound.unpack("C*").map { |byte| format("\\x%02X", byte) }.join },
                       duckdb.values_at("min_text", "max_text"), field.name)
        end
      end
    end
    # And DuckDB goes by them: a row group is read where a value can be.
    counts = read.fetch("duckdb").fetch("prune").map { |pruned| pruned.values_at("row_groups_scanned", "rows_matched") }

    assert_equal [[1, 1000], [2, 2000], [1, 1], [3, rows.count { |row| row[6].getbyte(0) == 0xFF }]], counts
  end

  # Bytes compare as numbers without a sign: 0x80 comes after 0x7F, in
  # the values of a UUID and of a fixed_binary column alike, and the
  # bounds of a chunk are the first and the last in that order.
  def test_the_bounds_of_bytes_are_in_the_order_of_bytes_without_a_sign
    firsts = [0x7F, 0x80, 0x00, 0xFF, 0x01, 0xFE]
    rows = firsts.map { |first| [format("%02x000000-0000-4000-8000-000000000000", first), [first, 0].pack("C*"), [first].pack("C") * 64] }
    file = Parket.write(@out, schema: { u: "uuid not null", f: "fixed_binary(2) not null", w: "fixed_binary(64) not null" }) do |w|
      w.append_rows(rows)
    end

    assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000],
                  ["\x00\x00".b, "\xFF\x00".b], [("\x00" * 64).b, ("\xFF" * 64).b]],
                 file.row_groups[0].columns.map { |chunk| [chunk.statistics.min, chunk.statistics.max] }
    read, = interop_read({ path: @out, where: ["u > '7f000000-0000-4000-8000-000000000000'::UUID", "f > '\\x7F\\x00'::BLOB",
                                               "w < '\\x01'::BLOB"] })

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000], %w[0000 ff00],
                    ["00" * 64, "ff" * 64]], chunks(engine)[0].values.map { |chunk| chunk.values_at("min", "max") }, name
    end
    assert_equal [%w[00000000-0000-4000-8000-000000000000 ff000000-0000-4000-8000-000000000000], ['\x00\x00', '\xFF\x00'],
                  ['\x00' * 64, '\xFF' * 64]],
                 chunks(read.fetch("duckdb"))[0].values.map { |chunk| chunk.values_at("min_text", "max_text") }
    assert_equal [3, 3, 1], read.fetch("duckdb").fetch("prune").map { |pruned| pruned.fetch("rows_matched") }
  end

  # A fixed_binary column of more than 64 bytes is written without
  # statistics: arrow-rs would cut its bounds to 64 bytes, and pyarrow 26
  # ends the process over a file with such a bound, before it reads a
  # row. Both engines read the column, and neither finds a bound.
  def test_a_fixed_binary_column_of_more_than_64_bytes_is_read_by_both
    widths = [64, 65, 100, 1000]
    schema = widths.to_h { |width| ["w#{width}", "fixed_binary(#{width})"] }
    rows = Array.new(300) { |index| widths.map { |width| (index % 13).zero? ? nil : UNPRINTED[index % 7].chr * width } }
    file = Parket.write(@out, schema:, row_group_rows: 100) { |w| w.append_rows(rows) }
    read, = interop_read(@out)

    assert_read_alike(read, file.schema, rows)
    engines(read).each do |name, engine|
      bounded = chunks(engine).map { |group| group.transform_values { |chunk| !chunk["null_count"].nil? } }

      assert_equal [{ "w64" => true, "w65" => false, "w100" => false, "w1000" => false }] * 3, bounded, name
      assert_equal [["00" * 64, "ff" * 64]] * 3, chunks(engine).map { |group| group.fetch("w64").values_at("min", "max") }, name
      assert_equal [[nil, nil]] * 3, chunks(engine).map { |group| group.fetch("w100").values_at("min", "max") }, name
    end
    assert_equal [[nil, nil]] * 3, chunks(read.fetch("duckdb")).map { |group| group.fetch("w100").values_at("min_text", "max_text") }
  end

  # A string of more than 64 bytes is cut in the statistics: the bound of
  # the smallest to its first 64 bytes, and that of the largest to 64
  # bytes of which the last is raised, so that both are still bounds.
  # Both engines find them and DuckDB says they are no values; a
  # predicate that only the rest of the strings could decide reads every
  # row group.
  def test_long_strings_are_bounds_in_duckdb_and_pyarrow
    rows = Array.new(300) { |index| [index, "#{"common prefix " * 5}#{format("%05d", index)}", format("%05d", index)] }
    file = Parket.write(@out, schema: { id: "int32 not null", long: "string not null", short: "string not null" }, row_group_rows: 100) do |w|
      w.append_rows(rows)
    end
    read, = interop_read({ path: @out, where: ["long = '#{rows[150][1]}'", "short = '00150'"] })
    cut = ("common prefix " * 5)[0, 64]
    raised = "#{cut[0, 63]}#{cut[63].succ}"

    assert_read_alike(read, file.schema, rows)
    assert_equal 70, cut.bytesize + 6
    engines(read).each do |name, engine|
      assert_equal [[cut, raised]] * 3, chunks(engine).map { |group| group.fetch("long").values_at("min", "max") }, name
      assert_equal [%w[00000 00099], %w[00100 00199], %w[00200 00299]],
                   chunks(engine).map { |group| group.fetch("short").values_at("min", "max") }, name
    end
    assert_equal [[false, false]] * 3, chunks(read.fetch("duckdb")).map { |group| group.fetch("long").values_at("min_exact", "max_exact") }
    assert_equal([[cut, raised, false, false]] * 3,
                 file.row_groups.map { |group| group["long"].statistics.then { |found| [found.min, found.max, found.min_exact?, found.max_exact?] } })
    assert_equal [[[150], 3], [[150], 1]],
                 read.fetch("duckdb").fetch("prune").map { |pruned| pruned.values_at("row_numbers", "row_groups_scanned") }
  end

  # --- the options of Parket.write ----------------------------------------

  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(1000) { |index| [index, (index % 11).zero? ? nil : "name-#{index % 7}"] }.freeze

  # Writes ROWS with each of +variants+, a Hash of a name to the options
  # of a file, reads all the files in one go, and yields the name, the
  # WrittenFile and what the engines read of each.
  def each_variant(variants)
    files = variants.to_h do |name, options|
      path = File.join(@dir, "#{name}.parquet")
      [name, [path, Parket.write(path, schema: SCHEMA, **options) { |w| w.append_rows(ROWS) }]]
    end
    files.zip(interop_read(*files.each_value.map(&:first))) do |(name, (path, file)), read|
      assert_read_alike(read, file.schema, ROWS)
      yield name, file, read, path
    end
  end

  def test_every_codec_and_level_is_read_by_both_engines
    variants = CODECS.keys.to_h { |codec| [codec.to_s, { compression: codec }] }
    variants.update("default" => {}, "zstd-19" => { compression: :zstd, compression_level: 19 },
                    "zstd-fast" => { compression: :zstd, compression_level: -7 },
                    "gzip-9" => { compression: "gzip", compression_level: 9 }, "gzip-0" => { compression: :gzip, compression_level: 0 },
                    "brotli-11" => { compression: :brotli, compression_level: 11 })
    each_variant(variants) do |name, _file, read|
      codec = name == "default" ? :zstd : name[/\A[a-z0-9_]+?(?=-|\z)/].to_sym

      assert_equal [{ "id" => CODECS.fetch(codec)[0], "name" => CODECS.fetch(codec)[0] }],
                   chunks(read.fetch("duckdb")).map { |group| group.transform_values { |chunk| chunk.fetch("compression") } }, name
      assert_equal [{ "id" => CODECS.fetch(codec)[1], "name" => CODECS.fetch(codec)[1] }],
                   chunks(read.fetch("pyarrow")).map { |group| group.transform_values { |chunk| chunk.fetch("compression") } }, name
    end
  end

  # The statistics, the encodings and the row groups the options ask for,
  # as each engine reports them, and as parket's reader does.
  def test_statistics_encodings_and_row_groups_are_what_the_options_say
    plain_dictionary = %w[PLAIN RLE_DICTIONARY]
    names = %w[PLAIN RLE RLE_DICTIONARY]
    variants = {
      "default" => [{}, { "id" => %w[DELTA_BINARY_PACKED], "name" => names }, true],
      "unbounded" => [{ statistics: false }, { "id" => %w[DELTA_BINARY_PACKED], "name" => names }, false],
      "dictionaries" => [{ dictionary: true }, { "id" => plain_dictionary, "name" => names }, true],
      "direct" => [{ dictionary: false }, { "id" => %w[DELTA_BINARY_PACKED], "name" => %w[PLAIN RLE] }, true],
      "named" => [{ dictionary: { id: true, "name" => false } }, { "id" => plain_dictionary, "name" => %w[PLAIN RLE] }, true],
      "plain" => [{ delta: false }, { "id" => %w[PLAIN], "name" => names }, true],
      "plainest" => [{ delta: false, dictionary: { name: false }, statistics: false },
                     { "id" => %w[PLAIN], "name" => %w[PLAIN RLE] }, false]
    }
    each_variant(variants.transform_values { |options, _, _| options.merge(row_group_rows: 400) }) do |name, file, read|
      _options, encodings, bounded = variants.fetch(name)
      engines(read).each do |engine_name, engine|
        found = chunks(engine)

        assert_equal [400, 400, 200], engine.fetch("row_groups").map { |group| group.fetch("num_rows") }, [name, engine_name]
        assert_equal [encodings] * 3, found.map { |group| group.transform_values { |chunk| chunk.fetch("encodings").sort } },
                     [name, engine_name]
        # What parket's own reader says of the same chunks.
        assert_equal(file.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.encodings.map { |e| e.to_s.upcase }.sort] } },
                     found.map { |group| group.transform_values { |chunk| chunk.fetch("encodings").sort } }, [name, engine_name])
        nulls = ROWS.each_slice(400).map { |slice| { "id" => 0, "name" => slice.count { |row| row[1].nil? } } }
        ids = ROWS.each_slice(400).map { |slice| slice.map(&:first).minmax }

        assert_equal bounded ? nulls : [{ "id" => nil, "name" => nil }] * 3,
                     found.map { |group| group.transform_values { |chunk| chunk.fetch("null_count") } }, [name, engine_name]
        assert_equal bounded ? ids : [[nil, nil]] * 3, found.map { |group| group.fetch("id").values_at("min", "max") }, [name, engine_name]
        assert_equal bounded ? [%w[name-0 name-6]] * 3 : [[nil, nil]] * 3,
                     found.map { |group| group.fetch("name").values_at("min", "max") }, [name, engine_name]
      end
      assert_equal bounded ? ROWS.each_slice(400).map { |slice| slice.map(&:first).minmax.map(&:to_s) } : [[nil, nil]] * 3,
                   chunks(read.fetch("duckdb")).map { |group| group.fetch("id").values_at("min_text", "max_text") }, name
    end
  end

  # The key-value metadata and the rest of the footer: what was given
  # and nothing else, no Arrow schema among it.
  def test_the_metadata_and_the_footer_are_what_the_options_say
    long = "v" * 100_000
    variants = { "none" => [{}, {}], "empty" => [{ metadata: {} }, {}],
                 "pairs" => [{ metadata: { export_version: "3", "ключ" => "значение", "empty" => "" } },
                             { "export_version" => "3", "ключ" => "значение", "empty" => "" }],
                 "threads" => [{ threads: 0, fsync: true, metadata: { "k" => "v" }, row_group_bytes: 4096 }, { "k" => "v" }],
                 # A value of any length, and of any text: what a JSON document of a manifest is.
                 "long" => [{ metadata: { "long" => long, "json" => %({"watermark":"2026-03-31T23:59:59.999999Z","tables":["a b","\u{1F600}"]}),
                                          "lines" => "one\ntwo\n", "key with spaces = and signs" => "x" } },
                            { "long" => long, "json" => %({"watermark":"2026-03-31T23:59:59.999999Z","tables":["a b","\u{1F600}"]}),
                              "lines" => "one\ntwo\n", "key with spaces = and signs" => "x" }] }
    each_variant(variants.transform_values(&:first)) do |name, file, read, path|
      engines(read).each do |engine_name, engine|
        assert_equal variants.fetch(name).last, engine.fetch("metadata"), [name, engine_name]
        assert_equal file.metadata, engine.fetch("metadata"), [name, engine_name]
        assert_equal "parket version #{Parket::VERSION} (parquet-rs version 60.2.0)", engine.fetch("created_by"), [name, engine_name]
        assert_equal file.num_row_groups, engine.fetch("num_row_groups"), [name, engine_name]
      end
      assert_equal [1, "1.0"], [read.fetch("duckdb").fetch("format_version"), read.fetch("pyarrow").fetch("format_version")], name
      # And as the bytes of the footer have it, with no reader between.
      footer = RawFooter.read(File.binread(path))

      assert_equal [1, ROWS.size, variants.fetch(name).last, %i[type_order type_order]],
                   [footer.version, footer.num_rows, footer.key_values, footer.column_orders], name
    end
  end

  # What a writer puts into its metadata while it writes is in the file
  # as what was given at the start is: a watermark known at the last row.
  def test_metadata_set_while_writing_reads_in_both_engines
    file = Parket.write(@out, schema: SCHEMA, metadata: { "export_version" => "3", "dropped" => "x" }) do |w|
      w.append_rows(ROWS)
      w.metadata[:watermark] = "2026-03-31T23:59:59.999999Z"
      w.metadata["export_version"] = "4"
      w.metadata.delete("dropped")
    end
    read, = interop_read({ path: @out, limit: 0 })
    engines(read).each do |name, engine|
      assert_equal({ "export_version" => "4", "watermark" => "2026-03-31T23:59:59.999999Z" }, engine.fetch("metadata"), name)
      assert_equal file.metadata, engine.fetch("metadata"), name
    end
  end
end
