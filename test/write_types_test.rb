# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "json"
require "tmpdir"

# What a date, a timestamp and a decimal column take, the number each
# stores for it, and what they refuse, with the class and the words of
# the refusal. These are the columns whose values are read by asking
# Ruby: `Date#jd`, the instant of a Time, the digits of a BigDecimal. So
# this is also where what is asked may answer anything: raise, call the
# writer, take the rows away.
#
# The columns that are read without a call (booleans, integers, floats,
# strings, binary) have their refusals in write_rows_test.rb. Three more
# that are read without one are here, with all that each takes and
# refuses: a time of day, a UUID and a fixed_binary column.
class WriteTypesTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # Every way of appending the values of one column.
  APPENDS = {
    "<<" => ->(w, values) { values.each { |value| w << [value] } },
    "append_rows" => ->(w, values) { w.append_rows(values.map { |value| [value] }) },
    "append_batch" => ->(w, values) { w.append_batch([values]) },
    "append_batch of a Hash" => ->(w, values) { w.append_batch({ c: values }) }
  }.freeze

  # Both ways a BigDecimal is read; see Parket._write_tuning.
  ROUTES = %i[to_s exponent].freeze

  def read_rows
    Parket.open(@out) { |f| f.each_row(as: :array).to_a }
  end

  # What a column of +type+ holds once +values+ were appended to it: what
  # the block makes of the reader, the same through every way of
  # appending.
  def written(type, values)
    seen = APPENDS.map do |shape, append|
      Parket.write(@out, schema: { "c" => type }) { |w| append.call(w, values) }
      [shape, Parket.open(@out) { |f| yield f }]
    end
    seen.each { |shape, found| assert_equal seen[0][1], found, shape }
    seen[0][1]
  end

  # The numbers the file stores for +values+ in a date or a timestamp
  # column of +type+.
  def stored(type, values)
    written(type, values) { |f| f.column("c").to_buffer.to_a }
  end

  # The values a reader makes of them.
  def read_back(type, values)
    written(type, values) { |f| f.column("c").to_a }
  end

  # The message of the error of appending +value+ to a writer of one
  # column of +type+: of +error_class+ and a Parket::RowError, for row 0
  # of column "c", the same through every way of appending, and with
  # nothing appended.
  def refused(type, value, error_class)
    errors = []
    Parket.write(@out, schema: { "c" => type }) do |w|
      APPENDS.each_value { |append| errors << assert_raises(error_class) { append.call(w, [value]) } }

      assert_equal 0, w.num_rows
    end
    errors.each do |error|
      assert_kind_of Parket::RowError, error
      assert_instance_of error_class, error
      assert_equal [0, "c"], [error.row, error.column]
      # A class without a name is named by where it is, and the collector
      # may move it between two appends.
      assert_equal errors[0].message.gsub(/0x\h+/, "0x"), error.message.gsub(/0x\h+/, "0x")
    end
    assert_empty read_rows
    errors[0].message
  end

  # Runs the block once for each way of reading a BigDecimal.
  def each_route
    ROUTES.each { |route| with_write_tuning(decimal_route: route) { yield route } }
  end

  # --- date -------------------------------------------------------------

  EPOCH = Date.new(1970, 1, 1)

  # A date is the day of its own calendar, counted from 1970-01-01. The
  # count here is by the difference of two Dates, which is not how the
  # writer comes by it.
  def test_a_date_is_stored_as_its_day
    dates = [
      EPOCH, Date.new(1970, 1, 2), Date.new(1969, 12, 31), Date.new(2024, 2, 29), Date.new(2000, 1, 1),
      Date.new(1, 1, 1), Date.new(-4712, 1, 1), Date.new(9999, 12, 31), Date.new(275_760, 9, 13),
      # The day before and the day of the reform of the calendar, and a
      # day that two calendars call by one name.
      Date.new(1582, 10, 4), Date.new(1582, 10, 15), Date.new(1000, 1, 1, Date::JULIAN),
      Date.new(1000, 1, 1, Date::GREGORIAN), Date.new(1700, 3, 1, Date::ENGLAND)
    ]

    assert_equal(dates.map { |date| (date - EPOCH).to_i }, stored("date", dates))
    assert_equal [0, 1, -1, 19_782, 10_957], stored("date", dates.first(5))
    assert_equal 1, stored("date", [Date.new(1582, 10, 4), Date.new(1582, 10, 15)]).then { |before, on| on - before }
    assert_equal dates, read_back("date", dates)
    assert_equal dates + [nil], read_back("date", dates + [nil])
  end

  # A DateTime is the day of its own clock, whatever day that is in UTC
  # or where the process runs.
  def test_a_date_time_is_stored_as_its_own_day
    moments = [
      DateTime.new(2026, 1, 2, 3, 0, 0, "+09:00"), DateTime.new(2026, 1, 2, 23, 0, 0, "-11:00"),
      DateTime.new(2026, 1, 2, 0, 0, 0), DateTime.new(2026, 1, 2, 23, 59, 59.999r, "+00:00")
    ]

    assert_equal [20_455] * 4, stored("date", moments)
    assert_equal [Date.new(2026, 1, 2)] * 4, read_back("date", moments)
  end

  def test_a_date_of_a_subclass_and_a_frozen_date
    dates = [Class.new(Date).new(2026, 11, 29), Date.new(2026, 11, 29).freeze]

    assert_equal [20_786, 20_786], stored("date", dates)
  end

  def test_what_a_date_column_refuses
    which_day = "; which zone's day? call to_date"
    { Time.at(0) => "Time#{which_day}", Time.utc(2026, 1, 1) => "Time#{which_day}",
      "2026-01-01" => "String; parse it first, as in Date.iso8601(text)", 20_000 => "Integer 20000",
      2**70 => "Integer 1180591620717411303424", 1.5 => "Float 1.5", :today => "Symbol", true => "true",
      [2026, 1, 1] => "Array", BigDecimal("20000") => "BigDecimal", Object.new => "Object" }.each do |value, got|
      assert_equal %(row 0, column "c" (date): expected a Date, got #{got}), refused("date", value, TypeError)
    end
    assert_equal 'row 0, column "c" (date not null): nil in a column that is not nullable',
                 refused("date not null", nil, TypeError)
  end

  # A date column holds the days an int32 counts. A Date goes on for
  # longer, past the Integers that Ruby keeps inline.
  def test_dates_out_of_range
    first = EPOCH - (2**31)
    last = EPOCH + ((2**31) - 1)

    assert_equal [-(2**31), (2**31) - 1], stored("date", [first, last])
    assert_equal [first, last], read_back("date", [first, last])
    [first - 1, last + 1, Date.new(10**20, 1, 1), Date.new(-(10**20), 1, 1)].each do |date|
      assert_equal 'row 0, column "c" (date): this Date is out of range for date, which holds the days within ' \
                   "2**31 of 1970-01-01", refused("date", date, RangeError)
    end
  end

  # `jd` is asked of a Date only, and is believed only an Integer.
  def test_a_date_whose_day_is_no_integer
    odd = Class.new(Date) { def jd = "today" }.new(2026, 1, 1)

    assert_match(/\Arow 0, column "c" \(date\): a #<Class:0x\h+> whose jd is not an Integer\z/,
                 refused("date", odd, TypeError))
    pretender = Class.new { def jd = 2_440_588 }.new

    assert_match(/\Arow 0, column "c" \(date\): expected a Date, got #<Class:0x\h+>\z/,
                 refused("date", pretender, TypeError))
  end

  # --- timestamp: what is stored ---------------------------------------

  UNITS = { "ms" => 10**3, "us" => 10**6, "ns" => 10**9 }.freeze

  # Times of every kind: in UTC, in the zone of the process, at an
  # offset, frozen, of a subclass, with a Rational for the part below a
  # second, before the epoch and far from it.
  def times
    [
      Time.at(0), Time.at(0).utc, Time.now, Time.now.utc, Time.utc(2026, 11, 29, 12, 34, 56, 789_012.345r),
      Time.new(2026, 11, 29, 12, 34, 56.789012345r, "+08:00"), Time.new(2026, 3, 8, 2, 30, 0, "-09:30"),
      Time.at(1_700_000_000, 123_456_789, :nsec, in: "Z"), Time.at(-1, 999_999_999, :nsec),
      Time.at(Rational(-1, 3)), Time.at(Rational(1, 3), in: "-02:00"), Time.at(Rational(22, 7), in: "+05:45"),
      Time.at(1.5), Time.at(1_600_000_000.25r).freeze, Time.new(1999, 12, 31, 23, 59, 59, "+14:00").freeze,
      Class.new(Time).at(1_600_000_000, 5, :usec), Class.new(Time).utc(2001, 2, 3, 4, 5, 6.5r),
      Time.utc(1677, 9, 22), Time.utc(2262, 4, 11), Time.at(-(2**33), in: "+01:00"), Time.at(2**33)
    ]
  end

  # What can be seen of a Time, to tell whether it was changed.
  def looks(time)
    [time.class, time.frozen?, time.utc?, time.utc_offset, time.zone, time.to_r, time.hour, time.subsec, time.inspect]
  end

  # A column of instants holds the instant of a Time, whatever its zone:
  # the count of the unit from the epoch, by the Rational that the Time
  # is, rounded down.
  def test_a_time_is_stored_as_its_instant
    given = times
    before = given.map { |time| looks(time) }
    UNITS.each do |unit, per_second|
      type = "timestamp(#{unit}, UTC)"
      counts = given.map { |time| (time.to_r * per_second).floor }

      assert_equal counts, stored(type, given), type
      read = read_back(type, given)

      assert_equal(counts.map { |count| Rational(count, per_second) }, read.map(&:to_r), type)
      assert(read.all?(&:utc?), type)
    end
    assert_equal before, given.map { |time| looks(time) }
  end

  # A column without a zone holds what the clock of the Time reads: the
  # instant plus the Time's own offset, counted as if that were UTC. A
  # reader gives the reading back under a UTC label.
  def test_a_time_is_stored_as_its_clock_reads_in_a_column_without_a_zone
    given = times
    before = given.map { |time| looks(time) }
    UNITS.each do |unit, per_second|
      type = "timestamp(#{unit})"
      counts = given.map { |time| ((time.to_r + time.utc_offset) * per_second).floor }

      assert_equal counts, stored(type, given), type
      fields = ->(time) { [time.year, time.month, time.day, time.hour, time.min, time.sec] }

      assert_equal given.map(&fields), read_back(type, given).map(&fields), type
    end
    assert_equal before, given.map { |time| looks(time) }
  end

  def test_an_offset_is_the_difference_between_the_two_columns
    noon = Time.new(2026, 7, 1, 12, 0, 0, "+08:00")

    assert_equal [Time.utc(2026, 7, 1, 4).to_i * 1000], stored("timestamp(ms, UTC)", [noon])
    assert_equal [Time.utc(2026, 7, 1, 12).to_i * 1000], stored("timestamp(ms)", [noon])
    assert_equal [Time.utc(2026, 7, 1, 12)], read_back("timestamp(ms)", [noon])
    assert_equal [noon], read_back("timestamp(ms, UTC)", [noon])
  end

  # What a Time holds below the unit of the column is dropped, towards
  # the past, before the epoch as after it.
  def test_digits_below_the_unit_are_floored
    {
      Time.at(-1, 999_999_999, :nsec) => [-1, -1, -1],
      Time.at(-1, 999_999, :usec) => [-1, -1, -1000],
      Time.at(-1, 500, :usec) => [-1000, -999_500, -999_500_000],
      Time.at(1, 999_999_999, :nsec) => [1999, 1_999_999, 1_999_999_999],
      Time.at(Rational(-1, 3)) => [-334, -333_334, -333_333_334],
      Time.at(Rational(1, 3)) => [333, 333_333, 333_333_333],
      Time.at(Rational(-1, 10**12)) => [-1, -1, -1],
      Time.at(0, 0.5, :nsec) => [0, 0, 0],
      Time.at(-1_700_000_000, -1, :nsec) => [-1_700_000_000_001, -1_700_000_000_000_001, -1_700_000_000_000_000_001]
    }.each do |time, counts|
      UNITS.keys.zip(counts) do |unit, count|
        assert_equal [count], stored("timestamp(#{unit}, UTC)", [time]), "#{time.to_r} in #{unit}"
        assert_equal [count], stored("timestamp(#{unit})", [time.getutc]), "#{time.to_r} in #{unit}"
      end
    end
  end

  # --- timestamp: the ends of the range --------------------------------

  HOLDS = {
    "ms" => "the 292 million years either side of 1970", "us" => "the 292,277 years either side of 1970",
    "ns" => "1677-09-21 to 2262-04-11"
  }.freeze

  def out_of_range(type)
    unit = type[/\((\w+)/, 1]
    %(row 0, column "c" (#{type}): this Time is out of range for #{type}, which holds #{HOLDS.fetch(unit)})
  end

  # The first and the last instant an int64 counts in each unit, and the
  # ones next to them.
  ENDS = {
    "ms" => [[-9_223_372_036_854_776, 192, :millisecond], [9_223_372_036_854_775, 807, :millisecond]],
    "us" => [[-9_223_372_036_855, 224_192, :usec], [9_223_372_036_854, 775_807, :usec]],
    "ns" => [[-9_223_372_037, 145_224_192, :nsec], [9_223_372_036, 854_775_807, :nsec]]
  }.freeze

  def test_the_first_and_the_last_instant_of_each_unit
    ENDS.each do |unit, (first, last)|
      type = "timestamp(#{unit}, UTC)"
      step = Rational(1, UNITS.fetch(unit))

      assert_equal [-(2**63), (2**63) - 1], stored(type, [Time.at(*first), Time.at(*last)]), type
      # Digits below the unit do not take the last instant out of range.
      assert_equal [(2**63) - 1], stored(type, [Time.at(Time.at(*last).to_r + (step / 2))]), type
      assert_equal out_of_range(type), refused(type, Time.at(Time.at(*first).to_r - (step / 1000)), RangeError)
      assert_equal out_of_range(type), refused(type, Time.at(Time.at(*last).to_r + step), RangeError)
    end
  end

  # In a column without a zone the reading of the clock is what has to
  # fit: the offset can take a Time out of range, or bring one in.
  def test_the_offset_counts_towards_the_range
    last = Time.at(*ENDS.fetch("ns")[1])

    assert_equal [(2**63) - 1], stored("timestamp(ns)", [last.getutc])
    assert_equal [(2**63) - 1], stored("timestamp(ns)", [(last + 3600).getlocal("-01:00")])
    assert_equal out_of_range("timestamp(ns)"), refused("timestamp(ns)", last.getlocal("+00:01"), RangeError)
    assert_equal [(2**63) - 1], stored("timestamp(ns, UTC)", [last.getlocal("+00:01")])
  end

  # Ruby itself has no number for a Time this far out, and raises when
  # it is asked for one, without a word of the value. The writer says
  # what any other value out of range is told.
  def test_a_time_that_ruby_cannot_count
    [Time.at(2**70), Time.at(-(2**70)), Time.at(2**64, in: "+09:00"), Time.at(10**30).utc].each do |far|
      TIMESTAMPS.each { |type| assert_equal out_of_range(type), refused(type, far, RangeError) }
    end
  end

  # Such a Time in a bulk append is refused like any value: the rows
  # before it are appended, the error names its row, and a value that is
  # wrong in an earlier row is the one reported.
  def test_a_time_that_ruby_cannot_count_among_other_rows
    far = Time.at(2**70)
    schema = { t: "timestamp(us, UTC)", n: :int32, d: "decimal(9, 2)" }
    [{}, { handoff_rows: 3, grid_rows: 2 }, { handoff_rows: 1 }].each do |tuning|
      with_write_tuning(**tuning) do
        Parket.write(@out, schema:) do |w|
          error = assert_raises(RangeError) do
            w.append_rows([[Time.at(0), 1, 1], [Time.at(1), 2, 2], [Time.at(2), 3, 3], [far, 4, 4], [Time.at(3), 5, 5]])
          end

          assert_kind_of Parket::RowError, error
          assert_equal [3, "t", 3], [error.row, error.column, w.num_rows]
          assert_equal 'row 3, column "t" (timestamp(us, UTC)): this Time is out of range for timestamp(us, UTC), ' \
                       "which holds the 292,277 years either side of 1970", error.message
          error = assert_raises(TypeError) { w.append_rows([[Time.at(4), 6, 6], [Time.at(5), "x", 7], [far, 8, 8]]) }

          assert_equal [4, "n", 4], [error.row, error.column, w.num_rows]
          error = assert_raises(RangeError) { w.append_batch([[Time.at(6), far], [9, 10], [BigDecimal("1.5"), 0.5]]) }

          assert_equal [5, "t", 5], [error.row, error.column, w.num_rows]
          error = assert_raises(RangeError) { w << [far, 11, 11] }

          assert_equal [5, "t", 5], [error.row, error.column, w.num_rows]
          w << [Time.at(7), 12, 12]
        end

        assert_equal [[Time.at(0), 1, 1], [Time.at(1), 2, 2], [Time.at(2), 3, 3], [Time.at(4), 6, 6],
                      [Time.at(6), 9, BigDecimal("1.5")], [Time.at(7), 12, 12]], read_rows, tuning
      end
    end
  end

  # A Time that was never given a value is not one the writer can read.
  # What Ruby says of it is passed on.
  def test_a_time_that_was_never_initialized
    Parket.write(@out, schema: { c: "timestamp(us, UTC)" }) do |w|
      error = assert_raises(TypeError) { w.append_rows([[Time.at(0)], [Time.allocate]]) }

      assert_equal "uninitialized Time", error.message
      refute_kind_of Parket::RowError, error
      assert_equal 0, w.num_rows
      w << [Time.at(1)]
    end

    assert_equal [[Time.at(1)]], read_rows
  end

  # --- timestamp: what is refused --------------------------------------

  TIMESTAMPS = ["timestamp(ms, UTC)", "timestamp(us, UTC)", "timestamp(ns, UTC)", "timestamp(ms)", "timestamp(us)",
                "timestamp(ns)"].freeze

  def test_what_a_timestamp_column_refuses
    no_unit = "; a number has no unit: make a Time of it, as in Time.at(seconds)"
    refusals = {
      Date.new(2026, 1, 1) => "Date; a Date has no time of day: call to_time",
      DateTime.new(2026, 1, 1, 12, 30) => "DateTime; a DateTime is not a Time: call to_time",
      0 => "Integer 0#{no_unit}", 1_700_000_000 => "Integer 1700000000#{no_unit}",
      2**70 => "Integer 1180591620717411303424#{no_unit}", 1_700_000_000.5 => "Float 1700000000.5#{no_unit}",
      "2026-01-01 00:00:00" => "String; parse it first, as in Time.iso8601(text)", :now => "Symbol", true => "true",
      BigDecimal("1") => "BigDecimal", Rational(1, 2) => "Rational", [Time.at(0)] => "Array", Object.new => "Object"
    }
    TIMESTAMPS.each do |type|
      refusals.each do |value, got|
        assert_equal %(row 0, column "c" (#{type}): expected a Time, got #{got}), refused(type, value, TypeError)
      end
      assert_equal %(row 0, column "c" (#{type} not null): nil in a column that is not nullable),
                   refused("#{type} not null", nil, TypeError)
    end
  end

  # An offset with a fraction of a second has no place in a column that
  # counts what a clock reads. The instant is fine.
  def test_an_offset_that_is_not_whole_seconds
    odd = Time.at(0, in: 3600.5)

    assert_equal Rational(7201, 2), odd.utc_offset
    %w[ms us ns].each do |unit|
      assert_equal %(row 0, column "c" (timestamp(#{unit})): this Time has an offset from UTC that is not a whole ) +
                   "number of seconds; timestamp(#{unit}) stores the wall-clock reading of a value, its instant " \
                   "plus its offset", refused("timestamp(#{unit})", odd, RangeError)
      assert_equal [0], stored("timestamp(#{unit}, UTC)", [odd])
    end
  end

  # --- timestamp: objects that stand for a Time -------------------------

  # What an ActiveSupport::TimeWithZone is to the writer: no Time, and an
  # object whose `utc` returns one, with an offset of its own.
  class Zoned
    attr_reader :calls

    def initialize(time, offset = 0)
      @time = time
      @offset = offset
      @calls = []
    end

    def utc
      @calls << :utc
      @time.is_a?(Time) ? @time.getutc : @time
    end

    def utc_offset
      @calls << :utc_offset
      @offset
    end
  end

  def test_an_object_whose_utc_is_a_time_is_stored_as_that_instant
    moment = Time.at(1_767_225_600, 123_456_789, :nsec)
    UNITS.each do |unit, per_second|
      zoned = Zoned.new(moment, 32_400)

      assert_equal [(moment.to_r * per_second).floor], stored("timestamp(#{unit}, UTC)", [zoned])
      # The instant is all a column of instants asks for.
      assert_equal [:utc], zoned.calls.uniq
      zoned = Zoned.new(moment, 32_400)

      assert_equal [((moment.to_r + 32_400) * per_second).floor], stored("timestamp(#{unit})", [zoned])
      assert_equal %i[utc utc_offset], zoned.calls.uniq
      assert_equal [((moment.to_r - 12_600) * per_second).floor], stored("timestamp(#{unit})", [Zoned.new(moment, -12_600)])
    end
    # A Struct is an object like any other.
    pair = Struct.new(:utc, :utc_offset).new(Time.at(5).utc, 3600)

    assert_equal [5_000, 3_605_000], [stored("timestamp(ms, UTC)", [pair]), stored("timestamp(ms)", [pair])].flatten
  end

  def test_an_object_whose_utc_is_no_time_is_refused
    name = "WriteTypesTest::Zoned"
    TIMESTAMPS.each do |type|
      [Zoned.new("1970-01-01"), Zoned.new(0), Zoned.new(nil), Zoned.new(Date.new(1970, 1, 1)),
       Zoned.new(Zoned.new(Time.at(0)))].each do |zoned|
        assert_equal %(row 0, column "c" (#{type}): expected a Time, got #{name}), refused(type, zoned, TypeError)
      end
    end
  end

  # In a column without a zone the object is asked for its own offset,
  # which has to be an Integer that Ruby keeps inline.
  def test_an_object_without_an_offset_is_refused_by_a_column_without_a_zone
    name = "WriteTypesTest::Zoned"
    [3600.0, Rational(7201, 2), nil, "3600", 2**64, Zoned.new(Time.at(0))].each do |offset|
      assert_equal %(row 0, column "c" (timestamp(us)): expected a Time, got #{name} without a utc_offset that is ) +
                   "an Integer; timestamp(us) stores the wall-clock reading of a value, its instant plus its offset",
                   refused("timestamp(us)", Zoned.new(Time.at(0), offset), TypeError)
      assert_equal [0], stored("timestamp(us, UTC)", [Zoned.new(Time.at(0), offset)])
    end
    bare = Class.new { def utc = Time.at(0).utc }.new

    assert_match(/\Arow 0, column "c" \(timestamp\(ms\)\): expected a Time, got #<Class:0x\h+> without a utc_offset /,
                 refused("timestamp(ms)", bare, TypeError))
    assert_equal %(row 0, column "c" (timestamp(ns)): this #{name} is out of range for timestamp(ns), which holds ) +
                 "1677-09-21 to 2262-04-11", refused("timestamp(ns)", Zoned.new(Time.at(0), 2**61), RangeError)
  end

  # Nothing that Ruby lays out itself is asked whether it stands for a
  # Time, whatever methods it was given; nor is a Date, which
  # ActiveSupport gives a `utc`.
  def test_only_an_object_is_asked_for_its_utc
    calls = []
    answer = lambda do
      calls << :utc
      Time.at(0)
    end
    text = +"1970-01-01"
    text.define_singleton_method(:utc, &answer)
    list = [0]
    list.define_singleton_method(:utc, &answer)
    day = Class.new(Date) { define_method(:utc, &answer) }.new(1970, 1, 1)
    deaf = Class.new do
      define_method(:utc, &answer)
      def respond_to?(*) = false
    end.new
    TIMESTAMPS.each do |type|
      { text => "String; parse it first, as in Time.iso8601(text)", list => "Array" }.each do |value, got|
        assert_equal %(row 0, column "c" (#{type}): expected a Time, got #{got}), refused(type, value, TypeError)
      end
      assert_match(/expected a Time, got #<Class:0x\h+>; a Date has no time of day: call to_time\z/,
                   refused(type, day, TypeError))
      assert_match(/expected a Time, got #<Class:0x\h+>\z/, refused(type, deaf, TypeError))
    end
    assert_empty calls
  end

  # --- timestamp: what else a row may hold -------------------------------

  # A Time that Ruby cannot count, in a row that is a Hash: refused like
  # any value, after what is wrong with its row, and after a value that
  # is wrong in an earlier row.
  def test_a_time_that_ruby_cannot_count_in_a_hash_row
    far = Time.at(2**70)
    out_of_range = 'column "t" (timestamp(us, UTC)): this Time is out of range for timestamp(us, UTC), which holds ' \
                   "the 292,277 years either side of 1970"
    [{}, { handoff_rows: 3, grid_rows: 2 }, { handoff_rows: 1 }].each do |tuning|
      with_write_tuning(**tuning) do
        Parket.write(@out, schema: { t: "timestamp(us, UTC)", n: "int32 not null" }) do |w|
          rows = [{ t: Time.at(0), n: 0 }, { "t" => Time.at(1), "n" => 1 }, { t: Time.at(2), n: 2 }, { t: far, n: 3 },
                  { t: Time.at(4), n: 4 }]
          error = assert_raises(RangeError) { w.append_rows(rows) }

          assert_equal ["row 3, #{out_of_range}", 3, "t", 3], [error.message, error.row, error.column, w.num_rows]
          # What is wrong with the row of the Time comes first.
          [[{ t: far, n: 3, x: 1 }, 'unknown column "x"; the schema has "t", "n"'],
           [{ "t" => far, :t => far, :n => 3 }, 'column "t" twice, as a String and as a Symbol']].each do |row, message|
            [-> { w << row }, -> { w.append_rows([row]) }, -> { w.append_rows([{ t: Time.at(9), n: 9 }, row]) }]
              .each_with_index do |append, turn|
              at = w.num_rows + (turn / 2)
              error = assert_raises(ArgumentError) { append.call }

              assert_equal ["row #{at}: #{message}", at, nil, at], [error.message, error.row, error.column, w.num_rows],
                           [tuning, turn]
            end
          end
          # A value of an earlier row, and a key of an earlier row.
          error = assert_raises(TypeError) { w.append_rows([{ t: Time.at(5), n: 5 }, { t: Time.at(6), n: "x" }, { t: far, n: 7 }]) }

          assert_equal [6, "n", 6], [error.row, error.column, w.num_rows]
          error = assert_raises(ArgumentError) { w.append_rows([{ t: Time.at(6), n: 6, y: 1 }, { t: far, n: 7 }]) }

          assert_equal ['row 6: unknown column "y"; the schema has "t", "n"', 6, nil, 6],
                       [error.message, error.row, error.column, w.num_rows]
          # The Time, where nothing else is wrong; a key it has not got is nil.
          error = assert_raises(RangeError) { w << { "t" => far, "n" => 8 } }

          assert_equal ["row 6, #{out_of_range}", 6, "t", 6], [error.message, error.row, error.column, w.num_rows]
          error = assert_raises(RangeError) { w.append_rows([{ n: 6 }, { t: far, n: 7 }]) }

          assert_equal [7, "t", 7], [error.row, error.column, w.num_rows]
        end

        assert_equal [[Time.at(0), 0], [Time.at(1), 1], [Time.at(2), 2], [Time.at(9), 9], [Time.at(9), 9], [Time.at(5), 5],
                      [nil, 6]], read_rows, tuning
      end
    end
  end

  # A Time in the zone of an object may ask that object what its clock
  # reads, if it never had to before: Ruby code, which the writer runs
  # like any method of a value. Ruby 3.4 asks for a Time that was made
  # by adding to another. The Time is frozen, and is not changed by it.
  def test_a_time_in_the_zone_of_an_object
    zone = Class.new do
      attr_reader :asked
      attr_writer :closed

      def initialize = @asked = 0
      def name = "Odd/Zone"

      def utc_to_local(time)
        raise ArgumentError, "no such zone" if @closed

        @asked += 1
        time + 5400
      end

      def local_to_utc(time) = time - 5400
    end.new
    made = Time.at(1_700_000_000, in: zone).freeze
    later = (made + 1).freeze
    asked = zone.asked

    # The instant is the Time's own, and nothing is asked for it.
    assert_equal [1_700_000_000_000, 1_700_000_001_000], stored("timestamp(ms, UTC)", [made, later])
    assert_equal asked, zone.asked
    assert_equal [1_700_005_400_000, 1_700_005_401_000], stored("timestamp(ms)", [made, later])
    assert_equal [true, 5400, zone], [later.frozen?, later.utc_offset, later.zone]
    # A Time that was loaded works its fields out late as well.
    loaded = Marshal.load(Marshal.dump(Time.at(1_700_000_000, in: "+05:00")))

    assert_equal [1_700_018_000_000], stored("timestamp(ms)", [loaded])
    # What the object raises is the caller's to see, whatever its class:
    # it says nothing of the Time.
    unasked = made + 2
    zone.closed = true
    Parket.write(@out, schema: { c: "timestamp(ms)" }) do |w|
      error = assert_raises(ArgumentError) { w.append_rows([[made], [unasked]]) }

      assert_equal "no such zone", error.message
      refute_kind_of Parket::RowError, error
      assert_equal 0, w.num_rows
    end
    assert_equal [1_700_000_002_000], stored("timestamp(ms, UTC)", [unasked])
  end

  # --- timestamp and date: the zone of the process ----------------------

  # ARGV: the file. Writes Times of the local zone and Dates, and prints
  # what was stored, with the offsets the Times had.
  ZONE = <<~'RUBY'
    require "json"
    require "parket"

    times = [Time.at(0), Time.at(1_767_225_600, 123_456, :usec), Time.local(2026, 7, 1, 12, 0, 0),
             Time.local(2026, 1, 1, 0, 0, 0), Time.at(1_783_000_000)]
    dates = [Date.new(2026, 1, 1), Date.new(1970, 1, 1), Time.local(2026, 7, 1, 23, 30).to_date,
             DateTime.new(2026, 1, 1, 0, 0, 0, "+14:00"), Date.today]
    file = Parket.write(ARGV[0], schema: { utc: "timestamp(us, UTC)", wall: "timestamp(us)", d: :date }) do |w|
      w.append_rows(times.zip(times, dates))
    end
    fields = ->(time) { [time.year, time.month, time.day, time.hour, time.min, time.sec, time.usec] }
    Parket.open(ARGV[0]) do |f|
      puts JSON.generate(
        offsets: times.map(&:utc_offset), today: Date.today.jd - 2_440_588,
        utc: f.column("utc").to_buffer.to_a, wall: f.column("wall").to_buffer.to_a, d: f.column("d").to_buffer.to_a,
        instants: f.column("utc").to_a == times, clocks: f.column("wall").to_a.map(&fields) == times.map(&fields),
        dates: f.column("d").to_a == dates.map { |date| Date.jd(date.jd) },
        statistics: file.row_groups[0]["utc"].statistics.then { |s| [s.min.to_i, s.max.to_i] }
      )
    end
  RUBY

  # The offsets of the five Times of ZONE in each zone: Los Angeles is an
  # hour closer to UTC in July.
  ZONES = {
    "UTC" => [0, 0, 0, 0, 0],
    "Asia/Taipei" => [28_800] * 5,
    "America/Los_Angeles" => [-28_800, -28_800, -25_200, -28_800, -25_200]
  }.freeze

  # An instant is the same number wherever the process runs, and so is a
  # day. What a clock reads is what the zone makes of the instant.
  def test_dates_and_times_in_the_zone_of_the_process
    children = ZONES.keys.to_h do |zone|
      [zone, start_ruby(ZONE, File.join(@dir, "#{zone.tr("/", "-")}.parquet"), env: { "TZ" => zone })]
    end
    noon = Time.utc(2026, 7, 1, 12).to_i
    new_year = Time.utc(2026, 1, 1).to_i
    children.each do |zone, child|
      output, status = finish_ruby(child)

      assert_predicate status, :success?, "#{zone}: #{output}"
      found = JSON.parse(output)
      offsets = ZONES.fetch(zone)

      assert_equal offsets, found["offsets"], zone
      assert_equal [0, 1_767_225_600_123_456, (noon - offsets[2]) * 1_000_000, (new_year - offsets[3]) * 1_000_000,
                    1_783_000_000_000_000], found["utc"], zone
      assert_equal [offsets[0] * 1_000_000, 1_767_225_600_123_456 + (offsets[1] * 1_000_000), noon * 1_000_000,
                    new_year * 1_000_000, (1_783_000_000 + offsets[4]) * 1_000_000], found["wall"], zone
      assert_equal [20_454, 0, 20_635, 20_454, found["today"]], found["d"], zone
      assert_equal [true, true, true], found.values_at("instants", "clocks", "dates"), zone
      assert_equal [0, 1_783_000_000], found["statistics"], zone
    end
  end

  # --- timestamp: ActiveSupport ------------------------------------------

  # ARGV: the file, and "active_support" to load it. Prints what a
  # DateTime and a Date are refused with by a timestamp column, and, with
  # ActiveSupport, what is stored for a TimeWithZone beside the Time that
  # is the same instant at the same offset.
  RAILS = <<~'RUBY'
    require "json"
    require "parket"

    rails = ARGV[1] == "active_support"
    if rails
      require "active_support"
      require "active_support/time"
    end
    out = ARGV[0]
    types = ["timestamp(ms, UTC)", "timestamp(us, UTC)", "timestamp(ns, UTC)", "timestamp(ms)", "timestamp(us)",
             "timestamp(ns)"]
    refusal = lambda do |type, value|
      Parket.write(out, schema: { c: type }) { |w| w << [value] }
      "written"
    rescue Parket::RowError => error
      "#{error.class}: #{error.message}"
    end
    found = {
      loaded: !defined?(ActiveSupport).nil?, date_time_has_utc: DateTime.now.respond_to?(:utc),
      refused: types.to_h do |type|
        [type, [DateTime.new(2026, 1, 2, 3, 4, 5, "+09:00"), DateTime.now, Date.new(2026, 1, 2)].map { |value| refusal.call(type, value) }]
      end
    }
    if rails
      instants = [[0, 0], [1_767_225_600, 123_456_789], [-1, 999_999_999], [1_783_000_000, 1], [-86_400 * 365 * 80, 5]]
      zones = ["Asia/Tokyo", "America/Los_Angeles", "UTC", "Asia/Kathmandu"].map { |name| ActiveSupport::TimeZone[name] }
      zoned = instants.flat_map { |seconds, nanos| zones.map { |zone| zone.at(seconds, nanos, :nsec) } }
      plain = zoned.map { |time| Time.at(time.to_i, time.nsec, :nsec, in: time.utc_offset) }
      looks = ->(time) { [time.class.name, time.zone, time.utc_offset, time.to_r, time.hour, time.frozen?, time.time_zone.name] }
      before = zoned.map(&looks)
      found[:classes] = zoned.map { |time| time.class.name }.uniq
      found[:lies] = zoned.all? { |time| time.is_a?(Time) }
      found[:offsets] = zoned.first(4).map(&:utc_offset) + zoned[12, 4].map(&:utc_offset)
      found[:stored] = types.to_h do |type|
        Parket.write(out, schema: { zoned: type, plain: type }) do |w|
          w.append_rows(zoned.zip(plain))
          zoned.zip(plain) { |row| w << row }
          w.append_batch([zoned, plain])
        end
        [type, Parket.open(out) { |f| [f.column("zoned").to_buffer.to_a, f.column("plain").to_buffer.to_a] }]
      end
      found[:unchanged] = before == zoned.map(&looks)
      found[:first] = { utc: found[:stored]["timestamp(ms, UTC)"][0].first(4), wall: found[:stored]["timestamp(ms)"][0].first(4) }
      found[:date] = refusal.call("date", zoned[0])
      found[:decimal] = refusal.call("decimal(9, 2)", zoned[0])
      found[:to_date] = begin
        Parket.write(out, schema: { c: :date }) { |w| w << [zoned[0].to_date] }
        Parket.open(out) { |f| f.column("c").to_a == [Date.new(1970, 1, 1)] }
      end
    end
    puts JSON.generate(found)
  RUBY

  def rails(*arguments)
    output, status = run_ruby(RAILS, @out, *arguments)

    assert_predicate status, :success?, output
    JSON.parse(output)
  end

  def date_time_refusals
    TIMESTAMPS.to_h do |type|
      prefix = %(TypeError: row 0, column "c" (#{type}): expected a Time, got )
      [type, ["#{prefix}DateTime; a DateTime is not a Time: call to_time"] * 2 +
        ["#{prefix}Date; a Date has no time of day: call to_time"]]
    end
  end

  def test_a_date_time_is_refused_without_active_support
    found = rails

    assert_equal [false, false], found.values_at("loaded", "date_time_has_utc")
    assert_equal date_time_refusals, found["refused"]
  end

  # ActiveSupport gives a DateTime a `utc` that returns a Time. It is
  # refused all the same, and with the same words.
  def test_a_date_time_is_refused_with_active_support
    found = rails("active_support")

    assert_equal [true, true], found.values_at("loaded", "date_time_has_utc")
    assert_equal date_time_refusals, found["refused"]
  end

  # A TimeWithZone is stored as the Time that is the same instant at the
  # same offset is: by its instant in a column of instants, and by what
  # its clock reads in one without a zone.
  def test_a_time_with_zone_is_stored_as_the_equal_time
    found = rails("active_support")

    assert_equal [["ActiveSupport::TimeWithZone"], true, true], found.values_at("classes", "lies", "unchanged")
    # Tokyo, Los Angeles in January and in July, UTC, Kathmandu.
    assert_equal [32_400, -28_800, 0, 19_800, 32_400, -25_200, 0, 20_700], found["offsets"]
    TIMESTAMPS.each do |type|
      zoned, plain = found["stored"].fetch(type)

      assert_equal 60, zoned.size, type
      assert_equal plain, zoned, type
    end
    assert_equal({ "utc" => [0, 0, 0, 0], "wall" => [32_400_000, -28_800_000, 0, 19_800_000] }, found["first"])
    refute_equal found["stored"]["timestamp(ns, UTC)"], found["stored"]["timestamp(ns)"]
    assert_equal 'TypeError: row 0, column "c" (date): expected a Date, got ActiveSupport::TimeWithZone; ' \
                 "which zone's day? call to_date", found["date"]
    assert_equal 'TypeError: row 0, column "c" (decimal(9, 2)): expected a BigDecimal or an Integer, got ' \
                 "ActiveSupport::TimeWithZone", found["decimal"]
    assert found["to_date"]
  end

  # --- decimal: what is stored -----------------------------------------

  # The value a reader makes of each of +values+ in a column of +type+,
  # as the Rational it is, on both routes.
  def decimals(type, values)
    found = ROUTES.map do |route|
      with_write_tuning(decimal_route: route) { read_back(type, values).map { |value| value&.to_r } }
    end

    assert_equal found[0], found[1], type
    found[0]
  end

  def test_a_big_decimal_is_stored_exactly
    {
      "decimal(12, 2)" => {
        BigDecimal("12.34") => 1234, BigDecimal("1.50") => 150, BigDecimal("1.5") => 150, BigDecimal("-0.01") => -1,
        BigDecimal("0") => 0, BigDecimal("-0") => 0, BigDecimal("0.00") => 0, BigDecimal("9999999999.99") => (10**12) - 1,
        BigDecimal("-9999999999.99") => 1 - (10**12), BigDecimal("1e9") => 10**11, BigDecimal("-123e7") => -123 * (10**9),
        BigDecimal("12.3400000000000000000000000000000000000000") => 1234, BigDecimal("1234e-2") => 1234,
        BigDecimal("0.1") + BigDecimal("0.2") => 30, BigDecimal("3") / 4 => 75
      },
      "decimal(9, 0)" => { BigDecimal("999999999") => 999_999_999, BigDecimal("-999999999.000") => -999_999_999,
                           BigDecimal("1e8") => 10**8, BigDecimal("0.0") => 0 },
      "decimal(5, 5)" => { BigDecimal("0.99999") => 99_999, BigDecimal("-0.00001") => -1, BigDecimal("1e-5") => 1,
                           BigDecimal("0.5") => 50_000 },
      "decimal(18, 4)" => { BigDecimal("99999999999999.9999") => (10**18) - 1, BigDecimal("-0.0001") => -1 },
      "decimal(19, 4)" => { BigDecimal("999999999999999.9999") => (10**19) - 1, BigDecimal("-1e14") => -(10**18) },
      "decimal(38, 10)" => { BigDecimal("#{"9" * 28}.#{"9" * 10}") => (10**38) - 1,
                             BigDecimal("-#{"9" * 28}.#{"9" * 10}") => 1 - (10**38),
                             BigDecimal("12345678901234567890.0123456789") => 123_456_789_012_345_678_900_123_456_789,
                             BigDecimal("1e-10") => 1 },
      "decimal(38, 38)" => { BigDecimal("0.#{"9" * 38}") => (10**38) - 1, BigDecimal("-0.#{"0" * 37}1") => -1 },
      "decimal(38, 0)" => { BigDecimal("9" * 38) => (10**38) - 1, BigDecimal("-1e37") => -(10**37) },
      "decimal(1, 0)" => { BigDecimal("9") => 9, BigDecimal("-9") => -9 },
      "decimal(1, 1)" => { BigDecimal("0.9") => 9, BigDecimal("-0.1") => -1 }
    }.each do |type, cases|
      scale = type[/, (\d+)/, 1].to_i

      assert_equal(cases.values.map { |unscaled| Rational(unscaled, 10**scale) }, decimals(type, cases.keys), type)
    end
  end

  # An Integer is the number it is: itself times ten to the scale.
  def test_an_integer_is_stored_in_a_decimal_column
    {
      "decimal(12, 2)" => [0, 7, -7, 9_999_999_999, -9_999_999_999], "decimal(9, 0)" => [999_999_999, -999_999_999, 0],
      "decimal(18, 18)" => [0], "decimal(19, 0)" => [(10**19) - 1, -(2**63), 2**63, 1 - (10**19)],
      "decimal(38, 0)" => [(10**38) - 1, 1 - (10**38), 2**126, -(2**126), 2**62],
      "decimal(38, 37)" => [9, -9, 0], "decimal(20, 2)" => [2**59, -(10**17)]
    }.each do |type, integers|
      assert_equal integers.map(&:to_r), decimals(type, integers), type
      assert(read_back(type, integers).all?(BigDecimal), type)
    end
  end

  def test_big_decimals_integers_and_nulls_in_one_column
    values = [BigDecimal("1.5"), 2, nil, BigDecimal("-0.25"), 2**70, nil, 0]

    assert_equal [Rational(3, 2), 2, nil, Rational(-1, 4), 2**70, nil, 0], decimals("decimal(30, 3)", values)
  end

  # Up to nine digits in an INT32, up to eighteen in an INT64, and the
  # rest in as many bytes as the digits take.
  def test_the_storage_of_a_decimal_goes_by_its_precision
    { 1 => :int32, 5 => :int32, 9 => :int32, 10 => :int64, 12 => :int64, 18 => :int64, 19 => :fixed_len_byte_array,
      27 => :fixed_len_byte_array, 38 => :fixed_len_byte_array }.each do |precision, storage|
      type = "decimal(#{precision}, 1)"
      largest = BigDecimal("#{precision == 1 ? "0" : "9" * (precision - 1)}.9")
      file = Parket.write(@out, schema: { c: type }) { |w| w.append_rows([[largest], [-largest], [nil], [0]]) }

      assert_equal storage, file.schema["c"].physical_type, type
      Parket.open(@out) do |f|
        assert_equal file.schema, f.schema, type
        assert_equal [largest, -largest, nil, 0], f.column("c").to_a, type
        assert_equal [-largest, largest, 1], f.row_groups[0]["c"].statistics.then { [_1.min, _1.max, _1.null_count] }, type
      end
    end
  end

  # --- decimal: what is refused ----------------------------------------

  def test_what_a_decimal_column_refuses
    inexact = "; a Float is not exact: use BigDecimal"
    refusals = {
      0.1 => "Float 0.1#{inexact}", 1.0 => "Float 1.0#{inexact}", 12.34 => "Float 12.34#{inexact}",
      Float::NAN => "Float NaN#{inexact}", -Float::INFINITY => "Float -Infinity#{inexact}",
      "12.34" => "String; make a number of it first, as in BigDecimal(text)", Rational(1, 2) => "Rational",
      Rational(5, 1) => "Rational", Complex(1, 0) => "Complex", :one => "Symbol", true => "true", false => "false",
      Time.at(0) => "Time", Date.new(2026, 1, 1) => "Date", [1] => "Array", Object.new => "Object"
    }
    each_route do |route|
      ["decimal(12, 2)", "decimal(9, 0)", "decimal(38, 10)"].each do |type|
        refusals.each do |value, got|
          assert_equal %(row 0, column "c" (#{type}): expected a BigDecimal or an Integer, got #{got}),
                       refused(type, value, TypeError), route
        end
        assert_equal %(row 0, column "c" (#{type} not null): nil in a column that is not nullable),
                     refused("#{type} not null", nil, TypeError)
      end
    end
  end

  # A digit that the scale has no place for is never dropped, unless it
  # is a zero.
  def test_digits_past_the_scale_are_refused
    each_route do |route|
      {
        ["decimal(12, 2)", "12.345"] => "12.345 has 3 fractional digits and the column keeps 2",
        ["decimal(12, 2)", "-0.001"] => "-0.001 has 3 fractional digits and the column keeps 2",
        ["decimal(12, 2)", "0.999"] => "0.999 has 3 fractional digits and the column keeps 2",
        ["decimal(12, 2)", "9999999999.990000001"] => "9999999999.990000001 has 9 fractional digits and the column keeps 2",
        ["decimal(12, 2)", "-1e-20"] => "-0.00000000000000000001 has 20 fractional digits and the column keeps 2",
        ["decimal(9, 0)", "0.5"] => "0.5 has 1 fractional digits and the column keeps 0",
        ["decimal(9, 0)", "123456789.1"] => "123456789.1 has 1 fractional digits and the column keeps 0",
        ["decimal(38, 10)", "0.12345678901"] => "0.12345678901 has 11 fractional digits and the column keeps 10",
        ["decimal(38, 38)", "1e-39"] => "0.00000000000000000000000000000000000000… (40 digits) has 39 fractional digits " \
                                        "and the column keeps 38",
        ["decimal(5, 5)", "0.123456"] => "0.123456 has 6 fractional digits and the column keeps 5"
      }.each do |(type, text), what|
        assert_equal %(row 0, column "c" (#{type}): #{what}), refused(type, BigDecimal(text), RangeError), route
      end
    end
  end

  # A number of more digits than the column has, by one or by many. That
  # is said before anything about its digits after the point.
  def test_decimals_out_of_range
    each_route do |route|
      {
        ["decimal(12, 2)", BigDecimal("10000000000")] => "10000000000",
        ["decimal(12, 2)", BigDecimal("-10000000000.00")] => "-10000000000",
        ["decimal(12, 2)", BigDecimal("10000000000.001")] => "10000000000.001",
        ["decimal(12, 2)", BigDecimal("12345678901.234")] => "12345678901.234",
        ["decimal(12, 2)", BigDecimal("1e20")] => "100000000000000000000",
        ["decimal(12, 2)", 10**10] => "10000000000", ["decimal(12, 2)", -(10**10)] => "-10000000000",
        ["decimal(12, 2)", 2**200] => "1606938044258990275541962092341162602522… (61 digits)",
        ["decimal(9, 0)", BigDecimal("1e9")] => "1000000000", ["decimal(9, 0)", 10**9] => "1000000000",
        ["decimal(9, 9)", BigDecimal("1")] => "1", ["decimal(9, 9)", 1] => "1", ["decimal(9, 9)", -1] => "-1",
        ["decimal(18, 0)", 10**18] => "1000000000000000000", ["decimal(19, 0)", -(10**19)] => "-10000000000000000000",
        ["decimal(38, 0)", 10**38] => "100000000000000000000000000000000000000",
        ["decimal(38, 0)", BigDecimal("-1e38")] => "-100000000000000000000000000000000000000",
        ["decimal(38, 0)", 2**127] => "170141183460469231731687303715884105728",
        ["decimal(38, 0)", -(2**128)] => "-340282366920938463463374607431768211456",
        ["decimal(38, 10)", BigDecimal("1e28")] => "10000000000000000000000000000",
        ["decimal(38, 38)", BigDecimal("1")] => "1", ["decimal(1, 0)", 10] => "10", ["decimal(1, 0)", BigDecimal("-10")] => "-10"
      }.each do |(type, value), number|
        assert_equal %(row 0, column "c" (#{type}): #{number} is out of range for #{type}),
                     refused(type, value, RangeError), route
      end
    end
  end

  def test_a_big_decimal_that_is_no_number
    each_route do |route|
      { "NaN" => "NaN", "Infinity" => "Infinity", "-Infinity" => "-Infinity" }.each do |text, number|
        ["decimal(12, 2)", "decimal(38, 0)", "decimal(1, 1)"].each do |type|
          assert_equal %(row 0, column "c" (#{type}): #{number} is not a finite number),
                       refused(type, BigDecimal(text), RangeError), route
        end
      end
    end
  end

  # A number of a million digits, or with an exponent of a thousand
  # million, is refused as fast as any, and quoted as briefly: its first
  # forty characters, and how many digits it would take.
  def test_long_numbers_make_short_messages_at_once
    long = BigDecimal("7" * 1_000_000)
    fine = BigDecimal("0.#{"3" * 1_000_000}")
    huge = BigDecimal("1e1000000000")
    tiny = BigDecimal("-1e-1000000000")
    integer = (10**1_000_000) + 7
    prefix = 'row 0, column "c" (decimal(12, 2)): '
    # Against the clock: not with a collection at every allocation.
    gc_stress_off
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    each_route do |route|
      Parket.write(@out, schema: { c: "decimal(12, 2)" }) do |w|
        {
          long => "#{"7" * 40}… (1000000 digits) is out of range for decimal(12, 2)",
          fine => "0.#{"3" * 38}… (1000001 digits) has 1000000 fractional digits and the column keeps 2",
          huge => "1#{"0" * 39}… (1000000001 digits) is out of range for decimal(12, 2)",
          tiny => "-0.#{"0" * 37}… (1000000001 digits) has 1000000000 fractional digits and the column keeps 2",
          integer => "an Integer of about 1000001 digits is out of range for decimal(12, 2)"
        }.each do |value, what|
          assert_equal prefix + what, assert_raises(RangeError) { w << [value] }.message, route
          assert_equal prefix + what, assert_raises(RangeError) { w.append_rows([[value]]) }.message, route
        end
      end
    end

    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 3
  end

  # A value that is refused in a bulk append is told like any other, and
  # the rows before it are in the file.
  def test_a_decimal_refused_among_other_rows
    rows = [[1, BigDecimal("1.00")], [2, BigDecimal("2.5")], [3, BigDecimal("3.333")], [4, 4]]
    each_route do |route|
      Parket.write(@out, schema: { id: :int64, amount: "decimal(12, 2)" }) do |w|
        error = assert_raises(RangeError) { w.append_rows(rows) }

        assert_equal 'row 2, column "amount" (decimal(12, 2)): 3.333 has 3 fractional digits and the column keeps 2',
                     error.message, route
        assert_equal [2, "amount", 2], [error.row, error.column, w.num_rows]
        w.append_rows(rows.drop(3))
      end

      assert_equal [[1, BigDecimal("1")], [2, BigDecimal("2.5")], [4, BigDecimal("4")]], read_rows, route
    end
  end

  # --- decimal: the two routes -----------------------------------------

  # The route is chosen by the bigdecimal that is loaded: one call of
  # to_s from version 4 on, and exponent and then to_s("F") before.
  def test_the_route_goes_by_the_version_of_bigdecimal
    expected = BigDecimal::VERSION.to_i >= 4 ? :to_s : :exponent

    assert_equal expected, Parket.__send__(:_write_tuning)[:decimal_route]
    output, status = run_ruby('require "parket"; print Parket.__send__(:_write_tuning)[:decimal_route]')

    assert_predicate status, :success?, output
    assert_equal expected.to_s, output
  end

  # Which methods of a BigDecimal each route calls, and how often.
  ROUTE_CALLS = <<~'RUBY'
    require "parket"

    calls = Hash.new(0)
    counting = Module.new do
      define_method(:to_s) { |*arguments| calls[[:to_s, *arguments]] += 1; super(*arguments) }
      define_method(:exponent) { calls[[:exponent]] += 1; super() }
      %i[to_i to_f to_r to_d inspect split sign precision scale hash coerce round truncate].each do |name|
        define_method(name) { |*arguments| calls[[name]] += 1; super(*arguments) }
      end
    end
    BigDecimal.prepend(counting)
    values = [BigDecimal("12.34"), BigDecimal("-0.5"), BigDecimal("0"), BigDecimal("1e30"), BigDecimal("1e-30"),
              BigDecimal("1.234"), BigDecimal("NaN")]
    %i[to_s exponent].each do |route|
      Parket.__send__(:_write_tuning, decimal_route: route)
      calls.clear
      refused = 0
      Parket.write(ARGV[0], schema: { c: "decimal(12, 2)" }) do |w|
        values.each do |value|
          w.append_rows([[value]])
        rescue RangeError
          refused += 1
        end
      end
      conversion = calls.dup
      puts "#{route}: #{refused} refused, #{conversion.sort_by { |call, _| call.map(&:to_s) }.map { |call, count| "#{call.join(" ")} x#{count}" }.join(", ")}"
    end
  RUBY

  # A BigDecimal is asked for its digits and nothing else. A value that
  # is refused is asked once more, for the message. On the second route
  # the exponent alone refuses 1e30 and 1e-30: no text is made of them
  # but for the message.
  def test_what_each_route_asks_of_a_big_decimal
    output, status = run_ruby(ROUTE_CALLS, @out)

    assert_predicate status, :success?, output
    assert_equal "to_s: 4 refused, to_s x11\nexponent: 4 refused, exponent x7, to_s x4, to_s F x5\n", output
  end

  # A BigDecimal whose to_s answers something else than a number.
  UNREADABLE = <<~'RUBY'
    require "parket"

    answers = { "text" => "twelve", "empty" => "", "nil" => nil, "number" => 12, "half" => "1e", "spaced" => " 1.5",
                "plain" => "12.34", "scientific" => "0.1234e2", "utf16" => "1.5".encode("UTF-16LE") }
    $answer = nil
    BigDecimal.prepend(Module.new { define_method(:to_s) { |*arguments| $answer ? $answer[0] : super(*arguments) } })
    %i[to_s exponent].each do |route|
      Parket.__send__(:_write_tuning, decimal_route: route)
      answers.each do |name, answer|
        Parket.write(ARGV[0], schema: { c: "decimal(12, 2)" }) do |w|
          $answer = [answer]
          w << [BigDecimal("12.34")]
          puts "#{route} #{name}: written"
        rescue Parket::RowError => error
          puts "#{route} #{name}: #{error.class}: #{error.message}"
        ensure
          $answer = nil
        end
      end
    end
  RUBY

  def test_a_big_decimal_whose_text_is_no_number
    output, status = run_ruby(UNREADABLE, @out)
    unreadable = 'TypeError: row 0, column "c" (decimal(12, 2)): a BigDecimal whose to_s or exponent does not answer ' \
                 "as a BigDecimal's does"

    assert_predicate status, :success?, output
    expected = ROUTES.flat_map do |route|
      %w[text empty nil number half spaced utf16].map { |name| "#{route} #{name}: #{unreadable}" }.insert(6, "#{route} plain: written", "#{route} scientific: written")
    end

    assert_equal expected.join("\n") + "\n", output
  end

  # --- time of day -------------------------------------------------------

  DAY = 86_400 * (10**9)

  # A time of day is what a reader gives for one: an Integer, the
  # nanoseconds since midnight, whatever the unit of the column. The file
  # stores the count of that unit.
  def test_a_time_of_day_is_stored_as_a_count_of_its_unit
    { "time(ms)" => 10**6, "time(us)" => 10**3, "time(ns)" => 1 }.each do |type, nanos|
      # Midnight, the first and the last count of the unit, and noon.
      counts = [0, 1, (DAY / nanos) - 1, 12 * 3600 * (10**9) / nanos, 45_296_789 * (10**6) / nanos]
      values = counts.map { |count| count * nanos }

      assert_equal counts, stored(type, values), type
      assert_equal values, read_back(type, values), type
      assert_equal values + [nil], read_back(type, values + [nil]), type
    end
  end

  # The storage of a time of day goes by its unit: an INT32 of
  # milliseconds, an INT64 of the other two.
  def test_the_storage_of_a_time_of_day_goes_by_its_unit
    file = Parket.write(@out, schema: { ms: "time(ms)", us: "time(us)", ns: "time(ns) not null" }) { |w| w << [0, 0, 0] }

    assert_equal %i[int32 int64 int64], file.schema.map(&:physical_type)
    assert_equal %i[ms us ns], file.schema.map(&:unit)
    Parket.open(@out) do |f|
      assert_equal file.schema, f.schema
      assert_equal %i[int32 int64 int64], f.row_groups[0].columns.map(&:physical_type)
      assert_equal %i[int32 int64 int64], f.schema.names.map { |name| f.column(name).to_buffer.type }
    end
  end

  # Nothing is rounded: nanoseconds that the unit of the column has no
  # place for are refused, where a timestamp column drops them.
  def test_a_time_of_day_is_a_whole_number_of_its_unit
    { ["time(ms)", 1] => "1 ns is not a whole number of milliseconds: time(ms) keeps multiples of 1000000 nanoseconds",
      ["time(ms)", 999_999] => "999999 ns is not a whole number of milliseconds: time(ms) keeps multiples of 1000000 " \
                               "nanoseconds",
      ["time(ms)", 1_000_001] => "1000001 ns is not a whole number of milliseconds: time(ms) keeps multiples of " \
                                 "1000000 nanoseconds",
      ["time(ms)", DAY - 1] => "86399999999999 ns is not a whole number of milliseconds: time(ms) keeps multiples of " \
                               "1000000 nanoseconds",
      ["time(ms)", 1_500_000_000_500] => "1500000000500 ns is not a whole number of milliseconds: time(ms) keeps " \
                                         "multiples of 1000000 nanoseconds",
      ["time(us)", 1] => "1 ns is not a whole number of microseconds: time(us) keeps multiples of 1000 nanoseconds",
      ["time(us)", 1_000_999] => "1000999 ns is not a whole number of microseconds: time(us) keeps multiples of 1000 " \
                                 "nanoseconds",
      ["time(us)", DAY - 1] => "86399999999999 ns is not a whole number of microseconds: time(us) keeps multiples of " \
                               "1000 nanoseconds" }.each do |(type, value), what|
      assert_equal %(row 0, column "c" (#{type}): #{what}), refused(type, value, RangeError)
    end
  end

  def test_times_of_day_out_of_range
    %w[time(ms) time(us) time(ns)].each do |type|
      { DAY => "86400000000000", -1 => "-1", -(10**6) => "-1000000", (DAY * 2) - (10**6) => "172799999000000",
        2**62 => "4611686018427387904", -(2**63) => "-9223372036854775808", 2**64 => "18446744073709551616",
        10**50 => "1000000000000000000000000000000000000000… (51 digits)" }.each do |value, number|
        assert_equal %(row 0, column "c" (#{type}): #{number} is out of range for #{type}, which holds the ) +
                     "nanoseconds since midnight, 0 to 86399999999999", refused(type, value, RangeError)
      end
    end
  end

  # A time of day is a number that says what it counts: nothing that has a
  # clock of its own is taken for one, and no number that is not exact.
  def test_what_a_time_column_refuses
    expected = "expected an Integer, the nanoseconds since midnight, got"
    clock = "; a Time is an instant, and a time of day is what its clock reads: the nanoseconds since its midnight"
    { Time.at(0) => "Time#{clock}", Time.now.utc => "Time#{clock}", Date.new(2026, 1, 1) => "Date",
      DateTime.new(2026, 1, 1, 12) => "DateTime", 0.0 => "Float 0.0", 1.5e9 => "Float 1500000000.0",
      "12:34:56" => "String", :noon => "Symbol", BigDecimal("1000000") => "BigDecimal", 1000r => "Rational",
      true => "true", [0] => "Array", (0..1) => "Range" }.each do |value, got|
      %w[time(ms) time(us) time(ns)].each do |type|
        assert_equal %(row 0, column "c" (#{type}): #{expected} #{got}), refused(type, value, TypeError)
      end
    end
    assert_equal 'row 0, column "c" (time(us) not null): nil in a column that is not nullable',
                 refused("time(us) not null", nil, TypeError)
  end

  # --- uuid --------------------------------------------------------------

  UUIDS = %w[00000000-0000-0000-0000-000000000000 550e8400-e29b-41d4-a716-446655440000
             ffffffff-ffff-ffff-ffff-ffffffffffff 01234567-89ab-cdef-0123-456789abcdef].freeze

  # A UUID is what a reader gives for one: its 36 characters. The file
  # stores the 16 bytes they stand for, most significant first.
  def test_a_uuid_is_stored_as_its_sixteen_bytes
    assert_equal UUIDS + [nil], read_back("uuid", UUIDS + [nil])
    Parket.write(@out, schema: { u: "uuid not null" }, compression: :uncompressed, dictionary: false) do |w|
      w.append_rows(UUIDS.map { |uuid| [uuid] })
    end
    Parket.open(@out) do |f|
      assert_equal [:uuid, :fixed_len_byte_array, 16], f.schema["u"].then { |field| [field.type, field.physical_type, field.length] }
      assert_equal UUIDS, f.column("u").to_a
    end
    # The bytes themselves, one value after the other in the one page of
    # the file, which is neither compressed nor encoded.
    assert_includes File.binread(@out), UUIDS.map { |uuid| [uuid.delete("-")].pack("H*") }.join
  end

  # The digits in either case, and the String in any encoding that ASCII
  # is part of, frozen or not, of a subclass or not; what is read back is
  # in lower case.
  def test_a_uuid_in_either_case_and_in_any_ascii_compatible_encoding
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    mixed = "550E8400-e29B-41d4-A716-44665544aBcD"
    given = [uuid.upcase, mixed, uuid.b, uuid.encode("US-ASCII"), uuid.encode("ISO-8859-1"), uuid.encode("Shift_JIS"),
             uuid.encode("Windows-1252"), +uuid, Class.new(String).new(uuid), uuid.upcase.b]
    expected = [uuid, mixed.downcase] + ([uuid] * 8)

    assert_equal expected, read_back("uuid", given)
    assert_equal expected.map { |text| [text, Encoding::UTF_8] }, read_back("uuid", given).map { |text| [text, text.encoding] }
  end

  FORM = "the 36 characters of a UUID, 32 hexadecimal digits in groups of 8, 4, 4, 4 and 12, as in " \
         '"550e8400-e29b-41d4-a716-446655440000"'

  # A String that is not a UUID as a reader writes one: of another
  # length, with another character, with its hyphens elsewhere, in
  # braces, as a URN, without hyphens, or as its 16 bytes.
  def test_strings_that_are_no_uuid
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    { "" => 0, "550e8400" => 8, uuid[0, 35] => 35, "#{uuid}0" => 37, " #{uuid}" => 37, "#{uuid}\n" => 37,
      "{#{uuid}}" => 38, "urn:uuid:#{uuid}" => 45, uuid.delete("-") => 32, "#{uuid.delete("-")}----" => 36,
      "550e8400e-29b-41d4-a716-446655440000" => 36, "550e8400-e29b-41d4-a716_446655440000" => 36,
      "550e8400-e29b-41d4-a716-44665544000g" => 36, "550e8400-e29b-41d4-a716-44665544000 " => 36,
      "g50e8400-e29b-41d4-a716-446655440000" => 36, "550e8400-e29b-41d4-a716-4466554400\x00\x00" => 36,
      "550e8400-e29b-41d4-a716-44665544000/" => 36, "550e8400-e29b-41d4-a716-44665544000:" => 36,
      "550e8400-e29b-41d4-a716-44665544000@" => 36, "550e8400-e29b-41d4-a716-44665544000`" => 36,
      "+50e8400-e29b-41d4-a716-446655440000" => 36, "0x0e8400-e29b-41d4-a716-446655440000" => 36,
      ("\x00" * 36) => 36, ("-" * 36) => 36, "UUIDUUID-UUID-UUID-UUID-UUIDUUIDUUID" => 36 }.each do |value, bytes|
      assert_equal %(row 0, column "c" (uuid): a String of #{bytes} bytes that is not #{FORM}), refused("uuid", value, RangeError),
                   value.inspect
    end
    # The 16 bytes of a UUID are not its text, whatever they are.
    assert_equal %(row 0, column "c" (uuid): a String of 16 bytes that is not #{FORM}),
                 refused("uuid", "0123456789abcdef".b, RangeError)
  end

  # The characters of a UUID are ASCII. A String with any other, or in an
  # encoding that ASCII is no part of, is none: nothing is transcoded,
  # and the bytes of such a String are not taken for ASCII because they
  # happen to look like it.
  def test_a_uuid_is_ascii_text
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    { uuid.encode("UTF-16LE") => "UTF-16LE", uuid.encode("UTF-16BE") => "UTF-16BE", uuid.encode("UTF-32LE") => "UTF-32LE",
      uuid.encode("UTF-16") => "UTF-16",
      # Thirty-six bytes that are a UUID in ASCII, and eighteen other
      # characters in UTF-16.
      uuid.dup.force_encoding("UTF-16LE") => "UTF-16LE", uuid.dup.force_encoding("UTF-16BE") => "UTF-16BE",
      # Nine characters in UTF-32.
      uuid.dup.force_encoding("UTF-32LE") => "UTF-32LE",
      # A digit of another script, and a hyphen of another kind.
      "550e8400-e29b-41d4-a716-44665544000０" => "UTF-8", "550e8400–e29b-41d4-a716-446655440000" => "UTF-8",
      "550e8400-e29b-41d4-a716-44665544000\xFF" => "UTF-8",
      "550e8400-e29b-41d4-a716-44665544000\xE9".b => "BINARY",
      "550e8400-e29b-41d4-a716-44665544000\xE9".dup.force_encoding("ISO-8859-1") => "ISO-8859-1" }.each do |value, encoding|
      message = refused("uuid", value, RangeError)

      assert_equal %(row 0, column "c" (uuid): a String in #{encoding} that is not ASCII text; a uuid column takes #{FORM}),
                   message.sub("ASCII-8BIT", "BINARY"), value.encoding.to_s
    end
  end

  def test_what_a_uuid_column_refuses
    expected = "expected a String, the 36 characters of a UUID, got"
    { :"550e8400-e29b-41d4-a716-446655440000" => "Symbol", 0 => "Integer 0", (2**127) => "Integer #{2**127}",
      113_059_749_145_936_325_402_354_257_176_981_405_696 => "Integer 113059749145936325402354257176981405696",
      1.5 => "Float 1.5", true => "true", ["550e8400-e29b-41d4-a716-446655440000"] => "Array",
      Time.at(0) => "Time" }.each do |value, got|
      assert_equal %(row 0, column "c" (uuid): #{expected} #{got}), refused("uuid", value, TypeError)
    end
    assert_equal 'row 0, column "c" (uuid not null): nil in a column that is not nullable',
                 refused("uuid not null", nil, TypeError)
  end

  # --- fixed_binary ------------------------------------------------------

  # A fixed_binary column takes a String of exactly as many bytes as its
  # values have, whatever the bytes are and whatever the String says its
  # encoding is, and gives them back as bytes.
  def test_a_fixed_binary_value_is_stored_as_its_bytes
    values = ["abcd", "\x00\x00\x00\x00".b, "\xFF\xFE\xFD\xFC".b, "é12", "ab".encode("UTF-16LE"), "a".encode("UTF-32LE"),
              "\xFF\xFFab", +"mute", Class.new(String).new("subc"), "日x"]
    expected = values.map(&:b)

    assert_equal expected, read_back("fixed_binary(4)", values)
    assert_equal expected + [nil], read_back("fixed_binary(4)", values + [nil])
    assert(read_back("fixed_binary(4)", values).all? { |value| value.encoding == Encoding::BINARY && value.frozen? })
    file = Parket.write(@out, schema: { c: "fixed_binary(4) not null" }) { |w| w.append_rows(values.map { |value| [value] }) }

    assert_equal [:fixed_binary, :fixed_len_byte_array, 4], file.schema["c"].then { |f| [f.type, f.physical_type, f.length] }
    Parket.open(@out) { |f| assert_equal file.schema, f.schema }
  end

  # Of one byte, of sixteen that are no UUID to any reader, and of
  # thousands.
  def test_fixed_binary_columns_of_other_widths
    { 1 => ["a", "\x00".b, "\xFF".b], 16 => ["0123456789abcdef", "\x00".b * 16, [("550e8400e29b41d4a716446655440000")].pack("H*")],
      65 => ["x" * 65, "\x80".b * 65], 5000 => [Random.new(1).bytes(5000), "z" * 5000] }.each do |width, values|
      type = "fixed_binary(#{width})"

      assert_equal values.map(&:b) + [nil], read_back(type, values + [nil]), type
      Parket.open(@out) { |f| assert_equal [:fixed_binary, width], [f.schema["c"].type, f.schema["c"].length] }
    end
  end

  def test_a_fixed_binary_value_has_the_bytes_of_its_column
    { "" => 0, "abc" => 3, "abcde" => 5, "é1" => 3, "abcde".dup.force_encoding("UTF-16LE") => 5, ("x" * 4000) => 4000,
      "日本" => 6 }.each do |value, bytes|
      assert_equal %(row 0, column "c" (fixed_binary(4)): a String of #{bytes} bytes, and every value of fixed_binary(4) has 4),
                   refused("fixed_binary(4)", value, RangeError)
    end
    assert_equal 'row 0, column "c" (fixed_binary(16) not null): a String of 36 bytes, and every value of ' \
                 "fixed_binary(16) has 16",
                 refused("fixed_binary(16) not null", "550e8400-e29b-41d4-a716-446655440000", RangeError)
  end

  def test_what_a_fixed_binary_column_refuses
    { :abcd => "Symbol", 1234 => "Integer 1234", 1.5 => "Float 1.5", %w[a b c d] => "Array", true => "true",
      Time.at(0) => "Time" }.each do |value, got|
      assert_equal %(row 0, column "c" (fixed_binary(4)): expected a String, got #{got}),
                   refused("fixed_binary(4)", value, TypeError)
    end
    assert_equal 'row 0, column "c" (fixed_binary(4) not null): nil in a column that is not nullable',
                 refused("fixed_binary(4) not null", nil, TypeError)
  end

  # Nothing is asked of a value to make it fit, as for every other type.
  def test_no_conversion_method_of_a_value_is_called_for_the_new_types
    calls = []
    lenient = Class.new do
      %i[to_i to_int to_f to_s to_str to_sym to_r to_time coerce inspect nil? ! == hash bytesize size length].each do |name|
        define_method(name) { |*| calls << name and raise "#{name} was called" }
      end
    end
    Parket.write(@out, schema: { a: "time(ms)", b: "time(ns)", c: :uuid, d: "fixed_binary(2)" }) do |w|
      4.times do |column|
        row = [0, 0, UUIDS[1], "ab"]
        row[column] = lenient.new
        error = assert_raises(TypeError) { w << row }

        assert_match(/, got #<Class:0x\h+>\z/, error.message)
        assert_raises(TypeError) { w.append_rows([row]) }
        assert_raises(TypeError) { w.append_rows([w.schema.names.zip(row).to_h]) }
        assert_raises(TypeError) { w.append_batch(row.map { |cell| [cell] }) }
      end

      assert_equal 0, w.num_rows
    end

    assert_empty calls
  end

  # A refused value among others: the rows before it are appended, the
  # error names its row and its column, and the writer goes on.
  def test_a_value_of_a_new_type_refused_among_other_rows
    schema = { t: "time(us)", u: "uuid not null", f: "fixed_binary(3)" }
    good = Array.new(3000) { |index| [index * 1000, format("%08x-0000-4000-8000-%012x", index, index), format("%03d", index % 1000)] }
    { [1500, 0] => [RangeError, "t", /\Arow 1500, column "t" \(time\(us\)\): 1 ns is not a whole number of microseconds/, 1],
      [2999, 1] => [RangeError, "u", /\Arow 2999, column "u" \(uuid not null\): a String of 4 bytes that is not the 36/, "nope"],
      [0, 1] => [TypeError, "u", /\Arow 0, column "u" \(uuid not null\): nil in a column that is not nullable\z/, nil],
      [1024, 2] => [RangeError, "f", /\Arow 1024, column "f" \(fixed_binary\(3\)\): a String of 2 bytes, and every/, "ab"] }
      .each do |(row, column), (error_class, name, message, value)|
      rows = good.map(&:dup)
      rows[row][column] = value
      WriteShapes::SHAPES.each do |shape, append|
        Parket.write(@out, schema:) do |w|
          error = assert_raises(error_class, shape) { append.call(w, rows) }

          assert_kind_of Parket::RowError, error
          assert_match message, error.message, shape
          assert_equal [row, name], [error.row, error.column], shape
          # One row at a time leaves what was appended before the row;
          # so does every other way.
          assert_equal row, w.num_rows, shape
          w << good[row]
        end

        assert_equal good.first(row) + [good[row]], read_rows, shape
      end
    end
  end
end
