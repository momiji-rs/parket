# frozen_string_literal: true

require "test_helper"
require "stringio"
require_relative "handmade"

# Dates, timestamps, times of day and decimals. The expected values are the
# literals of test/fixtures/gen/README.md and test/fixtures/pyarrow/README.md;
# those of the three parquet-ruby files are what its own tests assert and
# what `datagen show` prints for them.
class TypesTemporalDecimalTest < Minitest::Test
  # temporal.parquet: 7 rows in one row group. Rows: the epoch,
  # 2023-11-14 22:13:20.123456789, null, one unit before the epoch,
  # 1900-01-01, the latest value and the earliest value. A naive column
  # holds the same integers as its _utc twin.
  TIMESTAMPS_MS = [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123_000), nil,
                   Time.utc(1969, 12, 31, 23, 59, 59, 999_000), Time.utc(1900, 1, 1, 0, 0, 0),
                   Time.utc(9999, 12, 31, 23, 59, 59, 999_000), Time.utc(1, 1, 1, 0, 0, 0)].freeze
  TIMESTAMPS_US = [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123_456), nil,
                   Time.utc(1969, 12, 31, 23, 59, 59, 999_999), Time.utc(1900, 1, 1, 0, 0, 0),
                   Time.utc(9999, 12, 31, 23, 59, 59, 999_999), Time.utc(1, 1, 1, 0, 0, 0)].freeze
  TIMESTAMPS_NS = [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123_456.789r), nil,
                   Time.utc(1969, 12, 31, 23, 59, 59, 999_999.999r), Time.utc(1900, 1, 1, 0, 0, 0),
                   Time.utc(2262, 4, 11, 23, 47, 16, 854_775.807r),
                   Time.utc(1677, 9, 21, 0, 12, 43, 145_224.192r)].freeze
  TEMPORAL = {
    "date" => [Date.new(1970, 1, 1), Date.new(2024, 2, 29), nil, Date.new(1969, 12, 31), Date.new(1900, 1, 1),
               Date.new(9999, 12, 31), Date.new(1, 1, 1, Date::GREGORIAN)],
    "time_ms" => [0, 45_296_789_000_000, nil, 1_000_000, 3_600_000_000_000, 86_399_999_000_000, 1_000_000_000],
    "time_us" => [0, 45_296_789_012_000, nil, 1000, 3_600_000_000_000, 86_399_999_999_000, 1_000_000_000],
    "time_ns" => [0, 45_296_789_012_345, nil, 1, 3_600_000_000_000, 86_399_999_999_999, 1_000_000_000],
    "ts_ms" => TIMESTAMPS_MS,
    "ts_us" => TIMESTAMPS_US,
    "ts_ns" => TIMESTAMPS_NS,
    "ts_ms_utc" => TIMESTAMPS_MS,
    "ts_us_utc" => TIMESTAMPS_US,
    "ts_ns_utc" => TIMESTAMPS_NS
  }.freeze

  # decimals.parquet: 6 rows in one row group, a null in row 2. One column
  # per way Parquet stores a DECIMAL, and a 256-bit one.
  DECIMALS = {
    "d_i32" => [BigDecimal("123.45"), BigDecimal("-9999999.99"), nil, BigDecimal("0.00"), BigDecimal("0.01"),
                BigDecimal("-0.01")],
    "d_i64" => [BigDecimal("99999999999999.9999"), BigDecimal("-99999999999999.9999"), nil, BigDecimal("0.0000"),
                BigDecimal("1.0000"), BigDecimal("-0.0001")],
    "d_flba" => [BigDecimal("9999999999999999999999999999.9999999999"),
                 BigDecimal("-9999999999999999999999999999.9999999999"), nil, BigDecimal("0.0000000000"),
                 BigDecimal("0.0000000001"), BigDecimal("-1234567890.1234567890")],
    "d_bytes" => [BigDecimal("123.45"), BigDecimal("-99999999.99"), nil, BigDecimal("0.00"), BigDecimal("0.01"),
                  BigDecimal("-0.01")],
    "d_scale0" => [BigDecimal("42"), BigDecimal("-7"), nil, BigDecimal("0"), BigDecimal("99999"),
                   BigDecimal("-99999")],
    "d256" => [BigDecimal("99999999999999999999999999999999999999.99999999999999999999999999999999999999"),
               BigDecimal("-99999999999999999999999999999999999999.99999999999999999999999999999999999999"), nil,
               BigDecimal("0.00000000000000000000000000000000000000"),
               BigDecimal("0.00000000000000000000000000000000000001"),
               BigDecimal("1.00000000000000000000000000000000000000")]
  }.freeze

  def temporal(&)
    Parket.open(fixture("gen", "temporal.parquet"), &)
  end

  def decimals(&)
    Parket.open(fixture("gen", "decimals.parquet"), &)
  end

  # What assert_equal alone lets through: Time#== ignores the zone, Date#==
  # and BigDecimal#== hold for other numeric classes too.
  def exact(value)
    case value
    when Array then value.map { |element| exact(element) }
    when Hash then value.transform_values { |element| exact(element) }
    when Time then [:time, value.to_i, value.nsec, value.utc?]
    when Date then [value.class, value.jd]
    when BigDecimal then [:decimal, value.to_s]
    else value
    end
  end

  def assert_exactly(expected, actual, message = nil)
    assert_equal exact(expected), exact(actual), message
  end

  # See each_row_test: how many slots of the row scratch a scan may use.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  # The bytes of +name+ with the first occurrence of +from+ replaced by
  # +to+. Both gen fixtures are uncompressed and every column chunk starts
  # with its dictionary page, so the first occurrence of a value's bytes is
  # that value in the dictionary; the later ones are statistics.
  def patched(name, from, to)
    bytes = File.binread(fixture("gen", name))
    at = bytes.index(from) or flunk "#{name} does not hold #{from.unpack1("H*")}"
    bytes[at, from.bytesize] = to
    StringIO.new(bytes)
  end

  # +value+ as Parquet stores a decimal in a FIXED_LEN_BYTE_ARRAY of
  # +width+ bytes: big-endian two's complement.
  def fixed(value, width)
    [(value % (256**width)).to_s(16).rjust(width * 2, "0")].pack("H*")
  end

  # --- dates -----------------------------------------------------------

  def test_dates
    dates = temporal { |f| f.column("date").to_a }

    assert_equal TEMPORAL["date"], dates
    assert_equal [2_440_588, 2_460_370, nil, 2_440_587, 2_415_021, 5_373_484, 1_721_426], dates.map { |date| date&.jd }
    assert_equal [Date, Date, NilClass, Date, Date, Date, Date], dates.map(&:class)
    assert_equal %w[1970-01-01 2024-02-29 1969-12-31 1900-01-01 9999-12-31], dates.values_at(0, 1, 3, 4, 5).map(&:to_s)
  end

  # Date.jd reads a day before 1582-10-15 in the Julian calendar, so it
  # prints differently. It is the same day: Date#== compares the day.
  def test_dates_before_the_gregorian_reform_are_the_same_day
    early = temporal { |f| f.each_row(columns: ["date"]).to_a.last["date"] }

    assert_equal Date.new(1, 1, 1, Date::GREGORIAN), early
    assert_equal "0001-01-01", early.gregorian.to_s
    assert_equal [1, 1, 1], early.gregorian.then { |date| [date.year, date.month, date.day] }
    refute_equal Date.new(1, 1, 1), early
  end

  # The 32-bit extremes: years 5,881,580 and -5,877,520.
  def test_dates_at_the_ends_of_the_arrow_range
    latest_in_file = [2_932_896].pack("l<")
    last = Parket.open(patched("temporal.parquet", latest_in_file, [(2**31) - 1].pack("l<"))) do |f|
      f.column("date").to_a
    end
    first = Parket.open(patched("temporal.parquet", latest_in_file, [-(2**31)].pack("l<"))) do |f|
      f.each_batch(columns: ["date"]).first["date"]
    end

    assert_equal [2_149_924_235, 5_881_580], [last[5].jd, last[5].year]
    assert_equal [-2_145_043_060, -5_877_520], [first[5].jd, first[5].year]
    assert_equal TEMPORAL["date"].values_at(0, 1, 2, 3, 4, 6), last.values_at(0, 1, 2, 3, 4, 6)
  end

  def test_dates_are_fresh_objects
    one, two = temporal { |f| [f.column("date").to_a, f.column("date").to_a] }

    refute(one.compact.any?(&:frozen?))
    one.zip(two).each { |a, b| refute_same a, b unless a.nil? }
  end

  # --- time of day -----------------------------------------------------

  def test_time_of_day_is_integer_nanoseconds_whatever_the_unit
    temporal do |f|
      %w[time_ms time_us time_ns].each do |name|
        values = f.column(name).to_a

        assert_equal TEMPORAL[name], values, name
        assert_equal [Integer, Integer, NilClass, Integer, Integer, Integer, Integer], values.map(&:class), name
      end
      assert_equal [:ms, :us, :ns], %w[time_ms time_us time_ns].map { |name| f.schema[name].unit }
    end
  end

  def test_the_last_nanosecond_of_the_day
    row = temporal { |f| f.each_row(as: :array, columns: %w[time_ms time_us time_ns], offset: 5, limit: 1).first }

    assert_equal [(86_400 * (10**9)) - (10**6), (86_400 * (10**9)) - (10**3), (86_400 * (10**9)) - 1], row
  end

  # Microseconds are stored in 64 bits. Whatever fits 64 bits as
  # nanoseconds is passed on, even though it is no time of day.
  def test_time_of_day_in_microseconds_up_to_the_64_bit_limit
    last_in_file = [86_399_999_999].pack("q<")
    largest = (2**63) / 1000

    [largest, -largest].each do |micros|
      Parket.open(patched("temporal.parquet", last_in_file, [micros].pack("q<"))) do |f|
        assert_equal micros * 1000, f.column("time_us").to_a[5], micros
      end
    end
  end

  def test_time_of_day_in_microseconds_past_the_64_bit_limit_is_a_format_error
    last_in_file = [86_399_999_999].pack("q<")
    message = "a time of day in microseconds is too large to be counted in nanoseconds"

    [(2**63) - 1, ((2**63) / 1000) + 1, -(2**63)].each do |micros|
      Parket.open(patched("temporal.parquet", last_in_file, [micros].pack("q<"))) do |f|
        assert_equal message, assert_raises(Parket::FormatError) { f.column("time_us").to_a }.message
        assert_equal message, assert_raises(Parket::FormatError) { f.each_row { flunk "yielded a row" } }.message
        error = assert_raises(Parket::FormatError) { f.each_batch(as: :array) { flunk "yielded a batch" } }
        assert_equal message, error.message
        assert_equal TEMPORAL["time_ns"], f.column("time_ns").to_a
      end
    end
  end

  # --- timestamps ------------------------------------------------------

  def test_timestamps_in_every_unit
    temporal do |f|
      %w[ts_ms ts_us ts_ns ts_ms_utc ts_us_utc ts_ns_utc].each do |name|
        values = f.column(name).to_a

        assert_exactly TEMPORAL[name], values, name
        assert_equal [Time, Time, NilClass, Time, Time, Time, Time], values.map(&:class), name
      end
    end
  end

  # Seconds since the epoch and the nanoseconds past that second.
  def test_timestamp_seconds_and_nanoseconds
    parts = temporal do |f|
      %w[ts_ms ts_us ts_ns].to_h { |name| [name, f.column(name).to_a.map { |time| time && [time.to_i, time.nsec] }] }
    end

    assert_equal [[0, 0], [1_700_000_000, 123_000_000], nil, [-1, 999_000_000], [-2_208_988_800, 0],
                  [253_402_300_799, 999_000_000], [-62_135_596_800, 0]], parts["ts_ms"]
    assert_equal [[0, 0], [1_700_000_000, 123_456_000], nil, [-1, 999_999_000], [-2_208_988_800, 0],
                  [253_402_300_799, 999_999_000], [-62_135_596_800, 0]], parts["ts_us"]
    assert_equal [[0, 0], [1_700_000_000, 123_456_789], nil, [-1, 999_999_999], [-2_208_988_800, 0],
                  [9_223_372_036, 854_775_807], [-9_223_372_037, 145_224_192]], parts["ts_ns"]
  end

  # One unit before the epoch is in second -1, not in second 0.
  def test_timestamps_before_the_epoch
    row = temporal { |f| f.each_row(columns: %w[ts_ms ts_us ts_ns], offset: 3, limit: 1).first }

    assert_equal ["1969-12-31 23:59:59.999 UTC", "1969-12-31 23:59:59.999999 UTC", "1969-12-31 23:59:59.999999999 UTC"],
                 row.values.map(&:inspect)
    assert_equal [-1r / 1000, -1r / 1_000_000, -1r / 1_000_000_000], row.values.map(&:to_r)
    assert_equal [999r / 1000, 999_999r / 1_000_000, 999_999_999r / 1_000_000_000], row.values.map(&:subsec)
  end

  def test_nanoseconds_are_kept
    time = temporal { |f| f.each_batch(as: :array, columns: ["ts_ns_utc"]).first[0][1] }

    assert_equal "2023-11-14 22:13:20.123456789 UTC", time.inspect
    assert_equal 123_456_789, time.nsec
    assert_equal 123_456_789r / 1_000_000_000, time.subsec
    assert_equal 1_700_000_000_123_456_789, (time.to_i * (10**9)) + time.nsec
  end

  def test_nanosecond_timestamps_at_the_ends_of_64_bits
    latest, earliest = temporal { |f| f.column("ts_ns").to_a.last(2) }

    assert_equal (2**63) - 1, (latest.to_i * (10**9)) + latest.nsec
    assert_equal(-(2**63), (earliest.to_i * (10**9)) + earliest.nsec)
    assert_equal ["2262-04-11 23:47:16.854775807 UTC", "1677-09-21 00:12:43.145224192 UTC"],
                 [latest.inspect, earliest.inspect]
  end

  # Past what a count of nanoseconds reaches: some 292 million years.
  def test_millisecond_timestamps_at_the_ends_of_64_bits
    latest_in_file = [253_402_300_799_999].pack("q<")
    times = [(2**63) - 1, -(2**63)].map do |millis|
      Parket.open(patched("temporal.parquet", latest_in_file, [millis].pack("q<"))) { |f| f.column("ts_ms").to_a[5] }
    end

    assert_equal [[9_223_372_036_854_775, 807_000_000, 292_278_994],
                  [-9_223_372_036_854_776, 192_000_000, -292_275_055]],
                 times.map { |time| [time.to_i, time.nsec, time.year] }
    assert(times.all?(&:utc?))
  end

  def test_every_timestamp_is_in_utc
    times = temporal { |f| f.each_row(as: :array, columns: %w[ts_ms ts_us ts_ns ts_ms_utc ts_us_utc ts_ns_utc]).to_a }

    times.flatten.compact.each do |time|
      assert_predicate time, :utc?
      assert_equal 0, time.utc_offset
      assert_equal "UTC", time.zone
    end
  end

  # A column that is not adjusted to UTC holds wall-clock fields. They come
  # out as the fields of a UTC Time; Field#utc? tells the two kinds apart.
  def test_naive_timestamps_carry_their_wall_clock_fields
    temporal do |f|
      naive = f.column("ts_us").to_a[1]

      assert_equal [2023, 11, 14, 22, 13, 20, 123_456], [naive.year, naive.month, naive.day, naive.hour, naive.min,
                                                         naive.sec, naive.usec]
      assert_equal [false, false, false, true, true, true],
                   %w[ts_ms ts_us ts_ns ts_ms_utc ts_us_utc ts_ns_utc].map { |name| f.schema[name].utc? }
      %w[ms us ns].each do |unit|
        assert_exactly f.column("ts_#{unit}_utc").to_a, f.column("ts_#{unit}").to_a, unit
      end
    end
  end

  def test_times_are_fresh_objects
    rows = temporal { |f| f.each_row(as: :array, columns: %w[ts_ms ts_ms_utc]).to_a }

    refute(rows.flatten.compact.any?(&:frozen?))
    rows.each { |naive, utc| refute_same naive, utc unless naive.nil? }
  end

  # ts_int96.parquet, written by pyarrow: INT96 is a Julian day and the
  # nanoseconds of that day. Rows: 2023-11-14 22:13:20.000000001, null,
  # the epoch, and one nanosecond before it.
  def test_int96_timestamps
    Parket.open(fixture("pyarrow", "ts_int96.parquet")) do |f|
      field = f.schema["c"]
      times = f.column("c").to_a

      assert_equal [:timestamp, :int96, :ns, false], [field.type, field.physical_type, field.unit, field.utc?]
      assert_exactly [Time.utc(2023, 11, 14, 22, 13, 20, 0.001r), nil, Time.utc(1970, 1, 1, 0, 0, 0),
                      Time.utc(1969, 12, 31, 23, 59, 59, 999_999.999r)], times
      assert_equal [[1_700_000_000, 1], nil, [0, 0], [-1, 999_999_999]],
                   times.map { |time| time && [time.to_i, time.nsec] }
      assert_exactly [{ "c" => times[0] }, { "c" => nil }, { "c" => times[2] }, { "c" => times[3] }], f.each_row.to_a
      assert_exactly [[times]], f.each_batch(as: :array).to_a
    end
  end

  # --- INT96 outside the years that 64-bit nanoseconds reach -----------

  DAY_NANOS = 86_400_000_000_000

  def julian(year, month, day) = Date.new(year, month, day, Date::GREGORIAN).jd

  # Six rows of INT96 values, written here because no fixture has them:
  #
  #   ts     nullable; the first and the last day a four-digit year has,
  #          and other moments outside 1677 to 2262, one of them with
  #          nanoseconds
  #   near   the earliest and the latest moment that 64-bit nanoseconds
  #          hold, and others near the epoch
  #   far    a value as Spark writes the year 290000: its timestamps are
  #          64-bit microseconds, and so near their end its conversion
  #          wraps around, to a day and nanoseconds that are both
  #          negative. Read as wrapping microseconds they are the moment
  #          it meant.
  #   event  a struct of `at`, the values of `ts` without the null, and
  #          `n`, the row
  #   times  a list of one element per row, the values of `near` in
  #          reverse
  def int96_file
    h = Handmade
    ts = [h.int96(julian(1, 1, 1), 0), h.int96(julian(1600, 2, 29), DAY_NANOS / 2), h.int96(julian(2024, 1, 1), 0), nil,
          h.int96(julian(2500, 1, 1), 1), h.int96(julian(9999, 12, 31), DAY_NANOS - 1)]
    near = [h.int96(julian(2024, 1, 1), 1), h.int96(julian(1969, 12, 31), DAY_NANOS - 1), h.int96(julian(1970, 1, 1), 0),
            h.int96(julian(2262, 4, 11), 85_636_854_775_807), h.int96(julian(1677, 9, 21), 763_145_224_192),
            h.int96(julian(1970, 1, 2), 0)]
    far = [h.int96(-105_862_232, -32_509_551_616_000)] + ([h.int96(julian(1970, 1, 1), 0)] * 5)
    one_each = h.v1_levels([0] * 6, 1) + h.v1_levels([1] * 6, 1)
    h.file(6, roots: 5,
              schema: [h.element("ts", type: h::INT96, repetition: h::OPTIONAL), h.element("near", type: h::INT96),
                       h.element("far", type: h::INT96), h.element("event", children: 2),
                       h.element("at", type: h::INT96), h.element("n", type: h::INT32),
                       h.element("times", type: h::INT96, repetition: h::REPEATED)],
              leaves: [{ type: h::INT96, path: ["ts"],
                         pages: h.data_page(6, h.v1_levels(ts.map { |value| value ? 1 : 0 }, 1) + ts.compact.join) },
                       { type: h::INT96, path: ["near"], pages: h.data_page(6, near.join) },
                       { type: h::INT96, path: ["far"], pages: h.data_page(6, far.join) },
                       { type: h::INT96, path: %w[event at], pages: h.data_page(6, ts.compact.join + ts[0]) },
                       { type: h::INT32, path: %w[event n], pages: h.data_page(6, (0...6).to_a.pack("l<*")) },
                       { type: h::INT96, path: ["times"], pages: h.data_page(6, one_each + near.reverse.join) }])
  end

  INT96_TS = [Time.utc(1, 1, 1), Time.utc(1600, 2, 29, 12), Time.utc(2024, 1, 1), nil,
              Time.utc(2500, 1, 1, 0, 0, 0, 0.001r), Time.utc(9999, 12, 31, 23, 59, 59, 999_999.999r)].freeze
  INT96_NEAR = [Time.utc(2024, 1, 1, 0, 0, 0, 0.001r), Time.utc(1969, 12, 31, 23, 59, 59, 999_999.999r),
                Time.utc(1970, 1, 1), Time.utc(2262, 4, 11, 23, 47, 16, 854_775.807r),
                Time.utc(1677, 9, 21, 0, 12, 43, 145_224.192r), Time.utc(1970, 1, 2)].freeze
  INT96_FAR = ([Time.utc(290_000, 12, 30, 23)] + ([Time.utc(1970, 1, 1)] * 5)).freeze
  INT96_AT = (INT96_TS.compact + [INT96_TS[0]]).freeze

  # arrow-rs hands an INT96 value out as 64-bit nanoseconds, computed
  # with arithmetic that wraps around: 0001-01-01 came back as 1754, and
  # 9999-12-31 as 1816, from every way of reading the column. They are
  # read exactly now, at the top level, inside a struct and inside a
  # list, on any number of threads and from any row.
  def test_int96_timestamps_outside_the_range_of_nanoseconds
    bytes = int96_file
    columns = { "ts" => INT96_TS, "near" => INT96_NEAR, "far" => INT96_FAR,
                "event" => INT96_AT.each_with_index.map { |at, n| { "at" => at, "n" => n } },
                "times" => INT96_NEAR.reverse.map { |time| [time] } }

    assert_equal [[-62_135_596_800, 0], [-11_670_955_200, 0], [1_704_067_200, 0], nil, [16_725_225_600, 1],
                  [253_402_300_799, 999_999_999]], INT96_TS.map { |time| time && [time.to_i, time.nsec] }
    [0, 1, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        assert_equal "ts: timestamp(ns)\nnear: timestamp(ns) not null\nfar: timestamp(ns) not null\n" \
                     "event: struct<at: timestamp(ns), n: int32> not null\ntimes: list<timestamp(ns)> not null",
                     f.schema.to_s
        columns.each { |name, cells| assert_exactly cells, f.column(name).to_a, "#{name}, threads: #{threads}" }
        assert_exactly columns.values.transpose, f.each_row(as: :array).to_a
        assert_exactly [columns.transform_values { |cells| cells.first(4) }, columns.transform_values { |cells| cells.last(2) }],
                       f.each_batch(size: 4).to_a
        assert_exactly columns.values.reverse.transpose[1, 4],
                       f.each_row(as: :array, columns: columns.keys.reverse, offset: 1, limit: 4).to_a
        assert_exactly [[INT96_TS[3, 2], INT96_NEAR.reverse[3, 2].map { |time| [time] }], [INT96_TS[5, 1], [[INT96_NEAR[0]]]]],
                       f.each_batch(size: 2, as: :array, columns: %w[ts times], offset: 3).to_a
      end
    end
  end

  # The same in pieces: both decodes of a piece have to keep to its rows.
  def test_int96_timestamps_in_pieces
    bytes = int96_file
    previous = Parket.__send__(:_tuning, inline_bytes: 0, task_rows: 1)
    Parket.open(StringIO.new(bytes), threads: 4) do |f|
      assert_exactly [INT96_TS, INT96_FAR].transpose.map { |row| row.map { |cell| [cell] } },
                     f.each_batch(size: 1, as: :array, columns: %w[ts far]).to_a
      assert_exactly INT96_AT[2, 3], f.each_batch(size: 1, columns: ["event"], offset: 2, limit: 3).map { |columns| columns["event"][0]["at"] }
    end
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # A buffer of an INT96 column is 64-bit nanoseconds, which is what the
  # schema says the column is. A column that fits is packed as before;
  # one that holds a moment outside 1677 to 2262 cannot be, and says so
  # where it used to pack another moment in its place.
  def test_int96_buffers_hold_only_what_nanoseconds_can
    Parket.open(StringIO.new(int96_file)) do |f|
      near = f.column("near").to_buffer

      assert_equal [:int64, :ns, 6, 0], [near.type, near.field.unit, near.size, near.null_count]
      assert_equal [1_704_067_200_000_000_001, -1, 0, (2**63) - 1, -(2**63), 86_400_000_000_000], near.to_a
      assert_equal [0, (2**63) - 1], f.column("near", offset: 2, limit: 2).to_buffer.to_a
      %w[ts far].each do |name|
        error = assert_raises(Parket::UnsupportedError, name) { f.column(name).to_buffer }
        assert_equal "column #{name.inspect} holds an INT96 timestamp outside the years 1677 to 2262, which a " \
                     "buffer of 64-bit nanoseconds cannot hold; read the column with to_a", error.message
      end
      # The rows of `ts` that do fit are a buffer like any other.
      assert_equal [1_704_067_200_000_000_000, nil], f.column("ts", offset: 2, limit: 2).to_buffer.to_a
    end
  end

  # Six INT96 values in one column `t`: four whose days are further from
  # the epoch than 64-bit microseconds reach (292,000 years), then the
  # one of `far` above, as Spark writes the year 290000, and the epoch.
  INT96_DISTANT = [[215_944_570, 28_909_551_616_000], [2_147_483_647, 0], [-2_147_483_648, DAY_NANOS - 1],
                   [152_440_588, 0], [-105_862_232, -32_509_551_616_000], [2_440_588, 0]].freeze

  # What they are, as seconds since the epoch and the nanoseconds of the
  # second: a day is 86,400 seconds and day 2,440,588 is the epoch. The
  # first is 1000 * 2**64 nanoseconds after it.
  INT96_DISTANT_MOMENTS = [[18_446_744_073_709, 551_616_000], [185_331_720_297_600, 0], [-185_753_453_904_001, 999_999_999],
                           [12_960_000_000_000, 0], [9_089_380_393_200, 0], [0, 0]].freeze

  # The second decode of an INT96 column, which says what the first has
  # lost, used to be to microseconds, and those wrap around as well, 1000
  # times further out: such a value came back as another moment, and the
  # first of these, as the epoch, even went into a buffer as 0. The
  # second decode is to seconds now, which hold any day of 32 bits, so
  # every value reads as what it is. The one exception is what Spark
  # writes for its last years, which reads as Spark means it.
  def test_int96_timestamps_far_from_the_epoch
    h = Handmade
    values = INT96_DISTANT.map { |day, nanos| h.int96(day, nanos) }
    bytes = h.file(6, roots: 1, schema: [h.element("t", type: h::INT96)],
                      leaves: [{ type: h::INT96, path: ["t"], pages: h.data_page(6, values.join) }])
    moments = ->(times) { times.map { |time| [time.to_i, time.nsec] } }
    unpacked = "column \"t\" holds an INT96 timestamp outside the years 1677 to 2262, which a buffer of 64-bit " \
               "nanoseconds cannot hold; read the column with to_a"

    assert_equal 1000 * (2**64), (INT96_DISTANT_MOMENTS[0][0] * (10**9)) + INT96_DISTANT_MOMENTS[0][1]
    [[0, {}], [1, {}], [4, {}], [4, { inline_bytes: 0, task_rows: 1 }]].each do |threads, tuning|
      previous = Parket.__send__(:_tuning, **tuning)
      Parket.open(StringIO.new(bytes), threads:) do |f|
        times = f.column("t").to_a

        assert_equal INT96_DISTANT_MOMENTS, moments.call(times), "threads: #{threads}"
        assert_equal [586_524, 5_874_898, -5_884_323, 412_656, 290_000, 1970], times.map(&:year)
        assert_equal INT96_DISTANT_MOMENTS, moments.call(f.each_row(as: :array).map(&:first))
        assert_equal INT96_DISTANT_MOMENTS, moments.call(f.each_batch(size: 1, as: :array).map { |columns| columns[0][0] })
        assert_equal INT96_DISTANT_MOMENTS[2, 3], moments.call(f.column("t", offset: 2, limit: 3).to_a)
        5.times do |row|
          error = assert_raises(Parket::UnsupportedError, "row #{row}") { f.column("t", offset: row, limit: 1).to_buffer }
          assert_equal unpacked, error.message
        end
        assert_equal [0], f.column("t", offset: 5).to_buffer.to_a
      end
    ensure
      Parket.__send__(:_tuning, **previous) if previous
    end
  end

  # --- INT96 beside other values ----------------------------------------

  def twin_leaves(reader, columns = nil) = reader.__send__(:_twin_leaves, columns)

  # Three rows of INT96 values inside columns that hold other values too:
  #
  #   s    a struct of a string, an INT96 `at` and a number
  #   two  a struct of two INT96 values with a number between them
  #   m    a map from strings to INT96 values; the second row has no pairs
  #   w    a map from INT96 values to numbers
  #   l    a list of structs of an INT96 `at`, a list `tags` of INT96
  #        values and a string; the first row has two elements, the
  #        first of which has two tags
  #
  # The values are INT96_NESTED below: the first and the last moment of
  # the years of four digits, and one of this century with a nanosecond.
  def int96_nested_file
    h = Handmade
    first, now, last = [h.int96(julian(1, 1, 1), 0), h.int96(julian(2024, 1, 1), 1), h.int96(julian(9999, 12, 31), DAY_NANOS - 1)]
    strings = ->(*texts) { texts.map { |text| [text.bytesize].pack("V") + text }.join }
    levels = ->(repetition, definition, max) { h.v1_levels(repetition, max) + h.v1_levels(definition, max) }
    page = ->(values, payload) { h.data_page(values, payload) }
    in_m = levels.call([0, 1, 0, 0], [1, 1, 0, 1], 1)
    in_w = levels.call([0, 0, 1, 0], [1, 1, 1, 1], 1)
    in_l = levels.call([0, 1, 0, 0], [1, 1, 1, 1], 1)
    h.file(3, roots: 5,
              schema: [h.element("s", children: 3), h.element("s", type: h::BYTE_ARRAY, converted: h::UTF8),
                       h.element("at", type: h::INT96), h.element("n", type: h::INT32),
                       h.element("two", children: 3), h.element("a", type: h::INT96), h.element("k", type: h::INT32),
                       h.element("b", type: h::INT96),
                       h.element("m", children: 1, converted: h::MAP), h.element("key_value", children: 2, repetition: h::REPEATED),
                       h.element("key", type: h::BYTE_ARRAY, converted: h::UTF8), h.element("value", type: h::INT96),
                       h.element("w", children: 1, converted: h::MAP), h.element("key_value", children: 2, repetition: h::REPEATED),
                       h.element("key", type: h::INT96), h.element("value", type: h::INT32),
                       h.element("l", children: 3, repetition: h::REPEATED), h.element("at", type: h::INT96),
                       h.element("tags", type: h::INT96, repetition: h::REPEATED),
                       h.element("s", type: h::BYTE_ARRAY, converted: h::UTF8)],
              leaves: [{ type: h::BYTE_ARRAY, path: %w[s s], pages: page.call(3, strings.call("a", "b", "c")) },
                       { type: h::INT96, path: %w[s at], pages: page.call(3, first + now + last) },
                       { type: h::INT32, path: %w[s n], pages: page.call(3, [0, 1, 2].pack("l<*")) },
                       { type: h::INT96, path: %w[two a], pages: page.call(3, last + now + first) },
                       { type: h::INT32, path: %w[two k], pages: page.call(3, [10, 11, 12].pack("l<*")) },
                       { type: h::INT96, path: %w[two b], pages: page.call(3, first + first + now) },
                       { type: h::BYTE_ARRAY, path: %w[m key_value key], values: 4, pages: page.call(4, in_m + strings.call("x", "y", "z")) },
                       { type: h::INT96, path: %w[m key_value value], values: 4, pages: page.call(4, in_m + first + last + now) },
                       { type: h::INT96, path: %w[w key_value key], values: 4, pages: page.call(4, in_w + first + now + last + first) },
                       { type: h::INT32, path: %w[w key_value value], values: 4, pages: page.call(4, in_w + [1, 2, 3, 4].pack("l<*")) },
                       { type: h::INT96, path: %w[l at], values: 4, pages: page.call(4, in_l + first + now + last + first) },
                       { type: h::INT96, path: %w[l tags], values: 5,
                         pages: page.call(5, levels.call([0, 2, 1, 0, 0], [2] * 5, 2) + last + now + first + now + last) },
                       { type: h::BYTE_ARRAY, path: %w[l s], values: 4, pages: page.call(4, in_l + strings.call("p", "q", "r", "t")) }])
  end

  FIRST, NOW, LAST = [Time.utc(1, 1, 1), Time.utc(2024, 1, 1, 0, 0, 0, 0.001r), Time.utc(9999, 12, 31, 23, 59, 59, 999_999.999r)].freeze
  INT96_NESTED = {
    "s" => [{ "s" => "a", "at" => FIRST, "n" => 0 }, { "s" => "b", "at" => NOW, "n" => 1 }, { "s" => "c", "at" => LAST, "n" => 2 }],
    "two" => [{ "a" => LAST, "k" => 10, "b" => FIRST }, { "a" => NOW, "k" => 11, "b" => FIRST }, { "a" => FIRST, "k" => 12, "b" => NOW }],
    "m" => [{ "x" => FIRST, "y" => LAST }, {}, { "z" => NOW }],
    "w" => [{ FIRST => 1 }, { NOW => 2, LAST => 3 }, { FIRST => 4 }],
    "l" => [[{ "at" => FIRST, "tags" => [LAST, NOW], "s" => "p" }, { "at" => NOW, "tags" => [FIRST], "s" => "q" }],
            [{ "at" => LAST, "tags" => [NOW], "s" => "r" }], [{ "at" => FIRST, "tags" => [LAST], "s" => "t" }]]
  }.freeze

  # The second decode of a column with an INT96 value in it used to read
  # the whole column again, strings and all, only to throw away what was
  # not INT96: a struct of a timestamp and a string of 200 bytes took
  # 62% longer to read than the same with an INT64 timestamp. It reads
  # the INT96 leaves alone now (and one leaf of the other side of a map,
  # which arrow-rs will not read by halves), and the values are put back
  # among the others by where they are in the file.
  def test_int96_values_beside_others_are_the_only_ones_decoded_twice
    bytes = int96_nested_file

    [[0, {}], [4, { inline_bytes: 0, task_rows: 1 }]].each do |threads, tuning|
      previous = Parket.__send__(:_tuning, **tuning)
      Parket.open(StringIO.new(bytes), threads:) do |f|
        assert_equal "s: struct<s: string, at: timestamp(ns), n: int32> not null\n" \
                     "two: struct<a: timestamp(ns), k: int32, b: timestamp(ns)> not null\n" \
                     "m: map<string, timestamp(ns)> not null\nw: map<timestamp(ns), int32> not null\n" \
                     "l: list<struct<at: timestamp(ns), tags: list<timestamp(ns)>, s: string>> not null", f.schema.to_s
        # Of the thirteen leaves: not the strings and numbers of `s`,
        # `two` and `l`.
        assert_equal [1, 3, 5, 6, 7, 8, 9, 10, 11], twin_leaves(f)
        assert_equal [[1], [3, 5], [6, 7], [8, 9], [10, 11]], INT96_NESTED.keys.map { |name| twin_leaves(f, [name]) }
        INT96_NESTED.each { |name, cells| assert_exactly cells, f.column(name).to_a, "#{name}, threads: #{threads}" }
        assert_exactly INT96_NESTED.values.transpose, f.each_row(as: :array).to_a
        assert_exactly INT96_NESTED.values.transpose[1, 2], f.each_row(as: :array, offset: 1).to_a
        assert_exactly [INT96_NESTED.transform_values { |cells| cells[2, 1] }], f.each_batch(size: 2, offset: 2).to_a
        assert_exactly INT96_NESTED.values_at("l", "s").transpose[1, 1],
                       f.each_row(as: :array, columns: %w[l s], offset: 1, limit: 1).to_a
      end
    ensure
      Parket.__send__(:_tuning, **previous) if previous
    end
  end

  # A column may be annotated as holding nothing but nulls whatever its
  # physical type, and arrow-rs reads it as that. An INT96 column of the
  # kind was taken for one to decode twice all the same, and the two
  # decodes, which were alike, for a failure: every scan of the column,
  # and so every scan of all columns, raised FormatError.
  def test_an_int96_column_that_is_always_null
    h = Handmade
    unknown = 11
    nulls = h.data_page(3, h.v1_levels([0] * 3, 1))
    numbers = h.data_page(3, [1, 2, 3].pack("l<*"))
    moments = h.int96(julian(1, 1, 1), 0) + h.int96(julian(2024, 1, 1), 1) + h.int96(julian(9999, 12, 31), DAY_NANOS - 1)
    alone = h.file(3, roots: 2, schema: [h.element("id", type: h::INT32),
                                         h.element("t", type: h::INT96, repetition: h::OPTIONAL, logical: unknown)],
                      leaves: [{ type: h::INT32, path: ["id"], pages: numbers }, { type: h::INT96, path: ["t"], pages: nulls }])
    inside = h.file(3, roots: 1, schema: [h.element("s", children: 2),
                                          h.element("t", type: h::INT96, repetition: h::OPTIONAL, logical: unknown),
                                          h.element("n", type: h::INT32)],
                       leaves: [{ type: h::INT96, path: %w[s t], pages: nulls }, { type: h::INT32, path: %w[s n], pages: numbers }])
    beside = h.file(3, roots: 1, schema: [h.element("s", children: 2),
                                          h.element("u", type: h::INT96, repetition: h::OPTIONAL, logical: unknown),
                                          h.element("t", type: h::INT96)],
                       leaves: [{ type: h::INT96, path: %w[s u], pages: nulls },
                                { type: h::INT96, path: %w[s t], pages: h.data_page(3, moments) }])

    [[0, {}], [4, { inline_bytes: 0, task_rows: 1 }]].each do |threads, tuning|
      previous = Parket.__send__(:_tuning, **tuning)
      Parket.open(StringIO.new(alone), threads:) do |f|
        assert_equal ["id: int32 not null\nt: null", nil], [f.schema.to_s, twin_leaves(f)]
        assert_equal [{ "id" => 1, "t" => nil }, { "id" => 2, "t" => nil }, { "id" => 3, "t" => nil }], f.each_row.to_a
        assert_equal [[nil, nil, nil], [nil, nil]], [f.column("t").to_a, f.column("t", offset: 1).to_a]
        assert_equal [[[1, 2], [nil, nil]], [[3], [nil]]], f.each_batch(size: 2, as: :array).to_a
      end
      Parket.open(StringIO.new(inside), threads:) do |f|
        assert_equal ["s: struct<t: null, n: int32> not null", nil], [f.schema.to_s, twin_leaves(f)]
        assert_equal [{ "t" => nil, "n" => 1 }, { "t" => nil, "n" => 2 }, { "t" => nil, "n" => 3 }], f.column("s").to_a
      end
      # Beside one that is not, which is still decoded twice, alone.
      Parket.open(StringIO.new(beside), threads:) do |f|
        assert_equal [1], twin_leaves(f)
        assert_exactly [{ "u" => nil, "t" => FIRST }, { "u" => nil, "t" => NOW }, { "u" => nil, "t" => LAST }], f.column("s").to_a
        assert_exactly [[{ "u" => nil, "t" => NOW }], [{ "u" => nil, "t" => LAST }]], f.each_row(as: :array, offset: 1).to_a
      end
    ensure
      Parket.__send__(:_tuning, **previous) if previous
    end
  end

  # --- decimals --------------------------------------------------------

  def test_decimals_on_every_physical_type
    decimals do |f|
      DECIMALS.each do |name, expected|
        values = f.column(name).to_a

        assert_exactly expected, values, name
        assert_equal [BigDecimal, BigDecimal, NilClass, BigDecimal, BigDecimal, BigDecimal], values.map(&:class), name
      end
      assert_equal [:int32, :int64, :fixed_len_byte_array, :byte_array, :int32, :fixed_len_byte_array],
                   f.schema.map(&:physical_type)
    end
  end

  def test_decimals_print_every_digit
    row = decimals { |f| f.each_row(limit: 1).first }

    assert_equal({ "d_i32" => "123.45", "d_i64" => "99999999999999.9999",
                   "d_flba" => "9999999999999999999999999999.9999999999", "d_bytes" => "123.45", "d_scale0" => "42.0",
                   "d256" => "99999999999999999999999999999999999999.99999999999999999999999999999999999999" },
                 row.transform_values { |decimal| decimal.to_s("F") })
  end

  # A scale of 0 is still a decimal column: it does not turn into Integer.
  def test_scale_zero_is_still_a_big_decimal
    values = decimals { |f| f.each_batch(columns: ["d_scale0"]).first["d_scale0"] }

    assert_equal [BigDecimal, BigDecimal, NilClass, BigDecimal, BigDecimal, BigDecimal], values.map(&:class)
    assert_equal [42, -7, nil, 0, 99_999, -99_999], values.map { |decimal| decimal&.to_i }
    assert_equal 0, decimals { |f| f.schema["d_scale0"].scale }
  end

  def test_decimal_zero_and_the_smallest_steps
    decimals do |f|
      zeros = f.each_row(as: :array, offset: 3, limit: 1).first
      steps = f.each_row(as: :array, columns: %w[d_i32 d_i64 d_flba d256], offset: 4, limit: 1).first

      assert_equal [BigDecimal] * 6, zeros.map(&:class)
      assert(zeros.all?(&:zero?))
      assert_equal %w[0.01 1.0 0.0000000001 0.00000000000000000000000000000000000001],
                   steps.map { |decimal| decimal.to_s("F") }
    end
  end

  # Fresh, not shared: every BigDecimal is frozen by its own library.
  def test_decimals_are_fresh_objects
    one, two = decimals { |f| [f.column("d_i32").to_a, f.column("d_i32").to_a] }

    assert_equal one, two
    one.zip(two).each { |a, b| refute_same a, b unless a.nil? }
  end

  # decimal(76, 38) in 32 bytes. The first value of the file, 76 nines,
  # replaced by what 256 bits can hold at most, by the values on either
  # side of what 128 bits hold, and by one whose digits have runs of zeros.
  def test_decimal_256_at_the_ends_of_its_range
    nines = fixed((10**76) - 1, 32)
    values = { (2**255) - 1 => "578960446186580977117854925043439539266.34992332820282019728792003956564819967",
               -(2**255) => "-578960446186580977117854925043439539266.34992332820282019728792003956564819968",
               (2**127) - 1 => "1.70141183460469231731687303715884105727",
               2**127 => "1.70141183460469231731687303715884105728",
               -(2**127) => "-1.70141183460469231731687303715884105728",
               -(2**127) - 1 => "-1.70141183460469231731687303715884105729",
               (10**57) + 1 => "10000000000000000000.00000000000000000000000000000000000001",
               -(10**76) => "-100000000000000000000000000000000000000.0",
               -1 => "-0.00000000000000000000000000000000000001" }

    values.each do |unscaled, printed|
      Parket.open(patched("decimals.parquet", nines, fixed(unscaled, 32))) do |f|
        decimal = f.column("d256").to_a.first

        assert_instance_of BigDecimal, decimal
        assert_equal printed, decimal.to_s("F"), unscaled
        assert_equal unscaled, (decimal * (10**38)).to_i, unscaled
        assert_exactly DECIMALS["d256"].drop(1), f.each_row(as: :array, columns: ["d256"]).to_a.flatten.drop(1)
      end
    end
  end

  # decimal(38, 10) in 16 bytes, at the ends of 128 bits.
  def test_decimal_128_at_the_ends_of_its_range
    nines = fixed((10**38) - 1, 16)
    values = { (2**127) - 1 => "17014118346046923173168730371.5884105727",
               -(2**127) => "-17014118346046923173168730371.5884105728" }

    values.each do |unscaled, printed|
      Parket.open(patched("decimals.parquet", nines, fixed(unscaled, 16))) do |f|
        assert_equal printed, f.each_batch(columns: ["d_flba"]).first["d_flba"].first.to_s("F"), unscaled
      end
    end
  end

  # --- the four shapes -------------------------------------------------

  def test_temporal_hash_rows
    rows = temporal { |f| f.each_row.to_a }

    assert_exactly TEMPORAL.values.transpose.map { |row| TEMPORAL.keys.zip(row).to_h }, rows
    assert_equal [TEMPORAL.keys] * 7, rows.map(&:keys)
  end

  def test_temporal_array_rows
    assert_exactly TEMPORAL.values.transpose, temporal { |f| f.each_row(as: :array).to_a }
  end

  def test_temporal_hash_batches
    batches = temporal { |f| f.each_batch(size: 3).to_a }

    assert_equal [3, 3, 1], batches.map { |cols| cols["date"].size }
    assert_exactly TEMPORAL, TEMPORAL.keys.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] }
  end

  def test_temporal_array_batches
    assert_exactly [TEMPORAL.values], temporal { |f| f.each_batch(as: :array).to_a }
  end

  def test_decimal_hash_rows
    rows = decimals { |f| f.each_row.to_a }

    assert_exactly DECIMALS.values.transpose.map { |row| DECIMALS.keys.zip(row).to_h }, rows
    assert_equal [DECIMALS.keys] * 6, rows.map(&:keys)
  end

  def test_decimal_array_rows
    assert_exactly DECIMALS.values.transpose, decimals { |f| f.each_row(as: :array).to_a }
  end

  def test_decimal_hash_batches
    batches = decimals { |f| f.each_batch(size: 4).to_a }

    assert_equal [4, 2], batches.map { |cols| cols["d256"].size }
    assert_exactly DECIMALS, DECIMALS.keys.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] }
  end

  def test_decimal_array_batches
    assert_exactly [DECIMALS.values], decimals { |f| f.each_batch(as: :array).to_a }
  end

  # 10 columns are 20 slots a Hash row and 10 an Array row: 20 slots hold
  # one row at a time, so each chunk starts further into the batch, and 8
  # hold no row at all, which takes the wide path.
  def test_rows_in_every_shape_of_the_row_loop
    [40, 20, 8].each do |slots|
      with_row_scratch(slots) do
        temporal do |f|
          assert_exactly TEMPORAL.values.transpose.map { |row| TEMPORAL.keys.zip(row).to_h }, f.each_row.to_a, slots
          assert_exactly TEMPORAL.values.transpose, f.each_row(as: :array).to_a, slots
        end
        decimals do |f|
          assert_exactly DECIMALS.values.transpose.map { |row| DECIMALS.keys.zip(row).to_h }, f.each_row.to_a, slots
          assert_exactly DECIMALS.values.transpose, f.each_row(as: :array).to_a, slots
        end
      end
    end
  end

  def test_nulls_are_nil_in_every_column
    assert_equal [nil] * 10, temporal { |f| f.each_row(as: :array, offset: 2, limit: 1).first }
    assert_equal [nil] * 6, decimals { |f| f.each_row(as: :array, offset: 2, limit: 1).first }
    assert_equal [[[nil]] * 10], temporal { |f| f.each_batch(as: :array, offset: 2, limit: 1).to_a }
  end

  def test_columns_offset_and_limit
    temporal do |f|
      rows = f.each_row(columns: %w[ts_ns_utc date time_us], offset: 4, limit: 2).to_a

      assert_exactly [{ "ts_ns_utc" => TIMESTAMPS_NS[4], "date" => Date.new(1900, 1, 1),
                        "time_us" => 3_600_000_000_000 },
                      { "ts_ns_utc" => TIMESTAMPS_NS[5], "date" => Date.new(9999, 12, 31),
                        "time_us" => 86_399_999_999_000 }], rows
      assert_exactly TIMESTAMPS_MS.drop(5), f.column("ts_ms", offset: 5).to_a
    end
    assert_exactly [DECIMALS["d256"].first(2), DECIMALS["d_i32"].first(2)],
                   decimals { |f| f.each_batch(as: :array, columns: %w[d256 d_i32], limit: 2).first }
  end

  # The sizes come from metadata alone: no Date or BigDecimal is built to
  # answer them.
  def test_enumerator_sizes
    temporal do |f|
      assert_equal 7, f.each_row.size
      assert_equal 3, f.each_batch(size: 3).size
      assert_equal 2, f.each_row(columns: ["date"], offset: 5).size
    end
    assert_equal 6, decimals { |f| f.each_row(as: :array).size }
  end

  # --- files written by other libraries --------------------------------

  # decimal.parquet, written by DuckDB: DECIMAL on INT32.
  def test_duckdb_decimals
    Parket.open(fixture("parquet-ruby", "decimal.parquet")) do |f|
      assert_exactly [{ "decimal_5_2" => BigDecimal("123.45"), "decimal_9_3" => BigDecimal("123456.789"),
                        "negative_decimal" => BigDecimal("-123.45") }], f.each_row.to_a
      assert_exactly [[[BigDecimal("123.45")], [BigDecimal("123456.789")], [BigDecimal("-123.45")]]],
                     f.each_batch(as: :array).to_a
    end
  end

  # big-decimal.parquet, written by parquet-cpp: decimal(76, 38) with zstd.
  # Its unscaled value has 67 digits, more than 128 bits hold.
  def test_decimal_256_written_by_parquet_cpp
    Parket.open(fixture("parquet-ruby", "big-decimal.parquet")) do |f|
      decimal = f.column("big_decimal_value").to_a.first

      assert_instance_of BigDecimal, decimal
      assert_equal BigDecimal("12345678901234567901234567890.123401234567890"), decimal
      assert_equal "12345678901234567901234567890.12340123456789", decimal.to_s("F")
      assert_exactly [{ "big_decimal_value" => decimal }], f.each_row.to_a
    end
  end

  # 3-byte-decimal.parquet, written by parquet-cpp from a Postgres table:
  # one row of 38 columns. Its decimal(5, 2) columns are stored in three
  # bytes; its date and timestamps are the first read from a foreign file.
  def test_three_byte_decimals_in_a_postgres_style_table
    Parket.open(fixture("parquet-ruby", "3-byte-decimal.parquet")) do |f|
      row = f.each_row.first

      assert_exactly [BigDecimal("123.45"), BigDecimal("123.45")],
                     row.values_at("decimal_precision_type", "numeric_precision_type")
      assert_equal %w[123.45 123.45], f.each_row(as: :array).first.values_at(7, 8).map { |decimal| decimal.to_s("F") }
      assert_exactly Date.new(2023, 1, 15), row["date_type"]
      assert_exactly [Time.utc(2023, 1, 15, 18, 45, 30), Time.utc(2023, 1, 15, 18, 45, 30),
                      Time.utc(2023, 1, 15, 11, 45, 30), Time.utc(2023, 1, 15, 11, 45, 30)],
                     row.values_at("timestamp_type", "timestamp_without_tz_type", "timestamp_with_tz_type",
                                   "timestamptz_type")
      assert_equal [42, 42, 42, 42, 42, 42, 42],
                   row.values_at("smallint_type", "int2_type", "integer_type", "bigint_type", "int_type", "int4_type",
                                 "int8_type")
      assert_equal [123.44999694824219, 123.45, "Hello World", true, false, "1010".b, "hello world".b],
                   row.values_at("real_type", "double_precision_type", "text_type", "boolean_type", "bool_type",
                                 "bit_type", "bytea_type")
      assert_equal 38, row.size
      assert_equal f.column_names, row.keys
    end
  end

  # --- the Ruby methods behind dates and decimals ----------------------

  # Date and BigDecimal have no C API: the extension calls Date.jd and
  # Kernel#BigDecimal, which a program can redefine. ARGV: the file, the
  # column, the scan, the method to wrap ("jd" or "BigDecimal"), the call
  # to capture a continuation at or "-", and what to do at which later
  # call: "call@N" or "call@after" calls the continuation, "raise@N"
  # raises. State lives in globals, which a continuation does not rewind.
  WRAPPED = <<~'RUBY'
    require "continuation"
    require "parket"

    file, column, scan, wrapped, capture_at, action = ARGV
    what, at = action.split("@")
    $calls = 0
    $blocks = 0
    $returns = 0
    $jds = 0

    count = lambda do
      $calls += 1
      callcc { |continuation| $saved = continuation } if $calls.to_s == capture_at && $saved.nil?
      next unless at == $calls.to_s && !$done

      $done = true
      what == "raise" ? raise(IndexError, "call #{$calls} of #{wrapped}") : $saved.call
    end
    wrapper = Module.new { define_method(wrapped) { |*arguments| count.call; super(*arguments) } }
    (wrapped == "jd" ? Date : Kernel).singleton_class.prepend(wrapper)

    seen = lambda do |values|
      $blocks += 1
      Array(values).flatten.each { |value| $jds += value.jd if value.is_a?(Date) }
    end

    reader = Parket.open(file)
    sizes = [reader.each_row(columns: [column]).size, reader.each_batch(size: 2, columns: [column]).size]
    puts "sizes #{sizes.inspect} after #{$calls} calls"
    begin
      case scan
      when "hash" then reader.each_row(columns: [column]) { |row| seen.call(row[column]) }
      when "array" then reader.each_row(as: :array, columns: [column]) { |row| seen.call(row) }
      when "wide"
        Parket.__send__(:_row_scratch, 1)
        reader.each_row(columns: [column]) { |row| seen.call(row[column]) }
      when "batch" then reader.each_batch(size: 2, columns: [column]) { |columns| seen.call(columns[column]) }
      when "column" then seen.call(reader.column(column).to_a)
      end
      $returns += 1
      if at == "after" && !$done
        $done = true
        $saved.call
      end
    rescue RuntimeError, IndexError => e
      puts "#{e.class}: #{e.message}"
    end
    puts "#{$calls} calls, #{$blocks} blocks, days #{$jds}; the scan returned #{$returns} times"
    puts "then #{reader.column(column).to_a.compact.size} values"
  RUBY

  REENTERED = "RuntimeError: scan re-entered through a continuation after it moved on\n"
  SCANS = %w[hash array wide batch column].freeze

  # Runs WRAPPED once for each of +scans+, side by side, and returns what
  # each printed.
  def wrapped(file, column, method, capture_at, action, scans)
    children = scans.to_h { |scan| [scan, start_ruby(WRAPPED, file, column, scan, method, capture_at, action)] }
    children.to_h do |scan, child|
      output, status = finish_ruby(child)

      assert_predicate status, :success?, "#{scan} of #{column}, #{action}: #{status.inspect} #{output}"
      [scan, output]
    end
  end

  # rg8.parquet: 1000 rows in eight row groups of 125; d is nil when
  # i % 13 == 0, else 1970-01-01 plus i days. That is 923 dates, whose
  # Julian day numbers add up to 2,253,124,186. A scan of all of them runs
  # a block per row, per batch of two rows, or once for the whole column.
  RG8_SIZES = "sizes [1000, 504] after 0 calls\n"
  RG8_BLOCKS = { "hash" => 1000, "array" => 1000, "wide" => 1000, "batch" => 504, "column" => 1 }.freeze

  def rg8_dates(capture_at, action, scans = SCANS)
    wrapped(fixture("gen", "rg8.parquet"), "d", "jd", capture_at, action, scans)
  end

  # decimals.parquet: d256 holds five decimals and a null, in one batch
  # unless the scan asks for batches of two rows.
  DECIMAL_SIZES = "sizes [6, 3] after 0 calls\n"
  DECIMAL_BLOCKS = { "hash" => 6, "array" => 6, "wide" => 6, "batch" => 3, "column" => 1 }.freeze

  def big_decimals(capture_at, action, scans = SCANS)
    wrapped(fixture("gen", "decimals.parquet"), "d256", "BigDecimal", capture_at, action, scans)
  end

  # Also: making an enumerator and asking its size builds no value.
  def test_the_method_is_called_once_per_value
    dates = rg8_dates("-", "none@-")
    numbers = big_decimals("-", "none@-")

    SCANS.each do |scan|
      assert_equal "#{RG8_SIZES}923 calls, #{RG8_BLOCKS[scan]} blocks, days 2253124186; " \
                   "the scan returned 1 times\nthen 923 values\n", dates[scan], scan
      assert_equal "#{DECIMAL_SIZES}5 calls, #{DECIMAL_BLOCKS[scan]} blocks, days 0; " \
                   "the scan returned 1 times\nthen 5 values\n", numbers[scan], scan
    end
  end

  # The 200th date is row 216, in the second row group. Rows are yielded
  # up to the chunk that holds it: the first row group, plus 64 rows on
  # the wide path, or the 108 batches before it, which are rows 0 to 214
  # because the last batch of a row group of 125 has one row.
  def test_an_exception_from_date_jd_leaves_the_scan
    seen = { "hash" => "125 blocks, days 280674785", "array" => "125 blocks, days 280674785",
             "wide" => "189 blocks, days 424678713", "batch" => "108 blocks, days 483257661",
             "column" => "0 blocks, days 0" }

    rg8_dates("-", "raise@200").each do |scan, output|
      assert_equal "#{RG8_SIZES}IndexError: call 200 of jd\n200 calls, #{seen[scan]}; the scan returned 0 times\n" \
                   "then 923 values\n", output, scan
    end
  end

  # The fourth decimal is in row 4: in the one batch there is, or in the
  # third batch of two rows.
  def test_an_exception_from_big_decimal_leaves_the_scan
    blocks = { "hash" => 0, "array" => 0, "wide" => 0, "batch" => 2, "column" => 0 }

    big_decimals("-", "raise@4").each do |scan, output|
      assert_equal "#{DECIMAL_SIZES}IndexError: call 4 of BigDecimal\n4 calls, #{blocks[scan]} blocks, days 0; " \
                   "the scan returned 0 times\nthen 5 values\n", output, scan
    end
  end

  # The scan is over and its batch freed. The frames the continuation
  # restores are in the middle of converting that batch: they must not go
  # on to its next value, which would show as one more call.
  def test_continuation_called_after_the_scan_returned_raises
    dates = rg8_dates("3", "call@after")
    numbers = big_decimals("2", "call@after")

    SCANS.each do |scan|
      assert_equal "#{RG8_SIZES}#{REENTERED}923 calls, #{RG8_BLOCKS[scan]} blocks, days 2253124186; " \
                   "the scan returned 1 times\nthen 923 values\n", dates[scan], scan
      assert_equal "#{DECIMAL_SIZES}#{REENTERED}5 calls, #{DECIMAL_BLOCKS[scan]} blocks, days 0; " \
                   "the scan returned 1 times\nthen 5 values\n", numbers[scan], scan
    end
  end

  # Captured at the third date, in the first row group, and called at the
  # 600th, which is row 649, in the sixth: the batch the restored frames
  # borrow has been replaced since. No value may come out of them, least
  # of all one of the wrong batch.
  def test_continuation_called_from_a_later_batch_raises
    seen = { "hash" => "625 blocks, days 1405958400", "array" => "625 blocks, days 1405958400",
             "wide" => "625 blocks, days 1405958400", "batch" => "327 blocks, days 1462106563",
             "column" => "0 blocks, days 0" }

    rg8_dates("3", "call@600").each do |scan, output|
      assert_equal "#{RG8_SIZES}#{REENTERED}600 calls, #{seen[scan]}; the scan returned 0 times\n" \
                   "then 923 values\n", output, scan
    end
    assert_equal "#{DECIMAL_SIZES}#{REENTERED}4 calls, 2 blocks, days 0; the scan returned 0 times\n" \
                 "then 5 values\n", big_decimals("1", "call@4", ["batch"])["batch"]
  end

  # Within one batch nothing has been freed, and re-entry is what Ruby
  # says it is: conversion goes on from where the continuation was taken.
  # Dates 4 to 50 are built twice, and every row still comes out once.
  def test_continuation_called_within_its_batch_resumes_the_scan
    rg8_dates("3", "call@50", %w[hash column]).each do |scan, output|
      assert_equal "#{RG8_SIZES}970 calls, #{RG8_BLOCKS[scan]} blocks, days 2253124186; " \
                   "the scan returned 1 times\nthen 923 values\n", output, scan
    end
    assert_equal "#{DECIMAL_SIZES}8 calls, 6 blocks, days 0; the scan returned 1 times\nthen 5 values\n",
                 big_decimals("1", "call@4", ["array"])["array"]
  end
end
