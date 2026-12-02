# frozen_string_literal: true

require "test_helper"
require "stringio"
require_relative "handmade"

# Scans while the GC does its worst. Under GC.stress every allocation runs
# a full collection, so an object the extension holds without the GC
# knowing is freed at once and shows up as a wrong value or a crash. The
# compaction tests move every object that may move, so a reference the
# extension keeps without pinning it ends up pointing somewhere else.
class GcTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # primitives.parquet: 8 rows in one row group, a null in row 2 of every
  # OPTIONAL column; the literals of test/fixtures/gen/README.md.
  PRIMITIVES = {
    "bool" => [true, false, nil, true, false, false, true, nil],
    "i8" => [-128, 127, nil, 0, -1, 1, 42, -42],
    "i16" => [-32_768, 32_767, nil, 0, -1, 1, 1000, -1000],
    "i32" => [-2_147_483_648, 2_147_483_647, nil, 0, -1, 1, 100_000, -100_000],
    "i64" => [-9_223_372_036_854_775_808, 9_223_372_036_854_775_807, nil, 0, 4_611_686_018_427_387_903,
              4_611_686_018_427_387_904, -4_611_686_018_427_387_904, -4_611_686_018_427_387_905],
    "u8" => [0, 255, nil, 1, 127, 128, 200, 7],
    "u16" => [0, 65_535, nil, 1, 32_767, 32_768, 50_000, 7],
    "u32" => [0, 4_294_967_295, nil, 1, 2_147_483_647, 2_147_483_648, 3_000_000_000, 7],
    "u64" => [0, 18_446_744_073_709_551_615, nil, 1, 4_611_686_018_427_387_903, 4_611_686_018_427_387_904,
              9_223_372_036_854_775_808, 7],
    "f16" => [1.5, 65_504.0, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 0.0999755859375],
    "f32" => [0.10000000149011612, 3.4028234663852886e+38, nil, Float::NAN, -0.0, Float::INFINITY,
              -Float::INFINITY, 1.401298464324817e-45],
    "f64" => [0.1, 1.7976931348623157e+308, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY,
              5.0e-324],
    "str" => ["", "héllo 🦀", nil, "a\u0000b", "日本語", "plain ascii", "  padded  ", "line\nbreak"],
    "bin" => ["".b, "\xFF\x00\xFE".b, nil, "x".b, "\xC3(".b, "\x00\x01\x02\x03".b, "plain ascii".b,
              "\xE6\x97\xA5".b],
    "fsb4" => ["abcd".b, "\x00\xFF\x01\x02".b, nil, "wxyz".b, "\x00\x00\x00\x00".b, "\xFF\xFF\xFF\xFF".b,
               "1234".b, "\xDE\xAD\xBE\xEF".b],
    "req_i32" => [1, -2, 3, -4, 5, -6, 7, -8],
    "req_str" => %w[a b c d e f g h]
  }.freeze
  COLUMNS = PRIMITIVES.keys.freeze
  ARRAY_ROWS = PRIMITIVES.values.transpose.freeze
  HASH_ROWS = ARRAY_ROWS.map { |row| COLUMNS.zip(row).to_h }.freeze

  def primitives(&)
    Parket.open(fixture("gen", "primitives.parquet"), &)
  end

  # temporal.parquet: 7 rows in one row group, a null in row 2. A Date is
  # built by a call to Date.jd and a Time by the C API; a time of day is an
  # Integer of nanoseconds. A naive column holds what its _utc twin holds.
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

  def temporal(&)
    Parket.open(fixture("gen", "temporal.parquet"), &)
  end

  # decimals.parquet: 6 rows in one row group, a null in row 2. Every
  # value is built by a call to Kernel#BigDecimal with a String that
  # exists only for that call.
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

  def decimals(&)
    Parket.open(fixture("gen", "decimals.parquet"), &)
  end

  # nested.parquet: 6 rows in one row group; row 1 is null in every nested
  # column and row 2 empty where the type allows it. A list is built from
  # elements that wait on the stack, a map from pairs that do, and a
  # struct with keys that the scan holds for its whole life. The structs
  # of list_struct hold a UUID, a String written out digit by digit.
  NESTED = {
    "id" => [0, 1, 2, 3, 4, 5],
    "list" => [[1, nil, 3], nil, [], [4], [5, 6], [nil]],
    "list_str" => [["a", nil], nil, [], ["bc", ""], ["d"], %w[e f g]],
    "list_list" => [[["a", nil], nil, []], nil, [], [["b"]], [[], %w[c d]], [nil]],
    "map" => [{ "a" => 1, "b" => nil }, nil, {}, { "c" => 3 }, { "k" => 2 }, { "x" => 10, "y" => 20, "z" => 30 }],
    "map_int" => [{ 1 => "one", 2 => nil }, nil, {}, { -5 => "neg" }, { 9_223_372_036_854_775_807 => "max" },
                  { 0 => "zero", 1 => "uno" }],
    "struct" => [{ "x" => 1, "s" => "a" }, nil, { "x" => nil, "s" => "b" }, { "x" => 3, "s" => nil },
                 { "x" => nil, "s" => nil }, { "x" => 6, "s" => "f" }],
    "deep" => [{ "inner" => { "n" => 1, "tags" => %w[x y] }, "flag" => true }, nil,
               { "inner" => nil, "flag" => false }, { "inner" => { "n" => nil, "tags" => nil }, "flag" => nil },
               { "inner" => { "n" => 5, "tags" => [] }, "flag" => true },
               { "inner" => { "n" => 6, "tags" => [nil, "z"] }, "flag" => false }],
    "list_struct" => [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                       { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                      [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }],
                      [nil, { "id" => nil, "n" => 5 }], []],
    "after" => [10, 11, 12, 13, 14, 15]
  }.freeze

  def nested(&)
    Parket.open(fixture("gen", "nested.parquet"), &)
  end

  # uuid.parquet: 4 rows in one row group. `raw16` holds the bytes of `id`
  # without the UUID annotation, and stays binary.
  UUID = {
    "id" => %w[00010203-0405-0607-0809-0a0b0c0d0e0f 550e8400-e29b-41d4-a716-446655440000
               ffffffff-ffff-ffff-ffff-ffffffffffff 00000000-0000-0000-0000-000000000000],
    "maybe" => ["123e4567-e89b-12d3-a456-426614174000", nil, "00010203-0405-0607-0809-0a0b0c0d0e0f", nil],
    "raw16" => ["\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b,
                "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b, ("\xFF".b * 16), ("\x00".b * 16)]
  }.freeze

  def uuids(&)
    Parket.open(fixture("gen", "uuid.parquet"), &)
  end

  # nested.parquet with its schema already described: checking `columns:`
  # builds the schema, a few hundred objects that are not what a stressed
  # scan is about.
  def described_nested
    nested do |f|
      f.schema
      yield f
    end
  end

  # nested_rg.parquet: 60 rows in four row groups of 15. Row i has the
  # point {"x" => i * 0.5, "y" => -i.to_f, "label" => CATS[i % 5]}, or nil
  # in the seven rows listed, and tags of i % 4 names, or nil in nine.
  POINTLESS = [5, 6, 7, 35, 39, 40, 58].freeze
  TAGLESS = [0, 4, 7, 9, 12, 30, 43, 48, 55].freeze

  def nested_rg(&)
    Parket.open(fixture("gen", "nested_rg.parquet"), &)
  end

  def nested_rg_row(row)
    [row,
     TAGLESS.include?(row) ? nil : Array.new(row % 4) { |k| CATS[(row + k) % 5] },
     POINTLESS.include?(row) ? nil : { "x" => row * 0.5, "y" => -row.to_f, "label" => CATS[row % 5] }]
  end

  # See types_nested_test: how many slots each level of a nested column
  # converts its children into at a time.
  def with_nested_chunk(slots)
    previous = Parket.__send__(:_nested_chunk, slots)
    yield
  ensure
    Parket.__send__(:_nested_chunk, previous) if previous
  end

  # The keys of every struct in +structs+ are the very Strings +names+.
  def assert_struct_keys(names, structs)
    structs.compact.each_with_index do |struct, index|
      struct.keys.zip(names) { |key, name| assert_same name, key, "struct #{index}" }
    end
  end

  # rg8.parquet: d is nil when i % 13 == 0, else 1970-01-01 plus i days.
  def rg8_date(row)
    (row % 13).zero? ? nil : Date.new(1970, 1, 1) + row
  end

  def rows_of(columns)
    columns.values.transpose
  end

  def hashes_of(columns)
    rows_of(columns).map { |row| columns.keys.zip(row).to_h }
  end

  # readme.parquet: 1000 rows in four row groups of 250. Row i is
  # id i, age i % 100, score i * 0.5, name "user-i", cat CATS[i % 5].
  def readme(&)
    Parket.open(fixture("gen", "readme.parquet"), &)
  end

  def readme_row(row)
    { "id" => row, "age" => row % 100, "score" => row * 0.5, "name" => "user-#{row}", "cat" => CATS[row % 5] }
  end

  # Runs the block with a full collection at every allocation. Only the
  # scan belongs inside: an assertion there would take seconds.
  def stressed
    GC.stress = true
    yield
  ensure
    GC.stress = false
  end

  # See each_row_test: how many slots of the row scratch a scan may use.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  def with_auto_compact
    previous = GC.auto_compact
    GC.auto_compact = true
    yield
  ensure
    GC.auto_compact = previous
  end

  def skip_without_compaction
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)
  end

  # Moves every object that is allowed to move, and checks that no
  # reference Ruby knows of was left behind.
  def move_everything
    GC.verify_compaction_references(expand_heap: true, toward: :empty)
  end

  # Makes Floats comparable with assert_equal: NaN is not == to itself, and
  # 0.0 == -0.0 would let a lost sign through. Strings carry their encoding.
  # Time#== ignores the zone; Date#== and BigDecimal#== hold for a number
  # of another class.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Hash then value.to_h { |key, element| [tagged(key), tagged(element)] }
    when Float then value.nan? ? :nan : [value, value.to_s]
    when String then [value, value.encoding]
    when Time then [:time, value.to_i, value.nsec, value.utc?]
    when Date then [value.class, value.jd]
    when BigDecimal then [:decimal, value.to_s]
    else value
    end
  end

  def assert_same_keys(names, rows)
    rows.each_with_index do |row, index|
      row.keys.zip(names) { |key, name| assert_same name, key, "row #{index}" }
    end
  end

  # --- GC.stress: the type matrix --------------------------------------

  def test_stress_hash_rows_of_every_primitive_type
    rows = primitives { |f| stressed { f.each_row(columns: COLUMNS).to_a } }

    assert_equal tagged(HASH_ROWS), tagged(rows)
    assert_same_keys primitives { |f| f.column_names & COLUMNS }, rows
  end

  def test_stress_array_rows_of_every_primitive_type
    rows = primitives { |f| stressed { f.each_row(as: :array, columns: COLUMNS).to_a } }

    assert_equal tagged(ARRAY_ROWS), tagged(rows)
  end

  def test_stress_hash_batches_of_every_primitive_type
    batches = primitives { |f| stressed { f.each_batch(size: 3, columns: COLUMNS).to_a } }

    assert_equal [3, 3, 2], batches.map { |cols| cols["bool"].size }
    joined = COLUMNS.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] }
    assert_equal tagged(PRIMITIVES), tagged(joined)
  end

  def test_stress_array_batches_of_every_primitive_type
    batches = primitives { |f| stressed { f.each_batch(as: :array, columns: COLUMNS).to_a } }

    assert_equal [tagged(PRIMITIVES.values)], tagged(batches)
  end

  # 17 columns are 34 slots a Hash row and 17 an Array row: 68 slots hold
  # two Hash rows at a time, and 8 hold no row at all.
  def test_stress_rows_in_every_shape_of_the_row_loop
    [68, 8].each do |slots|
      hashes, arrays = with_row_scratch(slots) do
        primitives do |f|
          stressed { [f.each_row(columns: COLUMNS).to_a, f.each_row(as: :array, columns: COLUMNS).to_a] }
        end
      end

      assert_equal tagged(HASH_ROWS), tagged(hashes), "slots: #{slots}"
      assert_equal tagged(ARRAY_ROWS), tagged(arrays), "slots: #{slots}"
    end
  end

  # rg8.parquet: row groups of 125 rows, so 130 rows cross from the first
  # batch into the second. "s" is nil when i % 5 == 4, else "row-i".
  def test_stress_rows_across_a_batch_boundary
    rows = Parket.open(fixture("gen", "rg8.parquet")) do |f|
      f.schema
      stressed { f.each_row(columns: %w[id s d]).first(130) }
    end

    assert_equal tagged((0...130).map { |i| { "id" => i, "s" => i % 5 == 4 ? nil : "row-#{i}", "d" => rg8_date(i) } }),
                 tagged(rows)
    assert rows.all? { |row| row["s"].nil? || (row["s"].frozen? && row["s"].encoding == Encoding::UTF_8) }
  end

  # --- GC.stress: dates, times and decimals ----------------------------

  def test_stress_hash_rows_of_every_temporal_and_decimal_type
    times = temporal { |f| stressed { f.each_row.to_a } }
    numbers = decimals { |f| stressed { f.each_row.to_a } }

    assert_equal tagged(hashes_of(TEMPORAL)), tagged(times)
    assert_equal tagged(hashes_of(DECIMALS)), tagged(numbers)
    assert_same_keys temporal(&:column_names), times
    assert_same_keys decimals(&:column_names), numbers
  end

  def test_stress_array_rows_of_every_temporal_and_decimal_type
    times = temporal { |f| stressed { f.each_row(as: :array).to_a } }
    numbers = decimals { |f| stressed { f.each_row(as: :array).to_a } }

    assert_equal tagged(rows_of(TEMPORAL)), tagged(times)
    assert_equal tagged(rows_of(DECIMALS)), tagged(numbers)
  end

  def test_stress_hash_batches_of_every_temporal_and_decimal_type
    times = temporal { |f| stressed { f.each_batch(size: 3).to_a } }
    numbers = decimals { |f| stressed { f.each_batch(size: 4).to_a } }

    assert_equal [3, 3, 1], times.map { |cols| cols["date"].size }
    assert_equal [4, 2], numbers.map { |cols| cols["d256"].size }
    assert_equal tagged(TEMPORAL),
                 tagged(TEMPORAL.keys.to_h { |name| [name, times.flat_map { |cols| cols.fetch(name) }] })
    assert_equal tagged(DECIMALS),
                 tagged(DECIMALS.keys.to_h { |name| [name, numbers.flat_map { |cols| cols.fetch(name) }] })
  end

  def test_stress_array_batches_of_every_temporal_and_decimal_type
    times = temporal { |f| stressed { f.each_batch(as: :array).to_a } }
    numbers = decimals { |f| stressed { f.each_batch(as: :array).to_a } }

    assert_equal [tagged(TEMPORAL.values)], tagged(times)
    assert_equal [tagged(DECIMALS.values)], tagged(numbers)
  end

  def test_stress_columns_of_every_temporal_and_decimal_type
    names = %w[date time_us ts_ns ts_ms_utc]
    times = temporal do |f|
      columns = names.map { |name| f.column(name) }
      stressed { columns.map(&:to_a) }
    end
    numbers = decimals do |f|
      columns = [f.column("d_bytes"), f.column("d256")]
      stressed { columns.map(&:to_a) }
    end

    assert_equal tagged(TEMPORAL.values_at(*names)), tagged(times)
    assert_equal tagged(DECIMALS.values_at("d_bytes", "d256")), tagged(numbers)
  end

  # Three temporal columns are 6 slots a Hash row and two decimal columns
  # are 4: 6 slots hold one row at a time, so that every chunk but the
  # first starts inside the batch, and 2 hold no row at all.
  def test_stress_temporal_and_decimal_rows_in_every_shape_of_the_row_loop
    dates = TEMPORAL.slice("date", "ts_ns", "time_us")
    numbers = DECIMALS.slice("d_bytes", "d256")

    [6, 2].each do |slots|
      temporal_rows, decimal_rows = with_row_scratch(slots) do
        [temporal { |f| stressed { f.each_row(columns: dates.keys).to_a } },
         decimals { |f| stressed { f.each_row(columns: numbers.keys).to_a } }]
      end

      assert_equal tagged(hashes_of(dates)), tagged(temporal_rows), "slots: #{slots}"
      assert_equal tagged(hashes_of(numbers)), tagged(decimal_rows), "slots: #{slots}"
    end
  end

  # The values wait on a fiber's stack between two `next` calls.
  def test_stress_enumerator_next_over_dates_and_decimals
    times = temporal do |f|
      stressed { f.each_row(as: :array, columns: %w[date ts_ns]).then { |rows| Array.new(2) { rows.next } } }
    end
    numbers = decimals do |f|
      stressed { f.each_row(columns: %w[d256 d_bytes]).then { |rows| Array.new(2) { rows.next } } }
    end

    assert_equal tagged(rows_of(TEMPORAL.slice("date", "ts_ns")).first(2)), tagged(times)
    assert_equal tagged(hashes_of(DECIMALS.slice("d256", "d_bytes")).first(2)), tagged(numbers)
  end

  # names.parquet: keys with spaces, dots and non-ASCII text.
  def test_stress_keys_with_odd_names
    rows = Parket.open(fixture("gen", "names.parquet")) { |f| stressed { f.each_row.to_a } }

    assert_equal [{ "plain" => 0, "with space" => 10, "dot.ted" => 20, "a.b.c" => 30, "中文欄位" => 40, "été" => 50,
                    "🦀 crab" => 60, "CamelCase" => 70, "1digit" => 80, "kebab-case" => 90, "it's" => 100,
                    "semi;colon" => 110 },
                  { "plain" => 1, "with space" => 11, "dot.ted" => 21, "a.b.c" => 31, "中文欄位" => 41, "été" => 51,
                    "🦀 crab" => 61, "CamelCase" => 71, "1digit" => 81, "kebab-case" => 91, "it's" => 101,
                    "semi;colon" => 111 },
                  { "plain" => 2, "with space" => 12, "dot.ted" => 22, "a.b.c" => 32, "中文欄位" => 42, "été" => 52,
                    "🦀 crab" => 62, "CamelCase" => 72, "1digit" => 82, "kebab-case" => 92, "it's" => 102,
                    "semi;colon" => 112 }], rows
    assert_equal [Encoding::UTF_8], rows.flat_map(&:keys).map(&:encoding).uniq
  end

  # misc.parquet: JSON is a string; ENUM and BSON stay binary.
  def test_stress_json_enum_and_bson
    rows = Parket.open(fixture("gen", "misc.parquet")) do |f|
      stressed { f.each_row(columns: %w[id json enum bson]).to_a }
    end

    assert_equal tagged([{ "id" => 1, "json" => '{"a":1}', "enum" => "RED".b, "bson" => "\x05\x00\x00\x00\x00".b },
                         { "id" => 2, "json" => nil, "enum" => "GREEN".b, "bson" => nil },
                         { "id" => 3, "json" => "[]", "enum" => nil, "bson" => "\x05\x00\x00\x00\x00".b }]),
                 tagged(rows)
  end

  # wide1000.parquet: two rows of 1000 int32 columns, c<k> holding
  # [10 * k, 10 * k + 1]. 60 of them are 120 slots a Hash row.
  def test_stress_wide_rows
    names = (0...60).map { |k| "c#{k * 16}" }
    packed, one_at_a_time, arrays = Parket.open(fixture("gen", "wide1000.parquet")) do |f|
      # Built outside the stress: a thousand fields are thousands of objects.
      f.schema
      stressed do
        [f.each_row(columns: names).to_a,
         with_row_scratch(100) { f.each_row(columns: names).to_a },
         f.each_row(as: :array).to_a]
      end
    end

    expected = [names.to_h { |name| [name, name.delete("c").to_i * 10] },
                names.to_h { |name| [name, (name.delete("c").to_i * 10) + 1] }]
    assert_equal expected, packed
    assert_equal expected, one_at_a_time
    assert_equal names, one_at_a_time[1].keys
    assert_equal [(0...1000).map { |k| 10 * k }, (0...1000).map { |k| (10 * k) + 1 }], arrays
  end

  # --- GC.stress: UUIDs, fixed-size binary and the Null type -----------

  # A UUID is a String of 36 characters written into a buffer on the
  # stack and copied from there; fixed-size binary is copied out of the
  # batch. Both are new objects in every cell.
  def test_stress_rows_and_batches_of_uuids_and_fixed_size_binary
    hashes, arrays, batches, lists = uuids do |f|
      f.schema
      stressed do
        [f.each_row.to_a, f.each_row(as: :array).to_a, f.each_batch(size: 3).to_a, f.each_batch(as: :array).to_a]
      end
    end

    assert_equal tagged(hashes_of(UUID)), tagged(hashes)
    assert_same_keys uuids(&:column_names), hashes
    assert_equal tagged(rows_of(UUID)), tagged(arrays)
    assert_equal [3, 1], batches.map { |cols| cols["id"].size }
    assert_equal tagged(UUID), tagged(UUID.keys.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] })
    assert_equal [tagged(UUID.values)], tagged(lists)
    assert hashes.flat_map(&:values).compact.all?(&:frozen?)
  end

  def test_stress_columns_of_uuids_fixed_size_binary_and_float16
    ids, raw = uuids do |f|
      columns = [f.column("maybe"), f.column("raw16")]
      stressed { columns.map(&:to_a) }
    end
    fixed, halves = primitives do |f|
      columns = [f.column("fsb4"), f.column("f16")]
      stressed { columns.map(&:to_a) }
    end

    assert_equal tagged(UUID.values_at("maybe", "raw16")), tagged([ids, raw])
    assert_equal tagged(PRIMITIVES.values_at("fsb4", "f16")), tagged([fixed, halves])
  end

  # Three columns are 6 slots a Hash row: 6 slots hold one row at a time,
  # so that every chunk but the first starts inside the batch, and 2 hold
  # no row at all.
  def test_stress_uuid_rows_in_every_shape_of_the_row_loop
    [6, 2].each do |slots|
      hashes, arrays = with_row_scratch(slots) do
        uuids do |f|
          f.schema
          stressed { [f.each_row.to_a, f.each_row(as: :array).to_a] }
        end
      end

      assert_equal tagged(hashes_of(UUID)), tagged(hashes), "slots: #{slots}"
      assert_equal tagged(rows_of(UUID)), tagged(arrays), "slots: #{slots}"
    end
  end

  # The UUIDs wait on a fiber's stack between two `next` calls.
  def test_stress_enumerator_next_over_uuids
    rows = uuids do |f|
      f.schema
      stressed { f.each_row(columns: %w[maybe id raw16]).then { |scan| Array.new(3) { scan.next } } }
    end

    assert_equal tagged(hashes_of(UUID.slice("maybe", "id", "raw16")).first(3)), tagged(rows)
  end

  # misc.parquet: `nothing` is of the Null type, every cell nil, beside an
  # id of 1, 2, 3. null_type.parquet, written by pyarrow: two rows of it.
  def test_stress_the_null_type
    rows, batches, cells = Parket.open(fixture("gen", "misc.parquet")) do |f|
      f.schema
      stressed do
        [f.each_row(columns: %w[nothing id]).to_a, f.each_batch(as: :array, columns: %w[id nothing]).to_a,
         f.column("nothing").to_a]
      end
    end
    written = Parket.open(fixture("pyarrow", "null_type.parquet")) do |f|
      f.schema
      stressed { [f.each_row.to_a, f.each_batch.to_a] }
    end

    assert_equal [{ "nothing" => nil, "id" => 1 }, { "nothing" => nil, "id" => 2 }, { "nothing" => nil, "id" => 3 }], rows
    assert_equal [[[1, 2, 3], [nil, nil, nil]]], batches
    assert_equal [nil, nil, nil], cells
    assert_equal [[{ "c" => nil }, { "c" => nil }], [{ "c" => [nil, nil] }]], written
  end

  # --- GC.stress: leaving and suspending a scan ------------------------

  def test_stress_break_raise_and_throw
    columns = %w[req_i32 str req_str]
    broken, raised, thrown = primitives do |f|
      f.schema
      stressed do
        [f.each_row(columns:) { |row| break row if row["req_i32"] == -4 },
         begin
           f.each_row(as: :array, columns:) { |row| raise KeyError, row[1] if row[0] == 5 }
         rescue KeyError => e
           e.message
         end,
         catch(:found) { f.each_row(columns:) { |row| throw :found, row["str"] if row["req_i32"] == -6 } }]
      end
    end

    assert_equal({ "req_i32" => -4, "str" => "a\u0000b", "req_str" => "d" }, broken)
    assert_equal "日本語", raised
    assert_equal "plain ascii", thrown
  end

  # Between two `next` calls the scan is suspended on its fiber, holding
  # the rows it has converted and not yet yielded.
  def test_stress_enumerator_next
    hashes, arrays = primitives do |f|
      f.schema
      stressed do
        one = f.each_row(columns: %w[str req_str])
        two = f.each_row(as: :array, columns: %w[bin i64])
        [Array.new(4) { one.next }, Array.new(4) { two.next }]
      end
    end

    assert_equal tagged([{ "str" => "", "req_str" => "a" }, { "str" => "héllo 🦀", "req_str" => "b" },
                         { "str" => nil, "req_str" => "c" }, { "str" => "a\u0000b", "req_str" => "d" }]),
                 tagged(hashes)
    assert_equal tagged([["".b, -9_223_372_036_854_775_808], ["\xFF\x00\xFE".b, 9_223_372_036_854_775_807],
                         [nil, nil], ["x".b, 0]]), tagged(arrays)
  end

  def test_stress_a_scan_inside_a_scan
    pairs = primitives do |f|
      f.schema
      stressed do
        found = []
        f.each_row(columns: ["req_str"]) do |outer|
          break if outer["req_str"] == "d"

          f.each_row(as: :array, columns: %w[str bin]) do |inner|
            break if inner[0].nil?

            found << [outer["req_str"], *inner]
          end
        end
        found
      end
    end

    assert_equal [["a", "", "".b], ["a", "héllo 🦀", "\xFF\x00\xFE".b],
                  ["b", "", "".b], ["b", "héllo 🦀", "\xFF\x00\xFE".b],
                  ["c", "", "".b], ["c", "héllo 🦀", "\xFF\x00\xFE".b]], pairs
  end

  # --- GC.compact ------------------------------------------------------

  def test_compact_every_50_rows_of_a_hash_scan
    skip_without_compaction
    readme do |f|
      names = f.schema.names
      rows = []
      f.each_row do |row|
        GC.compact if (row["id"] % 50).zero?
        rows << row
      end

      assert_equal (0...1000).map { |row| readme_row(row) }, rows
      assert_same_keys names, rows.values_at(0, 1, 49, 50, 51, 250, 999)
    end
  end

  def test_compact_every_50_rows_of_an_array_scan
    skip_without_compaction
    rows = []
    readme do |f|
      f.each_row(as: :array) do |row|
        GC.compact if (row[0] % 50).zero?
        rows << row
      end
    end

    assert_equal (0...1000).map { |row| readme_row(row).values }, rows
  end

  def test_compact_every_batch
    skip_without_compaction
    readme do |f|
      batches = []
      f.each_batch(size: 100) do |cols|
        GC.compact
        batches << cols
      end

      assert_equal 12, batches.size
      assert_equal (0...1000).to_a, batches.flat_map { |cols| cols["id"] }
      assert_equal (0...1000).map { |row| "user-#{row}" }, batches.flat_map { |cols| cols["name"] }
      assert_equal (0...1000).map { |row| CATS[row % 5] }, batches.flat_map { |cols| cols["cat"] }
      batches.each { |cols| cols.keys.zip(f.schema.names) { |key, name| assert_same name, key } }
    end
  end

  def test_compact_while_rows_wait_in_every_shape_of_the_row_loop
    skip_without_compaction
    expected = (0...1000).map { |row| readme_row(row) }

    [25, 10, 4].each do |slots|
      with_row_scratch(slots) do
        readme do |f|
          rows = []
          f.each_row do |row|
            GC.compact if row["id"] % 97 == 1
            rows << row
          end

          assert_equal expected, rows, "slots: #{slots}"
          assert_same_keys f.schema.names, rows.values_at(0, 1, 2, 97, 98, 99, 999)
        end
      end
    end
  end

  # Each scan holds a copy of the Date class and of Kernel for its calls
  # to Date.jd and Kernel#BigDecimal; a compaction must leave both where
  # they are. rg8.parquet: 1000 rows in eight row groups of 125.
  def test_compact_during_a_scan_of_dates
    skip_without_compaction
    rows = []
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      f.each_row(as: :array, columns: %w[id d]) do |row|
        GC.compact if (row[0] % 50).zero?
        rows << row
      end
    end

    assert_equal tagged((0...1000).map { |row| [row, rg8_date(row)] }), tagged(rows)
  end

  def test_compact_during_scans_of_times_and_decimals
    skip_without_compaction
    times = []
    numbers = []
    temporal do |f|
      f.each_row do |row|
        GC.compact
        times << row
      end
    end
    decimals do |f|
      f.each_batch(size: 2) do |cols|
        GC.compact
        numbers << cols
      end
    end

    assert_equal tagged(hashes_of(TEMPORAL)), tagged(times)
    assert_equal tagged(DECIMALS), tagged(DECIMALS.keys.to_h { |name| [name, numbers.flat_map { |cols| cols[name] }] })
  end

  # --- GC.verify_compaction_references ---------------------------------

  # Rows 5 and 900 are in the middle of a decoded batch, row 250 is the
  # first of one; the dates after each are already built and wait on the
  # stack.
  def test_moving_every_object_in_the_middle_of_a_scan_of_dates
    skip_without_compaction
    rows = []
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      f.each_row(columns: %w[d id]) do |row|
        move_everything if [5, 250, 900].include?(row["id"])
        rows << row
      end
    end

    assert_equal tagged((0...1000).map { |row| { "d" => rg8_date(row), "id" => row } }), tagged(rows)
  end

  def test_moving_every_object_in_the_middle_of_scans_of_times_and_decimals
    skip_without_compaction
    times = []
    numbers = []
    temporal do |f|
      f.each_row(as: :array) do |row|
        move_everything if times.size == 3
        times << row
      end
    end
    decimals do |f|
      f.each_row do |row|
        move_everything if numbers.size == 1
        numbers << row
      end
    end

    assert_equal tagged(rows_of(TEMPORAL)), tagged(times)
    assert_equal tagged(hashes_of(DECIMALS)), tagged(numbers)
  end

  # Rows 5 and 900 are in the middle of a decoded batch, row 250 is the
  # first of one. Each time, the rows after it are already converted and
  # wait on the stack, and the keys are referenced from Rust.
  def test_moving_every_object_in_the_middle_of_a_hash_scan
    skip_without_compaction
    readme do |f|
      names = f.schema.names
      rows = []
      f.each_row do |row|
        move_everything if [5, 250, 900].include?(row["id"])
        rows << row
      end

      assert_equal (0...1000).map { |row| readme_row(row) }, rows
      assert_same_keys names, rows.values_at(0, 5, 6, 250, 251, 900, 901, 999)
      assert rows.all? { |row| row["name"].frozen? && row["name"].encoding == Encoding::UTF_8 }
    end
  end

  def test_moving_every_object_in_the_middle_of_an_array_scan
    skip_without_compaction
    rows = []
    readme do |f|
      f.each_row(as: :array) do |row|
        move_everything if [5, 250, 900].include?(row[0])
        rows << row
      end
    end

    assert_equal (0...1000).map { |row| readme_row(row).values }, rows
  end

  def test_moving_every_object_between_batches
    skip_without_compaction
    readme do |f|
      batches = []
      f.each_batch(size: 300) do |cols|
        move_everything if batches.size.odd?
        batches << cols
      end

      assert_equal [250] * 4, batches.map { |cols| cols["id"].size }
      assert_equal (0...1000).map { |row| readme_row(row).values }, batches.flat_map { |cols| cols.values.transpose }
      batches.each { |cols| cols.keys.zip(f.schema.names) { |key, name| assert_same name, key } }
    end
  end

  # A scan suspended in Enumerator#next sits on a fiber's stack, with the
  # rows it has converted but not yet handed over.
  def test_moving_every_object_while_enumerators_are_suspended
    skip_without_compaction
    readme do |f|
      hashes = f.each_row
      arrays = f.each_row(as: :array, columns: %w[name id])
      wide = with_row_scratch(4) { f.each_row.tap(&:next) }
      head = [hashes.next, hashes.next, arrays.next]

      move_everything
      GC.compact

      assert_equal [readme_row(0), readme_row(1), ["user-0", 0]], head
      assert_equal (2...300).map { |row| readme_row(row) }, Array.new(298) { hashes.next }
      assert_equal (1...300).map { |row| ["user-#{row}", row] }, Array.new(299) { arrays.next }
      assert_equal (1...300).map { |row| readme_row(row) }, Array.new(299) { wide.next }
    end
  end

  def test_rows_outlive_their_reader_and_a_compaction
    skip_without_compaction
    rows = readme { |f| f.each_row.first(300) }
    arrays = readme { |f| f.each_row(as: :array).first(300) }
    3.times { GC.start }
    move_everything

    assert_equal (0...300).map { |row| readme_row(row) }, rows
    assert_equal (0...300).map { |row| readme_row(row).values }, arrays
    assert_same_keys readme { |f| f.schema.names }, rows.values_at(0, 299)
  end

  # Row 1 is in the middle of the only batch: the UUIDs of the rows after
  # it are already written and wait on the stack.
  def test_moving_every_object_in_the_middle_of_a_scan_of_uuids
    skip_without_compaction
    uuids do |f|
      names = f.schema.names
      hashes = []
      arrays = []
      f.each_row do |row|
        move_everything if hashes.size == 1
        hashes << row
      end
      f.each_row(as: :array) do |row|
        GC.compact
        arrays << row
      end

      assert_equal tagged(hashes_of(UUID)), tagged(hashes)
      assert_same_keys names, hashes
      assert_equal tagged(rows_of(UUID)), tagged(arrays)
    end
  end

  # --- GC.auto_compact -------------------------------------------------

  # With auto_compact every major collection compacts, and GC.start is one.
  def test_auto_compact_during_a_hash_scan
    skip_without_compaction
    readme do |f|
      names = f.schema.names
      rows = []
      with_auto_compact do
        f.each_row do |row|
          GC.start if row["id"] % 100 == 7
          rows << row
        end
      end

      assert_equal (0...1000).map { |row| readme_row(row) }, rows
      assert_same_keys names, rows.values_at(0, 7, 8, 107, 999)
    end
  end

  def test_auto_compact_during_array_and_batch_scans
    skip_without_compaction
    readme do |f|
      rows = []
      batches = []
      with_auto_compact do
        f.each_row(as: :array) do |row|
          GC.start if row[0] % 100 == 7
          rows << row
        end
        f.each_batch(size: 100, as: :array) do |cols|
          GC.start
          batches << cols
        end
      end

      assert_equal (0...1000).map { |row| readme_row(row).values }, rows
      assert_equal (0...1000).map { |row| readme_row(row).values }, batches.flat_map(&:transpose)
    end
  end

  def test_auto_compact_with_stress
    skip_without_compaction
    columns = %w[u64 f64 str bin req_str]
    rows = primitives do |f|
      f.schema
      with_auto_compact { stressed { f.each_row(columns:).first(2) } }
    end

    assert_equal tagged([{ "u64" => 0, "f64" => 0.1, "str" => "", "bin" => "".b, "req_str" => "a" },
                         { "u64" => 18_446_744_073_709_551_615, "f64" => 1.7976931348623157e+308,
                           "str" => "héllo 🦀", "bin" => "\xFF\x00\xFE".b, "req_str" => "b" }]), tagged(rows)
  end

  def test_auto_compact_with_stress_over_dates_times_and_decimals
    skip_without_compaction
    times = temporal do |f|
      f.schema
      with_auto_compact { stressed { f.each_row(columns: %w[date ts_ns], limit: 2).to_a } }
    end
    numbers = decimals do |f|
      f.schema
      with_auto_compact { stressed { f.each_batch(as: :array, columns: ["d256"], limit: 2).to_a } }
    end

    assert_equal tagged(hashes_of(TEMPORAL.slice("date", "ts_ns")).first(2)), tagged(times)
    assert_equal tagged([[DECIMALS["d256"].first(2)]]), tagged(numbers)
  end

  def test_auto_compact_with_stress_over_uuids_fixed_size_binary_and_float16
    skip_without_compaction
    rows = uuids do |f|
      f.schema
      with_auto_compact { stressed { f.each_row(limit: 2).to_a } }
    end
    batches = primitives do |f|
      f.schema
      with_auto_compact { stressed { f.each_batch(as: :array, columns: %w[fsb4 f16], limit: 4).to_a } }
    end

    assert_equal tagged(hashes_of(UUID).first(2)), tagged(rows)
    assert_equal tagged([PRIMITIVES.values_at("fsb4", "f16").map { |cells| cells.first(4) }]), tagged(batches)
  end

  # --- columns read through their dictionaries ------------------------

  # dict.parquet: 600 rows in three row groups of 200. Row i is cat
  # CATS[i % 5], or nil where i % 10 is 9, and code "code-NN" with i % 50.
  # Both columns are read as keys into their dictionaries (see
  # DictionaryTest): the scan keeps one String per value in an Array of
  # its own, and hands the same String to every cell with that value.
  # The Array is the only thing that keeps a String alive between two
  # cells, and Ruby may move the String while it does.
  def dict(&)
    Parket.open(fixture("gen", "dict.parquet"), threads: 0, &)
  end

  def dict_cat(row) = row % 10 == 9 ? nil : CATS[row % 5]

  def dict_code(row) = format("code-%02d", row % 50)

  # How many String objects the cells of +values+ are.
  def objects(values) = values.compact.uniq(&:object_id).size

  # Runs the block with room for the Strings of only +slots+ values of a
  # dictionary; the cells of the other values get a String each.
  def with_dictionary_cache(slots)
    previous = Parket.__send__(:_dictionary_cache, slots)
    yield
  ensure
    Parket.__send__(:_dictionary_cache, previous) if previous
  end

  def test_stress_columns_read_through_their_dictionaries
    cats, codes, batches = dict do |f|
      f.schema
      stressed do
        [f.column("cat", limit: 256).to_a, f.column("code", offset: 190, limit: 260).to_a,
         f.each_batch(as: :array, size: 100, columns: %w[code cat], limit: 256).to_a]
      end
    end

    assert_equal (0...256).map { |row| dict_cat(row) }, cats
    assert_equal (190...450).map { |row| dict_code(row) }, codes
    assert_equal [(0...256).map { |row| dict_code(row) }, (0...256).map { |row| dict_cat(row) }],
                 batches.transpose.map(&:flatten)
    assert_equal [5, 50, 50, 5], [objects(cats), objects(codes), *batches.transpose.map { |cells| objects(cells.flatten) }]
    assert_equal [Encoding::UTF_8], (cats.compact + codes).map(&:encoding).uniq
    assert (cats.compact + codes).all?(&:frozen?)
  end

  def test_stress_rows_read_through_their_dictionaries
    hashes, arrays = dict do |f|
      f.schema
      stressed do
        [f.each_row(columns: ["cat"], limit: 256).to_a, f.each_row(as: :array, columns: %w[code cat], limit: 256).to_a]
      end
    end

    assert_equal (0...256).map { |row| { "cat" => dict_cat(row) } }, hashes
    assert_equal (0...256).map { |row| [dict_code(row), dict_cat(row)] }, arrays
    assert_equal [5, 50, 5], [objects(hashes.map { |row| row["cat"] }), *arrays.transpose.map { |cells| objects(cells) }]
  end

  # With room for two values, the cells of the other three get a fresh
  # String each: 114 of the first 256 rows.
  def test_stress_a_dictionary_larger_than_its_cache
    cats, rows = with_dictionary_cache(2) do
      dict do |f|
        f.schema
        stressed { [f.column("cat", limit: 256).to_a, f.each_row(as: :array, columns: ["cat"], limit: 256).to_a] }
      end
    end

    assert_equal (0...256).map { |row| dict_cat(row) }, cats
    assert_equal cats, rows.flatten(1)
    assert_equal [2 + 128, 2 + 128], [objects(cats), objects(rows.flatten(1))]
  end

  def test_stress_enumerator_next_over_a_column_read_through_its_dictionaries
    cells = dict do |f|
      rows = f.each_row(as: :array, columns: ["code"], limit: 300)
      stressed { Array.new(120) { rows.next[0] } }
    end

    assert_equal (0...120).map { |row| dict_code(row) }, cells
    assert_equal 50, objects(cells)
  end

  def test_compact_between_the_cells_of_a_column_read_through_its_dictionaries
    skip_without_compaction
    dict do |f|
      rows = []
      f.each_row(as: :array, columns: %w[cat code]) do |row|
        GC.compact if (rows.size % 40).zero?
        rows << row
      end
      batches = []
      f.each_batch(as: :array, size: 30, columns: ["cat"]) do |cols|
        GC.compact
        batches << cols
      end

      assert_equal (0...600).map { |row| [dict_cat(row), dict_code(row)] }, rows
      assert_equal [5, 50], rows.transpose.map { |cells| objects(cells) }
      # Rows 0 and 595: the first cell and one made after fifteen
      # compactions are still the one String.
      assert_same rows[0][0], rows[595][0]
      assert_equal (0...600).map { |row| dict_cat(row) }, batches.flat_map(&:first)
      assert_equal 5, objects(batches.flat_map(&:first))
    end
  end

  def test_moving_every_object_in_the_middle_of_a_scan_read_through_its_dictionaries
    skip_without_compaction
    dict do |f|
      rows = []
      f.each_row(columns: %w[code cat]) do |row|
        move_everything if [3, 55, 200, 201, 456].include?(rows.size)
        rows << row
      end
      cells = []
      f.each_batch(size: 64, columns: ["code"]) do |cols|
        move_everything if [1, 4, 9].include?(cells.size)
        cells << cols["code"]
      end

      assert_equal (0...600).map { |row| { "code" => dict_code(row), "cat" => dict_cat(row) } }, rows
      assert_equal [50, 5], [objects(rows.map { |row| row["code"] }), objects(rows.map { |row| row["cat"] })]
      assert_same rows[0]["cat"], rows[500]["cat"]
      assert_equal (0...600).map { |row| dict_code(row) }, cells.flatten
      assert_equal 50, objects(cells.flatten)
    end
  end

  def test_moving_every_object_while_enumerators_read_through_their_dictionaries_are_suspended
    skip_without_compaction
    dict do |f|
      cats = f.each_row(as: :array, columns: ["cat"])
      codes = f.each_batch(as: :array, size: 100, columns: ["code"])
      seen = [Array.new(250) { cats.next[0] }, codes.next[0]]
      move_everything
      GC.start
      seen[0].concat(Array.new(350) { cats.next[0] })
      seen[1].concat(Array.new(5) { codes.next[0] }.flatten)

      assert_equal (0...600).map { |row| dict_cat(row) }, seen[0]
      assert_equal (0...600).map { |row| dict_code(row) }, seen[1]
      assert_equal [5, 50], seen.map { |cells| objects(cells) }
      # One read before everything moved, one after.
      assert_same seen[0][0], seen[0][300]
      assert_same seen[1][0], seen[1][550]
    end
  end

  def test_auto_compact_with_stress_over_columns_read_through_their_dictionaries
    skip_without_compaction
    cats, codes = dict do |f|
      f.schema
      with_auto_compact do
        stressed { [f.column("cat", limit: 256).to_a, f.each_batch(as: :array, size: 128, columns: ["code"], limit: 256).to_a] }
      end
    end
    few = with_dictionary_cache(1) do
      dict do |f|
        f.schema
        with_auto_compact { stressed { f.column("cat", limit: 256).to_a } }
      end
    end

    assert_equal (0...256).map { |row| dict_cat(row) }, cats
    assert_equal (0...256).map { |row| dict_code(row) }, codes.flatten
    assert_equal (0...256).map { |row| dict_cat(row) }, few
    assert_equal [5, 50, 1 + 179], [objects(cats), objects(codes.flatten), objects(few)]
  end

  def test_strings_of_a_dictionary_outlive_their_scan_their_reader_and_a_compaction
    skip_without_compaction
    cells = dict { |f| f.column("code").to_a }
    4.times { GC.start }
    move_everything

    assert_equal (0...600).map { |row| dict_code(row) }, cells
    assert_equal 50, objects(cells)
    assert_equal [Encoding::UTF_8], cells.map(&:encoding).uniq
  end

  # --- lists, maps and structs: GC.stress ------------------------------

  def test_stress_hash_rows_of_every_nested_type
    nested do |f|
      names = f.schema["struct"].children.map(&:name)
      inner = f.schema["deep"].children[0].children.map(&:name)
      rows = stressed { f.each_row(columns: NESTED.keys).to_a }

      assert_equal tagged(hashes_of(NESTED)), tagged(rows)
      assert_same_keys f.column_names & NESTED.keys, rows
      assert_struct_keys names, rows.map { |row| row["struct"] }
      assert_struct_keys inner, rows.filter_map { |row| row["deep"] }.map { |deep| deep["inner"] }
    end
  end

  def test_stress_array_rows_of_every_nested_type
    rows = described_nested { |f| stressed { f.each_row(as: :array, columns: NESTED.keys).to_a } }

    assert_equal tagged(rows_of(NESTED)), tagged(rows)
  end

  def test_stress_hash_batches_of_every_nested_type
    batches = described_nested { |f| stressed { f.each_batch(size: 4, columns: NESTED.keys).to_a } }

    assert_equal [4, 2], batches.map { |cols| cols["deep"].size }
    assert_equal tagged(NESTED), tagged(NESTED.keys.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] })
  end

  def test_stress_array_batches_of_every_nested_type
    batches = described_nested { |f| stressed { f.each_batch(as: :array, columns: NESTED.keys).to_a } }

    assert_equal [tagged(NESTED.values)], tagged(batches)
  end

  def test_stress_columns_of_every_nested_type
    names = %w[list_list map_int deep]
    cells = nested do |f|
      columns = names.map { |name| f.column(name) }
      stressed { columns.map(&:to_a) }
    end

    assert_equal tagged(NESTED.values_at(*names)), tagged(cells)
  end

  # Four nested columns are 8 slots a Hash row: 16 slots hold two rows at
  # a time, 8 one, so that every chunk but the first starts inside the
  # batch, and 2 hold no row at all.
  def test_stress_nested_rows_in_every_shape_of_the_row_loop
    columns = NESTED.slice("list_list", "map", "struct", "deep")

    [16, 8, 2].each do |slots|
      rows = with_row_scratch(slots) { described_nested { |f| stressed { f.each_row(columns: columns.keys).to_a } } }

      assert_equal tagged(hashes_of(columns)), tagged(rows), "slots: #{slots}"
    end
  end

  # With one slot, every list of two elements is filled a chunk at a time
  # after it was handed to its row, every map a pair at a time, and every
  # struct a field at a time. With five, two fields of a struct fit and
  # three elements of a list do not.
  def test_stress_nested_cells_that_overflow_their_chunk
    [1, 5].each do |slots|
      rows, batches = with_nested_chunk(slots) do
        described_nested do |f|
          stressed { [f.each_row(columns: NESTED.keys).to_a, f.each_batch(as: :array, columns: NESTED.keys).to_a] }
        end
      end

      assert_equal tagged(hashes_of(NESTED)), tagged(rows), "slots: #{slots}"
      assert_equal [tagged(NESTED.values)], tagged(batches), "slots: #{slots}"
    end
  end

  # The cells wait on a fiber's stack between two `next` calls.
  def test_stress_enumerator_next_over_nested_cells
    hashes, arrays = described_nested do |f|
      stressed do
        one = f.each_row(columns: %w[deep map_int])
        two = f.each_row(as: :array, columns: %w[list_list struct])
        [Array.new(4) { one.next }, Array.new(4) { two.next }]
      end
    end

    assert_equal tagged(hashes_of(NESTED.slice("deep", "map_int")).first(4)), tagged(hashes)
    assert_equal tagged(rows_of(NESTED.slice("list_list", "struct")).first(4)), tagged(arrays)
  end

  # legacy_list.parquet: lists of structs in a layout older than the
  # standard one. map_dup_keys.parquet: a map that stores "k" twice.
  def test_stress_legacy_lists_and_a_duplicate_map_key
    legacy = Parket.open(fixture("gen", "legacy_list.parquet")) do |f|
      f.schema
      stressed { f.each_row(columns: %w[two_level tuples singles bare after]).to_a }
    end
    twice = Parket.open(fixture("pyarrow", "map_dup_keys.parquet")) do |f|
      f.schema
      stressed { [f.each_row.to_a, with_nested_chunk(2) { f.column("c").to_a }] }
    end

    assert_equal tagged([{ "two_level" => [1, 2],
                           "tuples" => [{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                                        { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }],
                           "singles" => [{ "s" => "p" }], "bare" => [7, 8],
                           "after" => "123e4567-e89b-12d3-a456-426614174000" },
                         { "two_level" => nil, "tuples" => nil, "singles" => nil, "bare" => [],
                           "after" => "00010203-0405-0607-0809-0a0b0c0d0e0f" },
                         { "two_level" => [], "tuples" => [], "singles" => [], "bare" => [9],
                           "after" => "550e8400-e29b-41d4-a716-446655440000" },
                         { "two_level" => [3], "tuples" => [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }],
                           "singles" => [{ "s" => nil }, { "s" => "q" }], "bare" => [],
                           "after" => "ffffffff-ffff-ffff-ffff-ffffffffffff" }]),
                 tagged(legacy)
    assert_equal tagged([[{ "c" => { "k" => "b" } }], [{ "k" => "b" }]]), tagged(twice)
  end

  # Handmade.deep(8, repeated: true): eight lists of one struct each
  # around the row index, so sixteen levels of chunks hold the only
  # reference to what is being built.
  def test_stress_a_deeply_nested_column
    cells = Parket.open(StringIO.new(Handmade.deep(8, repeated: true))) do |f|
      f.schema
      stressed { [f.column("deep").to_a, f.each_row(columns: ["deep"]).map { |row| row["deep"] }] }
    end
    expected = (0...3).map { |row| 7.times.inject([{ "v" => row }]) { |inner, _| [{ "g" => inner }] } }

    assert_equal [expected, expected], cells
    assert_equal [{ "g" => [{ "g" => [{ "g" => [{ "g" => [{ "g" => [{ "g" => [{ "g" => [{ "v" => 2 }] }] }] }] }] }] }] }],
                 cells[0][2]
  end

  # --- lists, maps and structs: compaction -----------------------------

  # The scan holds copies of the keys of its struct cells; a compaction
  # must leave the keys where they are.
  def test_compact_during_a_scan_of_nested_columns
    skip_without_compaction
    nested_rg do |f|
      names = f.schema["point"].children.map(&:name)
      rows = []
      f.each_row(as: :array, columns: %w[id tags point]) do |row|
        GC.compact if (row[0] % 7).zero?
        rows << row
      end

      assert_equal tagged((0...60).map { |row| nested_rg_row(row) }), tagged(rows)
      assert_equal %w[x y label], names
      assert_struct_keys names, rows.map(&:last)
    end
  end

  def test_compact_every_batch_of_nested_columns
    skip_without_compaction
    batches = []
    nested do |f|
      f.each_batch(size: 2, columns: NESTED.keys) do |cols|
        GC.compact
        batches << cols
      end
    end

    assert_equal tagged(NESTED), tagged(NESTED.keys.to_h { |name| [name, batches.flat_map { |cols| cols[name] }] })
  end

  # Row 5 is in the middle of a decoded batch and rows 15 and 45 are the
  # first of one. The rows after each are already built and wait on the
  # stack, and the keys of their structs are referenced from Rust.
  def test_moving_every_object_in_the_middle_of_a_scan_of_nested_columns
    skip_without_compaction
    nested_rg do |f|
      names = f.schema["point"].children.map(&:name)
      rows = []
      f.each_row(columns: %w[id tags point]) do |row|
        move_everything if [5, 15, 45].include?(row["id"])
        rows << row
      end

      assert_equal tagged((0...60).map { |row| %w[id tags point].zip(nested_rg_row(row)).to_h }), tagged(rows)
      assert_struct_keys names, rows.map { |row| row["point"] }
      assert_same_keys f.column_names.first(2) + ["point"], rows.values_at(0, 5, 6, 15, 16, 59)
    end
  end

  # Batches of one row: every batch after the move builds its structs
  # with the copies of the keys that the scan took before it. A key that
  # the scan does not pin has moved by then, and the copy points at
  # whatever took its place.
  def test_moving_every_object_between_batches_of_structs
    skip_without_compaction
    nested do |f|
      names = f.schema["struct"].children.map(&:name)
      inner = f.schema["deep"].children[0].children.map(&:name)
      batches = []
      f.each_batch(size: 1, columns: %w[struct deep]) do |cols|
        move_everything if [1, 4].include?(batches.size)
        batches << cols
      end

      assert_equal tagged(NESTED.slice("struct", "deep")),
                   tagged(%w[struct deep].to_h { |name| [name, batches.flat_map { |cols| cols[name] }] })
      assert_struct_keys names, batches.flat_map { |cols| cols["struct"] }
      assert_struct_keys inner, batches.flat_map { |cols| cols["deep"] }.compact.map { |deep| deep["inner"] }
    end
  end

  def test_moving_every_object_while_enumerators_of_nested_columns_are_suspended
    skip_without_compaction
    nested do |f|
      names = f.schema["struct"].children.map(&:name)
      hashes = f.each_row(columns: %w[struct deep list_list])
      arrays = with_nested_chunk(1) { f.each_row(as: :array, columns: %w[map struct]).tap(&:next) }
      head = [hashes.next, hashes.next]

      move_everything
      GC.compact

      rest = Array.new(4) { hashes.next }
      expected = hashes_of(NESTED.slice("struct", "deep", "list_list"))
      assert_equal tagged(expected), tagged(head + rest)
      assert_struct_keys names, (head + rest).map { |row| row["struct"] }
      later = Array.new(5) { arrays.next }
      assert_equal tagged(rows_of(NESTED.slice("map", "struct")).drop(1)), tagged(later)
      assert_struct_keys names, later.map(&:last)
    end
  end

  def test_auto_compact_with_stress_over_nested_columns
    skip_without_compaction
    rows = nested do |f|
      f.schema
      with_auto_compact { stressed { f.each_row(columns: %w[struct deep map_int], limit: 3).to_a } }
    end
    batches = nested do |f|
      f.schema
      with_auto_compact { stressed { f.each_batch(as: :array, columns: %w[list_list struct], limit: 3).to_a } }
    end

    assert_equal tagged(hashes_of(NESTED.slice("struct", "deep", "map_int")).first(3)), tagged(rows)
    assert_equal tagged([NESTED.values_at("list_list", "struct").map { |cells| cells.first(3) }]), tagged(batches)
  end

  # --- scans on decode threads -----------------------------------------

  # See concurrency_test: puts every scan started inside the block on
  # decode threads, which the fixtures are otherwise too small for. With
  # a read-ahead of one byte each batch is waited for, GVL released.
  def on_decode_threads(**settings)
    previous = Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  def test_stress_rows_and_batches_decoded_on_threads
    on_decode_threads do
      hashes, arrays, batches = Parket.open(fixture("gen", "primitives.parquet"), threads: 2) do |f|
        f.schema
        stressed { [f.each_row.to_a, f.each_row(as: :array).to_a, f.each_batch(size: 3).to_a] }
      end

      assert_equal tagged(HASH_ROWS), tagged(hashes)
      assert_same_keys COLUMNS, hashes
      assert_equal tagged(ARRAY_ROWS), tagged(arrays)
      assert_equal tagged(ARRAY_ROWS.each_slice(3).map { |rows| COLUMNS.zip(rows.transpose).to_h }), tagged(batches)
    end
  end

  def test_stress_nested_rows_decoded_on_threads_across_row_groups
    on_decode_threads do
      rows, batches = Parket.open(fixture("gen", "nested_rg.parquet"), threads: 4) do |f|
        f.schema
        stressed do
          [f.each_row(as: :array, columns: %w[id tags point]).to_a,
           f.each_batch(size: 4, as: :array, columns: %w[id tags point], row_groups: [3, 0]).to_a]
        end
      end

      expected = (0...60).map { |row| nested_rg_row(row) }
      assert_equal tagged(expected), tagged(rows)
      assert_equal tagged((expected[45...60] + expected[0...15]).each_slice(15).flat_map do |group|
        group.each_slice(4).map(&:transpose)
      end), tagged(batches)
    end
  end

  # A scan suspended between two `next` calls has decode threads parked
  # behind it. They hold Rust memory only; nothing of theirs is the GC's
  # to free or to move.
  def test_stress_enumerator_next_on_decode_threads
    on_decode_threads do
      hashes, arrays = readme_on_threads do |f|
        f.schema
        stressed do
          one = f.each_row(columns: %w[id name])
          two = f.each_batch(size: 2, as: :array, columns: %w[cat score])
          [Array.new(3) { one.next }, Array.new(3) { two.next }]
        end
      end

      assert_equal [{ "id" => 0, "name" => "user-0" }, { "id" => 1, "name" => "user-1" },
                    { "id" => 2, "name" => "user-2" }], hashes
      assert_equal [[%w[alpha beta], [0.0, 0.5]], [%w[gamma delta], [1.0, 1.5]], [%w[epsilon alpha], [2.0, 2.5]]],
                   arrays
    end
  end

  def readme_on_threads(&)
    Parket.open(fixture("gen", "readme.parquet"), threads: 2, &)
  end

  # Twenty batches, 10 ms apart. While the scan waits for each, another
  # Ruby thread has the GVL and moves every object it can. The keys the
  # scan pinned before its first wait have to be where it left them.
  #
  # How many compactions fit into one scan depends on how large the heap
  # of the test process has grown, and so on which tests ran before this
  # one. So the scans go on until the mover has made ten rounds, and what
  # every scan yields is checked: nothing here counts on a rate.
  def test_compaction_on_another_thread_while_a_scan_waits_for_its_batches
    skip_without_compaction
    on_decode_threads(delay_ms: 10) do
      readme_on_threads do |f|
        names = f.schema.names
        compactions = 0
        stop = false
        mover = Thread.new do
          until stop
            GC.compact
            compactions += 1
            sleep 0.002
          end
        end
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
        scans = 0
        begin
          until compactions >= 10 && scans.positive?
            flunk "ten compactions took more than a minute" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

            batches = f.each_batch(size: 50).to_a
            rows = f.each_row(limit: 300).to_a
            scans += 1

            assert_equal (0...1000).step(50).map { |first| (first...(first + 50)).to_a },
                         batches.map { |columns| columns["id"] }
            assert_equal (0...1000).map { |row| "user-#{row}" }, batches.flat_map { |columns| columns["name"] }
            assert_same_keys names, batches
            assert_equal (0...300).map { |row| readme_row(row) }, rows
            assert_same_keys names, rows
          end
        ensure
          # Also when a scan failed: the mover must not go on compacting
          # under the tests that follow.
          stop = true
          mover.join
        end

        assert_operator compactions, :>=, 10
      end
    end
  end

  def test_moving_every_object_between_batches_decoded_on_threads
    skip_without_compaction
    on_decode_threads do
      Parket.open(fixture("gen", "nested_rg.parquet"), threads: 4) do |f|
        names = f.schema["point"].children.map(&:name)
        rows = []
        f.each_row(as: :array, columns: %w[id tags point]) do |row|
          move_everything if [0, 14, 15, 44].include?(row[0])
          rows << row
        end

        assert_equal tagged((0...60).map { |row| nested_rg_row(row) }), tagged(rows)
        assert_struct_keys names, rows.map(&:last)
      end
    end
  end

  def test_auto_compact_with_stress_on_decode_threads
    skip_without_compaction
    on_decode_threads do
      rows = Parket.open(fixture("gen", "nested_rg.parquet"), threads: 2) do |f|
        f.schema
        with_auto_compact { stressed { f.each_row(columns: %w[id point], row_groups: [1, 2], limit: 20).to_a } }
      end

      assert_equal tagged((15...35).map { |row| %w[id point].zip(nested_rg_row(row).values_at(0, 2)).to_h }),
                   tagged(rows)
    end
  end

  # --- a collection inside the interpreter's own instructions ----------

  # `*rest, last = array` compiles to an `expandarray` instruction with
  # both of its flags set: take the last members off first, then the
  # rest as a new Array. CRuby 3.3 and later does the second step as
  # `*cfp->sp++ = rb_ary_new4(...)`, and C leaves it to the compiler
  # which side of that comes first. GCC on x86-64 moves the stack pointer
  # first. The new Array is then allocated with one more slot counted as
  # part of the VM stack than has been written, and a collection that the
  # allocation starts marks what an earlier call left in that slot. If
  # that is an object freed since, the process ends with "[BUG] try to
  # mark T_NONE object". A Ruby built by clang allocates first, which is
  # why this never showed on macOS.
  #
  # Schema.from_native had such a line, and `Reader#schema` under
  # GC.stress ended every run on Linux there. The instruction is the
  # same on every platform, so this looks for it in what lib/ compiles
  # to, rather than wait for the one platform where it fails.
  def test_lib_takes_no_array_apart_by_a_splat_followed_by_names
    skip "no RubyVM::InstructionSequence on this Ruby" unless defined?(RubyVM::InstructionSequence)

    files = Dir[File.expand_path("../lib/**/*.rb", __dir__)]

    refute_empty files
    files.each do |file|
      lines = post_splat_lines(RubyVM::InstructionSequence.compile_file(file).to_a)

      assert_empty lines, "#{file}: `*rest, last = array` on line #{lines.join(", ")}; " \
                          "take the members by index instead"
    end
    # That the search finds one where there is one.
    assert_equal [2, 3], post_splat_lines(RubyVM::InstructionSequence.compile(<<~RUBY).to_a)
      first, *rest = [1, 2, 3]
      *rest, last = [1, 2, 3]
      [[1, 2, 3]].each { |(first, *rest, last)| [first, rest, last] }
    RUBY
  end

  # The lines of the `expandarray` instructions in +node+, the Array form
  # of a compiled file, that have both flags set. A sequence of
  # instructions lists a line number before the instructions of the line,
  # and the sequences of blocks and methods are operands of the
  # instructions that define them.
  def post_splat_lines(node, lines = [])
    return lines unless node.is_a?(Array)

    line = nil
    node.each do |part|
      line = part if part.is_a?(Integer)
      lines << line if part.is_a?(Array) && part[0] == :expandarray && part[2].allbits?(3)
      post_splat_lines(part, lines)
    end
    lines
  end

  # What the test above is there to prevent, as it happened: a schema
  # built while every allocation runs a collection, on a VM stack whose
  # free part is full of references to objects that are gone. `litter`
  # passes a hundred new objects to a method, which leaves them in a
  # hundred slots in a row above the caller's; nothing clears a slot that
  # is given up, so whatever is called next runs on top of them.
  SCHEMA_ON_A_LITTERED_STACK = <<~'RUBY'
    require "parket"

    def sink(*) = nil
    eval "def litter = sink(#{Array.new(100, "Object.new").join(", ")})"

    Parket.open(ARGV[0]) do |reader|
      litter
      GC.stress = true
      schema = reader.schema
      GC.stress = false
      puts schema
    end
  RUBY

  def test_a_schema_built_under_stress_on_a_stack_of_dead_references
    output, status = run_ruby(SCHEMA_ON_A_LITTERED_STACK, fixture("gen", "nested_rg.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      id: int64
      tags: list<string>
      nums: list<int64>
      point: struct<x: float64, y: float64, label: string>
      attrs: map<string, int32>
    TEXT
  end

  def test_the_gc_settings_are_restored
    assert_equal false, GC.stress
    assert_equal false, GC.auto_compact
  end

  # --- what a reader makes besides rows ---------------------------------

  # The next two were in test/metadata_test.rb and test/buffer_test.rb,
  # and so in the process of the whole suite, where a collection at every
  # allocation takes as long as the heap of 2,700 tests is large: 15 to
  # 18 s and 3 to 6 s there, 2.3 s and 1.3 s in a process of their own.

  def test_row_groups_under_gc_stress
    paths = %w[primitives decimals temporal uuid nested].map { |name| fixture("gen", "#{name}.parquet") }
    expected = paths.map { |path| Parket.open(path, &:row_groups) }
    built = paths.map do |path|
      Parket.open(path) do |f|
        GC.stress = true
        f.row_groups
      ensure
        GC.stress = false
      end
    end

    assert_equal expected, built
    GC.start
    GC.compact if GC.respond_to?(:compact)

    assert_equal expected.map(&:inspect), built.map(&:inspect)
  end

  # Columns packed into buffers under GC.stress, with the GVL held at
  # first and with it let go of at once: the same code packs them either
  # way, under other rules. Each is what the column packs to without the
  # stress, which test/buffer_test.rb holds to the bytes it should be.
  def test_buffers_read_under_gc_stress
    names = %w[i64 f32 bool req_i32]
    expected = primitives { |f| names.map { |name| f.column(name).to_buffer } }

    assert_equal PRIMITIVES.fetch("i64"), expected[0].to_a
    assert_equal PRIMITIVES.fetch("req_i32"), expected[3].to_a
    [nil, 0].each do |hold|
      previous = hold && Parket.__send__(:_tuning, hold_us: hold)
      built = primitives do |f|
        GC.stress = true
        names.map { |name| f.column(name).to_buffer }
      ensure
        GC.stress = false
      end
      names.zip(expected, built) do |name, without, under|
        said = "#{name}, hold #{hold.inspect}"

        assert_equal [without.type, without.pack_format, without.size, without.null_count],
                     [under.type, under.pack_format, under.size, under.null_count], said
        assert_equal without.to_s.unpack1("H*"), under.to_s.unpack1("H*"), said
        # As text: a column without nulls has no validity, and nil is not
        # for assert_equal.
        assert_equal without.validity&.unpack1("H*").inspect, under.validity&.unpack1("H*").inspect, said
        assert_equal without.to_a.inspect, under.to_a.inspect, said
      end
    ensure
      Parket.__send__(:_tuning, **previous) if previous
    end
  end
end
