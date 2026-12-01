# frozen_string_literal: true

require "test_helper"
require "interop_helper"
require "fileutils"
require "pathname"
require "tmpdir"

# test/interop/read.py and test/interop_helper.rb, proved on the checked-in
# fixtures: DuckDB and pyarrow have to read from them what parket's own
# reader reads, type by type and value by value, and what
# test/fixtures/gen/README.md says is in them. The same reader later
# checks the files that parket writes; here the files are known, so a
# failure is the tool's or the reader's.
#
# Where an engine differs from parket's reader, the difference is named in
# DIFFERENCES below with its reason. Nothing is compared loosely to make
# room for one.
#
# These tests need uv, and skip without it unless PARKET_INTEROP=require.
# InteropHelperTest, at the end of the file, needs nothing.
class InteropReaderTest < Minitest::Test
  include InteropHelper

  FIXTURES = Dir[File.join(FixtureHelper::FIXTURE_ROOT, "{gen,pyarrow,parquet-ruby}", "*.parquet")].sort.freeze
  ENGINES = %w[duckdb pyarrow].freeze
  CATS = %w[alpha beta gamma delta epsilon].freeze
  NAN = InteropHelper::NAN

  # A fixture DuckDB cannot open at all: the INTERVAL annotation of one
  # column (converted type 20) is enough. parket reads the other columns,
  # and so does pyarrow.
  UNREADABLE = {
    %w[gen/misc.parquet duckdb] => "IOException: IO Error: Unsupported converted type (20)"
  }.freeze

  # Where an engine and parket's reader differ on a column, and why:
  # [fixture, engine, column] => what the engine reports instead.
  #
  #   type:      the engine's type, where InteropHelper.type_names says
  #              another for parket's type of the column
  #   infinity:  rows whose value DuckDB reads as "infinity"
  #   values:    :approximate, :microseconds or :unread, see `differing`
  #
  # Each is a limit of the engine or a documented choice of parket's
  # reader. None is a value that parket reads wrongly.
  DIFFERENCES = {
    # DuckDB has no decimal of more than 38 digits and reads one as a
    # DOUBLE. pyarrow and parket read all 76 digits.
    %w[gen/decimals.parquet duckdb d256] => { type: "DOUBLE", values: :approximate },
    %w[parquet-ruby/big-decimal.parquet duckdb big_decimal_value] => { type: "DOUBLE", values: :approximate },

    # i64::MAX nanoseconds, 2262-04-11 23:47:16.854775807, is the infinity
    # of DuckDB's timestamps. parket and pyarrow read the moment.
    %w[gen/temporal.parquet duckdb ts_ns] => { infinity: [5] },
    %w[gen/temporal.parquet duckdb ts_ns_utc] => { infinity: [5] },

    # An INT96 timestamp has nanoseconds. DuckDB reads it as a TIMESTAMP,
    # which has microseconds, and drops the rest.
    %w[pyarrow/ts_int96.parquet duckdb c] => { type: "TIMESTAMP", values: :microseconds },

    # TIMESTAMP_MILLIS as a converted type alone, without the logical type
    # that would say isAdjustedToUTC. The format's rule for that is "UTC",
    # which parket (through arrow-rs) and pyarrow follow. DuckDB reads a
    # timestamp without a zone. The integers are the same.
    %w[parquet-ruby/snowflake_export.parquet duckdb TS_NTZ_545] => { type: "TIMESTAMP" },

    # A time of day that is adjusted to UTC. DuckDB has a type for that.
    # Field has no such flag for a time, and pyarrow's time32 has none.
    %w[parquet-ruby/snowflake_export.parquet duckdb SIGNUP_TIME_544] => { type: "TIME WITH TIME ZONE" },

    # pyarrow takes the type from the ARROW:schema that these files embed.
    # parket ignores it on purpose, see "Type mapping" in the README, and
    # reads the plain string column that is stored. The values are equal.
    %w[pyarrow/dictionary_string.parquet pyarrow c] => { type: "dictionary<values=string, indices=int32, ordered=0>" },
    %w[pyarrow/large_string.parquet pyarrow c] => { type: "large_string" },
    %w[pyarrow/string_view.parquet pyarrow c] => { type: "string_view" },

    # A JSON column is an extension type to pyarrow, over a string.
    %w[gen/misc.parquet pyarrow json] => { type: "extension<arrow.json>" },

    # INTERVAL: parket raises UnsupportedError for the column, pyarrow
    # hands out its twelve bytes.
    %w[gen/misc.parquet pyarrow interval] => { type: "fixed_size_binary[12]", values: :unread }
  }.freeze

  # DuckDB renames a column whose name the file has already used.
  RENAMED = { "gen/dup_names.parquet" => %w[a b a_1 a_2] }.freeze

  # The types parket reads and read.py has no exact rendering of: the
  # column is listed, with a null kind and no values.
  UNRENDERED = %i[list map struct].freeze

  # pyarrow's name for the format version that the footer holds as 1 or 2.
  FORMAT_VERSIONS = { 1 => "1.0", 2 => "2.6" }.freeze

  class << self
    attr_accessor :fixtures
  end

  # Every fixture as both engines read it, by its name under
  # test/fixtures: one Python process for the whole class. The files are
  # checked in and do not change during a run.
  def engines
    self.class.fixtures ||= interop_read(FIXTURES).to_h { |file| [relative(file.fetch("path")), file] }
  end

  def relative(path)
    path.delete_prefix("#{FixtureHelper::FIXTURE_ROOT}/")
  end

  def engine(name, engine)
    engines.fetch(name).fetch(engine)
  end

  # The columns of a file as parket reads them, one Array per top-level
  # column, by position: two columns may have one name. :unread for a
  # column that parket cannot read.
  def parket_columns(reader)
    fields = reader.schema.fields
    readable = fields.reject { |field| field.type == :interval }
    columns = Array.new(readable.size) { [] }
    selection = readable.map(&:name) unless readable.size == fields.size
    reader.each_batch(as: :array, columns: selection) do |batch|
      batch.each_with_index { |values, position| columns[position].concat(values) }
    end
    fields.map { |field| field.type == :interval ? :unread : columns.shift }
  end

  # What the engine reports for a column on which it differs from parket.
  def differing(difference, values, field, column)
    case difference[:values]
    when :unread then nil
    when :microseconds
      # Floored, as DuckDB does: 1700000000.000000001 is 1700000000000000.
      values.map { |time| time && ((time.to_i * 1_000_000_000) + time.nsec).div(1000) }
    else
      expected = InteropHelper.expected(values, field, column)
      difference.fetch(:infinity, []).each { |row| expected[row] = "infinity" }
      expected
    end
  end

  # A decimal that DuckDB read as a DOUBLE: each cell has to be a double
  # within one unit in its last place of the decimal. Which of the two
  # nearest doubles it is, is DuckDB's arithmetic and not asserted.
  def assert_approximates(decimals, cells, message)
    assert_equal decimals.size, cells.size, message
    decimals.zip(cells).each_with_index do |(decimal, cell), row|
      if decimal.nil?
        assert_nil cell, "#{message}, row #{row}"
      else
        float = InteropHelper.float(cell)
        error = (BigDecimal(float.to_s) - decimal).abs

        assert_operator error, :<=, decimal.abs * Float::EPSILON, "#{message}, row #{row}: #{float} for #{decimal.to_s("F")}"
      end
    end
  end

  # --- every fixture ---------------------------------------------------

  def test_every_fixture_reads_in_duckdb_and_pyarrow_as_in_parket
    used = []
    FIXTURES.each do |path|
      name = relative(path)
      Parket.open(path) do |reader|
        columns = parket_columns(reader)
        ENGINES.each do |engine_name|
          read = engine(name, engine_name)
          if UNREADABLE.key?([name, engine_name])
            assert_equal UNREADABLE.fetch([name, engine_name]), read["error"], "#{name} in #{engine_name}"
            next
          end

          assert_nil read["error"], "#{name} in #{engine_name}"
          assert_same_file reader, read, engine_name, name
          reader.schema.each_with_index do |field, position|
            key = [name, engine_name, field.name]
            used << key if DIFFERENCES.key?(key)
            assert_same_column field, columns[position], read.fetch("columns")[position], read.fetch("values")[position],
                               DIFFERENCES.fetch(key, {}), engine_name, "#{name}, #{engine_name}, column #{field.name.inspect}"
          end
        end
      end
    end

    assert_empty DIFFERENCES.keys - used, "differences that no fixture has any more"
  end

  def assert_same_file(reader, read, engine_name, name)
    message = "#{name} in #{engine_name}"
    rows = reader.row_groups.sum(&:num_rows)
    versions = { "duckdb" => reader.format_version, "pyarrow" => FORMAT_VERSIONS.fetch(reader.format_version) }
    names = engine_name == "duckdb" ? RENAMED.fetch(name, reader.column_names) : reader.column_names

    assert_equal rows, read.fetch("num_rows"), message
    assert_equal reader.row_groups.size, read.fetch("num_row_groups"), message
    assert_equal reader.row_groups.map(&:num_rows), read.fetch("row_groups").map { |group| group.fetch("num_rows") }, message
    assert_equal reader.created_by, read.fetch("created_by"), message
    assert_equal versions.fetch(engine_name), read.fetch("format_version"), message
    assert_equal names, read.fetch("columns").map { |column| column.fetch("name") }, message
    assert_equal reader.schema.map(&:nullable), read.fetch("columns").map { |column| column.fetch("nullable") }, message
  end

  def assert_same_column(field, values, column, cells, difference, engine_name, message)
    if UNRENDERED.include?(field.type)
      assert_nil column.fetch("kind"), message
      assert_nil cells, message
      return
    end

    type = InteropHelper.type_names(field).fetch(ENGINES.index(engine_name)) unless field.type == :interval

    assert_equal difference.fetch(:type, type), column.fetch("type"), message
    return assert_approximates(values, cells, message) if difference[:values] == :approximate

    expected = differing(difference, values, field, column)
    # assert_nil for the :unread column would only say that cells exist.
    assert_equal expected, cells, message unless expected.nil?
  end

  # --- the README's literals --------------------------------------------

  def test_primitives_as_the_readme_lists_them
    types = {
      "bool" => %w[BOOLEAN bool], "i8" => %w[TINYINT int8], "i16" => %w[SMALLINT int16], "i32" => %w[INTEGER int32],
      "i64" => %w[BIGINT int64], "u8" => %w[UTINYINT uint8], "u16" => %w[USMALLINT uint16], "u32" => %w[UINTEGER uint32],
      "u64" => %w[UBIGINT uint64], "f16" => %w[FLOAT halffloat], "f32" => %w[FLOAT float], "f64" => %w[DOUBLE double],
      "str" => %w[VARCHAR string], "bin" => %w[BLOB binary], "fsb4" => ["BLOB", "fixed_size_binary[4]"],
      "req_i32" => %w[INTEGER int32], "req_str" => %w[VARCHAR string]
    }
    values = {
      "bool" => [true, false, nil, true, false, false, true, nil],
      "i8" => [-128, 127, nil, 0, -1, 1, 42, -42],
      "i64" => [-9_223_372_036_854_775_808, 9_223_372_036_854_775_807, nil, 0, 4_611_686_018_427_387_903,
                4_611_686_018_427_387_904, -4_611_686_018_427_387_904, -4_611_686_018_427_387_905],
      "u32" => [0, 4_294_967_295, nil, 1, 2_147_483_647, 2_147_483_648, 3_000_000_000, 7],
      "u64" => [0, 18_446_744_073_709_551_615, nil, 1, 4_611_686_018_427_387_903, 4_611_686_018_427_387_904,
                9_223_372_036_854_775_808, 7],
      # 1.5, 65504.0, null, NaN, -0.0, Infinity, -Infinity and the half
      # nearest to 0.1, which is 0x1.998p-4.
      "f16" => ["3ff8000000000000", "40effc0000000000", nil, NAN, "8000000000000000", "7ff0000000000000",
                "fff0000000000000", "3fb9980000000000"],
      # 0.1f32 is 0x1.99999ap-4, the largest float32 0x1.fffffep+127 and
      # the smallest subnormal 2**-149.
      "f32" => ["3fb99999a0000000", "47efffffe0000000", nil, NAN, "8000000000000000", "7ff0000000000000",
                "fff0000000000000", "36a0000000000000"],
      "f64" => ["3fb999999999999a", "7fefffffffffffff", nil, NAN, "8000000000000000", "7ff0000000000000",
                "fff0000000000000", "0000000000000001"],
      "str" => ["", "héllo 🦀", nil, "a\u0000b", "日本語", "plain ascii", "  padded  ", "line\nbreak"],
      "bin" => ["", "ff00fe", nil, "78", "c328", "00010203", "706c61696e206173636969", "e697a5"],
      "fsb4" => ["61626364", "00ff0102", nil, "7778797a", "00000000", "ffffffff", "31323334", "deadbeef"],
      "req_i32" => [1, -2, 3, -4, 5, -6, 7, -8],
      "req_str" => %w[a b c d e f g h]
    }
    ENGINES.each_with_index do |engine_name, position|
      read = engine("gen/primitives.parquet", engine_name)

      assert_equal types.transform_values { |names| names[position] }, InteropHelper.types(read), engine_name
      assert_equal types.to_h { |name, _| [name, !name.start_with?("req_")] }, InteropHelper.nullability(read), engine_name
      assert_equal values, InteropHelper.values(read).slice(*values.keys), engine_name
    end
  end

  def test_decimals_of_every_storage_as_the_readme_lists_them
    values = {
      "d_i32" => ["123.45", "-9999999.99", nil, "0.00", "0.01", "-0.01"],
      "d_i64" => ["99999999999999.9999", "-99999999999999.9999", nil, "0.0000", "1.0000", "-0.0001"],
      "d_flba" => ["9999999999999999999999999999.9999999999", "-9999999999999999999999999999.9999999999", nil,
                   "0.0000000000", "0.0000000001", "-1234567890.1234567890"],
      "d_bytes" => ["123.45", "-99999999.99", nil, "0.00", "0.01", "-0.01"],
      "d_scale0" => ["42", "-7", nil, "0", "99999", "-99999"]
    }
    nines = "9" * 38
    zeros = "0" * 38
    d256 = ["#{nines}.#{nines}", "-#{nines}.#{nines}", nil, "0.#{zeros}", "0.#{"0" * 37}1", "1.#{zeros}"]
    duckdb = engine("gen/decimals.parquet", "duckdb")
    pyarrow = engine("gen/decimals.parquet", "pyarrow")

    assert_equal({ "d_i32" => "DECIMAL(9,2)", "d_i64" => "DECIMAL(18,4)", "d_flba" => "DECIMAL(38,10)",
                   "d_bytes" => "DECIMAL(10,2)", "d_scale0" => "DECIMAL(5,0)", "d256" => "DOUBLE" },
                 InteropHelper.types(duckdb))
    assert_equal({ "d_i32" => "decimal128(9, 2)", "d_i64" => "decimal128(18, 4)", "d_flba" => "decimal128(38, 10)",
                   "d_bytes" => "decimal128(10, 2)", "d_scale0" => "decimal128(5, 0)", "d256" => "decimal256(76, 38)" },
                 InteropHelper.types(pyarrow))
    assert_equal values, InteropHelper.values(duckdb).except("d256")
    assert_equal values.merge("d256" => d256), InteropHelper.values(pyarrow)
    # The storage that each engine reports for the chunks, in column order.
    storage = %w[INT32 INT64 FIXED_LEN_BYTE_ARRAY BYTE_ARRAY INT32 FIXED_LEN_BYTE_ARRAY]
    [duckdb, pyarrow].each do |read|
      assert_equal storage, read.fetch("row_groups")[0].fetch("columns").map { |chunk| chunk.fetch("physical_type") }
    end
  end

  # Rows: the epoch, 2023-11-14 22:13:20.123456789, null, one unit before
  # the epoch, 1900-01-01, the latest value and the earliest.
  def test_dates_times_and_timestamps_as_the_readme_lists_them
    milliseconds = [0, 1_700_000_000_123, nil, -1, -2_208_988_800_000, 253_402_300_799_999, -62_135_596_800_000]
    microseconds = [0, 1_700_000_000_123_456, nil, -1, -2_208_988_800_000_000, 253_402_300_799_999_999,
                    -62_135_596_800_000_000]
    nanoseconds = [0, 1_700_000_000_123_456_789, nil, -1, -2_208_988_800_000_000_000, 9_223_372_036_854_775_807,
                   -9_223_372_036_854_775_808]
    of_day = {
      "time_ms" => [0, 45_296_789, nil, 1, 3_600_000, 86_399_999, 1000],
      "time_us" => [0, 45_296_789_012, nil, 1, 3_600_000_000, 86_399_999_999, 1_000_000],
      "time_ns" => [0, 45_296_789_012_345, nil, 1, 3_600_000_000_000, 86_399_999_999_999, 1_000_000_000]
    }
    # 2024-02-29, 1969-12-31, 1900-01-01, 9999-12-31 and 0001-01-01.
    days = [0, 19_782, nil, -1, -25_567, 2_932_896, -719_162]
    thousandfold = ->(counts) { counts.map { |count| count && (count * 1000) } }
    # In DuckDB the latest nanosecond is infinity, see DIFFERENCES.
    finite = nanoseconds.dup.tap { |counts| counts[5] = "infinity" }

    duckdb = engine("gen/temporal.parquet", "duckdb")
    pyarrow = engine("gen/temporal.parquet", "pyarrow")

    assert_equal({ "date" => "DATE", "time_ms" => "TIME", "time_us" => "TIME", "time_ns" => "TIME_NS",
                   "ts_ms" => "TIMESTAMP", "ts_us" => "TIMESTAMP", "ts_ns" => "TIMESTAMP_NS",
                   "ts_ms_utc" => "TIMESTAMP WITH TIME ZONE", "ts_us_utc" => "TIMESTAMP WITH TIME ZONE",
                   "ts_ns_utc" => "TIMESTAMPTZ_NS" }, InteropHelper.types(duckdb))
    assert_equal({ "date" => "date32[day]", "time_ms" => "time32[ms]", "time_us" => "time64[us]",
                   "time_ns" => "time64[ns]", "ts_ms" => "timestamp[ms]", "ts_us" => "timestamp[us]",
                   "ts_ns" => "timestamp[ns]", "ts_ms_utc" => "timestamp[ms, tz=UTC]",
                   "ts_us_utc" => "timestamp[us, tz=UTC]", "ts_ns_utc" => "timestamp[ns, tz=UTC]" },
                 InteropHelper.types(pyarrow))
    # DuckDB reads milliseconds as microseconds, of a day and of a moment.
    assert_equal({ "time_ms" => "us", "time_us" => "us", "time_ns" => "ns", "ts_ms" => "us", "ts_us" => "us",
                   "ts_ns" => "ns", "ts_ms_utc" => "us", "ts_us_utc" => "us", "ts_ns_utc" => "ns" },
                 InteropHelper.described(duckdb).transform_values { |column| column["unit"] }.compact)
    assert_equal({ "time_ms" => "ms", "time_us" => "us", "time_ns" => "ns", "ts_ms" => "ms", "ts_us" => "us",
                   "ts_ns" => "ns", "ts_ms_utc" => "ms", "ts_us_utc" => "us", "ts_ns_utc" => "ns" },
                 InteropHelper.described(pyarrow).transform_values { |column| column["unit"] }.compact)

    # A column with a zone and one without hold the same integers: the
    # session of DuckDB is in Asia/Taipei and moves neither.
    assert_equal({ "date" => days, **of_day.merge("time_ms" => thousandfold.call(of_day["time_ms"])),
                   "ts_ms" => thousandfold.call(milliseconds), "ts_us" => microseconds, "ts_ns" => finite,
                   "ts_ms_utc" => thousandfold.call(milliseconds), "ts_us_utc" => microseconds, "ts_ns_utc" => finite },
                 InteropHelper.values(duckdb))
    assert_equal({ "date" => days, **of_day, "ts_ms" => milliseconds, "ts_us" => microseconds, "ts_ns" => nanoseconds,
                   "ts_ms_utc" => milliseconds, "ts_us_utc" => microseconds, "ts_ns_utc" => nanoseconds },
                 InteropHelper.values(pyarrow))
  end

  def test_uuids_as_the_readme_lists_them
    values = {
      "id" => %w[00010203-0405-0607-0809-0a0b0c0d0e0f 550e8400-e29b-41d4-a716-446655440000
                 ffffffff-ffff-ffff-ffff-ffffffffffff 00000000-0000-0000-0000-000000000000],
      "maybe" => ["123e4567-e89b-12d3-a456-426614174000", nil, "00010203-0405-0607-0809-0a0b0c0d0e0f", nil],
      "raw16" => ["000102030405060708090a0b0c0d0e0f", "550e8400e29b41d4a716446655440000", "ff" * 16, "00" * 16]
    }
    types = { "id" => ["UUID", "extension<arrow.uuid>"], "maybe" => ["UUID", "extension<arrow.uuid>"],
              "raw16" => ["BLOB", "fixed_size_binary[16]"] }
    ENGINES.each_with_index do |engine_name, position|
      read = engine("gen/uuid.parquet", engine_name)

      assert_equal types.transform_values { |names| names[position] }, InteropHelper.types(read), engine_name
      assert_equal({ "id" => false, "maybe" => true, "raw16" => false }, InteropHelper.nullability(read), engine_name)
      assert_equal values, InteropHelper.values(read), engine_name
    end
  end

  # --- closed forms: row groups, dictionaries, pages, codecs -------------

  # Row +row+ of rg8.parquet, as the README defines it.
  def rg8_row(row)
    { "id" => row,
      "n" => row % 7 == 3 ? nil : (row * 3) - 1000,
      "x" => row % 11 == 5 ? nil : row * 0.25,
      "s" => row % 5 == 4 ? nil : "row-#{row}",
      "g" => "g#{row / 125}",
      "d" => (row % 13).zero? ? nil : row,
      "sparse" => (row / 125).odd? ? row : nil,
      "flag" => row.even? }
  end

  # The columns of rg8.parquet for +rows+, as read.py renders them: `d` is
  # 1970-01-01 plus the row, so its day number is the row, and `x` is a
  # double.
  def rg8_columns(rows)
    rows.map { |row| rg8_row(row) }.each_with_object(Hash.new { |columns, name| columns[name] = [] }) do |cells, columns|
      cells.each { |name, cell| columns[name] << (name == "x" && cell ? InteropHelper.float_hex(cell) : cell) }
    end
  end

  def test_eight_row_groups_read_in_file_order
    expected = rg8_columns(0...1000)
    ENGINES.each do |engine_name|
      read = engine("gen/rg8.parquet", engine_name)

      assert_equal expected, InteropHelper.values(read), engine_name
      assert_equal [125] * 8, read.fetch("row_groups").map { |group| group.fetch("num_rows") }, engine_name
    end
  end

  def test_dictionary_encoded_plain_and_fallback_strings
    expected = {
      "cat" => Array.new(600) { |row| row % 10 == 9 ? nil : CATS[row % 5] },
      "code" => Array.new(600) { |row| format("code-%02d", row % 50) },
      "fallback" => Array.new(600) { |row| format("value-%04d", row) },
      "plain" => Array.new(600) { |row| "p#{row}" }
    }
    ENGINES.each do |engine_name|
      read = engine("gen/dict.parquet", engine_name)

      assert_equal expected, InteropHelper.values(read), engine_name
      # Row group 0, as the README's table of leaves has it.
      assert_equal [%w[PLAIN RLE RLE_DICTIONARY], %w[PLAIN RLE_DICTIONARY], %w[PLAIN RLE RLE_DICTIONARY], %w[PLAIN RLE]],
                   read.fetch("row_groups")[0].fetch("columns").map { |chunk| chunk.fetch("encodings").sort }, engine_name
    end
  end

  def test_data_page_v2_with_delta_encodings
    expected = {
      "id" => (0...23).to_a,
      "s" => Array.new(23) { |row| (row % 3).zero? ? nil : "s#{row}" },
      "cat" => Array.new(23) { |row| CATS[row % 5] },
      "flag" => Array.new(23) { |row| row % 7 == 6 ? nil : row.even? },
      # A list: read.py renders none.
      "tags" => nil
    }
    ENGINES.each do |engine_name|
      read = engine("gen/v2_zstd.parquet", engine_name)
      chunks = read.fetch("row_groups")[0].fetch("columns")

      assert_equal expected, InteropHelper.values(read), engine_name
      assert_equal [["DELTA_BINARY_PACKED"], %w[DELTA_BYTE_ARRAY RLE], %w[PLAIN RLE_DICTIONARY], ["RLE"]],
                   chunks.first(4).map { |chunk| chunk.fetch("encodings").sort }, engine_name
      assert_equal ["ZSTD"] * 5, chunks.map { |chunk| chunk.fetch("compression") }, engine_name
    end
  end

  def test_every_codec
    codecs = %w[uncompressed snappy gzip brotli lz4 lz4_raw zstd]
    expected = codecs.to_h { |codec| [codec, Array.new(100) { |row| format("%s-%03d", codec, row) }] }
    # pyarrow's names are Arrow's: LZ4 is what Parquet calls LZ4_RAW, and
    # it has no name for the Hadoop framing that Parquet calls LZ4. It
    # reads both.
    names = {
      "duckdb" => %w[UNCOMPRESSED SNAPPY GZIP BROTLI LZ4 LZ4_RAW ZSTD],
      "pyarrow" => %w[UNCOMPRESSED SNAPPY GZIP BROTLI UNKNOWN LZ4 ZSTD]
    }
    ENGINES.each do |engine_name|
      read = engine("gen/codecs.parquet", engine_name)

      assert_equal expected, InteropHelper.values(read), engine_name
      assert_equal names.fetch(engine_name), read.fetch("row_groups")[0].fetch("columns").map { |chunk| chunk.fetch("compression") },
                   engine_name
    end
    Parket.open(fixture("gen", "codecs.parquet")) do |reader|
      assert_equal codecs.map(&:to_sym), reader.row_groups[0].columns.map(&:compression)
    end
  end

  def test_column_names_that_need_quoting
    names = ["plain", "with space", "dot.ted", "a.b.c", "中文欄位", "été", "🦀 crab", "CamelCase", "1digit", "kebab-case",
             "it's", "semi;colon"]
    ENGINES.each do |engine_name|
      read = engine("gen/names.parquet", engine_name)

      assert_equal names, InteropHelper.types(read).keys, engine_name
      assert_equal([3], InteropHelper.values(read).values.map(&:size).uniq, engine_name)
    end
  end

  # --- key-value metadata -------------------------------------------------

  def test_key_value_metadata
    pairs = { "purpose" => "row-group pushdown tests", "empty" => "", "unicode κλειδί" => "値 ✓" }
    ENGINES.each do |engine_name|
      # A key without a value is "" to both engines. parket tells it from
      # an empty value and returns nil.
      assert_equal pairs.merge("no_value" => ""), engine("gen/rg8.parquet", engine_name).fetch("metadata"), engine_name
      assert_equal({}, engine("gen/primitives.parquet", engine_name).fetch("metadata"), engine_name)
      # The schema that pyarrow embeds is a pair like any other, to every
      # reader: a file of parket's has to be seen not to have it.
      assert_equal ["ARROW:schema"], engine("pyarrow/large_string.parquet", engine_name).fetch("metadata").keys, engine_name
    end
    Parket.open(fixture("gen", "rg8.parquet")) do |reader|
      assert_equal pairs.merge("no_value" => nil), reader.metadata
    end
  end

  # --- statistics -----------------------------------------------------------

  # The smallest and largest cell of each row group of rg8.parquet and
  # its nulls, from the closed form.
  def rg8_statistics(group, name)
    cells = (125 * group...125 * (group + 1)).map { |row| rg8_row(row).fetch(name) }
    present = cells.compact
    bounds = name == "flag" ? [present.include?(false) ? false : true, present.include?(true)] : present.minmax
    [*(present.empty? ? [nil, nil] : bounds), cells.count(nil)]
  end

  def test_row_group_statistics_in_pyarrow
    read = engine("gen/rg8.parquet", "pyarrow")

    read.fetch("row_groups").each_with_index do |group, index|
      found = group.fetch("columns").to_h { |chunk| [chunk.fetch("path"), chunk.values_at("min", "max", "null_count")] }
      expected = %w[id n s g d sparse flag].to_h { |name| [name, rg8_statistics(index, name)] }
      # pyarrow reports no minimum or maximum for a FLOAT or DOUBLE chunk
      # of these files, only its nulls. arrow-rs 60 declares the order of
      # such a column as IEEE_754_TOTAL_ORDER in the footer, an order
      # that pyarrow 26 does not know, and it drops statistics whose
      # order it does not know. DuckDB reads them, below.
      expected["x"] = [nil, nil, rg8_statistics(index, "x").last]

      assert_equal expected, found, "row group #{index}"
    end
  end

  def test_row_group_statistics_in_duckdb
    read = engine("gen/rg8.parquet", "duckdb")
    chunks = read.fetch("row_groups")[1].fetch("columns").to_h { |chunk| [chunk.fetch("path"), chunk] }
    texts = chunks.transform_values { |chunk| chunk.values_at("min_text", "max_text") }

    # Rows 125...250, as DuckDB prints them.
    assert_equal({ "id" => %w[125 249], "n" => %w[-625 -253], "x" => %w[31.25 62.25], "s" => %w[row-125 row-248],
                   "g" => %w[g1 g1], "d" => %w[1970-05-06 1970-09-07], "sparse" => %w[125 249], "flag" => %w[false true] },
                 texts)
    read.fetch("row_groups").each_with_index do |group, index|
      nulls = group.fetch("columns").to_h { |chunk| [chunk.fetch("path"), chunk.fetch("null_count")] }

      assert_equal(%w[id n x s g d sparse flag].to_h { |name| [name, rg8_statistics(index, name).last] }, nulls,
                   "row group #{index}")
    end
    # A chunk of nothing but nulls has no bounds.
    empty = read.fetch("row_groups")[0].fetch("columns").find { |chunk| chunk.fetch("path") == "sparse" }

    assert_equal [nil, nil, 125], empty.values_at("min_text", "max_text", "null_count")
  end

  # Whether a column is one whose chunks pyarrow reports no bounds for,
  # see test_row_group_statistics_in_pyarrow.
  def total_order?(field)
    %i[float16 float32 float64].include?(field.type)
  end

  # For the files arrow-rs wrote, which is what parket's writer is built
  # on: what pyarrow and DuckDB report for each chunk of a top-level
  # column is what Reader#row_groups reports.
  def test_statistics_and_chunks_agree_with_parket_on_the_generated_fixtures
    FIXTURES.map { |path| relative(path) }.grep(%r{\Agen/}).each do |name|
      Parket.open(fixture(name)) do |reader|
        flat = reader.schema.each_with_index.reject { |field, _| UNRENDERED.include?(field.type) || field.type == :interval }
        next unless flat.size == reader.schema.size

        ENGINES.each do |engine_name|
          next if UNREADABLE.key?([name, engine_name])

          read = engine(name, engine_name)
          reader.row_groups.zip(read.fetch("row_groups")).each do |group, theirs|
            flat.each do |field, position|
              assert_same_chunk group.columns[position], theirs.fetch("columns")[position], field,
                                read.fetch("columns")[position], engine_name,
                                "#{name}, #{engine_name}, row group #{group.index}, column #{field.name.inspect}",
                                differs: DIFFERENCES.key?([name, engine_name, field.name])
            end
          end
        end
      end
    end
  end

  def assert_same_chunk(chunk, theirs, field, column, engine_name, message, differs: false)
    assert_equal chunk.path, theirs.fetch("path"), message
    assert_equal chunk.physical_type.to_s.upcase, theirs.fetch("physical_type"), message
    assert_equal chunk.num_values, theirs.fetch("num_values"), message
    assert_equal chunk.encodings.map { |encoding| encoding.to_s.upcase }.sort, theirs.fetch("encodings").sort, message
    statistics = chunk.statistics
    if statistics.nil?
      # Written without statistics: no engine has a figure of any kind.
      figures = theirs.slice("null_count", "distinct_count", "min", "max", "min_text", "max_text", "min_exact", "max_exact")

      return assert_empty figures.compact, message
    end

    assert_equal [statistics.null_count, statistics.distinct_count], theirs.values_at("null_count", "distinct_count"), message
    if engine_name == "duckdb"
      assert_equal [statistics.min_exact, statistics.max_exact], theirs.values_at("min_exact", "max_exact"), message
      # The bounds, as values of the column: read.py has them from the
      # text DuckDB prints. Not for a column that DuckDB reads as another
      # type, or has an infinity in. And of a FLOAT or DOUBLE chunk it
      # prints the bounds that are numbers, and nothing for an infinity.
      return if differs

      expected = if total_order?(field)
                   [statistics.min, statistics.max].map { |bound| InteropHelper.float_hex(bound) unless bound.nil? || bound.infinite? }
                 else
                   InteropHelper.expected([statistics.min, statistics.max], field, column)
                 end

      assert_equal expected, theirs.values_at("min", "max"), message
    elsif total_order?(field)
      assert_equal [nil, nil], theirs.values_at("min", "max"), message
    else
      assert_equal InteropHelper.expected([statistics.min, statistics.max], field, column), theirs.values_at("min", "max"),
                   message
    end
  end

  # --- pruning ----------------------------------------------------------------

  # rg8.parquet has eight row groups of 125 rows, and `id` is the row.
  def test_duckdb_reports_the_row_groups_a_predicate_reads
    matching = ->(&predicate) { (0...1000).count { |row| predicate.call(rg8_row(row)) } }
    expected = {
      # The statistics decide every row group here: one matches whole and
      # seven not at all. A count(*) would be answered without a scan.
      "id < 125" => [1, 125, "TABLE_SCAN"],
      "id BETWEEN 100 AND 130" => [2, 31, "TABLE_SCAN"],
      "id >= 0" => [8, 1000, "TABLE_SCAN"],
      # Outside the file's range: planned as an empty result, no scan.
      "id > 5000" => [0, 0, "EMPTY_RESULT"],
      # A scan that the statistics of each row group then rule out.
      "id < 125 AND n > 0" => [0, 0, "TABLE_SCAN"],
      "g = 'g3'" => [1, 125, "TABLE_SCAN"],
      # Row 730 is 1972-01-01, in row group 5.
      "d >= DATE '1972-01-01'" => [3, matching.call { |row| row["d"] && row["d"] >= 730 }, "TABLE_SCAN"],
      "x < 1.0" => [1, matching.call { |row| row["x"] && row["x"] < 1.0 }, "TABLE_SCAN"],
      "sparse IS NOT NULL" => [4, 500, "TABLE_SCAN"],
      # No statistics can rule out a row group for these.
      "flag" => [8, 500, "TABLE_SCAN"],
      "id % 2 = 0" => [8, 500, "TABLE_SCAN"]
    }
    read, = interop_read({ path: fixture("gen", "rg8.parquet"), limit: 0, where: expected.keys })
    found = read.fetch("duckdb").fetch("prune")

    assert_equal expected.keys, found.map { |prune| prune.fetch("where") }
    assert_equal([8], found.map { |prune| prune.fetch("row_groups_total") }.uniq)
    assert_equal expected.values, found.map { |prune| prune.values_at("row_groups_scanned", "rows_matched", "plan") }
    # Rows 730...1000 without the twenty multiples of 13 among them.
    assert_equal 250, expected.fetch("d >= DATE '1972-01-01'")[1]
    assert_equal 4, expected.fetch("x < 1.0")[1]
    refute read.fetch("pyarrow").key?("prune")
  end

  # --- limiting the output ---------------------------------------------------

  def test_columns_offset_and_limit
    path = fixture("gen", "rg8.parquet")
    some, none, past, all = interop_read({ path:, columns: %w[s id], offset: 124, limit: 3 },
                                         { path:, columns: ["flag"], limit: 0 },
                                         { path:, columns: ["id"], offset: 998, limit: 10 },
                                         { path:, columns: ["g"], offset: 990 })
    ENGINES.each do |engine_name|
      # File order, whatever the order they were asked for in, and across
      # the end of row group 0.
      assert_equal({ "id" => [124, 125, 126], "s" => [nil, "row-125", "row-126"] },
                   InteropHelper.values(some.fetch(engine_name)), engine_name)
      assert_equal [%w[id s]] * 8,
                   some.fetch(engine_name).fetch("row_groups").map { |group| group.fetch("columns").map { |chunk| chunk.fetch("path") } },
                   engine_name
      assert_equal 1000, some.fetch(engine_name).fetch("num_rows"), engine_name
      assert_equal({ "flag" => [] }, InteropHelper.values(none.fetch(engine_name)), engine_name)
      assert_equal({ "id" => [998, 999] }, InteropHelper.values(past.fetch(engine_name)), engine_name)
      assert_equal({ "g" => ["g7"] * 10 }, InteropHelper.values(all.fetch(engine_name)), engine_name)
    end
  end

  def test_a_column_the_file_does_not_have
    read, = interop_read({ path: fixture("gen", "rg8.parquet"), columns: %w[id nope] })

    ENGINES.each do |engine_name|
      assert_match(/\AValueError: no column 'nope' in /, read.fetch(engine_name).fetch("error"), engine_name)
      error = assert_raises(InteropHelper::Failed) { InteropHelper.types(read.fetch(engine_name)) }

      assert_match(/no column 'nope'/, error.message)
    end
  end

  # --- files that cannot be read, and requests that make no sense ----------------

  def test_one_unreadable_file_does_not_stop_the_others
    Dir.mktmpdir("parket-interop") do |directory|
      garbage = File.join(directory, "garbage.parquet")
      File.binwrite(garbage, "PAR1 this is no Parquet file PAR1")
      missing = File.join(directory, "missing.parquet")
      # A prefix of a real file: what a writer that was killed leaves.
      cut = File.join(directory, "cut.parquet")
      File.binwrite(cut, File.binread(fixture("gen", "uuid.parquet"), 600))

      broken, absent, short, good = interop_read(garbage, missing, cut, fixture("gen", "uuid.parquet"))

      [broken, absent, short].each do |read|
        ENGINES.each { |engine_name| assert_equal ["error"], read.fetch(engine_name).keys, "#{read.fetch("path")}, #{engine_name}" }
      end
      assert_match(/No files found/, absent.fetch("duckdb").fetch("error"))
      assert_match(/\AFileNotFoundError: /, absent.fetch("pyarrow").fetch("error"))
      assert_match(/No magic bytes found at end of file/, short.fetch("duckdb").fetch("error"))
      assert_match(/Parquet magic bytes not found in footer/, short.fetch("pyarrow").fetch("error"))
      ENGINES.each { |engine_name| assert_equal 4, good.fetch(engine_name).fetch("num_rows"), engine_name }
    end
  end

  def test_a_request_that_makes_no_sense_fails
    path = fixture("gen", "uuid.parquet")
    interop_read(path) # skips here without uv, instead of failing below

    error = assert_raises(InteropHelper::Failed) { InteropHelper.read({ path:, offset: -1 }) }

    assert_match(/read\.py: offset is a count of rows, got -1/, error.message)
    assert_raises(ArgumentError) { InteropHelper.read({ path:, rows: 3 }) }
    assert_raises(ArgumentError) { InteropHelper.read({ columns: ["id"] }) }
    assert_raises(ArgumentError) { InteropHelper.read(42) }
  end

  # A file under a directory named `key=value` is that file and no more:
  # DuckDB would make a column of the name of the directory. Read as a
  # dataset, the directory is one table, with that column. What a
  # dataset of several files is, with its predicates, is in
  # test/write_acceptance_test.rb.
  def test_a_file_in_a_hive_directory_and_the_directory_as_a_dataset
    Dir.mktmpdir("parket-interop") do |directory|
      FileUtils.mkdir_p(File.join(directory, "year=2026"))
      path = File.join(directory, "year=2026", "part0.parquet")
      FileUtils.cp(fixture("gen", "rg8.parquet"), path)
      document = interop_document(path, fixture("gen", "rg8.parquet"), datasets: [{ path: directory, where: ["year = 2026", "year = 2025"] }])
      inside, outside = document.fetch("files")
      dataset, = document.fetch("datasets")

      ENGINES.each do |engine_name|
        assert_equal outside.fetch(engine_name), inside.fetch(engine_name), engine_name
        found = dataset.fetch(engine_name)
        columns = outside.fetch(engine_name).fetch("columns").map { |column| column.fetch("name") }

        assert_equal columns + ["year"], found.fetch("columns").map { |column| column.fetch("name") }, engine_name
        assert_equal ([false] * columns.size) + [true], found.fetch("columns").map { |column| column.fetch("partition") }, engine_name
        assert_equal outside.fetch(engine_name).fetch("values"), found.fetch("values")[0...-1], engine_name
        assert_equal [2026], found.fetch("values").last.uniq, engine_name
        assert_equal [{ "path" => "year=2026/part0.parquet", "num_rows" => outside.fetch(engine_name).fetch("num_rows"),
                        "num_row_groups" => outside.fetch(engine_name).fetch("num_row_groups") }], found.fetch("files"), engine_name
      end
      matched, ruled_out = dataset.fetch("duckdb").fetch("prune")
      rows = outside.fetch("duckdb").fetch("num_rows")

      assert_equal [1, 1, rows, { "year=2026/part0.parquet" => (0...rows).to_a }],
                   matched.values_at("files_read", "files_total", "rows_matched", "row_numbers")
      assert_equal [0, 1, 0, {}], ruled_out.values_at("files_read", "files_total", "rows_matched", "row_numbers")
      # A dataset is a directory, and takes no offset.
      error = assert_raises(InteropHelper::Failed) { InteropHelper.document(datasets: [path]) }

      assert_match(/read\.py: a dataset is a directory, and .+ is none/, error.message)
      assert_raises(ArgumentError) { InteropHelper.document(datasets: [{ path: directory, offset: 1 }]) }
    end
  end

  # --- the session and the pins ---------------------------------------------------

  def test_the_engines_are_the_pinned_ones_in_a_session_away_from_utc
    path = fixture("gen", "temporal.parquet")
    interop_read # skips here without uv
    document = InteropHelper.document(path)
    taipei = document.fetch("files").first

    assert_equal({ "duckdb" => "2.0.1", "pyarrow" => InteropHelper::PYARROW_VERSION }, document.fetch("versions").except("python"))
    assert_match(/\A3\.12\.\d+\z/, document.fetch("versions").fetch("python"))
    assert_equal "Asia/Taipei", document.fetch("time_zone")

    # Another zone moves no value: every one is an integer of the file.
    utc, = interop_read(path, time_zone: "UTC")
    newfoundland, = interop_read(path, time_zone: "America/St_Johns")

    assert_equal taipei, utc
    assert_equal taipei, newfoundland
  end

  def test_pathname_and_many_requests_for_one_file
    path = Pathname(fixture("gen", "uuid.parquet"))
    first, second = interop_read(path, { path:, columns: ["maybe"] })

    assert_equal [path.to_s, path.to_s], [first, second].map { |read| read.fetch("path") }
    assert_equal %w[id maybe raw16], InteropHelper.types(first.fetch("pyarrow")).keys
    assert_equal ["maybe"], InteropHelper.types(second.fetch("pyarrow")).keys
  end
end

# The parts of test/interop_helper.rb that run without uv: what a test does
# when the engines are not there, and the renderings that the expectations
# of the interop tests are computed with. These run everywhere.
class InteropHelperTest < Minitest::Test
  include InteropHelper

  Field = Parket::Field

  def field(type, **attributes)
    Field.new(name: "c", type:, nullable: true, physical_type: nil, precision: nil, scale: nil, unit: nil, utc: nil,
              length: nil, children: [].freeze, **attributes)
  end

  # Runs the block with +path+ as the PATH and PARKET_INTEROP set to
  # +interop+, and without what an earlier call remembered.
  def with_environment(path, interop)
    before = ENV.to_h.slice("PATH", "PARKET_INTEROP")
    remembered = InteropHelper.instance_variable_get(:@unavailable)
    InteropHelper.instance_variable_set(:@unavailable, nil)
    ENV["PATH"] = path
    ENV["PARKET_INTEROP"] = interop
    yield
  ensure
    ENV["PATH"] = before["PATH"]
    ENV["PARKET_INTEROP"] = before["PARKET_INTEROP"]
    InteropHelper.instance_variable_set(:@unavailable, remembered)
  end

  def test_without_uv_a_test_skips_and_says_how_to_make_that_a_failure
    Dir.mktmpdir("parket-interop") do |empty|
      with_environment(empty, nil) do
        assert_nil InteropHelper.uv
        refute_predicate InteropHelper, :required?
        skipped = assert_raises(Minitest::Skip) { interop_read(fixture("gen", "uuid.parquet")) }

        assert_equal "uv is not on the PATH: DuckDB and pyarrow run under uv (https://docs.astral.sh/uv/); " \
                     "set PARKET_INTEROP=require to fail instead of skipping", skipped.message
        assert_raises(InteropHelper::Unavailable) { InteropHelper.read(fixture("gen", "uuid.parquet")) }
      end
    end
  end

  def test_without_uv_a_test_fails_if_interop_is_required
    Dir.mktmpdir("parket-interop") do |empty|
      with_environment(empty, "require") do
        assert_predicate InteropHelper, :required?
        failed = assert_raises(Minitest::Assertion) { interop_read(fixture("gen", "uuid.parquet")) }

        # A skip is an assertion too, and must not be what was raised.
        refute_kind_of Minitest::Skip, failed
        assert_equal "uv is not on the PATH: DuckDB and pyarrow run under uv (https://docs.astral.sh/uv/), " \
                     "and PARKET_INTEROP=require says they have to", failed.message
      end
    end
  end

  def test_a_uv_that_cannot_start_python_is_a_skip_and_a_failing_reader_is_not
    Dir.mktmpdir("parket-interop") do |directory|
      uv = File.join(directory, "uv")
      # Stands in for uv: leaves as uv does when it cannot resolve.
      File.write(uv, "#!/bin/sh\necho 'error: no network' >&2\nexit 2\n")
      File.chmod(0o755, uv)
      with_environment(directory, nil) do
        assert_equal uv, InteropHelper.uv
        skipped = assert_raises(Minitest::Skip) { interop_read(fixture("gen", "uuid.parquet")) }

        assert_match(/uv could not start Python 3\.12 with duckdb 2\.0\.1 and pyarrow .*error: no network/m, skipped.message)
      end

      # Stands in for a reader that started and failed: read.py's status.
      File.write(uv, "#!/bin/sh\necho 'Traceback' >&2\nexit 70\n")
      with_environment(directory, nil) do
        failed = assert_raises(InteropHelper::Failed) { interop_read(fixture("gen", "uuid.parquet")) }

        assert_match(/read\.py failed .*Traceback/m, failed.message)
      end

      # And for one that answers with other engines than the pinned ones.
      File.write(uv, "#!/bin/sh\necho '{\"versions\": {\"python\": \"3.12.1\", \"duckdb\": \"2.0.2\", " \
                     "\"pyarrow\": \"#{InteropHelper::PYARROW_VERSION}\"}, \"files\": []}'\n")
      with_environment(directory, nil) do
        failed = assert_raises(InteropHelper::Failed) { interop_read }

        assert_match(/pinned to .*2\.0\.1.* and read\.py ran .*2\.0\.2/, failed.message)
      end
    end
  end

  def test_the_command_pins_both_engines_and_isolates_python
    assert_equal ["/opt/uv", "run", "--no-project", "--python", "3.12", "--with", "duckdb==2.0.1", "--with",
                  "pyarrow==#{InteropHelper::PYARROW_VERSION}", "python", "-I", File.expand_path("interop/read.py", __dir__)],
                 InteropHelper.command("/opt/uv")
    assert_path_exists InteropHelper::SCRIPT
    # One pyarrow for the reader and for the fixtures: the script that
    # writes the pyarrow fixtures names its version in its usage line.
    assert_match(/\A\d+\.\d+\.\d+\z/, InteropHelper::PYARROW_VERSION)
    assert_includes File.read(fixture("pyarrow", "gen.py")), "pyarrow==#{InteropHelper::PYARROW_VERSION}"
  end

  def test_floats_are_rendered_as_their_64_bits
    assert_equal "3fb999999999999a", InteropHelper.float_hex(0.1)
    assert_equal "0000000000000000", InteropHelper.float_hex(0.0)
    assert_equal "8000000000000000", InteropHelper.float_hex(-0.0)
    assert_equal "7ff0000000000000", InteropHelper.float_hex(Float::INFINITY)
    assert_equal "fff0000000000000", InteropHelper.float_hex(-Float::INFINITY)
    assert_equal "7ff8000000000000", InteropHelper.float_hex(Float::NAN)
    assert_equal "7ff8000000000000", InteropHelper.float_hex(-Float::NAN)
    assert_equal "0000000000000001", InteropHelper.float_hex(5e-324)
    assert_raises(TypeError) { InteropHelper.float_hex(1) }
    assert_raises(TypeError) { InteropHelper.float_hex(BigDecimal("0.1")) }

    assert_in_delta(0.1, InteropHelper.float("3fb999999999999a"), 0)
    assert_equal(-Float::INFINITY, 1 / InteropHelper.float("8000000000000000"))
    assert_predicate InteropHelper.float("7ff8000000000000"), :nan?
  end

  def test_decimals_are_rendered_in_plain_notation_at_the_scale
    assert_equal "123.45", InteropHelper.decimal_text(BigDecimal("123.45"), 2)
    assert_equal "-0.01", InteropHelper.decimal_text(BigDecimal("-0.01"), 2)
    assert_equal "0.00", InteropHelper.decimal_text(BigDecimal("0"), 2)
    assert_equal "0.00", InteropHelper.decimal_text(BigDecimal("-0"), 2)
    assert_equal "1.50", InteropHelper.decimal_text(BigDecimal("1.5"), 2)
    assert_equal "1500", InteropHelper.decimal_text(BigDecimal("1.5e3"), 0)
    assert_equal "42", InteropHelper.decimal_text(BigDecimal("42"), 0)
    assert_equal "0.0000000001", InteropHelper.decimal_text(BigDecimal("1e-10"), 10)
    assert_equal "#{"9" * 34}.9999", InteropHelper.decimal_text(BigDecimal("#{"9" * 34}.9999"), 4)
    assert_equal "-7.00", InteropHelper.decimal_text(-7, 2)
    assert_raises(ArgumentError) { InteropHelper.decimal_text(BigDecimal("12.345"), 2) }
    assert_raises(ArgumentError) { InteropHelper.decimal_text(BigDecimal("NaN"), 2) }
    assert_raises(TypeError) { InteropHelper.decimal_text(0.1, 2) }
    assert_raises(TypeError) { InteropHelper.decimal_text("0.1", 2) }
  end

  def test_times_are_counted_in_a_unit_and_never_rounded
    moment = Time.utc(2023, 11, 14, 22, 13, 20, 123_456.789r)

    assert_equal 1_700_000_000_123_456_789, InteropHelper.count(moment, "ns")
    assert_equal 1_700_000_000_123_456, InteropHelper.count(Time.utc(2023, 11, 14, 22, 13, 20, 123_456), "us")
    assert_equal(-1, InteropHelper.count(Time.utc(1969, 12, 31, 23, 59, 59, 999_000), "ms"))
    assert_equal 0, InteropHelper.count(Time.at(0, in: "+08:00"), "s")
    assert_raises(ArgumentError) { InteropHelper.count(moment, "us") }
    assert_raises(TypeError) { InteropHelper.count(Date.new(2023, 11, 14), "us") }

    assert_equal 45_296_789, InteropHelper.rescale(45_296_789_000_000, "ns", "ms")
    assert_equal 1_000_000, InteropHelper.rescale(1, "ms", "ns")
    assert_raises(ArgumentError) { InteropHelper.rescale(1, "ns", "us") }

    assert_equal 0, InteropHelper.days(Date.new(1970, 1, 1))
    assert_equal(-719_162, InteropHelper.days(Date.new(1, 1, 1, Date::GREGORIAN)))
    assert_equal 2_932_896, InteropHelper.days(Date.new(9999, 12, 31))
    assert_raises(TypeError) { InteropHelper.days(Time.utc(1970)) }
  end

  def test_expected_renders_a_column_as_the_engine_describes_it
    assert_equal [1_700_000_000_123_000, nil],
                 InteropHelper.expected([Time.utc(2023, 11, 14, 22, 13, 20, 123_000), nil], field(:timestamp, unit: :ms, utc: true),
                                        { "kind" => "timestamp", "unit" => "us", "type" => "TIMESTAMP WITH TIME ZONE" })
    assert_equal [1_700_000_000_123],
                 InteropHelper.expected([Time.utc(2023, 11, 14, 22, 13, 20, 123_000)], field(:timestamp, unit: :ms, utc: true),
                                        { "kind" => "timestamp", "unit" => "ms", "type" => "timestamp[ms, tz=UTC]" })
    assert_equal [1000], InteropHelper.expected([1_000_000], field(:time, unit: :ms), { "kind" => "time", "unit" => "us" })
    assert_equal ["1.50", nil], InteropHelper.expected([BigDecimal("1.5"), nil], field(:decimal, precision: 9, scale: 2),
                                                       { "kind" => "decimal" })
    assert_equal ["00ff"], InteropHelper.expected(["\x00\xFF".b], field(:binary), { "kind" => "binary" })
    assert_equal [19_782], InteropHelper.expected([Date.new(2024, 2, 29)], field(:date), { "kind" => "date" })
    assert_equal ["3ff8000000000000"], InteropHelper.expected([1.5], field(:float32), { "kind" => "float" })

    # What does not fit is refused, not rounded and not converted.
    error = assert_raises(ArgumentError) do
      InteropHelper.expected([BigDecimal("1")], field(:decimal, precision: 76, scale: 38), { "kind" => "float", "type" => "DOUBLE" })
    end
    assert_equal 'column "c" (decimal(76, 38)) is a decimal to parket and "float" (DOUBLE) to the engine', error.message
    assert_raises(ArgumentError) do
      InteropHelper.expected([Time.utc(1970, 1, 1, 0, 0, 0, 0.001r)], field(:timestamp, unit: :ns, utc: false),
                             { "kind" => "timestamp", "unit" => "us" })
    end
    assert_raises(ArgumentError) { InteropHelper.expected([[1]], field(:list), { "kind" => nil }) }
  end

  def test_the_names_the_engines_have_for_parkets_types
    names = {
      field(:int64) => %w[BIGINT int64],
      field(:uint8) => %w[UTINYINT uint8],
      field(:string) => %w[VARCHAR string],
      field(:fixed_binary, length: 16) => ["BLOB", "fixed_size_binary[16]"],
      field(:uuid, length: 16) => ["UUID", "extension<arrow.uuid>"],
      field(:decimal, precision: 12, scale: 2) => ["DECIMAL(12,2)", "decimal128(12, 2)"],
      field(:decimal, precision: 38, scale: 4) => ["DECIMAL(38,4)", "decimal128(38, 4)"],
      field(:timestamp, unit: :us, utc: true) => ["TIMESTAMP WITH TIME ZONE", "timestamp[us, tz=UTC]"],
      field(:timestamp, unit: :ms, utc: false) => ["TIMESTAMP", "timestamp[ms]"],
      field(:timestamp, unit: :ns, utc: true) => ["TIMESTAMPTZ_NS", "timestamp[ns, tz=UTC]"],
      field(:time, unit: :ms) => ["TIME", "time32[ms]"],
      field(:time, unit: :ns) => ["TIME_NS", "time64[ns]"],
      field(:date) => ["DATE", "date32[day]"]
    }

    names.each { |column, expected| assert_equal expected, InteropHelper.type_names(column), column.to_s }
    assert_raises(ArgumentError) { InteropHelper.type_names(field(:list)) }
  end
end
