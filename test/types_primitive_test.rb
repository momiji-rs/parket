# frozen_string_literal: true

require "test_helper"

# Booleans, integers, floats, strings and binary, read through each_batch
# and each_row in both shapes of each. The expected values are the literals
# of test/fixtures/gen/README.md.
class TypesPrimitiveTest < Minitest::Test
  # primitives.parquet: 8 rows in one row group, a null in row 2 of every
  # OPTIONAL column. Its f16 and fsb4 columns are read here with the rest
  # of the file; what is particular to their types is in types_misc_test.
  EXPECTED = {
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
  COLUMNS = EXPECTED.keys.freeze

  def primitives(&)
    Parket.open(fixture("gen", "primitives.parquet"), &)
  end

  # The file's only batch, as a Hash of column name to values: of every
  # column, unless some are named.
  def columns(names = nil)
    batches = primitives { |f| f.each_batch(columns: names).to_a }
    assert_equal 1, batches.size
    batches.first
  end

  # The file's rows, as Hashes of column name to value.
  def rows(names = nil)
    primitives { |f| f.each_row(columns: names).to_a }
  end

  # Makes Floats comparable with assert_equal: NaN is not == to itself, and
  # 0.0 == -0.0 would let a lost sign through.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Hash then value.transform_values { |element| tagged(element) }
    when Float then value.nan? ? :nan : [value, value.to_s]
    else value
    end
  end

  # --- the whole fixture, both shapes ----------------------------------

  def test_every_column_as_a_hash_of_arrays
    assert_equal tagged(EXPECTED), tagged(columns)
  end

  def test_every_column_as_an_array_of_arrays
    batches = primitives { |f| f.each_batch(as: :array).to_a }

    assert_equal [tagged(EXPECTED.values)], tagged(batches)
  end

  def test_values_do_not_depend_on_the_batch_size
    primitives do |f|
      [1, 3, 7, 8, 9].each do |size|
        batches = f.each_batch(size:).to_a
        joined = COLUMNS.to_h { |name| [name, batches.flat_map { |batch| batch.fetch(name) }] }

        assert_equal tagged(EXPECTED), tagged(joined), "size: #{size}"
      end
    end
  end

  # --- the whole fixture, row by row -----------------------------------

  def test_every_column_as_hash_rows
    read = rows

    assert_equal 8, read.size
    assert_equal [COLUMNS] * 8, read.map(&:keys)
    assert_equal tagged(Array.new(8) { |row| EXPECTED.transform_values { |values| values[row] } }), tagged(read)
  end

  def test_every_column_as_array_rows
    read = primitives { |f| f.each_row(as: :array).to_a }

    assert_equal tagged(EXPECTED.values.transpose), tagged(read)
  end

  def test_the_first_row
    assert_equal({ "bool" => true, "i8" => -128, "i16" => -32_768, "i32" => -2_147_483_648,
                   "i64" => -9_223_372_036_854_775_808, "u8" => 0, "u16" => 0, "u32" => 0, "u64" => 0,
                   "f16" => 1.5, "f32" => 0.10000000149011612, "f64" => 0.1, "str" => "", "bin" => "".b,
                   "fsb4" => "abcd".b, "req_i32" => 1, "req_str" => "a" }, rows[0])
    assert_equal [false, 127, 32_767, 2_147_483_647, 9_223_372_036_854_775_807, 255, 65_535, 4_294_967_295,
                  18_446_744_073_709_551_615, 65_504.0, 3.4028234663852886e+38, 1.7976931348623157e+308, "héllo 🦀",
                  "\xFF\x00\xFE".b, "\x00\xFF\x01\x02".b, -2, "b"], primitives { |f| f.each_row(as: :array).to_a }[1]
  end

  # Row 2 is the null of every OPTIONAL column.
  def test_the_row_of_nulls
    assert_equal({ "bool" => nil, "i8" => nil, "i16" => nil, "i32" => nil, "i64" => nil, "u8" => nil, "u16" => nil,
                   "u32" => nil, "u64" => nil, "f16" => nil, "f32" => nil, "f64" => nil, "str" => nil, "bin" => nil,
                   "fsb4" => nil, "req_i32" => 3, "req_str" => "c" }, rows[2])
    assert_equal [nil] * 15 + [3, "c"], primitives { |f| f.each_row(as: :array).to_a }[2]
  end

  def test_all_four_shapes_hold_the_same_values
    primitives do |f|
      batch = f.each_batch(as: :array).first

      assert_equal 17, batch.size
      assert_equal tagged(batch), tagged(f.each_batch.first.values)
      assert_equal tagged(batch.transpose), tagged(f.each_row(as: :array).to_a)
      assert_equal tagged(batch.transpose), tagged(f.each_row.map(&:values))
    end
  end

  def test_row_cells_have_the_classes_of_batch_cells
    read = rows

    assert_equal [TrueClass, FalseClass, NilClass], read.first(3).map { |row| row["bool"].class }
    %w[i8 i16 i32 i64 u8 u16 u32 u64 req_i32].each do |name|
      assert_equal [Integer], read.filter_map { |row| row[name] }.map(&:class).uniq, name
    end
    %w[f16 f32 f64].each do |name|
      assert_equal [Float], read.filter_map { |row| row[name] }.map(&:class).uniq, name
    end
  end

  def test_row_floats_keep_nan_infinity_and_the_sign_of_zero
    read = rows(%w[f32 f64])

    assert_equal 0.10000000149011612, read[0]["f32"]
    assert_predicate read[3]["f32"], :nan?
    assert_predicate read[3]["f64"], :nan?
    assert_equal ["-0.0", "-0.0"], read[4].values.map(&:to_s)
    assert_equal [Float::INFINITY, Float::INFINITY], read[5].values
    assert_equal [-Float::INFINITY, -Float::INFINITY], read[6].values
    assert_equal [1.401298464324817e-45, 5.0e-324], read[7].values
  end

  def test_row_integers_on_both_sides_of_the_fixnum_range
    read = primitives { |f| f.each_row(as: :array, columns: %w[i64 u64]).to_a }

    assert_equal [[(2**62) - 1, (2**62) - 1], [2**62, 2**62], [-(2**62), 2**63], [-(2**62) - 1, 7]], read.last(4)
    assert_equal [-(2**63), 0], read[0]
    assert_equal [(2**63) - 1, (2**64) - 1], read[1]
  end

  def test_row_strings_are_frozen_utf8_and_row_binary_is_frozen_ascii_8bit
    read = rows(%w[str bin req_str])
    strings = read.flat_map { |row| [row["str"], row["req_str"]] }.compact
    binary = read.filter_map { |row| row["bin"] }

    assert_equal 15, strings.size
    assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
    assert strings.all?(&:valid_encoding?)
    assert strings.all?(&:frozen?)
    assert_equal 7, binary.size
    assert_equal [Encoding::ASCII_8BIT], binary.map(&:encoding).uniq
    assert binary.all?(&:frozen?)
    assert_raises(FrozenError) { read[1]["str"] << "x" }
    assert_raises(FrozenError) { read[1]["bin"] << "x" }
    assert_equal "\xE6\x97\xA5".b, read[7]["bin"]
    refute_equal "日", read[7]["bin"]
  end

  def test_false_is_not_nil_in_a_row
    read = rows(["bool"])

    assert_equal [{ "bool" => true }, { "bool" => false }, { "bool" => nil }, { "bool" => true },
                  { "bool" => false }, { "bool" => false }, { "bool" => true }, { "bool" => nil }], read
    assert_equal false, read[1]["bool"]
    assert_nil read[2]["bool"]
  end

  # --- booleans --------------------------------------------------------

  def test_booleans
    assert_equal [true, false, nil, true, false, false, true, nil], columns(["bool"])["bool"]
  end

  # --- integers --------------------------------------------------------

  def test_signed_integers_at_their_limits
    read = columns(%w[i8 i16 i32 i64])

    assert_equal [-128, 127], read["i8"].first(2)
    assert_equal [-32_768, 32_767], read["i16"].first(2)
    assert_equal [-2_147_483_648, 2_147_483_647], read["i32"].first(2)
    assert_equal [-(2**63), (2**63) - 1], read["i64"].first(2)
  end

  def test_unsigned_integers_at_their_limits
    read = columns(%w[u8 u16 u32 u64])

    assert_equal [0, 255], read["u8"].first(2)
    assert_equal [0, 65_535], read["u16"].first(2)
    assert_equal [0, (2**32) - 1], read["u32"].first(2)
    assert_equal [0, (2**64) - 1], read["u64"].first(2)
  end

  def test_unsigned_values_above_the_signed_range_stay_positive
    read = columns(%w[u8 u16 u32 u64])

    assert_equal 128, read["u8"][5]
    assert_equal 200, read["u8"][6]
    assert_equal 32_768, read["u16"][5]
    assert_equal 2_147_483_648, read["u32"][5]
    assert_equal 3_000_000_000, read["u32"][6]
    assert_equal 2**63, read["u64"][6]
  end

  # 2**62 - 1 is the last Fixnum; one past it on either side is a Bignum,
  # which is built by a different call.
  def test_int64_on_both_sides_of_the_fixnum_range
    assert_equal [(2**62) - 1, 2**62, -(2**62), -(2**62) - 1], columns(["i64"])["i64"].last(4)
  end

  def test_uint64_on_both_sides_of_the_fixnum_range
    assert_equal [(2**62) - 1, 2**62, 2**63, 7], columns(["u64"])["u64"].last(4)
  end

  def test_every_integer_is_an_integer
    read = columns(%w[i8 i16 i32 i64 u8 u16 u32 u64 req_i32])

    read.each do |name, values|
      assert_equal [Integer], values.compact.map(&:class).uniq, name
    end
  end

  # --- floats ----------------------------------------------------------

  # 0.1f32 is not 0.1: it is the float nearest to it, and widening to a
  # double keeps that value exactly rather than re-rounding it to 0.1.
  def test_float32_widens_exactly
    f32 = columns(["f32"])["f32"]

    assert_equal 0.10000000149011612, f32[0]
    refute_equal 0.1, f32[0]
    assert_equal 3.4028234663852886e+38, f32[1]
    assert_equal 1.401298464324817e-45, f32[7]
  end

  def test_float64_limits
    f64 = columns(["f64"])["f64"]

    assert_equal 0.1, f64[0]
    assert_equal Float::MAX, f64[1]
    assert_equal 5.0e-324, f64[7]
  end

  def test_nan
    read = columns(%w[f32 f64])

    assert_predicate read["f32"][3], :nan?
    assert_predicate read["f64"][3], :nan?
  end

  def test_infinities
    read = columns(%w[f32 f64])

    assert_equal [Float::INFINITY, -Float::INFINITY], read["f32"][5, 2]
    assert_equal [Float::INFINITY, -Float::INFINITY], read["f64"][5, 2]
  end

  def test_negative_zero_keeps_its_sign
    read = columns(%w[f32 f64])

    assert_equal "-0.0", read["f32"][4].to_s
    assert_equal "-0.0", read["f64"][4].to_s
    assert_equal(-Float::INFINITY, 1 / read["f32"][4])
    assert_equal(-Float::INFINITY, 1 / read["f64"][4])
  end

  def test_every_float_is_a_float
    read = columns(%w[f32 f64])

    assert_equal [Float], read["f32"].compact.map(&:class).uniq
    assert_equal [Float], read["f64"].compact.map(&:class).uniq
  end

  # --- strings ---------------------------------------------------------

  def test_strings
    assert_equal ["", "héllo 🦀", nil, "a\u0000b", "日本語", "plain ascii", "  padded  ", "line\nbreak"],
                 columns(["str"])["str"]
  end

  def test_strings_are_utf8
    strings = columns(%w[str req_str]).values.flatten.compact

    assert_equal 15, strings.size
    assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
    assert strings.all?(&:valid_encoding?)
  end

  def test_strings_are_frozen
    strings = columns(%w[str req_str]).values.flatten.compact

    assert strings.all?(&:frozen?)
    assert_raises(FrozenError) { strings.first << "x" }
  end

  def test_string_lengths_count_characters
    str = columns(["str"])["str"]

    assert_equal 0, str[0].length
    assert_equal 7, str[1].length
    assert_equal 11, str[1].bytesize
    assert_equal 3, str[3].length
    assert_equal 3, str[4].length
    assert_equal 9, str[4].bytesize
  end

  # --- binary ----------------------------------------------------------

  def test_binary
    assert_equal ["".b, "\xFF\x00\xFE".b, nil, "x".b, "\xC3(".b, "\x00\x01\x02\x03".b, "plain ascii".b,
                  "\xE6\x97\xA5".b], columns(["bin"])["bin"]
  end

  # Row 7 holds the UTF-8 bytes of "日": the column type decides the
  # encoding, never the content.
  def test_binary_is_ascii_8bit_even_when_it_would_be_valid_utf8
    bin = columns(["bin"])["bin"]

    assert_equal [Encoding::ASCII_8BIT], bin.compact.map(&:encoding).uniq
    assert_equal 3, bin[7].length
    refute_equal "日", bin[7]
    assert_equal "日", bin[7].dup.force_encoding(Encoding::UTF_8)
  end

  def test_binary_is_frozen
    bin = columns(["bin"])["bin"].compact

    assert bin.all?(&:frozen?)
    assert_raises(FrozenError) { bin.first << "x" }
  end

  # --- nulls -----------------------------------------------------------

  def test_null_is_nil_in_row_2_of_every_optional_column
    read = columns

    (COLUMNS - %w[bool req_i32 req_str]).each do |name|
      assert_nil read[name][2], name
      assert_equal [2], read[name].each_index.select { |row| read[name][row].nil? }, name
    end
    assert_equal [2, 7], read["bool"].each_index.select { |row| read["bool"][row].nil? }
  end

  def test_required_columns_have_no_nil
    read = columns(%w[req_i32 req_str])

    assert_equal [1, -2, 3, -4, 5, -6, 7, -8], read["req_i32"]
    assert_equal %w[a b c d e f g h], read["req_str"]
  end

  # false and nil sit next to each other in "bool"; neither may turn into
  # the other.
  def test_false_is_not_nil
    bool = columns(["bool"])["bool"]

    assert_equal false, bool[1]
    assert_nil bool[2]
    assert_equal [false, false], bool[4, 2]
  end

  # --- other encodings of the same types -------------------------------

  # v2_zstd.parquet: 23 rows of data page v2, with DELTA_BINARY_PACKED ids,
  # DELTA_BYTE_ARRAY strings and RLE booleans, five rows to a page.
  def test_data_page_v2_encodings
    read = Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      f.each_batch(columns: %w[id s cat flag]).to_a
    end

    assert_equal 1, read.size
    assert_equal (0...23).to_a, read[0]["id"]
    assert_equal [nil, "s1", "s2", nil, "s4", "s5", nil, "s7", "s8", nil, "s10", "s11", nil, "s13", "s14", nil,
                  "s16", "s17", nil, "s19", "s20", nil, "s22"], read[0]["s"]
    assert_equal %w[alpha beta gamma delta epsilon] * 4 + %w[alpha beta gamma], read[0]["cat"]
    assert_equal [true, false, true, false, true, false, nil, false, true, false, true, false, true, nil,
                  true, false, true, false, true, false, nil, false, true], read[0]["flag"]
  end

  def test_data_page_v2_encodings_row_by_row
    read = Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      f.each_row(as: :array, columns: %w[id s cat flag]).to_a
    end

    assert_equal 23, read.size
    assert_equal [0, nil, "alpha", true], read[0]
    assert_equal [1, "s1", "beta", false], read[1]
    assert_equal [2, "s2", "gamma", true], read[2]
    assert_equal [13, "s13", "delta", nil], read[13]
    assert_equal [22, "s22", "gamma", true], read[22]
    assert_equal [0, 8, 0, 3], read.transpose.map { |values| values.count(&:nil?) }
  end

  # codecs.parquet: one REQUIRED string column per compression codec, 100
  # rows, row i of column c being "c-00i".
  def test_every_compression_codec
    read = Parket.open(fixture("gen", "codecs.parquet")) { |f| f.each_batch.to_a }

    assert_equal 1, read.size
    assert_equal %w[uncompressed snappy gzip brotli lz4 lz4_raw zstd], read[0].keys
    read[0].each do |codec, values|
      assert_equal (0...100).map { |row| format("%s-%03d", codec, row) }, values, codec
    end
    assert_equal "gzip-042", read[0]["gzip"][42]
  end

  def test_every_compression_codec_row_by_row
    read = Parket.open(fixture("gen", "codecs.parquet")) { |f| f.each_row.to_a }

    assert_equal 100, read.size
    assert_equal({ "uncompressed" => "uncompressed-000", "snappy" => "snappy-000", "gzip" => "gzip-000",
                   "brotli" => "brotli-000", "lz4" => "lz4-000", "lz4_raw" => "lz4_raw-000", "zstd" => "zstd-000" },
                 read[0])
    assert_equal %w[uncompressed-099 snappy-099 gzip-099 brotli-099 lz4-099 lz4_raw-099 zstd-099], read[99].values
    read.each_with_index do |row, index|
      row.each { |codec, value| assert_equal format("%s-%03d", codec, index), value }
    end
  end

  # misc.parquet: JSON is a string; ENUM and BSON follow Arrow and stay
  # binary.
  def test_json_is_utf8_and_enum_and_bson_are_binary
    read = Parket.open(fixture("gen", "misc.parquet")) do |f|
      f.each_batch(columns: %w[id json enum bson]).first
    end

    assert_equal [1, 2, 3], read["id"]
    assert_equal ['{"a":1}', nil, "[]"], read["json"]
    assert_equal ["RED".b, "GREEN".b, nil], read["enum"]
    assert_equal ["\x05\x00\x00\x00\x00".b, nil, "\x05\x00\x00\x00\x00".b], read["bson"]
    assert_equal Encoding::UTF_8, read["json"][0].encoding
    assert_equal Encoding::ASCII_8BIT, read["enum"][0].encoding
    assert_equal Encoding::ASCII_8BIT, read["bson"][0].encoding
  end

  def test_json_enum_and_bson_row_by_row
    read = Parket.open(fixture("gen", "misc.parquet")) { |f| f.each_row(columns: %w[id json enum bson]).to_a }

    assert_equal [{ "id" => 1, "json" => '{"a":1}', "enum" => "RED".b, "bson" => "\x05\x00\x00\x00\x00".b },
                  { "id" => 2, "json" => nil, "enum" => "GREEN".b, "bson" => nil },
                  { "id" => 3, "json" => "[]", "enum" => nil, "bson" => "\x05\x00\x00\x00\x00".b }], read
    assert_equal [Encoding::UTF_8, Encoding::ASCII_8BIT, Encoding::ASCII_8BIT],
                 read[0].values_at("json", "enum", "bson").map(&:encoding)
  end

  # --- a type without a converter --------------------------------------

  def test_unsupported_type_raises_and_names_the_column
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      error = assert_raises(Parket::UnsupportedError) { f.each_batch(columns: ["interval"]) { flunk } }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_kind_of Parket::Error, error
    end
  end

  def test_unsupported_type_fails_the_scan_of_every_column_before_any_batch
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      yielded = 0
      error = assert_raises(Parket::UnsupportedError) { f.each_batch { yielded += 1 } }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_equal 0, yielded
    end
  end

  def test_unsupported_type_fails_a_row_scan_before_any_row
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      yielded = 0
      error = assert_raises(Parket::UnsupportedError) { f.each_row(as: :array) { yielded += 1 } }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_equal 0, yielded
      assert_equal [[1], [2], [3]], f.each_row(as: :array, columns: ["id"]).to_a
    end
  end

  def test_unsupported_type_is_not_an_error_unless_selected
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      assert_equal [{ "id" => [1, 2, 3] }], f.each_batch(columns: ["id"]).to_a
      assert_equal [[["{\"a\":1}", nil, "[]"], [1, 2, 3]]], f.each_batch(as: :array, columns: %w[json id]).to_a
    end
  end
end
