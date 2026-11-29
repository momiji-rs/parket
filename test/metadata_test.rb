# frozen_string_literal: true

require "test_helper"
require "stringio"
require_relative "handmade"

# Reader#row_groups and what it is made of: Parket::RowGroup,
# Parket::ColumnChunk and Parket::Statistics. The expected values are the
# literals and closed forms of test/fixtures/gen/README.md.
class MetadataTest < Minitest::Test
  def gen(name, &)
    Parket.open(fixture("gen", "#{name}.parquet"), &)
  end

  def rg8(&)
    gen("rg8", &)
  end

  # The expected Statistics of a chunk whose writer states everything
  # arrow-rs states: both ends, exact, and a null count.
  def stats(min, max, null_count, distinct_count: nil, min_exact: !min.nil?, max_exact: !max.nil?)
    Parket::Statistics.new(min:, max:, null_count:, distinct_count:, min_exact:, max_exact:)
  end

  # The statistics of every chunk of row group 0, by path.
  def statistics_of(name)
    gen(name) { |f| f.row_groups[0].columns.to_h { |chunk| [chunk.path, chunk.statistics] } }
  end

  # --- row groups ------------------------------------------------------

  def test_row_groups_of_a_file
    groups = rg8(&:row_groups)

    assert_equal 8, groups.size
    groups.each { |group| assert_instance_of Parket::RowGroup, group }
    assert_equal [0, 1, 2, 3, 4, 5, 6, 7], groups.map(&:index)
    assert_equal [125] * 8, groups.map(&:num_rows)
    assert_equal [4732, 5430, 4824, 5440, 4812, 5442, 4814, 5441], groups.map(&:byte_size)
    assert_equal [3194, 3838, 3213, 3845, 3213, 3842, 3213, 3846], groups.map(&:compressed_size)
    assert_equal [8] * 8, groups.map { |group| group.columns.size }
  end

  def test_row_group_count_is_num_row_groups
    %w[rg8 readme dict nested_rg primitives empty].each do |name|
      gen(name) { |f| assert_equal f.num_row_groups, f.row_groups.size, name }
    end
  end

  def test_file_without_row_groups
    [fixture("gen", "empty.parquet"), fixture("parquet-ruby", "empty_table.parquet")].each do |path|
      Parket.open(path) do |f|
        assert_empty f.row_groups, path
        assert_predicate f.row_groups, :frozen?, path
      end
    end
  end

  def test_row_group_without_rows
    groups = Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet"), &:row_groups)

    assert_equal [4, 0], groups.map(&:num_rows)
    assert_equal [119, 14], groups.map(&:byte_size)
    assert_equal [115, 15], groups.map(&:compressed_size)
    assert_equal stats(0, 3, 0), groups[0]["id"].statistics
    assert_equal 0, groups[1]["id"].num_values
    assert_nil groups[1]["id"].statistics
  end

  # --- column chunks ---------------------------------------------------

  def test_a_column_chunk
    expected = Parket::ColumnChunk.new(
      path: "s", physical_type: :byte_array, compression: :snappy,
      encodings: %i[plain rle rle_dictionary], num_values: 125, compressed_size: 563,
      uncompressed_size: 1163, statistics: stats("row-0", "row-98", 25)
    )

    assert_equal expected, rg8 { |f| f.row_groups[0].columns[3] }
  end

  def test_chunks_of_a_row_group
    chunks = rg8 { |f| f.row_groups[3].columns }

    chunks.each { |chunk| assert_instance_of Parket::ColumnChunk, chunk }
    assert_equal [
      ["id", :int64, 125, 667, 1151], ["n", :int32, 125, 593, 590], ["x", :double, 125, 634, 1083],
      ["s", :byte_array, 125, 571, 1251], ["g", :byte_array, 125, 45, 41], ["d", :int32, 125, 633, 632],
      ["sparse", :int32, 125, 666, 658], ["flag", :boolean, 125, 36, 34]
    ], chunks.map { |c| [c.path, c.physical_type, c.num_values, c.compressed_size, c.uncompressed_size] }
  end

  def test_path_of_a_top_level_column_is_its_name_in_the_schema
    rg8 do |f|
      f.row_groups.each do |group|
        group.columns.zip(f.schema.names) { |chunk, name| assert_same name, chunk.path }
      end
    end
  end

  # One leaf per value column of a list, a map or a struct, named by the
  # way down to it. A list or a map has more values than the file's six
  # rows, and its nulls are counted at every level.
  def test_leaves_of_nested_columns
    chunks = gen("nested") { |f| f.row_groups[0].columns }

    assert_equal [
      ["id", :int32, 6, 0],
      ["list.list.element", :int32, 9, 4],
      ["list_str.list.element", :byte_array, 10, 3],
      ["list_list.list.element.list.element", :byte_array, 11, 7],
      ["map.key_value.key", :byte_array, 10, 2],
      ["map.key_value.value", :int32, 10, 3],
      ["map_int.key_value.key", :int64, 8, 2],
      ["map_int.key_value.value", :byte_array, 8, 3],
      ["struct.x", :int32, 6, 3],
      ["struct.s", :byte_array, 6, 3],
      ["deep.inner.n", :int64, 6, 3],
      ["deep.inner.tags.list.element", :byte_array, 8, 5],
      ["deep.flag", :boolean, 6, 2],
      ["list_struct.list.element.id", :fixed_len_byte_array, 8, 5],
      ["list_struct.list.element.n", :int32, 8, 5],
      ["after", :int32, 6, 0]
    ], chunks.map { |c| [c.path, c.physical_type, c.num_values, c.statistics.null_count] }
    chunks.each do |chunk|
      assert_predicate chunk.path, :frozen?, chunk.path
      assert_equal Encoding::UTF_8, chunk.path.encoding, chunk.path
    end
  end

  def test_compression
    chunks = gen("codecs") { |f| f.row_groups[0].columns }

    assert_equal(
      { "uncompressed" => :uncompressed, "snappy" => :snappy, "gzip" => :gzip, "brotli" => :brotli,
        "lz4" => :lz4, "lz4_raw" => :lz4_raw, "zstd" => :zstd },
      chunks.to_h { |chunk| [chunk.path, chunk.compression] }
    )
  end

  def test_encodings
    chunks = gen("v2_zstd") { |f| f.row_groups[0].columns }

    assert_equal(
      { "id" => [:delta_binary_packed], "s" => %i[rle delta_byte_array], "cat" => %i[plain rle_dictionary],
        "flag" => [:rle], "tags.list.element" => %i[plain rle rle_dictionary] },
      chunks.to_h { |chunk| [chunk.path, chunk.encodings] }
    )
    assert_equal [%i[plain rle rle_dictionary], %i[plain rle_dictionary], %i[plain rle rle_dictionary], %i[plain rle]],
                 gen("dict") { |f| f.row_groups[2].columns.map(&:encodings) }
  end

  # A file has a chunk per leaf and row group, so what all chunks of a
  # leaf have in common is one object, not one per chunk.
  def test_chunks_share_what_they_have_in_common
    groups = rg8(&:row_groups)

    groups.each do |group|
      assert_same groups[0]["s"].path, group["s"].path
      assert_same groups[0]["s"].encodings, group["s"].encodings
    end
    assert_same groups[0]["n"].encodings, groups[5]["x"].encodings
    nested = gen("nested_rg", &:row_groups)

    assert_same nested[0].columns[1].path, nested[3].columns[1].path
    assert_equal "tags.list.element", nested[3].columns[1].path
  end

  # --- RowGroup#[] -----------------------------------------------------

  def test_chunk_by_path_and_position
    group = rg8 { |f| f.row_groups[1] }

    assert_same group.columns[0], group["id"]
    assert_same group.columns[5], group["d"]
    assert_same group.columns[5], group[:d]
    assert_same group.columns[7], group[7]
    assert_same group.columns[7], group[-1]
    assert_nil group[8]
    assert_nil group["nope"]
    assert_nil group[:nope]
    assert_nil group["ID"]
    assert_nil group[""]
  end

  # --- Marshal ----------------------------------------------------------

  # The row groups of a reader hold nothing of the reader, so they are
  # what a program keeps in a cache or hands from one process to another.
  # They could be dumped and then not loaded: a row group keeps an index
  # of its chunks beside its members, which Marshal tried to set on an
  # object that was frozen by then.
  def test_row_groups_come_back_from_marshal
    groups = rg8(&:row_groups)
    loaded = Marshal.load(Marshal.dump(groups))

    assert_equal groups, loaded
    assert_equal [true] * 8, loaded.map(&:frozen?)
    assert_equal groups[3]["sparse"], loaded[3]["sparse"]
    assert_equal groups[3][:d].statistics, loaded[3][:d].statistics
    assert_equal groups[7][0], loaded[7][0]
    assert_nil loaded[0]["nope"]
    assert_equal [125, 0, Date.new(1970, 1, 2)], [loaded[0].num_rows, loaded[0].index, loaded[0]["d"].statistics.min]
  end

  def test_a_row_group_made_by_hand_comes_back_from_marshal
    chunk = rg8 { |f| f.row_groups[0]["id"] }
    group = Parket::RowGroup.new(index: 2, num_rows: 1, byte_size: 3, compressed_size: 4, columns: [chunk].freeze)
    loaded = Marshal.load(Marshal.dump(group))

    assert_equal group, loaded
    assert_predicate loaded, :frozen?
    assert_equal chunk, loaded["id"]
    assert_equal [2, 1, 3, 4], [loaded.index, loaded.num_rows, loaded.byte_size, loaded.compressed_size]
  end

  # The other objects a reader hands out have members only, and are
  # checked here so that one which grows an instance variable is caught.
  def test_schema_and_metadata_objects_come_back_from_marshal
    rg8 do |f|
      chunk = f.row_groups[0]["d"]
      [f.schema, f.schema["d"], chunk, chunk.statistics, f.metadata].each do |object|
        assert_equal object, Marshal.load(Marshal.dump(object)), object.class.name
      end
    end
    gen("nested") do |f|
      assert_equal f.schema, Marshal.load(Marshal.dump(f.schema))
      assert_equal f.schema.to_s, Marshal.load(Marshal.dump(f.schema)).to_s
    end
  end

  def test_chunk_by_something_that_is_no_path
    group = rg8 { |f| f.row_groups[0] }

    [nil, 1.0, ["id"], Object.new].each do |key|
      error = assert_raises(TypeError) { group[key] }
      assert_equal "expected a String or Symbol column path or an Integer position, got #{key.class}", error.message
    end
  end

  def test_chunk_of_a_nested_leaf_by_path
    group = gen("nested") { |f| f.row_groups[0] }

    assert_same group.columns[3], group["list_list.list.element.list.element"]
    assert_same group.columns[12], group[:"deep.flag"]
    assert_same group.columns[15], group["after"]
    # Only leaves have chunks: a list, a map or a struct as a whole has none.
    assert_nil group["list_list"]
    assert_nil group["deep.inner"]
  end

  def test_chunk_by_a_name_with_dots_and_other_characters
    group = gen("names") { |f| f.row_groups[0] }

    assert_equal ["plain", "with space", "dot.ted", "a.b.c", "中文欄位", "été", "🦀 crab", "CamelCase",
                  "1digit", "kebab-case", "it's", "semi;colon"], group.columns.map(&:path)
    assert_same group.columns[2], group["dot.ted"]
    assert_same group.columns[3], group["a.b.c"]
    assert_same group.columns[4], group["中文欄位"]
    assert_same group.columns[6], group[:"🦀 crab"]
    assert_equal stats(20, 22, 0), group["dot.ted"].statistics
    assert_nil group["a.b"]
  end

  # dup_names.parquet has columns a, b, a, a. A name stands for the first
  # column that has it, as it does in a scan.
  def test_chunk_by_a_name_the_file_repeats
    group = gen("dup_names") { |f| f.row_groups[0] }

    assert_equal %w[a b a a], group.columns.map(&:path)
    assert_same group.columns[0], group["a"]
    assert_equal stats(1, 3, 0), group["a"].statistics
    assert_equal stats(10, 30, 0), group[2].statistics
    assert_equal stats("p", "r", 0), group[3].statistics
  end

  # A RowGroup is a Data like any other: one built by hand, or derived
  # with #with, finds its own columns, not those of the file it came from.
  def test_row_group_made_by_hand
    chunk = lambda do |path|
      Parket::ColumnChunk.new(path:, physical_type: :int32, compression: :snappy, encodings: [:plain],
                              num_values: 1, compressed_size: 2, uncompressed_size: 3, statistics: nil)
    end
    group = Parket::RowGroup.new(index: 0, num_rows: 1, byte_size: 9, compressed_size: 6,
                                 columns: [chunk["b"], chunk["a"], chunk["b"]])

    assert_same group.columns[1], group["a"]
    assert_same group.columns[0], group[:b]
    assert_nil group["c"]
    assert_equal group, Parket::RowGroup.new(0, 1, 9, 6, group.columns)
    # The index a reader hands its row groups is only where to look first.
    misled = Parket::RowGroup.new(**group.to_h, positions: { "a" => 0, "b" => 7, "c" => 1 })

    assert_same group.columns[1], misled["a"]
    assert_same group.columns[0], misled["b"]
    assert_nil misled["c"]
    assert_equal group, misled

    original = rg8 { |f| f.row_groups[2] }
    swapped = original.with(columns: original.columns.reverse)

    assert_same original["id"], swapped["id"]
    assert_same swapped.columns[7], swapped["id"]
    assert_same original["flag"], swapped[0]
    assert_equal original, swapped.with(columns: original.columns)
    assert_equal %i[index num_rows byte_size compressed_size columns], Parket::RowGroup.members
  end

  # --- key-value metadata ----------------------------------------------

  def test_key_values
    rg8 do |f|
      assert_equal({ "purpose" => "row-group pushdown tests", "empty" => "", "no_value" => nil,
                     "unicode κλειδί" => "値 ✓" }, f.metadata)
      assert_equal ["purpose", "empty", "no_value", "unicode κλειδί"], f.metadata.keys
      assert_predicate f.metadata, :frozen?
      f.metadata.each do |key, value|
        assert_predicate key, :frozen?, key
        assert_equal Encoding::UTF_8, key.encoding, key
        assert_predicate value, :frozen?, key
      end
      assert_same f.metadata, f.metadata
      assert_equal "parket-bench datagen v1", f.created_by
      assert_equal 1, f.format_version
    end
  end

  # --- statistics: the values ------------------------------------------

  def test_statistics_of_an_integer_column
    groups = rg8(&:row_groups)

    assert_equal [stats(0, 124, 0), stats(125, 249, 0), stats(250, 374, 0), stats(375, 499, 0), stats(500, 624, 0),
                  stats(625, 749, 0), stats(750, 874, 0), stats(875, 999, 0)], groups.map { |g| g["id"].statistics }
    # n is nil where the row index is 3 modulo 7, else three times the
    # index minus 1000.
    assert_equal [stats(-1000, -628, 18), stats(-625, -253, 18), stats(-250, 119, 18), stats(125, 497, 17),
                  stats(503, 872, 18), stats(875, 1247, 18), stats(1250, 1622, 18), stats(1625, 1997, 18)],
                 groups.map { |g| g["n"].statistics }
    groups.each { |g| assert_instance_of Integer, g["id"].statistics.min }
  end

  def test_statistics_of_a_float_column
    groups = rg8(&:row_groups)

    assert_equal [stats(0.0, 31.0, 11), stats(31.25, 62.25, 12), stats(62.5, 93.5, 11), stats(93.75, 124.75, 11),
                  stats(125.25, 156.0, 12), stats(156.25, 187.25, 11), stats(187.5, 218.25, 12),
                  stats(218.75, 249.75, 11)], groups.map { |g| g["x"].statistics }
    groups.each { |g| assert_instance_of Float, g["x"].statistics.max }
  end

  # Strings are ordered byte by byte, so "row-98" is the largest of
  # "row-0" to "row-123".
  def test_statistics_of_a_string_column
    groups = rg8(&:row_groups)

    assert_equal [stats("row-0", "row-98", 25), stats("row-125", "row-248", 25), stats("row-250", "row-373", 25),
                  stats("row-375", "row-498", 25), stats("row-500", "row-623", 25), stats("row-625", "row-748", 25),
                  stats("row-750", "row-873", 25), stats("row-875", "row-998", 25)],
                 groups.map { |g| g["s"].statistics }
    assert_equal [stats("g0", "g0", 0), stats("g4", "g4", 0), stats("g7", "g7", 0)],
                 groups.values_at(0, 4, 7).map { |g| g["g"].statistics }
    groups.each do |group|
      [group["s"].statistics.min, group["s"].statistics.max].each do |bound|
        assert_equal Encoding::UTF_8, bound.encoding
        assert_predicate bound, :frozen?
      end
    end
  end

  def test_statistics_of_a_date_column
    groups = rg8(&:row_groups)

    assert_equal [
      stats(Date.new(1970, 1, 2), Date.new(1970, 5, 5), 10), stats(Date.new(1970, 5, 6), Date.new(1970, 9, 7), 10),
      stats(Date.new(1970, 9, 8), Date.new(1971, 1, 10), 9), stats(Date.new(1971, 1, 11), Date.new(1971, 5, 15), 10),
      stats(Date.new(1971, 5, 16), Date.new(1971, 9, 16), 10), stats(Date.new(1971, 9, 18), Date.new(1972, 1, 20), 9),
      stats(Date.new(1972, 1, 21), Date.new(1972, 5, 24), 10), stats(Date.new(1972, 5, 25), Date.new(1972, 9, 26), 9)
    ], groups.map { |g| g["d"].statistics }
    groups.each { |g| assert_instance_of Date, g["d"].statistics.min }
  end

  def test_statistics_of_a_boolean_column
    groups = rg8(&:row_groups)

    assert_equal [stats(false, true, 0)] * 8, groups.map { |g| g["flag"].statistics }
    assert_equal stats(false, true, 2), statistics_of("primitives")["bool"]
  end

  # `sparse` holds nothing but nulls in the even row groups: there is no
  # smallest value to state, and so none that could be exact.
  def test_statistics_of_a_chunk_of_nulls
    groups = rg8(&:row_groups)

    assert_equal [stats(nil, nil, 125), stats(125, 249, 0), stats(nil, nil, 125), stats(375, 499, 0),
                  stats(nil, nil, 125), stats(625, 749, 0), stats(nil, nil, 125), stats(875, 999, 0)],
                 groups.map { |g| g["sparse"].statistics }
    assert_equal [false, false], [groups[0]["sparse"].statistics.min_exact, groups[0]["sparse"].statistics.max_exact]
    assert_equal stats(nil, nil, 3), statistics_of("misc")["nothing"]
  end

  def test_statistics_of_every_integer_width
    found = statistics_of("primitives")

    assert_equal stats(-128, 127, 1), found["i8"]
    assert_equal stats(-32_768, 32_767, 1), found["i16"]
    assert_equal stats(-2_147_483_648, 2_147_483_647, 1), found["i32"]
    assert_equal stats(-9_223_372_036_854_775_808, 9_223_372_036_854_775_807, 1), found["i64"]
    assert_equal stats(0, 255, 1), found["u8"]
    assert_equal stats(0, 65_535, 1), found["u16"]
    # Past the sign bit of the type they are stored as.
    assert_equal stats(0, 4_294_967_295, 1), found["u32"]
    assert_equal stats(0, 18_446_744_073_709_551_615, 1), found["u64"]
    assert_equal stats(-8, 7, 0), found["req_i32"]
  end

  def test_statistics_of_every_float_width
    found = statistics_of("primitives")

    %w[f16 f32 f64].each do |name|
      assert_equal stats(-Float::INFINITY, Float::INFINITY, 1), found[name], name
    end
    # A float32 widens exactly, as in a cell: 3.14f is not 3.14.
    numeric = Parket.open(fixture("parquet-ruby", "numeric.parquet")) { |f| f.row_groups[0] }

    assert_equal stats(3.140000104904175, 3.140000104904175, 0), numeric["float32_col"].statistics
    assert_equal stats(3.14159265359, 3.14159265359, 0), numeric["float64_col"].statistics
  end

  def test_statistics_of_strings_and_binary
    found = statistics_of("primitives")

    assert_equal stats("", "日本語", 1), found["str"]
    assert_equal stats("a", "h", 0), found["req_str"]
    assert_equal stats("".b, "\xFF\x00\xFE".b, 1), found["bin"]
    assert_equal stats("\x00\x00\x00\x00".b, "\xFF\xFF\xFF\xFF".b, 1), found["fsb4"]
    assert_equal [Encoding::UTF_8, Encoding::UTF_8], [found["str"].min.encoding, found["str"].max.encoding]
    assert_equal [Encoding::BINARY, Encoding::BINARY], [found["bin"].min.encoding, found["bin"].max.encoding]
    assert_equal [Encoding::BINARY, Encoding::BINARY], [found["fsb4"].min.encoding, found["fsb4"].max.encoding]
    %w[str req_str bin fsb4].each do |name|
      assert_predicate found[name].min, :frozen?, name
      assert_predicate found[name].max, :frozen?, name
    end
  end

  # JSON reads as a String; ENUM and BSON as binary, as Arrow maps them.
  # An interval has no order, and no cell value in parket either.
  def test_statistics_of_the_rarer_annotations
    found = statistics_of("misc")

    assert_equal stats(1, 3, 0), found["id"]
    assert_equal stats("[]", '{"a":1}', 1), found["json"]
    assert_equal Encoding::UTF_8, found["json"].max.encoding
    assert_equal stats("GREEN".b, "RED".b, 1), found["enum"]
    assert_equal Encoding::BINARY, found["enum"].max.encoding
    assert_equal stats("\x05\x00\x00\x00\x00".b, "\x05\x00\x00\x00\x00".b, 1), found["bson"]
    assert_equal stats(nil, nil, 1), found["interval"]
  end

  # Every physical type a decimal is stored as, and both Arrow widths.
  def test_statistics_of_decimal_columns
    found = statistics_of("decimals")

    assert_equal stats(BigDecimal("-9999999.99"), BigDecimal("123.45"), 1), found["d_i32"]
    assert_equal stats(BigDecimal("-99999999999999.9999"), BigDecimal("99999999999999.9999"), 1), found["d_i64"]
    assert_equal stats(BigDecimal("-9999999999999999999999999999.9999999999"),
                       BigDecimal("9999999999999999999999999999.9999999999"), 1), found["d_flba"]
    assert_equal stats(BigDecimal("-99999999.99"), BigDecimal("123.45"), 1), found["d_bytes"]
    assert_equal stats(BigDecimal("-99999"), BigDecimal("99999"), 1), found["d_scale0"]
    assert_equal stats(BigDecimal("-99999999999999999999999999999999999999.99999999999999999999999999999999999999"),
                       BigDecimal("99999999999999999999999999999999999999.99999999999999999999999999999999999999"), 1),
                 found["d256"]
    found.each_value do |statistics|
      assert_instance_of BigDecimal, statistics.min
      assert_instance_of BigDecimal, statistics.max
    end
    # The scale is kept, as in a cell: 0.00 has two decimal places.
    assert_equal BigDecimal("123.45").precision_scale, found["d_i32"].max.precision_scale
  end

  def test_statistics_of_date_and_time_of_day_columns
    found = statistics_of("temporal")

    assert_equal stats(Date.new(1, 1, 1, Date::GREGORIAN), Date.new(9999, 12, 31), 1), found["date"]
    # A time of day is an Integer of nanoseconds, whatever unit it is stored in.
    assert_equal stats(0, 86_399_999_000_000, 1), found["time_ms"]
    assert_equal stats(0, 86_399_999_999_000, 1), found["time_us"]
    assert_equal stats(0, 86_399_999_999_999, 1), found["time_ns"]
  end

  # Naive and UTC-adjusted columns read alike: a Time in UTC. The
  # nanosecond columns reach both ends of what 64 bits can count.
  def test_statistics_of_timestamp_columns
    found = statistics_of("temporal")

    %w[ts_ms ts_ms_utc].each do |name|
      assert_equal stats(Time.utc(1, 1, 1), Time.utc(9999, 12, 31, 23, 59, 59, 999_000), 1), found[name], name
    end
    %w[ts_us ts_us_utc].each do |name|
      assert_equal stats(Time.utc(1, 1, 1), Time.utc(9999, 12, 31, 23, 59, 59, 999_999), 1), found[name], name
    end
    %w[ts_ns ts_ns_utc].each do |name|
      first = Time.utc(1677, 9, 21, 0, 12, 43, 145_224.192r)
      last = Time.utc(2262, 4, 11, 23, 47, 16, 854_775.807r)

      assert_equal stats(first, last, 1), found[name], name
      assert_equal [145_224_192, 854_775_807], [found[name].min.nsec, found[name].max.nsec], name
    end
    found.each do |name, statistics|
      next unless name.start_with?("ts_")

      assert_instance_of Time, statistics.min, name
      assert_predicate statistics.min, :utc?, name
      assert_predicate statistics.max, :utc?, name
    end
  end

  # Sixteen bytes read as a UUID only where the file says they are one.
  def test_statistics_of_uuid_columns
    found = statistics_of("uuid")

    assert_equal stats("00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff", 0), found["id"]
    assert_equal stats("00010203-0405-0607-0809-0a0b0c0d0e0f", "123e4567-e89b-12d3-a456-426614174000", 2),
                 found["maybe"]
    assert_equal stats("\x00".b * 16, "\xFF".b * 16, 0), found["raw16"]
    assert_equal [Encoding::UTF_8, Encoding::BINARY], [found["id"].max.encoding, found["raw16"].max.encoding]
    assert_predicate found["id"].max, :frozen?
  end

  # What a cell compares as: true above false, and a NaN nowhere.
  def rank(value)
    case value
    when true then 1
    when false then 0
    else value
    end
  end

  # The other half of "as a cell reads": in every fixture, the smallest
  # and the largest value of every top-level column that states them are
  # the smallest and the largest of its cells, as the same kind of object,
  # and the nulls are as many as stated. The literal tests above say what
  # those objects are.
  def test_statistics_are_the_ends_of_the_cells_in_every_fixture
    compared = 0
    Dir[File.join(FixtureHelper::FIXTURE_ROOT, "{gen,pyarrow,parquet-ruby}", "*.parquet")].each do |path|
      Parket.open(path) do |f|
        # A name the file repeats reads its first column only.
        names = f.column_names.select { |name| f.column_names.count(name) == 1 }
        f.row_groups.product(names) do |group, name|
          statistics = group[name]&.statistics
          next if statistics.nil? || (statistics.min.nil? && statistics.max.nil?)

          cells = f.column(name, row_groups: group.index).to_a
          values = cells.compact.reject { |value| value.is_a?(Float) && value.nan? }
          least, most = values.minmax_by { |value| rank(value) }
          where = "#{path}, row group #{group.index}, column #{name}"

          assert_equal [least, most], [statistics.min, statistics.max], where
          assert_equal [least.class, most.class], [statistics.min.class, statistics.max.class], where
          assert_equal least.encoding, statistics.min.encoding, where if least.is_a?(String)
          assert_equal cells.count(nil), statistics.null_count, where
          compared += 1
        end
      end
    end

    assert_equal 249, compared
  end

  # --- statistics: nested leaves ---------------------------------------

  # A leaf inside a list, a map or a struct keeps its null count, but its
  # smallest value is not the smallest cell of any column, so it has none.
  def test_nested_leaves_have_no_min_or_max
    found = statistics_of("nested")

    assert_equal stats(0, 5, 0), found["id"]
    assert_equal stats(10, 15, 0), found["after"]
    assert_equal(
      { "list.list.element" => stats(nil, nil, 4), "list_str.list.element" => stats(nil, nil, 3),
        "list_list.list.element.list.element" => stats(nil, nil, 7), "map.key_value.key" => stats(nil, nil, 2),
        "map.key_value.value" => stats(nil, nil, 3), "map_int.key_value.key" => stats(nil, nil, 2),
        "map_int.key_value.value" => stats(nil, nil, 3), "struct.x" => stats(nil, nil, 3),
        "struct.s" => stats(nil, nil, 3), "deep.inner.n" => stats(nil, nil, 3),
        "deep.inner.tags.list.element" => stats(nil, nil, 5), "deep.flag" => stats(nil, nil, 2),
        "list_struct.list.element.id" => stats(nil, nil, 5), "list_struct.list.element.n" => stats(nil, nil, 5) },
      found.except("id", "after")
    )
  end

  # `bare` is a repeated INT32 at the top level: a leaf whose path is one
  # name, and a list all the same. The scalar columns on either side of
  # the lists keep their values, the UUID in `after` as a UUID.
  def test_legacy_lists_have_no_min_or_max
    found = statistics_of("legacy_list")

    assert_equal(
      { "id" => stats(0, 3, 0), "two_level.element" => stats(nil, nil, 2), "tuples.array.id" => stats(nil, nil, 2),
        "tuples.array.n" => stats(nil, nil, 3), "singles.singles_tuple.s" => stats(nil, nil, 3),
        "bare" => stats(nil, nil, 2),
        "after" => stats("00010203-0405-0607-0809-0a0b0c0d0e0f", "ffffffff-ffff-ffff-ffff-ffffffffffff", 0) },
      found
    )
  end

  def test_every_dotted_path_in_the_fixtures_without_a_dotted_name_has_no_min_or_max
    seen = 0
    %w[nested nested_rg legacy_list v2_zstd].each do |name|
      gen(name) do |f|
        f.row_groups.each do |group|
          group.columns.each do |chunk|
            next unless chunk.path.include?(".")

            assert_equal [nil, nil, false, false], chunk.statistics.to_h.values_at(:min, :max, :min_exact, :max_exact),
                         "#{name}: #{chunk.path}"
            seen += 1
          end
        end
      end
    end

    # 14 in nested, 7 in each of the four row groups of nested_rg, 4 in
    # legacy_list and 1 in v2_zstd.
    assert_equal 47, seen
  end

  # --- files without statistics ----------------------------------------

  def test_chunks_without_statistics
    gen("wide1000") do |f|
      chunks = f.row_groups[0].columns

      assert_equal 1000, chunks.size
      assert_equal [nil], chunks.map(&:statistics).uniq
      assert_equal %w[c0 c1 c999], chunks.values_at(0, 1, 999).map(&:path)
      assert_same chunks[999], f.row_groups[0]["c999"]
    end
    Parket.open(fixture("pyarrow", "null_type.parquet")) { |f| assert_nil f.row_groups[0].columns[0].statistics }
    Parket.open(StringIO.new(Handmade.deep(2))) do |f|
      assert_equal [["flat", nil], ["deep.g.v", nil], ["tail", nil]],
                   f.row_groups[0].columns.map { |chunk| [chunk.path, chunk.statistics] }
    end
  end

  # pyarrow writes no statistics for INT96 timestamps.
  def test_int96_column_without_statistics
    Parket.open(fixture("pyarrow", "ts_int96.parquet")) do |f|
      chunk = f.row_groups[0]["c"]

      assert_equal :int96, chunk.physical_type
      assert_nil chunk.statistics
    end
  end

  # --- pruning ---------------------------------------------------------

  # The example of Reader#row_groups, word for word. rg8.parquet has ids
  # up to 999, so no row group can hold a match.
  def test_pruning_example
    rg8 do |f|
      rows = []
      groups = f.row_groups.select { |g| g["id"].statistics.max >= 1_500_000 }.map(&:index)
      f.each_row(row_groups: groups) { |row| rows << row }

      assert_empty groups
      assert_empty rows
    end
  end

  def test_pruning_by_an_integer
    rg8 do |f|
      groups = f.row_groups.select { |g| g["id"].statistics.max >= 600 }.map(&:index)
      ids = []
      f.each_row(row_groups: groups, columns: ["id"]) { |row| ids << row["id"] }

      assert_equal [4, 5, 6, 7], groups
      assert_equal (500..999).to_a, ids
      assert_equal (600..999).to_a, ids.select { |id| id >= 600 }
      assert_equal 500, f.each_row(row_groups: groups).size
    end
  end

  def test_pruning_by_a_range_of_dates
    rg8 do |f|
      wanted = Date.new(1970, 9, 1)..Date.new(1971, 2, 1)
      groups = f.row_groups.select do |g|
        statistics = g["d"].statistics
        statistics.max >= wanted.begin && statistics.min <= wanted.end
      end.map(&:index)

      assert_equal [1, 2, 3], groups
      found = f.column("d", row_groups: groups).to_a.compact.select { |date| wanted.cover?(date) }

      assert_equal f.column("d").to_a.compact.select { |date| wanted.cover?(date) }, found
      assert_equal 142, found.size
    end
  end

  # A chunk of nothing but nulls has no largest value, and a file need not
  # state any: the row group is then kept, not dropped.
  def test_pruning_where_statistics_are_missing
    rg8 do |f|
      groups = f.row_groups.select do |g|
        max = g["sparse"].statistics&.max
        max.nil? || max >= 700
      end.map(&:index)

      assert_equal [0, 2, 4, 5, 6, 7], groups
    end
    gen("wide1000") do |f|
      assert_equal [0], f.row_groups.select { |g| (g["c7"].statistics&.max || 1) >= 1 }.map(&:index)
    end
  end

  # --- frozen, memoized, and good after close --------------------------

  def test_everything_is_frozen
    %w[rg8 primitives decimals temporal uuid misc nested].each do |name|
      groups = gen(name, &:row_groups)

      assert_predicate groups, :frozen?, name
      assert Ractor.shareable?(groups), name
      groups.each do |group|
        assert_predicate group, :frozen?, name
        assert_predicate group.columns, :frozen?, name
        group.columns.each do |chunk|
          assert_predicate chunk, :frozen?, chunk.path
          assert_predicate chunk.path, :frozen?, chunk.path
          assert_predicate chunk.encodings, :frozen?, chunk.path
          assert_predicate chunk.statistics, :frozen?, chunk.path
          assert_predicate chunk.statistics.min, :frozen?, chunk.path
          assert_predicate chunk.statistics.max, :frozen?, chunk.path
        end
      end
    end
  end

  # A Time or a Date that could be changed in place would change for
  # everyone who asks the reader for its row groups.
  def test_dates_and_times_cannot_be_changed_in_place
    time = statistics_of("temporal")["ts_us"].max
    date = statistics_of("temporal")["date"].max

    assert_raises(FrozenError) { time.localtime }
    assert_raises(FrozenError) { date.instance_variable_set(:@note, 1) }
    assert_equal Time.utc(9999, 12, 31, 23, 59, 59, 999_999), time
    assert_equal "9999-12-31 23:59:59.999999 UTC", time.getutc.inspect
    assert_raises(FrozenError) { rg8(&:row_groups) << nil }
    assert_raises(FrozenError) { rg8(&:row_groups)[0].columns.clear }
    assert_raises(FrozenError) { rg8(&:row_groups)[0]["s"].encodings << :plain }
  end

  def test_row_groups_are_built_once
    rg8 do |f|
      first = f.row_groups

      assert_same first, f.row_groups
      assert_same first[3], f.row_groups[3]
    end
  end

  # A frozen reader has nowhere to keep them, and builds them each time.
  def test_row_groups_of_a_frozen_reader
    reader = Parket.open(fixture("gen", "rg8.parquet")).freeze

    assert_equal reader.row_groups, reader.row_groups
    refute_same reader.row_groups, reader.row_groups
    assert_equal 8, reader.row_groups.size
  ensure
    reader&.close
  end

  def test_row_groups_of_two_readers_are_equal
    assert_equal rg8(&:row_groups), rg8(&:row_groups)
    assert_equal rg8 { |f| f.row_groups[0].hash }, rg8 { |f| f.row_groups[0].hash }
    refute_equal rg8 { |f| f.row_groups[0] }, rg8 { |f| f.row_groups[1] }
  end

  def test_row_groups_after_close
    reader = Parket.open(fixture("gen", "rg8.parquet"))
    groups = reader.row_groups
    reader.close

    error = assert_raises(Parket::ClosedError) { reader.row_groups }
    assert_equal "reader is closed", error.message
    # What was handed out holds nothing of the reader.
    assert_equal stats(875, 999, 0), groups[7]["id"].statistics
    assert_equal [4, 5, 6, 7], groups.select { |g| g["id"].statistics.max >= 600 }.map(&:index)
  end

  def test_row_groups_of_a_reader_closed_before_it_was_asked
    reader = Parket.open(fixture("gen", "rg8.parquet"))
    reader.close

    error = assert_raises(Parket::ClosedError) { reader.row_groups }
    assert_equal "reader is closed", error.message
    native = assert_raises(Parket::ClosedError) { reader.__send__(:_row_groups) }
    assert_equal "reader is closed", native.message
  end

  def test_native_entry_point_is_private
    rg8 do |f|
      assert_raises(NoMethodError) { f._row_groups }
      refute_includes f.public_methods, :_row_groups
    end
    assert_raises(NoMethodError) { Parket::RowGroup.from_native([], []) }
    assert_raises(NoMethodError) { Parket::ColumnChunk.from_native("a", :int32, [], {}) }
    assert_raises(NoMethodError) { Parket::Statistics.from_native([]) }
  end

  def test_predicates_of_statistics
    exact = stats(1, 2, 0)
    bound = stats("a", "b", 0, min_exact: false, max_exact: false)

    assert_predicate exact, :min_exact?
    assert_predicate exact, :max_exact?
    refute_predicate bound, :min_exact?
    refute_predicate bound, :max_exact?
    assert_equal %i[min max null_count distinct_count min_exact max_exact], Parket::Statistics.members
    assert_equal %i[path physical_type compression encodings num_values compressed_size uncompressed_size statistics],
                 Parket::ColumnChunk.members
  end

  def test_row_groups_from_every_kind_of_source
    path = fixture("gen", "rg8.parquet")
    expected = Parket.open(path, &:row_groups)

    assert_equal expected, File.open(path, "rb") { |file| Parket.open(file, &:row_groups) }
    assert_equal expected, Parket.open(StringIO.new(File.binread(path)), &:row_groups)
    assert_equal expected, Parket.open(path, threads: 0, &:row_groups)
  end

  def test_row_groups_inside_a_scan_and_from_threads
    rg8 do |f|
      seen = []
      f.each_batch(size: 125, columns: ["id"]) do |cols|
        seen << [f.row_groups[seen.size]["id"].statistics.min, cols["id"][0]]
      end

      assert_equal [[0, 0], [125, 125], [250, 250], [375, 375], [500, 500], [625, 625], [750, 750], [875, 875]], seen
      results = Array.new(8) { Thread.new { f.row_groups.map { |g| g["id"].statistics.max } } }.map(&:value)

      assert_equal [[124, 249, 374, 499, 624, 749, 874, 999]], results.uniq
    end
  end

  # --- statistics a writer can state, and no checked-in file does ------

  # A file of one row group and one row, written byte by byte, whose
  # columns state whatever statistics a test wants. Every column is
  # REQUIRED and holds one PLAIN value, so the file also scans.
  module Stated
    T = Handmade::Thrift

    BOOLEAN = 0
    INT32 = 1
    INT64 = 2
    INT96 = 3
    DOUBLE = 5
    BYTE_ARRAY = 6
    FIXED = 7

    # Converted types.
    UTF8 = 0
    DECIMAL = 5
    DATE = 6
    TIME_MICROS = 8
    TIMESTAMP_MILLIS = 9
    UINT_32 = 13
    UINT_64 = 14
    INT_8 = 15

    module_function

    def i32(number) = [number].pack("l<")
    def i64(number) = [number].pack("q<")
    def double(number) = [number].pack("E")
    def bytes(text) = [text.bytesize].pack("V") + text.b

    # A Thrift bool has no value: its type says which it is.
    def flag(value) = [value ? 1 : 2, "".b]

    # An empty struct, which is what a union member without fields is.
    def marker = [T::STRUCT, "\0".b]

    # The fields of a Statistics struct. With +old+ the two values go in
    # the fields writers used before the format gave each type an order.
    def statistics(min: nil, max: nil, old: false, null_count: 0, distinct_count: nil, min_exact: nil, max_exact: nil)
      fields = []
      fields << [1, *T.string(max)] if old && max
      fields << [2, *T.string(min)] if old && min
      fields << [3, *T.i64(null_count)] if null_count
      fields << [4, *T.i64(distinct_count)] if distinct_count
      fields << [5, *T.string(max)] if !old && max
      fields << [6, *T.string(min)] if !old && min
      fields << [7, *flag(max_exact)] unless max_exact.nil?
      fields << [8, *flag(min_exact)] unless min_exact.nil?
      fields
    end

    # +value+ is the column's one value in PLAIN encoding.
    def column(name, type, value, statistics = nil, **annotations)
      { name:, type:, value: value.b, statistics:, **annotations }
    end

    # +orders+ is one ColumnOrder per column, as the id of its union
    # member: 1 is the order the type defines. +size+ replaces the size
    # every chunk states.
    def file(columns, orders: nil, size: nil)
      body = "PAR1".b
      chunks = columns.map { |column| chunk(column, body, size) }
      root = T.struct([[4, *T.string("schema")], [5, *T.i32(columns.size)]])
      schema = [root] + columns.map { |column| element(column) }
      row_group = T.struct([[1, *T.list(T::STRUCT, chunks)], [2, *T.i64(body.bytesize - 4)], [3, *T.i64(1)]])
      footer = [[1, *T.i32(1)], [2, *T.list(T::STRUCT, schema)], [3, *T.i64(1)], [4, *T.list(T::STRUCT, [row_group])],
                [6, *T.string("stated")]]
      footer << [7, *T.list(T::STRUCT, orders.map { |order| T.struct([[order, *marker]]) })] if orders
      footer = T.struct(footer)
      body << footer << [footer.bytesize].pack("V") << "PAR1"
    end

    # Appends the column's page to +body+ and returns its ColumnChunk.
    def chunk(column, body, size)
      payload = column[:value]
      header = T.struct([[1, *T.i32(0)], [2, *T.i32(payload.bytesize)], [3, *T.i32(payload.bytesize)],
                         [5, *T.nested([[1, *T.i32(1)], [2, *T.i32(0)], [3, *T.i32(3)], [4, *T.i32(3)]])]])
      offset = body.bytesize
      body << header << payload
      size ||= header.bytesize + payload.bytesize
      meta = [[1, *T.i32(column[:type])], [2, *T.list(T::I32, [T.zigzag(0), T.zigzag(3)])],
              [3, *T.list(T::BINARY, [T.varint(column[:name].bytesize) + column[:name].b])], [4, *T.i32(0)],
              [5, *T.i64(1)], [6, *T.i64(size)], [7, *T.i64(size)], [9, *T.i64(offset)]]
      meta << [12, *T.nested(column[:statistics])] if column[:statistics]
      T.struct([[2, *T.i64(offset)], [3, *T.nested(meta)]])
    end

    def element(column)
      fields = [[1, *T.i32(column[:type])]]
      fields << [2, *T.i32(column[:length])] if column[:length]
      fields << [3, *T.i32(Handmade::REQUIRED)] << [4, *T.string(column[:name])]
      fields << [6, *T.i32(column[:converted])] if column[:converted]
      fields << [7, *T.i32(column[:scale])] if column[:scale]
      fields << [8, *T.i32(column[:precision])] if column[:precision]
      fields << [10, *T.nested(column[:logical])] if column[:logical]
      T.struct(fields)
    end
  end

  S = Stated

  # The schema, the rows and the statistics by path of a Stated file.
  def stated(columns, **)
    Parket.open(StringIO.new(S.file(columns, **))) do |f|
      [f.schema.to_s, f.each_row.to_a, f.row_groups[0].columns.to_h { |chunk| [chunk.path, chunk.statistics] }]
    end
  end

  # Writers from before the format gave every type an order compared
  # everything as signed, and stated the result in fields of their own.
  # For an unsigned integer and for bytes that is another order than the
  # values have, and a row group skipped on such a value loses rows.
  def test_values_in_the_old_fields_count_only_where_signed_order_is_the_order
    old = ->(min, max) { S.statistics(min:, max:, old: true) }
    schema, rows, found = stated([
      S.column("signed", S::INT32, S.i32(5), old[S.i32(-3), S.i32(7)]),
      S.column("wide", S::INT64, S.i64(5), old[S.i64(-3), S.i64(7)]),
      S.column("real", S::DOUBLE, S.double(0.5), old[S.double(-1.5), S.double(2.5)]),
      S.column("truth", S::BOOLEAN, "\x01", old["\x00", "\x01"]),
      S.column("day", S::INT32, S.i32(0), old[S.i32(-1), S.i32(1)], converted: S::DATE),
      S.column("unsigned", S::INT32, S.i32(5), old[S.i32(-3), S.i32(7)], converted: S::UINT_32),
      S.column("unsigned_wide", S::INT64, S.i64(5), old[S.i64(-3), S.i64(7)], converted: S::UINT_64),
      S.column("text", S::BYTE_ARRAY, S.bytes("b"), old["a", "c"], converted: S::UTF8),
      S.column("blob", S::BYTE_ARRAY, S.bytes("b"), old["a", "c"]),
      S.column("fixed", S::FIXED, "bb", old["aa", "cc"], length: 2),
      S.column("amount", S::FIXED, "\x00\x01", old["\xFF\xFF", "\x00\x02"], length: 2, converted: S::DECIMAL,
                                                                           scale: 1, precision: 4)
    ])

    assert_equal "signed: int32 not null\nwide: int64 not null\nreal: float64 not null\ntruth: boolean not null\n" \
                 "day: date not null\nunsigned: uint32 not null\nunsigned_wide: uint64 not null\n" \
                 "text: string not null\nblob: binary not null\nfixed: fixed_binary(2) not null\n" \
                 "amount: decimal(4, 1) not null", schema
    assert_equal [{ "signed" => 5, "wide" => 5, "real" => 0.5, "truth" => true, "day" => Date.new(1970, 1, 1),
                    "unsigned" => 5, "unsigned_wide" => 5, "text" => "b", "blob" => "b".b, "fixed" => "bb".b,
                    "amount" => BigDecimal("0.1") }], rows
    assert_equal(
      { "signed" => stats(-3, 7, 0), "wide" => stats(-3, 7, 0), "real" => stats(-1.5, 2.5, 0),
        "truth" => stats(false, true, 0), "day" => stats(Date.new(1969, 12, 31), Date.new(1970, 1, 2), 0),
        "unsigned" => stats(nil, nil, 0), "unsigned_wide" => stats(nil, nil, 0), "text" => stats(nil, nil, 0),
        "blob" => stats(nil, nil, 0), "fixed" => stats(nil, nil, 0), "amount" => stats(nil, nil, 0) },
      found
    )
  end

  # The same values in the fields that have the order of the type.
  def test_values_in_the_current_fields_count_for_every_type
    now = ->(min, max) { S.statistics(min:, max:, min_exact: true, max_exact: true) }
    _schema, _rows, found = stated([
      S.column("unsigned", S::INT32, S.i32(5), now[S.i32(1), S.i32(-3)], converted: S::UINT_32),
      S.column("unsigned_wide", S::INT64, S.i64(5), now[S.i64(1), S.i64(-3)], converted: S::UINT_64),
      S.column("text", S::BYTE_ARRAY, S.bytes("b"), now["a", "é"], converted: S::UTF8),
      S.column("blob", S::BYTE_ARRAY, S.bytes("b"), now["a", "\xFF"]),
      S.column("fixed", S::FIXED, "bb", now["aa", "\xFF\xFF"], length: 2),
      S.column("amount", S::FIXED, "\x00\x01", now["\xFF\xFF", "\x00\x02"], length: 2, converted: S::DECIMAL,
                                                                           scale: 1, precision: 4)
    ])

    assert_equal(
      { "unsigned" => stats(1, 4_294_967_293, 0), "unsigned_wide" => stats(1, 18_446_744_073_709_551_613, 0),
        "text" => stats("a", "é", 0), "blob" => stats("a".b, "\xFF".b, 0), "fixed" => stats("aa".b, "\xFF\xFF".b, 0),
        "amount" => stats(BigDecimal("-0.1"), BigDecimal("0.2"), 0) },
      found
    )
  end

  # A file may name an order for a column that this version of the format
  # does not have. Its values are then in no order parket knows.
  def test_values_in_an_order_the_format_does_not_have
    columns = [S.column("known", S::INT32, S.i32(5), S.statistics(min: S.i32(-3), max: S.i32(7))),
               S.column("unknown", S::INT32, S.i32(5), S.statistics(min: S.i32(-3), max: S.i32(7)))]
    _schema, rows, found = stated(columns, orders: [1, 9])

    assert_equal [{ "known" => 5, "unknown" => 5 }], rows
    assert_equal({ "known" => stats(-3, 7, 0), "unknown" => stats(nil, nil, 0) }, found)
    assert_equal({ "known" => stats(-3, 7, 0), "unknown" => stats(-3, 7, 0) }, stated(columns, orders: [1, 1])[2])
  end

  # A long string is cut short in the statistics, and what is left only
  # bounds the values. A writer says so; one that says nothing is not
  # taken to have said "exact".
  def test_values_that_are_bounds
    text = lambda do |name, **flags|
      S.column(name, S::BYTE_ARRAY, S.bytes("bb"), S.statistics(min: "a", max: "c", **flags), converted: S::UTF8)
    end
    _schema, _rows, found = stated([
      text["cut", min_exact: false, max_exact: false], text["whole", min_exact: true, max_exact: true],
      text["mixed", min_exact: true, max_exact: false], text["silent"]
    ])

    assert_equal(
      { "cut" => stats("a", "c", 0, min_exact: false, max_exact: false), "whole" => stats("a", "c", 0),
        "mixed" => stats("a", "c", 0, max_exact: false),
        "silent" => stats("a", "c", 0, min_exact: false, max_exact: false) },
      found
    )
  end

  def test_counts_a_writer_may_state_or_not
    _schema, _rows, found = stated([
      S.column("both", S::INT32, S.i32(5),
               S.statistics(min: S.i32(1), max: S.i32(9), null_count: 4, distinct_count: 3)),
      S.column("neither", S::INT32, S.i32(5), S.statistics(min: S.i32(1), max: S.i32(9), null_count: nil)),
      S.column("counts_only", S::INT32, S.i32(5), S.statistics(null_count: 2**40, distinct_count: 0)),
      S.column("nothing", S::INT32, S.i32(5), S.statistics(null_count: nil)),
      S.column("none", S::INT32, S.i32(5))
    ])

    assert_equal(
      { "both" => stats(1, 9, 4, distinct_count: 3), "neither" => stats(1, 9, nil),
        "counts_only" => stats(nil, nil, 1_099_511_627_776, distinct_count: 0), "nothing" => stats(nil, nil, nil),
        "none" => nil },
      found
    )
  end

  # Statistics are the writer's word, and a writer can state a value its
  # column cannot hold. Such a value is left out: it is not turned into
  # something else, and it does not take the file's other statistics with
  # it.
  def test_values_that_are_no_value_of_the_column
    nan = S.double(Float::NAN)
    exact = ->(min, max) { S.statistics(min:, max:, min_exact: true, max_exact: true) }
    money = { converted: S::DECIMAL, scale: 2, precision: 10 }
    _schema, rows, found = stated([
      # An INT8 column below -128.
      S.column("tiny", S::INT32, S.i32(5), exact[S.i32(-129), S.i32(127)], converted: S::INT_8),
      S.column("nan", S::DOUBLE, S.double(1.5), exact[S.double(1.5), nan]),
      S.column("nans", S::DOUBLE, S.double(1.5), exact[nan, nan]),
      # A float16 column: -1.0 and a NaN.
      S.column("half", S::FIXED, [0x3C00].pack("v"), exact[[0xBC00].pack("v"), [0x7E00].pack("v")],
               length: 2, logical: [[15, *S.marker]]),
      # A string cut after two of the three bytes of a character.
      S.column("cut", S::BYTE_ARRAY, S.bytes("b"), exact["a", "\xE6\x97"], converted: S::UTF8),
      S.column("width", S::FIXED, "abc", exact["ab", "abcd"], length: 3),
      # A 128-bit decimal in 17 bytes, and one in none.
      S.column("long", S::BYTE_ARRAY, S.bytes("\x01"), exact["\xFF", "\x7F" * 17], **money),
      S.column("empty", S::BYTE_ARRAY, S.bytes("\x01"), exact["", "\x00\x80"], **money),
      # A time of day in microseconds that 64 bits of nanoseconds cannot count.
      S.column("clock", S::INT64, S.i64(0), exact[S.i64(5), S.i64(2**62)], converted: S::TIME_MICROS),
      S.column("stamp96", S::INT96, "\0" * 12, exact["\0" * 12, "\0" * 12])
    ])

    assert_equal 1, rows.size
    assert_equal(
      { "tiny" => stats(nil, 127, 0), "nan" => stats(1.5, nil, 0), "nans" => stats(nil, nil, 0),
        "half" => stats(-1.0, nil, 0), "cut" => stats("a", nil, 0), "width" => stats(nil, nil, 0),
        "long" => stats(BigDecimal("-0.01"), nil, 0), "empty" => stats(nil, BigDecimal("1.28"), 0),
        "clock" => stats(5000, nil, 0), "stamp96" => stats(nil, nil, 0) },
      found
    )
  end

  # One millisecond before the epoch is second -1 plus 999 ms, as in a cell.
  def test_timestamp_before_the_epoch
    ends = S.statistics(min: S.i64(-1), max: S.i64(1500))
    _schema, _rows, found = stated([S.column("stamp", S::INT64, S.i64(0), ends, converted: S::TIMESTAMP_MILLIS)])

    assert_equal stats(Time.utc(1969, 12, 31, 23, 59, 59, 999_000), Time.utc(1970, 1, 1, 0, 0, 1, 500_000), 0),
                 found["stamp"]
    assert_equal [999_000_000, 500_000_000], [found["stamp"].min.nsec, found["stamp"].max.nsec]
    assert_predicate found["stamp"].min, :utc?
  end

  # Sizes are passed on as the file states them, even where they cannot be
  # true. The sum of a row group's chunks stops at the largest Integer the
  # file's own fields can hold instead of wrapping round.
  def test_sizes_a_file_cannot_have
    columns = [S.column("a", S::INT32, S.i32(5)), S.column("b", S::INT32, S.i32(5))]
    huge = Parket.open(StringIO.new(S.file(columns, size: (2**63) - 1)), &:row_groups)

    assert_equal [(2**63) - 1, (2**63) - 1], huge[0].columns.map(&:compressed_size)
    assert_equal [(2**63) - 1, (2**63) - 1], huge[0].columns.map(&:uncompressed_size)
    assert_equal (2**63) - 1, huge[0].compressed_size

    negative = Parket.open(StringIO.new(S.file(columns, size: -5)), &:row_groups)

    assert_equal [-5, -5], negative[0].columns.map(&:compressed_size)
    assert_equal(-10, negative[0].compressed_size)
  end

  # A negative null count is one arrow-rs refuses at open, like any other
  # footer it cannot make sense of.
  def test_statistics_arrow_rejects_fail_the_open
    bytes = S.file([S.column("a", S::INT32, S.i32(5), S.statistics(null_count: -1))])

    error = assert_raises(Parket::FormatError) { Parket.open(StringIO.new(bytes)) }
    assert_equal "Statistics null count is negative -1", error.message
  end

  # --- the GC, and the end of the stack --------------------------------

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

  # ARGV: a file. Asks for its row groups at every level of a recursion
  # that ends when the stack runs out, and reports what each attempt ended
  # in. Every level is a C function calling back into Ruby, which is what
  # uses up the machine stack: a Ruby method that calls itself does not.
  # `shifted` and the three attempts are those of NESTED_SCANS.
  ROW_GROUPS_AT_EVERY_DEPTH = <<~'RUBY'
    require "parket"

    def nest(reader)
      [nil].each do
        reader.__send__(:_row_groups)
        nest(reader)
      end
    end

    def shifted(levels, &block)
      return yield if levels.zero?

      [nil].each { shifted(levels - 1, &block) }
    end

    def attempts(reader)
      (0..15).flat_map do |levels|
        Array.new(3) do
          shifted(levels) { nest(reader) }
          "returned"
        rescue SystemStackError
          "SystemStackError"
        end
      end
    end

    Parket.open(ARGV[0]) do |reader|
      stacks = {
        "main" => attempts(reader),
        "thread" => Thread.new { attempts(reader) }.value,
        "fiber" => Fiber.new { attempts(reader) }.resume
      }
      stacks.each do |stack, outcomes|
        puts "#{stack}: #{outcomes.tally.map { |outcome, count| "#{outcome} x#{count}" }.join(", ")}"
      end
      puts "then #{reader.row_groups[0].columns.size} column chunks"
    end
  RUBY

  # Describing the row groups is a native call, and one made where the
  # stack is about to run out has to end in a SystemStackError, every
  # time, in a process that lives on; see
  # ControlFlowTest#test_running_out_of_stack_in_nested_scans_raises_every_time
  # for what happens otherwise. Scans nested in scans do not get there:
  # each stops a good way short of the end. This recursion goes on until
  # Ruby itself gives up, and asks for the row groups at every level.
  #
  # The call needs little enough stack today to be safe even without the
  # check the extension makes on entry. With a 64 KiB frame put into it,
  # this test passes with that check and the child dies without it.
  def test_running_out_of_stack_while_describing_row_groups_raises_every_time
    files = { "uuid.parquet" => 3, "nested.parquet" => 16 }
    runs = files.keys.map { |file| start_ruby(ROW_GROUPS_AT_EVERY_DEPTH, fixture("gen", file), rlimit_stack: 2 << 20) }
                .map { |child| finish_ruby(child) }

    files.zip(runs) do |(file, chunks), (output, status)|
      assert_predicate status, :success?, "#{file}: #{status.inspect} #{output}"
      assert_equal "main: SystemStackError x48\nthread: SystemStackError x48\n" \
                   "fiber: SystemStackError x48\nthen #{chunks} column chunks\n", output, file
    end
  end
end
