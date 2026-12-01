# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# The options of Parket.write, and what the writer decides by itself: a
# bad option raises before anything is created; a good one shows in the
# file, read back through Parket.open (the codec, the rows of each row
# group, the statistics, the encoding of each column chunk); and where
# the rows are cut into row groups and hand-offs depends on the rows and
# the options alone, not on how the rows were appended.
class WritePolicyTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def with_tuning(**settings)
    previous = Parket.__send__(:_write_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_write_tuning, **previous) if previous
  end

  def read_rows
    Parket.open(@out) { |f| f.each_row(as: :array).to_a }
  end

  # The row groups of the file at the destination, as a reader has them.
  def row_groups
    Parket.open(@out, &:row_groups)
  end

  # The encodings of every column chunk: one Hash of path to encodings
  # per row group.
  def encodings
    row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.encodings] } }
  end

  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(10) { |index| [index, "name-#{index}"] }.freeze

  SHAPES = {
    "<<" => ->(w, rows) { rows.each { |row| w << row } },
    "append_rows" => ->(w, rows) { w.append_rows(rows) },
    "append_rows in slices of 7" => ->(w, rows) { rows.each_slice(7) { |slice| w.append_rows(slice) } },
    "append_batch of a Hash" => lambda { |w, rows|
      w.append_batch(w.schema.names.each_with_index.to_h { |name, index| [name, rows.map { |row| row[index] }] })
    },
    "append_batch of Arrays in slices of 13" => lambda { |w, rows|
      rows.each_slice(13) { |slice| w.append_batch(Array.new(w.schema.size) { |index| slice.map { |row| row[index] } }) }
    }
  }.freeze

  # Asserts that the call raises +error_class+ with +message+ before a
  # file, or the beginning of one, exists.
  def assert_refused(error_class, message, schema: SCHEMA, **options)
    error = assert_raises(error_class) { Parket.write(@out, schema:, **options) { flunk "the block ran" } }

    assert_equal message, error.message
    assert_empty Dir.children(@dir)
  end

  # --- compression -----------------------------------------------------

  def test_the_default_codec_is_zstd
    Parket.write(@out, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_equal [%i[zstd zstd]], row_groups.map { |group| group.columns.map(&:compression) }
  end

  def test_every_codec_as_a_symbol_and_as_a_string
    %i[zstd snappy gzip brotli lz4_raw uncompressed].each do |codec|
      [codec, codec.to_s].each do |compression|
        file = Parket.write(@out, schema: SCHEMA, compression:) { |w| w.append_rows(ROWS) }

        assert_equal [codec, codec], file.row_groups[0].columns.map(&:compression)
        assert_equal [codec, codec], row_groups[0].columns.map(&:compression)
        assert_equal ROWS, read_rows
      end
    end
  end

  # A column of one repeated value: what a codec makes of it shows in the
  # size of its chunk.
  def test_the_codec_is_applied
    rows = Array.new(20_000) { |index| [index, "the same text in every row"] }
    sizes = %i[uncompressed snappy zstd gzip brotli lz4_raw].to_h do |compression|
      file = Parket.write(@out, schema: SCHEMA, compression:, dictionary: false) { |w| w.append_rows(rows) }
      chunk = file.row_groups[0]["name"]

      assert_equal 20_000 * 30, chunk.uncompressed_size - (chunk.uncompressed_size % 1000), compression
      [compression, chunk.compressed_size]
    end

    assert_operator sizes[:uncompressed], :>=, 600_000
    sizes.except(:uncompressed).each { |compression, size| assert_operator size, :<, 60_000, compression }
  end

  def test_a_compression_level
    rows = Array.new(20_000) { |index| [index, "text #{index % 977} of #{index % 13}"] }
    sizes = { zstd: [1, 19, -5], gzip: [1, 9, 0], brotli: [0, 11, 5] }.to_h do |compression, levels|
      [compression, levels.map do |compression_level|
        file = Parket.write(@out, schema: SCHEMA, compression:, compression_level:, dictionary: false) do |w|
          w.append_rows(rows)
        end

        assert_equal rows, read_rows
        file.row_groups[0]["name"].compressed_size
      end]
    end

    # The higher level is the smaller chunk, and the lowest the largest.
    sizes.each_value do |(low, high, other)|
      assert_operator high, :<, low
      assert_operator other, :>, high
    end
    # No level is level 1 for zstd, as the default of the codec has it.
    default = Parket.write(@out, schema: SCHEMA, dictionary: false) { |w| w.append_rows(rows) }

    assert_equal sizes[:zstd][0], default.row_groups[0]["name"].compressed_size
  end

  def test_bad_compression
    assert_refused ArgumentError, "compression :lz4 is not written; write :lz4_raw", compression: :lz4
    assert_refused ArgumentError, "compression :lz4 is not written; write :lz4_raw", compression: "lz4"
    codecs = "the codecs are :zstd, :snappy, :gzip, :brotli, :lz4_raw, :uncompressed"
    assert_refused ArgumentError, "unknown compression :lzo; #{codecs}", compression: :lzo
    assert_refused ArgumentError, "unknown compression \"ZSTD\"; #{codecs}", compression: "ZSTD"
    assert_refused ArgumentError, "unknown compression :none; #{codecs}", compression: :none
    assert_refused TypeError, "compression must be a Symbol or a String, got NilClass", compression: nil
    assert_refused TypeError, "compression must be a Symbol or a String, got Integer", compression: 1
    assert_refused TypeError, "compression must be a Symbol or a String, got TrueClass", compression: true
  end

  def test_bad_compression_levels
    assert_refused ArgumentError, "compression_level must be from -131072 to 22 for zstd, got 23", compression_level: 23
    assert_refused ArgumentError, "compression_level must be from -131072 to 22 for zstd, got -131073",
                   compression: :zstd, compression_level: -131_073
    assert_refused ArgumentError, "compression_level must be from 0 to 9 for gzip, got 10",
                   compression: :gzip, compression_level: 10
    assert_refused ArgumentError, "compression_level must be from 0 to 9 for gzip, got -1",
                   compression: :gzip, compression_level: -1
    assert_refused ArgumentError, "compression_level must be from 0 to 11 for brotli, got 12",
                   compression: "brotli", compression_level: 12
    assert_refused ArgumentError, "compression_level must be from -131072 to 22 for zstd, got #{2**70}",
                   compression_level: 2**70
    %i[snappy lz4_raw uncompressed].each do |compression|
      assert_refused ArgumentError, "compression_level: #{compression} has no levels, got 1",
                     compression:, compression_level: 1
    end
    assert_refused TypeError, "compression_level must be an Integer, got String", compression_level: "3"
    assert_refused TypeError, "compression_level must be an Integer, got Float", compression_level: 3.0
  end

  # --- row groups by rows ----------------------------------------------

  # Exactly as many rows as asked for in every row group but the last,
  # however the rows are appended.
  def test_row_groups_have_the_rows_asked_for
    rows = Array.new(100) { |index| [index, "name-#{index}"] }
    { 1 => [1] * 100, 7 => ([7] * 14) + [2], 33 => [33, 33, 33, 1], 50 => [50, 50], 99 => [99, 1], 100 => [100],
      101 => [100], 2**70 => [100] }.each do |row_group_rows, expected|
      SHAPES.each do |shape, append|
        file = Parket.write(@out, schema: SCHEMA, row_group_rows:) { |w| append.call(w, rows) }

        assert_equal expected, file.row_groups.map(&:num_rows), "#{row_group_rows} rows, #{shape}"
        assert_equal expected, row_groups.map(&:num_rows), "#{row_group_rows} rows, #{shape}"
        assert_equal expected.size, file.num_row_groups
        assert_equal rows, read_rows
      end
    end
  end

  def test_row_groups_of_the_default_size
    rows = Array.new(300_000) { |index| [index, nil] }
    file = Parket.write(@out, schema: SCHEMA) { |w| w.append_rows(rows) }

    assert_equal [131_072, 131_072, 37_856], file.row_groups.map(&:num_rows)
    Parket.open(@out) { |f| assert_equal (0...300_000).to_a, f.column("id").to_a }
  end

  def test_bad_row_group_rows
    assert_refused ArgumentError, "row_group_rows must be at least 1, got 0", row_group_rows: 0
    assert_refused ArgumentError, "row_group_rows must be at least 1, got -5", row_group_rows: -5
    assert_refused TypeError, "row_group_rows must be an Integer, got Float", row_group_rows: 1000.0
    assert_refused TypeError, "row_group_rows must be an Integer, got String", row_group_rows: "1000"
    assert_refused TypeError, "row_group_rows must be an Integer, got NilClass", row_group_rows: nil
  end

  # --- row groups by bytes ---------------------------------------------

  # A row of this file is a required string of 100 bytes: 104 raw bytes,
  # its text and its offset. Ten rows are handed off at a time, and a row
  # group ends at the first hand-off that brings it to the limit: 3000
  # bytes are reached by the third, at thirty rows.
  def test_row_groups_end_at_the_hand_off_that_reaches_the_bytes_asked_for
    rows = Array.new(100) { |index| [format("%0100d", index)] }
    with_tuning(handoff_rows: 10) do
      { 3000 => [30, 30, 30, 10], 1040 => [10] * 10, 1041 => [20] * 5, 1 => [10] * 10, 10_400 => [100],
        10_401 => [100] }.each do |row_group_bytes, expected|
        SHAPES.each do |shape, append|
          file = Parket.write(@out, schema: { s: "string not null" }, row_group_bytes:) { |w| append.call(w, rows) }

          assert_equal expected, file.row_groups.map(&:num_rows), "#{row_group_bytes} bytes, #{shape}"
          assert_equal rows, read_rows
        end
      end
    end
  end

  # What counts are the values before they are encoded: an int64 is 8
  # bytes, an int32 4, a float32 4 and a boolean 1, the byte it is held in
  # until it is encoded. Sixteen rows of these are 16 * 17 bytes: 272.
  def test_the_raw_bytes_of_fixed_width_values
    schema = { a: "int64 not null", b: :int32, c: "float32 not null", d: :boolean }
    rows = Array.new(160) { |index| [index, index, 0.5, true] }
    with_tuning(handoff_rows: 16) do
      { 272 => [16] * 10, 273 => [32] * 5, 544 => [32] * 5, 545 => [48, 48, 48, 16] }.each do |row_group_bytes, expected|
        file = Parket.write(@out, schema:, row_group_bytes:) { |w| w.append_rows(rows) }

        assert_equal expected, file.row_groups.map(&:num_rows), "#{row_group_bytes} bytes"
      end
    end
  end

  # Where a row group ends depends on the values, not on what the schema
  # says they might have been: a column that may hold nulls and holds
  # none counts what a column that may not does.
  def test_the_raw_bytes_do_not_depend_on_what_is_declared_nullable
    rows = Array.new(160) { |index| [index, index, 0.5, true, "s"] }
    nullable = { a: :int64, b: :int32, c: :float32, d: :boolean, e: :string }
    required = nullable.transform_values { |type| "#{type} not null" }
    with_tuning(handoff_rows: 16) do
      # Sixteen rows are 16 * 17 bytes of numbers and 16 * 5 of strings.
      { 352 => [16] * 10, 353 => [32] * 5, 1000 => [48, 48, 48, 16] }.each do |row_group_bytes, expected|
        [nullable, required].each do |schema|
          SHAPES.each do |shape, append|
            file = Parket.write(@out, schema:, row_group_bytes:) { |w| append.call(w, rows) }

            assert_equal expected, file.row_groups.map(&:num_rows), "#{row_group_bytes} bytes, #{shape}, #{schema[:a]}"
          end
        end
      end
    end
  end

  # The validity of a column counts a bit for every row of a hand-off in
  # which the column has a null, from the first row of the hand-off on,
  # and nothing in a hand-off in which it has none.
  def test_the_raw_bytes_of_validity_are_counted_where_there_is_a_null
    schema = { a: :int64, b: :int64 }
    # Hand-offs of sixteen rows, 256 bytes each. Column a has a null in
    # the hand-offs 2 and 3 (rows 32 to 63), column b in hand-off 3: two
    # bytes more for each column that has one.
    rows = Array.new(96) { |index| [index == 40 || index == 50 ? nil : index, index == 60 ? nil : index] }
    with_tuning(handoff_rows: 16) do
      # 256, 256, 258, 260, 256 and 256 bytes.
      { 256 => [16] * 6, 258 => [32, 16, 16, 32], 259 => [32, 32, 32], 516 => [48, 32, 16], 517 => [48, 48],
        770 => [48, 48], 771 => [64, 32], 1030 => [64, 32], 1031 => [80, 16] }.each do |row_group_bytes, expected|
        SHAPES.each do |shape, append|
          file = Parket.write(@out, schema:, row_group_bytes:) { |w| append.call(w, rows) }

          assert_equal expected, file.row_groups.map(&:num_rows), "#{row_group_bytes} bytes, #{shape}"
          assert_equal rows, read_rows
        end
      end
    end
  end

  # Whichever of the two limits comes first.
  def test_rows_and_bytes_together
    rows = Array.new(100) { |index| [format("%0100d", index)] }
    with_tuning(handoff_rows: 10) do
      file = Parket.write(@out, schema: { s: "string not null" }, row_group_rows: 25, row_group_bytes: 100_000) do |w|
        w.append_rows(rows)
      end

      assert_equal [25, 25, 25, 25], file.row_groups.map(&:num_rows)
      file = Parket.write(@out, schema: { s: "string not null" }, row_group_rows: 45, row_group_bytes: 3000) do |w|
        w.append_rows(rows)
      end

      # A hand-off ends with the row group, so the count of ten starts
      # over in each.
      assert_equal [30, 30, 30, 10], file.row_groups.map(&:num_rows)
    end
  end

  # With nothing tuned: megabyte strings are handed off as soon as a
  # column holds 8 MiB of them, eight at a time, and a row group of
  # 20 MiB ends with the third such hand-off.
  def test_megabyte_values_fill_a_row_group_by_its_bytes
    rows = Array.new(40) { |index| [(97 + (index % 26)).chr * (1 << 20)] }
    SHAPES.each do |shape, append|
      file = Parket.write(@out, schema: { s: "string not null" }, row_group_bytes: 20 << 20) { |w| append.call(w, rows) }

      assert_equal [24, 16], file.row_groups.map(&:num_rows), shape
    end
    assert_equal rows, read_rows
  end

  def test_bad_row_group_bytes
    assert_refused ArgumentError, "row_group_bytes must be at least 1, got 0", row_group_bytes: 0
    assert_refused ArgumentError, "row_group_bytes must be at least 1, got -1", row_group_bytes: -1
    assert_refused TypeError, "row_group_bytes must be an Integer, got Float", row_group_bytes: 1.5
    assert_refused TypeError, "row_group_bytes must be an Integer, got NilClass", row_group_bytes: nil
  end

  # --- statistics ------------------------------------------------------

  def test_statistics_are_written_unless_told_otherwise
    [{}, { statistics: true }].each do |options|
      Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(ROWS) }
      id, name = row_groups[0].columns.map(&:statistics)

      assert_equal [0, 9, 0], [id.min, id.max, id.null_count]
      assert_equal ["name-0", "name-9", 0], [name.min, name.max, name.null_count]
    end
    Parket.write(@out, schema: SCHEMA, statistics: false) { |w| w.append_rows(ROWS) }

    assert_equal [nil, nil], row_groups[0].columns.map(&:statistics)
    assert_equal ROWS, read_rows
  end

  def test_bad_statistics
    assert_refused TypeError, "statistics must be true or false, got NilClass", statistics: nil
    assert_refused TypeError, "statistics must be true or false, got Integer", statistics: 1
    assert_refused TypeError, "statistics must be true or false, got Symbol", statistics: :page
  end

  # --- the encoding of a column chunk ----------------------------------

  # Every column chunk is written with a dictionary, or in the direct
  # encoding of its type, by what its first values are. 5000 rows of:
  COLUMNS = {
    "rising" => ["int64 not null", ->(index) { index }],
    "rising_or_null" => ["int64", ->(index) { (index % 10).zero? ? nil : index }],
    "few_ints" => ["int32 not null", ->(index) { index % 7 }],
    "unique_strings" => ["string not null", ->(index) { "user-#{index}" }],
    "few_strings" => ["string not null", ->(index) { %w[alpha beta gamma][index % 3] }],
    "unique_floats" => ["float64 not null", ->(index) { index * 0.5 }],
    "few_floats" => ["float32 not null", ->(index) { (index % 4) * 0.5 }],
    "flags" => ["boolean not null", ->(index) { (index % 3).zero? }],
    "unique_bytes" => ["binary not null", ->(index) { [index].pack("N") }]
  }.freeze

  DICTIONARY = %i[plain rle_dictionary].freeze

  def columns_file(count = 5000, **options)
    rows = Array.new(count) { |index| COLUMNS.values.map { |_type, value| value.call(index) } }
    Parket.write(@out, schema: COLUMNS.transform_values(&:first), **options) { |w| w.append_rows(rows) }
    rows
  end

  def test_each_column_chunk_chooses_its_encoding_by_its_values
    rows = columns_file

    assert_equal [{
      # Integers that do not repeat: the differences between them.
      "rising" => [:delta_binary_packed],
      # A column with nulls also has their levels, which are RLE.
      "rising_or_null" => %i[rle delta_binary_packed],
      # Values that repeat: a dictionary, whose page is plain.
      "few_ints" => DICTIONARY,
      "few_strings" => DICTIONARY,
      "few_floats" => DICTIONARY,
      # Values that do not, of a type with nothing better: plain.
      "unique_strings" => [:plain],
      "unique_floats" => [:plain],
      "unique_bytes" => [:plain],
      # A boolean has no dictionary to be written with.
      "flags" => [:plain]
    }], encodings
    assert_equal rows, read_rows
  end

  # Fewer than 4096 rows say too little about a column of strings or of
  # bytes: it gets its dictionary, which falls back to plain if it grows
  # past a page. A column of numbers is judged by any number of rows.
  def test_a_short_chunk_of_strings_gets_a_dictionary
    columns_file(4095)

    assert_equal [{
      "rising" => [:delta_binary_packed], "rising_or_null" => %i[rle delta_binary_packed], "few_ints" => DICTIONARY,
      "unique_strings" => DICTIONARY, "few_strings" => DICTIONARY, "unique_floats" => [:plain],
      "few_floats" => DICTIONARY, "flags" => [:plain], "unique_bytes" => DICTIONARY
    }], encodings
    columns_file(4096)

    assert_equal [[:plain], [:plain]], encodings[0].values_at("unique_strings", "unique_bytes")
  end

  # More than one value in ten that repeats an earlier one, among the
  # first rows, makes a column of strings one for a dictionary.
  def test_strings_that_repeat_now_and_then
    schema = { s: "string not null" }
    { 10 => [:plain], 9 => DICTIONARY, 2 => DICTIONARY }.each do |every, expected|
      rows = Array.new(8192) { |index| [(index % every).zero? ? "again" : "value-#{index}"] }
      Parket.write(@out, schema:) { |w| w.append_rows(rows) }

      assert_equal [{ "s" => expected }], encodings, "one in #{every} repeats"
    end
  end

  # At most half of the values looked at distinct makes a column of
  # numbers one for a dictionary.
  def test_numbers_that_repeat
    schema = { n: "int64 not null" }
    { 4096 => [:delta_binary_packed], 2049 => [:delta_binary_packed], 1024 => DICTIONARY, 3 => DICTIONARY }
      .each do |distinct, expected|
      # Every fourth value is looked at: 2048 of these.
      rows = Array.new(8192) { |index| [(index / 4) % distinct] }
      Parket.write(@out, schema:) { |w| w.append_rows(rows) }

      assert_equal [{ "n" => expected }], encodings, "#{distinct} distinct values"
    end
  end

  # Nulls are no values: a column of mostly nulls is judged by the rest.
  def test_nulls_are_passed_over
    rows = Array.new(8192) { |index| [(index % 8).zero? ? index : nil, (index % 8).zero? ? "v#{index}" : nil] }
    Parket.write(@out, schema: { n: :int64, s: :string }) { |w| w.append_rows(rows) }

    assert_equal [{ "n" => %i[rle delta_binary_packed], "s" => %i[plain rle] }], encodings
    assert_equal rows, read_rows
  end

  # A column whose values change is judged anew in every row group: the
  # first is five values over and over, the second all different.
  def test_a_column_that_drifts_changes_its_encoding_between_row_groups
    names = %w[alpha beta gamma delta epsilon]
    rows = Array.new(10_000) { |index| index < 5000 ? [index % 5, names[index % 5]] : [index, "user-#{index}"] }
    SHAPES.each do |shape, append|
      file = Parket.write(@out, schema: { n: "int64 not null", s: "string not null" }, row_group_rows: 5000) do |w|
        append.call(w, rows)
      end

      assert_equal [{ "n" => DICTIONARY, "s" => DICTIONARY }, { "n" => [:delta_binary_packed], "s" => [:plain] }],
                   encodings, shape
      assert_equal encodings, file.row_groups.map { |group| group.columns.to_h { |chunk| [chunk.path, chunk.encodings] } }
    end
    assert_equal rows, read_rows
  end

  # What a chunk is judged by is its first hand-off, however little that
  # is of the row group.
  def test_a_chunk_is_judged_by_its_first_hand_off
    rows = Array.new(8192) { |index| index < 64 ? [7] : [index] }
    with_tuning(handoff_rows: 64) do
      Parket.write(@out, schema: { n: "int64 not null" }) { |w| w.append_rows(rows) }
    end

    assert_equal [{ "n" => DICTIONARY }], encodings
    assert_equal rows, read_rows
  end

  def test_a_dictionary_for_every_column_or_for_none
    columns_file(dictionary: true)

    assert_equal [{
      "rising" => DICTIONARY, "rising_or_null" => %i[plain rle rle_dictionary], "few_ints" => DICTIONARY,
      "unique_strings" => DICTIONARY, "few_strings" => DICTIONARY, "unique_floats" => DICTIONARY,
      "few_floats" => DICTIONARY, "flags" => [:plain], "unique_bytes" => DICTIONARY
    }], encodings
    rows = columns_file(dictionary: false)

    assert_equal [{
      "rising" => [:delta_binary_packed], "rising_or_null" => %i[rle delta_binary_packed],
      "few_ints" => [:delta_binary_packed], "unique_strings" => [:plain], "few_strings" => [:plain],
      "unique_floats" => [:plain], "few_floats" => [:plain], "flags" => [:plain], "unique_bytes" => [:plain]
    }], encodings
    assert_equal rows, read_rows
    columns_file(dictionary: :auto)

    assert_equal [:delta_binary_packed], encodings[0]["rising"]
  end

  # Without delta, an integer column that has no dictionary is plain.
  def test_integers_written_plain
    rows = columns_file(delta: false)

    assert_equal [{
      "rising" => [:plain], "rising_or_null" => %i[plain rle], "few_ints" => DICTIONARY,
      "unique_strings" => [:plain], "few_strings" => DICTIONARY, "unique_floats" => [:plain],
      "few_floats" => DICTIONARY, "flags" => [:plain], "unique_bytes" => [:plain]
    }], encodings
    assert_equal rows, read_rows
    columns_file(delta: false, dictionary: false)

    assert_equal [[:plain], %i[plain rle], [:plain]], encodings[0].values_at("rising", "rising_or_null", "few_ints")
    columns_file(delta: true)

    assert_equal [:delta_binary_packed], encodings[0]["rising"]
  end

  # Every integer type has the differences as its direct encoding,
  # whatever its width and its sign.
  def test_every_integer_type_is_written_as_differences
    types = %w[int8 int16 int32 int64 uint8 uint16 uint32 uint64]
    rows = Array.new(100) { |index| [index] * types.size }
    Parket.write(@out, schema: types.to_h { |type| [type, "#{type} not null"] }) { |w| w.append_rows(rows) }

    assert_equal [types.to_h { |type| [type, [:delta_binary_packed]] }], encodings
    assert_equal rows, read_rows
  end

  # Times of day, UUIDs and fixed_binary values choose like numbers, by
  # how many of the values looked at are distinct, however few rows
  # there are: a time of day is an integer, whose direct encoding is the
  # differences, and the other two are plain. 5000 rows of:
  SIZED = {
    "rising_ms" => ["time(ms) not null", ->(index) { index * 1_000_000 }, [:delta_binary_packed]],
    "rising_ns" => ["time(ns)", ->(index) { (index % 10).zero? ? nil : index * 7 }, %i[rle delta_binary_packed]],
    "few_times" => ["time(us) not null", ->(index) { (index % 24) * 3_600_000_000_000 }, DICTIONARY],
    "unique_uuids" => ["uuid not null", ->(index) { format("%08x-0000-4000-8000-%012x", index, index) }, [:plain]],
    "few_uuids" => ["uuid", ->(index) { format("%08x-0000-4000-8000-000000000000", index % 9) }, %i[plain rle rle_dictionary]],
    "unique_codes" => ["fixed_binary(4) not null", ->(index) { [index].pack("N") }, [:plain]],
    "few_codes" => ["fixed_binary(2) not null", ->(index) { %w[TW US JP][index % 3] }, DICTIONARY]
  }.freeze

  def sized_file(count = 5000, **options)
    rows = Array.new(count) { |index| SIZED.values.map { |_type, value, _encodings| value.call(index) } }
    Parket.write(@out, schema: SIZED.transform_values(&:first), **options) { |w| w.append_rows(rows) }
    rows.map { |row| row.each_with_index.map { |cell, column| column >= 5 ? cell.b : cell } }
  end

  def test_times_uuids_and_fixed_binary_choose_their_encoding_by_their_values
    rows = sized_file

    assert_equal [SIZED.transform_values(&:last)], encodings
    assert_equal rows, read_rows
    # A hundred rows are as telling as five thousand: these are not the
    # columns of text that get a dictionary while they are short.
    sized_file(100)

    assert_equal [SIZED.transform_values(&:last)], encodings
    sized_file(delta: false)

    assert_equal [SIZED.transform_values(&:last).merge("rising_ms" => [:plain], "rising_ns" => %i[plain rle])], encodings
    sized_file(dictionary: true)

    assert_equal [SIZED.keys.to_h { |name| [name, SIZED[name].first.end_with?("not null") ? DICTIONARY : %i[plain rle rle_dictionary]] }],
                 encodings
    rows = sized_file(dictionary: false)

    assert_equal [{ "rising_ms" => [:delta_binary_packed], "rising_ns" => %i[rle delta_binary_packed],
                    "few_times" => [:delta_binary_packed], "unique_uuids" => [:plain], "few_uuids" => %i[plain rle],
                    "unique_codes" => [:plain], "few_codes" => [:plain] }], encodings
    assert_equal rows, read_rows
    sized_file(dictionary: { few_uuids: false, "unique_codes" => true, rising_ms: true })

    assert_equal [SIZED.transform_values(&:last).merge("few_uuids" => %i[plain rle], "unique_codes" => DICTIONARY,
                                                       "rising_ms" => DICTIONARY)], encodings
  end

  # A column is found by its whole name, dots and all.
  def test_the_encoding_of_columns_with_dots_in_their_names
    names = ["a.b", "a", "b", "a.b.c", "."]
    rows = Array.new(100) { |index| [index] * names.size }
    Parket.write(@out, schema: names.to_h { |name| [name, "int64 not null"] }) { |w| w.append_rows(rows) }

    assert_equal [names.to_h { |name| [name, [:delta_binary_packed]] }], encodings
  end

  # A dictionary for the columns that are named, by a String or a
  # Symbol, and the choice of each chunk for the others.
  def test_a_dictionary_for_the_columns_that_are_named
    rows = columns_file(dictionary: { "rising" => true, few_ints: false, "unique_strings" => true, few_strings: false,
                                      unique_floats: :auto, "few_floats" => :auto, flags: true })

    assert_equal [{
      "rising" => DICTIONARY, "rising_or_null" => %i[rle delta_binary_packed], "few_ints" => [:delta_binary_packed],
      "unique_strings" => DICTIONARY, "few_strings" => [:plain], "unique_floats" => [:plain],
      "few_floats" => DICTIONARY, "flags" => [:plain], "unique_bytes" => [:plain]
    }], encodings
    assert_equal rows, read_rows
    # No column named is every column left to choose.
    columns_file(dictionary: {})
    chosen = encodings
    columns_file

    assert_equal encodings, chosen
  end

  # What is said of a column holds in every row group, where the choice
  # of a chunk is made anew in each; and without delta, a column that is
  # denied its dictionary is plain.
  def test_a_named_column_is_written_the_same_way_in_every_row_group
    names = %w[alpha beta gamma delta epsilon]
    rows = Array.new(10_000) { |index| index < 5000 ? [index % 5, names[index % 5], index % 5] : [index, "u-#{index}", index] }
    schema = { n: "int64 not null", s: "string not null", auto: "int64 not null" }
    SHAPES.each do |shape, append|
      Parket.write(@out, schema:, row_group_rows: 5000, dictionary: { n: false, s: true }) { |w| append.call(w, rows) }

      assert_equal [{ "n" => [:delta_binary_packed], "s" => DICTIONARY, "auto" => DICTIONARY },
                    { "n" => [:delta_binary_packed], "s" => DICTIONARY, "auto" => [:delta_binary_packed] }], encodings, shape
    end
    assert_equal rows, read_rows
    Parket.write(@out, schema:, row_group_rows: 5000, dictionary: { n: false, s: true }, delta: false) do |w|
      w.append_rows(rows)
    end

    assert_equal [{ "n" => [:plain], "s" => DICTIONARY, "auto" => DICTIONARY },
                  { "n" => [:plain], "s" => DICTIONARY, "auto" => [:plain] }], encodings
  end

  # The Hash is read when the writer is opened: what is done to it
  # afterwards changes nothing, and it is left as it was.
  def test_the_dictionary_hash_is_read_once
    dictionary = { "id" => true }
    Parket.write(@out, schema: SCHEMA, dictionary:) do |w|
      dictionary["id"] = false
      dictionary[:nothing] = 1
      w.append_rows(ROWS)
    end

    # The column of names may hold nulls, whose levels are RLE.
    assert_equal [{ "id" => DICTIONARY, "name" => %i[plain rle rle_dictionary] }], encodings
    assert_equal({ "id" => false, nothing: 1 }, dictionary)
    Parket.write(@out, schema: SCHEMA, dictionary: { "id" => true, name: false }.freeze) { |w| w.append_rows(ROWS) }

    assert_equal [{ "id" => DICTIONARY, "name" => %i[plain rle] }], encodings
  end

  def test_bad_dictionary_and_delta
    message = "dictionary must be :auto, true, false or a Hash of column name to one of them, got "
    assert_refused ArgumentError, "#{message}nil", dictionary: nil
    assert_refused ArgumentError, "#{message}\"auto\"", dictionary: "auto"
    assert_refused ArgumentError, "#{message}:always", dictionary: :always
    assert_refused ArgumentError, "#{message}1", dictionary: 1
    assert_refused ArgumentError, "#{message}[[\"id\", true]]", dictionary: [["id", true]]
    assert_refused TypeError, "delta must be true or false, got NilClass", delta: nil
    assert_refused TypeError, "delta must be true or false, got Symbol", delta: :auto
    assert_refused TypeError, "delta must be true or false, got Hash", delta: { "id" => false }
  end

  def test_a_bad_dictionary_hash
    schema = 'the schema has "id", "name"'
    assert_refused ArgumentError, "dictionary: unknown column \"idd\"; #{schema}", dictionary: { "idd" => true }
    assert_refused ArgumentError, "dictionary: unknown column \"ID\"; #{schema}", dictionary: { id: true, ID: true }
    assert_refused ArgumentError, "dictionary: unknown column \"\"; #{schema}", dictionary: { "" => true }
    # The characters of a name in another encoding are other bytes, and
    # another name.
    assert_refused ArgumentError, "dictionary: unknown column \"id\", a name in UTF-16LE; #{schema}",
                   dictionary: { "id".encode("UTF-16LE") => true }
    assert_refused TypeError, "dictionary key 0: expected a String or a Symbol, got Integer", dictionary: { 0 => true }
    assert_refused TypeError, "dictionary key nil: expected a String or a Symbol, got NilClass", dictionary: { nil => true }
    assert_refused TypeError, 'dictionary key ["id"]: expected a String or a Symbol, got Array', dictionary: { ["id"] => true }
    value = 'dictionary "id": must be :auto, true or false, got '
    assert_refused ArgumentError, "#{value}nil", dictionary: { id: nil }
    assert_refused ArgumentError, "#{value}1", dictionary: { "id" => 1 }
    assert_refused ArgumentError, "#{value}\"true\"", dictionary: { id: "true" }
    assert_refused ArgumentError, "#{value}:plain", dictionary: { name: true, id: :plain }
    # As Hash#inspect prints it, which Ruby 3.4 changed.
    assert_refused ArgumentError, "#{value}#{{ id: true }.inspect}", dictionary: { id: { id: true } }
    assert_refused ArgumentError, 'dictionary "id": this column is there twice', dictionary: { "id" => true, id: true }
    assert_refused ArgumentError, 'dictionary "name": this column is there twice',
                   dictionary: { id: false, name: true, "name" => true }
    # A schema of more columns than a message lists.
    wide = (1..25).to_h { |index| ["c#{index}", :int64] }
    listed = (1..20).map { |index| "\"c#{index}\"" }.join(", ")
    assert_refused ArgumentError, "dictionary: unknown column \"c0\"; the schema has #{listed}, ... (5 more)",
                   schema: wide, dictionary: { c0: true }
  end

  # --- the other options -----------------------------------------------

  def test_threads_are_checked_as_for_a_reader
    [nil, 0, 1, 4, 5000].each do |threads|
      Parket.write(@out, schema: SCHEMA, threads:) { |w| w.append_rows(ROWS) }

      assert_equal ROWS, read_rows
    end
    FileUtils.rm(@out)
    assert_refused ArgumentError, "threads must not be negative, got -1", threads: -1
    assert_refused TypeError, "threads must be an Integer, got Float", threads: 2.0
    assert_refused TypeError, "threads must be an Integer, got String", threads: "2"
  end

  # Off unless asked for; what it does to each kind of destination, and
  # when it fails, is in write_sink_test.rb.
  def test_fsync
    [false, true].each do |fsync|
      Parket.write(@out, schema: SCHEMA, fsync:) { |w| w.append_rows(ROWS) }

      assert_equal ROWS, read_rows
      FileUtils.rm(@out)
    end
    assert_refused TypeError, "fsync must be true or false, got NilClass", fsync: nil
    assert_refused TypeError, "fsync must be true or false, got Integer", fsync: 1
    # A File is synced, and an IO is not one that can be.
    File.open(@out, "w") { |held| Parket.write(held, schema: SCHEMA, fsync: true) { |w| w.append_rows(ROWS) } }

    assert_equal ROWS, read_rows
    assert_raises(ArgumentError) { Parket.write(StringIO.new, schema: SCHEMA, fsync: true) { flunk "the block ran" } }
  end

  def test_bad_metadata
    assert_refused TypeError, "metadata must be a Hash or nil, got Array", metadata: [%w[k v]]
    assert_refused TypeError, "metadata must be a Hash or nil, got String", metadata: "k=v"
    assert_refused TypeError, 'metadata "k": expected a String value, got Integer', metadata: { "k" => 1 }
    assert_refused TypeError, 'metadata "k": expected a String value, got Symbol', metadata: { k: :v }
    assert_refused TypeError, 'metadata "k": expected a String value, got NilClass', metadata: { "k" => nil }
    assert_refused TypeError, "metadata key 1: expected a String or a Symbol, got Integer", metadata: { 1 => "v" }
    assert_refused TypeError, "metadata key nil: expected a String or a Symbol, got NilClass", metadata: { nil => "v" }
    assert_refused ArgumentError, 'metadata "ARROW:schema": this key is the Arrow schema\'s',
                   metadata: { "ARROW:schema" => "x" }
    assert_refused ArgumentError, 'metadata "ARROW:schema": this key is the Arrow schema\'s',
                   metadata: { "ARROW:schema": "x" }
    assert_refused ArgumentError, 'metadata "k": this key is there twice', metadata: { "k" => "1", :k => "2" }
    assert_refused ArgumentError, 'metadata key "\xFF": the text is not valid UTF-8', metadata: { "\xFF" => "v" }
    assert_refused ArgumentError, 'metadata "k": the text is not valid UTF-8', metadata: { "k" => "\xFF" }
    assert_refused ArgumentError, 'metadata "k": the text must be UTF-8, and it is ISO-8859-1',
                   metadata: { "k" => "é".encode("ISO-8859-1") }
  end

  def test_an_option_the_writer_does_not_have
    assert_refused ArgumentError, "unknown keyword: :compresion", compresion: :zstd
    assert_refused ArgumentError, "unknown keywords: :page_size, :bloom_filter", page_size: 1, bloom_filter: true
  end

  # Every bad option is found before the schema is, and the schema
  # before the destination.
  def test_options_are_checked_before_anything_is_created
    missing = File.join(@dir, "missing", "out.parquet")
    assert_raises(ArgumentError) { Parket.write(missing, schema: SCHEMA, compression: :lzo) }
    assert_raises(ArgumentError) { Parket.write(missing, schema: { id: :int99 }) }
    assert_raises(Parket::UnsupportedError) { Parket.write(missing, schema: { id: "list<int32>" }) }
    assert_raises(Errno::ENOENT) { Parket.write(missing, schema: SCHEMA) }
    assert_empty Dir.children(@dir)
  end

  # --- the settings of the tests ---------------------------------------

  # What the settings are without a mode of the test run that sets some:
  # `rake test:threaded` has every file written on threads that are
  # waited for.
  # A BigDecimal is read by the route that is the cheaper one in the
  # bigdecimal that is loaded.
  # The row groups that are not in the file yet and the bytes they hold
  # go by the threads and the row groups of the file: 0 is that rule.
  # And long values wait to be encoded in no more bytes than other rows.
  TUNING = { handoff_rows: 16_384, grid_rows: 1024, handoff_bytes: 4 << 20, column_bytes: 8 << 20, protect: false,
             queue_bytes: 8 << 20, long_queue_bytes: 0, open_groups: 0, open_bytes: 0, small_bytes: 64 << 10,
             gather_bytes: 32 << 20, unheld_bytes: 32 << 20, encode: true, sink_delay: 0, inline_close: true, spawn: true,
             decimal_route: BigDecimal::VERSION.to_i >= 4 ? :to_s : :exponent,
             spill_bytes: 8 << 20, drain_bytes: 4 << 20, encode_delay: 0, fault: 0 }.freeze

  def test_write_tuning_returns_what_it_replaced
    before = Parket.__send__(:_write_tuning)

    assert_equal TUNING.keys, before.keys
    assert_equal TUNING.except(:queue_bytes, :inline_close), before.except(:queue_bytes, :inline_close)
    assert_includes [TUNING.slice(:queue_bytes, :inline_close), { queue_bytes: 1, inline_close: false }],
                    before.slice(:queue_bytes, :inline_close)
    assert_equal before, Parket.__send__(:_write_tuning, handoff_rows: 5, protect: true, sink_delay: 7, encode: false)
    assert_equal before.merge(handoff_rows: 5, protect: true, sink_delay: 7, encode: false),
                 Parket.__send__(:_write_tuning, **before)
    assert_equal before, Parket.__send__(:_write_tuning)
    assert_raises(NoMethodError) { Parket._write_tuning }
  end

  # A call that is refused has set nothing.
  def test_write_tuning_takes_its_settings_or_none
    before = Parket.__send__(:_write_tuning)

    assert_raises(ArgumentError) { Parket.__send__(:_write_tuning, queue_rows: 1) }
    assert_raises(ArgumentError) { Parket.__send__(:_write_tuning, handoff_rows: 5, queue_rows: 1) }
    assert_raises(ArgumentError) { Parket.__send__(:_write_tuning, "handoff_rows" => 5) }
    assert_raises(ArgumentError) { Parket.__send__(:_write_tuning, 5) }
    assert_raises(TypeError) { Parket.__send__(:_write_tuning, handoff_rows: 5, queue_bytes: "many") }
    assert_raises(RangeError) { Parket.__send__(:_write_tuning, handoff_rows: 5, sink_delay: -1) }
    assert_raises(ArgumentError) { Parket.__send__(:_write_tuning, handoff_rows: 5, decimal_route: :split) }
    assert_raises(TypeError) { Parket.__send__(:_write_tuning, handoff_rows: 5, decimal_route: "to_s") }
    assert_equal before, Parket.__send__(:_write_tuning)
  end

  # A writer goes by the settings it was opened under.
  def test_a_writer_keeps_the_tuning_it_was_opened_with
    rows = Array.new(100) { |index| [format("%0100d", index)] }
    writer = with_tuning(handoff_rows: 10) { Parket.write(@out, schema: { s: "string not null" }, row_group_bytes: 3000) }
    writer.append_rows(rows)

    assert_equal [30, 30, 30, 10], writer.close.row_groups.map(&:num_rows)
  end

  # --- one file, however it is appended --------------------------------

  # Where the rows are cut into hand-offs and row groups is a matter of
  # the rows and the options. The same rows give the same bytes whether
  # they come one by one, in one call, in slices or as columns.
  def test_the_same_rows_give_the_same_file_in_every_shape
    rows = Array.new(3000) do |index|
      [index, (index % 7).zero? ? nil : index % 50, index * 0.25, "user-#{index}", %w[a b c d][index % 4],
       index.even?, (index % 400 == 399 ? "x" * 5000 : "short").b]
    end
    schema = { id: "int64 not null", n: :int32, x: "float64 not null", name: :string, cat: "string not null",
               flag: :boolean, blob: :binary }
    [{}, { handoff_rows: 100, grid_rows: 16 }, { handoff_rows: 100, grid_rows: 16, handoff_bytes: 3000 },
     { column_bytes: 6000 }, { handoff_rows: 1 }, { protect: true, handoff_rows: 37, grid_rows: 5 }].each do |tuning|
      with_tuning(**tuning) do
        files = SHAPES.to_h do |shape, append|
          file = Parket.write(@out, schema:, row_group_rows: 1000, compression: :snappy) { |w| append.call(w, rows) }

          assert_equal [1000, 1000, 1000], file.row_groups.map(&:num_rows), shape
          [shape, File.binread(@out)]
        end

        assert_equal 1, files.values.uniq.size, "#{tuning}: #{files.transform_values(&:size)}"
      end
    end
    assert_equal rows, read_rows
  end

  def test_the_same_long_values_give_the_same_file_in_every_shape
    rows = Array.new(60) { |index| [index, (65 + (index % 26)).chr * (100_000 + (index * 50_000)), "tail-#{index}"] }
    files = SHAPES.to_h do |shape, append|
      Parket.write(@out, schema: { id: :int32, text: :string, tail: :string }, row_group_bytes: 16 << 20) do |w|
        append.call(w, rows)
      end
      [shape, File.binread(@out)]
    end

    assert_equal 1, files.values.uniq.size, files.transform_values(&:size).inspect
    assert_operator row_groups.size, :>, 2
    assert_equal rows, read_rows
  end
end
