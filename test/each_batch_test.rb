# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "handmade"
require "stringio"
require "tmpdir"

class EachBatchTest < Minitest::Test
  # readme.parquet: 1000 rows in four row groups of 250. Row i is
  # id i, age i % 100, score i * 0.5, name "user-i", cat CATS[i % 5].
  def readme(**, &)
    Parket.open(fixture("gen", "readme.parquet"), **, &)
  end

  # rg8.parquet: 1000 rows in eight row groups of 125. Its "d" column is a
  # date, which belongs to types_temporal_decimal_test.
  RG8_COLUMNS = %w[id n x s g sparse flag].freeze

  def rg8(&)
    Parket.open(fixture("gen", "rg8.parquet"), &)
  end

  CATS = %w[alpha beta gamma delta epsilon].freeze

  # --- shapes ----------------------------------------------------------

  def test_yields_a_hash_of_column_name_to_array
    batches = []
    readme { |f| f.each_batch { |cols| batches << cols } }

    assert_equal 4, batches.size
    batches.each { |cols| assert_instance_of Hash, cols }
    assert_equal %w[id age score name cat], batches[0].keys
    assert_equal [0, 1, 2], batches[0]["id"].first(3)
    assert_equal [0, 1, 2], batches[0]["age"].first(3)
    assert_equal [0.0, 0.5, 1.0], batches[0]["score"].first(3)
    assert_equal %w[user-0 user-1 user-2], batches[0]["name"].first(3)
    assert_equal %w[alpha beta gamma], batches[0]["cat"].first(3)
    assert_equal [999, 99, 499.5, "user-999", "epsilon"], batches[3].values.map(&:last)
  end

  def test_as_array_yields_an_array_of_arrays_in_column_order
    batches = []
    readme { |f| f.each_batch(as: :array) { |cols| batches << cols } }

    assert_equal 4, batches.size
    batches.each { |cols| assert_instance_of Array, cols }
    assert_equal [250] * 5, batches[0].map(&:size)
    assert_equal [0, 0, 0.0, "user-0", "alpha"], batches[0].map(&:first)
    assert_equal [999, 99, 499.5, "user-999", "epsilon"], batches[3].map(&:last)
  end

  def test_both_shapes_hold_the_same_values
    readme do |f|
      hashes = f.each_batch(size: 64).to_a
      arrays = f.each_batch(size: 64, as: :array).to_a

      assert_equal hashes.map(&:values), arrays
    end
  end

  def test_returns_the_reader
    readme do |f|
      assert_same f, f.each_batch { |_cols| nil }
      assert_same f, f.each_batch(as: :array, size: 10) { |_cols| nil }
    end
  end

  def test_every_row_arrives_once_and_in_order
    ids = []
    names = []
    readme do |f|
      f.each_batch(size: 33) do |cols|
        ids.concat(cols["id"])
        names.concat(cols["name"])
      end
    end

    assert_equal (0...1000).to_a, ids
    assert_equal (0...1000).map { |row| "user-#{row}" }, names
  end

  def test_values_across_row_groups_match_the_closed_form
    read = rg8 do |f|
      batches = f.each_batch(size: 40, columns: RG8_COLUMNS).to_a
      RG8_COLUMNS.to_h { |name| [name, batches.flat_map { |cols| cols[name] }] }
    end

    assert_equal [0, -1000, 0.0, "row-0", "g0", nil, true], read.values.map(&:first)
    assert_equal [1, -997, 0.25, "row-1", "g0", nil, false], read.values.map { |values| values[1] }
    assert_equal [999, 1997, 249.75, nil, "g7", 999, false], read.values.map(&:last)
    assert_equal (0...1000).to_a, read["id"]
    assert_equal (0...1000).map { |i| i % 7 == 3 ? nil : (i * 3) - 1000 }, read["n"]
    assert_equal (0...1000).map { |i| i % 11 == 5 ? nil : i * 0.25 }, read["x"]
    assert_equal (0...1000).map { |i| i % 5 == 4 ? nil : "row-#{i}" }, read["s"]
    assert_equal (0...1000).map { |i| "g#{i / 125}" }, read["g"]
    assert_equal (0...1000).map { |i| (i / 125).odd? ? i : nil }, read["sparse"]
    assert_equal (0...1000).map(&:even?), read["flag"]
    assert_equal [143, 91, 200, 500], %w[n x s sparse].map { |name| read[name].count(&:nil?) }
  end

  # dict.parquet: 600 rows in three row groups of 200, four string columns
  # that are dictionary-encoded, partly dictionary-encoded, and plain.
  def test_strings_in_every_page_encoding
    sizes = nil
    read = Parket.open(fixture("gen", "dict.parquet")) do |f|
      batches = f.each_batch(size: 64).to_a
      sizes = batches.map { |cols| cols["cat"].size }
      f.column_names.to_h { |name| [name, batches.flat_map { |cols| cols[name] }] }
    end

    # Each 200-row chunk is four pages of 50 rows: a batch is filled across
    # pages, never cut short at one.
    assert_equal [64, 64, 64, 8] * 3, sizes
    assert_equal %w[cat code fallback plain], read.keys
    assert_equal ["alpha", "code-00", "value-0000", "p0"], read.values.map(&:first)
    assert_equal [nil, "code-49", "value-0599", "p599"], read.values.map(&:last)
    assert_equal (0...600).map { |i| i % 10 == 9 ? nil : CATS[i % 5] }, read["cat"]
    assert_equal (0...600).map { |i| format("code-%02d", i % 50) }, read["code"]
    assert_equal (0...600).map { |i| format("value-%04d", i) }, read["fallback"]
    assert_equal (0...600).map { |i| "p#{i}" }, read["plain"]
    assert_equal 60, read["cat"].count(&:nil?)
  end

  # wide1000.parquet: two rows of 1000 int32 columns, c<k> holding
  # [10 * k, 10 * k + 1].
  def test_a_thousand_columns
    batches = Parket.open(fixture("gen", "wide1000.parquet")) { |f| f.each_batch.to_a }

    assert_equal 1, batches.size
    assert_equal (0...1000).map { |k| "c#{k}" }, batches[0].keys
    assert_equal (0...1000).map { |k| [10 * k, (10 * k) + 1] }, batches[0].values
  end

  # names.parquet: column k holds [10 * k, 10 * k + 1, 10 * k + 2].
  def test_column_names_with_spaces_dots_and_non_ascii_text_are_keys
    batch = Parket.open(fixture("gen", "names.parquet")) { |f| f.each_batch.first }

    assert_equal ["plain", "with space", "dot.ted", "a.b.c", "中文欄位", "été", "🦀 crab", "CamelCase", "1digit",
                  "kebab-case", "it's", "semi;colon"], batch.keys
    assert_equal [Encoding::UTF_8], batch.keys.map(&:encoding).uniq
    assert_equal [20, 21, 22], batch["dot.ted"]
    assert_equal [40, 41, 42], batch["中文欄位"]
    assert_equal [60, 61, 62], batch["🦀 crab"]
  end

  # --- what is fresh and what is frozen --------------------------------

  def test_keys_are_the_frozen_names_of_the_schema
    readme do |f|
      names = f.schema.names
      batches = f.each_batch(size: 400).to_a

      batches.each do |cols|
        assert_equal names, cols.keys
        cols.keys.zip(names) { |key, name| assert_same name, key }
        assert cols.keys.all?(&:frozen?)
      end
    end
  end

  def test_containers_are_fresh_and_unfrozen
    readme do |f|
      first, second = f.each_batch(size: 250).first(2)

      refute_same first, second
      refute_same first["id"], second["id"]
      refute_predicate first, :frozen?
      refute_predicate first["id"], :frozen?

      first["id"] << :mine
      first["extra"] = 1
      first.delete("age")

      again = f.each_batch(size: 250).first
      assert_equal %w[id age score name cat], again.keys
      assert_equal 250, again["id"].size
    end
  end

  def test_array_shape_containers_are_fresh_and_unfrozen
    readme do |f|
      first, second = f.each_batch(size: 250, as: :array).first(2)

      refute_same first, second
      refute_same first[0], second[0]
      refute_predicate first, :frozen?
      refute_predicate first[0], :frozen?
    end
  end

  def test_string_values_are_frozen
    readme do |f|
      cols = f.each_batch(size: 10).first

      assert cols["name"].all?(&:frozen?)
      assert cols["cat"].all?(&:frozen?)
    end
  end

  # --- size ------------------------------------------------------------

  def test_no_batch_holds_more_than_size_rows
    sizes = rg8 { |f| f.each_batch(size: 50, columns: RG8_COLUMNS).map { |cols| cols["id"].size } }

    assert_equal [50, 50, 25] * 8, sizes
  end

  def test_every_batch_but_the_last_of_a_row_group_is_full
    readme do |f|
      assert_equal [100, 100, 50] * 4, f.each_batch(size: 100).map { |cols| cols["id"].size }
      assert_equal [249, 1] * 4, f.each_batch(size: 249).map { |cols| cols["id"].size }
      assert_equal [125, 125] * 4, f.each_batch(size: 125).map { |cols| cols["id"].size }
    end
  end

  def test_no_batch_spans_two_row_groups
    rg8 do |f|
      [125, 126, 200, 1000, 8192].each do |size|
        firsts = f.each_batch(size:, columns: %w[id g]).map { |cols| [cols["id"].first, cols["id"].size, cols["g"].uniq] }

        assert_equal (0...8).map { |group| [125 * group, 125, ["g#{group}"]] }, firsts, "size: #{size}"
      end
    end
  end

  def test_the_default_size_does_not_split_a_small_row_group
    assert_equal [250] * 4, readme { |f| f.each_batch.map { |cols| cols["id"].size } }
  end

  def test_size_one
    batches = Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      f.each_batch(size: 1, columns: %w[id cat], as: :array).to_a
    end

    assert_equal 23, batches.size
    assert_equal [[0], ["alpha"]], batches[0]
    assert_equal [[22], ["gamma"]], batches[22]
  end

  def test_a_size_beyond_any_native_integer_reads_whole_row_groups
    readme do |f|
      assert_equal [250] * 4, f.each_batch(size: 10**30).map { |cols| cols["id"].size }
    end
  end

  # v2_zstd.parquet: 23 rows in pages of five.
  def dropped_batches = Parket.__send__(:_dropped_batches)

  # A scan that starts in the middle of a row group of lists decodes the
  # rows before its first and drops them. It used to decode them in
  # batches as long as `size:`, so that a scan for the last ten rows of a
  # row group, in batches of a million, held the whole row group in
  # memory at once (46 MB where 30 MB do for 125,000 rows). The rows to
  # drop now come 8,192 at a time whatever `size:` is, and the batches
  # that are yielded are as long as they were.
  def test_rows_before_an_offset_into_lists_are_dropped_a_batch_at_a_time
    h = Handmade
    pages = (0...40_000).each_slice(8000).map do |rows|
      h.data_page(rows.size, h.v1_levels([0] * rows.size, 1) + h.v1_levels([1] * rows.size, 1) + rows.pack("l<*"))
    end
    bytes = h.file(40_000, roots: 1, schema: [h.element("l", type: h::INT32, repetition: h::REPEATED)],
                           leaves: [{ type: h::INT32, path: ["l"], pages: pages.join }])
    last = (39_990...40_000).map { |row| [row] }
    previous = Parket.__send__(:_tuning, inline_bytes: 0)

    [0, 4].each do |threads|
      Parket.open(StringIO.new(bytes), threads:) do |f|
        before = dropped_batches
        batches = f.each_batch(size: 1_000_000, as: :array, offset: 39_990, limit: 10).to_a

        # 39,990 rows are four batches of 8,192 and a part of the fifth.
        assert_equal 4, dropped_batches - before, "threads: #{threads}"
        assert_equal [[last]], batches
        assert_equal [[last]], f.each_batch(size: 8192, as: :array, offset: 39_990, limit: 10).to_a
        assert_equal last, f.each_row(as: :array).to_a.last(10).flatten(1)
        assert_equal [20_000, 10_000], f.each_batch(size: 20_000, as: :array, offset: 5, limit: 30_000).map { |columns| columns[0].size }
        assert_equal [[5], [20_004], [20_005], [30_004]],
                     f.each_batch(size: 20_000, as: :array, offset: 5, limit: 30_000).flat_map { |columns| [columns[0].first, columns[0].last] }
      end
    end
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  def test_a_batch_is_filled_across_pages
    sizes = Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      f.each_batch(size: 7, columns: %w[id s cat flag]).map { |cols| cols.values.map(&:size).uniq }
    end

    assert_equal [[7], [7], [7], [2]], sizes
  end

  def test_all_columns_of_a_batch_have_the_same_length
    readme do |f|
      f.each_batch(size: 7) do |cols|
        assert_equal 1, cols.values.map(&:size).uniq.size
      end
    end
  end

  def test_size_must_be_a_positive_integer
    readme do |f|
      [0, -1, 1.5, "10", nil, :all].each do |size|
        error = assert_raises(ArgumentError, "size: #{size.inspect}") { f.each_batch(size:) { flunk } }
        assert_equal "size must be a positive Integer, got #{size.inspect}", error.message
      end
    end
  end

  def test_as_must_be_hash_or_array
    readme do |f|
      [:rows, "hash", nil, Hash].each do |shape|
        error = assert_raises(ArgumentError, "as: #{shape.inspect}") { f.each_batch(as: shape) { flunk } }
        assert_equal "as must be :hash or :array, got #{shape.inspect}", error.message
      end
    end
  end

  def test_unknown_keyword_is_an_argument_error
    readme do |f|
      assert_raises(ArgumentError) { f.each_batch(batch_size: 10) { flunk } }
      assert_raises(ArgumentError) { f.each_batch(10) { flunk } }
    end
  end

  # --- an empty file ---------------------------------------------------

  def test_file_without_rows_yields_nothing
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      assert_equal 0, f.num_rows
      assert_same f, f.each_batch { flunk "yielded a batch of an empty file" }
      assert_same f, f.each_batch(as: :array, size: 1) { flunk "yielded a batch of an empty file" }
      assert_empty f.each_batch.to_a
    end
  end

  def test_file_without_rows_written_by_another_tool_yields_nothing
    Parket.open(fixture("parquet-ruby", "empty_table.parquet")) do |f|
      assert_equal 0, f.num_rows
      assert_empty f.each_batch.to_a
      assert_empty f.each_batch(as: :array).to_a
    end
  end

  # repack_zero_row_group.parquet: four rows in one row group, and a second
  # row group that holds no rows.
  def test_row_group_without_rows_yields_nothing
    Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet")) do |f|
      assert_equal 2, f.num_row_groups
      assert_equal [{ "id" => [0, 1, 2, 3] }], f.each_batch.to_a
      assert_equal [[[0, 1, 2]], [[3]]], f.each_batch(size: 3, as: :array).to_a
    end
  end

  # --- columns ---------------------------------------------------------

  def test_columns_selects_and_orders_the_output
    readme do |f|
      cols = f.each_batch(columns: %w[cat id], size: 3).first

      assert_equal %w[cat id], cols.keys
      assert_equal({ "cat" => %w[alpha beta gamma], "id" => [0, 1, 2] }, cols)
      assert_equal [[0.0, 0.5], %w[user-0 user-1], [0, 1]],
                   f.each_batch(columns: %w[score name age], size: 2, as: :array).first
    end
  end

  def test_columns_accepts_symbols
    readme do |f|
      assert_equal({ "age" => [0, 1], "id" => [0, 1] }, f.each_batch(columns: [:age, "id"], size: 2).first)
    end
  end

  def test_unknown_column_raises_column_not_found
    readme do |f|
      error = assert_raises(Parket::ColumnNotFoundError) { f.each_batch(columns: %w[id nope]) { flunk } }

      assert_equal 'column "nope" not found; available columns: "id", "age", "score", "name", "cat"',
                   error.message
    end
  end

  def test_empty_or_repeated_columns_are_argument_errors
    readme do |f|
      error = assert_raises(ArgumentError) { f.each_batch(columns: []) { flunk } }
      assert_equal "columns must not be empty", error.message

      error = assert_raises(ArgumentError) { f.each_batch(columns: ["id", :id]) { flunk } }
      assert_equal 'column "id" is selected more than once', error.message
    end
  end

  def test_columns_of_the_wrong_type_are_type_errors
    readme do |f|
      error = assert_raises(TypeError) { f.each_batch(columns: "id") { flunk } }
      assert_equal "columns must be an Array or nil, got String", error.message

      error = assert_raises(TypeError) { f.each_batch(columns: ["id", 1]) { flunk } }
      assert_equal "a column name must be a String or Symbol, got Integer", error.message
    end
  end

  # dup_names.parquet: columns a (int32), b, a (int32), a (string).
  def test_repeated_names_in_the_file_cannot_be_hash_keys
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      error = assert_raises(Parket::Error) { f.each_batch { flunk } }

      assert_instance_of Parket::Error, error
      assert_equal 'column name "a" occurs more than once in this file, so its columns cannot be keys of ' \
                   "one Hash; read them with as: :array", error.message
    end
  end

  def test_repeated_names_in_the_file_read_as_arrays
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_equal [[[1, 2, 3], %w[x y z], [10, 20, 30], %w[p q r]]], f.each_batch(as: :array).to_a
    end
  end

  def test_a_repeated_name_selects_its_first_column
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_equal [{ "b" => %w[x y z], "a" => [1, 2, 3] }], f.each_batch(columns: %w[b a]).to_a
    end
  end

  # --- sources and threads ---------------------------------------------

  def test_every_kind_of_source_reads_the_same
    path = fixture("gen", "readme.parquet")
    expected = Parket.open(path) { |f| f.each_batch(size: 300).to_a }

    assert_equal 4, expected.size
    File.open(path, "rb") do |file|
      assert_equal expected, Parket.open(file) { |f| f.each_batch(size: 300).to_a }
    end
    assert_equal expected, Parket.open(StringIO.new(File.binread(path))) { |f| f.each_batch(size: 300).to_a }
  end

  def test_shapes_do_not_depend_on_threads
    expected = readme(threads: 0) { |f| f.each_batch(size: 100).to_a }

    assert_equal 12, expected.size
    [1, 4].each do |threads|
      assert_equal expected, readme(threads:) { |f| f.each_batch(size: 100).to_a }, "threads: #{threads}"
    end
  end

  # --- leaving the block -----------------------------------------------

  # A scan that starts inside a row group and reads a list or a map
  # decodes the rows before its first, where any other scan skips them,
  # so the batches it decodes are counted from the start of the row
  # group. The batches it yields are counted from its first row all the
  # same: of `size` rows each, and whatever a row group has left in a
  # last one.
  #
  # nested_rg.parquet has four row groups of 15 rows, and `attrs` is a
  # map. Rows 7...37 are eight of the first row group, the second, and
  # seven of the third.
  def test_batches_of_a_list_column_are_counted_from_the_first_row_of_the_scan
    ids = [[7, 8, 9, 10], [11, 12, 13, 14], [15, 16, 17, 18], [19, 20, 21, 22], [23, 24, 25, 26], [27, 28, 29], [30, 31, 32, 33],
           [34, 35, 36]]
    previous = Parket.__send__(:_tuning, inline_bytes: 0)

    [0, 4].each do |threads|
      Parket.open(fixture("gen", "nested_rg.parquet"), threads:) do |f|
        whole = f.each_batch(size: 60, columns: %w[id attrs]).to_a.map { |columns| columns["attrs"] }.flatten(1)
        batches = f.each_batch(size: 4, columns: %w[id attrs], offset: 7, limit: 30).to_a

        assert_equal ids, batches.map { |columns| columns["id"] }, "threads: #{threads}"
        assert_equal ids.map { |rows| whole.values_at(*rows) }, batches.map { |columns| columns["attrs"] }
        assert_equal [%w[id attrs]] * 8, batches.map(&:keys)
        assert_equal 8, f.each_batch(size: 4, columns: %w[id attrs], offset: 7, limit: 30).size
        assert_equal batches.map(&:values), f.each_batch(size: 4, as: :array, columns: %w[id attrs], offset: 7, limit: 30).to_a
        assert_equal [[8, 9, 10, 11, 12, 13, 14]], f.each_batch(size: 7, columns: ["attrs", "id"], offset: 8, limit: 7).map { |columns| columns["id"] }
        assert_equal [9, 10, 11], f.each_batch(size: 3, columns: %w[id attrs], offset: 6) { |columns| break columns["id"] if columns["id"].first > 6 }
        # Batches that the row groups cut short on their own.
        assert_equal [[13, 14], [15, 16, 17, 18, 19, 20, 21, 22], [23, 24, 25, 26, 27, 28, 29], [30]],
                     f.each_batch(size: 8, as: :array, columns: %w[attrs id], offset: 13, limit: 18).map(&:last)
      end
    end
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # v2_zstd.parquet: 23 rows in one row group, whose list column `tags`
  # is in pages of five rows.
  def test_batches_of_a_list_column_from_every_row_of_a_row_group
    tags = (0...23).map { |row| row % 4 == 3 ? nil : Array.new(row % 4) { |k| "t#{row}-#{k}" } }

    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      (0..23).to_a.product([1, 3, 5, 8]).each do |offset, size|
        batches = f.each_batch(size:, as: :array, columns: %w[id tags], offset:).to_a

        assert_equal (offset...23).each_slice(size).to_a, batches.map(&:first), "offset #{offset} by #{size}"
        assert_equal tags.drop(offset).each_slice(size).to_a, batches.map(&:last), "offset #{offset} by #{size}"
        assert_equal batches.size, f.each_batch(size:, columns: %w[id tags], offset:).size
      end
    end
  end

  def test_break_stops_the_scan_and_returns_its_value
    seen = 0
    result = readme do |f|
      f.each_batch(size: 100) do |cols|
        seen += 1
        break cols["id"].first if seen == 3
      end
    end

    assert_equal 200, result
    assert_equal 3, seen
  end

  def test_an_exception_in_the_block_propagates
    seen = 0
    error = assert_raises(KeyError) do
      readme do |f|
        f.each_batch(size: 100) do |cols|
          seen += 1
          cols.fetch("missing")
        end
      end
    end

    assert_equal 'key not found: "missing"', error.message
    assert_equal 1, seen
  end

  def test_next_moves_on_to_the_following_batch
    seen = []
    readme do |f|
      f.each_batch(size: 250) do |cols|
        next if cols["id"].first == 250

        seen << cols["id"].first
      end
    end

    assert_equal [0, 500, 750], seen
  end

  def test_a_scan_inside_a_scan
    pairs = []
    readme do |f|
      f.each_batch(size: 500, columns: ["id"]) do |outer|
        f.each_batch(size: 500, columns: ["age"], as: :array) do |inner|
          pairs << [outer["id"].first, inner[0].size]
        end
      end
    end

    assert_equal [[0, 250]] * 4 + [[250, 250]] * 4 + [[500, 250]] * 4 + [[750, 250]] * 4, pairs
  end

  # --- close -----------------------------------------------------------

  def test_closed_reader_raises
    reader = readme
    reader.close

    error = assert_raises(Parket::ClosedError) { reader.each_batch { flunk } }
    assert_equal "reader is closed", error.message
  end

  # The batch in hand stays valid; the scan stops at the next boundary.
  def test_closing_inside_the_block_raises_at_the_next_batch
    reader = readme
    seen = []
    error = assert_raises(Parket::ClosedError) do
      reader.each_batch(size: 100) do |cols|
        reader.close
        seen << cols["name"].last
      end
    end

    assert_equal "reader is closed", error.message
    assert_equal ["user-99"], seen
  end

  # --- a file that changes under the reader ----------------------------

  def test_file_truncated_after_open_raises_format_error
    Dir.mktmpdir do |dir|
      copy = File.join(dir, "cut.parquet")
      FileUtils.cp(fixture("gen", "readme.parquet"), copy)

      Parket.open(copy) do |f|
        File.truncate(copy, 5000)
        seen = 0
        error = assert_raises(Parket::FormatError) { f.each_batch(size: 100) { seen += 1 } }

        assert_equal "truncated file: failed to fill whole buffer", error.message
        assert_equal 3, seen
        # The failure does not poison the reader: metadata still answers,
        # and a new scan fails the same way instead of crashing.
        assert_equal 1000, f.num_rows
        assert_raises(Parket::FormatError) { f.each_batch(size: 100) { nil } }
      end
    end
  end

  def test_corrupt_page_raises_format_error
    bytes = File.binread(fixture("gen", "readme.parquet"))
    40.times { |i| bytes.setbyte(200 + i, bytes.getbyte(200 + i) ^ 0xFF) }

    Parket.open(StringIO.new(bytes)) do |f|
      error = assert_raises(Parket::FormatError) { f.each_batch { flunk } }

      assert_match(/\Asnappy: corrupt input/, error.message)
    end
  end
end
