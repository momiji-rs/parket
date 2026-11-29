# frozen_string_literal: true

require "test_helper"
require "stringio"

# each_row, with a block and without one. The expected values are the
# literals and closed forms of test/fixtures/gen/README.md.
class EachRowTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # readme.parquet: 1000 rows in four row groups of 250. Row i is
  # id i, age i % 100, score i * 0.5, name "user-i", cat CATS[i % 5].
  def readme(**, &)
    Parket.open(fixture("gen", "readme.parquet"), **, &)
  end

  def readme_row(row)
    { "id" => row, "age" => row % 100, "score" => row * 0.5, "name" => "user-#{row}", "cat" => CATS[row % 5] }
  end

  # rg8.parquet: 1000 rows in eight row groups of 125. Its "d" column is a
  # date, which belongs to types_temporal_decimal_test.
  RG8_COLUMNS = %w[id n x s g sparse flag].freeze

  def rg8_row(row)
    [row,
     row % 7 == 3 ? nil : (row * 3) - 1000,
     row % 11 == 5 ? nil : row * 0.25,
     row % 5 == 4 ? nil : "row-#{row}",
     "g#{row / 125}",
     (row / 125).odd? ? row : nil,
     row.even?]
  end

  # Rows are assembled in a fixed scratch area, as many at a time as fit,
  # and a row too wide for it is built another way. This private hook,
  # which exists for the tests, shrinks the area so that a small file
  # reaches every case.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  # --- shapes ----------------------------------------------------------

  def test_yields_a_hash_per_row
    rows = []
    readme { |f| f.each_row { |row| rows << row } }

    assert_equal 1000, rows.size
    rows.each { |row| assert_instance_of Hash, row }
    assert_equal({ "id" => 0, "age" => 0, "score" => 0.0, "name" => "user-0", "cat" => "alpha" }, rows[0])
    assert_equal({ "id" => 1, "age" => 1, "score" => 0.5, "name" => "user-1", "cat" => "beta" }, rows[1])
    assert_equal({ "id" => 2, "age" => 2, "score" => 1.0, "name" => "user-2", "cat" => "gamma" }, rows[2])
    assert_equal({ "id" => 999, "age" => 99, "score" => 499.5, "name" => "user-999", "cat" => "epsilon" }, rows[999])
    assert_equal %w[id age score name cat], rows[0].keys
    assert_equal %w[id age score name cat], rows[999].keys
  end

  def test_as_array_yields_an_array_per_row
    rows = []
    readme { |f| f.each_row(as: :array) { |row| rows << row } }

    assert_equal 1000, rows.size
    rows.each { |row| assert_instance_of Array, row }
    assert_equal [0, 0, 0.0, "user-0", "alpha"], rows[0]
    assert_equal [1, 1, 0.5, "user-1", "beta"], rows[1]
    assert_equal [2, 2, 1.0, "user-2", "gamma"], rows[2]
    assert_equal [999, 99, 499.5, "user-999", "epsilon"], rows[999]
  end

  def test_every_row_arrives_once_and_in_order
    readme do |f|
      assert_equal (0...1000).map { |row| readme_row(row) }, f.each_row.to_a
      assert_equal (0...1000).map { |row| readme_row(row).values }, f.each_row(as: :array).to_a
    end
  end

  def test_both_shapes_hold_the_same_values
    readme do |f|
      assert_equal f.each_row.map(&:values), f.each_row(as: :array).to_a
    end
  end

  def test_rows_hold_the_values_of_each_batch
    readme do |f|
      columns = f.each_batch(as: :array).to_a.transpose.map(&:flatten)

      assert_equal columns.transpose, f.each_row(as: :array).to_a
    end
  end

  def test_returns_the_reader
    readme do |f|
      assert_same f, f.each_row { |_row| nil }
      assert_same f, f.each_row(as: :array, columns: ["id"]) { |_row| nil }
    end
  end

  def test_block_parameters_destructure_an_array_row
    pairs = []
    readme { |f| f.each_row(as: :array, columns: %w[id cat]) { |id, cat| pairs << [cat, id] if id < 3 } }

    assert_equal [["alpha", 0], ["beta", 1], ["gamma", 2]], pairs
  end

  def test_values_across_row_groups_match_the_closed_form
    rows = Parket.open(fixture("gen", "rg8.parquet")) { |f| f.each_row(as: :array, columns: RG8_COLUMNS).to_a }

    assert_equal 1000, rows.size
    assert_equal [0, -1000, 0.0, "row-0", "g0", nil, true], rows[0]
    assert_equal [1, -997, 0.25, "row-1", "g0", nil, false], rows[1]
    assert_equal [2, -994, 0.5, "row-2", "g0", nil, true], rows[2]
    assert_equal [999, 1997, 249.75, nil, "g7", 999, false], rows[999]
    assert_equal (0...1000).map { |row| rg8_row(row) }, rows
    assert_equal [0, 143, 91, 200, 0, 500, 0], rows.transpose.map { |values| values.count(&:nil?) }
  end

  def test_hash_rows_across_row_groups_match_the_closed_form
    rows = Parket.open(fixture("gen", "rg8.parquet")) { |f| f.each_row(columns: RG8_COLUMNS).to_a }

    assert_equal({ "id" => 124, "n" => -628, "x" => 31.0, "s" => nil, "g" => "g0", "sparse" => nil, "flag" => true },
                 rows[124])
    assert_equal({ "id" => 125, "n" => -625, "x" => 31.25, "s" => "row-125", "g" => "g1", "sparse" => 125,
                   "flag" => false }, rows[125])
    assert_equal (0...1000).map { |row| RG8_COLUMNS.zip(rg8_row(row)).to_h }, rows
  end

  # dict.parquet: 600 rows in three row groups of 200, four string columns
  # that are dictionary-encoded, partly dictionary-encoded, and plain.
  def test_strings_in_every_page_encoding
    rows = Parket.open(fixture("gen", "dict.parquet")) { |f| f.each_row(as: :array).to_a }

    assert_equal 600, rows.size
    assert_equal ["alpha", "code-00", "value-0000", "p0"], rows[0]
    assert_equal ["beta", "code-01", "value-0001", "p1"], rows[1]
    assert_equal ["gamma", "code-02", "value-0002", "p2"], rows[2]
    assert_equal [nil, "code-49", "value-0599", "p599"], rows[599]
    expected = (0...600).map do |i|
      [i % 10 == 9 ? nil : CATS[i % 5], format("code-%02d", i % 50), format("value-%04d", i), "p#{i}"]
    end
    assert_equal expected, rows
    assert_equal 60, rows.count { |row| row[0].nil? }
  end

  # v2_zstd.parquet: 23 rows of data page v2, five rows to a page. Its
  # "tags" column is a list, which belongs to types_nested_test.
  def test_rows_are_filled_across_pages
    rows = Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      f.each_row(as: :array, columns: %w[id s cat flag]).to_a
    end

    assert_equal 23, rows.size
    assert_equal [0, nil, "alpha", true], rows[0]
    assert_equal [1, "s1", "beta", false], rows[1]
    assert_equal [2, "s2", "gamma", true], rows[2]
    assert_equal [6, nil, "beta", nil], rows[6]
    assert_equal [22, "s22", "gamma", true], rows[22]
  end

  # --- wide tables and odd names ---------------------------------------

  # wide1000.parquet: two rows of 1000 int32 columns, c<k> holding
  # [10 * k, 10 * k + 1]. A Hash row of it is too wide for the row scratch
  # and an Array row fills it almost to the last slot.
  def test_a_thousand_columns_as_hashes
    rows = Parket.open(fixture("gen", "wide1000.parquet")) { |f| f.each_row.to_a }

    assert_equal 2, rows.size
    assert_equal (0...1000).map { |k| "c#{k}" }, rows[0].keys
    assert_equal (0...1000).map { |k| "c#{k}" }, rows[1].keys
    assert_equal (0...1000).map { |k| 10 * k }, rows[0].values
    assert_equal (0...1000).map { |k| (10 * k) + 1 }, rows[1].values
    assert_equal [0, 9990], [rows[0]["c0"], rows[0]["c999"]]
    assert_equal [1, 9991], [rows[1]["c0"], rows[1]["c999"]]
  end

  def test_a_thousand_columns_as_arrays
    rows = Parket.open(fixture("gen", "wide1000.parquet")) { |f| f.each_row(as: :array).to_a }

    assert_equal [(0...1000).map { |k| 10 * k }, (0...1000).map { |k| (10 * k) + 1 }], rows
  end

  # names.parquet: column k holds [10 * k, 10 * k + 1, 10 * k + 2].
  def test_column_names_with_spaces_dots_and_non_ascii_text_are_keys
    rows = Parket.open(fixture("gen", "names.parquet")) { |f| f.each_row.to_a }

    assert_equal [{ "plain" => 0, "with space" => 10, "dot.ted" => 20, "a.b.c" => 30, "中文欄位" => 40, "été" => 50,
                    "🦀 crab" => 60, "CamelCase" => 70, "1digit" => 80, "kebab-case" => 90, "it's" => 100,
                    "semi;colon" => 110 },
                  { "plain" => 1, "with space" => 11, "dot.ted" => 21, "a.b.c" => 31, "中文欄位" => 41, "été" => 51,
                    "🦀 crab" => 61, "CamelCase" => 71, "1digit" => 81, "kebab-case" => 91, "it's" => 101,
                    "semi;colon" => 111 },
                  { "plain" => 2, "with space" => 12, "dot.ted" => 22, "a.b.c" => 32, "中文欄位" => 42, "été" => 52,
                    "🦀 crab" => 62, "CamelCase" => 72, "1digit" => 82, "kebab-case" => 92, "it's" => 102,
                    "semi;colon" => 112 }], rows
    assert_equal ["plain", "with space", "dot.ted", "a.b.c", "中文欄位", "été", "🦀 crab", "CamelCase", "1digit",
                  "kebab-case", "it's", "semi;colon"], rows[0].keys
    assert_equal [Encoding::UTF_8], rows[0].keys.map(&:encoding).uniq
    assert rows[0].keys.all?(&:valid_encoding?)
  end

  # A name with a dot is one column, not a path into another.
  def test_odd_column_names_can_be_selected
    Parket.open(fixture("gen", "names.parquet")) do |f|
      assert_equal [{ "a.b.c" => 30, "🦀 crab" => 60, "with space" => 10 },
                    { "a.b.c" => 31, "🦀 crab" => 61, "with space" => 11 },
                    { "a.b.c" => 32, "🦀 crab" => 62, "with space" => 12 }],
                   f.each_row(columns: ["a.b.c", :"🦀 crab", "with space"]).to_a
      assert_equal [[40, 20], [41, 21], [42, 22]], f.each_row(as: :array, columns: %w[中文欄位 dot.ted]).to_a
    end
  end

  # --- what is fresh and what is frozen --------------------------------

  def test_keys_are_the_same_frozen_strings_in_every_row
    readme do |f|
      rows = f.each_row.to_a
      keys = rows[0].keys

      assert keys.all?(&:frozen?)
      assert_equal [String], keys.map(&:class).uniq
      [1, 249, 250, 999].each do |row|
        rows[row].keys.zip(keys) { |key, first| assert_same first, key, "row #{row}" }
      end
      assert_equal 5, rows.flat_map(&:keys).uniq(&:object_id).size
    end
  end

  def test_keys_are_the_names_of_the_schema
    readme do |f|
      names = f.schema.names

      f.each_row.first(3).each do |row|
        row.keys.zip(names) { |key, name| assert_same name, key }
      end
      f.each_row(columns: %w[cat id]).first.keys.zip([names[4], names[0]]) { |key, name| assert_same name, key }
    end
  end

  def test_keys_of_a_later_scan_are_the_same_strings
    readme do |f|
      first = f.each_row.first.keys
      second = f.each_row.first.keys

      first.zip(second) { |one, two| assert_same one, two }
    end
  end

  def test_hash_rows_are_fresh_and_unfrozen
    readme do |f|
      first, second = f.each_row.first(2)

      refute_same first, second
      refute_predicate first, :frozen?
      first["extra"] = 1
      first.delete("age")
      first["id"] = :mine

      assert_equal({ "id" => 1, "age" => 1, "score" => 0.5, "name" => "user-1", "cat" => "beta" }, second)
      assert_equal({ "id" => 0, "age" => 0, "score" => 0.0, "name" => "user-0", "cat" => "alpha" }, f.each_row.first)
    end
  end

  # A block that changes the row it was given must not change the rows
  # that follow, which are built from the same scratch area.
  def test_changing_a_row_inside_the_block_leaves_the_following_rows_alone
    readme do |f|
      seen = []
      f.each_row(columns: %w[id cat]) do |row|
        seen << row.dup
        row.clear
        row["id"] = -1
      end

      assert_equal (0...1000).map { |row| { "id" => row, "cat" => CATS[row % 5] } }, seen

      seen = []
      f.each_row(as: :array, columns: %w[id cat]) do |row|
        seen << row.dup
        row.clear
        row << :mine << :other << :more
      end

      assert_equal (0...1000).map { |row| [row, CATS[row % 5]] }, seen
    end
  end

  def test_array_rows_are_fresh_and_unfrozen
    readme do |f|
      first, second = f.each_row(as: :array).first(2)

      refute_same first, second
      refute_predicate first, :frozen?
      first << :mine
      first[0] = nil

      assert_equal [1, 1, 0.5, "user-1", "beta"], second
      assert_equal [0, 0, 0.0, "user-0", "alpha"], f.each_row(as: :array).first
    end
  end

  def test_a_hash_row_has_no_default_and_compares_by_value
    readme do |f|
      row = f.each_row.first

      assert_nil row["missing"]
      assert_nil row.default
      assert_nil row.default_proc
      refute_predicate row, :compare_by_identity?
      assert_equal 0, row[+"id"]
      assert_equal "user-0", row.fetch("name")
    end
  end

  def test_string_values_are_frozen
    readme do |f|
      rows = f.each_row.first(20)

      assert rows.all? { |row| row["name"].frozen? && row["cat"].frozen? }
      assert_raises(FrozenError) { rows[0]["name"] << "x" }
      assert f.each_row(as: :array).first(20).all? { |row| row[3].frozen? && row[4].frozen? }
    end
  end

  # --- columns ---------------------------------------------------------

  def test_columns_selects_and_orders_the_output
    readme do |f|
      assert_equal [{ "cat" => "alpha", "id" => 0 }, { "cat" => "beta", "id" => 1 }],
                   f.each_row(columns: %w[cat id]).first(2)
      assert_equal %w[cat id], f.each_row(columns: %w[cat id]).first.keys
      assert_equal [[0.0, "user-0", 0], [0.5, "user-1", 1]],
                   f.each_row(columns: %w[score name age], as: :array).first(2)
    end
  end

  def test_a_single_column
    readme do |f|
      assert_equal (0...1000).map { |row| { "name" => "user-#{row}" } }, f.each_row(columns: ["name"]).to_a
      assert_equal (0...1000).map { |row| [row % 100] }, f.each_row(columns: ["age"], as: :array).to_a
    end
  end

  def test_columns_accepts_symbols
    readme do |f|
      assert_equal({ "age" => 0, "id" => 0 }, f.each_row(columns: [:age, "id"]).first)
    end
  end

  def test_unknown_column_raises_column_not_found
    readme do |f|
      error = assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: %w[id nope]) { flunk } }

      assert_equal 'column "nope" not found; available columns: "id", "age", "score", "name", "cat"',
                   error.message
    end
  end

  def test_empty_or_repeated_columns_are_argument_errors
    readme do |f|
      error = assert_raises(ArgumentError) { f.each_row(columns: []) { flunk } }
      assert_equal "columns must not be empty", error.message

      error = assert_raises(ArgumentError) { f.each_row(columns: ["id", :id]) { flunk } }
      assert_equal 'column "id" is selected more than once', error.message
    end
  end

  def test_columns_of_the_wrong_type_are_type_errors
    readme do |f|
      error = assert_raises(TypeError) { f.each_row(columns: "id") { flunk } }
      assert_equal "columns must be an Array or nil, got String", error.message

      error = assert_raises(TypeError) { f.each_row(columns: ["id", 1]) { flunk } }
      assert_equal "a column name must be a String or Symbol, got Integer", error.message
    end
  end

  def test_as_must_be_hash_or_array
    readme do |f|
      [:rows, "hash", nil, Hash].each do |shape|
        error = assert_raises(ArgumentError, "as: #{shape.inspect}") { f.each_row(as: shape) { flunk } }
        assert_equal "as must be :hash or :array, got #{shape.inspect}", error.message
      end
    end
  end

  def test_unknown_keyword_is_an_argument_error
    readme do |f|
      assert_raises(ArgumentError) { f.each_row(size: 10) { flunk } }
      assert_raises(ArgumentError) { f.each_row(:array) { flunk } }
    end
  end

  # --- a type without a converter --------------------------------------

  def test_unsupported_type_raises_before_any_row
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      error = assert_raises(Parket::UnsupportedError) { f.each_row(columns: %w[id interval]) { flunk } }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
    end
  end

  def test_unsupported_type_is_not_an_error_unless_selected
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      assert_equal [{ "id" => 1, "json" => '{"a":1}' }, { "id" => 2, "json" => nil }, { "id" => 3, "json" => "[]" }],
                   f.each_row(columns: %w[id json]).to_a
      assert_equal [["RED".b, 1], ["GREEN".b, 2], [nil, 3]], f.each_row(as: :array, columns: %w[enum id]).to_a
    end
  end

  # --- a name that occurs more than once -------------------------------

  # dup_names.parquet: columns a (int32), b, a (int32), a (string).
  def test_repeated_names_in_the_file_cannot_be_hash_keys
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      error = assert_raises(Parket::Error) { f.each_row { flunk } }

      assert_instance_of Parket::Error, error
      assert_equal 'column name "a" occurs more than once in this file, so its columns cannot be keys of ' \
                   "one Hash; read them with as: :array", error.message
    end
  end

  def test_repeated_names_in_the_file_read_as_arrays
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_equal [[1, "x", 10, "p"], [2, "y", 20, "q"], [3, "z", 30, "r"]], f.each_row(as: :array).to_a
    end
  end

  def test_a_repeated_name_selects_its_first_column
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_equal [{ "b" => "x", "a" => 1 }, { "b" => "y", "a" => 2 }, { "b" => "z", "a" => 3 }],
                   f.each_row(columns: %w[b a]).to_a
      assert_equal [[1], [2], [3]], f.each_row(as: :array, columns: ["a"]).to_a
    end
  end

  def test_repeated_names_in_the_file_are_raised_at_the_call
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      error = assert_raises(Parket::Error) { f.each_row }

      assert_equal 'column name "a" occurs more than once in this file, so its columns cannot be keys of ' \
                   "one Hash; read them with as: :array", error.message
      assert_equal 3, f.each_row(as: :array).size
      assert_equal 3, f.each_row(columns: %w[a b]).size
    end
  end

  # --- files and row groups without rows -------------------------------

  def test_file_without_rows_yields_nothing
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      assert_equal 0, f.num_rows
      assert_same f, f.each_row { flunk "yielded a row of an empty file" }
      assert_same f, f.each_row(as: :array) { flunk "yielded a row of an empty file" }
      assert_empty f.each_row.to_a
      assert_equal 0, f.each_row.size
      assert_raises(StopIteration) { f.each_row.next }
    end
  end

  def test_file_without_rows_written_by_another_tool_yields_nothing
    Parket.open(fixture("parquet-ruby", "empty_table.parquet")) do |f|
      assert_empty f.each_row.to_a
      assert_empty f.each_row(as: :array).to_a
    end
  end

  # repack_zero_row_group.parquet: four rows in one row group, and a second
  # row group that holds no rows.
  def test_row_group_without_rows_yields_nothing
    Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet")) do |f|
      assert_equal 2, f.num_row_groups
      assert_equal [{ "id" => 0 }, { "id" => 1 }, { "id" => 2 }, { "id" => 3 }], f.each_row.to_a
      assert_equal 4, f.each_row.size
    end
  end

  # --- without a block -------------------------------------------------

  def test_without_a_block_returns_an_enumerator
    readme do |f|
      assert_instance_of Enumerator, f.each_row
      assert_instance_of Enumerator, f.each_row(as: :array, columns: ["id"])
    end
  end

  def test_enumerator_yields_what_the_block_form_yields
    readme do |f|
      yielded = []
      f.each_row { |row| yielded << row }

      assert_equal 1000, yielded.size
      assert_equal yielded, f.each_row.to_a
    end
  end

  def test_size_is_the_number_of_rows
    readme do |f|
      assert_equal 1000, f.each_row.size
      assert_equal 1000, f.each_row(as: :array).size
      assert_equal 1000, f.each_row(columns: %w[cat id]).size
    end
    Parket.open(fixture("gen", "rg8.parquet")) { |f| assert_equal 1000, f.each_row(columns: ["id"]).size }
    Parket.open(fixture("gen", "dict.parquet")) { |f| assert_equal 600, f.each_row.size }
    Parket.open(fixture("gen", "wide1000.parquet")) { |f| assert_equal 2, f.each_row.size }
    Parket.open(fixture("gen", "primitives.parquet")) { |f| assert_equal 8, f.each_row(columns: ["i8"]).size }
  end

  def test_size_is_exact
    %w[readme rg8 dict v2_zstd names].each do |name|
      Parket.open(fixture("gen", "#{name}.parquet")) do |f|
        enum = f.each_row(as: :array, columns: [f.column_names.first])

        assert_equal enum.count, enum.size, name
        assert_equal f.num_rows, enum.size, name
      end
    end
  end

  def test_size_does_not_start_a_scan
    readme do |f|
      enum = f.each_row(columns: ["id"])

      assert_equal 1000, enum.size
      assert_equal 1000, enum.size
      assert_equal({ "id" => 0 }, enum.next)
    end
  end

  def test_next_and_peek
    readme do |f|
      enum = f.each_row(columns: %w[id cat])

      assert_equal({ "id" => 0, "cat" => "alpha" }, enum.next)
      assert_equal({ "id" => 1, "cat" => "beta" }, enum.peek)
      assert_equal({ "id" => 1, "cat" => "beta" }, enum.peek)
      assert_equal({ "id" => 1, "cat" => "beta" }, enum.next)
      assert_equal({ "id" => 2, "cat" => "gamma" }, enum.next)
    end
  end

  def test_next_crosses_row_groups_and_raises_stop_iteration_at_the_end
    readme do |f|
      enum = f.each_row(as: :array, columns: ["id"])

      assert_equal (0...1000).map { |row| [row] }, Array.new(1000) { enum.next }
      assert_raises(StopIteration) { enum.next }
      assert_raises(StopIteration) { enum.peek }
    end
  end

  def test_rewind_starts_a_new_scan
    readme do |f|
      enum = f.each_row(as: :array, columns: ["id"])

      assert_equal [[0], [1], [2]], Array.new(3) { enum.next }
      enum.rewind
      assert_equal [[0], [1]], Array.new(2) { enum.next }
    end
  end

  def test_two_enumerators_advance_independently
    readme do |f|
      one = f.each_row(columns: ["id"])
      two = f.each_row(columns: ["name"], as: :array)

      assert_equal({ "id" => 0 }, one.next)
      assert_equal ["user-0"], two.next
      assert_equal({ "id" => 1 }, one.next)
      assert_equal({ "id" => 2 }, one.next)
      assert_equal ["user-1"], two.next
    end
  end

  def test_every_run_is_a_scan_of_its_own
    readme do |f|
      enum = f.each_row
      first = enum.to_a
      second = enum.to_a

      assert_equal first, second
      refute_same first[0], second[0]
    end
  end

  def test_first_lazy_and_each_slice
    readme do |f|
      assert_equal({ "id" => 0, "cat" => "alpha" }, f.each_row(columns: %w[id cat]).first)
      assert_equal [[0], [1], [2]], f.each_row(as: :array, columns: ["id"]).first(3)
      assert_equal %w[user-4 user-9 user-14],
                   f.each_row.lazy.select { |row| row["cat"] == "epsilon" }.map { |row| row["name"] }.first(3)
      assert_equal [[0, 1, 2], [3, 4, 5]],
                   f.each_row(as: :array, columns: ["id"]).each_slice(3).first(2).map(&:flatten)
      assert_equal 499_500, f.each_row(columns: ["id"]).sum { |row| row["id"] }
      assert_equal [[{ "id" => 0 }, 0], [{ "id" => 1 }, 1]], f.each_row(columns: ["id"]).with_index.first(2)
    end
  end

  def test_keyword_arguments_reach_every_run
    readme do |f|
      enum = f.each_row(as: :array, columns: %w[cat id])

      2.times do
        rows = enum.to_a

        assert_equal 1000, rows.size
        assert_equal [["alpha", 0], ["beta", 1]], rows.first(2)
      end
      assert_equal ["alpha", 0], enum.next
    end
  end

  # The selection is taken when the enumerator is made, not when it runs.
  def test_changing_the_columns_array_afterwards_changes_nothing
    readme do |f|
      columns = ["id"]
      enum = f.each_row(columns:)
      columns << "age"

      assert_equal({ "id" => 0 }, enum.first)
    end
  end

  def test_argument_errors_are_raised_at_the_call
    readme do |f|
      assert_equal "as must be :hash or :array, got :rows", assert_raises(ArgumentError) { f.each_row(as: :rows) }.message
      assert_equal "columns must not be empty", assert_raises(ArgumentError) { f.each_row(columns: []) }.message
      assert_equal 'column "id" is selected more than once',
                   assert_raises(ArgumentError) { f.each_row(columns: %w[id id]) }.message
      assert_equal "a column name must be a String or Symbol, got Integer",
                   assert_raises(TypeError) { f.each_row(columns: [1]) }.message
      assert_equal 'column "nope" not found; available columns: "id", "age", "score", "name", "cat"',
                   assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: ["nope"]) }.message
    end
  end

  def test_unsupported_column_is_raised_at_the_call
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      error = assert_raises(Parket::UnsupportedError) { f.each_row(columns: %w[id interval]) }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_instance_of Enumerator, f.each_row(columns: %w[id json])
    end
  end

  # --- close -----------------------------------------------------------

  def test_closed_reader_raises
    reader = readme
    reader.close

    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { reader.each_row { flunk } }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { reader.each_row }.message
  end

  def test_enumerator_that_outlives_its_reader_raises_when_it_starts
    enum = readme(&:each_row)

    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.next }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.first }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.to_a }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.size }.message
  end

  # --- sources and threads ---------------------------------------------

  def test_every_kind_of_source_reads_the_same
    path = fixture("gen", "readme.parquet")
    expected = (0...1000).map { |row| readme_row(row) }

    assert_equal expected, Parket.open(path) { |f| f.each_row.to_a }
    File.open(path, "rb") { |file| assert_equal expected, Parket.open(file) { |f| f.each_row.to_a } }
    assert_equal expected, Parket.open(StringIO.new(File.binread(path))) { |f| f.each_row.to_a }
  end

  # The file is too small for parket to start a thread over, so the
  # second round takes the threshold away; see concurrency_test, which
  # also checks that threads are then really started.
  def test_rows_do_not_depend_on_threads
    expected = (0...1000).map { |row| readme_row(row) }

    [0, 1, 4].each do |threads|
      assert_equal expected, readme(threads:) { |f| f.each_row.to_a }, "threads: #{threads}"
    end

    previous = Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    begin
      [0, 1, 4, 8].each do |threads|
        [1024, 9, 0].each do |slots|
          with_row_scratch(slots) do
            assert_equal expected, readme(threads:) { |f| f.each_row.to_a }, "threads: #{threads}, slots: #{slots}"
          end
        end
        assert_equal expected.map(&:values), readme(threads:) { |f| f.each_row(as: :array).to_a },
                     "threads: #{threads}"
      end
    ensure
      Parket.__send__(:_tuning, **previous)
    end
  end

  # --- how many rows fit the scratch area ------------------------------

  # A readme row takes 10 slots as a Hash and 5 as an Array. 1024 is the
  # real size; 25 holds two Hash rows with slots to spare; 10 holds one; 9
  # holds no Hash row, and 4 no row at all, which is the path a table of
  # more than a thousand columns takes.
  def test_rows_do_not_depend_on_how_many_fit_the_scratch
    hashes = (0...1000).map { |row| readme_row(row) }
    arrays = hashes.map(&:values)

    [1024, 25, 10, 9, 5, 4, 1, 0].each do |slots|
      with_row_scratch(slots) do
        readme do |f|
          assert_equal hashes, f.each_row.to_a, "slots: #{slots}"
          assert_equal arrays, f.each_row(as: :array).to_a, "slots: #{slots}"
        end
      end
    end
  end

  def test_the_scratch_setting_is_restored
    with_row_scratch(7) { assert_equal 7, Parket.__send__(:_row_scratch, 7) }

    assert_equal 1024, Parket.__send__(:_row_scratch, 1024)
    # More than the scratch has is capped, not an error.
    assert_equal 1024, Parket.__send__(:_row_scratch, 1_000_000)
    assert_equal 1024, Parket.__send__(:_row_scratch, 1024)
  end

  def test_the_scratch_hook_is_private
    assert_raises(NoMethodError) { Parket._row_scratch(8) }
  end

  # A table that is wide for real: at 2000 slots a Hash row never fits the
  # scratch, and at 1000 an Array row just does, one row at a time.
  def test_a_thousand_columns_do_not_depend_on_how_many_fit_the_scratch
    values = [(0...1000).map { |k| 10 * k }, (0...1000).map { |k| (10 * k) + 1 }]
    names = (0...1000).map { |k| "c#{k}" }

    [1024, 1000, 999].each do |slots|
      with_row_scratch(slots) do
        Parket.open(fixture("gen", "wide1000.parquet")) do |f|
          rows = f.each_row.to_a

          assert_equal [names, names], rows.map(&:keys), "slots: #{slots}"
          assert_equal values, rows.map(&:values), "slots: #{slots}"
          assert_equal values, f.each_row(as: :array).to_a, "slots: #{slots}"
        end
      end
    end
  end

  # Keys keep their identity on the path that inserts them one at a time.
  def test_keys_of_rows_too_wide_for_the_scratch_are_the_names_of_the_schema
    with_row_scratch(4) do
      readme do |f|
        names = f.schema.names
        rows = f.each_row.to_a

        [0, 63, 64, 999].each do |row|
          rows[row].keys.zip(names) { |key, name| assert_same name, key, "row #{row}" }
        end
        refute_same rows[0], rows[1]
        refute_predicate rows[0], :frozen?
      end
    end
  end

  # Every type the scan can read so far, with its nulls, through each of
  # the three shapes of the row loop.
  def test_nulls_and_strings_do_not_depend_on_how_many_fit_the_scratch
    columns = %w[bool i64 u64 f64 str bin req_str]
    expected = [
      [true, -9_223_372_036_854_775_808, 0, 0.1, "", "".b, "a"],
      [false, 9_223_372_036_854_775_807, 18_446_744_073_709_551_615, 1.7976931348623157e+308, "héllo 🦀",
       "\xFF\x00\xFE".b, "b"],
      [nil, nil, nil, nil, nil, nil, "c"]
    ]

    [1024, 15, 7, 6].each do |slots|
      with_row_scratch(slots) do
        Parket.open(fixture("gen", "primitives.parquet")) do |f|
          assert_equal expected, f.each_row(as: :array, columns:).first(3), "slots: #{slots}"
          assert_equal expected.map { |row| columns.zip(row).to_h }, f.each_row(columns:).first(3), "slots: #{slots}"
        end
      end
    end
  end
end
