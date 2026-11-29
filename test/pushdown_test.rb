# frozen_string_literal: true

require "test_helper"
require "stringio"

# columns:, row_groups:, offset: and limit: on each_row and each_batch. The
# expected values are the literals and closed forms of
# test/fixtures/gen/README.md.
class PushdownTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # rg8.parquet: 1000 rows in eight row groups of 125, so row group g holds
  # rows 125 * g ... 125 * (g + 1). These are all of its columns, in file
  # order.
  RG8_COLUMNS = %w[id n x s g d sparse flag].freeze

  def rg8(&)
    Parket.open(fixture("gen", "rg8.parquet"), &)
  end

  def rg8_row(row)
    [row,
     row % 7 == 3 ? nil : (row * 3) - 1000,
     row % 11 == 5 ? nil : row * 0.25,
     row % 5 == 4 ? nil : "row-#{row}",
     "g#{row / 125}",
     (row % 13).zero? ? nil : Date.new(1970, 1, 1) + row,
     (row / 125).odd? ? row : nil,
     row.even?]
  end

  def rg8_rows(rows)
    rows.map { |row| rg8_row(row) }
  end

  # The ids a row scan yields, which name the rows it read.
  def ids(reader, **)
    reader.each_row(as: :array, columns: ["id"], **).to_a.flatten
  end

  # rg8.parquet with 40 bytes flipped at +at+. Where the bytes belong was
  # found by reading every column and row group of the damaged file.
  def damaged_rg8(at, &)
    bytes = File.binread(fixture("gen", "rg8.parquet"))
    40.times { |i| bytes.setbyte(at + i, bytes.getbyte(at + i) ^ 0xFF) }
    Parket.open(StringIO.new(bytes), &)
  end

  # Inside the "s" column of row group 0, and of row group 2.
  S_OF_ROW_GROUP_0 = 2000
  S_OF_ROW_GROUP_2 = 9000

  # --- columns ---------------------------------------------------------

  def test_columns_come_out_in_the_requested_order
    rg8 do |f|
      rows = f.each_row(columns: %w[flag g id]).to_a

      assert_equal({ "flag" => true, "g" => "g0", "id" => 0 }, rows[0])
      assert_equal({ "flag" => false, "g" => "g7", "id" => 999 }, rows[999])
      assert_equal %w[flag g id], rows[0].keys
      assert_equal ["row-1", 1, 0.25, -997], f.each_row(as: :array, columns: %w[s id x n]).to_a[1]
    end
  end

  def test_batch_columns_come_out_in_the_requested_order
    rg8 do |f|
      batch = f.each_batch(size: 2, columns: %w[g x id]).first

      assert_equal({ "g" => %w[g0 g0], "x" => [0.0, 0.25], "id" => [0, 1] }, batch)
      assert_equal %w[g x id], batch.keys
      assert_equal [[true, false], %w[row-0 row-1], [0, 1]],
                   f.each_batch(size: 2, as: :array, columns: %w[flag s id]).first
    end
  end

  def test_every_order_of_four_columns
    # Where each of the four sits in a row of RG8_COLUMNS.
    positions = { "id" => 0, "s" => 3, "d" => 5, "flag" => 7 }

    rg8 do |f|
      positions.keys.permutation.each do |columns|
        rows = f.each_row(as: :array, columns:).to_a

        assert_equal (0...1000).map { |row| rg8_row(row).values_at(*positions.values_at(*columns)) }, rows,
                     "columns: #{columns.inspect}"
      end
    end
  end

  # Rows 1 and 999 as the README lists them, which pins the closed form
  # of every column, the date among them.
  def test_all_columns_without_naming_them
    rg8 do |f|
      rows = f.each_row(as: :array).to_a

      assert_equal [1, -997, 0.25, "row-1", "g0", Date.new(1970, 1, 2), nil, false], rows[1]
      assert_equal [999, 1997, 249.75, nil, "g7", Date.new(1972, 9, 26), 999, false], rows[999]
      assert_equal rg8_rows(0...1000), rows
      assert_equal [NilClass, Date, Date], rows.first(3).map { |row| row[5].class }
      assert_equal RG8_COLUMNS, f.each_row(limit: 1).first.keys
      assert_equal rg8_rows(0...1000).transpose, f.each_batch(as: :array).to_a.transpose.map(&:flatten)
    end
  end

  def test_all_columns_in_reverse
    rg8 do |f|
      assert_equal rg8_rows(0...1000).map(&:reverse), f.each_row(as: :array, columns: RG8_COLUMNS.reverse).to_a
      assert_equal rg8_rows(0...1000).transpose.reverse,
                   f.each_batch(as: :array, columns: RG8_COLUMNS.reverse).to_a.transpose.map(&:flatten)
    end
  end

  def test_columns_may_be_symbols
    rg8 do |f|
      assert_equal [{ "g" => "g0", "id" => 0 }], f.each_row(columns: %i[g id], limit: 1).to_a
      assert_equal [{ "n" => -1000, "flag" => true }], f.each_row(columns: [:n, "flag"], limit: 1).to_a
      assert_equal [{ "x" => [0.0], "id" => [0] }], f.each_batch(columns: %i[x id], limit: 1).to_a
    end
  end

  def test_unknown_column_lists_the_available_names
    message = 'column "nope" not found; available columns: "id", "n", "x", "s", "g", "d", "sparse", "flag"'

    rg8 do |f|
      error = assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: %w[id nope]) { flunk } }
      assert_equal message, error.message
      error = assert_raises(Parket::ColumnNotFoundError) { f.each_batch(columns: [:nope]) { flunk } }
      assert_equal message, error.message
      # Names match exactly: no case folding, no surrounding space.
      assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: ["ID"]) { flunk } }
      assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: ["id "]) { flunk } }
    end
  end

  def test_empty_and_repeated_columns_are_argument_errors
    rg8 do |f|
      assert_equal "columns must not be empty",
                   assert_raises(ArgumentError) { f.each_row(columns: []) { flunk } }.message
      assert_equal "columns must not be empty",
                   assert_raises(ArgumentError) { f.each_batch(columns: []) { flunk } }.message
      assert_equal 'column "s" is selected more than once',
                   assert_raises(ArgumentError) { f.each_row(columns: %w[id s s]) { flunk } }.message
      assert_equal 'column "g" is selected more than once',
                   assert_raises(ArgumentError) { f.each_batch(columns: ["g", :id, :g]) { flunk } }.message
    end
  end

  def test_columns_of_another_type_are_type_errors
    rg8 do |f|
      assert_equal "a column name must be a String or Symbol, got Integer",
                   assert_raises(TypeError) { f.each_row(columns: ["id", 0]) { flunk } }.message
      assert_equal "a column name must be a String or Symbol, got NilClass",
                   assert_raises(TypeError) { f.each_batch(columns: [nil]) { flunk } }.message
      assert_equal "a column name must be a String or Symbol, got Array",
                   assert_raises(TypeError) { f.each_row(columns: [%w[id n]]) { flunk } }.message
      assert_equal "columns must be an Array or nil, got Symbol",
                   assert_raises(TypeError) { f.each_row(columns: :id) { flunk } }.message
      assert_equal "columns must be an Array or nil, got Hash",
                   assert_raises(TypeError) { f.each_batch(columns: { "id" => true }) { flunk } }.message
    end
  end

  # A column that is left out is not decoded: damage to it goes unnoticed.
  def test_columns_that_are_not_selected_are_not_read
    damaged_rg8(S_OF_ROW_GROUP_0) do |f|
      assert_raises(Parket::FormatError) { f.each_row(columns: RG8_COLUMNS) { nil } }
      assert_raises(Parket::FormatError) { f.each_row(columns: ["s"]) { nil } }
      assert_equal rg8_rows(0...1000).map { |row| row.values_at(0, 1, 2, 4, 5, 6, 7) },
                   f.each_row(as: :array, columns: %w[id n x g d sparse flag]).to_a
    end
  end

  # --- row groups ------------------------------------------------------

  def test_one_row_group
    rg8 do |f|
      assert_equal rg8_rows(375...500), f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: 3).to_a
      assert_equal (0...125).to_a, ids(f, row_groups: 0)
      assert_equal (875...1000).to_a, ids(f, row_groups: 7)
      assert_equal (875...1000).to_a, ids(f, row_groups: [7])
    end
  end

  def test_row_groups_are_read_in_the_given_order
    rg8 do |f|
      assert_equal [*625...750, *0...125, *250...375], ids(f, row_groups: [5, 0, 2])
      assert_equal 7.downto(0).flat_map { |group| (group * 125...(group + 1) * 125).to_a },
                   ids(f, row_groups: [7, 6, 5, 4, 3, 2, 1, 0])
      assert_equal rg8_rows([*875...1000, *125...250]),
                   f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: [7, 1]).to_a
    end
  end

  def test_row_groups_as_a_range
    rg8 do |f|
      assert_equal (250...625).to_a, ids(f, row_groups: 2..4)
      assert_equal (250...500).to_a, ids(f, row_groups: 2...4)
      assert_equal (750...1000).to_a, ids(f, row_groups: (6..))
      assert_equal (0...250).to_a, ids(f, row_groups: (..1))
      assert_equal (0...125).to_a, ids(f, row_groups: (...1))
      assert_equal (0...1000).to_a, ids(f, row_groups: 0..7)
      assert_equal (0...1000).to_a, ids(f, row_groups: (nil..nil))
      assert_equal (500...625).to_a, ids(f, row_groups: 4..4)
    end
  end

  def test_no_row_groups_select_no_rows
    rg8 do |f|
      [[], 3...3, 5..2, (8..), (...0)].each do |row_groups|
        assert_empty f.each_row(row_groups:, columns: ["id"]).to_a, "row_groups: #{row_groups.inspect}"
        assert_equal 0, f.each_row(columns: RG8_COLUMNS, row_groups:).size, "row_groups: #{row_groups.inspect}"
        assert_same f, f.each_batch(columns: RG8_COLUMNS, row_groups:) { flunk "yielded a batch" },
                    "row_groups: #{row_groups.inspect}"
        assert_equal 0, f.each_batch(columns: RG8_COLUMNS, row_groups:).size, "row_groups: #{row_groups.inspect}"
      end
    end
  end

  def test_nil_row_groups_reads_every_row_group
    rg8 do |f|
      assert_equal (0...1000).to_a, ids(f, row_groups: nil)
    end
  end

  def test_row_group_out_of_range_is_an_index_error
    rg8 do |f|
      {
        8 => 8, -1 => -1, [0, 8] => 8, [3, -2, 1] => -2, (6..8) => 8, (6...10) => 8, (9..12) => 9,
        (-1..2) => -1, (2..-1) => -1, (..-3) => -3, (10**30) => 10**30, (0..10**30) => 8, [8, 8] => 8
      }.each do |row_groups, index|
        error = assert_raises(IndexError, "row_groups: #{row_groups.inspect}") { f.each_row(row_groups:) { flunk } }

        assert_equal "row group #{index} is out of range for a file with 8 row groups", error.message
        assert_instance_of IndexError, error
        assert_raises(IndexError, "row_groups: #{row_groups.inspect}") { f.each_batch(row_groups:) { flunk } }
      end
    end
  end

  def test_repeated_row_group_is_an_argument_error
    rg8 do |f|
      assert_equal "row group 1 is selected more than once",
                   assert_raises(ArgumentError) { f.each_row(row_groups: [1, 1]) { flunk } }.message
      assert_equal "row group 0 is selected more than once",
                   assert_raises(ArgumentError) { f.each_batch(row_groups: [0, 3, 5, 0]) { flunk } }.message
    end
  end

  def test_row_groups_of_another_type_are_type_errors
    rg8 do |f|
      assert_equal "row_groups must be an Integer, an Array, a Range or nil, got String",
                   assert_raises(TypeError) { f.each_row(row_groups: "1") { flunk } }.message
      assert_equal "row_groups must be an Integer, an Array, a Range or nil, got Float",
                   assert_raises(TypeError) { f.each_batch(row_groups: 1.0) { flunk } }.message
      assert_equal "row_groups must be an Integer, an Array, a Range or nil, got Enumerator::ArithmeticSequence",
                   assert_raises(TypeError) { f.each_row(row_groups: (0..6) % 2) { flunk } }.message
      assert_equal "a row group index must be an Integer, got Float",
                   assert_raises(TypeError) { f.each_row(row_groups: [0, 1.0]) { flunk } }.message
      assert_equal "a row group index must be an Integer, got Range",
                   assert_raises(TypeError) { f.each_row(row_groups: [0..1]) { flunk } }.message
      assert_equal "a row group Range must have Integer ends, got 1.0..2",
                   assert_raises(TypeError) { f.each_row(row_groups: 1.0..2) { flunk } }.message
      assert_equal 'a row group Range must have Integer ends, got "a".."b"',
                   assert_raises(TypeError) { f.each_batch(row_groups: "a".."b") { flunk } }.message
    end
  end

  def test_batches_of_selected_row_groups
    rg8 do |f|
      batches = f.each_batch(size: 100, columns: ["id"], row_groups: [7, 0]).to_a

      assert_equal [100, 25, 100, 25], batches.map { |cols| cols["id"].size }
      assert_equal [875, 975, 0, 100], batches.map { |cols| cols["id"].first }
      assert_equal [*875...1000, *0...125], batches.flat_map { |cols| cols["id"] }
    end
  end

  # repack_zero_row_group.parquet: four rows in one row group, and a second
  # row group that holds no rows.
  def test_selecting_a_row_group_without_rows
    Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet")) do |f|
      assert_empty f.each_row(row_groups: 1).to_a
      assert_equal 0, f.each_row(row_groups: 1).size
      assert_equal 0, f.each_batch(row_groups: 1).size
      assert_equal [{ "id" => 0 }, { "id" => 1 }, { "id" => 2 }, { "id" => 3 }], f.each_row(row_groups: [1, 0]).to_a
      assert_equal [{ "id" => 2 }, { "id" => 3 }], f.each_row(row_groups: [1, 0], offset: 2).to_a
      assert_raises(IndexError) { f.each_row(row_groups: 2) { flunk } }
    end
  end

  def test_file_without_row_groups
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      error = assert_raises(IndexError) { f.each_row(row_groups: 0) { flunk } }

      assert_equal "row group 0 is out of range for a file with 0 row groups", error.message
      assert_empty f.each_row(row_groups: []).to_a
      assert_empty f.each_row(row_groups: (0..), offset: 3, limit: 2).to_a
      assert_empty f.each_batch(offset: 0, limit: 10).to_a
    end
  end

  # A row group that is left out is not read: damage to it goes unnoticed.
  def test_row_groups_that_are_not_selected_are_not_read
    damaged_rg8(S_OF_ROW_GROUP_0) do |f|
      assert_raises(Parket::FormatError) { f.each_row(columns: RG8_COLUMNS, row_groups: 0) { nil } }
      assert_equal rg8_rows(125...1000), f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: (1..)).to_a
      assert_equal rg8_rows([*875...1000, *125...250]),
                   f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: [7, 1]).to_a
    end
  end

  # --- offset and limit ------------------------------------------------

  def test_limit
    rg8 do |f|
      assert_equal rg8_rows(0...3), f.each_row(as: :array, columns: RG8_COLUMNS, limit: 3).to_a
      assert_equal [0], ids(f, limit: 1)
      assert_equal (0...125).to_a, ids(f, limit: 125)
      assert_equal (0...126).to_a, ids(f, limit: 126)
      assert_equal (0...1000).to_a, ids(f, limit: 1000)
      assert_equal (0...1000).to_a, ids(f, limit: 1001)
      assert_equal (0...1000).to_a, ids(f, limit: 10**30)
      assert_equal (0...1000).to_a, ids(f, limit: nil)
    end
  end

  def test_limit_zero_reads_nothing
    rg8 do |f|
      assert_same f, f.each_row(columns: RG8_COLUMNS, limit: 0) { flunk "yielded a row" }
      assert_same f, f.each_batch(columns: RG8_COLUMNS, limit: 0) { flunk "yielded a batch" }
      assert_empty f.each_row(columns: RG8_COLUMNS, limit: 0, offset: 10).to_a
    end
  end

  def test_offset
    rg8 do |f|
      assert_equal rg8_rows(997...1000), f.each_row(as: :array, columns: RG8_COLUMNS, offset: 997).to_a
      assert_equal (1...1000).to_a, ids(f, offset: 1)
      assert_equal (125...1000).to_a, ids(f, offset: 125)
      assert_equal [999], ids(f, offset: 999)
      assert_empty ids(f, offset: 1000)
      assert_empty ids(f, offset: 1001)
      assert_empty ids(f, offset: 10**30)
    end
  end

  def test_offset_and_limit_across_a_row_group_boundary
    rg8 do |f|
      assert_equal rg8_rows(120...130), f.each_row(as: :array, columns: RG8_COLUMNS, offset: 120, limit: 10).to_a
      assert_equal [{ "id" => 124, "g" => "g0", "s" => nil }, { "id" => 125, "g" => "g1", "s" => "row-125" }],
                   f.each_row(columns: %w[id g s], offset: 124, limit: 2).to_a
      assert_equal rg8_rows(100...900), f.each_row(as: :array, columns: RG8_COLUMNS, offset: 100, limit: 800).to_a
    end
  end

  def test_every_split_of_offset_and_limit
    all = (0...1000).to_a

    rg8 do |f|
      [0, 1, 124, 125, 126, 249, 250, 500, 874, 875, 999, 1000, 1001].each do |offset|
        [nil, 0, 1, 124, 125, 126, 250, 251, 999, 1000, 2000].each do |limit|
          expected = limit ? (all[offset, limit] || []) : (all[offset..] || [])

          assert_equal expected, ids(f, offset:, limit:), "offset: #{offset}, limit: #{limit.inspect}"
        end
      end
    end
  end

  def test_offset_and_limit_count_rows_after_the_row_group_selection
    rg8 do |f|
      assert_equal [*850...875, *125...150], ids(f, row_groups: [6, 1], offset: 100, limit: 50)
      assert_equal (500...510).to_a, ids(f, row_groups: 4, limit: 10)
      assert_equal (615...625).to_a, ids(f, row_groups: 4, offset: 115, limit: 50)
      assert_empty ids(f, row_groups: 4, offset: 125)
      assert_equal rg8_rows([*370...375, *0...5]),
                   f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: [2, 0], offset: 120, limit: 10).to_a
    end
  end

  # v2_zstd.parquet: 23 rows in one row group, five rows to a data page.
  # Row i: id i; s nil when i % 3 == 0, else "s<i>"; cat CATS[i % 5]; flag
  # nil when i % 7 == 6, else i.even?. Its "tags" column is a list.
  def test_offset_and_limit_inside_and_across_pages
    row = ->(i) { [i, (i % 3).zero? ? nil : "s#{i}", CATS[i % 5], i % 7 == 6 ? nil : i.even?] }
    columns = %w[id s cat flag]

    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      assert_equal [[7, "s7", "gamma", false], [8, "s8", "delta", true], [9, nil, "epsilon", false]],
                   f.each_row(as: :array, columns:, offset: 7, limit: 3).to_a
      [[0, 23], [1, 3], [4, 2], [5, 5], [7, 9], [12, 11], [19, 4], [22, 1], [3, 20]].each do |offset, limit|
        assert_equal (offset...offset + limit).map(&row), f.each_row(as: :array, columns:, offset:, limit:).to_a,
                     "offset: #{offset}, limit: #{limit}"
      end
    end
  end

  # dict.parquet: 600 rows in three row groups of 200, 50 rows to a data
  # page. Row i: cat nil when i % 10 == 9, else CATS[i % 5]; code
  # "code-<i % 50>"; fallback "value-<i>"; plain "p<i>".
  def test_offset_and_limit_in_dictionary_encoded_strings
    row = lambda do |i|
      [i % 10 == 9 ? nil : CATS[i % 5], format("code-%02d", i % 50), format("value-%04d", i), "p#{i}"]
    end

    Parket.open(fixture("gen", "dict.parquet")) do |f|
      assert_equal [[nil, "code-49", "value-0199", "p199"], ["alpha", "code-00", "value-0200", "p200"]],
                   f.each_row(as: :array, offset: 199, limit: 2).to_a
      [[0, 600], [49, 2], [170, 100], [199, 202], [333, 1], [401, 199]].each do |offset, limit|
        assert_equal (offset...offset + limit).map(&row), f.each_row(as: :array, offset:, limit:).to_a,
                     "offset: #{offset}, limit: #{limit}"
      end
    end
  end

  def test_batches_under_offset_and_limit
    rg8 do |f|
      batches = f.each_batch(size: 50, columns: %w[id g], offset: 100, limit: 300).to_a

      # 25 rows are left of row group 0, and 25 are wanted of row group 3.
      assert_equal [25, 50, 50, 25, 50, 50, 25, 25], batches.map { |cols| cols["id"].size }
      assert_equal (100...400).to_a, batches.flat_map { |cols| cols["id"] }
      batches.each { |cols| assert_equal 1, cols["g"].uniq.size, "a batch spans two row groups" }
      assert_equal %w[g0 g1 g1 g1 g2 g2 g2 g3], batches.map { |cols| cols["g"].first }
    end
  end

  def test_a_limit_one_row_past_a_row_group_adds_a_batch
    rg8 do |f|
      assert_equal [[125]], f.each_batch(as: :array, columns: ["id"], limit: 125).map { |cols| cols.map(&:size) }
      assert_equal [[125], [1]], f.each_batch(as: :array, columns: ["id"], limit: 126).map { |cols| cols.map(&:size) }
      assert_equal [[[124]], [[125]]], f.each_batch(as: :array, columns: ["id"], offset: 124, limit: 2).to_a
    end
  end

  def test_batch_values_under_offset_and_limit_match_the_closed_form
    rg8 do |f|
      columns = f.each_batch(size: 64, as: :array, columns: RG8_COLUMNS, offset: 60, limit: 500).to_a

      assert_equal rg8_rows(60...560), columns.flat_map(&:transpose)
    end
  end

  # repack_no_page_index.parquet: ids 0...5000 in five row groups of 1000.
  def test_batches_under_offset_and_limit_in_larger_row_groups
    Parket.open(fixture("parquet-ruby", "repack_no_page_index.parquet")) do |f|
      batches = f.each_batch(size: 300, as: :array, offset: 950, limit: 1100).to_a

      assert_equal [50, 300, 300, 300, 100, 50], batches.map { |cols| cols[0].size }
      assert_equal (950...2050).to_a, batches.flat_map(&:first)
      assert_equal 6, f.each_batch(size: 300, offset: 950, limit: 1100).size
      assert_equal (2999...3002).to_a, f.each_row(as: :array, offset: 2999, limit: 3).to_a.flatten
      assert_equal [*4990...5000, *0...10],
                   f.each_row(as: :array, row_groups: [4, 0], offset: 990, limit: 20).to_a.flatten
    end
  end

  def test_offset_must_be_a_non_negative_integer
    rg8 do |f|
      [-1, 1.5, nil, "1", [1], 0..1].each do |offset|
        error = assert_raises(ArgumentError, "offset: #{offset.inspect}") { f.each_row(offset:) { flunk } }

        assert_equal "offset must be a non-negative Integer, got #{offset.inspect}", error.message
        assert_raises(ArgumentError, "offset: #{offset.inspect}") { f.each_batch(offset:) { flunk } }
      end
    end
  end

  def test_limit_must_be_a_non_negative_integer_or_nil
    rg8 do |f|
      [-1, 1.5, "1", [1], 0..1, false].each do |limit|
        error = assert_raises(ArgumentError, "limit: #{limit.inspect}") { f.each_row(limit:) { flunk } }

        assert_equal "limit must be a non-negative Integer or nil, got #{limit.inspect}", error.message
        assert_raises(ArgumentError, "limit: #{limit.inspect}") { f.each_batch(limit:) { flunk } }
      end
    end
  end

  # Rows outside the offset and limit are not read: damage to the row
  # groups that hold none of the wanted rows goes unnoticed.
  def test_row_groups_outside_offset_and_limit_are_not_read
    damaged_rg8(S_OF_ROW_GROUP_2) do |f|
      assert_raises(Parket::FormatError) { f.each_row(columns: RG8_COLUMNS) { nil } }
      assert_equal rg8_rows(0...250), f.each_row(as: :array, columns: RG8_COLUMNS, limit: 250).to_a
      assert_raises(Parket::FormatError) { f.each_row(columns: RG8_COLUMNS, limit: 251) { nil } }
      assert_equal rg8_rows(375...1000), f.each_row(as: :array, columns: RG8_COLUMNS, offset: 375).to_a
      assert_raises(Parket::FormatError) { f.each_row(columns: RG8_COLUMNS, offset: 374) { nil } }
      assert_equal rg8_rows([*240...250, *375...385]),
                   f.each_row(as: :array, columns: RG8_COLUMNS, row_groups: [1, 3], offset: 115, limit: 20).to_a
    end
  end

  # --- enumerators -----------------------------------------------------

  def test_row_enumerator_size_under_every_option
    rg8 do |f|
      assert_equal 125, f.each_row(columns: RG8_COLUMNS, row_groups: 3).size
      assert_equal 375, f.each_row(columns: RG8_COLUMNS, row_groups: [5, 0, 2]).size
      assert_equal 250, f.each_row(columns: RG8_COLUMNS, row_groups: (6..)).size
      assert_equal 10, f.each_row(columns: RG8_COLUMNS, limit: 10).size
      assert_equal 3, f.each_row(columns: RG8_COLUMNS, offset: 997).size
      assert_equal 0, f.each_row(columns: RG8_COLUMNS, offset: 1000).size
      assert_equal 800, f.each_row(columns: RG8_COLUMNS, offset: 100, limit: 800).size
      assert_equal 50, f.each_row(columns: RG8_COLUMNS, row_groups: [6, 1], offset: 100, limit: 50).size
      assert_equal 150, f.each_row(columns: RG8_COLUMNS, row_groups: [6, 1], offset: 100).size
      assert_equal 1000, f.each_row(as: :array, columns: ["id"], limit: 10**30).size
    end
  end

  def test_batch_enumerator_size_under_every_option
    rg8 do |f|
      assert_equal 1, f.each_batch(columns: RG8_COLUMNS, row_groups: 3).size
      assert_equal 3, f.each_batch(columns: RG8_COLUMNS, size: 50, row_groups: 3).size
      assert_equal 6, f.each_batch(columns: RG8_COLUMNS, size: 100, row_groups: [5, 0, 2]).size
      assert_equal 1, f.each_batch(columns: RG8_COLUMNS, limit: 125).size
      assert_equal 2, f.each_batch(columns: RG8_COLUMNS, limit: 126).size
      assert_equal 8, f.each_batch(columns: RG8_COLUMNS, size: 50, offset: 100, limit: 300).size
      assert_equal 2, f.each_batch(columns: RG8_COLUMNS, size: 50, row_groups: [6, 1], offset: 100, limit: 50).size
      assert_equal 0, f.each_batch(columns: RG8_COLUMNS, size: 1, offset: 1000).size
      assert_equal 7, f.each_batch(columns: RG8_COLUMNS, size: 1, offset: 993).size
    end
  end

  def test_enumerator_size_is_what_the_scan_yields
    options = [
      { row_groups: [7, 2] }, { row_groups: 1..5, offset: 77 }, { offset: 124, limit: 252 }, { limit: 0 },
      { row_groups: [], limit: 5 }, { row_groups: [4, 3], offset: 1, limit: 248 }, { offset: 999 }
    ]

    rg8 do |f|
      options.each do |selection|
        rows = f.each_row(columns: ["id"], **selection)

        assert_equal rows.count, rows.size, "each_row #{selection.inspect}"
        [1, 7, 60, 125, 126, 8192].each do |size|
          batches = f.each_batch(size:, columns: ["id"], **selection)

          assert_equal batches.count, batches.size, "each_batch size: #{size}, #{selection.inspect}"
        end
      end
    end
  end

  def test_arguments_are_checked_when_the_enumerator_is_made
    rg8 do |f|
      assert_raises(IndexError) { f.each_row(row_groups: 8) }
      assert_raises(IndexError) { f.each_batch(row_groups: [0, 9]) }
      assert_raises(ArgumentError) { f.each_row(row_groups: [2, 2]) }
      assert_raises(TypeError) { f.each_batch(row_groups: "0") }
      assert_raises(ArgumentError) { f.each_row(offset: -1) }
      assert_raises(ArgumentError) { f.each_batch(limit: -1) }
      assert_raises(Parket::ColumnNotFoundError) { f.each_row(columns: ["nope"], limit: 1) }
    end
  end

  def test_options_reach_every_run_of_an_enumerator
    rg8 do |f|
      rows = f.each_row(as: :array, columns: %w[g id], row_groups: [6, 1], offset: 124, limit: 3)
      batches = f.each_batch(size: 2, columns: ["id"], row_groups: (5..), offset: 123, limit: 5)

      2.times do
        assert_equal [["g6", 874], ["g1", 125], ["g1", 126]], rows.to_a
        assert_equal [{ "id" => [748, 749] }, { "id" => [750, 751] }, { "id" => [752] }], batches.to_a
      end
      assert_equal ["g6", 874], rows.next
      assert_equal ["g1", 125], rows.next
      assert_equal({ "id" => [748, 749] }, batches.next)
      rows.rewind

      assert_equal ["g6", 874], rows.next
    end
  end

  # The selection is taken when the enumerator is made, not when it runs.
  def test_changing_the_row_groups_array_afterwards_changes_nothing
    rg8 do |f|
      row_groups = [2]
      enum = f.each_row(as: :array, columns: ["id"], row_groups:)
      row_groups << 3 << 3

      assert_equal 125, enum.size
      assert_equal (250...375).to_a, enum.to_a.flatten
    end
  end

  def test_the_row_groups_array_is_left_as_it_was
    rg8 do |f|
      row_groups = [1, 0]
      f.each_row(columns: RG8_COLUMNS, row_groups:, limit: 1) { nil }

      assert_equal [1, 0], row_groups
      refute_predicate row_groups, :frozen?
    end
  end

  def test_lazy_and_first_with_pushdown
    rg8 do |f|
      assert_equal [752, 754],
                   f.each_row(columns: ["id"], offset: 751).lazy.map { |row| row["id"] }.select(&:even?).first(2)
      assert_equal({ "id" => 875 }, f.each_row(columns: ["id"], row_groups: [7, 0]).first)
    end
  end

  # --- the extension checks for itself ---------------------------------

  # The Ruby wrappers check every index first. The extension must not rely
  # on that: an index it lets through makes arrow-rs panic.
  def test_the_native_entry_points_validate_what_they_are_given
    rg8 do |f|
      error = assert_raises(IndexError) { f.__send__(:_scan_size, nil, true, ["id"], [8], 0, nil) }
      assert_equal "row group 8 is out of range for a file with 8 row groups", error.message
      error = assert_raises(ArgumentError) { f.__send__(:_each_row, true, ["id"], [1, 1], 0, nil) { flunk } }
      assert_equal "row group 1 is selected more than once", error.message
      error = assert_raises(IndexError) { f.__send__(:_each_batch, 10, true, ["id"], [0, 2**40], 0, nil) { flunk } }
      assert_equal "row group #{2**40} is out of range for a file with 8 row groups", error.message
      assert_raises(Parket::ColumnNotFoundError) { f.__send__(:_each_row, true, ["nope"], nil, 0, nil) { flunk } }
      assert_raises(ArgumentError) { f.__send__(:_each_batch, 10, true, [], nil, 0, nil) { flunk } }
      assert_raises(ArgumentError) { f.__send__(:_scan_size, nil, true, %w[id id], nil, 0, nil) }
    end
  end

  def test_the_native_entry_points_take_any_offset_and_limit
    rg8 do |f|
      assert_equal 0, f.__send__(:_scan_size, nil, true, ["id"], nil, 2**62, nil)
      assert_equal 1000, f.__send__(:_scan_size, nil, true, ["id"], nil, 0, 2**62)
      assert_equal 0, f.__send__(:_scan_size, 10, true, ["id"], nil, 2**62, 2**62)
      assert_equal 1, f.__send__(:_scan_size, 10, true, ["id"], [7], 124, 2**62)
    end
  end

  # --- close -----------------------------------------------------------

  def test_closed_reader_raises
    reader = rg8
    reader.close

    [
      -> { reader.each_row(row_groups: 0) { flunk } },
      -> { reader.each_batch(limit: 1) { flunk } },
      -> { reader.each_row(offset: 1) },
      -> { reader.each_batch(row_groups: [1, 0], offset: 1, limit: 1).size }
    ].each do |scan|
      assert_equal "reader is closed", assert_raises(Parket::ClosedError, &scan).message
    end
  end
end
