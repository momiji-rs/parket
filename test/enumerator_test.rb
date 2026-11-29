# frozen_string_literal: true

require "test_helper"

# each_batch without a block. The each_row half arrives with each_row.
class EnumeratorTest < Minitest::Test
  # readme.parquet: 1000 rows in four row groups of 250. Row i is
  # id i, age i % 100, score i * 0.5, name "user-i", cat CATS[i % 5].
  def readme(&)
    Parket.open(fixture("gen", "readme.parquet"), &)
  end

  # --- what comes back -------------------------------------------------

  def test_without_a_block_returns_an_enumerator
    readme do |f|
      assert_instance_of Enumerator, f.each_batch
      assert_instance_of Enumerator, f.each_batch(size: 10, as: :array, columns: ["id"])
    end
  end

  def test_enumerator_yields_what_the_block_form_yields
    readme do |f|
      yielded = []
      f.each_batch(size: 300) { |cols| yielded << cols }

      assert_equal yielded, f.each_batch(size: 300).to_a
      assert_equal 4, yielded.size
    end
  end

  # --- size ------------------------------------------------------------

  def test_size_is_the_number_of_batches
    readme do |f|
      assert_equal 4, f.each_batch.size
      assert_equal 4, f.each_batch(size: 250).size
      assert_equal 8, f.each_batch(size: 249).size
      assert_equal 12, f.each_batch(size: 100).size
      assert_equal 1000, f.each_batch(size: 1).size
      assert_equal 4, f.each_batch(size: 10**30).size
    end
  end

  def test_size_is_exact
    readme do |f|
      [1, 7, 100, 249, 250, 251, 8192].each do |size|
        enum = f.each_batch(size:, columns: ["id"])

        assert_equal enum.count, enum.size, "size: #{size}"
      end
    end
  end

  def test_size_counts_per_row_group
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      assert_equal 8, f.each_batch(columns: ["id"]).size
      assert_equal 24, f.each_batch(size: 50, columns: ["id"]).size
      assert_equal 16, f.each_batch(size: 124, columns: ["id"]).size
    end
  end

  def test_size_does_not_depend_on_shape_or_columns
    readme do |f|
      assert_equal 12, f.each_batch(size: 100, as: :array).size
      assert_equal 12, f.each_batch(size: 100, columns: %w[cat id]).size
    end
  end

  def test_size_of_a_file_without_rows_is_zero
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      assert_equal 0, f.each_batch.size
      assert_equal 0, f.each_batch(size: 1).size
      assert_raises(StopIteration) { f.each_batch.next }
    end
  end

  # repack_zero_row_group.parquet: four rows in one row group, and a second
  # row group that holds no rows and so yields no batch.
  def test_size_skips_a_row_group_without_rows
    Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet")) do |f|
      assert_equal 2, f.num_row_groups
      assert_equal 1, f.each_batch.size
      assert_equal 2, f.each_batch(size: 3).size
    end
  end

  def test_size_does_not_read_the_file
    readme do |f|
      enum = f.each_batch(size: 100)

      assert_equal 12, enum.size
      assert_equal 12, enum.size
      assert_equal 0, enum.next["id"].first
    end
  end

  # --- external iteration ----------------------------------------------

  def test_next_and_peek
    readme do |f|
      enum = f.each_batch(size: 100, columns: ["id"])

      assert_equal 0, enum.next["id"].first
      assert_equal 100, enum.peek["id"].first
      assert_equal 100, enum.peek["id"].first
      assert_equal 100, enum.next["id"].first
      assert_equal [200, 249], enum.next["id"].minmax
      assert_equal [250, 349], enum.next["id"].minmax
    end
  end

  def test_next_raises_stop_iteration_at_the_end
    readme do |f|
      enum = f.each_batch(columns: ["id"])

      assert_equal [0, 250, 500, 750], Array.new(4) { enum.next["id"].first }
      assert_raises(StopIteration) { enum.next }
      assert_raises(StopIteration) { enum.peek }
    end
  end

  def test_rewind_starts_a_new_scan
    readme do |f|
      enum = f.each_batch(size: 100, columns: ["id"])

      assert_equal [0, 100, 200], Array.new(3) { enum.next["id"].first }
      enum.rewind
      assert_equal [0, 100], Array.new(2) { enum.next["id"].first }
    end
  end

  def test_loop_ends_on_stop_iteration
    firsts = []
    readme do |f|
      enum = f.each_batch(columns: ["id"])
      loop { firsts << enum.next["id"].first }
    end

    assert_equal [0, 250, 500, 750], firsts
  end

  def test_two_enumerators_advance_independently
    readme do |f|
      one = f.each_batch(size: 100, columns: ["id"])
      two = f.each_batch(size: 250, columns: ["name"], as: :array)

      assert_equal 0, one.next["id"].first
      assert_equal "user-0", two.next[0].first
      assert_equal 100, one.next["id"].first
      assert_equal "user-250", two.next[0].first
      assert_equal 200, one.next["id"].first
    end
  end

  def test_every_run_is_a_scan_of_its_own
    readme do |f|
      enum = f.each_batch(size: 400)
      first = enum.to_a
      second = enum.to_a

      assert_equal first, second
      refute_same first[0], second[0]
      refute_same first[0]["id"], second[0]["id"]
    end
  end

  # --- Enumerable ------------------------------------------------------

  def test_first
    readme do |f|
      assert_equal({ "id" => [0, 1, 2], "cat" => %w[alpha beta gamma] },
                   f.each_batch(size: 3, columns: %w[id cat]).first)
      assert_equal [[[0, 1]], [[2, 3]]], f.each_batch(size: 2, columns: ["id"], as: :array).first(2)
    end
  end

  def test_lazy
    readme do |f|
      sums = f.each_batch(size: 100, columns: ["id"]).lazy.map { |cols| cols["id"].sum }

      assert_equal [4950, 14_950], sums.first(2)
      assert_equal [93_625, 156_125],
                   f.each_batch(columns: ["id"]).lazy.map { |cols| cols["id"].sum }.select { |sum| sum > 50_000 }.first(2)
    end
  end

  def test_each_slice
    readme do |f|
      slices = f.each_batch(columns: ["id"]).each_slice(3).map { |group| group.map { |cols| cols["id"].first } }

      assert_equal [[0, 250, 500], [750]], slices
    end
  end

  def test_with_index_and_map
    readme do |f|
      indexed = f.each_batch(size: 100, columns: ["age"]).with_index.map { |cols, index| [index, cols["age"].size] }

      assert_equal [[0, 100], [1, 100], [2, 50], [3, 100]], indexed.first(4)
      assert_equal 12, indexed.size
      assert_equal 49_500, f.each_batch(columns: ["age"]).sum { |cols| cols["age"].sum }
    end
  end

  def test_zip_of_two_scans
    readme do |f|
      pairs = f.each_batch(columns: ["id"]).zip(f.each_batch(columns: ["cat"], as: :array))

      assert_equal [[0, "alpha"], [250, "alpha"], [500, "alpha"], [750, "alpha"]],
                   pairs.map { |ids, cats| [ids["id"].first, cats[0].first] }
    end
  end

  # --- arguments -------------------------------------------------------

  def test_keyword_arguments_reach_every_run
    readme do |f|
      enum = f.each_batch(size: 100, as: :array, columns: %w[cat id])

      2.times do
        batches = enum.to_a

        assert_equal 12, batches.size
        assert_equal [%w[alpha beta], [0, 1]], batches[0].map { |values| values.first(2) }
        assert_equal [100, 100], batches[0].map(&:size)
      end
      assert_equal [%w[alpha beta], [0, 1]], enum.next.map { |values| values.first(2) }
    end
  end

  # The selection is taken when the enumerator is made, not when it runs.
  def test_changing_the_columns_array_afterwards_changes_nothing
    readme do |f|
      columns = ["id"]
      enum = f.each_batch(columns:)
      columns << "age"

      assert_equal ["id"], enum.first.keys
      assert_equal 4, enum.size
    end
  end

  def test_argument_errors_are_raised_at_the_call
    readme do |f|
      assert_equal "size must be a positive Integer, got 0", assert_raises(ArgumentError) { f.each_batch(size: 0) }.message
      assert_equal "as must be :hash or :array, got :rows", assert_raises(ArgumentError) { f.each_batch(as: :rows) }.message
      assert_equal "columns must not be empty", assert_raises(ArgumentError) { f.each_batch(columns: []) }.message
      assert_equal 'column "id" is selected more than once',
                   assert_raises(ArgumentError) { f.each_batch(columns: %w[id id]) }.message
      assert_equal "a column name must be a String or Symbol, got Integer",
                   assert_raises(TypeError) { f.each_batch(columns: [1]) }.message
      assert_equal 'column "nope" not found; available columns: "id", "age", "score", "name", "cat"',
                   assert_raises(Parket::ColumnNotFoundError) { f.each_batch(columns: ["nope"]) }.message
    end
  end

  def test_unsupported_column_is_raised_at_the_call
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      error = assert_raises(Parket::UnsupportedError) { f.each_batch(columns: %w[id interval]) }

      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_instance_of Enumerator, f.each_batch(columns: %w[id json])
    end
  end

  # dup_names.parquet: the name "a" occurs three times, so only the Array
  # shape can hold all of its columns.
  def test_repeated_names_in_the_file_are_raised_at_the_call
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      error = assert_raises(Parket::Error) { f.each_batch }

      assert_equal 'column name "a" occurs more than once in this file, so its columns cannot be keys of ' \
                   "one Hash; read them with as: :array", error.message
      assert_equal 1, f.each_batch(as: :array).size
      assert_equal 1, f.each_batch(columns: %w[a b]).size
    end
  end

  # --- close -----------------------------------------------------------

  def test_closed_reader_raises_at_the_call
    reader = readme
    reader.close

    error = assert_raises(Parket::ClosedError) { reader.each_batch }
    assert_equal "reader is closed", error.message
  end

  def test_enumerator_that_outlives_its_reader_raises_when_it_starts
    enum = readme { |f| f.each_batch(size: 100) }

    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.next }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.first }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.to_a }.message
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.size }.message
  end

  def test_enumerator_running_when_its_reader_closes_raises_at_the_next_batch
    reader = readme
    enum = reader.each_batch(size: 100, columns: ["id"])

    assert_equal 0, enum.next["id"].first
    reader.close
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.next }.message
  end

  # --- abandoned enumerators -------------------------------------------

  # An enumerator dropped after one `next` leaves its scan suspended on a
  # fiber that is never resumed. Its state has to be reclaimed by the GC.
  def test_abandoned_enumerators_are_reclaimed
    cursor = Parket.const_get(:Cursor)
    count_cursors = lambda do
      3.times { GC.start }
      ObjectSpace.each_object(cursor).count
    end

    readme do |f|
      before = count_cursors.call
      abandon_enumerators(f, 200)

      assert_operator count_cursors.call - before, :<, 20
      assert_equal 0, f.each_batch(columns: ["id"]).first["id"].first
    end
  end

  # In a method of its own so that no enumerator stays in a local of the
  # test's frame.
  def abandon_enumerators(reader, count)
    count.times do
      enum = reader.each_batch(size: 10)
      enum.next
    end
    nil
  end
end
