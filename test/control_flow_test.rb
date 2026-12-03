# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "handmade"

# Leaving the block of a scan in every way Ruby has, and what is left
# behind: the reader still works, and the scan's state is given back.
class ControlFlowTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  class Halt < StandardError; end

  # Not a StandardError: a bare `rescue` does not catch it.
  class Abort < Exception; end

  # readme.parquet: 1000 rows in four row groups of 250. Row i is
  # id i, age i % 100, score i * 0.5, name "user-i", cat CATS[i % 5].
  # A row scan decodes one row group of it at a time.
  def readme(&)
    Parket.open(fixture("gen", "readme.parquet"), &)
  end

  def first_row
    { "id" => 0, "age" => 0, "score" => 0.0, "name" => "user-0", "cat" => "alpha" }
  end

  # See each_row_test: with few enough slots, rows take the path of a
  # table too wide for the row scratch.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  # --- break -----------------------------------------------------------

  def test_break_stops_the_scan_and_returns_its_value
    seen = 0
    result = readme do |f|
      f.each_row do |row|
        seen += 1
        break row["name"] if row["id"] == 6
      end
    end

    assert_equal "user-6", result
    assert_equal 7, seen
  end

  def test_break_without_a_value_returns_nil
    readme do |f|
      assert_nil(f.each_row { break })
      assert_nil(f.each_row(as: :array) { break })
    end
  end

  def test_break_from_an_array_row_scan
    readme do |f|
      assert_equal [300, 0, 150.0, "user-300", "alpha"], f.each_row(as: :array) { |row| break row if row[0] == 300 }
    end
  end

  # Row 250 is the first row of the second row group, and row 251 one in
  # the middle of a decoded batch.
  def test_break_at_and_after_a_row_group_boundary
    readme do |f|
      [0, 249, 250, 251, 999].each do |last|
        seen = []
        result = f.each_row(columns: ["id"]) do |row|
          seen << row["id"]
          break :stopped if row["id"] == last
        end

        assert_equal :stopped, result, "break at row #{last}"
        assert_equal (0..last).to_a, seen, "break at row #{last}"
      end
    end
  end

  def test_the_reader_reads_from_the_start_after_a_break
    readme do |f|
      f.each_row { |row| break if row["id"] == 500 }

      assert_equal first_row, f.each_row.first
      assert_equal 1000, f.each_row.count
      assert_equal 1000, f.num_rows
    end
  end

  def test_break_closes_the_reader_of_an_open_block
    reader = nil
    result = Parket.open(fixture("gen", "readme.parquet")) do |f|
      reader = f
      f.each_row { |row| break row["cat"] if row["id"] == 3 }
    end

    assert_equal "delta", result
    assert_predicate reader, :closed?
  end

  def test_ensure_inside_the_block_runs_on_break
    cleaned = []
    readme do |f|
      f.each_row(columns: ["id"]) do |row|
        break if row["id"] == 2
      ensure
        cleaned << row["id"]
      end
    end

    assert_equal [0, 1, 2], cleaned
  end

  def test_break_from_a_batch_scan
    readme do |f|
      assert_equal [100, 199], f.each_batch(size: 100, as: :array) { |cols| break cols[0].minmax if cols[0][0] == 100 }
    end
  end

  # --- next ------------------------------------------------------------

  def test_next_moves_on_to_the_following_row
    seen = []
    readme do |f|
      f.each_row(columns: ["id"]) do |row|
        next if row["id"].odd?
        next :ignored if row["id"] > 8

        seen << row["id"]
      end
    end

    assert_equal [0, 2, 4, 6, 8], seen
  end

  def test_the_value_of_the_block_is_ignored
    readme do |f|
      assert_same f, f.each_row { |row| row["id"] }
      assert_same f, f.each_row { false }
      assert_same f, f.each_row(as: :array) { nil }
    end
  end

  # --- raise -----------------------------------------------------------

  def test_an_exception_in_the_block_propagates_with_its_class_and_message
    seen = 0
    error = assert_raises(Halt) do
      readme do |f|
        f.each_row do |row|
          seen += 1
          raise Halt, "stop at #{row["name"]}" if row["id"] == 4
        end
      end
    end

    assert_equal "stop at user-4", error.message
    assert_equal 5, seen
  end

  def test_the_exception_object_itself_is_raised
    halt = Halt.new("mine")
    raised = assert_raises(Halt) { readme { |f| f.each_row(as: :array) { raise halt } } }

    assert_same halt, raised
    assert_equal __FILE__, raised.backtrace_locations.first.path
  end

  def test_an_exception_that_is_not_a_standard_error_propagates
    error = assert_raises(Abort) { readme { |f| f.each_row { raise Abort, "out" } } }

    assert_equal "out", error.message
    assert_raises(Interrupt) { readme { |f| f.each_row { raise Interrupt } } }
  end

  # A scan is not a `loop`: StopIteration is an error like any other.
  def test_stop_iteration_in_the_block_is_not_swallowed
    readme do |f|
      assert_raises(StopIteration) { f.each_row { raise StopIteration } }
      assert_raises(KeyError) { f.each_row { |row| row.fetch("missing") } }
      assert_raises(NoMethodError) { f.each_row(as: :array) { |row| row.no_such_method } }
    end
  end

  def test_an_exception_rescued_inside_the_block_does_not_stop_the_scan
    rescued = []
    seen = 0
    readme do |f|
      f.each_row(columns: ["id"]) do |row|
        seen += 1
        raise Halt, "row #{row["id"]}" if (row["id"] % 400).zero?
      rescue Halt => e
        rescued << e.message
      end
    end

    assert_equal ["row 0", "row 400", "row 800"], rescued
    assert_equal 1000, seen
  end

  def test_the_reader_reads_from_the_start_after_an_exception
    readme do |f|
      assert_raises(Halt) { f.each_row { |row| raise Halt if row["id"] == 700 } }

      assert_equal first_row, f.each_row.first
      assert_equal (0...1000).to_a, f.each_row(as: :array, columns: ["id"]).map(&:first)
    end
  end

  def test_an_exception_closes_the_reader_of_an_open_block
    reader = nil
    assert_raises(Halt) do
      Parket.open(fixture("gen", "readme.parquet")) do |f|
        reader = f
        f.each_row { raise Halt }
      end
    end

    assert_predicate reader, :closed?
  end

  def test_an_exception_from_a_batch_scan
    error = assert_raises(Halt) do
      readme { |f| f.each_batch(size: 100, as: :array) { |cols| raise Halt, cols[0].first.to_s if cols[0].first == 200 } }
    end

    assert_equal "200", error.message
  end

  # --- throw -----------------------------------------------------------

  def test_throw_leaves_the_scan_with_its_value
    seen = 0
    result = catch(:found) do
      readme do |f|
        f.each_row do |row|
          seen += 1
          throw :found, row["score"] if row["id"] == 9
        end
      end
      :not_thrown
    end

    assert_in_delta 4.5, result
    assert_equal 10, seen
  end

  def test_throw_without_a_matching_catch_is_an_uncaught_throw_error
    error = assert_raises(UncaughtThrowError) { readme { |f| f.each_row { throw :nowhere } } }

    assert_equal :nowhere, error.tag
  end

  def test_throw_from_an_array_row_scan_and_a_batch_scan
    readme do |f|
      assert_equal "user-251", catch(:found) { f.each_row(as: :array) { |row| throw :found, row[3] if row[0] == 251 } }
      assert_equal 250, catch(:found) { f.each_batch { |cols| throw :found, cols["id"].first if cols["id"].first.positive? } }
      assert_equal first_row, f.each_row.first
    end
  end

  # --- return ----------------------------------------------------------

  def name_of(reader, id)
    reader.each_row { |row| return row["name"] if row["id"] == id }
    :not_found
  end

  def first_batch_with(reader, id)
    reader.each_batch(size: 100, columns: ["id"]) { |cols| return cols["id"].first if cols["id"].include?(id) }
    :not_found
  end

  def test_return_from_the_enclosing_method
    readme do |f|
      assert_equal "user-0", name_of(f, 0)
      assert_equal "user-333", name_of(f, 333)
      assert_equal "user-999", name_of(f, 999)
      assert_equal :not_found, name_of(f, 1000)
      # No batch spans two row groups, so the one holding row 345 starts
      # with the second row group, at row 250.
      assert_equal 250, first_batch_with(f, 345)
      assert_equal 100, first_batch_with(f, 199)
      assert_equal :not_found, first_batch_with(f, 1000)
      assert_equal first_row, f.each_row.first
    end
  end

  def test_return_from_a_lambda_only_leaves_the_lambda
    seen = []
    pick = lambda do |row|
      return if row["id"] > 2

      seen << row["id"]
    end
    readme { |f| f.each_row(columns: ["id"], &pick) }

    assert_equal [0, 1, 2], seen
  end

  # --- Enumerable methods that stop early ------------------------------

  def test_enumerable_methods_that_stop_early
    readme do |f|
      assert_equal({ "id" => 42, "cat" => "gamma" }, f.each_row(columns: %w[id cat]).find { |row| row["id"] == 42 })
      assert_equal [[0], [1], [2]], f.each_row(as: :array, columns: ["id"]).take_while { |row| row[0] < 3 }
      assert_equal 7, f.each_row(columns: ["id"]).find_index { |row| row["id"] == 7 }
      assert f.each_row(columns: ["age"]).any? { |row| row["age"] == 99 }
      assert_equal [[0, "alpha"], [1, "beta"]], f.each_row(as: :array, columns: %w[id cat]).first(2)
      assert_equal first_row, f.each_row.first
    end
  end

  # --- scans inside scans ----------------------------------------------

  def test_a_row_scan_inside_a_row_scan
    pairs = []
    readme do |f|
      f.each_row(columns: ["id"]) do |outer|
        break if outer["id"] == 3

        f.each_row(as: :array, columns: ["cat"]) do |inner|
          break if inner[0] == "gamma"

          pairs << [outer["id"], inner[0]]
        end
      end
    end

    assert_equal [[0, "alpha"], [0, "beta"], [1, "alpha"], [1, "beta"], [2, "alpha"], [2, "beta"]], pairs
  end

  def test_the_outer_scan_is_not_disturbed_by_a_full_inner_scan
    outer_ids = []
    inner_sums = []
    readme do |f|
      f.each_row(columns: %w[id name]) do |outer|
        next unless (outer["id"] % 250).zero?

        outer_ids << outer["name"]
        inner_sums << f.each_row(columns: ["age"]).sum { |inner| inner["age"] }
      end
    end

    assert_equal %w[user-0 user-250 user-500 user-750], outer_ids
    assert_equal [49_500] * 4, inner_sums
  end

  def test_a_batch_scan_inside_a_row_scan_and_the_reverse
    readme do |f|
      found = []
      f.each_row(columns: ["id"]) do |row|
        break if row["id"] == 2

        f.each_batch(size: 400, columns: ["name"]) { |cols| found << [row["id"], cols["name"].first] }
      end

      assert_equal [[0, "user-0"], [0, "user-250"], [0, "user-500"], [0, "user-750"],
                    [1, "user-0"], [1, "user-250"], [1, "user-500"], [1, "user-750"]], found

      firsts = []
      f.each_batch(columns: ["id"]) do |cols|
        firsts << f.each_row(as: :array, columns: ["id"]).find { |row| row[0] == cols["id"].last }
      end

      assert_equal [[249], [499], [749], [999]], firsts
    end
  end

  def test_three_scans_deep
    triples = []
    readme do |f|
      f.each_row(columns: ["id"]).first(2).each do |one|
        f.each_row(as: :array, columns: ["age"]) do |two|
          break if two[0] == 2

          f.each_row(columns: ["cat"]) do |three|
            break if three["cat"] == "gamma"

            triples << [one["id"], two[0], three["cat"]]
          end
        end
      end
    end

    assert_equal [[0, 0, "alpha"], [0, 0, "beta"], [0, 1, "alpha"], [0, 1, "beta"],
                  [1, 0, "alpha"], [1, 0, "beta"], [1, 1, "alpha"], [1, 1, "beta"]], triples
  end

  def test_an_exception_in_an_inner_scan_leaves_both
    seen = []
    error = assert_raises(Halt) do
      readme do |f|
        f.each_row(columns: ["id"]) do |outer|
          f.each_row(columns: ["id"]) do |inner|
            seen << [outer["id"], inner["id"]]
            raise Halt, "inner" if inner["id"] == 1 && outer["id"] == 1
          end
        end
      end
    end

    assert_equal "inner", error.message
    assert_equal [1, 1], seen.last
    assert_equal 1002, seen.size
  end

  def test_throw_from_an_inner_scan_leaves_both
    readme do |f|
      result = catch(:out) do
        f.each_row(columns: ["id"]) do |outer|
          f.each_row(columns: ["name"]) do |inner|
            throw :out, [outer["id"], inner["name"]] if outer["id"] == 2 && inner["name"] == "user-5"
          end
        end
      end

      assert_equal [2, "user-5"], result
      assert_equal first_row, f.each_row.first
    end
  end

  def test_scans_of_two_readers_interleave
    readme do |one|
      Parket.open(fixture("gen", "rg8.parquet")) do |two|
        left = one.each_row(as: :array, columns: ["name"])
        right = two.each_row(as: :array, columns: ["s"])

        assert_equal [["user-0", "row-0"], ["user-1", "row-1"], ["user-2", "row-2"]],
                     Array.new(3) { left.next + right.next }
      end
    end
  end

  # --- close -----------------------------------------------------------

  # The rows of the batch in hand, here one row group, are still yielded;
  # the scan stops at the next batch boundary.
  def test_closing_inside_the_block_raises_at_the_next_batch
    reader = readme
    seen = []
    error = assert_raises(Parket::ClosedError) do
      reader.each_row(columns: %w[id name]) do |row|
        reader.close
        seen << row["name"]
      end
    end

    assert_equal "reader is closed", error.message
    assert_equal (0...250).map { |row| "user-#{row}" }, seen
    assert_predicate reader, :closed?
  end

  def test_closing_in_the_last_batch_ends_the_scan_with_closed_error
    reader = readme
    seen = 0
    assert_raises(Parket::ClosedError) do
      reader.each_row(as: :array, columns: ["id"]) do |row|
        seen += 1
        reader.close if row[0] == 999
      end
    end

    assert_equal 1000, seen
  end

  def test_closing_and_breaking_raises_nothing
    reader = readme
    result = reader.each_row do |row|
      reader.close
      break row["id"]
    end

    assert_equal 0, result
    assert_predicate reader, :closed?
  end

  def test_enumerator_running_when_its_reader_closes_raises_at_the_next_batch
    reader = readme
    enum = reader.each_row(as: :array, columns: ["id"])

    assert_equal [0], enum.next
    reader.close
    assert_equal (1...250).map { |row| [row] }, Array.new(249) { enum.next }
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { enum.next }.message
  end

  def test_closing_inside_an_inner_scan_stops_the_outer_one_too
    reader = readme
    seen = []
    assert_raises(Parket::ClosedError) do
      reader.each_row(columns: ["id"]) do |outer|
        seen << outer["id"]
        reader.each_row(columns: ["id"]) { |inner| reader.close if inner["id"] == 10 }
      end
    end

    assert_equal [0], seen
  end

  # --- rows too wide for the scratch area ------------------------------

  def test_every_way_out_of_the_wide_row_loop
    with_row_scratch(4) do
      readme do |f|
        assert_equal "user-70", f.each_row { |row| break row["name"] if row["id"] == 70 }
        assert_equal "70", assert_raises(Halt) { f.each_row(as: :array) { |row| raise Halt, row[0].to_s if row[0] == 70 } }.message
        assert_equal 35.0, catch(:found) { f.each_row { |row| throw :found, row["score"] if row["id"] == 70 } }
        assert_equal "user-70", name_of(f, 70)
        assert_equal [0, 2, 4], f.each_row(columns: ["id"]).filter_map { |row| row["id"] if row["id"].even? }.first(3)
        assert_equal first_row, f.each_row.first
      end
    end
  end

  # --- running out of stack --------------------------------------------

  # File and `columns:` of each nested scan. The default selection matters:
  # an explicit list is checked in Ruby first, and that call happens to
  # look at the stack just before the native one. A zstd string column
  # and the other codecs go deeper into arrow-rs than plain integers.
  DEEP_SCAN_FILES = [
    %w[readme.parquet all], %w[readme.parquet id], %w[v2_zstd.parquet id,s,cat,flag], %w[codecs.parquet all]
  ].freeze

  # Running out of stack inside a scan has to be a SystemStackError every
  # time: on the main thread, on another thread and on a fiber. Ruby only
  # looks for the end of the stack where Ruby code is called, and leaves
  # less room below that point than arrow-rs and the row scratch use. A
  # frame that ends on the stack's guard page raises once per thread at
  # best, and kills the process the next time or, on a fiber, at once.
  # Hence the fresh interpreters: the failure this guards against takes
  # the process with it. Their main threads get 2 MiB of stack in place
  # of the usual 8, which only makes them run out four times sooner: what
  # decides the outcome is where the stack ends relative to the frames,
  # and that is what `shifted` varies.
  def test_running_out_of_stack_in_nested_scans_raises_every_time
    cases = DEEP_SCAN_FILES.product(%w[hash array batch]).map(&:flatten)
    runs = cases.each_slice(6).flat_map do |slice|
      slice.map { |file, columns, shape| start_ruby(NESTED_SCANS, fixture("gen", file), shape, columns, rlimit_stack: 2 << 20) }
           .map { |child| finish_ruby(child) }
    end

    cases.zip(runs) do |(file, columns, shape), (output, status)|
      scan = "#{shape} scans of #{file}, columns #{columns}"

      assert_predicate status, :success?, "#{scan}: #{status.inspect} #{output}"
      assert_equal "main: SystemStackError x48\nthread: SystemStackError x48\n" \
                   "fiber: SystemStackError x48\nthen 2 rows\n", output, scan
    end
  end

  # A nested column is converted by a call inside a call, one level of
  # calls for each level of its type, and every level keeps a chunk of
  # the values it is building on the stack. That comes on top of what a
  # scan of plain columns uses, at the very point where the stack is
  # about to run out: the innermost scan converts its first batch.
  #
  # "structs" is an INT32 inside 63 structs, the deepest a struct can be
  # in a file that opens. "lists" is one inside 32 lists of a struct each:
  # 64 containers, the deepest any column may nest. nested_rg.parquet has
  # lists, a struct and a map as writers write them.
  def test_running_out_of_stack_in_scans_of_nested_columns_raises_every_time
    Dir.mktmpdir do |dir|
      files = { "structs" => Handmade.deep(63), "lists" => Handmade.deep(32, repeated: true) }.map do |name, bytes|
        File.join(dir, "#{name}.parquet").tap { |path| File.binwrite(path, bytes) }
      end
      scans = files.map { |path| [path, "deep"] } << [fixture("gen", "nested_rg.parquet"), "all"]
      cases = scans.product(%w[hash array batch]).map(&:flatten)
      # All nine side by side: each is one thread of work.
      runs = cases.map { |file, columns, shape| start_ruby(NESTED_SCANS, file, shape, columns, rlimit_stack: 2 << 20) }
                  .map { |child| finish_ruby(child) }

      cases.zip(runs) do |(file, columns, shape), (output, status)|
        scan = "#{shape} scans of #{File.basename(file)}, columns #{columns}"

        assert_predicate status, :success?, "#{scan}: #{status.inspect} #{output}"
        assert_equal "main: SystemStackError x48\nthread: SystemStackError x48\n" \
                     "fiber: SystemStackError x48\nthen 2 rows\n", output, scan
      end
    end
  end

  # --- nested columns --------------------------------------------------

  # nested.parquet: 6 rows of lists, maps and structs; row 1 is null in
  # every nested column.
  def nested(&)
    Parket.open(fixture("gen", "nested.parquet"), &)
  end

  def test_every_way_out_of_a_scan_of_nested_columns
    columns = %w[id list_list map deep]
    nested do |f|
      assert_equal [[], %w[c d]], f.each_row(columns:) { |row| break row["list_list"] if row["id"] == 4 }
      raised = assert_raises(Halt) do
        f.each_row(as: :array, columns:) { |row| raise Halt, row[2].keys.join if row[0] == 5 }
      end
      assert_equal "xyz", raised.message
      thrown = catch(:found) do
        f.each_batch(size: 2, columns:) { |cols| throw :found, cols["deep"][0]["inner"] if cols["id"][0] == 4 }
      end
      assert_equal({ "n" => 5, "tags" => [] }, thrown)
      assert_equal [{ "a" => 1, "b" => nil }, {}, { "k" => 2 }],
                   f.each_row(columns:).filter_map { |row| row["map"] if row["id"].even? }
      assert_equal({ "id" => 0, "list_list" => [["a", nil], nil, []], "map" => { "a" => 1, "b" => nil },
                     "deep" => { "inner" => { "n" => 1, "tags" => %w[x y] }, "flag" => true } }, f.each_row(columns:).first)
    end
  end

  def test_a_scan_of_nested_columns_inside_another
    pairs = []
    nested do |f|
      f.each_row(columns: %w[id struct]) do |outer|
        next if outer["struct"].nil?
        break if outer["id"] == 4

        f.each_row(as: :array, columns: %w[list map_int]) do |inner|
          break if inner[0].nil?

          pairs << [outer["struct"]["s"], inner]
        end
      end
    end

    assert_equal [["a", [[1, nil, 3], { 1 => "one", 2 => nil }]], ["b", [[1, nil, 3], { 1 => "one", 2 => nil }]],
                  [nil, [[1, nil, 3], { 1 => "one", 2 => nil }]]], pairs
  end

  # Each of these scans pins the keys of its struct cells.
  def test_abandoned_enumerators_of_nested_columns_are_reclaimed
    nested do |f|
      before = live_cursors
      abandon_enumerators(200) { f.each_row(columns: %w[struct deep list_list map]) }
      abandon_enumerators(200) { f.each_batch(size: 1, as: :array, columns: %w[deep struct]) }

      assert_operator live_cursors - before, :<, 20
      assert_equal [{ "x" => 1, "s" => "a" }], f.each_row(as: :array, columns: ["struct"]).first
    end
  end

  # --- continuations ---------------------------------------------------

  # A continuation captured in the block of a scan brings the frames of
  # that scan back when it is called, whatever has happened since. ARGV:
  # the file, the scan, the id at which to capture, and where to call the
  # continuation from: "after" the scan returned, or the id of a later
  # row. State lives in globals, which a continuation does not rewind.
  CONTINUATION = <<~'RUBY'
    require "continuation"
    require "parket"

    reader = Parket.open(ARGV[0])
    scan, capture_at, call_at = ARGV[1], Integer(ARGV[2]), ARGV[3]
    $ids = []
    $returns = 0

    visit = lambda do |id|
      $ids << id
      callcc { |continuation| $saved = continuation } if id == capture_at && $saved.nil?
      next unless call_at == id.to_s && !$called

      $called = true
      $saved.call
    end

    begin
      case scan
      when "hash" then reader.each_row(columns: ["id"]) { |row| visit.call(row["id"]) }
      when "array" then reader.each_row(as: :array, columns: ["id"]) { |row| visit.call(row[0]) }
      when "wide"
        Parket.__send__(:_row_scratch, 1)
        reader.each_row(columns: ["id"]) { |row| visit.call(row["id"]) }
      when "batch" then reader.each_batch(size: 100, columns: ["id"]) { |columns| visit.call(columns["id"][0]) }
      end
      $returns += 1
      if call_at == "after" && !$called
        $called = true
        $saved.call
      end
    rescue RuntimeError => e
      puts "#{e.class}: #{e.message}"
    end
    puts "#{$ids.size} blocks, the last for id #{$ids.last}; the scan returned #{$returns} times"
    puts "then #{reader.each_row(columns: ["id"]).count} rows"
  RUBY

  REENTERED = "RuntimeError: scan re-entered through a continuation after it moved on\n"

  def continuation(scan, capture_at, call_at)
    output, status = run_ruby(CONTINUATION, fixture("gen", "readme.parquet"), scan, capture_at, call_at)

    assert_predicate status, :success?, "#{scan}, called #{call_at}: #{status.inspect} #{output}"
    output
  end

  # The scan is over and its batch freed. The frames the continuation
  # restores would go on converting rows from that freed batch.
  def test_continuation_called_after_its_row_scan_returned_raises
    %w[hash array wide].each do |scan|
      assert_equal "#{REENTERED}1000 blocks, the last for id 999; the scan returned 1 times\nthen 1000 rows\n",
                   continuation(scan, 3, "after"), scan
    end
  end

  # each_batch(size: 100) cuts each row group of 250 into batches of 100,
  # 100 and 50: twelve batches, whose first ids are 0, 100, 200, 250, 350,
  # 450, 500, 600, 700, 750, 850 and 950.
  def test_continuation_called_after_its_batch_scan_returned_raises
    assert_equal "#{REENTERED}12 blocks, the last for id 950; the scan returned 1 times\nthen 1000 rows\n",
                 continuation("batch", 100, "after")
  end

  # Captured in the first row group, called from the third: the batch the
  # restored frames borrow has been replaced twice. No row may be yielded
  # from them, least of all rows of the wrong batch.
  def test_continuation_called_from_a_later_batch_raises
    %w[hash array wide].each do |scan|
      assert_equal "#{REENTERED}601 blocks, the last for id 600; the scan returned 0 times\nthen 1000 rows\n",
                   continuation(scan, 3, "600"), scan
    end
    assert_equal "#{REENTERED}8 blocks, the last for id 600; the scan returned 0 times\nthen 1000 rows\n",
                 continuation("batch", 100, "600")
  end

  # Within one batch nothing has been freed, and re-entry is what Ruby
  # says it is: the scan goes on from where the continuation was taken.
  # Ids 0 to 100, then 4 to 999 again.
  def test_continuation_called_within_its_batch_resumes_the_scan
    assert_equal "1097 blocks, the last for id 999; the scan returned 1 times\nthen 1000 rows\n",
                 continuation("hash", 3, "100")
  end

  # ARGV: the file, the scan, and how many times the handler of a signal
  # runs inside the scan before it captures a continuation. The scan is
  # on decode threads, which take their time over every batch, so that
  # it waits for them with the GVL released: the handler runs where Ruby
  # looks at the interrupts of the thread around that wait, outside the
  # block of the scan. The continuation is called when the scan is over
  # and its threads are gone.
  WAITED = <<~'RUBY'
    require "continuation"
    require "parket"

    scan, skip = ARGV[1], Integer(ARGV[2])
    $saved = nil
    $called = false
    $inside = false
    $seen = 0
    $rows = 0
    $raised = []
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1, delay_ms: 2, hold_us: 300)
    reader = Parket.open(ARGV[0], threads: 2)
    Signal.trap("USR1") do
      if $inside && $saved.nil? && caller_locations(1, 1).first.base_label.start_with?("_")
        $seen += 1
        callcc { |continuation| $saved = continuation } if $seen > skip
      end
    end
    parent = Process.pid
    storm = fork do
      loop do
        Process.kill("USR1", parent)
        sleep 0.00003
      end
    rescue Errno::ESRCH
      exit!(0)
    end
    begin
      $inside = true
      case scan
      when "row"
        reader.each_row(columns: ["id"]) do
          $inside = false
          $rows += 1 unless $called
          $inside = true
        end
      when "batch"
        reader.each_batch(columns: ["id"]) do |columns|
          $inside = false
          $rows += columns["id"].size unless $called
          $inside = true
        end
      else $rows = reader.column("id").to_a.size
      end
    rescue RuntimeError, Parket::ClosedError => error
      $raised << "#{error.class}: #{error.message}"
    end
    $inside = false
    unless $called
      $called = true
      Signal.trap("USR1", "IGNORE")
      Process.kill("KILL", storm)
      Process.wait(storm)
      abort "no continuation was captured: the handler ran #{$seen} times" unless $saved
      sleep 0.01 while Parket.__send__(:_live_workers).positive?
      GC.start
      $saved.call
    end
    puts $raised, "#{$rows} rows", "then #{reader.each_row(columns: ["id"]).count} rows"
  RUBY

  # The frame that comes back has made its wait, and makes it no second
  # time: Ruby looks at the interrupts of a thread after a wait without
  # the GVL, and no longer before it, where a frame that came back used
  # to go on to wait for the threads of a scan that had ended, by what
  # that scan had freed. What it does instead depends on which look the
  # handler ran in: it finds the scan over and returns, or it is told
  # that the scan is closed, or that it came back.
  def test_continuation_called_after_a_scan_that_waited_for_its_threads_waits_for_nothing
    skip "no fork on this platform" unless Process.respond_to?(:fork)
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    # Under an allocator that ends the process where it reads memory that
    # was freed, where there is one.
    guard = "/usr/lib/libgmalloc.dylib"
    env = File.exist?(guard) ? { "DYLD_INSERT_LIBRARIES" => guard } : {}
    # The first runs of the handler are in the looks a scan takes before
    # it has anything to wait for.
    %w[row batch column].product([11, 13, 15]).each do |scan, skip|
      output, status = run_ruby_within(180, WAITED, fixture("gen", "rg8.parquet"), scan, skip, env:)

      assert_predicate status, :success?, "#{scan}, #{skip}: #{status.inspect} #{output}"
      lines = output.lines(chomp: true).grep_v(/\AGuardMalloc/)

      assert_includes [[], [REENTERED.chomp], ["Parket::ClosedError: reader is closed"]], lines[0...-2], "#{scan}, #{skip}"
      assert_equal ["1000 rows", "then 1000 rows"], lines.last(2), "#{scan}, #{skip}"
    end
  end

  # ARGV: readme.parquet and a thread count. A scan is left through a
  # continuation that was captured before it began, from the block of its
  # fourth row: nothing unwinds its frames, so it is as abandoned as an
  # Enumerator that is dropped, with its decode threads parked. The
  # reader is closed, which stops them. Then a continuation captured in
  # that block brings the frames back: the scan yields what is left of
  # the batch it had in hand, finds its reader closed, and ends as any
  # scan of a closed reader does.
  CLOSED_BEHIND = <<~'RUBY'
    require "continuation"
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    def workers = Parket.__send__(:_live_workers)

    reader = Parket.open(ARGV[0], threads: Integer(ARGV[1]))
    $ids = []
    $phase = :scan
    callcc { |continuation| $out = continuation }
    case $phase
    when :scan
      begin
        reader.each_row(columns: ["id"]) do |row|
          $ids << row["id"]
          next unless row["id"] == 3

          callcc { |continuation| $back = continuation }
          if $phase == :scan
            $phase = :left
            $out.call
          end
        end
        puts "the scan returned"
      rescue Parket::Error, RuntimeError => e
        puts "#{e.class}: #{e.message}"
      end
    when :left
      $phase = :back
      puts "left the scan: #{workers} threads"
      reader.close
      puts "closed: #{workers} threads"
      $back.call
    end
    puts "#{$ids.size} blocks, the last for id #{$ids.last}"
  RUBY

  def test_continuation_brings_back_a_scan_whose_reader_was_closed_behind_it
    # As for the scans that waited, above.
    guard = "/usr/lib/libgmalloc.dylib"
    env = File.exist?(guard) ? { "DYLD_INSERT_LIBRARIES" => guard } : {}
    [0, 2].each do |threads|
      output, status = run_ruby_within(180, CLOSED_BEHIND, fixture("gen", "readme.parquet"), threads, env:)

      assert_predicate status, :success?, "threads: #{threads}: #{status.inspect} #{output}"
      assert_equal <<~TEXT, output.lines.grep_v(/\AGuardMalloc/).join, "threads: #{threads}"
        left the scan: #{threads} threads
        closed: 0 threads
        Parket::ClosedError: reader is closed
        250 blocks, the last for id 249
      TEXT
    end
  end

  # --- what a finished scan holds on to --------------------------------

  # The descriptors this process has open. With the GC off, so that only
  # what a scan gives up by itself is given up.
  def descriptors_left_open
    before = settled_descriptors
    yield
    Dir.children("/dev/fd").size - before
  ensure
    GC.enable
  end

  def rg8(&)
    Parket.open(fixture("gen", "rg8.parquet"), &)
  end

  # A scan keeps the file open for as long as it runs, so that closing
  # the reader cannot pull it away. Once the scan is over it has to let
  # go at once, not when the GC finds its cursor: nothing tells the GC
  # about descriptors, and a loop over a few hundred files ran out of
  # them before it ran out of anything the GC counts.
  def test_finished_scans_release_the_file_when_the_reader_closes
    {
      "each_row" => -> { rg8 { |f| f.each_row(columns: ["id"]) { nil } } },
      "each_batch" => -> { rg8 { |f| f.each_batch(columns: ["id"]) { nil } } },
      "column" => -> { rg8 { |f| f.column("id", limit: 1).to_a } },
      "break" => -> { rg8 { |f| f.each_row(columns: ["id"]) { break } } },
      "first" => -> { rg8 { |f| f.each_row(columns: ["id"]).first(1) } },
      "raise" => -> { assert_raises(Halt) { rg8 { |f| f.each_batch(columns: ["id"]) { raise Halt } } } },
      "empty selection" => -> { rg8 { |f| f.each_row(columns: ["id"], limit: 0) { nil } } }
    }.each do |name, scan|
      assert_equal 0, descriptors_left_open(&scan), name
    end
  end

  def misc(threads: nil, &)
    Parket.open(fixture("gen", "misc.parquet"), threads:, &)
  end

  # A scan that cannot start is over as well. misc.parquet has an
  # INTERVAL column, which has no Ruby value, so any scan that selects it
  # fails once its cursor exists, before the first batch. A program that
  # goes through a directory and reads what it can of each file rescues
  # that error once per file, and used to keep every one of those files
  # open until the GC ran: the 251st then failed with EMFILE.
  def test_scans_that_cannot_start_release_the_file_when_the_reader_closes
    [0, 4].each do |threads|
      {
        "each_row" => -> { misc(threads:) { |f| f.each_row { nil } } },
        "each_row as arrays" => -> { misc(threads:) { |f| f.each_row(as: :array) { nil } } },
        "each_batch" => -> { misc(threads:) { |f| f.each_batch { nil } } },
        "each_batch as arrays" => -> { misc(threads:) { |f| f.each_batch(as: :array) { nil } } },
        "column" => -> { misc(threads:) { |f| f.column("interval").to_a } },
        "enumerator" => -> { misc(threads:) { |f| f.each_row.first(1) } }
      }.each do |name, scan|
        left = descriptors_left_open do
          10.times do
            error = assert_raises(Parket::UnsupportedError, name, &scan)
            assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                         "use columns: to read the other columns", error.message
          end
        end

        assert_equal 0, left, "#{name}, threads: #{threads}"
      end
    end
  end

  # The same for a reader that is closed by hand, and for the scan that
  # follows the failed one: the columns that can be read.
  def test_a_scan_retried_without_the_unreadable_column_releases_the_file
    left = descriptors_left_open do
      10.times do
        reader = Parket.open(fixture("gen", "misc.parquet"))
        rows = []
        begin
          reader.each_row { |row| rows << row }
        rescue Parket::UnsupportedError
          reader.each_row(columns: reader.column_names - ["interval"]) { |row| rows << row }
        end
        reader.close

        assert_equal [1, 2, 3], rows.map { |row| row["id"] }
        assert_equal [%w[id nothing json enum bson]] * 3, rows.map(&:keys)
      end
    end

    assert_equal 0, left
  end

  def test_scan_stopped_by_close_releases_the_file
    left = descriptors_left_open do
      reader = Parket.open(fixture("gen", "rg8.parquet"))
      seen = 0
      assert_raises(Parket::ClosedError) do
        reader.each_batch(size: 10, columns: ["id"]) do
          seen += 1
          reader.close
        end
      end
      assert_equal 1, seen
    end

    assert_equal 0, left
  end

  def test_scan_finished_before_an_explicit_close_releases_the_file
    left = descriptors_left_open do
      reader = Parket.open(fixture("gen", "rg8.parquet"))
      reader.each_row(columns: ["id"], limit: 1) { nil }
      reader.close
    end

    assert_equal 0, left
  end

  # The other half: until the reader is closed, a finished scan takes
  # nothing away from it.
  def test_open_reader_keeps_its_file_across_scans
    left = descriptors_left_open do
      reader = Parket.open(fixture("gen", "rg8.parquet"))
      3.times { assert_equal 1000, reader.each_row(columns: ["id"]).count }
      @kept_open = reader
    end

    assert_equal 1, left
  ensure
    @kept_open&.close
  end

  # --- abandoned enumerators -------------------------------------------

  # An enumerator dropped after one `next` leaves its scan suspended on a
  # fiber that is never resumed, in the middle of a batch. Its state has
  # to be reclaimed by the GC.
  def test_abandoned_row_enumerators_are_reclaimed
    readme do |f|
      before = live_cursors
      abandon_enumerators(200) { f.each_row }
      abandon_enumerators(200) { f.each_row(as: :array, columns: ["name"]) }

      assert_operator live_cursors - before, :<, 20
      assert_equal first_row, f.each_row.first
    end
  end

  def test_abandoned_wide_row_enumerators_are_reclaimed
    with_row_scratch(4) do
      readme do |f|
        before = live_cursors
        abandon_enumerators(200) { f.each_row }

        assert_operator live_cursors - before, :<, 20
      end
    end
  end

  def test_enumerators_abandoned_after_their_reader_closed_are_reclaimed
    before = live_cursors
    readme { |f| abandon_enumerators(200) { f.each_row(columns: ["cat"]) } }

    assert_operator live_cursors - before, :<, 20
  end

  def test_finished_and_broken_scans_leave_no_cursor_behind
    readme do |f|
      before = live_cursors
      run_scans(f, 100)

      assert_operator live_cursors - before, :<, 20
    end
  end

  # ARGV: readme.parquet, and whether to close the reader before the GC
  # runs. In a process of its own, so that the count of decode threads is
  # this script's alone.
  #
  # Each abandoned scan was started on two decode threads, and with no
  # read-ahead both are parked with a batch nobody will take. While the
  # reader is open, they have to go when the GC frees the scan, and
  # nothing else tells them to. Closing the reader tells them, and they
  # are gone with the GC still off: the scans themselves, which are
  # memory by then, are the collector's.
  # The scans are abandoned on a thread that has ended by the time the GC
  # runs, so that no stale slot of its stack can pass for a reference.
  ABANDONED = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1)
    def workers = Parket.__send__(:_live_workers)
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    reader = Parket.open(ARGV[0], threads: 2)
    # Off while the scans pile up, so that the count is of all of them.
    GC.disable
    Thread.new do
      100.times do
        rows = reader.each_row
        rows.next
        rows.next
        batches = reader.each_batch(size: 10, as: :array, columns: ["name"])
        batches.next
        batches.next
      end
    end.join
    puts "#{workers} threads for 200 abandoned scans"
    if ARGV[1] == "close"
      reader.close
      deadline = now + 30
      sleep 0.01 until workers.zero? || now > deadline
      puts "#{workers} threads after the close, with #{ObjectSpace.each_object(Parket.const_get(:Cursor)).count} scans"
    end
    GC.enable

    deadline = now + 30
    loop do
      GC.start
      break if workers.zero? || now > deadline

      sleep 0.01
    end
    puts "#{workers} threads after the GC"
    puts "#{ObjectSpace.each_object(Parket.const_get(:Cursor)).count} scans after the GC"
    puts "then #{reader.each_row.count} rows" unless reader.closed?
  RUBY

  def test_decode_threads_of_abandoned_enumerators_are_stopped_by_the_gc
    output, status = run_ruby(ABANDONED, fixture("gen", "readme.parquet"), "open")

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      400 threads for 200 abandoned scans
      0 threads after the GC
      0 scans after the GC
      then 1000 rows
    TEXT
  end

  def test_decode_threads_of_enumerators_abandoned_before_their_reader_closed_are_stopped_by_the_close
    output, status = run_ruby(ABANDONED, fixture("gen", "readme.parquet"), "close")

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      400 threads for 200 abandoned scans
      0 threads after the close, with 200 scans
      0 threads after the GC
      0 scans after the GC
    TEXT
  end

  # The scans that are alive right now, running or suspended.
  def live_cursors
    3.times { GC.start }
    ObjectSpace.each_object(Parket.const_get(:Cursor)).count
  end

  # In a method of its own so that no enumerator stays in a local of the
  # test's frame.
  def abandon_enumerators(count)
    count.times do
      enum = yield
      enum.next
      enum.next
    end
    nil
  end

  def run_scans(reader, count)
    count.times do
      reader.each_row { |row| break if row["id"] == 5 }
      reader.each_row(as: :array) { nil }
      begin
        reader.each_row { raise Halt }
      rescue Halt
        nil
      end
    end
    nil
  end
end
