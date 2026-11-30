# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# What a writer holds in memory does not grow with the file. The rows
# that are not handed off yet, the rows that are not encoded yet, at most
# four row groups that are encoded and not in the file yet, and of a file
# that goes to an IO the megabytes on their way there: each is held to a
# size, so the whole is, however much is written and however slowly the
# file, or the IO, takes it.
#
# Each write runs in a process of its own, which reports the most memory
# it ever held before the write and after it.
class WriteMemoryTest < Minitest::Test
  MIB = 1 << 20

  def setup
    @dir = Dir.mktmpdir("parket-write")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # ARGV: the file, the way of appending ("push", "rows" or "batch"), the
  # number of rows, the bytes of a row group, the milliseconds a row
  # group takes to go into the file, and what the writer is given: "path"
  # or nothing for the file, "file" for a File on it, or "io" for an
  # object that counts what its `write` is given and keeps none of it,
  # and takes the milliseconds over every call instead.
  #
  # A row is one value of 100 KB, different in every row: sixteen
  # Strings, each given the number of its row before it is appended, so
  # that the process holds sixteen values and no more. A third of a
  # value is random and the rest one letter: what is encoded is about a
  # third of what is appended, as text is, and not nothing, as the same
  # value over and over would be.
  LONG_VALUES = <<~RUBY
    require "parket"

    #{WriteHelper::PEAK_RSS}

    out, shape, rows, group_bytes, delay = ARGV[0], ARGV[1], Integer(ARGV[2]), Integer(ARGV[3]), Integer(ARGV[4])
    kind = ARGV[5] || "path"
    Parket.__send__(:_write_tuning, sink_delay: kind == "io" ? 0 : delay, queue_bytes: 8 << 20, open_groups: 4)
    counter = Object.new
    counter.define_singleton_method(:write) do |bytes|
      sleep(delay / 1000.0) if delay.positive?
      bytes.bytesize
    end
    destination = { "path" => out, "io" => counter }[kind] || File.open(out, "w")
    random = Random.new(42)
    values = Array.new(16) { random.bytes(34 * 1024) + ("v" * (66 * 1024)) }
    value = lambda do |row|
      values[row % 16].tap { |bytes| bytes[0, 12] = format("%012d", row) }
    end
    GC.start
    abort "no way to read the peak RSS here" unless (before = peak_rss)

    file = Parket.write(destination, schema: { blob: "binary not null" }, row_group_bytes: group_bytes,
                                     compression: :snappy, threads: 4) do |w|
      case shape
      when "push" then rows.times { |row| w << [value.call(row)] }
      when "rows" then (0...rows).step(16) { |from| w.append_rows(Array.new(16) { |at| [value.call(from + at)] }) }
      when "batch" then (0...rows).step(16) { |from| w.append_batch([Array.new(16) { |at| value.call(from + at) }]) }
      end
    end
    puts [before, peak_rss, file.num_rows, file.num_row_groups, file.bytesize].join(" ")
  RUBY

  # ARGV: the file, the number of rows.
  NARROW = <<~RUBY
    require "parket"

    #{WriteHelper::PEAK_RSS}

    out, rows = ARGV[0], Integer(ARGV[1])
    Parket.__send__(:_write_tuning, sink_delay: 0, queue_bytes: 8 << 20, open_groups: 4)
    GC.start
    abort "no way to read the peak RSS here" unless (before = peak_rss)

    file = Parket.write(out, schema: { id: "int64 not null", n: :int32 }, threads: 4) do |w|
      rows.times { |row| w << [row, row % 1000] }
    end
    puts [before, peak_rss, file.num_rows, file.num_row_groups, file.bytesize].join(" ")
  RUBY

  # Runs the scripts side by side, each with its arguments, and returns
  # what each reported: the peak before the write, the peak after it,
  # the rows, the row groups and the bytes of its file.
  def measure(script, runs)
    children = runs.map.with_index do |arguments, index|
      [arguments, start_ruby(script, File.join(@dir, "out#{index}.parquet"), *arguments)]
    end
    children.map do |arguments, child|
      output, status = finish_ruby(child)
      skip output.strip if output.include?("no way to read the peak RSS")

      assert_predicate status, :success?, "#{arguments.inspect}: #{output}"
      output.split.map(&:to_i)
    end
  end

  GROUP_BYTES = 16 * MIB

  # What a write may add to the memory of its process: four row groups
  # of values as they were appended, which is more than they take once
  # they are encoded, and 64 MiB for everything else.
  BOUND = (4 * GROUP_BYTES) + (64 * MIB)

  # Twenty thousand values of 100 KB, 2 GB in all, in row groups of
  # 16 MiB: the file is a hundred and twenty of those, and the writer
  # holds no more than four.
  def test_a_file_of_long_values_is_written_in_bounded_memory
    shapes = %w[push rows batch]
    measure(LONG_VALUES, shapes.map { |shape| [shape, 20_000, GROUP_BYTES, 0] }).zip(shapes) do |figures, shape|
      before, after, rows, groups, bytes = figures

      assert_equal 20_000, rows, shape
      assert_equal 122, groups, shape
      assert_operator bytes, :>, 20 * BOUND / 10, shape
      assert_operator after - before, :<=, BOUND, "#{shape}: #{(after - before) / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # The same where the file takes a row group more slowly than the
  # threads encode one: the row groups that are ready pile up to four,
  # and the writer waits before it makes a fifth. Without that it would
  # hold the file.
  def test_a_slow_file_does_not_make_the_writer_hold_more
    shapes = %w[push rows batch]
    measure(LONG_VALUES, shapes.map { |shape| [shape, 6000, GROUP_BYTES, 20] }).zip(shapes) do |figures, shape|
      before, after, rows, groups, bytes = figures

      assert_equal 6000, rows, shape
      assert_equal 37, groups, shape
      # What the row groups take in the file is well past the bound: a
      # writer that held them all would be, too.
      assert_operator bytes, :>, 15 * BOUND / 10, shape
      assert_operator after - before, :<=, BOUND, "#{shape}: #{(after - before) / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # A File is the file of a path without its name: the writer holds no
  # more for it.
  def test_a_file_does_not_make_the_writer_hold_more
    before, after, rows, groups, bytes = measure(LONG_VALUES, [["rows", 6000, GROUP_BYTES, 0, "file"]])[0]

    assert_equal [6000, 37], [rows, groups]
    assert_operator after - before, :<=, BOUND, "#{(after - before) / MIB} MiB for a file of #{bytes / MIB}"
  end

  # What a write to an IO may add: what any write may, and the megabytes
  # that are on their way to the IO, which are there twice for a moment,
  # in the writer and in the String the IO is given. Those Strings are
  # Ruby's to free, and it frees them a collection or two after they
  # were written: 64 MiB for them.
  IO_BOUND = BOUND + (64 * MIB)

  # The same into an IO, quick or slow, three times as much as fits the
  # bound: the row groups wait in the writer until the thread that
  # appends has written them out, eight megabytes at a time, and the
  # threads that encode wait for that. A file three times as long takes
  # no more.
  def test_an_io_does_not_make_the_writer_hold_more
    runs = [["rows", 6000, GROUP_BYTES, 0, "io"], ["push", 6000, GROUP_BYTES, 0, "io"], ["batch", 6000, GROUP_BYTES, 5, "io"],
            ["rows", 18_000, GROUP_BYTES, 0, "io"]]
    grown = measure(LONG_VALUES, runs).zip(runs).map do |figures, run|
      before, after, rows, _groups, bytes = figures

      assert_equal run[1], rows, run
      assert_operator bytes, :>, IO_BOUND, run
      assert_operator after - before, :<=, IO_BOUND, "#{run}: #{(after - before) / MIB} MiB for a file of #{bytes / MIB}"
      after - before
    end

    assert_operator grown[3], :<=, (grown[0] * 5 / 4) + (16 * MIB),
                    "#{grown[0] / MIB} MiB for 6,000 rows, #{grown[3] / MIB} for 18,000"
  end

  # A long stream of short rows: four times the rows take no more memory.
  def test_memory_does_not_grow_with_the_rows_of_a_narrow_file
    short, long = measure(NARROW, [[1_000_000], [4_000_000]]).map do |before, after, rows, groups, _bytes|
      assert_equal (rows / 131_072.0).ceil, groups
      after - before
    end

    assert_operator long, :<=, (short * 5 / 4) + (8 * MIB), "#{short / MIB} MiB for a million rows, #{long / MIB} for four"
    assert_operator long, :<=, 64 * MIB
  end
end
