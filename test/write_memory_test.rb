# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# What a writer holds in memory does not grow with the file. The rows
# that are not handed off yet, the rows that are not encoded yet, the row
# groups that are not in the file yet, and of a file that goes to an IO
# the megabytes on their way there: each is held to a size, so the whole
# is, however much is written and however slowly the file, or the IO,
# takes it.
#
# The row groups that are not in the file yet are held to their raw
# bytes, the values as they were appended: another is opened while there
# are fewer than two, or while there are fewer than the writer has
# threads and they hold less than three row groups may (`row_group_bytes`)
# and less than 64 MiB. So they hold at most
#
#   max(2 x row_group_bytes, row_group_bytes + min(3 x row_group_bytes, 64 MiB))
#
# which is four row groups of 16 MiB and two of 64, and a writer adds no
# more than that and 64 MiB to the memory of its process: 128 MiB with
# row groups of 16 MiB, and 192 with those of 64 that it has by default.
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
    Parket.__send__(:_write_tuning, sink_delay: kind == "io" ? 0 : delay, queue_bytes: 8 << 20, open_groups: 0, open_bytes: 0)
    threads = Integer(ARGV[6] || 4)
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
                                     compression: :snappy, threads:) do |w|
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
    Parket.__send__(:_write_tuning, sink_delay: 0, queue_bytes: 8 << 20, open_groups: 0, open_bytes: 0)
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

  # What a write may add to the memory of its process, in row groups of
  # +group_bytes+: what the row groups that are not in the file yet may
  # hold, by the rule above, and 64 MiB for everything else.
  def self.bound(group_bytes)
    [2 * group_bytes, group_bytes + [3 * group_bytes, 64 * MIB].min].max + (64 * MIB)
  end

  # What a write is held to here: the bound, and on macOS half a row
  # group more. Its allocator still counts as the process's what the
  # writer has given back of the row group before: a write in row groups
  # of 64 MiB added 178 to 210 MiB there where it added 120 to 180 on
  # Linux, and one without threads, which holds one row group and never
  # two, 160 where Linux has 77.
  def self.allowed(group_bytes)
    bound(group_bytes) + (RUBY_PLATFORM.include?("darwin") ? group_bytes / 2 : 0)
  end

  # The memory the write of +run+ added, which was +first+ when it was
  # measured: the least of up to three runs, if the first is more than
  # +limit+. What the allocator of a process keeps of the memory a
  # writer has given back goes by which thread freed what and when, and
  # differs from run to run (a write that added 120 MiB in the middle of
  # five runs added 153 in the worst); what the writer holds does not.
  def least_added(script, run, first, limit)
    added = first
    2.times do
      break if added <= limit

      before, after, = measure(script, [run])[0]
      added = [added, after - before].min
    end
    added
  end

  BOUND = allowed(GROUP_BYTES)

  # The bound is that of four row groups where they are 16 MiB, and of
  # two where they are 64: never more than the four row groups and
  # 64 MiB a writer used to be held to.
  def test_the_bound_goes_by_the_row_group
    { MIB => 68, 16 * MIB => 128, 32 * MIB => 160, 64 * MIB => 192, 256 * MIB => 576 }.each do |group_bytes, mebibytes|
      assert_equal mebibytes * MIB, self.class.bound(group_bytes)
      assert_operator self.class.bound(group_bytes), :<=, (4 * group_bytes) + (64 * MIB)
    end
  end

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
      added = least_added(LONG_VALUES, [shape, 20_000, GROUP_BYTES, 0], after - before, BOUND)

      assert_operator added, :<=, BOUND, "#{shape}: #{added / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # The same where the file takes a row group more slowly than the
  # threads encode one: the row groups that are ready pile up, and the
  # writer waits before it makes another. Without that it would hold the
  # file.
  def test_a_slow_file_does_not_make_the_writer_hold_more
    shapes = %w[push rows batch]
    measure(LONG_VALUES, shapes.map { |shape| [shape, 6000, GROUP_BYTES, 20] }).zip(shapes) do |figures, shape|
      before, after, rows, groups, bytes = figures

      assert_equal 6000, rows, shape
      assert_equal 37, groups, shape
      # What the row groups take in the file is well past the bound: a
      # writer that held them all would be, too.
      assert_operator bytes, :>, 15 * BOUND / 10, shape
      added = least_added(LONG_VALUES, [shape, 6000, GROUP_BYTES, 20], after - before, BOUND)

      assert_operator added, :<=, BOUND, "#{shape}: #{added / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # Row groups of 64 MiB, as a writer has them unless it is told: two of
  # them and 64 MiB, where four of them were 320 MiB. To a file that is
  # quick and to one that is slow, with four threads and with eight,
  # which have no more row groups under way than four have, and without
  # threads.
  def test_row_groups_of_the_default_size_are_held_two_at_a_time
    group_bytes = 64 * MIB
    allowed = self.class.allowed(group_bytes)
    runs = [["rows", 4000, group_bytes, 0, "path", 4], ["push", 4000, group_bytes, 60, "path", 4],
            ["rows", 4000, group_bytes, 60, "path", 8], ["rows", 4000, group_bytes, 0, "path", 0]]
    measure(LONG_VALUES, runs).zip(runs) do |figures, run|
      before, after, rows, groups, bytes = figures

      assert_equal [4000, 7], [rows, groups], run
      assert_operator bytes, :>, 130 * MIB, run
      added = least_added(LONG_VALUES, run, after - before, allowed)

      assert_operator added, :<=, allowed, "#{run}: #{added / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # A File is the file of a path without its name: the writer holds no
  # more for it.
  def test_a_file_does_not_make_the_writer_hold_more
    before, after, rows, groups, bytes = measure(LONG_VALUES, [["rows", 6000, GROUP_BYTES, 0, "file"]])[0]

    assert_equal [6000, 37], [rows, groups]
    added = least_added(LONG_VALUES, ["rows", 6000, GROUP_BYTES, 0, "file"], after - before, BOUND)

    assert_operator added, :<=, BOUND, "#{added / MIB} MiB for a file of #{bytes / MIB}"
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
  # threads that encode wait for that. A file three times as long is
  # held to the same bound, which one that grew with its file would be
  # far over: 6,000 rows add about 130 MiB.
  #
  # It is not compared with the shorter one. Both figures are peaks of
  # the process, in which the Strings that went to the IO are there until
  # Ruby collects them, sooner in one run and later in another: 133 MiB
  # for 6,000 rows and 184 for 18,000 were both inside the bound, and
  # failed a comparison that allowed a quarter more and 16 MiB.
  def test_an_io_does_not_make_the_writer_hold_more
    runs = [["rows", 6000, GROUP_BYTES, 0, "io"], ["push", 6000, GROUP_BYTES, 0, "io"], ["batch", 6000, GROUP_BYTES, 5, "io"],
            ["rows", 18_000, GROUP_BYTES, 0, "io"]]
    measure(LONG_VALUES, runs).zip(runs).each do |figures, run|
      before, after, rows, _groups, bytes = figures

      assert_equal run[1], rows, run
      assert_operator bytes, :>, IO_BOUND, run
      added = least_added(LONG_VALUES, run, after - before, IO_BOUND)

      assert_operator added, :<=, IO_BOUND, "#{run}: #{added / MIB} MiB for a file of #{bytes / MIB}"
    end
  end

  # --- the rule itself, by what a writer has appended when it waits ------

  # Ten seconds: with three, a runner of CI that was slow to schedule the
  # test let a row group into the file before the rows were counted.
  LONG = 10_000

  # How many rows a writer has taken when it waits to open another row
  # group, with nothing going into the file for seconds: the rows of the
  # row groups that are not in the file, and of the hand-off that would
  # open the next.
  def rows_taken_before_the_wait(schema, rows, tuning, **options)
    with_write_tuning(sink_delay: LONG, small_bytes: 0, open_groups: 0, open_bytes: 0, **tuning) do
      writer = Parket.write(File.join(@dir, "held.parquet"), schema:, **options)
      thread = asleep { writer.append_rows(rows) }
      # It waits for its encoder threads on the way there, a moment at
      # a time: where it stands still, it waits for the file.
      taken = nil
      until taken == writer.num_rows && thread.status == "sleep"
        taken = writer.num_rows
        sleep 0.2
      end
      thread.kill.join
      writer.abort
      taken
    end
  end

  # Values of a megabyte, eight to a hand-off: a row group of 16 MiB is
  # sixteen of them, and one of 32 MiB thirty-two. Three row groups of
  # 16 MiB are opened before the writer waits, for two hold less than
  # three may, and two of 32 MiB, which hold 64 MiB. A row group of
  # 4 MiB is one hand-off, 8 MiB, and two of those hold more than three
  # row groups may. The count of them is not what says so: the writer
  # has four threads, and may have four row groups.
  def test_row_groups_of_long_values_are_opened_by_the_bytes_they_hold
    gc_stress_off
    value = "v" * MIB
    rows = Array.new(200) { [value] }
    schema = { blob: "binary not null" }
    taken = [16, 32, 4].to_h do |mebibytes|
      [mebibytes, rows_taken_before_the_wait(schema, rows, {}, threads: 4, row_group_bytes: mebibytes * MIB,
                                                                  compression: :uncompressed)]
    end

    assert_equal({ 16 => (3 * 16) + 8, 32 => (2 * 32) + 8, 4 => (2 * 8) + 8 }, taken)
    # A budget of its own, for a test: one more is opened while two hold
    # less than it.
    taken = rows_taken_before_the_wait(schema, rows, { open_bytes: 33 * MIB }, threads: 4, row_group_bytes: 16 * MIB,
                                                                                compression: :uncompressed)

    assert_equal (3 * 16) + 8, taken
    taken = rows_taken_before_the_wait(schema, rows, { open_bytes: 32 * MIB }, threads: 4, row_group_bytes: 16 * MIB,
                                                                                compression: :uncompressed)

    assert_equal (2 * 16) + 8, taken
  end

  # Row groups of a few rows are far from any number of bytes: of those
  # there are as many under way as the writer has threads to encode
  # them, and never fewer than two. Hand-offs and row groups of four
  # rows; the writer waits with the rows of one more.
  def test_small_row_groups_are_opened_by_the_threads_there_are
    gc_stress_off
    rows = Array.new(200) { |index| [index, "name-#{index}"] }
    schema = { id: "int64 not null", name: :string }
    taken = [1, 2, 4, 8].to_h do |threads|
      [threads, rows_taken_before_the_wait(schema, rows, { handoff_rows: 4, queue_bytes: 8 << 20 }, threads:, row_group_rows: 4)]
    end

    assert_equal({ 1 => 12, 2 => 12, 4 => 20, 8 => 36 }, taken)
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
