# frozen_string_literal: true

require "minitest/autorun"
require "bigdecimal"
require "date"
require "rbconfig"
require "timeout"
require "parket"

module FixtureHelper
  FIXTURE_ROOT = File.expand_path("fixtures", __dir__)

  # Absolute path of a checked-in fixture, e.g. fixture("parquet-ruby", "data.parquet").
  # A misspelt name fails here instead of surfacing later as Errno::ENOENT
  # from the code under test, where it would read as a parket bug.
  def fixture(*parts)
    path = File.join(FIXTURE_ROOT, *parts)
    raise ArgumentError, "no such fixture: #{path}" unless File.file?(path)

    path
  end
end

module ChildProcessHelper
  LIB = File.expand_path("../lib", __dir__)

  # Runs +script+ in a fresh interpreter that can load parket, and returns
  # its output (stdout and stderr together) and its exit status. For the
  # failures that take the process with them: a test of one must fail,
  # not end the run. Warnings are off, so that the output is only what
  # the script prints. +options+ go to Process.spawn.
  def run_ruby(script, *arguments, **options)
    finish_ruby(start_ruby(script, *arguments, **options))
  end

  # The two halves of run_ruby, for running several scripts side by side:
  # start them all, then finish each. +env+ is added to the environment
  # of the script.
  def start_ruby(script, *arguments, env: {}, **options)
    IO.popen([env, RbConfig.ruby, "-W0", "-I", LIB, "-e", script, *arguments.map(&:to_s)], err: %i[child out], **options)
  end

  def finish_ruby(child)
    output = child.read
    child.close
    [output, Process.last_status]
  end

  # run_ruby for a script that may never end, and that nothing in its own
  # process could then stop: it is killed after +seconds+, and the test
  # fails.
  def run_ruby_within(seconds, script, *arguments, **options)
    child = start_ruby(script, *arguments, pgroup: true, **options)
    Timeout.timeout(seconds) { finish_ruby(child) }
  rescue Timeout::Error
    Process.kill("KILL", -child.pid)
    child.close
    flunk "the script was still running after #{seconds} seconds"
  end

  # A script for run_ruby. ARGV: a file, the scan ("hash", "array" or
  # "batch"), and its columns, comma-separated, or "all".
  #
  # Nests scans inside scans until the stack runs out, and reports what
  # each attempt ended in. `shifted` first uses up a little stack, so that
  # the attempts run out at different distances from the end of the stack:
  # whether a frame lands on the guard page depends on that distance, and
  # so does whether the process survives. Every distance is tried three
  # times on the same stack, because where a thread survives its first
  # overflow, the second kills it.
  NESTED_SCANS = <<~'RUBY'
    require "parket"

    COLUMNS = ARGV[2] == "all" ? nil : ARGV[2].split(",")

    def nest(reader, shape)
      case shape
      when "hash" then reader.each_row(columns: COLUMNS) { nest(reader, shape) }
      when "array" then reader.each_row(as: :array, columns: COLUMNS) { nest(reader, shape) }
      else reader.each_batch(columns: COLUMNS) { nest(reader, shape) }
      end
    end

    def shifted(levels, &block)
      return yield if levels.zero?

      [nil].each { shifted(levels - 1, &block) }
    end

    def attempts(reader, shape)
      (0..15).flat_map do |levels|
        Array.new(3) do
          shifted(levels) { nest(reader, shape) }
          "returned"
        rescue SystemStackError
          "SystemStackError"
        end
      end
    end

    Parket.open(ARGV[0]) do |reader|
      stacks = {
        "main" => attempts(reader, ARGV[1]),
        "thread" => Thread.new { attempts(reader, ARGV[1]) }.value,
        "fiber" => Fiber.new { attempts(reader, ARGV[1]) }.resume
      }
      stacks.each do |stack, outcomes|
        puts "#{stack}: #{outcomes.tally.map { |outcome, count| "#{outcome} x#{count}" }.join(", ")}"
      end
      puts "then #{reader.each_row(as: :array, columns: COLUMNS, limit: 2).to_a.size} rows"
    end
  RUBY
end

# With PARKET_SLOWEST=n in the environment, as the jobs of CI have it, the
# n tests that took longest are listed after the run. A job that runs out
# of time, or one platform that takes four times as long as the others,
# then says where the time went: the dots do not.
class SlowestTests < Minitest::AbstractReporter
  def initialize(count)
    super()
    @count = count
    @times = []
  end

  def record(result)
    @times << [result.time, "#{result.klass}##{result.name}"]
  end

  def report
    total = @times.sum(&:first)
    puts "", format("The %d slowest of %d tests, which took %.1f s together:", [@count, @times.size].min, @times.size, total)
    @times.max(@count).each { |time, name| puts format("  %7.2f s  %s", time, name) }
  end
end

module Minitest
  def self.plugin_parket_slowest_init(_options)
    count = ENV.fetch("PARKET_SLOWEST", "0").to_i
    reporter << SlowestTests.new(count) if count.positive?
  end
end
Minitest.extensions << "parket_slowest"

module DescriptorHelper
  # How many descriptors this process has open, for a test that counts
  # what a scan leaves open: taken once nothing else is about to close
  # one, and with the GC off from then on, which the caller turns back
  # on.
  #
  # A scan that an earlier test abandoned, by leaving an Enumerator
  # half-read, holds nothing of the kind once its reader is closed:
  # Reader#close stops its decode threads, waits for them and closes the
  # descriptor. One whose reader was dropped without a close has decode
  # threads that hold the file. The GC run here frees the reader and the
  # scan's cursor, which tells those threads to stop and does not wait
  # for them, so the last of them closes the descriptor a moment later.
  # Counted before that, the descriptor would seem to be closed by the
  # scan under test, which then reads as one fewer than it opened.
  def settled_descriptors
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    GC.start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    # Not asserted: a reader that something still refers to keeps its
    # descriptor, and the threads of its abandoned scans, for the whole
    # count.
    sleep 0.001 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    GC.disable
    Dir.children("/dev/fd").size
  end
end

module TickerHelper
  # Runs the block beside a thread that sleeps a millisecond, counts one,
  # and sleeps again. Returns how far the thread counted meanwhile, how
  # many seconds the block took, and the block's value.
  #
  # The thread counts when it gets the GVL: not at all while the block
  # holds on to it, but for the turn Ruby's timer forces every 100 ms
  # where the block lets it, and about once per sleep while the block has
  # let go.
  def ticks_during
    ticks = 0
    stop = false
    ticker = Thread.new do
      until stop
        sleep 0.001
        ticks += 1
      end
    end
    # The ticker is asleep, and this thread starts on a fresh time slice.
    sleep 0.01
    ticks = 0
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    value = yield
    during = ticks
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    [during, elapsed, value]
  ensure
    stop = true
    ticker&.join
  end

  # How far the thread of ticks_during counts in +seconds+ in which
  # nothing holds the GVL: the most a block of that length can leave it.
  #
  # A count is compared with this one and never with a number. How long
  # a sleep of a millisecond takes is the machine's business: a little
  # over one on a desktop, seven or eight on a hosted macOS runner.
  def free_ticks(seconds)
    ticks_during { sleep seconds }.first
  end

  # Asserts that the thread of ticks_during got a fair share of the time
  # of a block: beside one of up to three runs of it, one in +share+ of
  # the turns it gets beside a thread that sleeps for as long. The block
  # returns the ticks and the seconds of its ticks_during. Code that
  # keeps the GVL to itself leaves the thread a few turns at most, the
  # ones Ruby forces every 100 ms, and fails all three.
  #
  # One run is not enough to go by. On a hosted macOS runner a test of
  # this kind came a few turns short about once in thirty runs of the
  # suite, another test each time and each beside code that had let go
  # as it should: 7 turns where 9 were asked for, 74 for 83, 28 for 33,
  # 41 for 47.
  def assert_ticked_freely_in_one_of_three(message = nil, share: 3)
    short = Array.new(3) do
      seen, elapsed = yield
      free = free_ticks(elapsed)
      break [] if share * seen >= free

      "#{seen} ticks in #{(elapsed * 1000).round} ms, #{free} beside a sleep of that length"
    end

    assert_empty short, message
  end
end

module WriteHelper
  # Runs the block with the given settings of Parket._write_tuning, for
  # the writers opened in it, and puts back what they were.
  def with_write_tuning(**settings)
    previous = Parket.__send__(:_write_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_write_tuning, **previous) if previous
  end

  # Has `rake test:gc` leave the rest of this test alone: what it scans
  # and writes from here on is not put under GC.stress. For a test that
  # holds a write against a clock, or that counts on the thread that
  # appends being quicker than the threads that encode: neither is so
  # with a collection at every allocation. Every other test of the
  # writer runs its appends under GC.stress there.
  def gc_stress_off
    ::ParketGCStress.rest if defined?(::ParketGCStress)
  end

  # The threads of the extension that are alive and none of this test's:
  # it counts its own from here. A writer that an earlier test left
  # unfinished, and a scan it left unfinished on a reader that it did not
  # close, keeps its threads until the GC frees it, so this collects
  # first and gives those threads a moment to end; what is left belongs
  # to something that is still referred to.
  def idle_extension_threads
    GC.start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    sleep 0.001 while Parket.__send__(:_live_workers).positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    Parket.__send__(:_live_workers)
  end

  # How many threads the extension started during the block, for scans
  # and for writers alike: the count only goes up, so it does not matter
  # when it is read, and a thread that has ended still counts.
  def threads_started
    before = Parket.__send__(:_started_workers)
    yield
    Parket.__send__(:_started_workers) - before
  end

  # Starts the block on a thread and returns the thread once it is asleep
  # or over. A block that writes is asleep when its writer waits with the
  # GVL released: for room to hand rows off, or for its row groups to be
  # in the file.
  def asleep(&)
    thread = Thread.new(&)
    thread.report_on_exception = false
    Thread.pass until thread.status == "sleep" || !thread.alive?
    thread
  end

  # For a script of ChildProcessHelper: `peak_rss`, the most memory the
  # process has held so far, in bytes, or nil where there is no way to
  # ask. Linux keeps the figure in /proc; elsewhere getrusage has it, in
  # bytes on macOS.
  PEAK_RSS = <<~'RUBY'
    def peak_rss
      if File.readable?("/proc/self/status")
        kilobytes = File.read("/proc/self/status")[/^VmHWM:\s+(\d+) kB/, 1]
        return kilobytes && (kilobytes.to_i * 1024)
      end
      return nil unless RUBY_PLATFORM.include?("darwin")

      require "fiddle"
      usage = Fiddle::Pointer.malloc(256, Fiddle::RUBY_FREE)
      getrusage = Fiddle::Function.new(Fiddle::Handle::DEFAULT["getrusage"], [Fiddle::TYPE_INT, Fiddle::TYPE_VOIDP],
                                       Fiddle::TYPE_INT)
      return nil unless getrusage.call(0, usage).zero?

      # Two timevals of sixteen bytes, then ru_maxrss.
      usage[32, 8].unpack1("q")
    rescue LoadError, Fiddle::DLError
      nil
    end
  RUBY
end

# What the tests of the writer append, and how: every way of appending
# rows, and two schemas with a row for every index, one of the types that
# are read without a call into Ruby and one of those that are read by one.
module WriteShapes
  # Runs the block with GC.stress off: making the rows of a test is not
  # what a test under GC.stress is about, and takes most of its time.
  CALM = lambda do |&block|
    stress = GC.stress
    GC.stress = false
    block.call
  ensure
    GC.stress = stress
  end

  # The rows as Hashes, by the names of the columns as Strings or, with
  # +symbols+, as Symbols.
  HASHES = lambda do |w, rows, symbols|
    CALM.call do
      keys = symbols ? w.schema.names.map(&:to_sym) : w.schema.names
      rows.map { |row| keys.zip(row).to_h }
    end
  end

  # Every way of appending rows, given as Arrays in schema order.
  SHAPES = {
    "<<" => ->(w, rows) { rows.each { |row| w << row } },
    "append_rows" => ->(w, rows) { w.append_rows(rows) },
    "<< of Hashes with String keys" => ->(w, rows) { HASHES.call(w, rows, false).each { |row| w << row } },
    "<< of Hashes with Symbol keys" => ->(w, rows) { HASHES.call(w, rows, true).each { |row| w << row } },
    "append_rows of Hashes with String keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, false)) },
    "append_rows of Hashes with Symbol keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, true)) },
    # A column a row has nil for is one it need not have a key for.
    "append_rows of Hashes without their nils" => lambda { |w, rows|
      w.append_rows(CALM.call { HASHES.call(w, rows, true).map(&:compact) })
    },
    # Arrays and Hashes of both kinds by turns, and Hashes that have some
    # columns under their Strings and the others under their Symbols.
    "append_rows of Arrays and Hashes" => lambda { |w, rows|
      strings = HASHES.call(w, rows, false)
      symbols = HASHES.call(w, rows, true)
      mixed = CALM.call do
        rows.each_index.map do |index|
          case index % 4
          when 0 then symbols[index]
          when 1 then rows[index]
          when 2 then strings[index]
          else strings[index].each_with_index.to_h { |(name, cell), column| [column.odd? ? name.to_sym : name, cell] }
          end
        end
      end
      w.append_rows(mixed)
    },
    "append_batch of a Hash with String keys" => lambda { |w, rows|
      w.append_batch(w.schema.names.each_with_index.to_h { |name, index| [name, rows.map { |row| row[index] }] })
    },
    "append_batch of a Hash with Symbol keys" => lambda { |w, rows|
      w.append_batch(w.schema.names.each_with_index.to_h { |name, index| [name.to_sym, rows.map { |row| row[index] }] })
    },
    "append_batch of Arrays" => lambda { |w, rows|
      w.append_batch(Array.new(w.schema.size) { |index| rows.map { |row| row[index] } })
    }
  }.freeze

  # Floats by their text as well, which tells -0.0 from 0.0, and Strings
  # with their encoding.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Float then value.nan? ? :nan : [value, value.to_s]
    when String then [value, value.encoding]
    else value
    end
  end

  # All the types that are read where they are, in one file.
  MIXED = {
    "id" => "int64 not null", "flag" => "boolean", "tiny" => "int8", "small" => "uint16 not null",
    "wide" => "uint64", "ratio" => "float32", "score" => "float64 not null", "name" => "string not null",
    "cat" => "string", "blob" => "binary"
  }.freeze

  def mixed_row(index)
    [index, (index.even? unless (index % 7).zero?), (index % 256) - 128, index % 65_536,
     ((2**64) - 1 - index unless (index % 5).zero?), (index * 0.25 unless (index % 3).zero?), index * -0.5,
     "user-#{index}", (%w[alpha beta gamma][index % 3] unless (index % 11).zero?),
     (index % 4 == 1 ? nil : [index].pack("N") * (index % 3))]
  end

  # The six columns of a payment and four more: dates, timestamps of
  # every kind and decimals in their three storages. Their values are
  # read by calling Ruby, so the rows of this file are converted inside
  # a protect, by itself.
  PAID = {
    "id" => "int64 not null", "user_id" => "int32 not null", "state" => "string", "amount" => "decimal(12, 2)",
    "currency" => "string", "paid_at" => "timestamp(us, UTC)", "day" => "date", "wall" => "timestamp(ms) not null",
    "exact" => "timestamp(ns, UTC)", "cents" => "decimal(9, 0) not null", "rate" => "decimal(38, 10)"
  }.freeze

  def paid_row(index)
    instant = 1_767_225_600 + (index * 61)
    [index, index % 60_000, (%w[paid refunded failed][index % 3] unless (index % 13).zero?),
     (BigDecimal("#{index * 7}.#{format("%02d", index % 100)}") unless (index % 5).zero?), %w[TWD USD JPY][index % 3],
     # A Time at an offset, in UTC, or none: the instant is what counts.
     ((index.even? ? Time.at(instant, index, :usec, in: "+08:00") : Time.at(instant, index, :usec).utc) unless (index % 7).zero?),
     (Date.new(2026, 1, 1) + index unless (index % 4).zero?), Time.at(instant, index % 1000, :millisecond).utc,
     (Time.at(instant, index * 1_000_003 % 1_000_000_000, :nsec) unless (index % 9).zero?),
     # An Integer and a BigDecimal by turns.
     (index.even? ? index * 3 : BigDecimal(index * 3)),
     (BigDecimal("#{index}e18") + BigDecimal("0.#{format("%010d", index)}") unless (index % 6).zero?)]
  end

  # The types that are read where they are as well, and are no number
  # and no text: times of day in every unit, UUIDs, and values of a fixed
  # number of bytes, of a few and of more than a hand-off of them often
  # has rows.
  FIXED = {
    "id" => "int64 not null", "at_ms" => "time(ms)", "at_us" => "time(us) not null", "at_ns" => "time(ns)",
    "uuid" => "uuid", "key" => "uuid not null", "code" => "fixed_binary(3) not null", "digest" => "fixed_binary(20)",
    "name" => "string"
  }.freeze

  def fixed_row(index)
    [index, ((index * 7_919) % 86_400_000 * 1_000_000 unless (index % 6).zero?), (index * 104_729) % 86_400_000_000 * 1000,
     ((index * 1_299_709) % 86_400_000_000_000 unless (index % 4).zero?),
     (format("%08x-%04x-4%03x-8%03x-%012x", (index * 2_654_435_761) % (2**32), index % 65_536, index % 4096, index % 4096,
             index * 11) unless (index % 5).zero?),
     format("%08x-0000-4000-8000-%012x", 0xffffffff - index, index),
     # Bytes of every kind: what is no text is a value all the same.
     [index % 256, (index * 7) % 256, 255 - (index % 256)].pack("C*"),
     ([index, index * 3, index * 5, index * 7, index * 11].pack("N*") unless (index % 7).zero?),
     ("row-#{index}" unless (index % 3).zero?)]
  end

  # Runs the block with a collection at every allocation.
  def stressed
    GC.stress = true
    yield
  ensure
    GC.stress = false
  end
end

Minitest::Test.include(FixtureHelper)
Minitest::Test.include(WriteHelper)
Minitest::Test.include(TickerHelper)
Minitest::Test.include(DescriptorHelper)
Minitest::Test.include(ChildProcessHelper)
