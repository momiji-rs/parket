# frozen_string_literal: true

require "minitest/autorun"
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

module DescriptorHelper
  # How many descriptors this process has open, for a test that counts
  # what a scan leaves open: taken once nothing else is about to close
  # one, and with the GC off from then on, which the caller turns back
  # on.
  #
  # A scan that an earlier test abandoned, by leaving an Enumerator
  # half-read, has decode threads that hold the file. The GC run here
  # frees its cursor, which tells those threads to stop and does not wait
  # for them, so each closes its descriptor a moment later. Counted
  # before that, the descriptor would seem to be closed by the scan under
  # test, which then reads as one fewer than it opened.
  def settled_descriptors
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")
    GC.start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    # Not asserted: a cursor that something still refers to keeps its
    # threads, and they keep their descriptor for the whole count.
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

  # Asserts that the thread of ticks_during, which counted to +seen+
  # beside a block that took +elapsed+ seconds, got a fair share of
  # that time: a third of what it gets beside a thread that sleeps. A
  # block that keeps the GVL to itself leaves it a few turns at most.
  def assert_ticked_freely(seen, elapsed, message = nil)
    free = free_ticks(elapsed)

    assert_operator 3 * seen, :>=, free,
                    [message, "#{seen} ticks in #{(elapsed * 1000).round} ms, #{free} beside a sleep of that length"]
                      .compact.join(": ")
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

  # The threads of the extension that are alive and none of this test's:
  # it counts its own from here. A scan or a writer that an earlier test
  # left unfinished keeps its threads until the GC frees it, so this
  # collects first and gives those threads a moment to end; what is left
  # belongs to something that is still referred to.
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

Minitest::Test.include(FixtureHelper)
Minitest::Test.include(WriteHelper)
Minitest::Test.include(TickerHelper)
Minitest::Test.include(DescriptorHelper)
Minitest::Test.include(ChildProcessHelper)
