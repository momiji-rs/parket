# frozen_string_literal: true

require "test_helper"
require "timeout"

# A scan whose decode threads have nothing ready waits with the GVL
# released. Whatever Ruby interrupts a thread with has to reach it there:
# at once if it is to be acted on, and without harm to the scan if not.
#
# `delay_ms` (see concurrency_test) makes every batch that long in the
# making, so that "the scan is waiting" is a state these tests can count
# on: with a delay of seconds, a scan that has just started is asleep
# until something other than a batch wakes it.
class InterruptTest < Minitest::Test
  class Halt < StandardError; end

  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # rg8.parquet: 1000 rows in eight row groups of 125.
  def rg8(threads: 2, &)
    Parket.open(fixture("gen", "rg8.parquet"), threads:, &)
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

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # Starts the block on a thread and returns the thread once it is asleep,
  # which for a block that scans is inside the scan's wait.
  def asleep(&)
    thread = Thread.new(&)
    thread.report_on_exception = false
    Thread.pass until thread.status == "sleep" || !thread.alive?
    thread
  end

  # How long a scan may take to give in to an interrupt, in seconds. The
  # batch it is waiting for is `LONG` milliseconds away.
  PROMPT = 1.0
  LONG = 3000

  # --- interrupts that end the scan ------------------------------------

  def test_timeout_ends_a_waiting_scan
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        seen = 0
        started = now
        assert_raises(Timeout::Error) { Timeout.timeout(0.1) { f.each_batch(columns: ["id"]) { seen += 1 } } }

        assert_operator now - started, :<, PROMPT
        assert_equal 0, seen
        # The reader is none the worse for it.
        with_tuning(delay_ms: 0) { assert_equal (0...1000).to_a, f.column("id").to_a }
      end
    end
  end

  def test_timeout_ends_a_waiting_row_scan_and_a_waiting_column_read
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        started = now
        assert_raises(Timeout::Error) { Timeout.timeout(0.1) { f.each_row { flunk } } }
        assert_raises(Timeout::Error) { Timeout.timeout(0.1) { f.column("s").to_a } }
        assert_raises(Timeout::Error) { Timeout.timeout(0.1) { f.each_row.next } }

        assert_operator now - started, :<, 3 * PROMPT
      end
    end
  end

  def test_thread_kill_ends_a_waiting_scan
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        seen = 0
        cleaned_up = false
        thread = asleep do
          f.each_row { seen += 1 }
          :finished
        ensure
          cleaned_up = true
        end
        started = now
        thread.kill

        assert_same thread, thread.join(PROMPT)
        assert_operator now - started, :<, PROMPT
        assert_nil thread.value
        assert cleaned_up
        assert_equal 0, seen
      end
    end
  end

  def test_thread_raise_ends_a_waiting_scan_with_that_exception
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        seen = 0
        thread = asleep { f.each_batch(size: 10) { seen += 1 } }
        started = now
        thread.raise(Halt, "enough")
        error = assert_raises(Halt) { thread.value }

        assert_operator now - started, :<, PROMPT
        assert_equal "enough", error.message
        assert_equal 0, seen
      end
    end
  end

  # The exception can be rescued around the scan like any other, and the
  # thread goes on to scan again.
  def test_a_thread_goes_on_after_rescuing_what_interrupted_its_scan
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        thread = asleep do
          f.each_row { flunk }
        rescue Halt
          with_tuning(delay_ms: 0) { f.each_row(as: :array, columns: ["id"], limit: 3).to_a }
        end
        thread.raise(Halt)

        assert_equal [[0], [1], [2]], thread.value
      end
    end
  end

  # With :on_blocking an exception is put off while Ruby code runs, and
  # let through wherever the thread blocks. A scan's wait is such a place.
  def test_an_interrupt_allowed_on_blocking_ends_a_waiting_scan
    with_tuning(inline_bytes: 0, delay_ms: LONG) do
      rg8 do |f|
        thread = asleep { Thread.handle_interrupt(Halt => :on_blocking) { f.each_row { flunk } } }
        started = now
        thread.raise(Halt)

        assert_raises(Halt) { thread.value }
        assert_operator now - started, :<, PROMPT
      end
    end
  end

  # --- interrupts that must not end it ---------------------------------

  # Eight batches, 60 ms apart. The exception arrives during the wait for
  # the first and is not to be raised before the block of
  # handle_interrupt ends: the wait is cut short, finds nothing to raise,
  # and has to go back to waiting for the same batch.
  def test_a_deferred_interrupt_leaves_the_scan_correct_and_complete
    with_tuning(inline_bytes: 0, delay_ms: 60) do
      rg8(threads: 1) do |f|
        rows = nil
        after_the_scan = false
        thread = asleep do
          Thread.handle_interrupt(Halt => :never) do
            rows = f.each_row(as: :array).to_a
            after_the_scan = true
          end
          :not_interrupted
        rescue Halt
          :interrupted_afterwards
        end
        thread.raise(Halt)

        assert_equal :interrupted_afterwards, thread.value
        assert after_the_scan
        assert_equal (0...1000).map { |row| rg8_row(row) }, rows
      end
    end
  end

  # Twenty exceptions, 5 ms apart, each cutting short whichever wait the
  # scan is in. The thread dies of the first one, after the scan.
  def test_interrupts_deferred_again_and_again_leave_batches_as_they_are
    with_tuning(inline_bytes: 0, delay_ms: 40) do
      rg8(threads: 4) do |f|
        firsts = nil
        thread = asleep do
          Thread.handle_interrupt(Halt => :never) do
            firsts = f.each_batch(size: 50, columns: ["id"]).map { |columns| [columns["id"].first, columns["id"].size] }
          end
        end
        20.times do
          thread.raise(Halt)
          sleep 0.005
        end

        assert_raises(Halt) { thread.value }
        assert_equal (0...8).flat_map { |g| [[g * 125, 50], [(g * 125) + 50, 50], [(g * 125) + 100, 25]] }, firsts
      end
    end
  end

  # --- signals, and the end of the process -----------------------------

  # ARGV: rg8.parquet. The main thread scans; signals are for it.
  SIGNALS = <<~'RUBY'
    require "parket"

    def tune(**settings) = Parket.__send__(:_tuning, inline_bytes: 0, **settings)
    def workers = Parket.__send__(:_live_workers)
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    reader = Parket.open(ARGV[0], threads: 2)

    # A handled signal runs its handler and the scan goes on.
    handled = 0
    trap("USR1") { handled += 1 }
    tune(delay_ms: 40)
    sender = Thread.new do
      5.times do
        sleep 0.03
        Process.kill("USR1", Process.pid)
      end
    end
    ids = reader.each_batch(size: 125, columns: ["id"]).flat_map { |columns| columns["id"] }
    sender.join
    puts "USR1: handled #{handled.positive? ? "during" : "after"} a scan of #{ids == (0...1000).to_a ? "all" : ids.size} rows"

    # An unhandled one raises Interrupt in the middle of the wait.
    tune(delay_ms: 3000)
    Thread.new do
      sleep 0.1
      Process.kill("INT", Process.pid)
    end
    started = now
    begin
      reader.each_row { puts "a row" }
    rescue Interrupt
      puts "INT: Interrupt #{now - started < 1 ? "at once" : "late"}, #{workers} threads left"
    end

    # A thread waiting in a scan does not keep the process from exiting.
    waiting = Thread.new { reader.each_row { puts "a row" } }
    Thread.pass until waiting.status == "sleep"
    puts "exit: #{workers} threads at work"
    $stdout.flush
  RUBY

  def test_signals_reach_a_waiting_scan_and_exit_does_not_wait_for_it
    started = now
    output, status = run_ruby(SIGNALS, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      USR1: handled during a scan of all rows
      INT: Interrupt at once, 0 threads left
      exit: 2 threads at work
    TEXT
    # The last scan was three seconds from its first batch at exit.
    assert_operator now - started, :<, 2.5
  end

  # --- what an interrupted scan leaves behind --------------------------

  # ARGV: rg8.parquet. In a process of its own, for the count of threads.
  LEFT_BEHIND = <<~'RUBY'
    require "parket"
    require "timeout"

    def workers = Parket.__send__(:_live_workers)

    Parket.__send__(:_tuning, inline_bytes: 0, delay_ms: 3000)
    reader = Parket.open(ARGV[0], threads: 4)
    scan = proc { reader.each_batch(columns: ["id"]) { puts "a batch" } }

    waiting = lambda do
      thread = Thread.new(&scan)
      thread.report_on_exception = false
      Thread.pass until thread.status == "sleep"
      thread
    end

    begin
      Timeout.timeout(0.05, &scan)
    rescue Timeout::Error
      puts "Timeout: #{workers} threads left"
    end

    thread = waiting.call
    during = workers
    thread.kill.join
    puts "kill: #{during} threads at work, #{workers} left"

    thread = waiting.call
    thread.raise(IOError)
    begin
      thread.join
    rescue IOError
      puts "raise: #{workers} threads left"
    end

    Parket.__send__(:_tuning, delay_ms: 0)
    puts "then #{reader.each_row.count} rows, #{workers} threads left"
  RUBY

  def test_an_interrupted_scan_leaves_no_decode_thread_behind
    output, status = run_ruby(LEFT_BEHIND, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      Timeout: 0 threads left
      kill: 4 threads at work, 0 left
      raise: 0 threads left
      then 1000 rows, 0 threads left
    TEXT
  end
end
