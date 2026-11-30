# frozen_string_literal: true

require "test_helper"
require "digest"
require "fileutils"
require "timeout"
require "tmpdir"

# A writer whose encoder threads are behind waits, and after a moment it
# waits with the GVL released: for room to hand rows off, for a row group
# to go into the file before it opens another, and at its close for all
# of them to be there. Whatever Ruby interrupts a thread with has to
# reach it in each of these: at once if it is to be acted on, leaving no
# file and no thread behind, and without harm to the file if not.
#
# `sink_delay` makes every row group that long in going into the file,
# so that "the writer is waiting" is a state these tests can count on:
# with a delay of seconds, a writer that has got to one of its waits is
# asleep there until something other than its encoder threads wakes it.
class WriteInterruptTest < Minitest::Test
  class Halt < StandardError; end

  SCHEMA = { id: "int64 not null", name: :string }.freeze

  # How long a writer may take to give in to an interrupt, in seconds.
  # What it is waiting for is `LONG` milliseconds away.
  PROMPT = 1.0
  LONG = 3000

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
    # Every test here is about when a wait ends, and how long it takes.
    gc_stress_off
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def rows(count, from = 0)
    Array.new(count) { |index| [from + index, "name-#{from + index}"] }
  end

  def files
    Dir.children(@dir).sort
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def live
    Parket.__send__(:_live_workers)
  end

  # The three waits of a writer, each as the settings and the options
  # that bring a write to it, the rows to write, and how many of them the
  # writer has accepted when it gets there. Rows are handed off four at a time, a
  # row group is four rows, and a row group takes `delay` milliseconds to
  # go into the file.
  #
  # room::   one thread, and no room for rows that are not encoded yet.
  #          The thread is held up writing the first row group, the
  #          second hand-off is waiting for it, and the writer waits to
  #          make the third.
  # groups:: two threads. One is held up writing the first row group,
  #          the other encodes the next three, and the writer waits to
  #          open the fifth, with the rows of its first hand-off.
  # close::  one thread, and six rows in a row group that is not full.
  #          The writer has handed off all it has, and waits for the row
  #          group to be in the file.
  WAITS = {
    room: { tuning: { queue_bytes: 1 }, options: { threads: 1, row_group_rows: 4 }, rows: 20, accepted: 12 },
    groups: { tuning: {}, options: { threads: 2, row_group_rows: 4 }, rows: 24, accepted: 20 },
    close: { tuning: {}, options: { threads: 1 }, rows: 6, accepted: 6 }
  }.freeze

  # Runs the block with what a write needs to get to the wait +name+ and
  # stay there for +delay+ milliseconds: the options of Parket.write and
  # the rows to append.
  def waiting_in(name, delay: LONG)
    wait = WAITS.fetch(name)
    with_write_tuning(handoff_rows: 4, sink_delay: delay, open_groups: 4, queue_bytes: 8 << 20, inline_close: true,
                      **wait[:tuning]) do
      yield wait[:options], rows(wait[:rows]), wait[:accepted]
    end
  end

  # --- a write that waits and is left alone ------------------------------

  def test_a_write_that_waits_at_every_step_is_complete
    WAITS.each_key do |name|
      waiting_in(name, delay: 20) do |options, rows, _accepted|
        idle = idle_extension_threads
        file = Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }

        assert_equal rows.size, file.num_rows
        assert_equal rows, Parket.open(@out) { |f| f.each_row(as: :array).to_a }, name
        assert_equal ["out.parquet"], files
        assert_operator live, :<=, idle, name
        File.delete(@out)
      end
    end
  end

  # --- interrupts that end the write ------------------------------------

  def test_timeout_ends_a_waiting_write
    WAITS.each_key do |name|
      waiting_in(name) do |options, rows, _accepted|
        idle = idle_extension_threads
        started = now
        assert_raises(Timeout::Error, name) do
          Timeout.timeout(0.1) { Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) } }
        end

        assert_operator now - started, :<, PROMPT, name
        assert_empty files, name
        assert_operator live, :<=, idle, name
      end
    end
  end

  def test_thread_kill_ends_a_waiting_write
    WAITS.each_key do |name|
      waiting_in(name) do |options, rows, accepted|
        idle = idle_extension_threads
        writer = nil
        cleaned_up = false
        thread = asleep do
          Parket.write(@out, schema: SCHEMA, **options) do |w|
            writer = w
            w.append_rows(rows)
          end
          :finished
        ensure
          cleaned_up = true
        end

        assert_equal accepted, writer.num_rows, name
        assert_operator live, :>, idle, name
        started = now
        thread.kill

        assert_same thread, thread.join(PROMPT), name
        assert_operator now - started, :<, PROMPT, name
        assert_nil thread.value
        assert cleaned_up
        assert_empty files, name
        assert_operator live, :<=, idle, name
        assert_equal "writer was aborted", assert_raises(Parket::ClosedError) { writer.close }.message
      end
    end
  end

  def test_thread_raise_ends_a_waiting_write_with_that_exception
    WAITS.each_key do |name|
      waiting_in(name) do |options, rows, _accepted|
        idle = idle_extension_threads
        thread = asleep { Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) } }
        started = now
        thread.raise(Halt, "enough")
        error = assert_raises(Halt, name) { thread.value }

        assert_operator now - started, :<, PROMPT, name
        assert_equal "enough", error.message
        assert_empty files, name
        assert_operator live, :<=, idle, name
      end
    end
  end

  # With :on_blocking an exception is put off while Ruby code runs, and
  # let through wherever the thread blocks. A writer's wait is such a
  # place.
  def test_an_interrupt_allowed_on_blocking_ends_a_waiting_write
    waiting_in(:groups) do |options, rows, _accepted|
      thread = asleep do
        Thread.handle_interrupt(Halt => :on_blocking) do
          Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }
        end
      end
      started = now
      thread.raise(Halt)

      assert_raises(Halt) { thread.value }
      assert_operator now - started, :<, PROMPT
      assert_empty files
    end
  end

  # A file that was at the destination is still there, as it was.
  def test_an_interrupted_write_leaves_the_file_that_was_there
    File.binwrite(@out, "what was here")
    WAITS.each_key do |name|
      waiting_in(name) do |options, rows, _accepted|
        thread = asleep { Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) } }
        thread.kill.join

        assert_equal ["out.parquet"], files, name
        assert_equal "what was here", File.binread(@out), name
      end
    end
  end

  # --- interrupts that leave the writer to go on -------------------------

  # An interrupt that the block rescues has taken nothing from the
  # writer: the rows it had accepted are still its rows, the hand-off it
  # was waiting to make is made by the next call, and the file is, byte
  # for byte, the one an undisturbed writer makes of the same rows.
  def test_a_write_goes_on_after_its_block_rescues_what_interrupted_a_wait
    all = rows(20)
    waiting_in(:room, delay: 0) do |options, _rows, _accepted|
      Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(all) }
    end
    undisturbed = Digest::SHA256.file(@out).hexdigest
    File.delete(@out)

    WAITS.each_key do |name|
      next if name == :close

      waiting_in(name, delay: 60) do |options, _rows, accepted|
        interrupted_at = nil
        thread = asleep do
          Parket.write(@out, schema: SCHEMA, **options) do |w|
            w.append_rows(all)
          rescue Halt
            interrupted_at = w.num_rows
            w.append_rows(all.drop(w.num_rows))
          end
        end
        thread.raise(Halt)
        file = thread.value

        assert_operator interrupted_at, :>=, accepted, name
        assert_equal 20, file.num_rows, name
        assert_equal undisturbed, Digest::SHA256.file(@out).hexdigest, name
        File.delete(@out)
      end
    end
  end

  # A close that an interrupt cut short has neither closed the writer nor
  # given the file up: it can be closed again, or aborted.
  def test_a_close_that_was_interrupted_can_be_made_again
    waiting_in(:close, delay: 150) do |options, rows, _accepted|
      writer = Parket.write(@out, schema: SCHEMA, **options)
      writer.append_rows(rows)
      thread = asleep { writer.close }
      thread.raise(Halt)

      assert_raises(Halt) { thread.value }
      refute_predicate writer, :closed?
      assert_equal 1, files.size
      assert_match(/\.tmp\z/, files[0])
      file = writer.close

      assert_equal rows.size, file.num_rows
      assert_equal rows, Parket.open(@out) { |f| f.each_row(as: :array).to_a }
      assert_equal ["out.parquet"], files
    end
  end

  def test_a_writer_whose_close_was_interrupted_can_be_aborted
    waiting_in(:close) do |options, rows, _accepted|
      idle = idle_extension_threads
      writer = Parket.write(@out, schema: SCHEMA, **options)
      writer.append_rows(rows)
      thread = asleep { writer.close }
      thread.raise(Halt)

      assert_raises(Halt) { thread.value }
      started = now

      assert_nil writer.abort
      assert_operator now - started, :<, PROMPT
      assert_empty files
      assert_operator live, :<=, idle
    end
  end

  # The exception arrives during a wait and is not to be raised before
  # the block of handle_interrupt ends: the wait is cut short, finds
  # nothing to raise, and has to go back to waiting for the same thing.
  def test_a_deferred_interrupt_leaves_the_write_correct_and_complete
    WAITS.each_key do |name|
      waiting_in(name, delay: 40) do |options, rows, _accepted|
        after_the_write = false
        thread = asleep do
          Thread.handle_interrupt(Halt => :never) do
            Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }
            after_the_write = true
          end
          :not_interrupted
        rescue Halt
          :interrupted_afterwards
        end
        thread.raise(Halt)

        assert_equal :interrupted_afterwards, thread.value, name
        assert after_the_write
        assert_equal rows, Parket.open(@out) { |f| f.each_row(as: :array).to_a }, name
        assert_equal ["out.parquet"], files
        File.delete(@out)
      end
    end
  end

  # Twenty exceptions, 5 ms apart, each cutting short whichever wait the
  # writer is in. The thread dies of the first one, after the write.
  def test_interrupts_deferred_again_and_again_leave_the_file_as_it_is
    waiting_in(:room, delay: 15) do |options, rows, _accepted|
      thread = asleep do
        Thread.handle_interrupt(Halt => :never) do
          Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }
        end
      end
      20.times do
        thread.raise(Halt)
        sleep 0.005
      end

      assert_raises(Halt) { thread.value }
      assert_equal rows, Parket.open(@out) { |f| f.each_row(as: :array).to_a }
    end
  end

  # --- the GVL while a writer waits ---------------------------------------

  # A writer that waits for its encoder threads lets the other Ruby
  # threads run meanwhile: one that sleeps a millisecond at a time gets
  # about as far beside it as beside a thread that sleeps.
  def test_other_threads_run_while_a_writer_waits
    WAITS.each_key do |name|
      waiting_in(name, delay: 60) do |options, rows, _accepted|
        ticks, elapsed, file = ticks_during do
          Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }
        end

        assert_equal rows.size, file.num_rows
        assert_operator elapsed, :>=, 0.06, name
        assert_ticked_freely ticks, elapsed, name.to_s
      end
    end
  end

  # The waits of a writer are short and many, and each starts with the
  # GVL held, which is cheaper than giving it up for a moment. But the
  # time they hold it for is added up, and a wait is made without it as
  # soon as that comes to the limit: here each wait is half of the limit,
  # so none would ever let go if it were counted by itself, and the other
  # threads would stand still for the whole write.
  #
  # What tells the two apart is not a share of the free ticks, which
  # depends on how promptly a loaded machine schedules the other thread
  # (it used to ask for a tenth and got 19 of 192 once). A writer that
  # never lets go leaves the other thread only the turn that Ruby's timer
  # forces every 100 ms, one tick each; one that lets go at every second
  # or third wait gives it a turn each time, of which there are a dozen
  # and more.
  def test_waits_that_are_each_too_short_to_let_go_of_the_gvl_do_so_together
    previous = Parket.__send__(:_tuning, hold_us: 10_000)
    waiting_in(:room, delay: 5) do |options, _rows, _accepted|
      rows = rows(160)
      ticks, elapsed, file = ticks_during do
        Parket.write(@out, schema: SCHEMA, **options) { |w| w.append_rows(rows) }
      end
      forced = (elapsed / 0.1).ceil + 1

      assert_equal 40, file.num_row_groups
      assert_operator ticks, :>, 2 * forced,
                      "#{ticks} ticks in #{(elapsed * 1000).round} ms, in which the timer alone forces #{forced} turns"
    end
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # --- signals, and the end of the process -------------------------------

  # ARGV: the file to write. The main thread writes; signals are for it.
  SIGNALS = <<~'RUBY'
    require "parket"

    OUT = ARGV[0]
    SCHEMA = { id: "int64 not null", name: :string }.freeze
    ROWS = Array.new(40) { |index| [index, "name-#{index}"] }

    def tune(**settings) = Parket.__send__(:_write_tuning, handoff_rows: 4, queue_bytes: 1, inline_close: true, **settings)
    def workers = Parket.__send__(:_live_workers)
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    def write = Parket.write(OUT, schema: SCHEMA, threads: 1, row_group_rows: 4) { |w| w.append_rows(ROWS) }
    def left = Dir.children(File.dirname(OUT)).size

    # A handled signal runs its handler and the write goes on.
    handled = 0
    trap("USR1") { handled += 1 }
    tune(sink_delay: 40)
    sender = Thread.new do
      5.times do
        sleep 0.03
        Process.kill("USR1", Process.pid)
      end
    end
    write
    sender.join
    rows = Parket.open(OUT) { |f| f.each_row(as: :array).to_a }
    puts "USR1: handled #{handled.positive? ? "during" : "after"} a write of #{rows == ROWS ? "all" : rows.size} rows, " \
         "#{workers} threads left"
    File.delete(OUT)

    # An unhandled one raises Interrupt in the middle of the wait: for
    # room for a hand-off, for a row group to go into the file before
    # another is opened, and at the close.
    { "room" => [{ queue_bytes: 1 }, { threads: 1, row_group_rows: 4 }, 40],
      "groups" => [{ queue_bytes: 8 << 20 }, { threads: 2, row_group_rows: 4 }, 40],
      "close" => [{ queue_bytes: 8 << 20 }, { threads: 1 }, 6] }.each do |wait, (tuning, options, rows)|
      tune(sink_delay: 3000, **tuning)
      Thread.new do
        sleep 0.1
        Process.kill("INT", Process.pid)
      end
      started = now
      begin
        Parket.write(OUT, schema: SCHEMA, **options) { |w| w.append_rows(ROWS.first(rows)) }
        puts "INT, #{wait}: no Interrupt"
      rescue Interrupt
        puts "INT, #{wait}: Interrupt #{now - started < 1 ? "at once" : "late"}, #{workers} threads left, #{left} files"
      end
    end
    tune(sink_delay: 3000)

    # A thread waiting in a write does not keep the process from exiting.
    waiting = Thread.new { write }
    Thread.pass until waiting.status == "sleep" || !waiting.alive?
    puts "exit: #{workers} threads at work, #{left} files"
    $stdout.flush
  RUBY

  def test_signals_reach_a_waiting_write_and_exit_does_not_wait_for_it
    started = now
    output, status = run_ruby_within(60, SIGNALS, @out)

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      USR1: handled during a write of all rows, 0 threads left
      INT, room: Interrupt at once, 0 threads left, 0 files
      INT, groups: Interrupt at once, 0 threads left, 0 files
      INT, close: Interrupt at once, 0 threads left, 0 files
      exit: 1 threads at work, 1 files
    TEXT
    # The last write was seconds from its end at exit, and its file went
    # with it.
    assert_operator now - started, :<, 2.5
    assert_empty files
  end

  # --- what an interrupted write leaves behind ---------------------------

  # ARGV: the file to write. In a process of its own, for the count of
  # threads.
  LEFT_BEHIND = <<~'RUBY'
    require "parket"
    require "timeout"

    OUT = ARGV[0]
    SCHEMA = { id: "int64 not null", name: :string }.freeze
    ROWS = Array.new(40) { |index| [index, "name-#{index}"] }

    def workers = Parket.__send__(:_live_workers)
    def left = Dir.children(File.dirname(OUT)).size

    Parket.__send__(:_write_tuning, handoff_rows: 4, sink_delay: 3000, inline_close: true)
    write = proc { Parket.write(OUT, schema: SCHEMA, threads: 4, row_group_rows: 4) { |w| w.append_rows(ROWS) } }

    waiting = lambda do
      thread = Thread.new(&write)
      thread.report_on_exception = false
      Thread.pass until thread.status == "sleep" || !thread.alive?
      thread
    end

    begin
      Timeout.timeout(0.05, &write)
    rescue Timeout::Error
      puts "Timeout: #{workers} threads left, #{left} files"
    end

    thread = waiting.call
    during = workers
    thread.kill.join
    puts "kill: #{(1..4).cover?(during) ? "some" : during} threads at work, #{workers} left, #{left} files"

    thread = waiting.call
    thread.raise(IOError)
    begin
      thread.join
    rescue IOError
      puts "raise: #{workers} threads left, #{left} files"
    end

    Parket.__send__(:_write_tuning, sink_delay: 0)
    file = write.call
    puts "then #{file.num_rows} rows, #{workers} threads left, #{left} files"
  RUBY

  def test_an_interrupted_write_leaves_no_encoder_thread_behind
    output, status = run_ruby_within(60, LEFT_BEHIND, @out)

    assert_predicate status, :success?, output
    # How many of its four threads the write has started when it waits
    # depends on how many of them its hand-offs found busy.
    assert_equal <<~TEXT, output
      Timeout: 0 threads left, 0 files
      kill: some threads at work, 0 left, 0 files
      raise: 0 threads left, 0 files
      then 40 rows, 0 threads left, 1 files
    TEXT
  end
end
