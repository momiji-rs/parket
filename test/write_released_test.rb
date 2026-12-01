# frozen_string_literal: true

require "test_helper"
require "digest"
require "fileutils"
require "stringio"
require "timeout"
require "tmpdir"

# An append of buffers that is megabytes long is made with the GVL
# released, all of it: the copies, the hand-offs, the waits for the
# encoder threads. The buffers of Column#to_buffer are frozen Strings of
# packed numbers, which no Ruby thread can change, so nothing of the
# append needs Ruby. The thread comes back for what does: to write to an
# IO, to raise what went wrong, and to let Ruby interrupt it.
#
# `unheld_bytes: 0` has every batch of buffers take this way that can,
# where a writer keeps it for batches of 32 MiB: the buffers here are a
# few hundred kilobytes.
class WriteReleasedTest < Minitest::Test
  class Halt < StandardError; end

  class Full < StandardError; end

  SCHEMA = { id: "int64 not null", n: :int32, x: :float64, flag: :boolean }.freeze

  # Enough rows for every String of a buffer to be one that stays where
  # it is: the bits of 40,000 rows are 5,000 bytes.
  COUNT = 40_000

  COLUMNS = [
    Array.new(COUNT) { |index| index },
    Array.new(COUNT) { |index| (index % 7).zero? ? nil : index % 1000 },
    Array.new(COUNT) { |index| index * 0.25 },
    Array.new(COUNT) { |index| (index % 11).zero? ? nil : index.odd? }
  ].freeze

  # A hand-off every 4,096 rows, and a row group of as many: ten of
  # them, the last of which is short.
  HANDOFF = 4096

  PROMPT = 1.0
  LONG = 3000

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
    @seed = File.join(@dir, "seed.parquet")
    # Every test here is about a write that is held up, or about what
    # other threads do meanwhile.
    gc_stress_off
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def files
    Dir.children(@dir).sort - ["seed.parquet"]
  end

  def live
    Parket.__send__(:_live_workers)
  end

  def read_columns(path = @out)
    Parket.open(path) { |f| f.schema.names.map { |name| f.column(name).to_a } }
  end

  # The columns as the buffers a reader makes of them.
  def buffers
    Parket.write(@seed, schema: SCHEMA) { |w| w.append_batch(COLUMNS) }
    Parket.open(@seed) { |f| f.schema.names.map { |name| f.column(name).to_buffer } }
  end

  # A Parket::Buffer that no reader made.
  def buffer(like, data, validity)
    Parket::Buffer.__send__(:new, like.field, like.type, data, validity, like.null_count, like.size)
  end

  def released(**settings, &)
    with_write_tuning(unheld_bytes: 0, handoff_rows: HANDOFF, small_bytes: 0, **settings, &)
  end

  # Whether the block, which appends to a writer without threads whose
  # row groups take 40 ms each to go into the file, lets other Ruby
  # threads run meanwhile. The thread that appends is the one that writes
  # the row groups: it holds the GVL through them unless the append has
  # released it.
  def lets_others_run?(row_group_rows: HANDOFF)
    with_write_tuning(sink_delay: 40) do
      ticks, elapsed, = ticks_during do
        Parket.write(@out, schema: SCHEMA, threads: 0, row_group_rows:) { |w| yield w }
      end

      assert_operator elapsed, :>=, 0.3
      free = free_ticks(elapsed)
      return true if 3 * ticks >= free
      return false if 10 * ticks <= free

      flunk "#{ticks} ticks in #{(elapsed * 1000).round} ms, #{free} beside a sleep: neither held nor released"
    end
  end

  # --- what is written ---------------------------------------------------

  def test_buffers_are_copied_with_the_gvl_released
    packed = buffers

    assert(released { lets_others_run? { |w| w.append_batch(packed) } })
    assert_equal COLUMNS, read_columns
    # Not a batch that is small, as a writer has it.
    refute(with_write_tuning(handoff_rows: HANDOFF) { lets_others_run? { |w| w.append_batch(packed) } })
    assert_equal COLUMNS, read_columns
  end

  # The columns as the buffers Parket::Buffer.for makes of packed values:
  # frozen, like those of a reader, whatever the Strings it is given are.
  def made_buffers(freeze: false)
    COLUMNS.zip(%i[int64 int32 float64 uint8], %w[q<* l<* E* C*]).map do |values, type, format|
      bytes = values.map { |value| { nil => 0, true => 1, false => 0 }.fetch(value, value) }.pack(format)
      validity = [values.map { |value| value.nil? ? "0" : "1" }.join].pack("b*") if values.include?(nil)
      Parket::Buffer.for(type, freeze ? bytes.freeze : bytes, validity:)
    end
  end

  # A buffer of Buffer.for is as good as one of a reader: its Strings
  # are frozen, whether the Strings it was made of were or not, and
  # their bytes stay where they are.
  def test_the_buffers_of_buffer_for_are_copied_with_the_gvl_released
    [false, true].each do |freeze|
      made = made_buffers(freeze:)

      assert(made.all? { |buffer| buffer.frozen? && buffer.to_s.frozen? && (buffer.validity.nil? || buffer.validity.frozen?) })
      assert(released { lets_others_run? { |w| w.append_batch(made) } }, "frozen bytes: #{freeze}")
      assert_equal COLUMNS, read_columns
    end
    # The same file as from the buffers of a reader and from Arrays.
    Parket.write(@out, schema: SCHEMA, row_group_rows: 6000) { |w| w.append_batch(COLUMNS) }
    expected = Digest::SHA256.file(@out).hexdigest
    made = made_buffers
    [0, 4].each do |threads|
      released { Parket.write(@out, schema: SCHEMA, row_group_rows: 6000, threads:) { |w| w.append_batch(made) } }

      assert_equal expected, Digest::SHA256.file(@out).hexdigest, threads
    end
    # Buffers of a few hundred bytes are not ones whose bytes stay
    # where they are, and are copied with the GVL held.
    few = COLUMNS.map { |values| values.first(500) }
    short = few.zip(%i[int64 int32 float64 uint8], %w[q<* l<* E* C*]).map do |values, type, format|
      validity = [values.map { |value| value.nil? ? "0" : "1" }.join].pack("b*") if values.include?(nil)
      Parket::Buffer.for(type, values.map { |value| { nil => 0, true => 1, false => 0 }.fetch(value, value) }.pack(format), validity:)
    end
    released(handoff_rows: 50) do
      refute(lets_others_run?(row_group_rows: 500) { |w| 10.times { w.append_batch(short) } })
      assert_equal few.map { |values| values * 10 }, read_columns
    end
  end

  # The same bytes as with the GVL held, and as from the values in
  # Arrays: to a path, a File and an IO, with threads and without, in one
  # batch and in several, also where every hand-off waits for the one
  # before it and the IO is written to every few kilobytes.
  def test_what_is_written_is_what_is_written_with_the_gvl_held
    packed = buffers
    Parket.write(@out, schema: SCHEMA, row_group_rows: 6000) { |w| w.append_batch(COLUMNS) }
    expected = Digest::SHA256.file(@out).hexdigest
    with_write_tuning(unheld_bytes: 1 << 60) do
      Parket.write(@out, schema: SCHEMA, row_group_rows: 6000) { |w| w.append_batch(packed) }
    end

    assert_equal expected, Digest::SHA256.file(@out).hexdigest
    tunings = [{}, { queue_bytes: 1 }, { spill_bytes: 4096, drain_bytes: 2048 }, { handoff_rows: 16_384 },
               { queue_bytes: 1, open_groups: 1, inline_close: false, sink_delay: 1 }]
    [0, 1, 4].product(tunings).each do |threads, tuning|
      released(**tuning) do
        Parket.write(@out, schema: SCHEMA, row_group_rows: 6000, threads:) { |w| w.append_batch(packed) }

        assert_equal expected, Digest::SHA256.file(@out).hexdigest, [threads, tuning]
        File.open(@out, "w") do |held|
          Parket.write(held, schema: SCHEMA, row_group_rows: 6000, threads:) { |w| 2.times { w.append_batch(packed) } }
        end

        assert_equal COLUMNS.map { |values| values + values }, read_columns, [threads, tuning]
        io = StringIO.new
        Parket.write(io, schema: SCHEMA, row_group_rows: 6000, threads:) { |w| w.append_batch(packed) }

        assert_equal expected, Digest::SHA256.hexdigest(io.string), [threads, tuning]
      end
    end
  end

  # Rows before and after a batch, appended in other ways, are the rows
  # of one file: a hand-off that is half made of rows is completed by the
  # buffers, and the other way round.
  def test_buffers_between_rows
    packed = buffers
    rows = COLUMNS.transpose.first(5000)
    released do
      Parket.write(@out, schema: SCHEMA, row_group_rows: 7000) do |w|
        w.append_rows(rows)
        w.append_batch(packed)
        rows.first(10).each { |row| w << row }
        w.append_batch(packed)
      end
    end

    expected = COLUMNS.each_with_index.map do |values, at|
      rows.map { |row| row[at] } + values + rows.first(10).map { |row| row[at] } + values
    end

    assert_equal expected, read_columns
  end

  # --- what is refused ---------------------------------------------------

  # A null in a column that takes none is found where it is copied, and
  # the rows before it are appended, as with the GVL held.
  def test_a_null_for_a_column_that_is_not_nullable_is_refused_with_its_row
    packed = buffers
    released do
      Parket.write(@out, schema: SCHEMA.merge(n: "int32 not null")) do |w|
        error = assert_raises(TypeError) { w.append_batch(packed) }

        assert_kind_of Parket::RowError, error
        assert_equal [0, "n"], [error.row, error.column]
        assert_equal 0, w.num_rows
        error = assert_raises(TypeError) { w.append_batch([packed[0], packed[1], packed[2], packed[3]]) }

        assert_equal 0, error.row
        w.append_batch([COLUMNS[0].first(3), [1, 2, 3], COLUMNS[2].first(3), COLUMNS[3].first(3)])
      end
    end

    assert_equal 3, Parket.open(@out, &:num_rows)
    released do
      Parket.write(@out, schema: SCHEMA.merge(flag: "boolean not null")) do |w|
        error = assert_raises(TypeError) { w.append_batch(packed) }

        assert_equal [0, "flag"], [error.row, error.column]
      end
    end
  end

  # --- buffers that cannot be read without the GVL -----------------------

  # A buffer whose Strings another thread could change, or whose bytes a
  # collection could move, is copied with the GVL held, a chunk at a
  # time, as before: one that is not frozen, and one that is short. So is
  # a batch that has a column of values among its buffers.
  def test_buffers_that_could_change_are_copied_with_the_gvl_held
    packed = buffers
    unfrozen = buffer(packed[0], +packed[0].to_s, nil)
    marks = buffer(packed[1], packed[1].to_s, +packed[1].validity)
    released do
      refute(lets_others_run? { |w| w.append_batch([unfrozen, *packed.drop(1)]) })
      assert_equal COLUMNS, read_columns
      refute(lets_others_run? { |w| w.append_batch([packed[0], marks, *packed.drop(2)]) })
      assert_equal COLUMNS, read_columns
      refute(lets_others_run? { |w| w.append_batch([COLUMNS[0], *packed.drop(1)]) })
      assert_equal COLUMNS, read_columns
    end
    # Short ones: five hundred rows, whose bits are 63 bytes.
    few = COLUMNS.map { |values| values.first(500) }
    Parket.write(@seed, schema: SCHEMA) { |w| w.append_batch(few) }
    short = Parket.open(@seed) { |f| f.schema.names.map { |name| f.column(name).to_buffer } }
    released(handoff_rows: 50) do
      refute(lets_others_run?(row_group_rows: 500) { |w| 10.times { w.append_batch(short) } })
      assert_equal few.map { |values| values * 10 }, read_columns
    end
  end

  # What another thread can do to the buffers of an append that is under
  # way: nothing to their Strings, which are frozen, and to the buffers
  # and the Array they came in whatever it likes. The append has the
  # Strings, and keeps them alive by itself.
  def test_another_thread_cannot_take_the_buffers_from_an_append
    packed = buffers
    table = packed.dup
    released(sink_delay: 30) do
      writer = Parket.write(@out, schema: SCHEMA, threads: 1, row_group_rows: HANDOFF)
      thread = asleep { writer.append_batch(table) }
      sleep 0.001 until writer.num_rows >= HANDOFF || !thread.alive?

      assert_predicate thread, :alive?
      assert_raises(FrozenError) { packed[0].to_s << "more" }
      assert_raises(FrozenError) { packed[1].validity.setbyte(0, 0) }
      assert_raises(FrozenError) { packed[0].to_s.clear }
      assert_raises(FrozenError) { packed[0].instance_variable_set(:@data, "") }
      # The Array is emptied and the buffers are let go of: all that is
      # left of them is what the append holds. The heap is collected and
      # compacted, and filled with other Strings.
      table.clear
      packed = nil
      4.times do
        GC.start
        GC.compact if GC.respond_to?(:compact)
        Array.new(2000) { |index| "filler-#{index}" * 50 }
      end
      thread.join

      assert_equal COUNT, writer.num_rows
      writer.close
    end

    assert_equal COLUMNS, read_columns
  end

  # --- the writer during the append --------------------------------------

  # The writer is in use for another thread, as during any append, and
  # answers what it only looks at: its rows are counted as they go.
  def test_another_thread_finds_the_writer_in_use_and_its_rows_counted
    packed = buffers
    released(sink_delay: 30) do
      writer = Parket.write(@out, schema: SCHEMA, threads: 1, row_group_rows: HANDOFF)
      thread = asleep { writer.append_batch(packed) }
      sleep 0.001 until writer.num_rows >= HANDOFF || !thread.alive?
      seen = writer.num_rows

      assert_operator seen, :<, COUNT
      calls = [-> { writer << COLUMNS.transpose[0] }, -> { writer.append_batch(packed) }, -> { writer.close },
               -> { writer.abort }]
      calls.each do |call|
        assert_equal "writer is in use", assert_raises(Parket::Error, &call).message
      end
      refute_predicate writer, :closed?
      assert_match(/rows=\d+>\z/, writer.inspect)
      thread.join

      assert_equal COUNT, writer.num_rows
      assert_equal COUNT, writer.close.num_rows
    end

    assert_equal COLUMNS, read_columns
  end

  # --- interrupts --------------------------------------------------------

  # The waits an append makes with the GVL released, as the settings and
  # options that bring it there, and how many rows it has appended when
  # it gets there; see WriteInterruptTest::WAITS, whose rows are four to
  # a hand-off where these are 4,096.
  WAITS = {
    room: { tuning: { queue_bytes: 1 }, options: { threads: 1, row_group_rows: HANDOFF }, accepted: 3 * HANDOFF },
    groups: { tuning: { open_groups: 4 }, options: { threads: 2, row_group_rows: HANDOFF }, accepted: 5 * HANDOFF }
  }.freeze

  # Runs the block with a thread that appends the buffers and is held up
  # in the wait +name+, for +delay+ milliseconds unless something ends
  # it, and with the writer.
  def held_up_in(name, packed, delay: LONG, wrap: nil)
    wait = WAITS.fetch(name)
    released(sink_delay: delay, **wait[:tuning]) do
      writer = Parket.write(@out, schema: SCHEMA, **wait[:options])
      append = -> { writer.append_batch(packed) }
      thread = asleep { wrap ? wrap.call(append) : append.call }
      sleep 0.001 until writer.num_rows >= wait[:accepted] || !thread.alive?
      yield thread, writer, wait[:accepted]
    end
  end

  def test_an_exception_raised_in_the_thread_ends_the_append
    packed = buffers
    WAITS.each_key do |name|
      idle = idle_extension_threads
      held_up_in(name, packed) do |thread, writer, accepted|
        started = now
        thread.raise(Halt, "enough")
        error = assert_raises(Halt, name.to_s) { thread.value }

        assert_operator now - started, :<, PROMPT, name
        assert_equal "enough", error.message
        # The rows before the wait are appended, and the writer is open.
        assert_equal accepted, writer.num_rows, name
        refute_predicate writer, :closed?
        writer.abort

        assert_empty files, name
        assert_operator live, :<=, idle, name
      end
    end
  end

  def test_a_kill_and_a_timeout_end_the_append
    packed = buffers
    WAITS.each_key do |name|
      idle = idle_extension_threads
      held_up_in(name, packed) do |thread, writer, _accepted|
        started = now
        thread.kill

        assert_same thread, thread.join(PROMPT), name
        assert_operator now - started, :<, PROMPT, name
        writer.abort

        assert_empty files, name
        assert_operator live, :<=, idle, name
      end
      released(sink_delay: LONG, **WAITS.fetch(name)[:tuning]) do
        started = now
        assert_raises(Timeout::Error, name.to_s) do
          Timeout.timeout(0.1) do
            Parket.write(@out, schema: SCHEMA, **WAITS.fetch(name)[:options]) { |w| w.append_batch(packed) }
          end
        end

        assert_operator now - started, :<, PROMPT, name
        assert_empty files, name
        assert_operator live, :<=, idle, name
      end
    end
  end

  # An interrupt that the caller rescues has taken nothing from the
  # writer. The rows that were appended are its rows, the hand-off it
  # was waiting to make is made by the next call, and the file is, byte
  # for byte, the one an undisturbed writer makes.
  def test_an_append_that_was_interrupted_is_gone_on_with
    packed = buffers
    released { Parket.write(@out, schema: SCHEMA, threads: 1, row_group_rows: HANDOFF) { |w| w.append_batch(packed) } }
    undisturbed = Digest::SHA256.file(@out).hexdigest
    File.delete(@out)
    WAITS.each_key do |name|
      held_up_in(name, packed, delay: 60) do |thread, writer, accepted|
        thread.raise(Halt)

        assert_raises(Halt, name.to_s) { thread.value }
        appended = writer.num_rows

        assert_operator appended, :>=, accepted, name
        assert_operator appended, :<, COUNT, name
        # The rest as values: the bytes of a file do not go by how its
        # rows were appended.
        writer.append_batch(COLUMNS.map { |values| values.drop(appended) })
        file = writer.close

        assert_equal COUNT, file.num_rows, name
        assert_equal undisturbed, Digest::SHA256.file(@out).hexdigest, name
        File.delete(@out)
      end
    end
  end

  # An exception that is not to be raised before a block ends cuts the
  # append short where it is, finds nothing to raise, and the append
  # goes on: again and again, if there are many.
  def test_deferred_interrupts_leave_the_append_complete
    packed = buffers
    WAITS.each_key do |name|
      never = ->(append) { Thread.handle_interrupt(Halt => :never) { append.call } }
      held_up_in(name, packed, delay: 15, wrap: never) do |thread, writer, _accepted|
        20.times do
          thread.raise(Halt)
          sleep 0.003
        end

        assert_raises(Halt, name.to_s) { thread.value }
        assert_equal COUNT, writer.num_rows, name
        writer.close

        assert_equal COLUMNS, read_columns, name
        File.delete(@out)
      end
    end
  end

  # ARGV: the file to write, and the file to read the buffers from. The
  # main thread appends; a signal is for it.
  SIGNAL = <<~'RUBY'
    require "parket"

    out, seed = ARGV
    schema = { id: "int64 not null", n: :int32, x: :float64, flag: :boolean }
    packed = Parket.open(seed) { |f| f.schema.names.map { |name| f.column(name).to_buffer } }
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    Parket.__send__(:_write_tuning, unheld_bytes: 0, handoff_rows: 4096, small_bytes: 0, queue_bytes: 1, sink_delay: 40)
    handled = 0
    trap("USR1") { handled += 1 }
    sender = Thread.new do
      5.times do
        sleep 0.03
        Process.kill("USR1", Process.pid)
      end
    end
    file = Parket.write(out, schema:, threads: 1, row_group_rows: 4096) { |w| w.append_batch(packed) }
    sender.join
    puts "USR1: handled #{handled.positive? ? "during" : "after"} a write of #{file.num_rows} rows"
    File.delete(out)

    Parket.__send__(:_write_tuning, sink_delay: 3000)
    Thread.new do
      sleep 0.1
      Process.kill("INT", Process.pid)
    end
    started = now
    begin
      Parket.write(out, schema:, threads: 1, row_group_rows: 4096) { |w| w.append_batch(packed) }
      puts "INT: no Interrupt"
    rescue Interrupt
      puts "INT: Interrupt #{now - started < 1 ? "at once" : "late"}, #{Parket.__send__(:_live_workers)} threads left, " \
           "#{Dir.children(File.dirname(out)).size - 1} files"
    end
  RUBY

  def test_signals_reach_an_append_that_has_released_the_gvl
    buffers
    output, status = run_ruby_within(60, SIGNAL, @out, @seed)

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      USR1: handled during a write of #{COUNT} rows
      INT: Interrupt at once, 0 threads left, 0 files
    TEXT
  end

  # --- what goes wrong meanwhile -----------------------------------------

  # What the `write` of an IO raises, in a call the append came back to
  # make, is raised by the append as it is, and the writer has failed.
  def test_what_the_io_raises_during_the_append_is_raised_by_it
    packed = buffers
    [0, 2].each do |threads|
      calls = 0
      io = Object.new
      io.define_singleton_method(:write) do |bytes|
        calls += 1
        raise Full, "no room" if calls == 3

        bytes.bytesize
      end
      released(spill_bytes: 4096, drain_bytes: 2048, inline_close: threads.zero?) do
        writer = Parket.write(io, schema: SCHEMA, threads:, row_group_rows: HANDOFF, compression: :uncompressed)
        error = assert_raises(Full, threads.to_s) { writer.append_batch(packed) }

        assert_equal "no room", error.message
        assert_equal 3, calls, threads
        assert_operator writer.num_rows, :<, COUNT, threads
        assert_match(/\(failed\)>\z/, writer.inspect)
        failed = assert_raises(Parket::ClosedError) { writer.close }

        assert_equal "writer failed: WriteReleasedTest::Full: no room", failed.message
        assert_equal 3, calls, threads
      end
    end
  end

  # ARGV: the file to write, and the file to read the buffers from.
  PANIC = <<~'RUBY'
    require "parket"

    out, seed = ARGV
    schema = { id: "int64 not null", n: :int32, x: :float64, flag: :boolean }
    packed = Parket.open(seed) { |f| f.schema.names.map { |name| f.column(name).to_buffer } }
    Parket.__send__(:_write_tuning, unheld_bytes: 0, handoff_rows: 4096, small_bytes: 0, fault: 3)
    writer = Parket.write(out, schema:, row_group_rows: 4096, threads: 2)
    raised = []
    [-> { writer.append_batch(packed) }, -> { writer.close }, -> { writer.append_batch(packed) }].each do |call|
      call.call
    rescue Parket::Error => error
      raised << "#{error.class}: #{error.message}"
    end
    sleep 0.001 while Parket.__send__(:_live_workers).positive?
    $stdout.puts raised.uniq, writer.inspect[/\((\w+)\)/, 1], Dir.children(File.dirname(out)).size - 1
  RUBY

  # An encoder thread that fails while the append is under way has the
  # append come back and raise it.
  def test_what_an_encoder_thread_fails_with_is_raised_by_the_append
    buffers
    output, status = run_ruby_within(60, PANIC, @out, @seed)
    died = "an encoder thread stopped in the middle of a column chunk"

    assert_predicate status, :success?, output
    assert_equal ["Parket::FormatError: #{died}", "Parket::ClosedError: writer failed: Parket::FormatError: #{died}", "failed",
                  "0"], output.lines(chomp: true).last(4), output
  end

  # --- a process forked meanwhile ----------------------------------------

  # A process that is forked while a thread appends with the GVL
  # released has the writer in the middle of that append, for good: it is
  # in use for whatever the child asks, the child ends as it would
  # without it, also by an exit that frees every object, and the parent
  # completes its file.
  def test_a_process_forked_during_the_append_leaves_it_alone
    skip "no fork on this platform" unless Process.respond_to?(:fork)

    packed = buffers
    %i[exit exit!].each do |leave|
      released(sink_delay: 30) do
        writer = Parket.write(@out, schema: SCHEMA, threads: 2, row_group_rows: HANDOFF)
        thread = asleep { writer.append_batch(packed) }
        sleep 0.001 until writer.num_rows >= HANDOFF || !thread.alive?

        assert_predicate thread, :alive?
        reader, pipe = IO.pipe
        child = fork do
          reader.close
          calls = [-> { writer << [1, 1, 1.0, true] }, -> { writer.append_batch(packed) }, -> { writer.close },
                   -> { writer.abort }]
          outcomes = calls.map do |call|
            call.call
            "no error"
          rescue Parket::Error => error
            "#{error.class}: #{error.message}"
          end
          GC.start
          pipe.puts(outcomes.uniq, Parket.__send__(:_live_workers), Dir.children(@dir).size)
          pipe.close
          leave == :exit ? exit(0) : exit!(0)
        end
        pipe.close
        output = Timeout.timeout(20) { reader.read }
        Timeout.timeout(20) { Process.wait(child) }
        reader.close

        assert_predicate Process.last_status, :success?, leave
        assert_equal ["Parket::Error: writer is in use", "0", "2"], output.lines(chomp: true), leave
        thread.join
        file = writer.close

        assert_equal COUNT, file.num_rows, leave
        assert_equal COLUMNS, read_columns, leave
        assert_equal ["out.parquet"], files, leave
        File.delete(@out)
      end
    end
  end
end
