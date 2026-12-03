# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Every place where a writer lets Ruby run code, and a continuation that
# is captured there. Ruby runs code in more places than the methods a
# writer calls: it looks at the interrupts of the thread whenever a call
# it makes returns, and a handler of a signal runs there. So a
# continuation can be captured while the thread comes back from an append
# it makes with the GVL released, while an exception is made, while the
# keys of a Hash are compared. Calling it puts the frames of the writer
# back on the stack as they were, in the middle of work that is long
# done.
#
# Such a frame must find that out from the writer, raise, and touch
# nothing: no row is appended a second time, nothing is freed a second
# time, and the file is the one an undisturbed write makes. Each script
# runs in a process of its own, because what goes wrong here ends the
# process; those that used to free memory twice run again under Guard
# Malloc, where that is found at once.
#
# test/write_reentrancy_test.rb has the same for the methods of a value
# and for the `write` of an IO in an append that holds the GVL.
class WriteContinuationTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # What every frame that a continuation brings back fails with.
  REENTERED = "RuntimeError: writer re-entered through a continuation after the call into Ruby it was captured in had " \
              "returned"
  # What a writer has failed with that was left in the middle of a batch
  # of buffers, and in the middle of a write to its IO.
  LEFT_BATCH = "Parket::ClosedError: writer failed: RuntimeError: a continuation left an append of buffers unfinished"
  LEFT_WRITE = "Parket::ClosedError: writer failed: RuntimeError: a continuation left a write to the IO unfinished"

  GUARD_MALLOC = "/usr/lib/libgmalloc.dylib"

  # Runs +script+ with +arguments+ and returns the lines it printed. With
  # +guarded+, under an allocator that ends the process where it reads or
  # frees memory that was freed.
  def continued(script, *arguments, guarded: false, seconds: 180)
    skip "no Guard Malloc on this platform" if guarded && !File.exist?(GUARD_MALLOC)

    env = guarded ? { "DYLD_INSERT_LIBRARIES" => GUARD_MALLOC } : {}
    output, status = run_ruby_within(seconds, script, @dir, *arguments, env:)

    assert_predicate status, :success?, "#{arguments.inspect}: #{status.inspect} #{output}"
    output.lines(chomp: true).grep_v(/\AGuardMalloc/)
  end

  # For a test whose script sends itself signals from a process of its
  # own.
  def stormy
    skip "no fork on this platform" unless Process.respond_to?(:fork)
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")
  end

  # What the scripts share. State lives in globals, which a continuation
  # does not rewind; the locals of a frame that comes back are as they
  # were when it was captured.
  PRELUDE = <<~'RUBY'
    require "continuation"
    require "stringio"
    require "parket"

    DIR = ARGV[0]
    OUT = File.join(DIR, "out.parquet")
    PLAIN = File.join(DIR, "plain.parquet")
    $saved = nil
    $called = false
    $inside = false
    $raised = []

    # A Parket::Buffer of int64 that no reader made: a frozen String of
    # packed numbers.
    def packed(values, field = nil)
      Parket::Buffer.__send__(:new, field, :int64, values.pack("q<*").freeze, nil, 0, values.size)
    end

    # Whether the code that asks runs inside the method +name+ of a
    # writer, which is written in Rust: that is, at a place where the
    # extension let Ruby look at the interrupts of the thread.
    def within?(name)
      caller_locations.any? { |frame| frame.base_label == name }
    end

    # Sends this process a USR1 some thirty thousand times a second, from
    # a process of its own, until `calm` is called.
    def storm
      parent = Process.pid
      $storm = fork do
        loop do
          Process.kill("USR1", parent)
          sleep 0.00003
        end
      rescue Errno::ESRCH
        exit!(0)
      end
    end

    def calm
      return unless $storm

      Signal.trap("USR1", "IGNORE")
      Process.kill("KILL", $storm)
      Process.wait($storm)
      $storm = nil
    end

    # Gives up if a storm has not led to anything in two minutes.
    def patient
      $deadline ||= Process.clock_gettime(Process::CLOCK_MONOTONIC) + 120
      return if Process.clock_gettime(Process::CLOCK_MONOTONIC) < $deadline

      calm
      abort "no continuation was captured in two minutes of signals"
    end

    # Calls the continuation, once, with the heap collected first: what a
    # frame that comes back still points to is then gone if it was freed.
    def call_saved
      return if $called

      $called = true
      GC.start
      Array.new(2000) { |index| "filler #{index}" * 8 }
      $saved.call
    end

    def same_file?(one = OUT, other = PLAIN)
      File.binread(one) == File.binread(other)
    end
  RUBY

  # --- an append of buffers with the GVL released ------------------------

  # ARGV: a directory, where the continuation is called, and the threads
  # of the writer. A handler of a signal captures a continuation inside
  # an append of buffers that is made with the GVL released, before any
  # row of the batch is in: where the thread, asked to let go of the GVL,
  # is given an interrupt to look at instead. It is called
  #
  #   "same"    from a handler that runs later in the same append, when
  #             rows of the batch are in;
  #   "after"   when the append has returned, with the writer open;
  #   "closed"  when the file is closed.
  #
  # "same" appends one batch of 200,000 rows, to a new writer each time
  # until both handlers have run in one append. The others append batches
  # of 512 rows, the fewest that go this way, until one is captured in.
  STORMED = PRELUDE + <<~'RUBY'
    where = ARGV[1]
    threads = Integer(ARGV[2])
    $before = 0
    $appends = 0
    $rows = nil
    Parket.__send__(:_write_tuning, unheld_bytes: 0, handoff_rows: 4096, small_bytes: 0)

    if where == "same"
      batch = [packed(Array.new(200_000) { |index| index })]
      Signal.trap("USR1") do
        if $inside && within?("append_batch")
          rows = $writer.num_rows
          if $saved.nil? && rows == $before
            callcc { |continuation| $saved = continuation }
          elsif $saved && !$called && rows > $before
            $called = true
            $rows = rows
            $saved.call
          end
        end
      end
      storm
      loop do
        patient
        $writer = Parket.write(OUT, schema: { a: "int64 not null" }, threads:, row_group_rows: 50_000)
        $inside = true
        begin
          $writer.append_batch(batch)
        rescue RuntimeError => error
          $raised << "#{error.class}: #{error.message}"
        end
        $inside = false
        break if $called

        # The first handler of this append ran too late to capture.
        $saved = nil
        $writer.abort
      end
      calm
      closed = begin
        $writer.close
        "closed"
      rescue Parket::Error => error
        "#{error.class}: #{error.message}"
      end
      puts $raised, "no row since: #{$writer.num_rows == $rows}", closed, $writer.inspect[/\((\w+)\)/, 1],
           "beside it: #{Dir.children(DIR).inspect}"
      exit
    end

    ROWS = 512
    BATCH = ->(number) { Array.new(2) { packed(Array.new(ROWS) { |index| number * ROWS + index }) } }
    schema = { a: "int64 not null", b: "int64 not null" }
    $writer = Parket.write(OUT, schema:, threads:)
    Signal.trap("USR1") do
      if $inside && $saved.nil? && within?("append_batch") && $writer.num_rows == $before
        callcc { |continuation| $saved = continuation }
      end
    end
    storm
    until $saved
      patient
      batch = BATCH.call($appends)
      $before = $writer.num_rows
      $inside = true
      begin
        $writer.append_batch(batch)
      rescue RuntimeError => error
        $raised << "#{error.class}: #{error.message}"
      end
      $inside = false
      $appends += 1 unless $called
    end
    calm
    $writer.close if where == "closed" && !$writer.closed?
    $rows ||= $writer.num_rows
    call_saved
    after = $writer.num_rows
    $writer.close unless $writer.closed?
    Parket.write(PLAIN, schema:, threads:) { |writer| $appends.times { |number| writer.append_batch(BATCH.call(number)) } }
    puts $raised, "every row once: #{[$rows, after].uniq == [$appends * ROWS]}", "the file of an undisturbed write: #{same_file?}"
  RUBY

  # The frame that comes back has the whole batch still to append, by
  # what it knows; the writer knows that the batch is under way without
  # it. One batch cannot be appended by two frames, and what the one that
  # was left has done cannot be told from here: the file is given up.
  def test_a_continuation_from_before_the_rows_of_a_batch_called_in_the_same_append_fails_the_writer
    stormy

    [0, 2].each do |threads|
      assert_equal [REENTERED, "no row since: true", LEFT_BATCH, "failed", "beside it: []"], continued(STORMED, "same", threads),
                   "#{threads} threads"
    end
  end

  # Once the append has returned, the frame is one of a call that is
  # over: it appends nothing, and the writer goes on as if it had never
  # come back.
  def test_a_continuation_from_before_the_rows_of_a_batch_called_after_the_append_changes_nothing
    stormy

    untouched = [REENTERED, "every row once: true", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(STORMED, "after", 0)
    assert_equal untouched, continued(STORMED, "after", 2)
    assert_equal untouched, continued(STORMED, "closed", 0)
  end

  # The frame used to read where the bytes of the batch were from a
  # vector of its own, which it had freed when it first returned, and
  # free it again.
  def test_a_continuation_from_before_the_rows_of_a_batch_reads_nothing_that_was_freed
    stormy

    untouched = [REENTERED, "every row once: true", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(STORMED, "after", 0, guarded: true)
    assert_equal untouched, continued(STORMED, "closed", 0, guarded: true)
  end

  # ARGV: a directory, what the continuation is captured in, and where it
  # is called. One batch of 200,000 rows is appended with the GVL
  # released, to a writer that has an encoder thread and a row group
  # every 4,096 rows. The thread that appends comes back for every write
  # that is due and whenever Ruby has something for it, and the
  # continuation is captured there:
  #
  #   "write"  in the second `write` of the IO;
  #   "signal" in a handler of a signal, which Ruby runs when the thread
  #            has the GVL back: the file is held up, so that the thread
  #            waits for room with the GVL released when the signal comes.
  #
  # It is called in "same", a later `write` of the same append; "after",
  # when the append has returned; or "closed", when the file is closed.
  RETURNED = PRELUDE + <<~'RUBY'
    what, where = ARGV[1], ARGV[2]
    N = 200_000
    $writes = 0
    $capture = what == "write"
    $call_at = where == "same" ? 5 : nil

    class Sink
      attr_reader :bytes

      def initialize = @bytes = +"".b

      # Takes the bytes first: what follows may run twice.
      def write(bytes)
        $writes += 1
        @bytes << bytes
        callcc { |continuation| $saved = continuation } if $capture && $writes == 2 && $saved.nil?
        if $call_at == $writes && !$called
          $called = true
          $rows = $writer.num_rows
          $saved.call
        end
        bytes.bytesize
      end
    end

    batch = [packed(Array.new(N) { |index| index }), packed(Array.new(N) { |index| index % 1000 })]
    schema = { a: "int64 not null", b: "int64 not null" }
    Parket.__send__(:_write_tuning, unheld_bytes: 0, handoff_rows: 4096, small_bytes: 0, drain_bytes: 1, spill_bytes: 4096,
                                    queue_bytes: 1, sink_delay: what == "signal" ? 2 : 0, inline_close: false)
    sink = Sink.new
    $writer = Parket.write(what == "write" ? sink : OUT, schema:, threads: 1, row_group_rows: 4096)
    if what == "signal"
      Signal.trap("USR1") do
        callcc { |continuation| $saved = continuation } if $inside && $saved.nil? && within?("append_batch")
      end
      $sender = Thread.new do
        sleep 0.001 until $inside
        until $saved
          Process.kill("USR1", Process.pid)
          sleep 0.002
        end
      end
    end
    begin
      $inside = true
      $writer.append_batch(batch)
      $inside = false
    rescue RuntimeError => error
      $raised << "#{error.class}: #{error.message}"
    end
    $inside = false
    $sender&.join
    Signal.trap("USR1", "IGNORE")
    if where == "same"
      closed = begin
        $writer.close
        "closed"
      rescue Parket::Error => error
        "#{error.class}: #{error.message}"
      end
      file = begin
        Parket.open(StringIO.new(sink.bytes)) { "a file" }
      rescue Parket::FormatError
        "no file in #{sink.bytes.bytesize.positive? ? "some" : "no"} bytes"
      end
      puts $raised, "no row since: #{$writer.num_rows == $rows}", closed, file
      exit
    end
    $writer.close if where == "closed" && !$writer.closed?
    $rows ||= $writer.num_rows
    call_saved
    after = $writer.num_rows
    $writer.close unless $writer.closed?
    $capture = false
    Parket.__send__(:_write_tuning, sink_delay: 0)
    plain = Sink.new
    Parket.write(what == "write" ? plain : PLAIN, schema:, threads: 1, row_group_rows: 4096) { |writer| writer.append_batch(batch) }
    same = what == "write" ? sink.bytes == plain.bytes : same_file?
    puts $raised, "every row once: #{[$rows, after].uniq == [N]}", "the file of an undisturbed write: #{same}"
  RUBY

  # A `write` that returns a second time into an append that has gone on
  # to later writes: as for an append that holds the GVL, the file is
  # lost, for nobody knows what the IO has of it.
  def test_a_continuation_out_of_a_write_of_a_released_append_into_a_later_write_fails_the_writer
    assert_equal [REENTERED, "no row since: true", LEFT_WRITE, "no file in some bytes"], continued(RETURNED, "write", "same")
  end

  def test_a_continuation_out_of_a_write_of_a_released_append_called_later_changes_nothing
    untouched = [REENTERED, "every row once: true", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(RETURNED, "write", "after")
    assert_equal untouched, continued(RETURNED, "write", "closed")
  end

  # Where the thread comes back to with the GVL, to look at what Ruby has
  # for it and to write what is due.
  def test_a_continuation_out_of_a_signal_handler_of_a_released_append_called_later_changes_nothing
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    untouched = [REENTERED, "every row once: true", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(RETURNED, "signal", "after")
    assert_equal untouched, continued(RETURNED, "signal", "closed")
  end

  # Both used to free the vector of the batch a second time.
  def test_a_continuation_out_of_a_released_append_frees_nothing_twice
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    untouched = [REENTERED, "every row once: true", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(RETURNED, "write", "closed", guarded: true, seconds: 600)
    assert_equal untouched, continued(RETURNED, "signal", "closed", guarded: true, seconds: 600)
  end

  # --- the field of a buffer ---------------------------------------------

  # ARGV: a directory, where the continuation is called, and "held" or
  # "released" for how the batch is appended. A buffer says which column
  # of a file it is of by a field, and the writer asks the field for its
  # text: `to_s`, which is Ruby code here. Three batches of two columns
  # go to a writer; the fields of the second are these, and the `to_s` of
  # its first column captures a continuation. It is called in "same",
  # the `to_s` of its second column; "after", when the append has
  # returned; or "closed", when the file is closed, which the third batch
  # is then not appended to.
  FIELD = PRELUDE + <<~'RUBY'
    where, how = ARGV[1], ARGV[2]
    ROWS = 1000
    $asked = 0
    $call_at = where == "same" ? 2 : nil

    class Field
      def to_s
        $asked += 1
        callcc { |continuation| $saved = continuation } if $asked == 1 && $saved.nil?
        if $call_at == $asked && !$called
          $called = true
          $saved.call
        end
        "int64"
      end
    end

    BATCH = ->(number, field) { Array.new(2) { packed(Array.new(ROWS) { |index| number * ROWS + index }, field) } }
    schema = { a: "int64 not null", b: "int64 not null" }
    Parket.__send__(:_write_tuning, unheld_bytes: 0, small_bytes: 0) if how == "released"
    $writer = Parket.write(OUT, schema:, threads: 0)
    $writer.append_batch(BATCH.call(0, nil))
    begin
      $writer.append_batch(BATCH.call(1, Field.new))
    rescue RuntimeError => error
      $raised << "#{error.class}: #{error.message}"
    end
    $writer.close if where == "closed" && !$writer.closed?
    $rows ||= $writer.num_rows
    call_saved unless where == "same"
    after = $writer.num_rows
    $writer.append_batch(BATCH.call(2, nil)) unless $writer.closed?
    $writer.close unless $writer.closed?
    # What an undisturbed write has: the second batch, unless the
    # continuation was called in the middle of it, which ends it with
    # none of its rows in.
    numbers = { "same" => [0, 2], "after" => [0, 1, 2], "closed" => [0, 1] }.fetch(where)
    Parket.write(PLAIN, schema:, threads: 0) { |writer| numbers.each { |number| writer.append_batch(BATCH.call(number, nil)) } }
    puts $raised, "rows: #{[$rows, after].inspect}", "the file of an undisturbed write: #{same_file?}"
  RUBY

  # A `to_s` that returns a second time while the fields of the batch are
  # still asked ends the append, before a row of it is in.
  def test_a_continuation_out_of_the_field_of_a_buffer_called_in_the_same_append_ends_it
    %w[held released].each do |how|
      assert_equal [REENTERED, "rows: [1000, 1000]", "the file of an undisturbed write: true"], continued(FIELD, "same", how), how
    end
  end

  # After the append it used to append the batch a second time.
  def test_a_continuation_out_of_the_field_of_a_buffer_called_later_changes_nothing
    %w[held released].each do |how|
      untouched = [REENTERED, "rows: [2000, 2000]", "the file of an undisturbed write: true"]

      assert_equal untouched, continued(FIELD, "after", how), how
      assert_equal untouched, continued(FIELD, "closed", how), how
    end
  end

  # And free what it had found out about the columns a second time.
  def test_a_continuation_out_of_the_field_of_a_buffer_frees_nothing_twice
    untouched = [REENTERED, "rows: [2000, 2000]", "the file of an undisturbed write: true"]

    assert_equal untouched, continued(FIELD, "after", "held", guarded: true)
    assert_equal untouched, continued(FIELD, "closed", "released", guarded: true)
  end

  # --- the keys of a Hash, and a number that is refused -------------------

  # ARGV: a directory, and the call into Ruby that a continuation is
  # captured in:
  #
  #   "batch"    the comparison of the keys of a batch that is a Hash;
  #   "keys"     the comparison of the keys of a row that is a Hash, when
  #              the row is refused for its keys and the writer looks for
  #              what is wrong with them;
  #   "numeral"  the `to_s` of a BigDecimal that is refused, which is
  #              asked again for the message.
  #
  # A Hash compares keys by `eql?`, which is Ruby code for a String of a
  # subclass once someone has redefined it; see test/write_reentrancy_test.rb.
  # The append is made once to count the calls it makes, and once more
  # with a continuation captured in the last of them, or in the first for
  # "batch". The continuation is called when the append has returned.
  ASKED = PRELUDE + <<~'RUBY'
    require "bigdecimal"

    what = ARGV[1]
    $asked = 0
    $capture_at = nil

    def asked
      $asked += 1
      callcc { |continuation| $saved = continuation } if $asked == $capture_at && $saved.nil?
    end

    class String
      alias_method :plain_eql?, :eql?
      alias_method :plain_equal?, :==

      def ==(other) = plain_equal?(other)

      # Counted where the two are the same text, as in the other test.
      def eql?(other)
        asked if $inside && plain_eql?(other)
        plain_eql?(other)
      end
    end

    class BigDecimal
      alias_method :plain_to_s, :to_s

      def to_s(*arguments)
        asked if $inside
        plain_to_s(*arguments)
      end
    end

    Name = Class.new(String)
    schema, good, append = {
      "batch" => [{ id: "int64 not null", name: :string }, [[1, "one"]],
                  ->(writer) { writer.append_batch({ Name.new("id") => [2, 3], Name.new("name") => %w[two three] }) }],
      "keys" => [{ id: "int64 not null", name: :string }, [[1, "one"]],
                 ->(writer) { writer.append_rows([{ Name.new("id") => 2, :id => 3, Name.new("name") => "two" }]) }],
      "numeral" => [{ id: "int64 not null", d: "decimal(5, 2)" }, [[1, BigDecimal("1.5")]],
                    ->(writer) { writer.append_rows([[2, BigDecimal("2.5")], [3, BigDecimal("12345.678")]]) }]
    }.fetch(what)
    attempt = lambda do |writer|
      $inside = true
      append.call(writer)
    rescue ArgumentError, TypeError, RangeError, RuntimeError => error
      $raised << "#{error.class}: #{error.message}"
    ensure
      $inside = false
    end

    # Once to count.
    Parket.write(File.join(DIR, "count.parquet"), schema:) { |writer| attempt.call(writer) }
    counted = $asked
    $raised.clear
    $asked = 0
    at = what == "batch" ? 1 : counted
    $capture_at = at
    $writer = Parket.write(OUT, schema:)
    $writer.append_rows(good)
    attempt.call($writer)
    $rows = [$writer.num_rows]
    call_saved
    $rows << $writer.num_rows
    $writer.append_rows(good)
    $writer.close
    $capture_at = nil
    Parket.write(PLAIN, schema:) do |writer|
      writer.append_rows(good)
      attempt.call(writer)
      writer.append_rows(good)
    end
    puts $raised.uniq, "captured in call #{at} of #{counted}", "rows: #{$rows.inspect}",
         "the file of an undisturbed write: #{same_file?}"
  RUBY

  # The frame used to go on, to look at a writer that was no longer its
  # to read: at the columns the batch has, and at what is wrong with the
  # keys of the row.
  def test_a_continuation_out_of_a_comparison_of_the_keys_of_a_batch_changes_nothing
    assert_equal [REENTERED, "captured in call 1 of 2", "rows: [3, 3]", "the file of an undisturbed write: true"],
                 continued(ASKED, "batch")
  end

  # The last comparison of the three is the one the writer makes to say
  # which key it is: the two before read the row.
  def test_a_continuation_out_of_the_look_for_what_is_wrong_with_the_keys_of_a_row_changes_nothing
    assert_equal ['ArgumentError: row 1: column "id" twice, as a String and as a Symbol', REENTERED, "captured in call 3 of 3",
                  "rows: [1, 1]", "the file of an undisturbed write: true"], continued(ASKED, "keys")
  end

  # The row before the number that is refused is in the file. The last
  # `to_s` is the one for the message; how many it takes to read the two
  # numbers before that depends on the bigdecimal that is installed.
  def test_a_continuation_out_of_a_number_that_is_asked_for_its_text_again_changes_nothing
    lines = continued(ASKED, "numeral")

    assert_match(/\Acaptured in call (\d+) of \1\z/, lines.delete_at(2))
    assert_equal ['RangeError: row 2, column "d" (decimal(5, 2)): 12345.678 is out of range for decimal(5, 2)', REENTERED,
                  "rows: [2, 2]", "the file of an undisturbed write: true"], lines
  end

  # --- the making of an exception ----------------------------------------

  # ARGV: a directory, and the error a writer raises while signals come:
  #
  #   "row"    a value that its column refuses: a TypeError that says
  #            which row and which column;
  #   "uuid", "fixed", "time"
  #            the same for a String that is no UUID, a String of other
  #            bytes than a fixed_binary column has, and a time of day
  #            that is no whole number of its unit: RangeErrors, whose
  #            messages are made of more than the class of the value;
  #   "plain"  a batch of the wrong width: an ArgumentError;
  #   "closed" an append to a writer that is closed: a ClosedError;
  #   "system" a file that may not grow: an Errno::EFBIG, from a writer
  #            that fails with it, a new one each time.
  #
  # An exception is made by calling `new`, and Ruby looks at the
  # interrupts of the thread when that returns: a handler of a signal
  # captures a continuation there, and it is called when the method of
  # the writer has raised. What comes back is the frame that had the
  # message in hand, and it raises again: the same error, or, where it
  # has the writer to look at, that it came back.
  RAISED = PRELUDE + <<~'RUBY'
    what = ARGV[1]
    $tries = 0
    sized = %w[uuid fixed time].include?(what)
    schema = sized ? { a: "int64 not null", u: :uuid, f: "fixed_binary(3)", t: "time(ms)" } : { a: "int64 not null", b: :string }
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    one, two = sized ? [[1, uuid, "abc", 0], [2, nil, nil, 1_000_000]] : [[1, "one"], [2, "two"]]
    long = "a value that is no number, and long enough to be a String of its own on the heap"
    append = {
      "row" => ->(writer) { writer << [long, "x"] },
      "uuid" => ->(writer) { writer << [3, uuid.encode("UTF-16LE"), "abc", 0] },
      "fixed" => ->(writer) { writer << [3, uuid, long, 0] },
      "time" => ->(writer) { writer << [3, uuid, "abc", 1_000_001] },
      "plain" => ->(writer) { writer.append_batch([[1, 2, 3]]) },
      "closed" => ->(writer) { writer << [3, "three"] },
      "system" => ->(writer) { 10.times { writer.append_rows(MANY) } }
    }.fetch(what)
    name = what == "plain" ? "append_batch" : (what == "system" ? "append_rows" : "<<")
    if what == "system"
      MANY = Array.new(20_000) { |index| [index, "name-#{index}-#{index.hash}"] }
      Signal.trap("XFSZ", "IGNORE")
      Process.setrlimit(Process::RLIMIT_FSIZE, 64 * 1024)
    end
    Signal.trap("USR1") do
      callcc { |continuation| $saved = continuation } if $inside && $saved.nil? && within?(name) && within?("initialize")
    end
    open = lambda do
      $writer&.abort
      options = what == "system" ? { compression: :uncompressed, threads: 0 } : {}
      $writer = Parket.write(OUT, schema:, **options)
      next if what == "system"

      $writer << one
      $writer.close if what == "closed"
    end
    open.call
    storm
    until $saved
      patient
      open.call if what == "system" && $tries.positive?
      $tries += 1
      $inside = true
      begin
        append.call($writer)
      rescue StandardError => error
        $raised << "#{error.class}: #{error.message}"
      end
      $inside = false
    end
    calm
    $rows = [$writer.num_rows]
    call_saved
    $rows << $writer.num_rows
    if what == "system"
      puts $raised.uniq, "no row since: #{$rows.uniq.size == 1}", $writer.inspect[/\((\w+)\)/, 1], "beside it: #{Dir.children(DIR).inspect}"
      exit
    end
    unless $writer.closed?
      $writer << two
      $writer.close
    end
    Parket.write(PLAIN, schema:) do |writer|
      writer << one
      writer << two unless what == "closed"
    end
    puts $raised.uniq, "rows: #{$rows.inspect}", "the file of an undisturbed write: #{same_file?}"
  RUBY

  RAISES = {
    "row" => 'TypeError: row 1, column "a" (int64 not null): expected an Integer, got String',
    "uuid" => 'RangeError: row 1, column "u" (uuid): a String in UTF-16LE that is not ASCII text; a uuid column takes the ' \
              "36 characters of a UUID, 32 hexadecimal digits in groups of 8, 4, 4, 4 and 12, as in " \
              '"550e8400-e29b-41d4-a716-446655440000"',
    "fixed" => 'RangeError: row 1, column "f" (fixed_binary(3)): a String of 80 bytes, and every value of fixed_binary(3) ' \
               "has 3",
    "time" => 'RangeError: row 1, column "t" (time(ms)): 1000001 ns is not a whole number of milliseconds: time(ms) ' \
              "keeps multiples of 1000000 nanoseconds",
    "plain" => "ArgumentError: 1 columns for a schema of 2",
    "closed" => "Parket::ClosedError: writer is closed"
  }.freeze

  def raised_twice(guarded: false)
    RAISES.each do |what, raised|
      assert_equal [raised, "rows: [1, 1]", "the file of an undisturbed write: true"], continued(RAISED, what, guarded:), what
    end
  end

  # The message of the error used to be freed once for each time the
  # frame that had it returned.
  def test_a_continuation_out_of_the_making_of_an_exception_raises_it_again_and_changes_nothing
    stormy

    raised_twice
  end

  def test_a_continuation_out_of_the_making_of_an_exception_frees_nothing_twice
    stormy

    raised_twice(guarded: true)
  end

  # The error a writer fails with is made while the writer is still to be
  # told that it failed: the frame that comes back finds that done.
  def test_a_continuation_out_of_the_making_of_a_system_error_changes_nothing
    stormy
    skip "no limit on the size of a file on this platform" unless Process.const_defined?(:RLIMIT_FSIZE)

    [false, true].each do |guarded|
      next if guarded && !File.exist?(GUARD_MALLOC)

      assert_equal ["Errno::EFBIG: File too large - #{File.join(@dir, "out.parquet")}", REENTERED, "no row since: true", "failed",
                    "beside it: []"], continued(RAISED, "system", guarded:), "guarded: #{guarded}"
    end
  end

  # --- what is given to Parket.write and to Parket::Buffer.for ------------

  # ARGV: a directory, and where a continuation is captured:
  #
  #   "dictionary"  in the `each` of the Hash that is the `dictionary`
  #                 option, while Parket.write reads its options;
  #   "metadata"    in the `map` of the Hash that is the `metadata`
  #                 option;
  #   "type"        in the `eql?` of the String that names the element
  #                 type of Parket::Buffer.for, a String of a subclass,
  #                 by which it is looked up among the types.
  #
  # An option is read by Ruby code, before the extension is called, and
  # a buffer is made by Ruby code: no frame of the extension is among
  # those a continuation captures there. Calling it after the file is
  # written and closed reads the options once more, and opens another
  # writer for the same path, or makes another buffer: the first file is
  # there and whole until the second replaces it, and nothing of the
  # first writer is touched.
  GIVEN = PRELUDE + <<~'RUBY'
    what = ARGV[1]
    $returns = 0
    $files = []

    class Asked < Hash
      # Once its pairs were read: a frame that comes back into the
      # middle of them has read the first ones already, and is refused
      # for a column that is there twice.
      def each(&)
        super
        callcc { |continuation| $saved = continuation } if $saved.nil? && ARGV[1] == "dictionary"
        self
      end

      def map(&)
        callcc { |continuation| $saved = continuation } if $saved.nil? && ARGV[1] == "metadata"
        super
      end
    end

    class Named < String
      def eql?(other)
        callcc { |continuation| $saved = continuation } if $saved.nil?
        super
      end
    end

    schema = { id: "int64 not null", name: :string }
    rows = Array.new(100) { |index| [index, "name-#{index % 5}"] }
    numbers = rows.map(&:first).pack("q<*")
    options = { dictionary: { "id" => true }, metadata: { "k" => "v" } }
    Parket.write(PLAIN, schema:, **options) { |writer| writer.append_rows(rows) }

    if what == "type"
      made = Parket::Buffer.for(Named.new("int64"), numbers)
      $returns += 1
      ($made ||= []) << made
      if $returns == 1
        Parket.write(OUT, schema:, **options) { |writer| writer.append_batch([made, rows.map(&:last)]) }
        $files << same_file?
        call_saved
      end
      puts "returns: #{$returns}", "another buffer: #{!$made[0].equal?($made[1])}",
           "the same numbers: #{$made.map(&:to_a).uniq.size == 1}", "frozen: #{$made.all?(&:frozen?)}",
           "the file of an undisturbed write: #{$files.inspect} #{same_file?}"
      exit
    end

    writer = Parket.write(OUT, schema:, **options.merge(what.to_sym => Asked[options.fetch(what.to_sym)]))
    $returns += 1
    ($writers ||= []) << writer
    writer.append_rows(rows)
    writer.close
    $files << same_file?
    call_saved
    puts "returns: #{$returns}", "another writer: #{!$writers[0].equal?($writers[1])}",
         "closed: #{$writers.map(&:closed?).inspect}", "rows: #{$writers.map(&:num_rows).inspect}",
         "the file of an undisturbed write: #{$files.inspect}", "beside it: #{(Dir.children(DIR) - %w[out.parquet plain.parquet]).inspect}"
  RUBY

  def test_a_continuation_out_of_the_options_of_a_writer_opens_another_writer
    %w[dictionary metadata].each do |option|
      assert_equal ["returns: 2", "another writer: true", "closed: [true, true]", "rows: [100, 100]",
                    "the file of an undisturbed write: [true, true]", "beside it: []"], continued(GIVEN, option), option
    end
  end

  def test_a_continuation_out_of_buffer_for_makes_another_buffer
    [false, true].each do |guarded|
      next if guarded && !File.exist?(GUARD_MALLOC)

      assert_equal ["returns: 2", "another buffer: true", "the same numbers: true", "frozen: true",
                    "the file of an undisturbed write: [true] true"], continued(GIVEN, "type", guarded:), "guarded: #{guarded}"
    end
  end

  # ARGV: a directory. magnus finds the class of a wrapped type by name
  # the first time it wraps one, with a call of `Object.const_get`, which
  # is Ruby code like any other method, from the frame that holds the
  # value it is about to wrap. For a writer that was the first
  # Parket.write of a process: a continuation captured in that call
  # wrapped the same writer a second time when it was called, in a second
  # object, and the process ended over it. The class is looked up when
  # the extension is loaded now, as the reader's is, and nothing is asked
  # when a file is written.
  FIRST = <<~'RUBY'
    require "continuation"
    require "parket"

    $asked = 0
    Object.singleton_class.prepend(Module.new do
      def const_get(*arguments)
        if arguments.first.to_s.start_with?("Parket::")
          $asked += 1
          callcc { |continuation| $saved = continuation } if $saved.nil?
        end
        super
      end
    end)
    $writers ||= []
    $writers << Parket.write(File.join(ARGV[0], "first-#{$writers.size}.parquet"), schema: { id: "int64 not null", name: :string })
    $writers.last << [1, "one"]
    if $saved && !$called
      $called = true
      $saved.call
    end
    files = $writers.map(&:close)
    $writers.clear
    GC.start
    puts "asked for a class #{$asked} times", "#{files.size} file of #{files.sum(&:num_rows)} row",
         "read back: #{Parket.open(files[0].path) { |f| f.each_row(as: :array).to_a }.inspect}"
  RUBY

  def test_the_first_writer_of_a_process_is_wrapped_without_a_call_into_ruby
    [false, true].each do |guarded|
      next if guarded && !File.exist?(GUARD_MALLOC)

      assert_equal ["asked for a class 0 times", "1 file of 1 row", "read back: [[1, \"one\"]]"], continued(FIRST, guarded:),
                   "guarded: #{guarded}"
    end
  end
end
