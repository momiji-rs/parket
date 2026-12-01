# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# A writer that fails, that is forgotten, or whose process is killed: what
# is raised and how often, what the writer says afterwards, and what is
# left at each kind of destination, which is never a file that a reader
# takes. And what a writer leaves open: nothing.
class WriteFailureTest < Minitest::Test
  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(10) { |index| [index, "name-#{index}"] }.freeze
  MANY = Array.new(3000) { |index| [index, "name-#{index}-#{index * 7919 % 1009}"] }.freeze

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def with_tuning(**settings)
    previous = Parket.__send__(:_write_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_write_tuning, **previous) if previous
  end

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  # Everything in the directory of the destination, hidden files too.
  def files
    Dir.children(@dir).sort
  end

  # The name of a file being written: its destination with a dot before
  # it, and the process, a counter and ".tmp" after it.
  STAGE = /\A\.out\.parquet\.(\d+)\.\d+\.tmp\z/

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # Collects until the block is true, for ten seconds at most.
  def collect_until
    deadline = now + 10
    until yield || now > deadline
      GC.start
      sleep 0.001
    end
  end

  # What is in +bytes+ is no Parquet file to a reader.
  def assert_no_file(bytes, message = nil)
    assert_raises(Parket::FormatError, message) { Parket.open(StringIO.new(bytes)) { nil } }
  end

  # An IO with room for +room+ bytes, as a device has: a write that
  # would go past it takes what there is room for and says how much, and
  # one that finds no room raises Errno::ENOSPC.
  class Small
    attr_reader :bytes, :calls

    def initialize(room)
      @room = room
      @bytes = +"".b
      @calls = 0
    end

    def write(bytes)
      @calls += 1
      room = @room - @bytes.bytesize
      raise Errno::ENOSPC if room.zero?

      taken = bytes.byteslice(0, room)
      @bytes << taken
      taken.bytesize
    end
  end

  # --- a writer nobody closed ------------------------------------------

  # The GC gives the file of a forgotten writer up: it removes what was
  # written, and never completes it.
  def test_a_writer_that_is_collected_leaves_nothing
    Thread.new do
      20.times do
        writer = Parket.write(@out, schema: SCHEMA)
        writer.append_rows(ROWS)
      end
    end.join

    assert_operator files.grep(STAGE).size, :>, 0
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
    GC.start while files.any? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

    assert_empty files
  end

  def test_a_process_that_exits_with_an_open_writer_leaves_nothing
    script = <<~'RUBY'
      require "parket"
      writer = Parket.write(ARGV[0], schema: { id: :int64 }, row_group_rows: 100)
      writer.append_rows(Array.new(1000) { |index| [index] })
      puts Dir.children(File.dirname(ARGV[0])).size
    RUBY
    output, status = run_ruby(script, @out)

    assert_predicate status, :success?, output
    assert_equal "1\n", output
    assert_empty files
  end

  # --- a writer that fails ---------------------------------------------

  # A file that may not grow past a limit: the error is raised once, as
  # what it is, and after that the writer says what happened to it.
  # ARGV: the file, the threads, and "path" or "file" for what the writer
  # is given.
  TOO_LARGE = <<~'RUBY'
    require "parket"
    out = ARGV[0]
    Signal.trap("XFSZ", "IGNORE")
    Process.setrlimit(Process::RLIMIT_FSIZE, 64 * 1024)
    rows = Array.new(20_000) { |index| [index, "name-#{index}-#{index.hash}"] }
    held = File.open(out, "w") if ARGV[2] == "file"
    writer = Parket.write(held || out, schema: { id: "int64 not null", name: :string }, compression: :uncompressed,
                                       threads: Integer(ARGV[1]))
    raised = []
    begin
      10.times { writer.append_rows(rows) }
      writer.close
      puts "no error"
    rescue SystemCallError => error
      puts error.class, error.message
    end
    puts writer.closed?, writer.num_rows.positive?, writer.inspect.end_with?("(failed)>")
    [-> { writer << [1, "a"] }, -> { writer.append_rows(rows) }, -> { writer.append_batch([[1], ["a"]]) },
     -> { writer.close }].each do |call|
      call.call
      puts "no error"
    rescue Parket::ClosedError => error
      puts error.message
    end
    p writer.abort
    puts Dir.children(File.dirname(out)).inspect, Parket.__send__(:_live_workers)
    if held
      puts held.closed?, File.size(out) <= 64 * 1024, File.size(out).positive?
      begin
        Parket.open(out) { puts "a file" }
      rescue Parket::FormatError
        puts "no file"
      end
    end
  RUBY

  def test_a_write_that_fails_is_raised_once_and_leaves_nothing
    # Whoever writes the row group that does not fit, the thread that
    # appends or an encoder thread, the error is the one of the file,
    # raised by the append or the close that comes next.
    [0, 1, 4].each do |threads|
      output, status = run_ruby(TOO_LARGE, @out, threads, "path")

      assert_predicate status, :success?, output
      failed = "writer failed: Errno::EFBIG: File too large (os error 27)"
      assert_equal ["Errno::EFBIG", "File too large - #{@out}", "true", "true", "true", failed, failed, failed, failed, "nil",
                    "[]", "0"], output.lines(chomp: true), "#{threads} threads"
    end
  end

  # The same for a File: what was written before the limit stays in it,
  # and is no file a reader takes.
  def test_a_write_to_a_file_that_fails_leaves_no_parquet_file
    [0, 1, 4].each do |threads|
      output, status = run_ruby(TOO_LARGE, @out, threads, "file")

      assert_predicate status, :success?, output
      failed = "writer failed: Errno::EFBIG: File too large (os error 27)"
      assert_equal ["Errno::EFBIG", "File too large", "true", "true", "true", failed, failed, failed, failed, "nil",
                    '["out.parquet"]', "0", "false", "true", "true", "no file"], output.lines(chomp: true),
                   "#{threads} threads"
    end
  end

  def test_the_block_form_of_a_write_that_fails
    script = <<~'RUBY'
      require "parket"
      Signal.trap("XFSZ", "IGNORE")
      Process.setrlimit(Process::RLIMIT_FSIZE, 64 * 1024)
      rows = Array.new(20_000) { |index| [index, "name-#{index}-#{index.hash}"] }
      begin
        Parket.write(ARGV[0], schema: { id: "int64 not null", name: :string }, row_group_rows: 1_000_000) do |w|
          w.append_rows(rows)
        end
        puts "no error"
      rescue SystemCallError => error
        puts error.class
      end
      puts Dir.children(File.dirname(ARGV[0])).inspect
    RUBY
    output, status = run_ruby(script, @out)

    assert_predicate status, :success?, output
    assert_equal %w[Errno::EFBIG []], output.lines(chomp: true)
  end

  def test_a_destination_that_became_a_directory
    writer = Parket.write(@out, schema: SCHEMA)
    writer.append_rows(ROWS)
    Dir.mkdir(@out)
    error = assert_raises(SystemCallError) { writer.close }

    assert_includes [Errno::EISDIR, Errno::ENOTEMPTY, Errno::EEXIST], error.class
    assert_predicate writer, :closed?
    assert_match(/\Awriter failed: Errno::E\w+: /, assert_raises(Parket::ClosedError) { writer.close }.message)
    assert_equal ["out.parquet"], files
    assert File.directory?(@out)
  end

  # --- an IO that fails ------------------------------------------------

  # An IO that runs out of room after some row groups. Whichever append
  # makes the write that does not fit raises what the IO raised, once;
  # after that the writer says what it failed with, and the IO is given
  # nothing more.
  def test_an_io_that_runs_out_of_room
    [0, 1, 4].each do |threads|
      with_tuning(handoff_rows: 100, inline_close: false) do
        idle = idle_extension_threads
        io = Small.new(40_000)
        writer = Parket.write(io, schema: SCHEMA, row_group_rows: 500, compression: :uncompressed, threads:)
        raised = []
        calls = MANY.each_slice(250).map { |rows| -> { writer.append_rows(rows) } } + [-> { writer.close }]
        calls.each do |call|
          call.call
        rescue SystemCallError, Parket::ClosedError => error
          raised << error
        end
        failed = "writer failed: Errno::ENOSPC: No space left on device"

        # Once, by the call that met it; every call after it says so.
        assert_instance_of Errno::ENOSPC, raised[0], threads
        assert_equal "No space left on device", raised[0].message
        assert_empty raised.drop(1).map { |error| [error.class, error.message] }.uniq - [[Parket::ClosedError, failed]], threads
        assert_predicate writer, :closed?
        assert_operator writer.num_rows, :>, 0
        assert_equal "#<Parket::Writer path=nil rows=#{writer.num_rows} (failed)>", writer.inspect
        [-> { writer << ROWS[0] }, -> { writer.append_rows(ROWS) }, -> { writer.append_batch([[1], ["a"]]) },
         -> { writer.close }].each do |call|
          assert_equal failed, assert_raises(Parket::ClosedError) { call.call }.message
        end
        assert_nil writer.abort
        taken = io.calls
        collect_until { Parket.__send__(:_live_workers) <= idle }

        assert_operator Parket.__send__(:_live_workers), :<=, idle
        # What there was room for arrived, and nothing after the write
        # that failed.
        assert_equal taken, io.calls
        assert_equal 40_000, io.bytes.bytesize
        assert io.bytes.start_with?("PAR1")
        assert_no_file io.bytes, threads
      end
    end
  end

  # The block form raises it once as well, and does not close.
  def test_the_block_form_of_a_write_to_an_io_that_fails
    io = Small.new(100)
    error = assert_raises(Errno::ENOSPC) { Parket.write(io, schema: SCHEMA) { |w| w.append_rows(MANY) } }

    assert_equal "No space left on device", error.message
    assert_equal [2, 100], [io.calls, io.bytes.bytesize]
    assert_no_file io.bytes
  end

  # --- a process that is killed ----------------------------------------

  # ARGV: the file, and "path" or "file". Writes row groups, says so, and
  # waits to be killed.
  KILLED = <<~'RUBY'
    require "parket"
    Parket.__send__(:_write_tuning, handoff_rows: 100)
    held = File.open(ARGV[0], "w") if ARGV[1] == "file"
    writer = Parket.write(held || ARGV[0], schema: { id: "int64 not null", name: :string }, row_group_rows: 500, threads: 0)
    writer.append_rows(Array.new(2000) { |index| [index, "name-#{index}"] })
    $stdout.puts "written"
    $stdout.flush
    sleep
  RUBY

  def killed(kind)
    child = start_ruby(KILLED, @out, kind)

    pid = child.pid

    assert_equal "written\n", child.gets
    Process.kill("KILL", pid)
    child.close

    assert_predicate Process.last_status, :signaled?
    pid
  end

  # A process that is killed has no chance to remove anything. What it
  # was writing is beside the destination under the name of its stage,
  # with its process number in it, and is no file a reader takes; at the
  # destination there is nothing, or what was there.
  def test_a_process_killed_in_the_middle_of_a_write_leaves_no_file
    Parket.write(@out, schema: SCHEMA) { |w| w << [0, "old"] }
    pid = killed("path")
    stages = files.grep(STAGE)

    assert_equal 1, stages.size
    assert_equal pid, stages[0][STAGE, 1].to_i
    assert_equal [stages[0], "out.parquet"], files
    assert_operator File.size(File.join(@dir, stages[0])), :>, 1000
    assert_raises(Parket::FormatError) { Parket.open(File.join(@dir, stages[0])) { nil } }
    assert_equal [[0, "old"]], read_rows
    assert_empty Dir.glob("*.parquet", base: @dir) - ["out.parquet"]
  end

  def test_a_process_killed_in_the_middle_of_a_write_to_a_file_leaves_no_parquet_file
    killed("file")

    assert_equal ["out.parquet"], files
    assert_operator File.size(@out), :>, 1000
    assert_raises(Parket::FormatError) { Parket.open(@out) { nil } }
  end

  # --- a writer nobody closed, of the other destinations ----------------

  # A File that a forgotten writer wrote to keeps what was written, and
  # gets no footer when the writer is collected.
  def test_a_writer_of_a_file_that_is_collected_writes_no_footer
    with_tuning(handoff_rows: 4, grid_rows: 1) do
      File.open(@out, "w") do |held|
        Thread.new do
          writer = Parket.write(held, schema: SCHEMA, row_group_rows: 4, threads: 0)
          writer.append_rows(ROWS)
        end.join
        size = File.size(@out)

        assert_operator size, :>, 100
        20.times { GC.start }

        assert_equal size, File.size(@out)
        assert_equal size, held.pos
      end
    end
    assert_raises(Parket::FormatError) { Parket.open(@out) { nil } }
  end

  # An IO is given nothing by the collector: no call of its `write` is
  # made for a writer that is being freed. And the writer holds its IO no
  # longer than it lives.
  def test_a_writer_of_an_io_that_is_collected_calls_nothing
    kept = Small.new(1 << 30)
    # A call of `write` for every row group: for every byte there is.
    with_tuning(handoff_rows: 4, grid_rows: 1, drain_bytes: 1) do
      Thread.new do
        writer = Parket.write(kept, schema: SCHEMA, row_group_rows: 4, threads: 0)
        writer.append_rows(ROWS)
        50.times do
          forgotten = Parket.write(Small.new(1 << 30), schema: SCHEMA, row_group_rows: 4)
          forgotten.append_rows(ROWS)
        end
      end.join
    end
    calls = kept.calls

    assert_equal 2, calls
    collect_until { ObjectSpace.each_object(Small).count <= 10 }

    assert_operator ObjectSpace.each_object(Small).count, :<=, 10, "the writers kept their IOs alive"
    assert_equal calls, kept.calls
    assert_no_file kept.bytes
  end

  # --- descriptors -----------------------------------------------------

  # Whatever becomes of a writer, it leaves no descriptor open: not its
  # stage, not its duplicate of a File, and none that an encoder thread
  # still held.
  def test_a_writer_leaves_no_descriptor_open
    destinations = {
      "path" => -> { @out },
      "file" => -> { File.open(File.join(@dir, "held.parquet"), "w") },
      "io" => -> { StringIO.new }
    }
    endings = {
      "close" => ->(writer) { writer.close },
      "abort" => ->(writer) { writer.abort },
      "a failed sync" => ->(writer) { assert_raises(Errno::EIO) { writer.close } },
      "the collector" => ->(_writer) {}
    }
    with_tuning(handoff_rows: 100, inline_close: false) do
      before = settled_descriptors
      GC.enable
      destinations.each do |kind, open|
        endings.each do |ending, finish|
          # An IO is not synced, and so has no sync to fail.
          next if kind == "io" && ending == "a failed sync"

          with_tuning(fault: ending == "a failed sync" ? 1 : 0) do
            Thread.new do
              destination = open.call
              writer = Parket.write(destination, schema: SCHEMA, row_group_rows: 500, threads: 3, fsync: kind != "io")
              writer.append_rows(MANY)
              finish.call(writer)
              destination.close if kind == "file"
            end.join
          end
          collect_until { Dir.children("/dev/fd").size <= before }

          assert_equal before, Dir.children("/dev/fd").size, "#{kind}, #{ending}"
          FileUtils.rm_f(Dir.children(@dir).map { |name| File.join(@dir, name) })
        end
      end
    end
  ensure
    GC.enable
  end

  # --- the encoder -----------------------------------------------------

  # A String that says it is valid UTF-8 and is not: its bytes were
  # changed where Ruby does not see it. The conversion believes what the
  # String says, and arrow-rs, which looks at every byte on an encoder
  # thread, refuses the column: the writer fails with what arrow-rs said.
  # ARGV: the file, the threads, and "path", "file" or "io".
  BROKEN_TEXT = <<~'RUBY'
    begin
      require "fiddle"
    rescue LoadError
      # From Ruby 4.0 fiddle is a bundled gem, which Bundler keeps from a
      # bundle that does not name it. It is installed with Ruby all the
      # same, and found by hand here: named in the Gemfile it would have
      # to be compiled for every Ruby that has it as a default gem.
      $LOAD_PATH.concat(Dir[File.join(Gem.default_dir, "{gems/fiddle-*/lib,extensions/*/*/fiddle-*}")])
      begin
        require "fiddle"
      rescue LoadError
        puts "no fiddle"
        exit
      end
    end
    require "stringio"
    require "parket"
    out, threads, kind = ARGV
    Parket.__send__(:_write_tuning, handoff_rows: 100, inline_close: false)
    # Escaped: this script is run with `ruby -e`, whose source encoding
    # is the locale's, and under LANG=C a literal é is a syntax error.
    text = +"h\u00E9llo"
    raise "not valid to begin with" unless text.valid_encoding?
    Fiddle::Pointer[text][1] = 0xFF
    raise "Ruby saw the change" unless text.valid_encoding?
    destination = { "path" => -> { out }, "file" => -> { File.open(out, "w") }, "io" => -> { StringIO.new } }.fetch(kind).call
    writer = Parket.write(destination, schema: { id: "int64 not null", name: :string }, row_group_rows: 200,
                                       threads: Integer(threads))
    rows = Array.new(1000) { |index| [index, index == 700 ? text : "name-#{index}"] }
    raised = []
    [-> { writer.append_rows(rows) }, -> { writer.close }, -> { writer << [1, "a"] }, -> { writer.close }].each do |call|
      call.call
    rescue Parket::Error => error
      raised << "#{error.class}: #{error.message}"
    end
    puts raised, writer.inspect[/\((\w+)\)/, 1], writer.abort.inspect
    sleep 0.001 while Parket.__send__(:_live_workers).positive?
    bytes = kind == "io" ? destination.string : (File.binread(out) if File.exist?(out))
    puts Dir.children(File.dirname(out)).inspect
    if bytes
      begin
        Parket.open(StringIO.new(bytes)) { puts "a file" }
      rescue Parket::FormatError
        puts "no file"
      end
    end
  RUBY

  def test_an_error_of_the_encoder_fails_the_writer
    refused = /\AParket::FormatError: Invalid argument error: Encountered non UTF-8 data: invalid utf-8 sequence .*\z/
    left = { "path" => ["[]"], "file" => ['["out.parquet"]', "no file"], "io" => ["[]", "no file"] }
    left.each do |kind, expected|
      [0, 1, 4].each do |threads|
        output, status = run_ruby_within(60, BROKEN_TEXT, @out, threads, kind)
        lines = output.lines(chomp: true)
        skip "this Ruby has no fiddle to change a String behind its back with" if lines == ["no fiddle"]

        assert_predicate status, :success?, output
        assert_match refused, lines[0], "#{kind}, #{threads} threads"
        # Raised once, by the append or by the close, whichever came
        # after the encoder thread had met it; the calls after that one
        # say what the writer failed with.
        after = lines[1...-(2 + expected.size)]

        assert_includes [2, 3], after.size, output
        assert_equal ["Parket::ClosedError: writer failed: #{lines[0]}"], after.uniq
        assert_equal ["failed", "nil"] + expected, lines.last(2 + expected.size), "#{kind}, #{threads} threads"
        FileUtils.rm_f(@out)
      end
    end
  end

  # An encoder thread that panics where nothing catches it has a
  # hand-off in its hands that will never be encoded. The writer is told,
  # and fails, instead of waiting for a row group that never comes.
  # ARGV: the file.
  PANIC = <<~'RUBY'
    require "parket"
    Parket.__send__(:_write_tuning, handoff_rows: 100, inline_close: false, fault: 3)
    writer = Parket.write(ARGV[0], schema: { id: "int64 not null", name: :string }, row_group_rows: 500, threads: 2)
    raised = []
    [-> { writer.append_rows(Array.new(2000) { |index| [index, "name-#{index}"] }) }, -> { writer.close },
     -> { writer.close }].each do |call|
      call.call
    rescue Parket::Error => error
      raised << "#{error.class}: #{error.message}"
    end
    sleep 0.001 while Parket.__send__(:_live_workers).positive?
    $stdout.puts raised.uniq, writer.inspect[/\((\w+)\)/, 1], Dir.children(File.dirname(ARGV[0])).inspect
  RUBY

  def test_an_encoder_thread_that_panics_fails_the_writer
    output, status = run_ruby_within(60, PANIC, @out)
    died = "an encoder thread stopped in the middle of a column chunk"
    lines = output.lines(chomp: true)

    assert_predicate status, :success?, output
    assert_includes output, "an encoder thread was asked to panic"
    assert_equal ["Parket::FormatError: #{died}", "Parket::ClosedError: writer failed: Parket::FormatError: #{died}", "failed",
                  "[]"], lines.last(4), output
  end

  # How long the block takes with a writer that has an encoder thread
  # busy for the next three seconds, and whether that thread is still at
  # it afterwards. +ready+ is called before the clock is started.
  #
  # The thread is busy from when it takes up the rows it was handed, and
  # nothing says when that is: on a loaded machine it may not have run at
  # all when the block gives the file up, and then it ends at once, with
  # nothing to be busy with. That is no answer to what the block is
  # asked, so it is asked again, with a little longer for the thread to
  # get going each time.
  def beside_a_busy_thread(idle, ready: nil)
    with_tuning(encode_delay: 3000, handoff_rows: 4, inline_close: false) do
      10.times do |attempt|
        writer = Parket.write(@out, schema: SCHEMA, threads: 1)
        writer.append_rows(ROWS)

        assert_operator Parket.__send__(:_live_workers), :>, idle
        assert_equal 1, files.grep(STAGE).size
        sleep 0.02 * attempt
        ready&.call
        started = now
        yield writer
        elapsed = now - started
        return [elapsed, true] if Parket.__send__(:_live_workers) > idle

        # Whatever it was that ended the thread, it was not a wait for
        # the three seconds it would have been busy.
        assert_operator elapsed, :<, 3, "the encoder thread was waited for"
      end
      flunk "the encoder thread never took up its rows before the file was given up"
    end
  end

  # An encoder thread that is deep in arrow-rs when its file is given up
  # is not waited for longer than a second: it is left to finish, writes
  # nothing more, and is gone when it has. A signal that arrives cuts
  # the wait short, also one that is there before the wait begins.
  def test_giving_a_file_up_does_not_wait_for_an_encoder_thread_that_is_busy
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    idle = idle_extension_threads
    waited, busy = beside_a_busy_thread(idle, &:abort)

    assert busy
    assert_empty files
    collect_until { Parket.__send__(:_live_workers) <= idle }

    assert_operator Parket.__send__(:_live_workers), :<=, idle
    assert_empty files
    # The same with signals arriving all the while.
    handled = 0
    previous = Signal.trap("USR1") { handled += 1 }
    sender = spawn(RbConfig.ruby, "-e", <<~'RUBY', Process.pid.to_s)
      loop do
        Process.kill("USR1", Integer(ARGV[0]))
        sleep 0.001
      end
    RUBY
    arriving = lambda do
      seen = handled
      deadline = now + 10
      Thread.pass until handled > seen || now > deadline
    end
    cut_short, busy = beside_a_busy_thread(idle, ready: arriving, &:abort)

    assert_operator handled, :>, 0, "no signal arrived"
    assert busy
    assert_empty files
    assert_operator cut_short, :<, waited, "a signal did not cut the wait for the encoder thread short"
  ensure
    if sender
      Process.kill("KILL", sender)
      Process.wait(sender)
    end
    Signal.trap("USR1", previous || "DEFAULT") if sender
    collect_until { Parket.__send__(:_live_workers) <= idle } if idle
  end
end
