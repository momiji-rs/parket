# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Every place where a reader lets Ruby run code outside the block of a
# scan, and a continuation that is captured there. Ruby looks at the
# interrupts of the thread whenever a call it makes returns, and a
# handler of a signal runs there. So a continuation can be captured while
# an exception of the reader is made, where a scan lets signals have
# their turn between two batches, and where it comes back from waiting
# for its decode threads. Calling it puts the frames of the reader back
# on the stack as they were, in the middle of a call that is long over.
#
# Such a frame must own nothing that it would free a second time, find
# out from the scan that it is no longer the one under way, and raise:
# the reader is afterwards what it was, and reads what an undisturbed
# read reads. Each script runs in a process of its own, because what goes
# wrong here ends the process; those that used to free memory twice run
# again under Guard Malloc, where that is found at once.
#
# test/control_flow_test.rb has the same for the block of a scan,
# test/types_temporal_decimal_test.rb and test/types_nested_test.rb for
# the methods a conversion calls, test/buffer_test.rb for a buffer read,
# and test/write_continuation_test.rb for the writer.
class ContinuationTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-read")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # What a frame fails with that a continuation brings back to a scan
  # that has gone on without it, or ended.
  REENTERED = "RuntimeError: scan re-entered through a continuation after it moved on"
  CLOSED = "Parket::ClosedError: reader is closed"

  GUARD_MALLOC = "/usr/lib/libgmalloc.dylib"

  # Runs +script+ with a directory of its own, the directory of the
  # fixtures and +arguments+, and returns the lines it printed. With
  # +guarded+, under an allocator that ends the process where it reads or
  # frees memory that was freed.
  def continued(script, *arguments, guarded: false, seconds: 180)
    skip "no Guard Malloc on this platform" if guarded && !File.exist?(GUARD_MALLOC)

    env = guarded ? { "DYLD_INSERT_LIBRARIES" => GUARD_MALLOC } : {}
    output, status = run_ruby_within(seconds, script, @dir, File.join(FixtureHelper::FIXTURE_ROOT, "gen"), *arguments, env:)

    assert_predicate status, :success?, "#{arguments.inspect}: #{status.inspect} #{output}"
    output.lines(chomp: true).grep_v(/\AGuardMalloc/)
  end

  # For a test whose script sends itself signals.
  def signalled
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")
  end

  # For a test whose script sends itself signals from a process of its
  # own.
  def stormy
    skip "no fork on this platform" unless Process.respond_to?(:fork)
    signalled
  end

  # What the scripts share. State lives in globals, which a continuation
  # does not rewind; the locals of a frame that comes back are as they
  # were when it was captured.
  PRELUDE = <<~'RUBY'
    require "continuation"
    require "stringio"
    require "parket"

    DIR, GEN = ARGV[0], ARGV[1]
    README = File.join(GEN, "readme.parquet")
    RG8 = File.join(GEN, "rg8.parquet")
    $saved = nil
    $called = false
    $inside = false
    $raised = []
    $rows = 0

    def workers = Parket.__send__(:_live_workers)

    # Whether the code that asks runs inside the method +name+, which is
    # written in Rust: that is, at a place where the extension let Ruby
    # look at the interrupts of the thread.
    def within?(name)
      caller_locations.any? { |frame| frame.base_label == name }
    end

    # Whether the handler of a signal that asks has interrupted the
    # method +name+ of a reader, which is written in Rust, and not its
    # block or anything a conversion calls. That alone does not say that
    # a frame of the extension is on the stack: Ruby also looks at the
    # interrupts of the thread when such a method has returned, before
    # it takes the frame of the method off its own stack, and a
    # continuation captured there makes the method return twice, as Ruby
    # says it does. So a handler also asks how far the scan is.
    def interrupted?(name)
      caller_locations(2, 1).first.base_label == name
    end

    # The three scans of rg8.parquet, 1000 rows in eight row groups: of
    # its ids row by row and in batches of 25, and of its column of
    # dates as one Array, which is 923 dates and 77 nulls. Each counts in
    # $rows how far it is: the rows its block was given, or the dates
    # that were made, by a `Date.jd` that counts.
    SCANS = {
      "row" => ["_each_row", 1000, ->(reader, visit) { reader.each_row(columns: ["id"]) { visit.call(1) } }],
      "batch" => ["_each_batch", 1000,
                  ->(reader, visit) { reader.each_batch(size: 25, columns: ["id"]) { |columns| visit.call(columns["id"].size) } }],
      "column" => ["_column_to_a", 923, ->(reader, _visit) { reader.column("d").to_a }]
    }.freeze

    Date.singleton_class.prepend(Module.new do
      def jd(*)
        $rows += 1 if $inside && !$called
        super
      end
    end)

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

    # Gives up if signals have not led to anything in two minutes.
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

    # The rows of readme.parquet as a reader that nothing disturbs reads
    # them: 1000 rows of five columns.
    def plain_rows
      Parket.open(README) { |file| file.each_row.to_a }
    end
  RUBY

  # --- the making of an exception ----------------------------------------

  # ARGV: a directory, the fixtures, and the error a reader raises while
  # signals come:
  #
  #   "format"       bytes that are no Parquet file: a FormatError;
  #   "missing"      a path that is not there: an Errno::ENOENT that names
  #                  the path;
  #   "null"         a path with a null byte in it: an ArgumentError;
  #   "descriptor"   a File that is open for writing only: an Errno::EBADF
  #                  from the first read, with no path;
  #   "unsupported"  a buffer of a string column: an UnsupportedError;
  #   "shape"        rows as Hashes of a file that has two columns of one
  #                  name: a Parket::Error;
  #   "column", "index", "argument"
  #                  a scan of a column the file has not, of a row group
  #                  it has not, and of a column twice: what the planner
  #                  raises for them, where the checks in Ruby did not
  #                  come first;
  #   "closed"       a scan of a reader that is closed: a ClosedError;
  #   "truncated"    a scan of a file that was cut short after it was
  #                  opened: a FormatError, from the middle of a scan;
  #   "tuning"       a setting that is none: an ArgumentError of a method
  #                  that only the tests call, which Ruby used to make
  #                  while magnus held the keywords it had read.
  #
  # An exception is made by calling `new`, and Ruby looks at the
  # interrupts of the thread when that returns: a handler of a signal
  # captures a continuation there, and it is called when the method of the
  # reader has raised. What comes back is the frame that was making the
  # exception, and it raises it again: once more, and the same one.
  RAISED = PRELUDE + <<~'RUBY'
    what = ARGV[2]
    plain = plain_rows
    reader = Parket.open(what == "shape" ? File.join(GEN, "dup_names.parquet") : README, threads: 0)
    undisturbed = reader.each_row(as: :array).to_a
    closed = Parket.open(README)
    closed.close
    missing = File.join(DIR, "a-file-that-is-not-there-and-whose-name-is-long-enough-to-be-on-the-heap.parquet")
    garbage = "these bytes are no Parquet file, and there are enough of them to have a footer looked for: " * 4
    write_only = File.join(DIR, "write-only.parquet")
    File.binwrite(write_only, File.binread(README))
    cut = 0

    name, attempt = {
      "format" => ["_open_bytes", -> { Parket.open(StringIO.new(garbage)) }],
      "missing" => ["_open_path", -> { Parket.open(missing) }],
      "null" => ["_open_path", -> { Parket.open("a path with a null byte in it\0, which no file has") }],
      "descriptor" => ["_open_fd", -> { File.open(write_only, "ab") { |file| Parket.open(file) } }],
      "unsupported" => ["_column_to_buffer", -> { reader.column("name").to_buffer }],
      "shape" => ["_each_row", -> { reader.each_row { nil } }],
      "column" => ["_each_row", -> { reader.__send__(:_each_row, false, ["a column that this file does not have"], nil, 0, nil) { nil } }],
      "index" => ["_each_row", -> { reader.__send__(:_each_row, false, nil, [99], 0, nil) { nil } }],
      "argument" => ["_each_row", -> { reader.__send__(:_each_row, false, %w[id id], nil, 0, nil) { nil } }],
      "closed" => ["num_rows", -> { closed.each_row { nil } }],
      "truncated" => ["_each_row", lambda do
        copy = File.join(DIR, "cut-#{cut += 1}.parquet")
        File.binwrite(copy, File.binread(RG8))
        Parket.open(copy, threads: 0) do |file|
          File.truncate(copy, 64)
          file.each_row { nil }
        ensure
          File.delete(copy) if File.exist?(copy)
        end
      end],
      "tuning" => ["_tuning", -> { Parket.__send__(:_tuning, a_setting_that_is_none_and_has_a_long_name: 1) }]
    }.fetch(what)

    Signal.trap("USR1") do
      callcc { |continuation| $saved = continuation } if $inside && $saved.nil? && within?(name) && within?("initialize")
    end
    storm
    until $saved
      patient
      $inside = true
      begin
        attempt.call
      rescue StandardError => error
        $raised << "#{error.class}: #{error.message}"
      end
      $inside = false
    end
    calm
    $before ||= $raised.size
    call_saved
    after = begin
      what == "closed" ? closed.each_row.count : reader.each_row(as: :array).to_a == undisturbed
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    puts $raised.uniq, "raised again: #{$raised.size - $before}", "the reader: #{after}",
         "the rows of an undisturbed read: #{plain_rows == plain}"
  RUBY

  # What each raises, as far as the words are parket's own.
  RAISES = {
    "format" => /\AParket::FormatError: \S/,
    "missing" => nil,
    "null" => "ArgumentError: path contains a null byte",
    "descriptor" => "Errno::EBADF: Bad file descriptor",
    "unsupported" => /\AParket::UnsupportedError: column "name" has the Arrow type Utf8, which has no packed form: /,
    "shape" => /\AParket::Error: column name "a" occurs more than once in this file, /,
    "column" => /\AParket::ColumnNotFoundError: column "a column that this file does not have" not found; /,
    "index" => "IndexError: row group 99 is out of range for a file with 4 row groups",
    "argument" => 'ArgumentError: column "id" is selected more than once',
    "closed" => CLOSED,
    "truncated" => /\AParket::FormatError: truncated file: /,
    "tuning" => /\AArgumentError: unknown keyword: :a_setting_that_is_none_and_has_a_long_name\z/
  }.freeze

  def raised_twice(kinds, guarded: false)
    kinds.each do |what|
      lines = continued(RAISED, what, guarded:)
      raised = RAISES.fetch(what) || "Errno::ENOENT: No such file or directory - " \
                                     "#{File.join(@dir, "a-file-that-is-not-there-and-whose-name-is-long-enough-to-be-on-the-heap.parquet")}"

      assert_equal 4, lines.size, "#{what}: #{lines.inspect}"
      assert_operator raised, :===, lines[0], what
      assert_equal ["raised again: 1", "the reader: #{what == "closed" ? CLOSED : true}", "the rows of an undisturbed read: true"],
                   lines[1..], what
    end
  end

  # The message of the error used to be freed once for each time the
  # frame that had it returned, and the path of a file that could not be
  # opened likewise: with either, the process ended there.
  def test_a_continuation_out_of_the_making_of_an_exception_raises_it_again_and_changes_nothing
    stormy

    raised_twice(RAISES.keys)
  end

  # One of each way an error leaves the reader: a failure of the file, an
  # OS error with its path, a refusal of the planner, a failure in the
  # middle of a scan, and a class of Ruby's with a message.
  def test_a_continuation_out_of_the_making_of_an_exception_frees_nothing_twice
    stormy

    raised_twice(%w[format missing shape truncated tuning], guarded: true)
  end

  # --- where a scan lets Ruby look at its interrupts ----------------------

  # ARGV: a directory, the fixtures, where the continuation is called,
  # and the scan, one of SCANS. The scan is on two decode threads that
  # take their time over every batch, so that it waits for them with the
  # GVL released, and a Ruby thread, which runs then, sends the process a
  # signal: the handler runs where the scan has Ruby look at the
  # interrupts of the thread when the wait is over, or between two
  # batches, and captures a continuation. It is called
  #
  #   "after"  when the scan has returned, with the reader open;
  #   "later"  from the block of a later batch of the same scan;
  #   "close"  when the scan has ended, and the handler that captured it
  #            had closed the reader first.
  #
  # The collector is off until the scan is over, so that only the scan
  # itself can have stopped its threads.
  WAITED = PRELUDE + <<~'RUBY'
    where = ARGV[2]
    native, total, scan = SCANS.fetch(ARGV[3])
    plain = plain_rows
    $blocks = 0
    $rows = 0
    $returns = 0
    Parket.__send__(:_tuning, inline_bytes: 0, readahead_bytes: 1, delay_ms: 2, hold_us: 300)
    $reader = Parket.open(RG8, threads: 2)
    Signal.trap("USR1") do
      # In the first half of the scan: it is under way then, and a later
      # batch is still to come.
      if $inside && $saved.nil? && $rows < total / 2 && interrupted?(native)
        $at = $blocks
        $reader.close if where == "close"
        callcc { |continuation| $saved = continuation }
      end
    end
    sender = Thread.new do
      sleep 0.001 until $inside
      until $saved || $over
        Process.kill("USR1", Process.pid)
        sleep 0.0005
      end
    end
    visit = lambda do |count|
      $inside = false
      $blocks += 1
      $rows += count unless $called
      if where == "later" && $saved && !$called && $blocks > $at
        $called = true
        $saved.call
      end
      $inside = true
    end
    GC.disable
    until $saved
      patient
      $blocks = $rows = 0
      begin
        $inside = true
        scan.call($reader, visit)
        $returns += 1 if $saved
      rescue RuntimeError, Parket::Error => error
        $raised << "#{error.class}: #{error.message}"
      end
      $inside = false
    end
    $inside = false
    $over = true
    sender.join
    Signal.trap("USR1", "IGNORE")
    # The threads of a scan that has raised or returned are gone, or on
    # their way out: they are given ten seconds.
    gone = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
    sleep 0.01 while workers.positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < gone
    $left ||= workers
    GC.enable
    call_saved unless where == "later"
    again = begin
      "#{$reader.each_row(columns: ["id"]).count} rows"
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    puts $raised, "the scan returned #{$returns} times", "threads the scan left behind: #{$left}", "then #{again}",
         "the rows of an undisturbed read: #{plain_rows == plain}"
  RUBY

  def waited(where, scans, guarded: false)
    scans.each do |scan|
      raised, returns, again = {
        "after" => [[REENTERED], 1, "1000 rows"],
        "later" => [[REENTERED], 0, "1000 rows"],
        "close" => [[CLOSED, REENTERED], 0, CLOSED]
      }.fetch(where)

      assert_equal [*raised, "the scan returned #{returns} times", "threads the scan left behind: 0", "then #{again}",
                    "the rows of an undisturbed read: true"], continued(WAITED, where, scan, guarded:), "#{where}, #{scan}"
    end
  end

  # The scan held a borrow of its source across the look that follows a
  # wait, and the frame that came back gave it back a second time. It
  # then found no file in a scan that was over, and raised that its
  # reader was closed, of a reader that was open; a frame that came back
  # from the look between two batches found no source, and returned as
  # if it had read the file to its end.
  def test_a_continuation_out_of_a_look_of_a_scan_called_after_the_scan_is_told_that_it_came_back
    signalled

    waited("after", %w[row batch column])
  end

  # Called while the scan is under way, the frame that came back used to
  # leave the count of the borrows of the source such that the scan,
  # which it ends, could not stop its decode threads: they were left to
  # the collector, or to the close of the reader.
  def test_a_continuation_out_of_a_look_of_a_scan_called_in_a_later_batch_ends_the_scan_and_its_threads
    signalled

    waited("later", %w[row batch])
  end

  # A handler may close the reader where the scan looks, since a close
  # stops the scans of its reader: the scan ends as one of a closed
  # reader, and the frame that comes back to it afterwards as one that
  # came back.
  def test_a_continuation_out_of_a_look_in_which_the_reader_was_closed_is_told_that_it_came_back
    signalled

    waited("close", %w[row batch column])
  end

  def test_a_continuation_out_of_a_look_of_a_scan_frees_nothing_twice
    signalled

    waited("after", %w[row], guarded: true)
    waited("later", %w[batch], guarded: true)
    waited("close", %w[column], guarded: true)
  end

  # ARGV: a directory, the fixtures, and the scan. As above, for a scan
  # that decodes on the calling thread and so never waits: the only look
  # it takes is the one between two batches, and the handler of a signal
  # from a process of its own captures a continuation there, which is
  # called when the scan has returned.
  BETWEEN = PRELUDE + <<~'RUBY'
    native, total, scan = SCANS.fetch(ARGV[2])
    plain = plain_rows
    $rows = 0
    $returns = 0
    reader = Parket.open(RG8, threads: 0)
    Signal.trap("USR1") do
      # While rows are still to come: the scan is under way then.
      callcc { |continuation| $saved = continuation } if $inside && $saved.nil? && $rows < total && interrupted?(native)
    end
    visit = lambda do |count|
      $inside = false
      $rows += count unless $called
      $inside = true
    end
    storm
    until $saved
      patient
      $rows = 0
      begin
        $inside = true
        scan.call(reader, visit)
        $returns += 1 if $saved
      rescue RuntimeError, Parket::Error => error
        $raised << "#{error.class}: #{error.message}"
      end
      $inside = false
    end
    $inside = false
    calm
    call_saved
    puts $raised, "the scan returned #{$returns} times", "every row: #{$rows == total}",
         "then #{reader.each_row(columns: ["id"]).count} rows", "the rows of an undisturbed read: #{plain_rows == plain}"
  RUBY

  def test_a_continuation_out_of_the_look_between_two_batches_called_after_the_scan_is_told_that_it_came_back
    stormy

    %w[row batch column].each do |scan|
      assert_equal [REENTERED, "the scan returned 1 times", "every row: true", "then 1000 rows",
                    "the rows of an undisturbed read: true"], continued(BETWEEN, scan), scan
    end
    assert_equal [REENTERED, "the scan returned 1 times", "every row: true", "then 1000 rows", "the rows of an undisturbed read: true"],
                 continued(BETWEEN, "row", guarded: true)
  end

  # --- what is given to Parket.open ----------------------------------------

  # ARGV: a directory, the fixtures, and the method of a source that a
  # continuation is captured in: "to_path" of an object that names a
  # file, or "read" of one that holds its bytes. A source is asked by
  # Ruby code, before the extension is called: no frame of the extension
  # is among those a continuation captures there. Calling it after the
  # reader was used and closed asks the source once more and opens
  # another reader: nothing of the first is touched.
  OPENED = PRELUDE + <<~'RUBY'
    what = ARGV[2]
    plain = plain_rows
    $returns = 0
    $read = []

    class Named
      def to_path
        callcc { |continuation| $saved = continuation } if $saved.nil?
        README
      end
    end

    class Held
      def read
        callcc { |continuation| $saved = continuation } if $saved.nil?
        File.binread(README)
      end
    end

    reader = Parket.open(what == "to_path" ? Named.new : Held.new)
    $returns += 1
    ($readers ||= []) << reader
    $read << (reader.each_row.to_a == plain)
    reader.close
    call_saved
    puts "returns: #{$returns}", "another reader: #{!$readers[0].equal?($readers[1])}", "closed: #{$readers.map(&:closed?).inspect}",
         "the rows of an undisturbed read: #{$read.inspect} #{plain_rows == plain}"
  RUBY

  def test_a_continuation_out_of_a_source_of_a_reader_opens_another_reader
    %w[to_path read].each do |what|
      [false, true].each do |guarded|
        next if guarded && !File.exist?(GUARD_MALLOC)

        assert_equal ["returns: 2", "another reader: true", "closed: [true, true]", "the rows of an undisturbed read: [true, true] true"],
                     continued(OPENED, what, guarded:), "#{what}, guarded: #{guarded}"
      end
    end
  end

  # ARGV: a directory and the fixtures. magnus finds the class of a
  # wrapped type by name the first time it wraps one, with a call of
  # `Object.const_get`, which is Ruby code like any other method, from
  # the frame that holds the value it is about to wrap. For a reader
  # that was the first Parket.open of a process: a continuation
  # captured in that call wrapped the same reader a second time when it
  # was called, in a second object, and each of the two freed it. The
  # class is looked up when the extension is loaded now, and nothing is
  # asked when a file is opened.
  FIRST = PRELUDE + <<~'RUBY'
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
    $readers ||= []
    $readers << Parket.open(README)
    rows = $readers.last.each_row(columns: ["id"]).count
    call_saved if $saved
    $readers.each(&:close)
    $readers.clear
    GC.start
    puts "asked for a class #{$asked} times", "#{rows} rows", "the rows of an undisturbed read: #{plain_rows.size}"
  RUBY

  def test_the_first_reader_of_a_process_is_wrapped_without_a_call_into_ruby
    [false, true].each do |guarded|
      next if guarded && !File.exist?(GUARD_MALLOC)

      assert_equal ["asked for a class 0 times", "1000 rows", "the rows of an undisturbed read: 1000"], continued(FIRST, guarded:),
                   "guarded: #{guarded}"
    end
  end
end
