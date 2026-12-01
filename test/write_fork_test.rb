# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# A writer belongs to the process that opened it: the file under its
# temporary name, and the encoder threads. A process forked from it has
# the writer's memory and neither of the two. The threads do not exist
# there, and a lock that one of them held at the moment of the fork stays
# locked for good; the file is its parent's to complete or to remove.
class WriteForkTest < Minitest::Test
  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(10) { |index| [index, "name-#{index}"] }.freeze
  STAGE = /\A\.out\.parquet\.(\d+)\.\d+\.tmp\z/

  def setup
    skip "this platform cannot fork" unless Process.respond_to?(:fork)

    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir) if @dir
  end

  def files
    Dir.children(@dir).sort
  end

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  # Runs the block in a forked child, which reports the lines the block
  # returns, and returns them. The child must be over within +seconds+: a
  # child that waits for a thread or a lock of its parent never is.
  def in_child(seconds = 10, leave: :exit!)
    reader, pipe = IO.pipe
    child = fork do
      reader.close
      pipe.puts(yield)
      pipe.close
      leave == :exit ? exit(0) : exit!(0)
    end
    pipe.close
    output = Timeout.timeout(seconds) { reader.read }
    Timeout.timeout(seconds) { Process.wait(child) }
    [output.lines(chomp: true), Process.last_status]
  rescue Timeout::Error
    Process.kill("KILL", child)
    Process.wait(child)
    flunk "the forked process was still running after #{seconds} seconds"
  ensure
    reader&.close
  end

  def refused
    "Parket::Error: this writer was opened in process #{Process.pid}, and a process forked from it " \
      "cannot write its file; open a writer in this process"
  end

  # What a child tries with the writer of its parent, as lines.
  def attempts(writer)
    outcomes = [-> { writer.append_rows(ROWS) }, -> { writer << ROWS[0] }, -> { writer.append_batch(ROWS.transpose) },
                -> { writer.close }].map do |call|
      call.call
      "no error"
    rescue Parket::Error => error
      "#{error.class}: #{error.message}"
    end
    outcomes << writer.abort.inspect << Parket.__send__(:_live_workers).to_s
    outcomes << Dir.children(@dir).grep(STAGE).size.to_s
  end

  # The parent has encoder threads at work, one of them held up writing
  # a row group. The child has none, raises at its first hand-off and at
  # its close, waits for nothing, and leaves the file where it is.
  def test_a_forked_child_raises_and_leaves_the_file_of_its_parent_alone
    with_write_tuning(handoff_rows: 4, sink_delay: 150, inline_close: true, small_bytes: 0) do
      writer = Parket.write(@out, schema: SCHEMA, threads: 2, row_group_rows: 4)
      writer.append_rows(ROWS)

      assert_operator Parket.__send__(:_live_workers), :>, 0
      output, status = in_child { attempts(writer) }

      assert_predicate status, :success?
      assert_equal [refused, refused, refused, refused, "nil", "0", "1"], output
      assert_equal 1, files.grep(STAGE).size
      refute_predicate writer, :closed?
      # The parent goes on as if nothing had happened.
      writer << [10, "ten"]
      file = writer.close

      assert_equal 11, file.num_rows
    end
    assert_equal ROWS + [[10, "ten"]], read_rows
    assert_equal ["out.parquet"], files
  end

  # A child that ends in the ordinary way frees the writer it inherited,
  # which is when a writer nobody closed removes its file. Not this one.
  def test_a_child_that_exits_leaves_the_file_of_its_parent
    with_write_tuning(handoff_rows: 4, inline_close: true, small_bytes: 0) do
      [0, 2].each do |threads|
        writer = Parket.write(@out, schema: SCHEMA, threads:)
        writer.append_rows(ROWS)
        output, status = in_child(leave: :exit) do
          GC.start
          [Dir.children(@dir).grep(STAGE).size.to_s]
        end

        assert_predicate status, :success?, "#{threads} threads"
        assert_equal ["1"], output
        assert_equal 1, files.grep(STAGE).size, "#{threads} threads"
        writer.close

        assert_equal ROWS, read_rows, "#{threads} threads"
        assert_equal ["out.parquet"], files
        File.delete(@out)
      end
    end
  end

  # A File and an IO are no more the child's to write to than a path is:
  # it raises as it does for a path, and neither while it tries nor when
  # it exits and frees the writer does one byte reach them. The parent
  # completes the file.
  def test_a_forked_child_writes_nothing_to_the_file_or_the_io_of_its_parent
    with_write_tuning(handoff_rows: 4, inline_close: true, small_bytes: 0) do
      [0, 2].each do |threads|
        # What the two row groups of the first eight rows take in a file.
        File.open(File.join(@dir, "two.parquet"), "w") do |held|
          writer = Parket.write(held, schema: SCHEMA, threads: 0, row_group_rows: 4)
          writer.append_rows(ROWS)
          writer.abort
        end
        two_groups = File.size(File.join(@dir, "two.parquet"))
        File.open(@out, "w") do |held|
          writer = Parket.write(held, schema: SCHEMA, threads:, row_group_rows: 4)
          writer.append_rows(ROWS)
          # The threads of the parent have written what they were given:
          # what the File grows by from here on would be the child's.
          deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
          sleep 0.001 until File.size(@out) == two_groups || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

          assert_equal two_groups, File.size(@out), "#{threads} threads"
          output, status = in_child(leave: :exit) do
            before = File.size(@out)
            outcomes = attempts(writer).first(5)
            GC.start
            outcomes << (File.size(@out) == before).to_s
          end

          assert_predicate status, :success?, "#{threads} threads"
          assert_equal [refused, refused, refused, refused, "nil", "true"], output, "#{threads} threads"
          writer << [10, "ten"]
          writer.close
        end

        assert_equal ROWS + [[10, "ten"]], read_rows, "#{threads} threads"
        # An IO that counts the calls it gets, in whichever process.
        calls = 0
        taken = +"".b
        io = Object.new
        io.define_singleton_method(:write) do |bytes|
          calls += 1
          taken << bytes
          bytes.bytesize
        end
        writer = Parket.write(io, schema: SCHEMA, threads:, row_group_rows: 4)
        writer.append_rows(ROWS)
        before = calls
        output, status = in_child(leave: :exit) do
          outcomes = attempts(writer).first(5)
          GC.start
          outcomes << (calls - before).to_s
        end

        assert_predicate status, :success?, "#{threads} threads"
        assert_equal [refused, refused, refused, refused, "nil", "0"], output, "#{threads} threads"
        writer << [10, "ten"]
        writer.close
        Parket.open(StringIO.new(taken)) { |f| assert_equal ROWS + [[10, "ten"]], f.each_row(as: :array).to_a }
      end
    end
  end

  # An append that hands nothing off does not get as far as the file, in
  # a child as anywhere; what it holds is refused when it is to be
  # written.
  def test_a_child_is_told_when_its_rows_are_to_be_written
    writer = Parket.write(@out, schema: SCHEMA, threads: 2)
    output, status = in_child do
      writer.append_rows(ROWS)
      closing = begin
        writer.close
        "no error"
      rescue Parket::Error => error
        "#{error.class}: #{error.message}"
      end
      [writer.num_rows.to_s, closing, writer.closed?.to_s]
    end

    assert_predicate status, :success?
    assert_equal ["10", refused, "false"], output
    assert_equal 0, writer.num_rows
    writer.abort

    assert_empty files
  end

  # The child of a process that writes can write files of its own, with
  # threads of its own.
  def test_a_forked_child_writes_files_of_its_own
    with_write_tuning(handoff_rows: 4, inline_close: false) do
      writer = Parket.write(@out, schema: SCHEMA, threads: 2, row_group_rows: 4)
      writer.append_rows(ROWS)
      other = File.join(@dir, "child.parquet")
      output, status = in_child do
        before = Parket.__send__(:_live_workers)
        started = Parket.__send__(:_started_workers)
        file = Parket.write(other, schema: SCHEMA, threads: 2, row_group_rows: 4) { |w| w.append_rows(ROWS) }
        [before.to_s, (Parket.__send__(:_started_workers) - started).positive?.to_s, file.num_rows.to_s,
         Parket.__send__(:_live_workers).to_s]
      end

      assert_predicate status, :success?
      assert_equal %w[0 true 10 0], output
      assert_equal ROWS, read_rows(other)
      writer.close

      assert_equal ROWS, read_rows
    end
  end
end
