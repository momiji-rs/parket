# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "pathname"
require "stringio"
require "tempfile"
require "timeout"
require "tmpdir"

# The life of a writer: what Parket.write returns and when the file
# appears, every way of leaving its block and what each leaves behind,
# close and abort, the file under its temporary name, and a writer that
# fails, is forgotten, or is used from two places at once.
class WriteControlFlowTest < Minitest::Test
  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(10) { |index| [index, "name-#{index}"] }.freeze

  class Halt < StandardError; end

  # Not a StandardError: a bare `rescue` does not catch it.
  class Abort < Exception; end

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

  # Appends rows past a hand-off and a row group, so that part of the
  # file has been written when the block is left.
  def fill(writer)
    writer.append_rows(ROWS)
    writer << [10, "ten"]
    assert_equal 11, writer.num_rows
    assert_equal 1, files.grep(STAGE).size
  end

  def halfway(&)
    with_tuning(handoff_rows: 2, grid_rows: 1) { Parket.write(@out, schema: SCHEMA, row_group_rows: 4, &) }
  end

  # --- a block that finishes -------------------------------------------

  def test_a_block_that_returns_publishes_the_file
    file = Parket.write(@out, schema: SCHEMA) do |w|
      w.append_rows(ROWS)
      refute_path_exists @out
      :the_value_of_the_block
    end

    assert_instance_of Parket::WrittenFile, file
    assert_equal 10, file.num_rows
    assert_equal ["out.parquet"], files
    assert_equal ROWS, read_rows
  end

  def test_next_publishes_the_file
    file = halfway do |w|
      fill(w)
      next :ignored
    end

    assert_instance_of Parket::WrittenFile, file
    assert_equal [4, 4, 3], file.row_groups.map(&:num_rows)
    assert_equal ["out.parquet"], files
    assert_equal ROWS + [[10, "ten"]], read_rows
  end

  def test_the_block_is_given_the_writer
    yielded = nil
    Parket.write(@out, schema: SCHEMA) do |*arguments|
      yielded = arguments
      refute_predicate arguments[0], :closed?
    end

    assert_equal 1, yielded.size
    assert_instance_of Parket::Writer, yielded[0]
    assert_predicate yielded[0], :closed?
  end

  # --- every other way out of the block --------------------------------

  def test_an_exception_gives_the_file_up
    error = assert_raises(Halt) do
      halfway do |w|
        fill(w)
        raise Halt, "stop"
      end
    end

    assert_equal "stop", error.message
    assert_empty files
  end

  def test_an_exception_that_is_no_standard_error_gives_the_file_up
    assert_raises(Abort) do
      halfway do |w|
        fill(w)
        raise Abort
      end
    end
    assert_empty files
  end

  # The call is what `break` says it is, and there is no file: only a
  # block that finishes publishes one.
  def test_break_gives_the_file_up_and_is_the_value_of_the_call
    result = halfway do |w|
      fill(w)
      break :broke
    end

    assert_equal :broke, result
    assert_empty files
    assert_nil(Parket.write(@out, schema: SCHEMA) { break })
    assert_empty files
  end

  def test_throw_gives_the_file_up
    result = catch(:out) do
      halfway do |w|
        fill(w)
        throw :out, :thrown
      end
      flunk "the throw did not leave the call"
    end

    assert_equal :thrown, result
    assert_empty files
  end

  def returns_from_the_block
    halfway do |w|
      fill(w)
      return :returned
    end
    :not_reached
  end

  def test_return_gives_the_file_up
    assert_equal :returned, returns_from_the_block
    assert_empty files
  end

  def test_a_timeout_gives_the_file_up
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    assert_raises(Timeout::Error) do
      Timeout.timeout(0.05) { Parket.write(@out, schema: SCHEMA) { |w| loop { w.append_rows(rows) } } }
    end

    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 5
    assert_empty files
  end

  def test_killing_the_thread_gives_the_file_up
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    writer = nil
    thread = Thread.new do
      Parket.write(@out, schema: SCHEMA) do |w|
        writer = w
        loop { w.append_rows(rows) }
      end
    end
    Timeout.timeout(10) { sleep 0.001 until writer && writer.num_rows.positive? }
    thread.kill

    assert thread.join(10), "the killed thread is still writing"
    assert_predicate writer, :closed?
    assert_equal "writer is closed", assert_raises(Parket::ClosedError) { writer << ROWS[0] }.message
    assert_equal "writer was aborted", assert_raises(Parket::ClosedError) { writer.close }.message
    assert_empty files
  end

  def test_an_exception_raised_in_the_thread_from_outside_gives_the_file_up
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    writer = nil
    thread = Thread.new do
      Parket.write(@out, schema: SCHEMA) do |w|
        writer = w
        loop { w.append_rows(rows) }
      end
    end
    thread.report_on_exception = false
    Timeout.timeout(10) { sleep 0.001 until writer && writer.num_rows.positive? }
    thread.raise(Halt, "from outside")

    assert_equal "from outside", assert_raises(Halt) { thread.value }.message
    assert_empty files
  end

  # What was at the destination is still there, as it was, after every
  # one of them.
  def test_a_file_that_was_there_is_untouched_when_the_block_does_not_finish
    leave = {
      "an exception" => -> { raise Halt },
      "break" => nil,
      "throw" => -> { throw :out },
      "abort" => :abort
    }
    leave.each do |how, exit|
      File.write(@out, "what was there")
      File.chmod(0o640, @out)
      catch(:out) do
        halfway do |w|
          fill(w)
          assert_equal "what was there", File.read(@out), how
          break if exit.nil?

          exit == :abort ? w.abort : exit.call
        end
      rescue Halt
        nil
      end

      assert_equal ["out.parquet"], files, how
      assert_equal "what was there", File.read(@out), how
      assert_equal 0o640, File.stat(@out).mode & 0o777, how
    end
  end

  def test_a_value_error_that_the_block_rescues_does_not_give_the_file_up
    file = Parket.write(@out, schema: SCHEMA) do |w|
      w << [1, "a"]
      assert_raises(TypeError) { w << ["two", "b"] }
      w << [3, "c"]
    end

    assert_equal 2, file.num_rows
    assert_equal [[1, "a"], [3, "c"]], read_rows
  end

  def test_a_value_error_that_leaves_the_block_gives_the_file_up
    error = assert_raises(Parket::RowError) { Parket.write(@out, schema: SCHEMA) { |w| w.append_rows([[1, "a"], [nil, "b"]]) } }

    assert_equal [1, "id"], [error.row, error.column]
    assert_empty files
  end

  # --- abort and close inside the block --------------------------------

  def test_a_block_that_aborts_returns_nil
    result = halfway do |w|
      fill(w)
      assert_nil w.abort
      assert_empty files
      assert_predicate w, :closed?
      :the_value_of_the_block
    end

    assert_nil result
    assert_empty files
  end

  def test_nothing_can_be_appended_after_an_abort
    Parket.write(@out, schema: SCHEMA) do |w|
      w.abort
      [-> { w << ROWS[0] }, -> { w.append_rows(ROWS) }, -> { w.append_batch(ROWS.transpose) }].each do |call|
        error = assert_raises(Parket::ClosedError) { call.call }

        assert_equal "writer is closed", error.message
      end
      # There is no file for a close to return, and it says why.
      assert_equal "writer was aborted", assert_raises(Parket::ClosedError) { w.close }.message
      assert_nil w.abort
      assert_equal 0, w.num_rows
    end
    assert_empty files
  end

  def test_a_block_that_closes_returns_the_file_it_closed
    closed = nil
    file = Parket.write(@out, schema: SCHEMA) do |w|
      w.append_rows(ROWS)
      closed = w.close
      assert_equal ["out.parquet"], files
      assert_equal "writer is closed", assert_raises(Parket::ClosedError) { w << ROWS[0] }.message
    end

    assert_same closed, file
    assert_equal ROWS, read_rows
  end

  # A block that closed its file and then fails has still written it:
  # there is nothing left to give up.
  def test_an_exception_after_close_leaves_the_file
    assert_raises(Halt) do
      Parket.write(@out, schema: SCHEMA) do |w|
        w.append_rows(ROWS)
        w.close
        raise Halt
      end
    end

    assert_equal ["out.parquet"], files
    assert_equal ROWS, read_rows
  end

  # The file is closed with the metadata the block left; metadata that
  # cannot be written fails the call, and gives the file up.
  def test_metadata_that_cannot_be_written_gives_the_file_up
    {
      { "k" => 5 } => [TypeError, 'metadata "k": expected a String value, got Integer'],
      { 5 => "v" } => [TypeError, "metadata key 5: expected a String or a Symbol, got Integer"],
      { "k" => nil } => [TypeError, 'metadata "k": expected a String value, got NilClass'],
      { "ARROW:schema" => "x" } => [ArgumentError, 'metadata "ARROW:schema": this key is the Arrow schema\'s'],
      { "k" => "\xFF" } => [ArgumentError, 'metadata "k": the text is not valid UTF-8'],
      { "k" => "é".encode("UTF-16LE") } => [ArgumentError, 'metadata "k": the text must be UTF-8, and it is UTF-16LE'],
      { "a" => "1", :a => "2" } => [ArgumentError, 'metadata "a": this key is there twice']
    }.each do |metadata, (error_class, message)|
      error = assert_raises(error_class) do
        Parket.write(@out, schema: SCHEMA) do |w|
          w.append_rows(ROWS)
          w.metadata.update(metadata)
        end
      end

      assert_equal message, error.message
      assert_empty files
    end
  end

  # --- without a block -------------------------------------------------

  def test_without_a_block_the_writer_is_returned_open
    writer = Parket.write(@out, schema: SCHEMA, metadata: { "k" => "v" })

    assert_instance_of Parket::Writer, writer
    refute_predicate writer, :closed?
    assert_equal 0, writer.num_rows
    assert_equal @out, writer.path
    assert_predicate writer.path, :frozen?
    assert_equal({ "id" => "int64 not null", "name" => "string" }, writer.schema.to_h)
    assert_equal({ "k" => "v" }, writer.metadata)
    assert_equal "#<Parket::Writer path=#{@out.inspect} rows=0>", writer.inspect
    writer.append_rows(ROWS)

    assert_equal 10, writer.num_rows
    assert_equal "#<Parket::Writer path=#{@out.inspect} rows=10>", writer.inspect
    refute_path_exists @out
    file = writer.close

    assert_instance_of Parket::WrittenFile, file
    assert_predicate writer, :closed?
    assert_equal 10, writer.num_rows
    assert_equal "#<Parket::Writer path=#{@out.inspect} rows=10 (closed)>", writer.inspect
    assert_equal ["out.parquet"], files
    assert_equal ROWS, read_rows
  end

  def test_close_returns_the_same_file_every_time
    writer = Parket.write(@out, schema: SCHEMA)
    writer << ROWS[0]
    file = writer.close

    assert_same file, writer.close
    assert_same file, writer.close
    assert_equal 1, file.num_rows
    # Metadata that was changed after the close is neither written nor
    # looked at.
    writer.metadata["late"] = 5

    assert_same file, writer.close
    assert_equal({}, file.metadata)
  end

  def test_abort_after_close_does_nothing
    writer = Parket.write(@out, schema: SCHEMA)
    writer.append_rows(ROWS)
    file = writer.close

    assert_nil writer.abort
    assert_same file, writer.close
    assert_equal ["out.parquet"], files
    assert_equal ROWS, read_rows
  end

  def test_abort_gives_the_file_up_and_may_be_repeated
    writer = Parket.write(@out, schema: SCHEMA)
    writer.append_rows(ROWS)

    assert_nil writer.abort
    assert_nil writer.abort
    assert_predicate writer, :closed?
    assert_equal 10, writer.num_rows
    assert_equal "#<Parket::Writer path=#{@out.inspect} rows=10 (aborted)>", writer.inspect
    assert_equal "writer was aborted", assert_raises(Parket::ClosedError) { writer.close }.message
    assert_empty files
  end

  def test_nothing_can_be_appended_after_close
    writer = Parket.write(@out, schema: SCHEMA)
    writer.close
    [-> { writer << ROWS[0] }, -> { writer.append_rows(ROWS) }, -> { writer.append_batch(ROWS.transpose) },
     -> { writer.append_rows(:not_rows) }, -> { writer << nil }].each do |call|
      error = assert_raises(Parket::ClosedError) { call.call }

      assert_equal "writer is closed", error.message
      assert_kind_of Parket::Error, error
    end
    assert_empty read_rows
  end

  # Metadata that cannot be written does not close the writer: it can be
  # put right, and the file closed then.
  def test_close_with_bad_metadata_leaves_the_writer_open
    writer = Parket.write(@out, schema: SCHEMA)
    writer << ROWS[0]
    writer.metadata["k"] = 5

    assert_raises(TypeError) { writer.close }
    refute_predicate writer, :closed?
    assert_equal 1, files.grep(STAGE).size
    writer.metadata["k"] = "five"
    file = writer.close

    assert_equal({ "k" => "five" }, file.metadata)
    assert_equal [ROWS[0]], read_rows
  end

  def test_a_writer_cannot_be_made_or_copied_by_hand
    assert_raises(TypeError) { Parket::Writer.new }
    assert_raises(TypeError) { Parket::Writer.allocate }
    Parket.write(@out, schema: SCHEMA) do |w|
      assert_raises(TypeError) { w.dup }
      assert_raises(TypeError) { w.clone }
    end
    assert_raises(NoMethodError) { Parket::Writer._open_path(@out, [], "zstd", nil, 1, 1, true, nil, true) }
    assert_raises(NoMethodError) { Parket::Writer.open(@out, schema: SCHEMA) }
    assert_raises(NoMethodError) { Parket._write_tuning }
  end

  # --- the file under its temporary name -------------------------------

  def test_the_file_is_written_under_another_name_that_no_listing_of_parquet_files_matches
    Parket.write(@out, schema: SCHEMA) do |w|
      w.append_rows(ROWS)
      stage = files

      assert_equal 1, stage.size
      assert_match STAGE, stage[0]
      assert_equal Process.pid, stage[0][STAGE, 1].to_i
      assert_empty Dir.glob("*.parquet", base: @dir)
      assert_empty Dir.glob("**/*.parquet", base: @dir)
      assert_empty Dir.glob("*", base: @dir)
      assert_empty Dir[File.join(@dir, "*.parquet")]
      refute(stage.any? { |name| File.fnmatch("*.parquet", name, File::FNM_DOTMATCH) })
    end

    assert_equal ["out.parquet"], files
    assert_equal ["out.parquet"], Dir.glob("*.parquet", base: @dir)
  end

  def test_two_writers_of_one_destination_have_two_stages
    first = Parket.write(@out, schema: SCHEMA)
    second = Parket.write(@out, schema: SCHEMA)

    assert_equal 2, files.grep(STAGE).size
    first << [1, "first"]
    second << [2, "second"]
    first.close

    assert_equal [[1, "first"]], read_rows
    second.close

    assert_equal [[2, "second"]], read_rows
    assert_equal ["out.parquet"], files
  end

  # A name too long to add to is staged under a short one.
  def test_a_long_name_is_staged_under_a_short_one
    long = File.join(@dir, "#{"n" * 240}.parquet")
    Parket.write(long, schema: SCHEMA) do |w|
      w << ROWS[0]

      assert_equal 1, files.size
      assert_match(/\A\.parket\.#{Process.pid}\.\d+\.tmp\z/, files[0])
    end

    assert_equal [File.basename(long)], files
    assert_equal [ROWS[0]], read_rows(long)
  end

  def test_a_new_file_has_the_mode_of_any_new_file
    Parket.write(@out, schema: SCHEMA) { |w| w << ROWS[0] }

    assert_equal 0o666 & ~File.umask, File.stat(@out).mode & 0o777
  end

  # A file that is there is replaced when the new one is complete, not
  # before, and the new one takes over its mode.
  def test_a_file_that_was_there_is_replaced_at_close_and_its_mode_kept
    [0o600, 0o644, 0o444].each do |mode|
      Parket.write(@out, schema: SCHEMA) { |w| w << [0, "old"] }
      File.chmod(mode, @out)
      Parket.write(@out, schema: SCHEMA) do |w|
        w.append_rows(ROWS)

        assert_equal [[0, "old"]], read_rows
      end

      assert_equal ROWS, read_rows
      assert_equal mode, File.stat(@out).mode & 0o777
      assert_equal ["out.parquet"], files
      File.chmod(0o644, @out)
    end
  end

  # A reader that has the old file open goes on reading the old file.
  def test_a_reader_of_the_replaced_file_keeps_its_file
    Parket.write(@out, schema: SCHEMA) { |w| w << [0, "old"] }
    Parket.open(@out) do |f|
      Parket.write(@out, schema: SCHEMA) { |w| w.append_rows(ROWS) }

      assert_equal [[0, "old"]], f.each_row(as: :array).to_a
    end
    assert_equal ROWS, read_rows
  end

  def test_a_destination_that_is_a_symbolic_link_is_followed
    target = File.join(@dir, "target.parquet")
    Dir.mkdir(File.join(@dir, "links"))
    absolute = File.join(@dir, "links", "absolute.parquet")
    relative = File.join(@dir, "links", "relative.parquet")
    chained = File.join(@dir, "links", "chained.parquet")
    File.symlink(target, absolute)
    File.symlink("../target.parquet", relative)
    File.symlink("relative.parquet", chained)
    [absolute, relative, chained].each_with_index do |link, index|
      file = Parket.write(link, schema: SCHEMA) do |w|
        w << [index, "through a link"]

        assert_equal 1, files.grep(/\A\.target\.parquet\.\d+\.\d+\.tmp\z/).size
      end

      assert_equal link, file.path
      assert File.symlink?(link)
      refute File.symlink?(target)
      assert_equal [[index, "through a link"]], read_rows(target)
      assert_equal %w[links target.parquet], files
      assert_equal 3, Dir.children(File.join(@dir, "links")).size
    end
  end

  def test_a_link_to_nothing_is_written_through
    link = File.join(@dir, "link.parquet")
    File.symlink("missing.parquet", link)
    Parket.write(link, schema: SCHEMA) { |w| w << ROWS[0] }

    assert File.symlink?(link)
    assert_equal [ROWS[0]], read_rows(File.join(@dir, "missing.parquet"))
  end

  # --- destinations ----------------------------------------------------

  def test_a_pathname_is_a_path
    file = Parket.write(Pathname.new(@out), schema: SCHEMA) { |w| w << ROWS[0] }

    assert_equal @out, file.path
    assert_instance_of String, file.path
    assert_equal [ROWS[0]], read_rows
  end

  def test_a_path_is_taken_as_its_bytes_and_copied
    path = +File.join(@dir, "名前 🦀.parquet")
    writer = Parket.write(path, schema: SCHEMA)
    path << "changed"
    writer << ROWS[0]
    writer.close

    assert_equal ["名前 🦀.parquet"], files
    assert_equal File.join(@dir, "名前 🦀.parquet"), writer.path
    assert_equal Encoding::UTF_8, writer.path.encoding
  end

  def test_a_relative_path
    Dir.chdir(@dir) do
      Parket.write("relative.parquet", schema: SCHEMA) do |w|
        w << ROWS[0]

        assert_equal 1, files.grep(/\A\.relative\.parquet\.\d+\.\d+\.tmp\z/).size
      end
    end

    assert_equal ["relative.parquet"], files
  end

  def test_a_directory_that_does_not_exist
    missing = File.join(@dir, "missing", "out.parquet")
    error = assert_raises(Errno::ENOENT) { Parket.write(missing, schema: SCHEMA) { flunk "the block ran" } }

    assert_equal "No such file or directory - #{missing}", error.message
    assert_empty files
  end

  def test_a_destination_that_is_a_directory
    [@dir, "#{@dir}/", File.join(@dir, "."), File.join(@dir, "sub", "..")].each do |directory|
      Dir.mkdir(File.join(@dir, "sub")) unless Dir.exist?(File.join(@dir, "sub"))
      error = assert_raises(Errno::EISDIR) { Parket.write(directory, schema: SCHEMA) { flunk "the block ran" } }

      assert_equal "Is a directory - #{directory}", error.message
      assert_equal ["sub"], files
    end
  end

  def test_a_destination_that_is_no_path
    {
      nil => "NilClass", 5 => "Integer", :sym => "Symbol", ["a"] => "Array", StringIO.new => "StringIO",
      $stdout => "IO", Object.new => "Object"
    }.each do |destination, name|
      error = assert_raises(TypeError) { Parket.write(destination, schema: SCHEMA) { flunk "the block ran" } }

      assert_equal "cannot write to #{name}: expected a String path or an object that responds to to_path",
                   error.message
    end
    File.open(File.join(@dir, "held"), "w") do |file|
      assert_raises(TypeError) { Parket.write(file, schema: SCHEMA) }
    end
    Tempfile.create("parket", @dir) do |file|
      assert_raises(TypeError) { Parket.write(file, schema: SCHEMA) }
    end
    # A File behind a delegator, which has a path and is no path.
    held = Tempfile.new("parket", @dir)
    error = assert_raises(TypeError) { Parket.write(held, schema: SCHEMA) }

    assert_equal "cannot write to Tempfile: expected a String path or an object that responds to to_path",
                 error.message
    assert_equal 0, File.size(held.path)
    held.close!
    assert_raises(TypeError) { Parket.write(BasicObject.new, schema: SCHEMA) }
    assert_equal "path contains a null byte",
                 assert_raises(ArgumentError) { Parket.write("#{@out}\0x", schema: SCHEMA) }.message
    assert_raises(ArgumentError) { Parket.write(schema: SCHEMA) }
    assert_empty files - ["held"]
  end

  def test_a_file_cannot_be_written_without_a_schema
    assert_equal "missing keyword: :schema", assert_raises(ArgumentError) { Parket.write(@out) }.message
    { nil => "NilClass", [] => "Array", "id: int64" => "String", 5 => "Integer" }.each do |schema, name|
      error = assert_raises(TypeError) { Parket.write(@out, schema:) { flunk "the block ran" } }

      assert_equal "schema must be a Parket::Schema or a Hash of column name to type, got #{name}", error.message
    end
    assert_raises(ArgumentError) { Parket.write(@out, schema: {}) }
    assert_raises(ArgumentError) { Parket.write(@out, schema: { id: :int99 }) }
    assert_raises(Parket::UnsupportedError) { Parket.write(@out, schema: { id: "list<int32>" }) }
    assert_empty files
  end

  # The types that have a place in a schema and that this writer has no
  # way to take values for yet: said when the writer is opened.
  def test_the_types_the_writer_takes_no_values_for
    {
      "date" => "date", "uuid" => "uuid", "timestamp(us, UTC)" => "timestamp", "timestamp(ms)" => "timestamp",
      "time(ns)" => "time", "time(ms) not null" => "time", "decimal(9, 2)" => "decimal",
      "decimal(18, 0)" => "decimal", "decimal(38, 10) not null" => "decimal", "fixed_binary(4)" => "fixed_binary"
    }.each do |type, kind|
      error = assert_raises(Parket::UnsupportedError) do
        Parket.write(@out, schema: { id: :int64, value: type }) { flunk "the block ran" }
      end

      assert_equal %(column "value": #{type.inspect}: parket cannot write #{kind} columns), error.message
      assert_empty files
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
  def test_a_write_that_fails_is_raised_once_and_leaves_nothing
    script = <<~'RUBY'
      require "parket"
      out = ARGV[0]
      Signal.trap("XFSZ", "IGNORE")
      Process.setrlimit(Process::RLIMIT_FSIZE, 64 * 1024)
      rows = Array.new(20_000) { |index| [index, "name-#{index}-#{index.hash}"] }
      writer = Parket.write(out, schema: { id: "int64 not null", name: :string }, compression: :uncompressed,
                                 threads: Integer(ARGV[1]))
      begin
        10.times { writer.append_rows(rows) }
        writer.close
        puts "no error"
      rescue SystemCallError => error
        puts error.class, error.message == "File too large - #{out}"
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
    RUBY
    # Whoever writes the row group that does not fit, the thread that
    # appends or an encoder thread, the error is the one of the file,
    # raised by the append or the close that comes next.
    [0, 1, 4].each do |threads|
      output, status = run_ruby(script, @out, threads)

      assert_predicate status, :success?, output
      failed = "writer failed: Errno::EFBIG: File too large (os error 27)"
      assert_equal ["Errno::EFBIG", "true", "true", "true", "true", failed, failed, failed, failed, "nil", "[]", "0"],
                   output.lines(chomp: true), "#{threads} threads"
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

  # --- encoder threads -------------------------------------------------

  ONE_HAND_OFF = 16_384

  # A file of less than a hand-off is encoded by the thread that closes
  # it: starting a thread and waiting for it would take longer than the
  # file. So is every file of a writer without threads.
  def test_a_small_file_and_a_file_without_threads_start_no_thread
    rows = Array.new(ONE_HAND_OFF + 1) { |index| [index, "name-#{index}"] }
    with_tuning(inline_close: true, queue_bytes: 8 << 20) do
      assert_equal 0, threads_started { Parket.write(@out, schema: SCHEMA, threads: 4) { |w| w.append_rows(ROWS) } }
      started = threads_started do
        Parket.write(@out, schema: SCHEMA, threads: 4) { |w| w.append_rows(rows.first(ONE_HAND_OFF - 1)) }
      end

      assert_equal 0, started
      assert_equal 0, threads_started { Parket.write(@out, schema: SCHEMA, threads: 0) { |w| w.append_rows(rows) } }
      # One for the hand-off, and one more for the row that the close
      # hands off if it finds the first still at work.
      started = threads_started { Parket.write(@out, schema: SCHEMA, threads: 4) { |w| w.append_rows(rows) } }

      assert_includes 1..2, started
      assert_equal rows, read_rows
    end
  end

  # A hand-off that finds no thread idle starts one more, up to as many
  # as the writer may have, and never more than there can be column
  # chunks in the making: two columns in four row groups.
  def test_threads_are_started_as_hand_offs_find_none_idle
    rows = Array.new(4000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 8, inline_close: true, queue_bytes: 8 << 20, open_groups: 4) do
      { 1 => 1..1, 2 => 1..2, 4 => 1..4, 5000 => 1..8 }.each do |threads, expected|
        started = threads_started do
          Parket.write(@out, schema: SCHEMA, threads:, row_group_rows: 64) { |w| w.append_rows(rows) }
        end

        assert_includes expected, started, "#{threads} threads"
        assert_equal rows, read_rows
      end
    end
  end

  # Where the operating system has no thread to give, the thread that
  # appends encodes, as if none had been asked for.
  def test_a_writer_that_gets_no_thread_writes_the_file_itself
    rows = Array.new(1000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 8, spawn: false, inline_close: false) do
      started = threads_started do
        file = Parket.write(@out, schema: SCHEMA, threads: 4, row_group_rows: 64) { |w| w.append_rows(rows) }

        assert_equal 16, file.num_row_groups
      end

      assert_equal 0, started
      assert_equal rows, read_rows
    end
  end

  # A writer that has returned from its close or its abort has no thread
  # left at work, and one that the GC collects neither.
  def test_a_writer_that_is_over_leaves_no_thread
    rows = Array.new(1000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 8, inline_close: false) do
      idle = idle_extension_threads
      writer = Parket.write(@out, schema: SCHEMA, threads: 3, row_group_rows: 64)
      writer.append_rows(rows)

      assert_operator Parket.__send__(:_live_workers), :>, idle
      writer.close

      assert_operator Parket.__send__(:_live_workers), :<=, idle
      writer = Parket.write(@out, schema: SCHEMA, threads: 3, row_group_rows: 64)
      writer.append_rows(rows)
      writer.abort

      assert_operator Parket.__send__(:_live_workers), :<=, idle
      Thread.new do
        forgotten = Parket.write(@out, schema: SCHEMA, threads: 3, row_group_rows: 64)
        forgotten.append_rows(rows)
      end.join

      assert_operator Parket.__send__(:_live_workers), :>, idle
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      while Parket.__send__(:_live_workers) > idle && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        GC.start
        sleep 0.001
      end

      assert_operator Parket.__send__(:_live_workers), :<=, idle
      assert_equal ["out.parquet"], files
    end
  end

  # While a writer waits for its encoder threads it is still in its
  # call: whoever else appends to it, closes it or aborts it is told that
  # it is in use, and whoever only looks gets an answer.
  def test_a_writer_that_waits_is_in_use_and_answers
    rows = Array.new(40) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 4, sink_delay: 3000, queue_bytes: 1, inline_close: true) do
      writer = nil
      thread = Thread.new do
        Parket.write(@out, schema: SCHEMA, threads: 1, row_group_rows: 4) do |w|
          writer = w
          w.append_rows(rows)
        end
      end
      thread.report_on_exception = false
      Thread.pass until thread.status == "sleep" || !thread.alive?

      assert_equal "sleep", thread.status
      [-> { writer << [-1, "intruder"] }, -> { writer.append_rows([[-1, "intruder"]]) },
       -> { writer.append_batch([[-1], ["intruder"]]) }, -> { writer.close }, -> { writer.abort }].each do |call|
        error = assert_raises(Parket::Error) { call.call }

        assert_equal "writer is in use", error.message
        assert_instance_of Parket::Error, error
      end
      # Two hand-offs are with the thread, and the third is waiting.
      assert_equal 12, writer.num_rows
      refute_predicate writer, :closed?
      assert_equal @out, writer.path
      assert_equal "#<Parket::Writer path=#{@out.inspect} rows=12>", writer.inspect
      assert_equal "sleep", thread.status
      thread.kill.join

      assert_predicate writer, :closed?
      assert_equal "#<Parket::Writer path=#{@out.inspect} rows=12 (aborted)>", writer.inspect
      assert_empty files
    end
  end

  # --- one writer, two callers -----------------------------------------

  # The accessors that only look answer whenever they are asked, also
  # from another thread in the middle of an append.
  def test_the_accessors_answer_from_another_thread_during_an_append
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 64) do
      writer = Parket.write(@out, schema: SCHEMA, metadata: { "k" => "v" })
      done = false
      seen = []
      watcher = Thread.new do
        until done
          seen << [writer.num_rows, writer.closed?, writer.path, writer.schema.size, writer.metadata, writer.inspect]
          Thread.pass
        end
      end
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      # A count that is no multiple of an append was read while one ran.
      until seen.any? { |count, *| (count % rows.size).positive? }
        flunk "no thread got a turn during an append" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        writer.append_rows(rows)
      end
      done = true
      watcher.join
      writer.abort

      assert(seen.all? { |count, *rest| count.is_a?(Integer) && rest[0, 4] == [false, @out, 2, { "k" => "v" }] })
      assert(seen.all? { |count, *, inspect| inspect == "#<Parket::Writer path=#{@out.inspect} rows=#{count}>" })
      assert_equal seen.map(&:first).sort, seen.map(&:first)
    end
  end

  # A second thread that appends while a call is under way is told that
  # the writer is in use, and the call goes on. Between two calls its
  # append goes through like any other.
  def test_a_second_thread_cannot_append_to_a_writer_that_is_in_a_call
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 64) do
      writer = Parket.write(@out, schema: SCHEMA)
      done = false
      refused = []
      added = 0
      intruder = Thread.new do
        calls = [-> { writer << [-1, "intruder"] }, -> { writer.append_rows([[-1, "intruder"]]) },
                 -> { writer.append_batch([[-1], ["intruder"]]) }]
        until done
          calls.each do |call|
            call.call
            added += 1
          rescue Parket::Error => error
            refused << error
          end
          Thread.pass
        end
      end
      appended = 0
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      until refused.size >= 3
        flunk "no thread got a turn during an append" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        writer.append_rows(rows)
        appended += rows.size
      end
      done = true
      intruder.join

      assert_equal ["writer is in use"], refused.map(&:message).uniq
      assert_equal [Parket::Error], refused.map(&:class).uniq
      assert_equal appended + added, writer.close.num_rows
      Parket.open(@out) { |f| assert_equal added, f.column("id").to_a.count(-1) }
    end
  end

  # Ruby code that runs inside an append, here a signal handler, finds
  # the writer in use whatever it asks of it but to look.
  def test_a_call_made_from_inside_an_append_finds_the_writer_in_use
    rows = Array.new(20_000) { |index| [index, "name-#{index}"] }
    with_tuning(handoff_rows: 64) do
      writer = Parket.write(@out, schema: SCHEMA)
      inside = false
      outcomes = nil
      previous = Signal.trap("USR1") do
        next unless inside && outcomes.nil?

        outcomes = [-> { writer << ROWS[0] }, -> { writer.append_rows(ROWS) }, -> { writer.close },
                    -> { writer.abort }, -> { writer.num_rows.positive? }, -> { writer.closed? }].map do |call|
          call.call
        rescue Parket::Error => error
          "#{error.class}: #{error.message}"
        end
      end
      sender = Thread.new do
        while outcomes.nil?
          Process.kill("USR1", Process.pid)
          sleep 0.002
        end
      end
      appended = 0
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      while outcomes.nil?
        flunk "no signal arrived during an append" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        inside = true
        writer.append_rows(rows)
        inside = false
        appended += rows.size
      end
      sender.join
      Signal.trap("USR1", previous || "DEFAULT")
      in_use = "Parket::Error: writer is in use"

      assert_equal [in_use, in_use, in_use, in_use, true, false], outcomes
      assert_equal appended, writer.close.num_rows
    end
  end

  # --- writers and readers together ------------------------------------

  def test_a_writer_inside_a_scan_of_a_reader
    copy = File.join(@dir, "copy.parquet")
    Parket.open(fixture("gen", "readme.parquet")) do |f|
      file = Parket.write(copy, schema: f.schema, row_group_rows: 300) do |w|
        f.each_row(as: :array) { |row| w << row }
      end

      assert_equal 1000, file.num_rows
      assert_equal f.each_row(as: :array).to_a, read_rows(copy)
    end
  end

  def test_a_scan_left_from_inside_a_write_gives_the_file_up
    Parket.open(fixture("gen", "readme.parquet")) do |f|
      result = Parket.write(@out, schema: f.schema) do |w|
        f.each_batch(size: 100) do |columns|
          w.append_batch(columns)
          break :enough if w.num_rows >= 300
        end
      end

      # Batches of 100 from row groups of 250: 100, 100, 50 and 100.
      assert_instance_of Parket::WrittenFile, result
      assert_equal 350, result.num_rows
      # A break out of the write, and then out of the scan around it.
      left = f.each_row(as: :array) do |row|
        inner = Parket.write(File.join(@dir, "other.parquet"), schema: f.schema) do |w|
          w << row
          break :left
        end
        break inner
      end

      assert_equal :left, left
    end
    assert_equal ["out.parquet"], files
    assert_equal 350, read_rows.size
  end

  def test_a_file_read_while_another_is_written_from_it
    first = File.join(@dir, "first.parquet")
    Parket.write(first, schema: SCHEMA, row_group_rows: 3) { |w| w.append_rows(ROWS) }
    Parket.open(first) do |f|
      Parket.write(@out, schema: f.schema) do |w|
        f.row_groups.each { |group| f.each_batch(row_groups: group.index) { |columns| w.append_batch(columns) } }
      end
    end

    assert_equal ROWS, read_rows
  end

  # --- a forked process ------------------------------------------------

  # The file belongs to the process that opened it. A process forked
  # from it can neither write it nor remove it.
  def test_a_forked_process_cannot_write_the_file_of_its_parent
    skip "this platform cannot fork" unless Process.respond_to?(:fork)

    with_tuning(handoff_rows: 4) do
      writer = Parket.write(@out, schema: SCHEMA)
      writer.append_rows(ROWS)
      reader, pipe = IO.pipe
      child = fork do
        reader.close
        outcomes = [-> { writer.append_rows(ROWS) }, -> { writer.close }].map do |call|
          call.call
          "no error"
        rescue Parket::Error => error
          "#{error.class}: #{error.message}"
        end
        outcomes << writer.abort.inspect << Dir.children(@dir).grep(STAGE).size.to_s
        pipe.puts(outcomes)
        pipe.close
        exit!(0)
      end
      pipe.close
      output = reader.read.lines(chomp: true)
      Process.wait(child)
      refused = "Parket::Error: this writer was opened in process #{Process.pid}, and a process forked from it " \
                "cannot write its file; open a writer in this process"

      assert_equal [refused, refused, "nil", "1"], output
      assert_equal 1, files.grep(STAGE).size
      writer << [10, "ten"]
      writer.close
    end

    assert_equal ROWS + [[10, "ten"]], read_rows
    assert_equal ["out.parquet"], files
  end
end
