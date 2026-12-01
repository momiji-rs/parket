# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "pathname"
require "stringio"
require "tempfile"
require "tmpdir"

# Where a file goes: a path, which is written under another name and
# renamed; a File, which is written through its descriptor; an IO, which
# is given the file by its `write`; and `fsync:` for each of them.
class WriteSinkTest < Minitest::Test
  SCHEMA = { id: "int64 not null", name: :string }.freeze
  ROWS = Array.new(10) { |index| [index, "name-#{index}"] }.freeze

  # Rows for a file of several row groups, each of some kilobytes.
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
  # Named in UTF-8 whatever the locale is: under LANG=C Ruby hands file
  # names back as US-ASCII, and a name with other characters in it then
  # equals no literal of this file.
  def files
    Dir.children(@dir, encoding: "UTF-8").sort
  end

  # The name of a file being written: its destination with a dot before
  # it, and the process, a counter and ".tmp" after it.
  STAGE = /\A\.out\.parquet\.(\d+)\.\d+\.tmp\z/

  # The bytes of the file that MANY makes when it is written to a path
  # with +options+: what every other destination is to be given.
  def reference(**options)
    path = File.join(@dir, "reference.parquet")
    Parket.write(path, schema: SCHEMA, **options) { |w| w.append_rows(MANY) }
    File.binread(path)
  ensure
    FileUtils.rm_f(path)
  end

  # An object with nothing but `write`, which keeps what it is given,
  # and which threads gave it.
  class Taker
    attr_reader :chunks, :threads

    def initialize(&write)
      @chunks = []
      @threads = []
      @write = write
    end

    def write(bytes)
      @chunks << bytes
      @threads |= [Thread.current]
      @write ? @write.call(bytes) : bytes.bytesize
    end

    def bytes = @chunks.join
  end

  # What is in +bytes+ is no Parquet file to a reader.
  def assert_no_file(bytes, message = nil)
    assert_raises(Parket::FormatError, message) { Parket.open(StringIO.new(bytes)) { nil } }
    refute bytes.end_with?("PAR1") && bytes.bytesize > 8, message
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

  # A name too long to add to is staged under a short one: this one has
  # 250 bytes, and a name may have 255.
  def test_a_long_name_is_staged_under_a_short_one
    long = File.join(@dir, "#{"n" * 242}.parquet")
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

  # --- a path ----------------------------------------------------------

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

  # A stage is there while the file is written and at no other time: not
  # after a close, an abort, a block that was left, or a refused option.
  def test_no_file_is_left_beside_the_destination
    Parket.write(@out, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_equal ["out.parquet"], files
    Parket.write(@out, schema: SCHEMA, &:abort)
    assert_raises(IOError) { Parket.write(@out, schema: SCHEMA) { raise IOError, "left" } }
    writer = Parket.write(@out, schema: SCHEMA)
    writer.append_rows(ROWS)

    assert_equal 2, files.size
    writer.abort
    assert_raises(ArgumentError) { Parket.write(@out, schema: SCHEMA, compression: :lz4) }
    assert_raises(TypeError) { Parket.write(@out, schema: SCHEMA, fsync: nil) }

    assert_equal ["out.parquet"], files
    assert_equal ROWS, read_rows
  end

  # A Tempfile that is closed is the name it had, like a Pathname, as it
  # is to a reader: its file is replaced.
  def test_a_closed_tempfile_is_its_path
    held = Tempfile.new(["parket", ".parquet"], @dir)
    held.close
    file = Parket.write(held, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_equal held.path, file.path
    assert_equal ROWS, read_rows(held.path)
    assert_equal [File.basename(held.path)], files
    # Also when its file is gone: a new one takes the name.
    path = held.path
    held.close!

    assert_empty files
    Parket.write(held, schema: SCHEMA) { |w| w << ROWS[0] }

    assert_equal [ROWS[0]], read_rows(path)
  end

  # --- fsync for a path ------------------------------------------------

  def test_a_path_that_is_synced
    file = Parket.write(@out, schema: SCHEMA, fsync: true, row_group_rows: 1000) { |w| w.append_rows(MANY) }

    assert_equal [3000, 3], [file.num_rows, file.num_row_groups]
    assert_equal MANY, read_rows
    assert_equal ["out.parquet"], files
    assert_equal reference(row_group_rows: 1000), File.binread(@out)
  end

  # What the C library calls EIO: "Input/output error" in glibc and on
  # macOS, "I/O error" in musl. Ruby and Rust both ask it.
  EIO = Errno::EIO.new.message.freeze

  # The file is synced before it is given its name: a sync that fails
  # leaves nothing at the destination, and what was there.
  def test_a_file_whose_sync_fails_is_not_published
    Parket.write(@out, schema: SCHEMA) { |w| w << [0, "old"] }
    with_tuning(fault: 1) do
      writer = Parket.write(@out, schema: SCHEMA, fsync: true)
      writer.append_rows(ROWS)
      error = assert_raises(Errno::EIO) { writer.close }

      assert_equal "#{EIO} - #{@out}", error.message
      assert_equal "#<Parket::Writer path=#{@out.inspect} rows=10 (failed)>", writer.inspect
      assert_equal "writer failed: Errno::EIO: #{EIO} (os error 5)",
                   assert_raises(Parket::ClosedError) { writer.close }.message
      assert_raises(Errno::EIO) { Parket.write(@out, schema: SCHEMA, fsync: true) { |w| w.append_rows(ROWS) } }
      # Without the option nothing is synced, and nothing fails.
      Parket.write(File.join(@dir, "unsynced.parquet"), schema: SCHEMA) { |w| w.append_rows(ROWS) }
    end

    assert_equal %w[out.parquet unsynced.parquet], files
    assert_equal [[0, "old"]], read_rows
  end

  # The directory is synced after the rename. If that fails, the file is
  # in place all the same, and the writer closed: the error is the only
  # thing that is left to say.
  def test_a_directory_whose_sync_fails_leaves_the_file_in_place
    with_tuning(fault: 2) do
      writer = Parket.write(@out, schema: SCHEMA, fsync: true, metadata: { "k" => "v" })
      writer.append_rows(ROWS)
      error = assert_raises(Errno::EIO) { writer.close }

      assert_equal "#{EIO} - #{@dir}", error.message
      assert_predicate writer, :closed?
      assert_equal "#<Parket::Writer path=#{@out.inspect} rows=10 (closed)>", writer.inspect
      assert_equal ROWS, read_rows
      file = writer.close

      assert_equal [@out, 10, File.size(@out)], [file.path, file.num_rows, file.bytesize]
      assert_equal({ "k" => "v" }, file.metadata)
      Parket.open(@out) { |f| assert_equal file.metadata, f.metadata }
      assert_same file, writer.close
      assert_nil writer.abort
      assert_raises(Parket::ClosedError) { writer << ROWS[0] }
      # The block form raises it as well, and leaves the file.
      other = File.join(@dir, "other.parquet")
      assert_raises(Errno::EIO) { Parket.write(other, schema: SCHEMA, fsync: true) { |w| w.append_rows(ROWS) } }

      assert_equal ROWS, read_rows(other)
    end

    assert_equal %w[other.parquet out.parquet], files
  end

  # --- a File ----------------------------------------------------------

  # A File is written where it is, through its descriptor: it has the
  # bytes a path would have, is at their end, and is still open.
  def test_a_file_is_written_through_its_descriptor
    expected = reference(row_group_rows: 1000)
    [0, 4].each do |threads|
      File.open(@out, "w+") do |held|
        written = Parket.write(held, schema: SCHEMA, row_group_rows: 1000, threads:) do |w|
          assert_nil w.path
          assert_equal "#<Parket::Writer path=nil rows=0>", w.inspect
          w.append_rows(MANY)
        end

        assert_nil written.path
        assert_equal [3000, 3, expected.bytesize], [written.num_rows, written.num_row_groups, written.bytesize]
        assert_equal "#<Parket::WrittenFile path=nil rows=3000 row_groups=3 bytes=#{expected.bytesize}>", written.inspect
        refute_predicate held, :closed?
        assert_equal expected.bytesize, held.pos
        held.rewind

        assert_equal expected, held.read.b
        # The File reads back as the file it is, and so does its name.
        Parket.open(held) { |f| assert_equal MANY, f.each_row(as: :array).to_a }
      end

      assert_equal MANY, read_rows
      assert_equal ["out.parquet"], files
    end
  end

  # No method of the File is called for the bytes: it is the descriptor
  # that is written to.
  def test_no_method_of_a_file_is_called_to_write_it
    quiet = Class.new(File) do
      def write(*) = raise(NotImplementedError, "write was called")
      def syswrite(*) = raise(NotImplementedError, "syswrite was called")
      def <<(*) = raise(NotImplementedError, "<< was called")
    end
    quiet.open(@out, "w") { |held| Parket.write(held, schema: SCHEMA) { |w| w.append_rows(ROWS) } }

    assert_equal ROWS, read_rows
  end

  # A Tempfile is a File behind a delegator: its open descriptor is
  # what is written to, whatever has become of its name.
  def test_a_tempfile_is_a_file
    held = Tempfile.new("parket", @dir)
    path = held.path
    file = Parket.write(held, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_nil file.path
    assert_equal [path].map { |name| File.basename(name) }, files
    assert_equal File.size(path), held.pos
    assert_equal ROWS, read_rows(path)
    held.close!
    # One whose name is gone is still its file.
    unlinked = Tempfile.new("parket", @dir)
    unlinked.unlink
    Parket.write(unlinked, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_empty files
    Parket.open(unlinked) { |f| assert_equal ROWS, f.each_row(as: :array).to_a }
    unlinked.close
    # And so is the File that Tempfile.create gives.
    Tempfile.create("parket", @dir) do |created|
      Parket.write(created, schema: SCHEMA) { |w| w.append_rows(ROWS) }

      assert_equal ROWS, read_rows(created.path)
    end
  end

  # What Ruby still holds of an earlier write is in the file before the
  # writer looks at it.
  def test_a_file_is_flushed_before_it_is_looked_at
    File.open(@out, "w") do |held|
      held.write("pending")

      assert_equal 0, File.size(@out)
      error = assert_raises(ArgumentError) { Parket.write(held, schema: SCHEMA) { flunk "the block ran" } }

      assert_match(/\Athe File is not empty: it holds 7 bytes; /, error.message)
    end
    assert_equal "pending", File.read(@out)
  end

  def test_a_file_that_is_not_open_for_writing
    File.write(@out, "")
    File.open(@out, "r") do |held|
      error = assert_raises(IOError) { Parket.write(held, schema: SCHEMA) { flunk "the block ran" } }

      assert_equal "not opened for writing", error.message
    end
    # That comes first: a file that could not be written is not looked
    # into.
    File.write(@out, "something")
    File.open(@out, "r") { |held| assert_raises(IOError) { Parket.write(held, schema: SCHEMA) } }
    closed = File.open(@out, "w")
    closed.close
    error = assert_raises(IOError) { Parket.write(closed, schema: SCHEMA) { flunk "the block ran" } }

    assert_equal "closed stream", error.message
    assert_equal ["out.parquet"], files
  end

  # A Parquet file is the whole file: its footer counts from the first
  # byte. A File that holds anything, or is anywhere but at its start, is
  # refused before the block runs, and is as it was.
  def test_a_file_that_is_not_empty_is_refused
    whole = "a Parquet file is the whole file"
    File.write(@out, "0123456789")
    %w[r+ a a+].each do |mode|
      File.open(@out, mode) do |held|
        error = assert_raises(ArgumentError, mode) { Parket.write(held, schema: SCHEMA) { flunk "the block ran" } }

        assert_equal "the File is not empty: it holds 10 bytes; #{whole}: truncate it, or pass a path", error.message
      end
    end
    assert_equal "0123456789", File.read(@out)
    # Empty, and not at its start.
    File.open(@out, "w") do |held|
      held.seek(4096)
      error = assert_raises(ArgumentError) { Parket.write(held, schema: SCHEMA) { flunk "the block ran" } }

      assert_equal "the File is not empty: it is at offset 4096; #{whole}: rewind and truncate it, or pass a path",
                   error.message
      assert_equal [4096, 0], [held.pos, File.size(@out)]
      held.rewind
      Parket.write(held, schema: SCHEMA) { |w| w.append_rows(ROWS) }
    end
    assert_equal ROWS, read_rows
    assert_equal ["out.parquet"], files
  end

  # A Tempfile that was written, rewound and given again still holds the
  # first file. Truncated as well, it is empty, and takes the second.
  def test_a_tempfile_that_is_used_again
    held = Tempfile.new("parket", @dir)
    Parket.write(held, schema: SCHEMA) { |w| w.append_rows(MANY) }
    first = File.binread(held.path)
    held.rewind
    error = assert_raises(ArgumentError) { Parket.write(held, schema: SCHEMA) { flunk "the block ran" } }

    assert_equal "the File is not empty: it holds #{first.bytesize} bytes; a Parquet file is the whole file: " \
                 "truncate it, or pass a path", error.message
    assert_equal first, File.binread(held.path)
    held.truncate(0)
    Parket.write(held, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_equal ROWS, read_rows(held.path)
    assert_operator File.size(held.path), :<, first.bytesize
  ensure
    held&.close!
  end

  # Something else that writes to the File while the writer does moves
  # everything the footer would point at: it gets no footer.
  def test_a_file_that_something_else_writes_to_gets_no_footer
    { "written to" => ->(held) { held.syswrite("xyz") }, "moved" => ->(held) { held.seek(0) },
      "truncated" => ->(held) { held.truncate(4) } }.each do |what, meddle|
      File.open(@out, "w+") do |held|
        # Two row groups are in the File when it is meddled with.
        writer = with_tuning(handoff_rows: 4, grid_rows: 1) do
          Parket.write(held, schema: SCHEMA, row_group_rows: 4, threads: 0)
        end
        writer.append_rows(ROWS.first(8))

        assert_operator held.pos, :>, 100
        meddle.call(held)
        error = assert_raises(IOError, what) { writer.close }

        assert_match(/\Athe File was written to, moved or truncated by something else while/, error.message, what)
        assert_predicate writer, :closed?
        assert_match(/\Awriter failed: IOError: the File was written to/,
                     assert_raises(Parket::ClosedError) { writer.close }.message)
      end
      assert_no_file File.binread(@out), what
    end
  end

  # The File is the caller's, and stays open; the writer has a
  # descriptor of its own, and goes on when the caller closes the File.
  def test_a_file_that_its_owner_closes_is_written_all_the_same
    held = File.open(@out, "w")
    writer = Parket.write(held, schema: SCHEMA, row_group_rows: 1000)
    writer.append_rows(MANY.first(1500))
    held.close
    writer.append_rows(MANY.drop(1500))
    writer.close

    assert_equal MANY, read_rows
  end

  # Giving a File up leaves it with what was written so far and no
  # footer. It is not a file a reader takes.
  def test_a_file_that_is_given_up_holds_no_parquet_file
    with_tuning(handoff_rows: 4, grid_rows: 1) do
      File.open(@out, "w") do |held|
        assert_nil(Parket.write(held, schema: SCHEMA, row_group_rows: 4, threads: 0) do |w|
          w.append_rows(ROWS)
          w.abort
        end)
        refute_predicate held, :closed?
        # Two row groups are in it, and it is at their end.
        assert_operator held.pos, :>, 100
        assert_equal File.size(@out), held.pos
      end
      assert_no_file File.binread(@out)
      File.open(@out, "w") do |held|
        left = catch(:out) do
          Parket.write(held, schema: SCHEMA, row_group_rows: 4, threads: 0) do |w|
            w.append_rows(ROWS)
            throw :out, :left
          end
        end

        assert_equal :left, left
        assert_operator held.pos, :>, 100
      end
      assert_no_file File.binread(@out)
    end
  end

  def test_a_file_that_is_synced
    File.open(@out, "w") do |held|
      Parket.write(held, schema: SCHEMA, fsync: true) { |w| w.append_rows(ROWS) }
    end

    assert_equal ROWS, read_rows
  end

  # A sync that fails comes after the footer, in a File that cannot be
  # taken back. The footer is: what is left is no Parquet file.
  def test_a_file_whose_sync_fails_loses_its_footer
    with_tuning(fault: 1) do
      File.open(@out, "w") do |held|
        writer = Parket.write(held, schema: SCHEMA, fsync: true)
        writer.append_rows(ROWS)
        error = assert_raises(Errno::EIO) { writer.close }

        assert_equal EIO, error.message
        assert_equal "#<Parket::Writer path=nil rows=10 (failed)>", writer.inspect
        assert_raises(Parket::ClosedError) { writer.close }
      end
    end
    assert_no_file File.binread(@out)
  end

  # A File that is no regular file cannot be written at an offset, nor
  # looked into: it is written to by its `write`, like any IO.
  def test_a_file_on_a_pipe_or_a_device_is_an_io
    File.open(File::NULL, "w") do |null|
      file = Parket.write(null, schema: SCHEMA) { |w| w.append_rows(ROWS) }

      assert_nil file.path
      assert_operator file.bytesize, :>, 8
    end
    skip "no named pipes on this platform" unless File.respond_to?(:mkfifo)

    fifo = File.join(@dir, "fifo")
    File.mkfifo(fifo)
    reader = Thread.new { File.binread(fifo) }
    File.open(fifo, "w") { |held| Parket.write(held, schema: SCHEMA) { |w| w.append_rows(MANY) } }

    assert_equal reference, reader.value
  end

  # --- an IO -----------------------------------------------------------

  # What a StringIO is given is the file a path gets, byte for byte, and
  # reads back from a StringIO.
  def test_a_string_io_holds_the_bytes_of_the_file
    [{}, { compression: :snappy, row_group_rows: 700 }, { compression: :uncompressed, statistics: false }].each do |options|
      expected = reference(**options)
      [0, 1, 4].each do |threads|
        with_tuning(inline_close: threads != 1) do
          io = StringIO.new
          file = Parket.write(io, schema: SCHEMA, threads:, **options) { |w| MANY.each_slice(701) { |rows| w.append_rows(rows) } }

          assert_nil file.path
          assert_equal expected.bytesize, file.bytesize
          assert_equal Encoding::BINARY, io.string.encoding
          assert_equal expected, io.string, [options, threads]
          assert_equal io.string.bytesize, io.pos
          Parket.open(StringIO.new(io.string)) do |f|
            assert_equal MANY, f.each_row(as: :array).to_a
            assert_equal file.row_groups, f.row_groups
            assert_equal file.schema, f.schema
          end
        end
      end
    end
  end

  # A StringIO that is not empty has the file after what it held: the
  # writer cannot look, and says so in its documentation.
  def test_a_string_io_is_appended_to
    io = StringIO.new(+"before")
    io.seek(0, IO::SEEK_END)
    Parket.write(io, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert io.string.start_with?("beforePAR1")
    Parket.open(StringIO.new(io.string.delete_prefix("before"))) { |f| assert_equal ROWS, f.each_row(as: :array).to_a }
  end

  # A file of less than four megabytes is one call of `write`, however
  # many row groups it has, with threads and without: every call lets go
  # of the GVL, which beside a busy thread is a tenth of a second. The
  # String is the call's own, in binary, and the caller's to keep.
  def test_a_small_file_is_one_call_of_write
    expected = reference(row_group_rows: 500, compression: :uncompressed)

    assert_equal 6, Parket.open(StringIO.new(expected)) { |f| f.row_groups.size }
    [[0, {}], [4, { handoff_rows: 100, inline_close: false }], [4, {}]].each do |threads, tuning|
      with_tuning(**tuning) do
        taker = Taker.new
        Parket.write(taker, schema: SCHEMA, row_group_rows: 500, compression: :uncompressed, threads:) do |w|
          MANY.each_slice(250) { |rows| w.append_rows(rows) }
        end

        assert_equal [expected], taker.chunks, [threads, tuning]
        assert_equal Encoding::BINARY, taker.chunks[0].encoding
        refute_predicate taker.chunks[0], :frozen?
        # The encoder threads are not Ruby's, and call nothing of it: the
        # call was made by the thread that appends.
        assert_equal [Thread.current], taker.threads
      end
    end
  end

  # A longer file is written whenever there is enough of it for a call:
  # the bytes say when, and neither the end of a row group nor an encoder
  # thread that waits for room. No call is for less, but the last, which
  # is for what is left and the footer; each gets a String of its own.
  def test_write_is_called_for_no_less_than_is_worth_a_call
    expected = reference(row_group_rows: 500, compression: :uncompressed)
    [[0, 2048, 4096], [2, 2048, 4096], [4, 3000, 3000], [4, 1500, 8192]].each do |threads, due, most|
      with_tuning(spill_bytes: most, drain_bytes: due, handoff_rows: 100, inline_close: threads.zero?) do
        taker = Taker.new
        Parket.write(taker, schema: SCHEMA, row_group_rows: 500, compression: :uncompressed, threads:) do |w|
          MANY.each_slice(250) { |rows| w.append_rows(rows) }
        end
        sizes = taker.chunks.map(&:bytesize)

        assert_equal expected, taker.bytes, [threads, due, most]
        assert_operator sizes.size, :>, 2, [threads, due, most]
        assert_operator sizes[0...-1].min, :>=, due, "#{[threads, due, most]}: #{sizes}"
        assert_operator sizes.max, :<=, most, "#{[threads, due, most]}: #{sizes}"
        assert_equal taker.chunks.size, taker.chunks.map(&:object_id).uniq.size
        assert taker.chunks[0].start_with?("PAR1")
        assert taker.chunks[-1].end_with?("PAR1")
        assert_equal [Thread.current], taker.threads
      end
    end
  end

  # With the sizes a writer has, a file of megabytes arrives in calls of
  # four to eight of them, and its end with the footer.
  def test_a_file_of_megabytes_is_a_call_for_every_few_of_them
    random = Random.new(7)
    blobs = Array.new(400) { [random.bytes(64 * 1024)] }
    [0, 4].each do |threads|
      taker = Taker.new
      file = Parket.write(taker, schema: { blob: "binary not null" }, compression: :uncompressed, threads:,
                                 row_group_bytes: 3 << 20) do |w|
        blobs.each_slice(16) { |rows| w.append_rows(rows) }
      end
      sizes = taker.chunks.map(&:bytesize)

      assert_equal file.bytesize, sizes.sum
      assert_operator file.bytesize, :>, 25 << 20
      assert_operator sizes[0...-1].min, :>=, 4 << 20, "#{threads}: #{sizes}"
      assert_operator sizes.max, :<=, 8 << 20, "#{threads}: #{sizes}"
      assert_includes 4..7, sizes.size, "#{threads}: #{sizes}"
      Parket.open(StringIO.new(taker.bytes)) { |f| assert_equal blobs, f.each_row(as: :array).to_a }
    end
  end

  # An encoder thread that finds no room for its bytes waits for the
  # thread that appends, which is told whenever there is enough to write,
  # also when that comes after a write during which the encoder thread
  # was already waiting. Told, and not left to find out: the waits of a
  # writer begin with the GVL held, for a time that is two seconds here
  # where it is five milliseconds, and a wait that nothing ends takes all
  # of it. One row group of megabytes, in pages that are no round size,
  # to an IO that takes its time.
  def test_the_thread_that_appends_is_told_of_every_write_that_is_due
    gc_stress_off
    previous = Parket.__send__(:_tuning, hold_us: 2_000_000)
    random = Random.new(7)
    blobs = Array.new(300) { [random.bytes(100_000)] }
    taker = Taker.new do |bytes|
      sleep 0.002
      bytes.bytesize
    end
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    file = Parket.write(taker, schema: { blob: "binary not null" }, compression: :uncompressed, threads: 2,
                               row_group_bytes: 1 << 40) do |w|
      blobs.each_slice(16) { |rows| w.append_rows(rows) }
    end
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

    assert_equal 1, file.num_row_groups
    assert_operator taker.chunks.size, :>=, 4
    assert_operator elapsed, :<, 1.5, "#{taker.chunks.size} calls of write in #{(elapsed * 1000).round} ms"
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # A row group larger than the writer keeps in memory for an IO arrives
  # in pieces of at most that much, from a thread and without one: an
  # encoder thread waits until the thread that appends has written.
  def test_write_is_called_with_pieces_of_a_large_row_group
    expected = reference(compression: :uncompressed)
    with_tuning(spill_bytes: 4096, drain_bytes: 2048, handoff_rows: 500) do
      [0, 2].each do |threads|
        with_tuning(inline_close: threads.zero?) do
          taker = Taker.new
          Parket.write(taker, schema: SCHEMA, compression: :uncompressed, threads:) do |w|
            MANY.each_slice(500) { |rows| w.append_rows(rows) }
          end

          assert_equal expected, taker.bytes, threads
          assert_operator taker.chunks.size, :>=, expected.bytesize / 4096
          assert_operator taker.chunks.map(&:bytesize).max, :<=, 4096
        end
      end
    end
  end

  # A `write` that takes fewer bytes than it is given says how many, and
  # is given what is left: all of it arrives, in its order. It is offered
  # about twice what it took, and no megabytes for every byte it takes.
  def test_a_write_that_takes_fewer_bytes_is_called_again
    { 1 => ROWS, 7 => ROWS, 1000 => MANY, 5000 => MANY }.each do |most, rows|
      expected = begin
        Parket.write(@out, schema: SCHEMA, row_group_rows: 1000, compression: :uncompressed) { |w| w.append_rows(rows) }
        File.binread(@out)
      end
      taken = +"".b
      offered = []
      taker = Taker.new do |bytes|
        offered << bytes.bytesize
        count = [bytes.bytesize, most].min
        taken << bytes.byteslice(0, count)
        count
      end
      Parket.write(taker, schema: SCHEMA, row_group_rows: 1000, compression: :uncompressed, threads: 0) do |w|
        w.append_rows(rows)
      end

      assert_equal expected, taken, most
      assert_operator offered.size, :>=, expected.bytesize / most
      # The first offer of a call is all there is; those after a short
      # count are of two kilobytes at most, or twice what was taken.
      later = offered.each_cons(2).select { |before, _after| before > most }.map(&:last)

      assert_operator later.max, :<=, [2 * most, 1024].max, most unless later.empty?
    end
  end

  # What `write` returns is how many bytes it took, or the writer cannot
  # go on: nothing, something that is no count, more than it was given.
  def test_a_write_that_does_not_say_how_much_it_took
    {
      0 => "0 for %d bytes: it wrote nothing", nil => "nil", "8" => "String", 1.5 => "Float 1.5",
      -1 => "-1 for %d bytes, which is not a number of them", 1000 => "1000 for %d bytes, which is not a number of them",
      (2**70) => "Integer #{2**70}", true => "true"
    }.each do |returned, said|
      taker = Taker.new { returned }
      writer = Parket.write(taker, schema: SCHEMA, compression: :uncompressed)
      writer.append_rows(ROWS)
      error = assert_raises(Parket::Error) { writer.close }
      said = said.sub("%d", taker.chunks[0].bytesize.to_s)

      assert_operator taker.chunks[0].bytesize, :<, 1000

      assert_instance_of Parket::Error, error
      assert_equal "WriteSinkTest::Taker#write returned #{said}; it is to return how many bytes it has written",
                   error.message
      assert_equal "writer failed: Parket::Error: #{error.message}", assert_raises(Parket::ClosedError) { writer.close }.message
      assert_raises(Parket::ClosedError) { writer << ROWS[0] }
      assert_nil writer.abort
      # It was asked once, and not again.
      assert_equal 1, taker.chunks.size
    end
  end

  # An IO that would convert what it is given, to another encoding or
  # another end of line, is put in binary mode: the bytes are the file's.
  def test_an_io_in_text_mode_is_put_in_binary_mode
    expected = reference
    reader, pipe = IO.pipe
    pipe.set_encoding("UTF-16LE", "UTF-8", crlf_newline: true)

    refute_predicate pipe, :binmode?
    received = Thread.new { reader.binmode.read }
    Parket.write(pipe, schema: SCHEMA) { |w| w.append_rows(MANY) }

    assert_predicate pipe, :binmode?
    refute_predicate pipe, :closed?
    pipe.close

    assert_equal expected, received.value
    reader.close
    # A StringIO of text is one of bytes afterwards.
    io = StringIO.new(String.new(encoding: Encoding::UTF_8))
    Parket.write(io, schema: SCHEMA) { |w| w.append_rows(MANY) }

    assert_equal [expected, Encoding::BINARY], [io.string, io.string.encoding]
  end

  # `binmode` is called once, when the writer is opened and its options
  # have been taken, and only on what has it.
  def test_binmode_is_asked_of_what_has_it
    calls = []
    modal = Class.new(Taker) { define_method(:binmode) { calls << :binmode } }.new
    Parket.write(modal, schema: SCHEMA) { |w| w.append_rows(ROWS) }

    assert_equal [:binmode], calls
    assert_raises(ArgumentError) { Parket.write(modal, schema: SCHEMA, compression: :lz4) }
    assert_raises(ArgumentError) { Parket.write(modal, schema: SCHEMA, compression_level: 99) { flunk "the block ran" } }
    assert_raises(Parket::UnsupportedError) { Parket.write(modal, schema: { u: "list<int32>" }) }

    assert_equal [:binmode], calls
    # One that raises is the caller's to see, and nothing was written.
    stuck = Class.new(Taker) { def binmode = raise(IOError, "stuck in text") }.new
    error = assert_raises(IOError) { Parket.write(stuck, schema: SCHEMA) { flunk "the block ran" } }

    assert_equal "stuck in text", error.message
    assert_empty stuck.chunks
    closed = IO.pipe.each(&:close).last
    assert_raises(IOError) { Parket.write(closed, schema: SCHEMA) { flunk "the block ran" } }
  end

  class Full < StandardError; end

  # Not a StandardError: a bare `rescue` does not catch it.
  class Fatal < Exception; end # rubocop:disable Lint/InheritException

  # What `write` raises is raised by the append or the close that made
  # the call: the very exception, whatever its class. The writer has
  # failed, and the IO is given nothing more, least of all a footer.
  #
  # A call of `write` is made for megabytes, and for every byte here, so
  # that a file of ten rows is several: one for each of its row groups.
  def test_what_write_raises_is_raised_as_it_is
    [Full.new("no room"), Fatal.new("no disk"), Errno::EPIPE.new, IOError.new("closed stream")].each do |raised|
      [1, 2].each do |failing|
        taker = Taker.new { |bytes| taker.chunks.size == failing ? raise(raised) : bytes.bytesize }
        writer = with_tuning(drain_bytes: 1) { Parket.write(taker, schema: SCHEMA, row_group_rows: 5, threads: 0) }
        error = assert_raises(raised.class) do
          writer.append_rows(ROWS)
          writer.close
        end

        assert_same raised, error
        refute_kind_of Parket::RowError, error
        # The rows of the row group that was being written were taken.
        assert_equal "#<Parket::Writer path=nil rows=#{5 * failing} (failed)>", writer.inspect
        failed = assert_raises(Parket::ClosedError) { writer.close }

        assert_equal "writer failed: #{raised.class}: #{raised.message}", failed.message
        assert_raises(Parket::ClosedError) { writer << ROWS[0] }
        assert_nil writer.abort
        assert_equal failing, taker.chunks.size
        assert_no_file taker.chunks[0...-1].join
      end
    end
    # The block form gives nothing up twice, and raises it once.
    taker = Taker.new { raise Full, "no room" }
    error = assert_raises(Full) { Parket.write(taker, schema: SCHEMA) { |w| w.append_rows(ROWS) } }

    assert_equal "no room", error.message
    assert_equal 1, taker.chunks.size
  end

  # An IO whose `write` failed once is given nothing more, whatever is
  # asked of the writer afterwards and however well the IO would take it:
  # what it holds stays a file without its end, and no footer follows
  # bytes that were lost.
  def test_an_io_whose_write_failed_is_given_nothing_more
    [0, 4].each do |threads|
      # A call of `write` for every byte there is: one for each row group.
      with_tuning(handoff_rows: 5, inline_close: threads.zero?, drain_bytes: 1) do
        taker = Taker.new { |bytes| taker.chunks.size == 2 ? raise(Full, "no room") : bytes.bytesize }
        writer = Parket.write(taker, schema: SCHEMA, row_group_rows: 5, threads:)
        calls = [-> { writer.append_rows(ROWS) }, -> { writer.close }, -> { writer << ROWS[0] }, -> { writer.append_rows(ROWS) },
                 -> { writer.close }, -> { writer.abort }]
        raised = calls.filter_map do |call|
          call.call
          nil
        rescue Full, Parket::ClosedError => error
          error.class
        end

        # It was called twice, and took what the first call gave it:
        # one row group, or on threads both, but no file.
        assert_equal Full, raised[0], threads
        assert_equal 2, taker.chunks.size, threads
        assert_no_file taker.chunks[0], threads
        assert_equal [Parket::ClosedError], raised.drop(1).uniq, threads
      end
    end
  end

  # An IO gets the footer from a close that got that far, and from
  # nothing else: not from an abort, a block that was left, or a close
  # that is refused.
  def test_an_io_is_given_no_footer_unless_the_file_is_closed
    # A call of `write` for every byte there is: one for each row group.
    with_tuning(handoff_rows: 4, grid_rows: 1, drain_bytes: 1) do
      leave = {
        "abort" => ->(w) { w.abort }, "raise" => ->(_w) { raise IOError, "left" }, "throw" => ->(_w) { throw :out },
        "bad metadata" => ->(w) { w.metadata["k"] = 5 }
      }
      leave.each do |how, left|
        io = StringIO.new
        catch(:out) do
          Parket.write(io, schema: SCHEMA, row_group_rows: 4, threads: 0) do |w|
            w.append_rows(ROWS)
            left.call(w)
          end
        rescue IOError, TypeError
          nil
        end

        # Two row groups were written before the block was left.
        assert io.string.start_with?("PAR1"), how
        assert_operator io.string.bytesize, :>, 100, how
        assert_no_file io.string, how
      end
    end
  end

  # A thread that is killed while the block form closes its file gives
  # the file up, whatever it was written to: a File that was waiting for
  # its last row group, and an IO that was being given the footer, have
  # no footer.
  def test_a_thread_killed_while_its_file_is_closed_leaves_no_footer
    with_tuning(sink_delay: 3000, inline_close: false) do
      File.open(@out, "w") do |held|
        killed = Thread.new { Parket.write(held, schema: SCHEMA, threads: 1) { |w| w.append_rows(ROWS) } }
        Thread.pass until killed.status == "sleep" || !killed.alive?

        assert_equal "sleep", killed.status
        killed.kill.join
      end
    end
    assert_no_file File.binread(@out)
    asleep = false
    taker = Taker.new do |bytes|
      if taker.chunks.size == 2
        asleep = true
        sleep 5
      end
      bytes.bytesize
    end
    # The rows are written when they are handed off, and the footer by a
    # call of its own, where a call is made for every byte there is.
    killed = Thread.new do
      with_tuning(drain_bytes: 1, handoff_rows: ROWS.size) do
        Parket.write(taker, schema: SCHEMA, threads: 0, row_group_rows: ROWS.size) { |w| w.append_rows(ROWS) }
      end
    end
    Thread.pass until (asleep && killed.status == "sleep") || !killed.alive?

    assert_equal "sleep", killed.status
    killed.kill.join

    # It was in the call that hands the footer over, and that was the last.
    assert_equal 2, taker.chunks.size
    assert taker.chunks[1].end_with?("PAR1")
    assert_no_file taker.chunks[0]
  end

  def test_an_io_cannot_be_synced
    taker = Class.new(Taker) { def binmode = raise("binmode was called") }.new
    error = assert_raises(ArgumentError) { Parket.write(taker, schema: SCHEMA, fsync: true) { flunk "the block ran" } }

    assert_equal "fsync: true is for a path or a File; an IO is written by its write method, and what becomes of " \
                 "the bytes there is the IO's business", error.message
    assert_raises(ArgumentError) { Parket.write(StringIO.new, schema: SCHEMA, fsync: true) }
    assert_raises(ArgumentError) { Parket.write($stdout, schema: SCHEMA, fsync: true) }
    assert_raises(TypeError) { Parket.write(StringIO.new, schema: SCHEMA, fsync: 1) }
    Parket.write(taker.class.superclass.new, schema: SCHEMA, fsync: false) { |w| w.append_rows(ROWS) }

    assert_empty taker.chunks
  end

  # Anything with a `write` is an IO to the writer, also an object that
  # has nothing else.
  def test_an_object_with_nothing_but_write
    bare = Class.new(BasicObject) do
      def initialize(into) = @into = into

      def write(bytes)
        @into << bytes
        bytes.bytesize
      end
    end
    into = +"".b
    file = Parket.write(bare.new(into), schema: SCHEMA) { |w| w.append_rows(MANY) }

    assert_equal [reference, reference.bytesize], [into, file.bytesize]
  end

  # --- what is no destination ------------------------------------------

  def test_a_destination_that_is_nothing_to_write_to
    {
      nil => "NilClass", 5 => "Integer", :sym => "Symbol", ["a"] => "Array", Object.new => "Object",
      { path: @out } => "Hash", 1.5 => "Float"
    }.each do |destination, name|
      error = assert_raises(TypeError) { Parket.write(destination, schema: SCHEMA) { flunk "the block ran" } }

      assert_equal "cannot write to #{name}: expected a String path, a File, an IO, or an object that responds to " \
                   "to_path or write", error.message
    end
    assert_raises(TypeError) { Parket.write(BasicObject.new, schema: SCHEMA) }
    odd = Object.new
    def odd.to_path = 5
    error = assert_raises(TypeError) { Parket.write(odd, schema: SCHEMA) { flunk "the block ran" } }

    assert_equal "Object#to_path returned Integer, expected a String", error.message
    assert_equal "path contains a null byte",
                 assert_raises(ArgumentError) { Parket.write("#{@out}\0x", schema: SCHEMA) }.message
    assert_raises(ArgumentError) { Parket.write(schema: SCHEMA) }
    assert_empty files
  end

  # Every option is looked at before the destination is: a File that
  # would be refused is not even flushed into, and nothing is written.
  def test_a_bad_option_comes_before_the_destination
    File.open(@out, "w") do |held|
      assert_raises(ArgumentError) { Parket.write(held, schema: SCHEMA, compression: :lz4) { flunk "the block ran" } }
      assert_raises(ArgumentError) { Parket.write(held, schema: {}) }
      assert_raises(TypeError) { Parket.write(held, schema: SCHEMA, threads: "4") }

      assert_equal 0, held.pos
    end
    assert_equal 0, File.size(@out)
  end
end
