# frozen_string_literal: true

require "test_helper"
require "etc"
require "fileutils"
require "open3"
require "pathname"
require "rbconfig"
require "stringio"
require "tempfile"
require "tmpdir"
require "zlib"

class OpenTest < Minitest::Test
  # data.parquet: 3 rows, 1 row group, columns id (int32) and name (string),
  # written by DuckDB.
  def data_path
    fixture("parquet-ruby", "data.parquet")
  end

  def data_bytes
    File.binread(data_path)
  end

  # --- sources ---------------------------------------------------------

  def test_string_is_a_path
    reader = Parket.open(data_path)

    assert_instance_of Parket::Reader, reader
    assert_equal 3, reader.num_rows
    assert_equal 1, reader.num_row_groups
    assert_equal %w[id name], reader.column_names
    refute_predicate reader, :closed?
  ensure
    reader&.close
  end

  def test_path_returns_the_string_it_was_given
    Parket.open(data_path) do |f|
      assert_equal data_path, f.path
      assert_equal Encoding::UTF_8, f.path.encoding
      assert_predicate f.path, :frozen?
    end
  end

  def test_path_bytes_are_used_as_given_in_any_encoding
    Dir.mktmpdir do |dir|
      utf8 = File.join(dir, "資料.parquet")
      FileUtils.cp(data_path, utf8)
      binary = utf8.b

      Parket.open(binary) do |f|
        assert_equal 3, f.num_rows
        assert_equal binary, f.path
        assert_equal Encoding::BINARY, f.path.encoding
      end
    end
  end

  def test_pathname_is_a_path
    Parket.open(Pathname.new(data_path)) do |f|
      assert_equal 3, f.num_rows
      assert_equal data_path, f.path
    end
  end

  def test_file_is_read_without_using_or_moving_its_position
    File.open(data_path, "rb") do |file|
      file.pos = 7

      Parket.open(file) do |f|
        assert_equal 3, f.num_rows
        assert_equal %w[id name], f.column_names
        assert_nil f.path
      end
      assert_equal 7, file.pos
    end
  end

  def test_file_may_be_closed_while_the_reader_stays_open
    file = File.open(data_path, "rb")
    reader = Parket.open(file)
    file.close

    refute_predicate reader, :closed?
    assert_equal 3, reader.num_rows
    assert_equal %w[id name], reader.column_names
  ensure
    reader&.close
  end

  def test_closing_the_reader_leaves_the_file_open
    File.open(data_path, "rb") do |file|
      Parket.open(file, &:num_rows)

      refute_predicate file, :closed?
      assert_equal "PAR1", file.read(4)
    end
  end

  def test_closed_file_raises_io_error
    file = File.open(data_path, "rb")
    file.close

    error = assert_raises(IOError) { Parket.open(file) }
    assert_equal "closed stream", error.message
  end

  # empty.parquet is 94 bytes: less than Ruby's write buffer, so none of
  # it has reached the file when the reader opens it. The extension reads
  # the descriptor, and has to be shown what the File object still holds.
  def test_file_just_written_is_flushed_before_it_is_read
    Dir.mktmpdir do |dir|
      File.open(File.join(dir, "new.parquet"), "w+b") do |file|
        file.write(File.binread(fixture("gen", "empty.parquet")))

        Parket.open(file) { |f| assert_equal 0, f.num_rows }
        assert_equal 94, file.pos
      end
    end
  end

  # Written in pieces, the start of the file is on disk and its end, which
  # holds the footer, is not.
  def test_file_written_in_pieces_is_read_to_its_buffered_end
    bytes = File.binread(fixture("gen", "readme.parquet"))

    Dir.mktmpdir do |dir|
      File.open(File.join(dir, "new.parquet"), "w+b") do |file|
        (0...bytes.bytesize).step(1000) { |start| file.write(bytes.byteslice(start, 1000)) }

        Parket.open(file) { |f| assert_equal 1000, f.num_rows }
        assert_equal 22_154, file.pos
      end
    end
  end

  # A Tempfile is a File behind a delegator, not a ::File.
  def test_tempfile_is_read_through_its_descriptor
    tempfile = Tempfile.new("parket")
    tempfile.binmode
    tempfile.write(File.binread(fixture("gen", "empty.parquet")))

    refute_kind_of File, tempfile
    Parket.open(tempfile) do |f|
      assert_equal 0, f.num_rows
      assert_nil f.path
    end
    assert_equal 94, tempfile.pos
  ensure
    tempfile&.close!
  end

  # Tempfile#unlink is what its documentation recommends: the file is
  # open and readable, and its name is gone.
  def test_unlinked_tempfile_is_still_read
    tempfile = Tempfile.new("parket")
    tempfile.binmode
    tempfile.write(data_bytes)
    tempfile.unlink

    refute_path_exists tempfile.to_path
    Parket.open(tempfile) { |f| assert_equal 3, f.num_rows }
  ensure
    tempfile&.close!
  end

  def test_closed_tempfile_is_opened_by_its_path
    tempfile = Tempfile.new("parket")
    tempfile.binmode
    tempfile.write(data_bytes)
    tempfile.close

    Parket.open(tempfile) do |f|
      assert_equal 3, f.num_rows
      assert_equal tempfile.path, f.path
    end
  ensure
    tempfile&.close!
  end

  # A GzipReader converts to the File it reads from, too, but that File
  # holds the compressed bytes. Only its `read` gives the Parquet file.
  def test_object_that_converts_to_a_file_but_has_no_path_is_read
    Dir.mktmpdir do |dir|
      packed = File.join(dir, "data.parquet.gz")
      Zlib::GzipWriter.open(packed) { |gzip| gzip.write(data_bytes) }

      Zlib::GzipReader.open(packed) do |gzip|
        assert_instance_of File, gzip.to_io
        Parket.open(gzip) { |f| assert_equal 3, f.num_rows }
      end
    end
  end

  def test_stringio_is_read_into_memory
    Parket.open(StringIO.new(data_bytes)) do |f|
      assert_equal 3, f.num_rows
      assert_equal %w[id name], f.column_names
      assert_nil f.path
    end
  end

  def test_pipe_is_read_to_its_end
    read_end, write_end = IO.pipe
    write_end.binmode
    write_end.write(data_bytes)
    write_end.close

    Parket.open(read_end) do |f|
      assert_equal 3, f.num_rows
      assert_nil f.path
    end
    assert_predicate read_end, :eof?
  ensure
    read_end&.close
    write_end&.close
  end

  # An IO whose internal encoding differs from its external one converts
  # whatever a plain `read` returns: here every byte from 0x80 up becomes
  # two. A Parquet file has to arrive as the bytes it is.
  def test_io_is_read_as_bytes_whatever_its_encodings
    assert_operator data_bytes.bytes.max, :>=, 0x80
    read_end, write_end = IO.pipe("ISO-8859-1:UTF-8")
    write_end.binmode
    write_end.write(data_bytes)
    write_end.close

    Parket.open(read_end) do |f|
      assert_equal 3, f.num_rows
      assert_equal %w[id name], f.column_names
    end
    assert_equal [Encoding::ISO_8859_1, Encoding::UTF_8], [read_end.external_encoding, read_end.internal_encoding]
  ensure
    read_end&.close
    write_end&.close
  end

  # With these two, a plain `read` does not even return: it raises
  # Encoding::InvalidByteSequenceError at the first byte from 0x80 up.
  def test_io_with_an_ascii_external_encoding_is_read_as_bytes
    read_end, write_end = IO.pipe
    read_end.set_encoding("US-ASCII", "UTF-8")
    write_end.binmode
    write_end.write(data_bytes)
    write_end.close

    Parket.open(read_end) { |f| assert_equal 3, f.num_rows }
  ensure
    read_end&.close
    write_end&.close
  end

  def test_object_with_read_is_read_once
    source = Class.new do
      attr_reader :calls

      def initialize(bytes)
        @bytes = bytes
        @calls = 0
      end

      def read
        @calls += 1
        @bytes
      end
    end.new(data_bytes)

    Parket.open(source) { |f| assert_equal 3, f.num_rows }
    assert_equal 1, source.calls
  end

  def test_object_with_to_path_is_a_path_even_if_it_can_read
    path = data_path
    source = Class.new do
      define_method(:to_path) { path }
      define_method(:read) { raise "read must not be called" }
    end.new

    Parket.open(source) { |f| assert_equal path, f.path }
  end

  def test_errors_raised_by_read_keep_their_class
    failure = Class.new(StandardError)
    source = Class.new { define_method(:read) { raise failure, "disk on fire" } }.new

    error = assert_raises(failure) { Parket.open(source) }
    assert_equal "disk on fire", error.message
  end

  def test_read_must_return_a_string
    source = Class.new { def read = nil }.new

    error = assert_raises(TypeError) { Parket.open(source) }
    assert_match(/#read returned NilClass, expected a String\z/, error.message)
  end

  def test_to_path_must_return_a_string
    source = Class.new { def to_path = 42 }.new

    error = assert_raises(TypeError) { Parket.open(source) }
    assert_match(/#to_path returned Integer, expected a String\z/, error.message)
  end

  def test_other_objects_raise_type_error
    [nil, 42, :path, Object.new].each do |source|
      error = assert_raises(TypeError) { Parket.open(source) }
      assert_equal "cannot open #{source.class}: expected a String path, a File, an IO, " \
                   "or an object that responds to to_path or read", error.message
    end
  end

  # A BasicObject has no `respond_to?`, no `class` and no `is_a?`. It is
  # still just another object that cannot be opened.
  def test_basic_object_raises_type_error
    error = assert_raises(TypeError) { Parket.open(BasicObject.new) }
    assert_equal "cannot open BasicObject: expected a String path, a File, an IO, " \
                 "or an object that responds to to_path or read", error.message
  end

  def test_basic_object_with_to_path_is_a_path
    path = data_path
    source = Class.new(BasicObject) { define_method(:to_path) { path } }.new

    Parket.open(source) { |f| assert_equal path, f.path }
  end

  def test_to_path_and_read_returning_a_basic_object_raise_type_error
    source = Class.new { def to_path = BasicObject.new }.new
    error = assert_raises(TypeError) { Parket.open(source) }
    assert_match(/#to_path returned BasicObject, expected a String\z/, error.message)

    source = Class.new { def read = BasicObject.new }.new
    error = assert_raises(TypeError) { Parket.open(source) }
    assert_match(/#read returned BasicObject, expected a String\z/, error.message)
  end

  # A proxy built on BasicObject answers `respond_to?` for the object it
  # wraps, and has to be asked.
  def test_basic_object_proxy_is_opened_as_what_it_wraps
    proxy = Class.new(BasicObject) do
      def initialize(target) = @target = target
      def method_missing(name, ...) = @target.__send__(name, ...)
      def respond_to_missing?(name, include_private = false) = @target.respond_to?(name, include_private)
    end

    Parket.open(proxy.new(Pathname.new(data_path))) { |f| assert_equal data_path, f.path }
    Parket.open(proxy.new(StringIO.new(data_bytes))) do |f|
      assert_equal 3, f.num_rows
      assert_nil f.path
    end
  end

  # --- OS errors -------------------------------------------------------

  def test_missing_file_raises_enoent
    Dir.mktmpdir do |dir|
      missing = File.join(dir, "missing.parquet")

      error = assert_raises(Errno::ENOENT) { Parket.open(missing) }
      assert_equal "No such file or directory - #{missing}", error.message
    end
  end

  def test_missing_file_through_pathname_raises_enoent
    Dir.mktmpdir do |dir|
      assert_raises(Errno::ENOENT) { Parket.open(Pathname.new(dir).join("missing.parquet")) }
    end
  end

  def test_directory_raises_eisdir
    Dir.mktmpdir do |dir|
      error = assert_raises(Errno::EISDIR) { Parket.open(dir) }
      assert_equal "Is a directory - #{dir}", error.message
    end
  end

  def test_directory_opened_as_a_file_raises_eisdir
    Dir.mktmpdir do |dir|
      File.open(dir) do |file|
        assert_raises(Errno::EISDIR) { Parket.open(file) }
      end
    end
  end

  # The failure here is in pread, deep inside arrow-rs's footer parsing,
  # and still has to surface as the Errno class of the failed call.
  def test_read_failure_keeps_its_errno_class
    Dir.mktmpdir do |dir|
      copy = File.join(dir, "write-only.parquet")
      FileUtils.cp(data_path, copy)

      File.open(copy, "ab") do |write_only|
        error = assert_raises(Errno::EBADF) { Parket.open(write_only) }
        assert_equal "Bad file descriptor", error.message
      end
    end
  end

  def test_os_error_message_keeps_the_encoding_of_the_path
    Dir.mktmpdir do |dir|
      missing = File.join(dir, "不存在.parquet")

      error = assert_raises(Errno::ENOENT) { Parket.open(missing) }
      assert_equal "No such file or directory - #{missing}", error.message
      assert_equal Encoding::UTF_8, error.message.encoding
    end
  end

  def test_path_with_a_null_byte_raises_argument_error
    error = assert_raises(ArgumentError) { Parket.open("#{data_path}\0.txt") }
    assert_equal "path contains a null byte", error.message
  end

  # The message of Errno::ESPIPE for a path. Its first words are the C
  # library's and not Ruby's: "Illegal seek" with glibc and on macOS,
  # "Invalid seek" with musl.
  def espipe(path)
    Errno::ESPIPE.new(path).message
  end

  def test_fifo_fails_instead_of_blocking
    Dir.mktmpdir do |dir|
      fifo = File.join(dir, "fifo")
      File.mkfifo(fifo)

      error = assert_raises(Errno::ESPIPE) { Parket.open(fifo) }
      assert_equal espipe(fifo), error.message
    end
  end

  # A pipe reports as its size whatever is in its buffer right now (on
  # macOS; nothing at all on Linux), so the same FIFO used to fail as a
  # truncated file before its writer wrote and with ESPIPE after. It is
  # one error now, whether or not the bytes are there.
  def test_fifo_fails_the_same_once_its_writer_has_written
    Dir.mktmpdir do |dir|
      fifo = File.join(dir, "fifo")
      File.mkfifo(fifo)
      # Lets the writer's open return, and keeps what it writes buffered.
      keeper = File.open(fifo, File::RDONLY | File::NONBLOCK)
      written = Queue.new
      release = Queue.new
      writer = Thread.new do
        File.open(fifo, "wb") do |file|
          file.write(data_bytes)
          file.flush
          written.push(true)
          release.pop
        end
      end
      written.pop

      error = assert_raises(Errno::ESPIPE) { Parket.open(fifo) }
      assert_equal espipe(fifo), error.message
    ensure
      release&.push(true)
      writer&.join
      keeper&.close
    end
  end

  # As a File object, the same FIFO is a stream like any pipe, and is
  # read to its end.
  def test_file_that_is_a_fifo_is_read_like_a_pipe
    Dir.mktmpdir do |dir|
      fifo = File.join(dir, "fifo")
      File.mkfifo(fifo)
      writer = Thread.new { File.binwrite(fifo, data_bytes) }

      File.open(fifo, "rb") do |file|
        Parket.open(file) do |f|
          assert_equal 3, f.num_rows
          assert_nil f.path
        end
      end
    ensure
      writer&.join
    end
  end

  def test_device_is_not_a_truncated_file
    error = assert_raises(Errno::ESPIPE) { Parket.open(File::NULL) }
    assert_equal espipe(File::NULL), error.message
  end

  # --- block form ------------------------------------------------------

  def test_block_form_returns_the_block_value_and_closes
    seen = nil
    value = Parket.open(data_path) do |f|
      seen = f
      refute_predicate f, :closed?
      f.num_rows * 2
    end

    assert_equal 6, value
    assert_predicate seen, :closed?
  end

  def test_block_form_closes_when_the_block_raises
    seen = nil
    error = assert_raises(RuntimeError) do
      Parket.open(data_path) do |f|
        seen = f
        raise "boom"
      end
    end

    assert_equal "boom", error.message
    assert_predicate seen, :closed?
  end

  def test_block_form_closes_on_break
    seen = nil
    value = Parket.open(data_path) do |f|
      seen = f
      break :stopped
    end

    assert_equal :stopped, value
    assert_predicate seen, :closed?
  end

  def test_block_may_close_the_reader_itself
    value = Parket.open(data_path) do |f|
      f.close
      :done
    end

    assert_equal :done, value
  end

  # --- close -----------------------------------------------------------

  def test_close_returns_nil_and_is_idempotent
    reader = Parket.open(data_path)

    assert_nil reader.close
    assert_predicate reader, :closed?
    assert_nil reader.close
    assert_predicate reader, :closed?
  end

  def test_every_accessor_raises_closed_error_after_close
    %i[num_rows num_row_groups schema column_names metadata created_by format_version].each do |accessor|
      reader = Parket.open(data_path)
      reader.close

      error = assert_raises(Parket::ClosedError, "#{accessor} after close") { reader.public_send(accessor) }
      assert_equal "reader is closed", error.message
    end
  end

  def test_memoized_accessors_raise_closed_error_after_close
    reader = Parket.open(data_path)
    reader.schema
    reader.metadata
    reader.close

    %i[schema column_names metadata created_by format_version].each do |accessor|
      error = assert_raises(Parket::ClosedError, "#{accessor} after close") { reader.public_send(accessor) }
      assert_equal "reader is closed", error.message
    end
  end

  def test_path_and_inspect_still_answer_after_close
    reader = Parket.open(data_path)
    reader.close

    assert_equal data_path, reader.path
    assert_equal "#<Parket::Reader path=#{data_path.inspect} (closed)>", reader.inspect
  end

  # --- accessors -------------------------------------------------------

  def test_counts
    Parket.open(fixture("parquet-ruby", "repack_no_page_index.parquet")) do |f|
      assert_equal 5000, f.num_rows
      assert_equal 5, f.num_row_groups
    end
    Parket.open(fixture("parquet-ruby", "empty_table.parquet")) do |f|
      assert_equal 0, f.num_rows
      assert_equal 0, f.num_row_groups
    end
    Parket.open(fixture("parquet-ruby", "repack_zero_row_group.parquet")) do |f|
      assert_equal 4, f.num_rows
      assert_equal 2, f.num_row_groups
    end
  end

  def test_column_names_are_frozen
    Parket.open(data_path) do |f|
      assert_equal %w[id name], f.column_names
      assert_predicate f.column_names, :frozen?
      assert(f.column_names.all?(&:frozen?))
      assert_equal [Encoding::UTF_8, Encoding::UTF_8], f.column_names.map(&:encoding)
    end
  end

  def test_schema_is_memoized
    Parket.open(data_path) do |f|
      assert_instance_of Parket::Schema, f.schema
      assert_same f.schema, f.schema
    end
  end

  def test_frozen_reader_still_answers
    reader = Parket.open(fixture("parquet-ruby", "repack_pandas_kv_metadata.parquet")).freeze

    assert_equal %w[id], reader.column_names
    assert_equal %w[id], reader.schema.names
    assert_equal ["pandas", "ARROW:schema"], reader.metadata.keys
    assert_equal 2, reader.format_version
  ensure
    reader&.close
  end

  def test_created_by_and_format_version
    Parket.open(data_path) do |f|
      assert_equal "DuckDB version v1.1.3 (build 19864453f7)", f.created_by
      assert_predicate f.created_by, :frozen?
      assert_equal 1, f.format_version
    end
    Parket.open(fixture("parquet-ruby", "repack_no_kv_metadata.parquet")) do |f|
      assert_equal "parquet-cpp-arrow version 25.0.0", f.created_by
      assert_equal 2, f.format_version
    end
  end

  def test_metadata_without_key_values_is_an_empty_frozen_hash
    Parket.open(data_path) do |f|
      assert_equal({}, f.metadata)
      assert_predicate f.metadata, :frozen?
    end
  end

  def test_metadata_holds_the_file_key_values
    Parket.open(fixture("parquet-ruby", "repack_pandas_kv_metadata.parquet")) do |f|
      metadata = f.metadata

      assert_equal ["pandas", "ARROW:schema"], metadata.keys
      assert_predicate metadata, :frozen?
      assert(metadata.all? { |key, value| key.frozen? && value.frozen? })
      assert_equal [Encoding::UTF_8, Encoding::UTF_8], metadata.values.map(&:encoding)
      assert_equal '{"index_columns": [{"kind": "range", "name": null, "start": 0, "stop": 2, "step": 1}], ' \
                   '"column_indexes": [{"name": null, "field_name": null, "pandas_type": "unicode", ' \
                   '"numpy_type": "str", "metadata": {"encoding": "UTF-8"}}], ' \
                   '"columns": [{"name": "id", "field_name": "id", "pandas_type": "int64", ' \
                   '"numpy_type": "int64", "metadata": null}], "attributes": {}, ' \
                   '"creator": {"library": "pyarrow", "version": "25.0.0"}, "pandas_version": "3.0.5"}',
                   metadata["pandas"]
      assert_equal 832, metadata["ARROW:schema"].bytesize
      assert_equal "/////2gCAAAQAAAAAAAKAA4ABgAFAAgACgAAAAAB", metadata["ARROW:schema"][0, 40]
      assert_same metadata, f.metadata
    end
  end

  def test_inspect
    Parket.open(data_path) do |f|
      assert_equal "#<Parket::Reader path=#{data_path.inspect} rows=3 row_groups=1>", f.inspect
    end
    Parket.open(StringIO.new(data_bytes)) do |f|
      assert_equal "#<Parket::Reader rows=3 row_groups=1>", f.inspect
    end
  end

  def test_readers_come_from_open_only
    assert_raises(TypeError) { Parket::Reader.new }
    assert_raises(TypeError) { Parket::Reader.allocate }
    assert_raises(NoMethodError) { Parket::Reader._open_path(data_path, 0) }
    Parket.open(data_path) do |f|
      assert_raises(TypeError) { f.dup }
      assert_raises(NoMethodError) { f._schema }
    end
  end

  # --- threads ---------------------------------------------------------

  def test_threads_accepts_zero_and_positive_counts
    [0, 1, 8].each do |threads|
      Parket.open(data_path, threads: threads) { |f| assert_equal 3, f.num_rows }
    end
  end

  def test_threads_must_be_a_non_negative_integer
    error = assert_raises(ArgumentError) { Parket.open(data_path, threads: -1) }
    assert_equal "threads must not be negative, got -1", error.message

    ["2", 2.0, :two].each do |threads|
      error = assert_raises(TypeError) { Parket.open(data_path, threads: threads) }
      assert_equal "threads must be an Integer, got #{threads.class}", error.message
    end
  end

  # Any Integer is a count the extension can take: one too big for it is
  # cut down to 1024 workers, which no scan would use more of anyway.
  def test_threads_beyond_any_machine_are_accepted
    [1025, 2**64, 10**30].each do |threads|
      Parket.open(data_path, threads: threads) { |f| assert_equal 3, f.num_rows }
    end
  end

  def test_default_threads_is_cut_down_to_a_count_every_open_can_use
    original = Parket.default_threads
    Parket.default_threads = 2**64

    assert_equal 1024, Parket.default_threads
    Parket.open(data_path) { |f| assert_equal 3, f.num_rows }
    Parket.open(StringIO.new(data_bytes)) { |f| assert_equal 3, f.num_rows }
    Parket.default_threads = 1024
    assert_equal 1024, Parket.default_threads
  ensure
    Parket.default_threads = original
  end

  def test_default_threads_can_be_set
    original = Parket.default_threads
    Parket.default_threads = 2

    assert_equal 2, Parket.default_threads
    Parket.default_threads = 0
    assert_equal 0, Parket.default_threads
  ensure
    Parket.default_threads = original
  end

  def test_default_threads_must_be_a_non_negative_integer
    original = Parket.default_threads

    error = assert_raises(ArgumentError) { Parket.default_threads = -2 }
    assert_equal "default_threads must not be negative, got -2", error.message
    error = assert_raises(TypeError) { Parket.default_threads = nil }
    assert_equal "default_threads must be an Integer, got NilClass", error.message
    assert_equal original, Parket.default_threads
  end

  def test_initial_default_threads_is_the_processor_count_capped_at_four
    output, status = load_parket_with("PARKET_THREADS" => nil)

    assert_predicate status, :success?, output
    assert_equal [Etc.nprocessors, 4].min.to_s, output.strip
  end

  def test_initial_default_threads_comes_from_the_environment
    output, status = load_parket_with("PARKET_THREADS" => "0")
    assert_predicate status, :success?, output
    assert_equal "0", output.strip

    output, status = load_parket_with("PARKET_THREADS" => "7")
    assert_predicate status, :success?, output
    assert_equal "7", output.strip
  end

  def test_huge_environment_setting_loads_and_opens
    lib = File.expand_path("../lib", __dir__)
    output, status = Open3.capture2e({ "PARKET_THREADS" => "99999999999999999999" }, RbConfig.ruby, "-I", lib, "-e",
                                     'require "parket"; puts Parket.default_threads; ' \
                                     "puts Parket.open(ARGV[0], &:num_rows)", data_path)

    assert_predicate status, :success?, output
    assert_equal "1024\n3\n", output
  end

  def test_invalid_environment_setting_fails_at_load
    ["many", "-1", "1.5"].each do |setting|
      output, status = load_parket_with("PARKET_THREADS" => setting)

      refute_predicate status, :success?, "PARKET_THREADS=#{setting} should not load"
      assert_includes output, "PARKET_THREADS must be a non-negative integer, got #{setting.inspect} (ArgumentError)"
    end
  end

  private

  # Loads parket in a fresh interpreter, because the default is read from
  # the environment once, at load.
  def load_parket_with(env)
    lib = File.expand_path("../lib", __dir__)
    Open3.capture2e(env, RbConfig.ruby, "-I", lib, "-e", 'require "parket"; puts Parket.default_threads')
  end
end
