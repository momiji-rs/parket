# frozen_string_literal: true

# The Ruby half of the write path: Parket.write with its option checks and
# its dispatch on the destination, Writer#metadata, WrittenFile and RowError.

module Parket
  # What a value the writer refused is extended with, whatever its class:
  #
  #   begin
  #     writer.append_rows(rows)
  #   rescue Parket::RowError => error
  #     error.row     # => 150000
  #     error.column  # => "amount"
  #   end
  #
  # The exception itself is one of Ruby's own: TypeError for a value of a
  # class the column does not take and for nil in a column that is not
  # nullable, RangeError for a number the type cannot hold, EncodingError
  # for a String that is not UTF-8 text, ArgumentError for a row that does
  # not have one value per column. The writer stays usable: an append that
  # raises one has appended the rows before the row it names, and nothing
  # of that row.
  module RowError
    # The row the value was for, as its index in the file, from 0. This is
    # Writer#num_rows as the append that raised left it.
    attr_reader :row

    # The name of the column the value was for, or nil if the fault is that
    # of the row as a whole.
    attr_reader :column
  end

  # What Writer#close returns: the file that was written.
  #
  # path::           where it is: a frozen String.
  # num_rows::       how many rows it has.
  # num_row_groups:: how many row groups.
  # bytesize::       its size in bytes.
  # schema::         its Parket::Schema, == to the one a reader finds.
  # metadata::       its key-value metadata: a frozen Hash of String to
  #                  String.
  class WrittenFile
    attr_reader :path, :num_rows, :num_row_groups, :bytesize, :schema, :metadata

    # Made by Writer#close. +source+ is the closed writer, which holds
    # what the footer was written from.
    def initialize(source, path, schema, metadata, figures)
      @source = source
      @path = path
      @schema = schema
      @metadata = metadata
      @num_rows, @num_row_groups, @bytesize = figures
    end
    private_class_method :new

    # The row groups of the file: a frozen Array of Parket::RowGroup, as
    # Reader#row_groups returns for the file, with the statistics of every
    # column chunk. They are made of what the footer was written from, on
    # the first call, so a manifest can list the smallest and the largest
    # value of each file without the file being opened again:
    #
    #   file.row_groups.map { |group| group["id"].statistics.max }
    def row_groups
      @row_groups ||= RowGroup.__send__(:from_native, *@source.__send__(:_row_groups))
    end

    def inspect
      "#<#{self.class} path=#{@path.inspect} rows=#{@num_rows} row_groups=#{@num_row_groups} bytes=#{@bytesize}>"
    end
  end

  # A Parquet file being written, as Parket.write yields or returns it.
  #
  # The extension defines the class and its native methods: +<<+,
  # +append_rows+, +append_batch+, +abort+, +num_rows+, +closed?+ and the
  # underscored entry points. This file adds the Ruby half: the checks of
  # the options, the dispatch on the destination, #metadata and #close.
  #
  # A writer is for one thread at a time: an append, a close or an abort
  # that is made while another is under way raises Parket::Error. #schema,
  # #path, #metadata, #num_rows, #closed? and #inspect answer at any time,
  # from any thread.
  class Writer
    # The row groups of a file get this many rows unless +row_group_rows+
    # says otherwise.
    ROW_GROUP_ROWS = 131_072

    # A row group ends early once the values handed to it take this many
    # bytes before they are encoded, unless +row_group_bytes+ says otherwise.
    ROW_GROUP_BYTES = 64 << 20

    # The codecs of +compression+.
    CODECS = %i[zstd snappy gzip brotli lz4_raw uncompressed].freeze

    # The key under which arrow-rs and pyarrow keep the Arrow schema of a
    # file. A reader that finds it there believes it over the Parquet
    # schema, so it is not for a caller to set.
    ARROW_SCHEMA = "ARROW:schema"

    # No row group has more rows than this, whatever is asked for: it
    # keeps any Integer, however big, one the extension can take.
    MOST = (1 << 62) - 1

    private_constant :ROW_GROUP_ROWS, :ROW_GROUP_BYTES, :CODECS, :ARROW_SCHEMA, :MOST

    class << self
      private

      # What Parket.write does before its block: checks every option,
      # resolves the schema, and only then creates anything.
      def open(destination, schema:, compression: :zstd, compression_level: nil, row_group_rows: ROW_GROUP_ROWS,
               row_group_bytes: ROW_GROUP_BYTES, statistics: true, dictionary: :auto, delta: true, metadata: nil,
               threads: nil, fsync: false)
        path = path_of(destination)
        schema = written_schema(schema)
        native = schema.__send__(:to_native)
        codec = codec_name(compression)
        level = integer(compression_level, "compression_level") unless compression_level.nil?
        rows = [positive(row_group_rows, "row_group_rows"), MOST].min
        bytes = [positive(row_group_bytes, "row_group_bytes"), MOST].min
        statistics = flag(statistics, "statistics")
        dictionary = dictionary_setting(dictionary)
        delta = flag(delta, "delta")
        pairs = metadata_seed(metadata)
        threads = threads.nil? ? Parket.default_threads : Parket.__send__(:check_threads, threads, "threads")
        raise ArgumentError, "fsync: true is not available for a path" if flag(fsync, "fsync")

        writer = _open_path(path, native, codec, level, rows, bytes, statistics, dictionary, delta, threads)
        writer.__send__(:set_up, schema, path, pairs)
        writer
      end

      # The destination as a path: a String, or an object with +to_path+
      # that is no IO. Every IO responds to +to_path+, pipes included, and
      # so does a File behind a delegator, as a Tempfile is, whose name may
      # be gone or belong to another file by now: neither is a path.
      def path_of(destination)
        return -destination.dup if ::String === destination

        if !(::IO === destination) && responds?(destination, :to_path) && !::IO.try_convert(destination)
          path = destination.to_path
          return -path.dup if ::String === path

          raise TypeError, "#{class_of(destination)}#to_path returned #{class_of(path)}, expected a String"
        end
        raise TypeError, "cannot write to #{class_of(destination)}: expected a String path " \
                         "or an object that responds to to_path"
      end

      RESPOND_TO = ::Kernel.instance_method(:respond_to?)
      CLASS_OF = ::Kernel.instance_method(:class)
      private_constant :RESPOND_TO, :CLASS_OF

      # +respond_to?+ and +class+ for any object, a BasicObject included,
      # as Reader has them for its sources.
      def responds?(destination, name)
        destination.respond_to?(name)
      rescue ::NoMethodError => e
        raise unless e.name == :respond_to? && e.receiver.equal?(destination)

        RESPOND_TO.bind_call(destination, name)
      end

      def class_of(object)
        CLASS_OF.bind_call(object)
      end

      # The schema the file gets: that of its text, in which every field
      # has the storage the writer gives its type. Raises what Schema.new
      # raises, with nothing created yet.
      def written_schema(schema)
        unless schema.is_a?(Schema) || schema.is_a?(Hash)
          raise TypeError, "schema must be a Parket::Schema or a Hash of column name to type, got #{schema.class}"
        end

        (schema.is_a?(Schema) ? schema : Schema.new(schema)).__send__(:written)
      end

      def codec_name(compression)
        unless compression.is_a?(Symbol) || compression.is_a?(String)
          raise TypeError, "compression must be a Symbol or a String, got #{compression.class}"
        end

        codec = compression.is_a?(Symbol) ? compression.name : compression
        return codec if CODECS.any? { |known| known.name == codec }
        # The LZ4 of Hadoop, which no reader agrees on how to read.
        raise ArgumentError, "compression :lz4 is not written; write :lz4_raw" if codec == "lz4"

        raise ArgumentError, "unknown compression #{compression.inspect}; " \
                             "the codecs are #{CODECS.map(&:inspect).join(", ")}"
      end

      def integer(value, name)
        return value if value.is_a?(Integer)

        raise TypeError, "#{name} must be an Integer, got #{value.class}"
      end

      def positive(value, name)
        return value if integer(value, name).positive?

        raise ArgumentError, "#{name} must be at least 1, got #{value}"
      end

      def flag(value, name)
        return value if value.equal?(true) || value.equal?(false)

        raise TypeError, "#{name} must be true or false, got #{value.class}"
      end

      # nil for :auto, where every column chunk goes by its first values.
      def dictionary_setting(dictionary)
        case dictionary
        when :auto then nil
        when true, false then dictionary
        else raise ArgumentError, "dictionary must be :auto, true or false, got #{dictionary.inspect}"
        end
      end

      # The Hash that Writer#metadata starts as: a copy, checked as it will
      # be checked again when the file is closed.
      def metadata_seed(metadata)
        return {} if metadata.nil?
        raise TypeError, "metadata must be a Hash or nil, got #{metadata.class}" unless metadata.is_a?(Hash)

        seed = metadata.dup
        metadata_pairs(seed)
        seed
      end

      # The key-value metadata of a file as the pairs it is written from:
      # every key a String or a Symbol, every value a String, all of it
      # UTF-8, and no key twice. Frozen copies, so what is written is what
      # was checked.
      def metadata_pairs(metadata)
        pairs = metadata.map do |key, value|
          name = case key
                 when String then key
                 when Symbol then key.name
                 else raise TypeError, "metadata key #{key.inspect}: expected a String or a Symbol, got #{key.class}"
                 end
          unless value.is_a?(String)
            raise TypeError, "metadata #{name.inspect}: expected a String value, got #{value.class}"
          end
          raise ArgumentError, "metadata #{name.inspect}: this key is the Arrow schema's" if name == ARROW_SCHEMA

          [utf8(name, "metadata key #{name.inspect}"), utf8(value, "metadata #{name.inspect}")]
        end
        repeated = pairs.map(&:first).tally.find { |_name, count| count > 1 }
        raise ArgumentError, "metadata #{repeated.first.inspect}: this key is there twice" if repeated

        pairs
      end

      def utf8(text, what)
        utf8 = text.encoding == Encoding::UTF_8
        return -text if utf8 && text.valid_encoding?
        return -String.new(text, encoding: Encoding::UTF_8) if text.ascii_only?

        raise ArgumentError, "#{what}: the text is not valid UTF-8" if utf8

        raise ArgumentError, "#{what}: the text must be UTF-8, and it is #{text.encoding}"
      end
    end

    private_class_method :_open_path

    # The Parket::Schema of the file: what a reader of it will find.
    attr_reader :schema

    # Where the file is being written: a frozen String.
    attr_reader :path

    # The key-value metadata of the file: a Hash that starts as a copy of
    # the +metadata+ option and is read when the file is closed, so it can
    # be added to while the rows are written.
    #
    #   writer.metadata["watermark"] = last.iso8601(6)
    #
    # A key is a String or a Symbol and a value a String; #close raises
    # TypeError for anything else, and the writer stays open.
    attr_reader :metadata

    # Completes the file: writes what is left of the rows and the footer,
    # and gives the file its name. Returns a Parket::WrittenFile, and the
    # same one on every later call.
    #
    # If this returns, the file is in place and complete. If it raises,
    # nothing is at the destination that was not there before. On a
    # writer that failed or was aborted it raises Parket::ClosedError.
    def close
      return @written if @written

      # Only what is about to be written is checked: a writer that is
      # over says so, whatever its metadata holds by now.
      pairs = _state == :open ? Writer.__send__(:metadata_pairs, @metadata) : []
      figures = _close(pairs)
      @written ||= WrittenFile.__send__(:new, self, @path, @schema, pairs.to_h.freeze, figures)
    end

    def inspect
      state = _state
      "#<#{self.class} path=#{@path.inspect} rows=#{num_rows}#{" (#{state})" unless state == :open}>"
    end

    private

    def set_up(schema, path, metadata)
      @schema = schema
      @path = path
      @metadata = metadata
    end
  end

  class << self
    # Writes a Parquet file. +destination+ is its path: a String, or an
    # object with +to_path+ (Pathname). +schema+ says what the columns
    # are: a Hash of column name to type, as Parket::Schema.new takes it,
    # or a Parket::Schema, such as the one of a reader.
    #
    #   Parket.write("out.parquet", schema: { id: "int64 not null", name: :string }) do |w|
    #     w << [1, "a"]                        # one row
    #     w.append_rows([[2, "b"], [3, "c"]])  # many rows: the fast way
    #   end
    #   # => #<Parket::WrittenFile path="out.parquet" rows=3 row_groups=1 bytes=...>
    #
    # With a block, yields a Parket::Writer. If the block returns, the
    # file is completed and the call returns its Parket::WrittenFile. If
    # the block is left in any other way (an exception, +break+, +throw+,
    # a +return+ through it, a Timeout, the thread being killed) the file
    # is given up: nothing appears at the destination, and what was there
    # before is still there. Only a block that finishes publishes a file.
    # A block that calls Writer#abort makes the call return nil.
    #
    # Without a block, returns the Writer, for the caller to #close or
    # #abort. A writer that is neither is aborted when it is collected.
    #
    # The file is written beside its destination under another name, one
    # that starts with a dot and ends in <tt>.tmp</tt>, and takes the name
    # of the destination when it is complete. A file that is there already
    # is replaced at that moment and not before, and the new file takes
    # over its mode. A destination that is a symbolic link is followed,
    # and what it leads to is replaced.
    #
    # Every option is checked, and the file created, before the block
    # runs: a bad option raises ArgumentError or TypeError and creates
    # nothing, and a directory that does not exist raises Errno::ENOENT.
    #
    # compression::       +:zstd+ (the default), +:snappy+, +:gzip+,
    #                     +:brotli+, +:lz4_raw+ or +:uncompressed+, as a
    #                     Symbol or a String.
    # compression_level:: an Integer the codec takes as its level; +nil+
    #                     is 1 for zstd, 6 for gzip and 1 for brotli.
    # row_group_rows::    how many rows a row group gets: 131,072.
    # row_group_bytes::   the bytes of values, before they are encoded and
    #                     compressed, after which a row group ends early:
    #                     64 MiB. The row group in the file is smaller.
    # statistics::        +false+ writes no smallest and largest value and
    #                     no null count per column chunk and page.
    # dictionary::        +:auto+ lets every column chunk choose by its
    #                     first values; +true+ and +false+ decide for all
    #                     of them.
    # delta::             +false+ writes integers plain where the default
    #                     writes the differences between them.
    # metadata::          a Hash of String or Symbol to String, which
    #                     Writer#metadata starts as.
    # threads::           how many threads encode and compress what was
    #                     appended, beside the thread that appends: +nil+
    #                     is Parket.default_threads, as for Parket.open,
    #                     and 0 has the thread that appends do it all. They
    #                     are started when the file has enough rows to hand
    #                     one some, and a small file is written without.
    #                     The file is the same bytes whatever the number.
    def write(destination, **options)
      writer = Writer.__send__(:open, destination, **options)
      return writer unless block_given?

      begin
        yield writer
        returned = true
      ensure
        # Reached with +returned+ unset by everything that leaves the
        # block without finishing it: an exception, a break, a throw, a
        # return, and the thread being killed.
        writer.abort unless returned
      end
      finish(writer)
    end

    private

    # Closes the writer of a block that returned. A block that aborted it
    # has no file to return, and one that closed it gets the same file.
    def finish(writer)
      closed = false
      return nil if writer.__send__(:_state) == :aborted

      file = writer.close
      closed = true
      file
    ensure
      # Whatever the close was left by, an exception or the thread being
      # killed while it waited for the encoder threads, the block form
      # leaves no writer behind for the GC to clean up after.
      writer.abort unless closed
    end
  end
end
