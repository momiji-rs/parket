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
  # The exception itself is one of Ruby's own, and no Parket::Error:
  # TypeError for a value of a class the column does not take and for nil
  # in a column that is not nullable, RangeError for a value the type
  # cannot hold, EncodingError for a String that is not UTF-8 text,
  # ArgumentError for a row that does not have one value per column and
  # for a Hash row with a key that is no column. So
  # <tt>rescue Parket::Error</tt> does not catch bad data, and
  # <tt>rescue Parket::RowError</tt> catches nothing else.
  #
  # The message starts with the row and the column and has the type of the
  # column, as in
  #
  #   row 150000, column "amount" (decimal(12, 2)): 12.345 has 3 fractional digits and the column keeps 2
  #
  # It names the class of the value and, for a number, the number, cut to
  # 40 digits. The text of a String is never in it.
  #
  # The writer stays usable: an append that raises one has appended the
  # rows before the row it names, and nothing of that row, so the append
  # can be made again from that row or from the one after it. Of several
  # values that would be refused, the one in the earliest row is reported,
  # and of several in that row the leftmost.
  module RowError
    # The row the value was for, as its index in the file, from 0. This is
    # Writer#num_rows as the append that raised left it.
    attr_reader :row

    # The name of the column the value was for, or nil if the fault is that
    # of the row as a whole.
    attr_reader :column
  end

  # What Writer#close returns, and Parket.write with a block: the file that
  # was written.
  #
  #   file = Parket.write("out.parquet", schema: { id: :int64 }) { |w| w << [1] }
  #   file.inspect  # => "#<Parket::WrittenFile path=\"out.parquet\" rows=1 row_groups=1 bytes=...>"
  #
  # path::           where it is: a frozen String, or nil for a file that
  #                  was written to a File or an IO.
  # num_rows::       how many rows it has.
  # num_row_groups:: how many row groups. A file without rows has none.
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
  #   writer = Parket.write("out.parquet", schema: { id: "int64 not null", name: :string })
  #   writer << [1, "a"]                               # one row
  #   writer.append_rows([[2, "b"], { id: 3 }])        # rows: Arrays or Hashes
  #   writer.append_batch(id: [4, 5], name: %w[d e])   # columns
  #   writer.num_rows                                  # => 5
  #   writer.close  # => #<Parket::WrittenFile path="out.parquet" rows=5 row_groups=1 bytes=...>
  #
  # The extension defines the class and its native methods: +<<+,
  # +append_rows+, +append_batch+, +abort+, +num_rows+, +closed?+ and the
  # underscored entry points. This file adds the Ruby half: the checks of
  # the options, the dispatch on the destination, #metadata and #close.
  #
  # == Appending
  #
  # <tt>writer << row</tt>::
  #   Appends one row and returns the writer. A row is an Array with one
  #   value per column, in the order of the schema, or a Hash of column
  #   name to value, with Strings or Symbols for keys. The row is
  #   appended, or the writer is as it was.
  # <tt>writer.append_rows(rows)</tt>::
  #   Appends an Array of such rows and returns the writer. The rows are
  #   converted in one call, which costs about a third per row of what
  #   +<<+ costs: the way to append rows that come in batches. An
  #   Enumerator is not taken (TypeError).
  # <tt>writer.append_batch(columns)</tt>::
  #   Appends whole columns and returns the writer: what
  #   Reader#each_batch yields. +columns+ is a Hash of column name to
  #   column, or an Array of columns in the order of the schema. It has
  #   every column of the schema and no other, all of one length
  #   (ArgumentError). A column is an Array of values or a Parket::Buffer
  #   (TypeError for anything else).
  #
  # The file does not depend on which of the three its rows came by, nor
  # on the size of the calls.
  #
  # In a row that is a Hash, a column without a key is +nil+. A key that
  # is no column raises ArgumentError, as do a column that is there under
  # its String and under its Symbol, a key that is neither, and a Hash
  # that compares by identity. The default of the Hash and its default
  # proc are not asked.
  #
  # == Values
  #
  # +nil+ is a null in a column that is nullable, and a TypeError in one
  # that is not. Any other value is taken as what it is or refused: no
  # +to_s+, +to_str+, +to_i+, +to_int+, +to_f+ or +coerce+ is called, and
  # only +true+ and +false+ are booleans.
  #
  # boolean::            +true+, +false+.
  # int8 .. uint64::     an Integer in the range of the type. A Float is
  #                      refused, also one without a fraction.
  # float64::            a Float; an Integer up to 2**53 either way.
  # float32::            a Float, rounded to the nearest float32; an
  #                      Integer up to 2**24 either way.
  # string::             a String that is valid UTF-8, or one of ASCII
  #                      characters alone in any encoding ASCII fits in; a
  #                      Symbol. Nothing is transcoded.
  # binary::             a String, its bytes as they are.
  # fixed_binary(n)::    a String of n bytes.
  # uuid::               a String of the 36 characters of a UUID, in
  #                      either case.
  # date::               a Date; a DateTime, as its own calendar day. Not
  #                      a Time, whose day depends on the zone.
  # time(unit)::         an Integer: the nanoseconds since midnight,
  #                      whatever the unit, and a whole number of the unit.
  #                      It is what a reader returns for such a column.
  # timestamp(unit, UTC):: a Time in any zone: its instant. An object that
  #                      is no Time and whose +utc+ returns one, such as
  #                      an ActiveSupport::TimeWithZone. What the value
  #                      holds below the unit is dropped, towards the
  #                      past. Not a Date or a DateTime.
  # timestamp(unit)::    the same objects: what the clock of the value
  #                      reads, its instant plus its own offset from UTC.
  # decimal(p, s)::      a BigDecimal with no more than s digits after
  #                      the point, zeros at the end not counted, or an
  #                      Integer. Never a Float, and nothing is rounded.
  #
  # A value that is refused raises TypeError, RangeError or EncodingError
  # with the row and the column: see Parket::RowError. The writer stays
  # usable, with the rows before that row appended. A single value has at
  # most 1 GiB (RangeError).
  #
  # == Buffers
  #
  # A column of a batch may be a Parket::Buffer: the one that
  # Column#to_buffer returned, validity included, or one that Buffer.for
  # made of packed values. Its values go in without a Ruby object each.
  #
  # A column takes a buffer of the element type it is packed as (the table
  # of Parket::Buffer): an integer or a float column its own type, a
  # boolean column +:uint8+ with bytes of 0 and 1 (RangeError for any
  # other), a date column +:int32+ days, a timestamp column +:int64+ and
  # a time column +:int32+ (ms) or +:int64+, both counted in the unit of
  # the column. A buffer that has a #field goes only into a column whose
  # type prints as that of the field. Anything else is ArgumentError.
  # String, binary, fixed_binary, uuid and decimal columns take no buffer
  # (TypeError). Apart from the bytes of a boolean, the numbers of a
  # buffer are not looked at.
  #
  # == State
  #
  # +num_rows+::  how many rows were appended so far. It is right after
  #               any error, and is the row that the next append starts
  #               at.
  # +closed?+::   whether the writer is over: closed, aborted or failed.
  # +abort+::     gives the file up and returns +nil+. What was written
  #               for a path is removed, and nothing appears at the
  #               destination; a File or an IO is left with what was
  #               written and no footer. It may be repeated, and does
  #               nothing after a #close that returned.
  #
  # After #close or +abort+ an append raises Parket::ClosedError. A writer
  # fails when its destination or its encoder does (a full disk, an
  # exception of the +write+ of an IO, an error inside arrow-rs): the
  # error is raised once, in its own class, by the append or the #close
  # that meets it, and every append and #close after that raises
  # Parket::ClosedError with its text.
  #
  # == Threads
  #
  # A writer is for one thread at a time: an append, a close or an abort
  # that is made while another is under way raises Parket::Error. #schema,
  # #path, #metadata, #num_rows, #closed? and #inspect answer at any time,
  # from any thread.
  #
  # An append converts its values with the GVL held, and gives way to
  # other threads as Ruby code that computes does. Where it has to wait
  # for the threads that encode, it releases the GVL once its waits add up
  # to five milliseconds. An +append_batch+ of nothing but buffers, of
  # 32 MiB of values or more, runs with the GVL released. An append that
  # an interrupt ends (Timeout, Thread#raise, Thread#kill) has appended
  # the rows it had handed to the encoder, as #num_rows says, and the
  # writer can go on from there.
  #
  # A writer cannot be used in a process forked from the one that opened
  # it: there its appends and its #close raise Parket::Error, and the file
  # of the parent is left alone.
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

    # How many column names a message lists.
    NAMES_IN_ERROR = 20

    private_constant :ROW_GROUP_ROWS, :ROW_GROUP_BYTES, :CODECS, :ARROW_SCHEMA, :MOST, :NAMES_IN_ERROR

    class << self
      private

      # What Parket.write does before its block: checks every option,
      # resolves the schema, and only then creates anything.
      def open(destination, schema:, compression: :zstd, compression_level: nil, row_group_rows: ROW_GROUP_ROWS,
               row_group_bytes: ROW_GROUP_BYTES, statistics: true, dictionary: :auto, delta: true, metadata: nil,
               threads: nil, fsync: false)
        kind, target = destination_of(destination)
        schema = written_schema(schema)
        native = schema.__send__(:to_native)
        codec = codec_name(compression)
        level = integer(compression_level, "compression_level") unless compression_level.nil?
        rows = [positive(row_group_rows, "row_group_rows"), MOST].min
        bytes = [positive(row_group_bytes, "row_group_bytes"), MOST].min
        statistics = flag(statistics, "statistics")
        dictionary = dictionary_setting(dictionary, schema)
        delta = flag(delta, "delta")
        pairs = metadata_seed(metadata)
        threads = threads.nil? ? Parket.default_threads : Parket.__send__(:check_threads, threads, "threads")
        fsync = flag(fsync, "fsync")
        settings = [native, codec, level, rows, bytes, statistics, dictionary, delta, threads]
        writer = case kind
                 when :path then _open_path(target, fsync, *settings)
                 when :file then _open_file(target.fileno, fsync, *settings)
                 else open_io(target, fsync, settings)
                 end
        writer.__send__(:set_up, schema, (target if kind == :path), pairs)
        writer
      end

      # What kind of destination +destination+ is, and what is written
      # to: +:path+ and a frozen String, +:file+ and a File on a regular
      # file, or +:io+ and an object to call +write+ on. The dispatch is
      # that of Reader.open_source for its sources. ::IO is tested before
      # +to_path+ because every IO, pipes included, responds to +to_path+.
      def destination_of(destination)
        case destination
        when ::String then [:path, -destination.dup]
        when ::File then file_or_io(destination)
        when ::IO then [:io, destination]
        else
          if responds?(destination, :to_path)
            path_like(destination)
          elsif responds?(destination, :write)
            [:io, destination]
          else
            raise TypeError, "cannot write to #{class_of(destination)}: expected a String path, a File, an IO, " \
                             "or an object that responds to to_path or write"
          end
        end
      end

      # An object with +to_path+. A Tempfile is one, but it is a File
      # behind a delegator: its open descriptor is the file, while its
      # name may be gone or belong to another file by now. One that is
      # closed is only its name, like a Pathname.
      def path_like(destination)
        file = ::IO.try_convert(destination)
        return file_or_io(file) if ::File === file && !file.closed?

        path = destination.to_path
        return [:path, -path.dup] if ::String === path

        raise TypeError, "#{class_of(destination)}#to_path returned #{class_of(path)}, expected a String"
      end

      # The extension writes to a File through its descriptor, so what
      # Ruby still holds of earlier writes to it has to be out first: a
      # File that is not empty is then seen not to be. A File on anything
      # but a regular file (a pipe, a socket, a terminal) is written to
      # like any IO, by its +write+.
      def file_or_io(file)
        file.flush
        file.stat.file? ? [:file, file] : [:io, file]
      end

      # Opens a writer on an object with +write+, and puts the object in
      # binary mode if it has one: an IO in text mode would convert the
      # bytes of the file to its external encoding, or their line ends.
      def open_io(destination, fsync, settings)
        if fsync
          raise ArgumentError, "fsync: true is for a path or a File; an IO is written by its write method, " \
                               "and what becomes of the bytes there is the IO's business"
        end

        writer = _open_io(destination, copied_by_write?(destination), *settings)
        begin
          destination.binmode if responds?(destination, :binmode)
          opened = true
        ensure
          writer.abort unless opened
        end
        writer
      end

      RESPOND_TO = ::Kernel.instance_method(:respond_to?)
      CLASS_OF = ::Kernel.instance_method(:class)
      METHOD = ::Kernel.instance_method(:method)
      private_constant :RESPOND_TO, :CLASS_OF, :METHOD

      # Whether the +write+ of +destination+ is StringIO#write itself, as
      # the extension defines it. That copies what it is given, so the
      # writer empties each String once it was written, and megabytes of
      # them do not wait for the collector beside the copy the StringIO
      # has. Any other +write+ may keep its String, and is left with it;
      # IO#write keeps the bytes itself until the next collection,
      # whatever is done to the String.
      def copied_by_write?(destination)
        return false unless defined?(::StringIO)

        write = METHOD.bind_call(destination, :write)
        write.owner.equal?(::StringIO) && write.source_location.nil?
      rescue ::NameError
        false
      end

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

      # nil for :auto, where every column chunk goes by its first values;
      # for a Hash, an Array with one of the three for every column of
      # +schema+, in its order.
      def dictionary_setting(dictionary, schema)
        case dictionary
        when :auto then nil
        when true, false then dictionary
        when ::Hash then dictionary_by_column(dictionary, schema)
        else
          raise ArgumentError, "dictionary must be :auto, true, false or a Hash of column name to one of them, " \
                               "got #{dictionary.inspect}"
        end
      end

      # The +dictionary+ option as a Hash: what it says of each column it
      # names, by the name as a String or a Symbol, and :auto for the
      # columns it does not name. A name that is no column is refused, as
      # a key of a row that is a Hash is: it is a column whose name was
      # mistyped more often than one that was meant to be ignored.
      def dictionary_by_column(dictionary, schema)
        chosen = {}
        dictionary.each do |key, value|
          name = case key
                 when ::String then key
                 when ::Symbol then key.name
                 else raise TypeError, "dictionary key #{key.inspect}: expected a String or a Symbol, got #{key.class}"
                 end
          raise ArgumentError, unknown_column(name, schema) unless schema.key?(name)

          name = schema[name].name
          raise ArgumentError, "dictionary #{name.inspect}: this column is there twice" if chosen.key?(name)

          chosen[name] = case value
                         when :auto then nil
                         when true, false then value
                         else
                           raise ArgumentError,
                                 "dictionary #{name.inspect}: must be :auto, true or false, got #{value.inspect}"
                         end
        end
        schema.names.map { |name| chosen[name] }
      end

      def unknown_column(name, schema)
        listed = schema.names.first(NAMES_IN_ERROR).map(&:inspect).join(", ")
        more = schema.size - NAMES_IN_ERROR
        listed += ", ... (#{more} more)" if more.positive?
        # A name of other bytes than a column's may print as the column's
        # does: the name of a column is UTF-8.
        utf8 = name.ascii_only? || (name.encoding == Encoding::UTF_8 && name.valid_encoding?)
        "dictionary: unknown column #{name.inspect}#{", a name in #{name.encoding}" unless utf8}; " \
          "the schema has #{listed}"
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

    private_class_method :_open_path, :_open_file, :_open_io

    # The Parket::Schema of the file: what a reader of it will find.
    attr_reader :schema

    # Where the file is being written: a frozen String, or nil if it is
    # written to a File or an IO.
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
    # For a path: if this returns, the file is in place and complete. If
    # it raises, nothing is at the destination that was not there before,
    # with one exception: under <tt>fsync: true</tt>, a sync of the
    # directory that fails does so after the file was given its name, and
    # is raised as its Errno with the file in place and the writer closed.
    #
    # For a File or an IO: if this returns, the footer is written. If it
    # raises, the File or the IO holds a part of the file without a
    # footer, which no reader takes for a file. Whatever leaves the
    # +write+ of an IO other than its return, its own exception or an
    # interrupt, fails the writer, whatever the IO was given by then.
    #
    # On a writer that failed or was aborted it raises
    # Parket::ClosedError, which says what it failed with.
    def close
      return @written if @written

      # Only what is about to be written is checked: a writer that is
      # over says so, whatever its metadata holds by now. What was written
      # is kept: a close that raised after the file was in place leaves
      # the file to be returned by the next.
      @pairs = Writer.__send__(:metadata_pairs, @metadata) if _state == :open
      figures = _close(@pairs || [])
      @written ||= WrittenFile.__send__(:new, self, @path, @schema, (@pairs || []).to_h.freeze, figures)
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
    # Writes a Parquet file to +destination+: a path (a String, or an
    # object with +to_path+ such as a Pathname), a File, or an IO or any
    # other object with +write+ (StringIO). +schema+ says what the columns
    # are: a Hash of column name to type, as Parket::Schema.new takes it,
    # or a Parket::Schema, such as the one of a reader. The columns are
    # flat: Parket::Field.parse lists the types, and a list, a map or a
    # struct raises Parket::UnsupportedError.
    #
    #   Parket.write("out.parquet", schema: { id: "int64 not null", name: :string }) do |w|
    #     w << [1, "a"]                        # one row
    #     w.append_rows([[2, "b"], [3, "c"]])  # many rows: the fast way
    #   end
    #   # => #<Parket::WrittenFile path="out.parquet" rows=3 row_groups=1 bytes=...>
    #
    # With a block, yields a Parket::Writer. If the block returns, the
    # file is completed and the call returns its Parket::WrittenFile, not
    # the value of the block as Parket.open does. If the block is left in
    # any other way (an exception, +break+, +throw+, a +return+ through
    # it, a Timeout, the thread being killed) the file is given up:
    # nothing appears at the destination, and what was there before is
    # still there. Only a block that finishes publishes a file; +next+
    # finishes it. A block that calls Writer#abort makes the call return
    # nil.
    #
    # Without a block, returns the Writer, for the caller to #close or
    # #abort. A writer that is neither is aborted when it is collected.
    #
    # A path is written atomically. The file is written beside its
    # destination under another name, <tt>.NAME.PID.N.tmp</tt> (the name
    # of the destination, the id of the process, a count), which no
    # listing of <tt>*.parquet</tt> matches, and takes the name of the
    # destination when it is complete. A file that is there already is
    # replaced at that moment and not before, and the new file takes over
    # its mode. A destination that is a symbolic link is followed, and
    # what it leads to is replaced. A write that is given up or fails
    # removes what it wrote; a process that is killed, or leaves by
    # <tt>exit!</tt>, leaves the file under that other name behind.
    #
    # A File or an IO is not written atomically: a write that fails or is
    # given up leaves it with the first part of a file and no footer,
    # which every reader rejects.
    #
    # A File on a regular file, also one behind a delegator (Tempfile),
    # is flushed and then written through its descriptor, by the
    # extension, without a call of its methods. It must be open for
    # writing (IOError), and empty and at its start (ArgumentError): a
    # Parquet file is the whole file. Its position moves with what is
    # written; it is neither closed nor renamed.
    #
    # Anything else with +write+ (a pipe, a socket, a StringIO, an object
    # of your own) is put in binary mode if it has +binmode+, and then
    # given the file by calls of +write+ on the thread that appends, each
    # with a binary String of four to eight megabytes, and at the close
    # one with what is left and the footer: a file of less than four
    # megabytes is one call. A +write+ that returns fewer bytes than it
    # was given is called again with what is left, in pieces of about
    # twice what it took; one that returns 0 or no Integer raises
    # Parket::Error; what it raises itself is raised as it is. Whatever
    # the IO held before is still there: start it empty.
    #
    # Every option is checked, and the destination opened, before the
    # block runs: a bad option raises ArgumentError or TypeError and
    # creates nothing, a directory that does not exist raises
    # Errno::ENOENT, and a destination that is none of the above raises
    # TypeError.
    #
    # Beyond the rows it is given, a writer holds at most two row groups
    # of values as they were appended (or one row group and 64 MiB, if
    # that is less), and 64 MiB besides: 192 MiB with the +row_group_bytes+
    # it has unless told, 128 MiB at 16 MiB, whatever the size of the file
    # and however slowly the destination takes it. With <tt>threads: 0</tt>
    # it holds one row group. That memory is outside Ruby's heap, and the
    # process can show more of it than the writer holds, by what its
    # allocator keeps of what the writer gave back.
    #
    # compression::       +:zstd+ (the default), +:snappy+, +:gzip+,
    #                     +:brotli+, +:lz4_raw+ or +:uncompressed+, as a
    #                     Symbol or a String.
    # compression_level:: an Integer the codec takes as its level: -131072
    #                     to 22 for zstd, 0 to 9 for gzip, 0 to 11 for
    #                     brotli. +nil+ is 1 for zstd, 6 for gzip and 1
    #                     for brotli. ArgumentError for a level out of
    #                     range, and for a codec that has no levels.
    # row_group_rows::    how many rows a row group gets: 131,072.
    # row_group_bytes::   the bytes of values, before they are encoded and
    #                     compressed, after which a row group ends early:
    #                     64 MiB. The row group in the file is smaller.
    # statistics::        +false+ writes no smallest and largest value and
    #                     no null count per column chunk and page. A
    #                     fixed_binary column of more than 64 bytes has
    #                     none either way: a bound is cut to 64 bytes, and
    #                     one that is cut is no value of such a column.
    # dictionary::        +:auto+ lets every column chunk choose by its
    #                     first values; +true+ and +false+ decide for all
    #                     of them. A Hash of column name (String or
    #                     Symbol) to one of the three decides for the
    #                     columns it names, and the others choose:
    #                     <tt>{ id: false, state: true }</tt>. A boolean
    #                     column is written without one whatever is said.
    # delta::             +false+ writes plain where the default writes the
    #                     differences between one value and the next: in
    #                     integer, date, time and timestamp columns and in
    #                     decimals of up to 18 digits, where they are not
    #                     written through a dictionary.
    # metadata::          a Hash of String or Symbol to String, which
    #                     Writer#metadata starts as.
    # threads::           how many threads encode and compress what was
    #                     appended, beside the thread that appends: +nil+
    #                     is Parket.default_threads, as for Parket.open,
    #                     and 0 has the thread that appends do it all. They
    #                     are started when the file has enough rows to hand
    #                     one some, and a small file is written without.
    #                     The file is the same bytes whatever the number.
    # fsync::             +true+ has the operating system write the file to
    #                     its device before the call returns: a path's file
    #                     before it is renamed and its directory after, or
    #                     the descriptor of a File. ArgumentError with an
    #                     IO. Off by default.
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
