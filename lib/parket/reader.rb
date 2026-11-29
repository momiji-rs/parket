# frozen_string_literal: true

module Parket
  # An open Parquet file, as returned by Parket.open.
  #
  # The extension defines the class and its native methods (+close+,
  # +closed?+, +num_rows+, +num_row_groups+, +path+ and the underscored
  # entry points). This file adds the Ruby half: source dispatch, the
  # accessors built on the native calls, and the keyword arguments and
  # enumerators of the scans.
  #
  # A reader is immutable after open, so it may be shared between threads,
  # and each scan keeps its own state, decode threads included: scans of
  # one reader may run side by side and inside one another.
  class Reader
    class << self
      private

      # The source dispatch of Parket.open. ::IO is tested before +to_path+
      # because every IO, pipes included, responds to +to_path+.
      def open_source(source, threads)
        case source
        when ::String then _open_path(source, threads)
        when ::File then open_file(source, threads)
        when ::IO then _open_bytes(read_io(source), threads)
        else
          if responds?(source, :to_path)
            open_path_like(source, threads)
          elsif responds?(source, :read)
            _open_bytes(read_all(source), threads)
          else
            raise TypeError, "cannot open #{class_of(source)}: expected a String path, a File, an IO, " \
                             "or an object that responds to to_path or read"
          end
        end
      end

      # The extension reads a File through its descriptor, at offsets, and
      # so sees only what has reached the operating system: whatever Ruby
      # still holds in the File's write buffer has to be flushed first, or
      # a file just written through this object is missing its end, which
      # is where the footer is. A File that is a pipe or a socket cannot
      # be read at an offset at all, and is read to its end like any IO.
      def open_file(file, threads)
        file.flush
        stat = file.stat
        return _open_bytes(read_io(file), threads) if stat.pipe? || stat.socket?

        _open_fd(file.fileno, threads)
      end

      # An object with +to_path+. A Tempfile is one, but it is a File
      # behind a delegator: its open descriptor is the file, while its
      # name may be gone (Tempfile#unlink) or belong to another file by
      # now. Only objects with +to_path+ are asked for a File this way;
      # a Zlib::GzipReader also converts to one, and must be read through
      # +read+ instead.
      def open_path_like(source, threads)
        file = ::IO.try_convert(source)
        return open_file(file, threads) if ::File === file && !file.closed?

        _open_path(path_of(source), threads)
      end

      # How much of an IO is read at a time.
      READ_CHUNK = 1 << 20
      private_constant :READ_CHUNK

      # Reads an IO to its end, as bytes. IO#read without a length is a
      # text read: it converts from the IO's external encoding to its
      # internal one, which mangles a Parquet file whenever the two differ
      # (ruby -E, Encoding.default_internal). A read with a length never
      # converts, and unlike IO#binmode it leaves the caller's IO as it is.
      def read_io(io)
        data = ::String.new(encoding: ::Encoding::BINARY)
        chunk = ::String.new
        data << chunk while io.read(READ_CHUNK, chunk)
        data
      end

      # Read in Ruby rather than from the extension, so that whatever the
      # source raises reaches the caller with its class intact.
      def read_all(source)
        data = source.read
        return data if ::String === data

        raise TypeError, "#{class_of(source)}#read returned #{class_of(data)}, expected a String"
      end

      def path_of(source)
        path = source.to_path
        return path if ::String === path

        raise TypeError, "#{class_of(source)}#to_path returned #{class_of(path)}, expected a String"
      end

      RESPOND_TO = ::Kernel.instance_method(:respond_to?)
      CLASS_OF = ::Kernel.instance_method(:class)
      private_constant :RESPOND_TO, :CLASS_OF

      # +respond_to?+ for any object. A BasicObject has no such method;
      # it is asked first all the same, because a proxy built on
      # BasicObject forwards the question to the object it wraps.
      def responds?(source, name)
        source.respond_to?(name)
      rescue ::NoMethodError => e
        raise unless e.name == :respond_to? && e.receiver.equal?(source)

        RESPOND_TO.bind_call(source, name)
      end

      # The class of any object, for messages: a BasicObject has no
      # +class+ method either.
      def class_of(object)
        CLASS_OF.bind_call(object)
      end
    end

    private_class_method :_open_path, :_open_fd, :_open_bytes

    # The file's Parket::Schema.
    def schema
      ensure_open
      return @schema if @schema

      remember(:@schema, Schema.__send__(:from_native, _schema))
    end

    # The top-level column names: a frozen Array of frozen Strings.
    def column_names
      schema.names
    end

    # The file's row groups: a frozen Array of Parket::RowGroup, in file
    # order. Each lists its column chunks and, where the file has them,
    # the statistics of every chunk.
    #
    # The statistics say which row groups a scan need not read. This reads
    # the rows whose id is at least 1,500,000, and none of the row groups
    # in which no id is that large:
    #
    #   groups = reader.row_groups.select { |g| g["id"].statistics.max >= 1_500_000 }.map(&:index)
    #   reader.each_row(row_groups: groups) { |row| }
    #
    # A file need not have statistics, though, and a chunk of nothing but
    # nulls has no largest value: where that can happen, ask for
    # <tt>g["id"].statistics&.max</tt> and keep the row group if it is nil.
    #
    # The Array and everything in it is frozen and holds no reference to
    # the reader, so it stays valid after #close.
    def row_groups
      ensure_open
      return @row_groups if @row_groups

      remember(:@row_groups, RowGroup.__send__(:from_native, *_row_groups))
    end

    # The file's key-value metadata: a frozen Hash of String keys to String
    # or nil values. If the file repeats a key, the last value wins.
    def metadata
      file_info[2]
    end

    # The application that wrote the file, or nil if the file does not say.
    def created_by
      file_info[0]
    end

    # The Parquet format version the file declares, an Integer.
    def format_version
      file_info[1]
    end

    # Yields the file one row at a time, each as a Hash of column name to
    # value, or with <tt>as: :array</tt> as an Array of the values in column
    # order. Returns +self+.
    #
    #   reader.each_row { |row| row["name"] }
    #   reader.each_row(as: :array, columns: %w[id name]) { |id, name| }
    #   reader.each_row(row_groups: 2..3, offset: 10, limit: 5) { |row| }
    #
    # +columns+, +row_groups+, +offset+ and +limit+ select what is read; see
    # "Selecting what a scan reads" below. A column whose type parket cannot
    # read raises Parket::UnsupportedError only if it is selected.
    #
    # Every row is a fresh, unfrozen Hash or Array. The keys of a Hash are
    # frozen Strings, the same objects in every row and in +schema+. Every
    # String value is frozen as well, and the same String object may appear
    # in more than one row: a column whose values repeat may be read with
    # one String for each distinct value. Which columns and scans are read
    # that way is a matter of speed, and may change.
    #
    # Two selected columns of the same name cannot be keys of one Hash:
    # that raises Parket::Error. <tt>as: :array</tt> reads such a file, and
    # so does a +columns+ list, in which a name stands for the first column
    # that has it.
    #
    # Without a block, returns an Enumerator whose +size+ is the number of
    # rows. The arguments are checked right away, not at the first +next+,
    # and every run of the Enumerator is a scan of its own.
    #
    # == Selecting what a scan reads
    #
    # These options are shared by #each_row, #each_batch and #column (which
    # takes a single name in place of +columns+).
    #
    # columns::    an Array of top-level column names, String or Symbol,
    #              matched exactly. The output has these columns in this
    #              order; +nil+ reads every column in file order. An unknown
    #              name raises Parket::ColumnNotFoundError, an empty list or
    #              a repeated name ArgumentError.
    # row_groups:: an Integer, an Array of Integers or a Range: the row
    #              groups to read, in the order given; +nil+ reads all of
    #              them in file order. A Range may be open at either end.
    #              An index that is negative or past the last row group
    #              raises IndexError, a repeated one ArgumentError. An
    #              empty Array or Range selects no rows.
    # offset::     how many of the selected rows to skip first.
    # limit::      how many rows to read after that; +nil+ reads the rest.
    #
    # +offset+ and +limit+ count rows after +row_groups+ is applied, in the
    # order the row groups are read. Row groups that fall entirely outside
    # them are never read from the file, and only the selected columns are
    # ever decoded. Within a row group the rows before +offset+ are passed
    # over by their page headers, unless a list or a map column is
    # selected: then they are decoded and dropped, which takes as long as
    # reading them, on a decode thread if the reader has any.
    def each_row(as: :hash, columns: nil, row_groups: nil, offset: 0, limit: nil, &)
      as_array = array_shape?(as)
      columns = column_selection(columns)
      row_groups = row_group_selection(row_groups)
      offset = row_offset(offset)
      limit = row_limit(limit)
      unless block_given?
        # Called for its checks; the count itself is taken again whenever
        # the Enumerator is asked for its size.
        _scan_size(nil, as_array, columns, row_groups, offset, limit)
        return enum_for(:each_row, as:, columns:, row_groups:, offset:, limit:) do
          _scan_size(nil, as_array, columns, row_groups, offset, limit)
        end
      end

      _each_row(as_array, columns, row_groups, offset, limit, &)
      self
    end

    # Yields the file one batch of rows at a time, each as a Hash of column
    # name to Array of values, or with <tt>as: :array</tt> as an Array of
    # those Arrays in column order. Returns +self+.
    #
    #   reader.each_batch(size: 8192) { |cols| cols["age"].sum }
    #
    # A batch holds at most +size+ rows and never spans two row groups;
    # within a row group every batch but the last holds exactly +size+ of
    # the rows selected there. A file with no rows yields nothing.
    #
    # +columns+, +row_groups+, +offset+ and +limit+ select what is read, as
    # for #each_row. A column whose type parket cannot read raises
    # Parket::UnsupportedError only if it is selected.
    #
    # The Hash and its Arrays are fresh and unfrozen. Its keys, and every
    # String value, are frozen, and the same String object may appear more
    # than once.
    #
    # Without a block, returns an Enumerator whose +size+ is the number of
    # batches. The arguments are checked right away, not at the first
    # +next+, and every run of the Enumerator is a scan of its own.
    def each_batch(size: 8192, as: :hash, columns: nil, row_groups: nil, offset: 0, limit: nil, &)
      as_array = array_shape?(as)
      size = batch_size(size)
      columns = column_selection(columns)
      row_groups = row_group_selection(row_groups)
      offset = row_offset(offset)
      limit = row_limit(limit)
      unless block_given?
        # Called for its checks; the count itself is taken again whenever
        # the Enumerator is asked for its size.
        _scan_size(size, as_array, columns, row_groups, offset, limit)
        return enum_for(:each_batch, size:, as:, columns:, row_groups:, offset:, limit:) do
          _scan_size(size, as_array, columns, row_groups, offset, limit)
        end
      end

      _each_batch(size, as_array, columns, row_groups, offset, limit, &)
      self
    end

    # One top-level column, as a Parket::Column. +name+ is a String or a
    # Symbol; a name that occurs more than once in the file stands for the
    # first column that has it.
    #
    #   reader.column("score").to_a
    #   reader.column(:id, row_groups: 3, limit: 10).to_a
    #
    # +row_groups+, +offset+ and +limit+ select rows as for #each_row. The
    # arguments are checked here; the file is not read until the column is
    # asked for its values.
    def column(name, row_groups: nil, offset: 0, limit: nil)
      field = schema.fetch(column_name(name))
      Column.__send__(:new, self, field, row_group_selection(row_groups), row_offset(offset), row_limit(limit))
    end

    def inspect
      opened_from = path
      head = opened_from ? "#<#{self.class} path=#{opened_from.inspect}" : "#<#{self.class}"
      detail = begin
        "rows=#{num_rows} row_groups=#{num_row_groups}"
      rescue ClosedError
        "(closed)"
      end
      "#{head} #{detail}>"
    end

    private

    # The memoized accessors would otherwise keep answering after close,
    # while every native call raises.
    def ensure_open
      raise ClosedError, "reader is closed" if closed?
    end

    def file_info
      ensure_open
      return @file_info if @file_info

      created_by, version, pairs = _file_info
      remember(:@file_info, [created_by, version, pairs.to_h.freeze].freeze)
    end

    def array_shape?(shape)
      case shape
      when :hash then false
      when :array then true
      else raise ArgumentError, "as must be :hash or :array, got #{shape.inspect}"
      end
    end

    def batch_size(size)
      unless size.is_a?(Integer) && size >= 1
        raise ArgumentError, "size must be a positive Integer, got #{size.inspect}"
      end

      # No batch holds more rows than the file, so a larger size reads the
      # same. Capping it keeps any Integer, however big, convertible.
      [size, [num_rows, 1].max].min
    end

    # The selected column names as a frozen Array of frozen Strings, or nil
    # for every column. The extension checks the names again; checking here
    # first gives an unknown name the message Schema#fetch gives it.
    def column_selection(columns)
      return nil if columns.nil?
      raise TypeError, "columns must be an Array or nil, got #{columns.class}" unless columns.is_a?(Array)
      raise ArgumentError, "columns must not be empty" if columns.empty?

      names = columns.map { |column| column_name(column) }
      repeated = names.tally.find { |_name, count| count > 1 }
      raise ArgumentError, "column #{repeated[0].inspect} is selected more than once" if repeated

      known = schema
      names.each { |name| known.fetch(name) }
      names.freeze
    end

    def column_name(column)
      case column
      when String then -column
      when Symbol then column.name
      else raise TypeError, "a column name must be a String or Symbol, got #{column.class}"
      end
    end

    # The selected row group indices as a frozen Array, or nil for every
    # row group. Checked here rather than left to the extension, which
    # takes native integers: a negative or huge index has to raise
    # IndexError, not fail to convert.
    def row_group_selection(row_groups)
      return nil if row_groups.nil?

      count = num_row_groups
      indices =
        case row_groups
        when Integer then [row_groups]
        when Range then row_group_range(row_groups, count)
        when Array then row_groups
        else
          raise TypeError, "row_groups must be an Integer, an Array, a Range or nil, got #{row_groups.class}"
        end

      indices.each { |index| check_row_group(index, count) }
      repeated = indices.tally.find { |_index, times| times > 1 }
      raise ArgumentError, "row group #{repeated[0]} is selected more than once" if repeated

      indices.dup.freeze
    end

    def check_row_group(index, count)
      raise TypeError, "a row group index must be an Integer, got #{index.class}" unless index.is_a?(Integer)
      return if index >= 0 && index < count

      raise IndexError, "row group #{index} is out of range for a file with #{count} row groups"
    end

    # The indices a Range stands for. Its ends are checked before it is
    # expanded, so that a Range far past the last row group raises instead
    # of building an Array of that length. A negative end raises as well,
    # rather than making the Range empty: 2..-1 is not "from 2 on" here.
    def row_group_range(range, count)
      first = range.begin
      last = range.end
      unless [first, last].all? { |bound| bound.nil? || bound.is_a?(Integer) }
        raise TypeError, "a row group Range must have Integer ends, got #{range.inspect}"
      end

      first ||= 0
      check_row_group(first, count) if first.negative?
      check_row_group(last, count) if last&.negative?
      stop = last.nil? ? count : last + (range.exclude_end? ? 0 : 1)
      return [] if first >= stop

      check_row_group([first, count].max, count) if stop > count
      (first...stop).to_a
    end

    def row_offset(offset)
      return row_count(offset) if offset.is_a?(Integer) && offset >= 0

      raise ArgumentError, "offset must be a non-negative Integer, got #{offset.inspect}"
    end

    def row_limit(limit)
      return nil if limit.nil?
      return row_count(limit) if limit.is_a?(Integer) && limit >= 0

      raise ArgumentError, "limit must be a non-negative Integer or nil, got #{limit.inspect}"
    end

    # No scan has more rows than the file, so a larger offset or limit reads
    # the same. Capping it keeps any Integer, however big, convertible.
    def row_count(count)
      [count, num_rows].min
    end

    # A frozen reader has nowhere to keep the value, so it rebuilds it on
    # every call instead of raising FrozenError from a read-only accessor.
    def remember(ivar, value)
      instance_variable_set(ivar, value) unless frozen?
      value
    end

    private :_schema, :_file_info, :_row_groups, :_scan_size, :_each_batch, :_each_row, :_column_to_a
  end
end
