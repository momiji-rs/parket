# frozen_string_literal: true

module Parket
  # What a file states about the values in one column chunk: one column
  # within one row group. A writer may leave any of it out.
  #
  # min, max::
  #   the smallest and the largest value in the chunk, as the object a cell
  #   of the column reads as: an Integer, a Float, a String, a Date, a
  #   Time, a BigDecimal, +true+ or +false+. A time of day is an Integer of
  #   nanoseconds and a UUID a String of 36 characters, as in a row. Every
  #   one of them is frozen.
  #
  #   Either is nil when the file does not state it, as for a chunk of
  #   nothing but nulls, and always for a column inside a list, a map or a
  #   struct. It is also nil when what the file states cannot be relied on
  #   or handed out: a value written by an old writer that compared in
  #   another order than the type's (unsigned integers, strings, binary),
  #   an INT96 timestamp, a NaN, or a string that was cut inside a
  #   character.
  # null_count::
  #   how many values of the chunk are null, or nil if the file does not
  #   say.
  # distinct_count::
  #   how many different values the chunk has, or nil if the file does not
  #   say. Few writers do.
  # min_exact, max_exact::
  #   whether the file states that +min+ (or +max+) is a value the chunk
  #   really holds. A writer may shorten a long string to something that
  #   sorts no later than the smallest value, or no earlier than the
  #   largest: such a value is still a bound, and this is then false. It is
  #   also false when the file does not say, and when the value is nil.
  #
  # No value of the chunk is below +min+ or above +max+, whichever of them
  # is exact. That makes them fit for leaving row groups out of a scan; see
  # Reader#row_groups. They are the writer's word, though: nothing compares
  # them with the data.
  Statistics = Data.define(:min, :max, :null_count, :distinct_count, :min_exact, :max_exact) do
    class << self
      private

      # Builds a Statistics from an Array of Reader#_row_groups, which is
      # in member order.
      def from_native(row)
        min, max, *rest = row
        new(logical(min).freeze, logical(max).freeze, *rest)
      end

      # What Date.jd calls the first day of 1970.
      EPOCH_JD = 2_440_588
      private_constant :EPOCH_JD

      # The value a cell would hold. The extension has done all of the
      # conversion it can do without calling a Ruby method, and hands over
      # the rest in parts: an Array that starts with what it is to become.
      # The rules are those of the cells, which the extension builds from
      # the same parts: Date.jd, a Time in UTC, and BigDecimal from the
      # unscaled integer and an exponent.
      def logical(raw)
        return raw unless ::Array === raw

        kind, value, detail = raw
        case kind
        when :date then ::Date.jd(value + EPOCH_JD)
        when :timestamp then ::Time.at(value, detail, :nsec, in: "UTC")
        when :decimal then BigDecimal("#{::String === value ? integer(value) : value}e#{-detail}")
        when :uuid then format("%s-%s-%s-%s-%s", *value.unpack("H8H4H4H4H12"))
        end
      end

      # The Integer whose big-endian two's complement form is +bytes+,
      # which is how a decimal wider than 64 bits is stored.
      def integer(bytes)
        magnitude = bytes.unpack1("H*").to_i(16)
        bytes.getbyte(0) < 0x80 ? magnitude : magnitude - (1 << (8 * bytes.bytesize))
      end
    end

    def min_exact?
      min_exact
    end

    def max_exact?
      max_exact
    end
  end

  # One column chunk: what a row group holds of one leaf column. A leaf is
  # a column of plain values, either a top-level column or what a list, a
  # map or a struct is made of in the end; a file stores nothing else.
  #
  # path::              the names that lead to the leaf, joined by ".": a
  #                     frozen String. For a top-level column it is the
  #                     column's name, the same object as in the schema.
  # physical_type::     the Parquet storage type, as in Field#physical_type.
  # compression::       :uncompressed, :snappy, :gzip, :lzo, :brotli, :lz4,
  #                     :zstd or :lz4_raw.
  # encodings::         a frozen Array of every encoding the chunk's pages
  #                     use: :plain, :plain_dictionary, :rle, :bit_packed,
  #                     :delta_binary_packed, :delta_length_byte_array,
  #                     :delta_byte_array, :rle_dictionary,
  #                     :byte_stream_split, :alp.
  # num_values::        how many values the chunk holds, nulls included.
  #                     Inside a list or a map that can be more than the
  #                     row group has rows.
  # compressed_size::   the bytes the chunk takes up in the file.
  # uncompressed_size:: the bytes of its pages once decompressed.
  # statistics::        a Parket::Statistics, or nil if the file keeps none
  #                     for this chunk.
  #
  # Counts and sizes are the file's own figures. A damaged file can state
  # anything, a negative size included.
  ColumnChunk = Data.define(:path, :physical_type, :compression, :encodings, :num_values, :compressed_size,
                            :uncompressed_size, :statistics) do
    class << self
      private

      # +row+ is one chunk of Reader#_row_groups. Chunks that use the same
      # encodings share one Array of them, kept in +encodings+: a file has
      # a chunk per column and row group, and a handful of such lists.
      def from_native(path, physical_type, row, encodings)
        compression, used, num_values, compressed_size, uncompressed_size, statistics = row
        new(path, physical_type, compression, encodings[used] ||= used.freeze, num_values, compressed_size,
            uncompressed_size, statistics && Statistics.__send__(:from_native, statistics))
      end
    end
  end

  # One row group of a file: a run of rows that is stored, and can be read,
  # on its own.
  #
  # index::           its position in the file, from 0: what the
  #                   +row_groups+ option of a scan takes.
  # num_rows::        how many rows it holds.
  # byte_size::       the bytes of its column data once decompressed.
  # compressed_size:: the bytes its column chunks take up in the file.
  # columns::         a frozen Array of Parket::ColumnChunk, one per leaf
  #                   column, in the order of the file's schema.
  #
  # As for a column chunk, the sizes are the file's own figures.
  RowGroup = Data.define(:index, :num_rows, :byte_size, :compressed_size, :columns) do
    class << self
      private

      # Builds the row groups of a file from the two Arrays of
      # Reader#_row_groups: what is true of each leaf column in every row
      # group, and the row groups with their chunks in the same order.
      def from_native(leaves, groups)
        # A path is one String for all of its chunks. That of a top-level
        # column is the very String the schema has for its name.
        paths = leaves.map { |parts, _physical_type| parts.size == 1 ? parts[0] : -parts.join(".") }
        positions = {}
        paths.each_with_index { |path, position| positions[path] ||= position }
        positions.freeze
        encodings = {}
        groups.each_with_index.map do |(num_rows, byte_size, compressed_size, chunks), index|
          columns = chunks.each_with_index.map do |chunk, position|
            ColumnChunk.__send__(:from_native, paths[position], leaves[position][1], chunk, encodings)
          end
          new(index:, num_rows:, byte_size:, compressed_size:, columns: columns.freeze, positions:)
        end.freeze
      end
    end

    # +positions+ is not a member. It maps a path to where its chunk is in
    # +columns+, and Reader#row_groups passes one such Hash to every row
    # group of a file, since they all have the same columns: a lookup by
    # path is then no search, and a file of many row groups keeps one
    # index instead of one each.
    def initialize(index:, num_rows:, byte_size:, compressed_size:, columns:, positions: nil)
      @positions = positions
      super(index:, num_rows:, byte_size:, compressed_size:, columns:)
    end

    # What Marshal writes for a row group: its members, and not the
    # index. Left to itself Marshal writes instance variables as well,
    # and on the way back sets them once the object has its members, by
    # which time a Data object is frozen: the row groups of a reader
    # could be dumped and then not loaded. A row group that was loaded
    # looks its chunks up by going through them, like one made by hand.
    def marshal_dump = to_h

    def marshal_load(members)
      initialize(**members)
    end

    # The chunk of the leaf column with the given path (a String or a
    # Symbol), or at the given Integer position in +columns+; nil if there
    # is none. The path of a top-level column is its name:
    #
    #   group["id"].statistics.max
    #
    # and that of a column inside a list, a map or a struct names the way
    # down to it, as in <tt>group["tags.list.element"]</tt>; see
    # ColumnChunk#path. If two leaves have the same path, which a file with
    # repeated or dotted names can have, this is the first of them.
    def [](key)
      return columns[key] if key.is_a?(Integer)

      path = path_of(key)
      # The index is only where to look first: what it points at is
      # checked, so that an object made with other columns still answers
      # for the columns it has.
      found = columns[@positions[path]] if @positions&.key?(path)
      return found if found && found.path == path

      columns.find { |chunk| chunk.path == path }
    end

    private

    def path_of(key)
      case key
      when String then key
      when Symbol then key.name
      else raise TypeError, "expected a String or Symbol column path or an Integer position, got #{key.class}"
      end
    end
  end
end
