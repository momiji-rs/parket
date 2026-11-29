# frozen_string_literal: true

module Parket
  # One top-level column of an open file, as returned by Reader#column.
  #
  #   column = reader.column("score", row_groups: 0)
  #   column.name       # => "score"
  #   column.field.type # => :float64
  #   column.to_a       # => [0.0, 0.5, 1.0, ...]
  #
  # A column is a frozen handle: it holds the reader and the selection it
  # was made with, and reads the file each time it is asked for its values.
  # It therefore stops working when its reader is closed.
  class Column
    # Columns come from Reader#column, which checks the selection that the
    # extension is later handed as it is.
    private_class_method :new

    # The column's Parket::Field, the same object Reader#schema holds.
    attr_reader :field

    def initialize(reader, field, row_groups, offset, limit)
      @reader = reader
      @field = field
      @row_groups = row_groups
      @offset = offset
      @limit = limit
      freeze
    end

    # The column's name: a frozen String, the same object as the key of
    # this column in a row Hash.
    def name
      @field.name
    end

    # The selected values as a new Array of Ruby objects: the values
    # Reader#each_row yields for this column, in the same order.
    #
    # The Array is fresh and unfrozen on every call. Its String values are
    # frozen, and the same String object may appear more than once.
    #
    # Raises Parket::UnsupportedError for a column whose type parket cannot
    # read or whose chunks are encrypted, and Parket::ClosedError once the
    # reader is closed.
    def to_a
      @reader.__send__(:_column_to_a, name, @row_groups, @offset, @limit)
    end

    # The selected values as a Parket::Buffer: one frozen String of
    # fixed-width little-endian numbers, for a consumer that takes a
    # column whole, such as Numo::NArray or IO::Buffer.
    #
    #   buffer = reader.column("score").to_buffer
    #   buffer.type               # => :float64
    #   buffer.to_s.unpack("E3")  # => [0.0, 0.5, 1.0]
    #
    # No Ruby object is made per value, and a read that takes more than a
    # moment (five milliseconds) lets other Ruby threads run for the rest
    # of it. See Parket::Buffer for what each column type is packed as,
    # and for how nulls are told from values.
    #
    # Raises Parket::UnsupportedError for a column whose values have no
    # fixed width or no numeric form (strings, binary, decimals, 16-bit
    # floats, lists, maps and structs), and Parket::ClosedError once the
    # reader is closed.
    #
    # An INT96 timestamp column is packed as 64-bit nanoseconds, which
    # reach from 1677 to 2262. If the selected rows hold a moment outside
    # those years, which #to_a reads exactly, this raises
    # Parket::UnsupportedError rather than pack another moment in its
    # place.
    def to_buffer
      Buffer.__send__(:new, @field, *@reader.__send__(:_column_to_buffer, name, @row_groups, @offset, @limit))
    end

    def inspect
      "#<#{self.class} #{name}: #{@field}>"
    end
  end
end
