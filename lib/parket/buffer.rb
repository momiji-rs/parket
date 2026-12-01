# frozen_string_literal: true

module Parket
  # One column as packed numbers: a frozen binary String that holds every
  # value at a fixed width, little-endian, one after the other. Returned by
  # Column#to_buffer, and made of packed values of your own by Buffer.for.
  #
  #   buffer = reader.column("score").to_buffer
  #   buffer.inspect      # => "#<Parket::Buffer float64 size=2000000 nulls=0>"
  #   buffer.pack_format  # => "E"
  #   buffer.to_s         # => the 16,000,000 bytes, not a copy
  #
  # Writer#append_batch takes a buffer for a column, and copies its bytes
  # without making a Ruby object per value either.
  #
  # A buffer is for a consumer that takes the column whole and never makes
  # a Ruby object per value: <tt>Numo::DFloat.from_binary(buffer.to_s)</tt>,
  # <tt>buffer.to_io_buffer</tt>, a C extension, a socket. For a date or a
  # timestamp column, whose Array holds a Date or a Time per row, reading
  # it this way costs a fraction of reading it as an Array. For a column
  # of integers or floats, which Ruby holds without allocating, the two
  # cost about the same, and the gain is in what consumes the bytes.
  #
  # It does not make a loop in Ruby faster. #to_a, #[] and #each unpack the
  # bytes into the Integers and Floats that Reader#each_batch would have
  # produced directly, so a Ruby loop over the values should use that.
  #
  # == What each column type is packed as
  #
  # boolean::            +:uint8+, 0 or 1
  # int8 .. int64::      the same width, signed
  # uint8 .. uint64::    the same width, unsigned
  # float32, float64::   the same width
  # date::               +:int32+, days since 1970-01-01
  # time::               +:int32+ in milliseconds, or +:int64+ in
  #                      microseconds or nanoseconds, since midnight
  # timestamp::          +:int64+, the time since 1970-01-01 00:00:00
  #
  # A time or a timestamp is the number the file stores, counted in the
  # column's own unit, which is <tt>field.unit</tt>; whether a timestamp is
  # an instant in UTC is <tt>field.utc?</tt>. Every other column type has
  # no packed form, and Column#to_buffer raises Parket::UnsupportedError.
  #
  # == Nulls
  #
  # The bytes of a null are zero, which a consumer cannot tell from a
  # value of zero. #null_count says whether the column has any, and
  # #validity which rows they are.
  #
  # A buffer is frozen, and so are its Strings. It does not convert to a
  # String by itself: ask for #to_s.
  class Buffer
    include Enumerable

    # Buffers come from Column#to_buffer and from Buffer.for.
    private_class_method :new

    # Per element type: the bytes of one element, its String#unpack
    # directive and its IO::Buffer type.
    FORMATS = {
      int8: [1, "c", :S8],
      int16: [2, "s<", :s16],
      int32: [4, "l<", :s32],
      int64: [8, "q<", :s64],
      uint8: [1, "C", :U8],
      uint16: [2, "S<", :u16],
      uint32: [4, "L<", :u32],
      uint64: [8, "Q<", :u64],
      float32: [4, "e", :f32],
      float64: [8, "E", :f64]
    }.freeze

    # How many values #each unpacks at a time: a slice this size is
    # unpacked and walked faster than one value after the other, and
    # without an Array of the whole column.
    SLICE = 8192

    # The validity bitmap is read 32 bits at a time: a word of 64 with its
    # top bits set would not be a Fixnum.
    WORD = 32
    ALL_VALID = (1 << WORD) - 1

    # The element types by their names, for a type given as a String.
    TYPES = FORMATS.each_key.to_h { |type| [type.name, type] }.freeze

    # String#b as String has it, whatever a subclass made of it: a binary
    # String of the same bytes, which it shares with the one it is of
    # until one of the two is changed.
    BINARY = ::String.instance_method(:b)

    private_constant :FORMATS, :SLICE, :WORD, :ALL_VALID, :TYPES, :BINARY

    class << self
      # A buffer of packed values that did not come from a file, for
      # Writer#append_batch:
      #
      #   prices = Parket::Buffer.for(:float64, prices_as_doubles)
      #   writer.append_batch("id" => ids, "price" => prices)
      #
      # +type+ is the element type, one of those Buffer#type lists, as a
      # Symbol or a String. +bytes+ is a String that holds the elements one
      # after the other at the width of the type, in little-endian order:
      # what <tt>Array#pack</tt> makes with the directive that
      # Buffer#pack_format names, or what Numo's +to_binary+ returns. Its
      # length is a whole number of elements.
      #
      # +validity+ says which elements are null: +nil+ if none is, or a
      # String with one bit per element, the first element in the lowest
      # bit of its first byte, set where the element has a value, as
      # Buffer#validity has it. It has a byte for every eight elements at
      # least, and what follows the last element is ignored. What the bytes
      # of an element that is null hold is not written, but the byte of a
      # boolean is 0 or 1 there as well.
      #
      # The buffer is frozen, and the bytes are not copied: it holds a
      # frozen String that shares them with +bytes+. Changing +bytes+
      # afterwards does not change the buffer; Ruby copies them at that
      # moment, for the String that is changed. The validity is copied.
      #
      # The #field of such a buffer is +nil+: it goes into any column that
      # is packed as its type. What the numbers of a column are is in the
      # table above: a date is the days since 1970-01-01, a time or a
      # timestamp a count of the unit of its column, a boolean 0 or 1. A
      # time of day is therefore another number here than as a value of a
      # row, which is nanoseconds whatever the unit. The writer does not
      # look at the numbers, so a date or a timestamp is whatever the
      # buffer says; only a byte of a boolean column that is neither 0 nor
      # 1 is refused, when the buffer is appended (RangeError).
      #
      # Element types are +:int8+ to +:int64+, +:uint8+ to +:uint64+,
      # +:float32+ and +:float64+: a boolean column takes +:uint8+, a date
      # column +:int32+. String, binary, fixed_binary, uuid and decimal
      # columns have no packed form.
      #
      # Raises TypeError for a type that is neither a Symbol nor a String
      # and for bytes or a validity that are no String, and ArgumentError
      # for a type there is not, for bytes that are not a whole number of
      # elements and for a validity that is too short.
      def for(type, bytes, validity: nil)
        type = element_type(type)
        raise TypeError, "bytes must be a String, got #{bytes.class}" unless ::String === bytes

        data = BINARY.bind_call(bytes).freeze
        width = FORMATS.fetch(type).first
        size, rest = data.bytesize.divmod(width)
        unless rest.zero?
          raise ArgumentError, "#{data.bytesize} bytes are not a whole number of #{type} elements, " \
                               "which take #{width} each"
        end

        new(nil, type, data, *marks(validity, size), size)
      end

      private

      def element_type(type)
        found = case type
                when ::Symbol then type if FORMATS.key?(type)
                when ::String then TYPES[type]
                else raise TypeError, "type must be a Symbol or a String, got #{type.class}"
                end
        return found if found

        raise ArgumentError, "unknown element type #{type.inspect}; " \
                             "the types are #{FORMATS.each_key.map(&:inspect).join(", ")}"
      end

      # The validity of +size+ elements as a buffer keeps it, and how many
      # of them are null: nil and 0 if none is. Otherwise a frozen String
      # of its own, with zeros after the last element, to a length that is
      # a multiple of 8 bytes.
      def marks(validity, size)
        return [nil, 0] if validity.nil?
        raise TypeError, "validity must be a String or nil, got #{validity.class}" unless ::String === validity

        given = BINARY.bind_call(validity)
        bytes = (size + 7) / 8
        if given.bytesize < bytes
          raise ArgumentError, "a validity of #{given.bytesize} bytes for #{size} elements, which take #{bytes}"
        end

        valid = Parket.__send__(:_valid_count, given, size)
        return [nil, 0] if valid == size

        kept = String.new(given.byteslice(0, bytes), capacity: bytes + 7)
        last = size % 8
        kept.setbyte(bytes - 1, kept.getbyte(bytes - 1) & ((1 << last) - 1)) unless last.zero?
        kept << ("\0".b * (-bytes % 8))
        [kept.freeze, size - valid]
      end
    end

    # The element type, a Symbol: +:int8+, +:int16+, +:int32+, +:int64+,
    # +:uint8+, +:uint16+, +:uint32+, +:uint64+, +:float32+ or +:float64+.
    # It says how the bytes are laid out; what the numbers mean is #field.
    attr_reader :type

    # The column's Parket::Field: its logical type, and for a time or a
    # timestamp the unit the numbers count in. +nil+ for a buffer that
    # Buffer.for made, which is of no column.
    attr_reader :field

    # The number of elements: one per row, nulls included.
    attr_reader :size

    # The bytes of one element.
    attr_reader :item_size

    # How many of the elements are null.
    attr_reader :null_count

    # Which elements are null: +nil+ if none is. Otherwise a frozen binary
    # String with one bit per element, the first element in the lowest bit
    # of the first byte, set where the element has a value. The bits after
    # the last element are zero, and there are enough of them to make the
    # length a multiple of 8 bytes, so it can be read a word at a time.
    #
    #   Numo::Bit.from_binary(buffer.validity, [buffer.validity.bytesize * 8])
    attr_reader :validity

    # The String#unpack directive of one element, such as <tt>"q<"</tt>:
    #
    #   buffer.to_s.unpack("#{buffer.pack_format}*")
    attr_reader :pack_format

    # The IO::Buffer type of one element, such as +:s64+:
    #
    #   buffer.to_io_buffer.get_value(buffer.io_type, 8 * index)
    attr_reader :io_type

    def initialize(field, type, data, validity, null_count, size)
      @field = field
      @type = type
      @data = data
      @validity = validity
      @null_count = null_count
      @size = size
      @item_size, @pack_format, @io_type = FORMATS.fetch(type)
      freeze
    end

    # The size of #to_s in bytes: #size times #item_size.
    def bytesize
      @data.bytesize
    end

    # The packed values: a frozen binary String, the same object on every
    # call. The bytes of a null element are zero.
    def to_s
      @data
    end

    # The packed values as a read-only IO::Buffer over the bytes of #to_s,
    # which are not copied.
    def to_io_buffer
      IO::Buffer.for(@data)
    end

    # The elements as a new Array of Integers or Floats, with +nil+ for
    # every null.
    def to_a
      slice(0, @size)
    end

    # The element at +index+, an Integer; a negative one counts from the
    # end. +nil+ for a null, and for an index outside the buffer.
    def [](index)
      raise TypeError, "index must be an Integer, got #{index.class}" unless index.is_a?(Integer)

      index += @size if index.negative?
      return nil unless index >= 0 && index < @size
      return nil if @validity && @validity.getbyte(index >> 3)[index & 7].zero?

      @data.unpack1(@pack_format, offset: index * @item_size)
    end

    # Yields every element in order, +nil+ for a null, and returns +self+.
    # Without a block, returns an Enumerator of #size elements.
    def each(&block)
      return enum_for(:each) { @size } unless block

      start = 0
      while start < @size
        slice(start, SLICE).each(&block)
        start += SLICE
      end
      self
    end

    def inspect
      "#<#{self.class} #{@type} size=#{@size} nulls=#{@null_count}>"
    end

    private

    # Up to +count+ elements from element +start+ on, as an Array.
    def slice(start, count)
      count = [count, @size - start].min
      values = @data.unpack("#{@pack_format}#{count}", offset: start * @item_size)
      return values unless @validity

      first = start / WORD
      words = @validity.unpack("L<#{((start + count + WORD - 1) / WORD) - first}", offset: first * (WORD / 8))
      words.each_with_index do |word, at|
        next if word == ALL_VALID

        clear(values, ((first + at) * WORD) - start, ~word & ALL_VALID)
      end
      values
    end

    # Sets to nil the elements of +values+ that +absent+ has a bit for,
    # where bit 0 stands for the element at +base+. The first and the last
    # word of a slice also cover elements outside it.
    def clear(values, base, absent)
      until absent.zero?
        lowest = absent & -absent
        index = base + lowest.bit_length - 1
        values[index] = nil if index >= 0 && index < values.size
        absent ^= lowest
      end
    end
  end
end
