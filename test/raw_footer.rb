# frozen_string_literal: true

# The footer and the page headers of a Parquet file as their bytes have
# them, read here with no Parquet library at all: for the tests that ask
# what the writer put into a file where no reader at hand says. parket's
# reader, DuckDB and pyarrow each report what they make of a footer, and
# none of them reports the order a column declares for its statistics,
# how many NaN a chunk counts, or where in the file a chunk is.
#
#   footer = RawFooter.read(File.binread(path))
#   footer.column_orders                     # => [:type_order, :ieee_754_total_order]
#   footer.row_groups[0][1].statistics       # => { min_value: "...", nan_count: 0, ... }
#   footer.row_groups[0][1].range            # => 4...1203, its bytes in the file
#   RawFooter.page_header(bytes, offset)     # => { type: :data_page, statistics: {...}, ... }
#
# Field numbers are those of parquet.thrift in apache/parquet-format.
module RawFooter
  # The Thrift compact protocol, as far as reading a footer needs it. A
  # struct is a Hash of field number to value; a nested struct is such a
  # Hash, a list an Array, a binary a String of bytes.
  class Thrift
    TRUE = 1
    FALSE = 2
    BYTE = 3
    I16 = 4
    I32 = 5
    I64 = 6
    DOUBLE = 7
    BINARY = 8
    LIST = 9
    SET = 10
    STRUCT = 12

    attr_reader :at

    def initialize(bytes, at = 0)
      @bytes = bytes
      @at = at
    end

    def struct
      fields = {}
      last = 0
      loop do
        head = byte
        return fields if head.zero?

        delta = head >> 4
        last = delta.zero? ? zigzag : last + delta
        fields[last] = value(head & 0x0f)
      end
    end

    private

    def byte
      value = @bytes.getbyte(@at) or raise ArgumentError, "the bytes end inside a Thrift struct, at #{@at}"
      @at += 1
      value
    end

    def varint
      result = 0
      shift = 0
      loop do
        part = byte
        result |= (part & 0x7f) << shift
        return result if part < 0x80

        shift += 7
      end
    end

    def zigzag
      number = varint
      (number >> 1) ^ -(number & 1)
    end

    def take(size)
      taken = @bytes.byteslice(@at, size)
      raise ArgumentError, "the bytes end inside a Thrift value, at #{@at}" unless taken && taken.bytesize == size

      @at += size
      taken
    end

    def value(type)
      case type
      when TRUE then true
      when FALSE then false
      when BYTE then take(1).unpack1("c")
      when I16, I32, I64 then zigzag
      when DOUBLE then take(8).unpack1("E")
      when BINARY then take(varint)
      when LIST, SET then list
      when STRUCT then struct
      else raise ArgumentError, "Thrift type #{type} at #{@at - 1}: not one a Parquet footer has"
      end
    end

    def list
      head = byte
      size = head >> 4
      size = varint if size == 15
      type = head & 0x0f
      # A boolean of a list is a byte of its own, 1 for true.
      return Array.new(size) { byte == TRUE } if [TRUE, FALSE].include?(type)

      Array.new(size) { value(type) }
    end
  end

  PHYSICAL_TYPES = %i[boolean int32 int64 int96 float double byte_array fixed_len_byte_array].freeze
  PAGE_TYPES = %i[data_page index_page dictionary_page data_page_v2].freeze
  ENCODINGS = { 0 => :plain, 2 => :plain_dictionary, 3 => :rle, 4 => :bit_packed, 5 => :delta_binary_packed,
                6 => :delta_length_byte_array, 7 => :delta_byte_array, 8 => :rle_dictionary, 9 => :byte_stream_split }.freeze

  # union ColumnOrder: which member is set.
  COLUMN_ORDERS = { 1 => :type_order, 2 => :ieee_754_total_order, 3 => :int96_timestamp_order }.freeze

  # struct Statistics, by field number. `max` and `min` are the fields
  # that were deprecated for `max_value` and `min_value`.
  STATISTICS = { 1 => :max, 2 => :min, 3 => :null_count, 4 => :distinct_count, 5 => :max_value, 6 => :min_value,
                 7 => :is_max_value_exact, 8 => :is_min_value_exact, 9 => :nan_count }.freeze

  # One column chunk of a row group.
  #
  # path::        the names that lead to the leaf, joined by "."
  # physical::    one of PHYSICAL_TYPES
  # encodings::   those the chunk declares, as Symbols
  # num_values::  its values, nulls included
  # range::       its bytes in the file, pages and their headers, the
  #               dictionary page first if it has one
  # statistics::  the fields of its Statistics struct that are set, by
  #               their names in STATISTICS, bounds as the bytes they are
  #               stored as; nil if the chunk has no such struct
  # column_index, offset_index::
  #               the bytes in the file of the two halves of its page
  #               index, which is where the statistics of its pages are;
  #               nil if the chunk has none
  Chunk = Data.define(:path, :physical, :encodings, :num_values, :range, :statistics, :column_index, :offset_index) do
    # The first of the chunk's data pages is at this offset in the file.
    def first_page
      range.begin
    end
  end

  # What `read` returns.
  #
  # version::        the format version the footer states, 1 or 2
  # num_rows::       of the file
  # created_by::     the writer's name for itself, or nil
  # key_values::     the key-value metadata, a Hash; a key without a value
  #                  has nil
  # column_orders::  one of COLUMN_ORDERS' names per leaf column, or the
  #                  field number of a member this file does not know;
  #                  nil if the footer has no such list
  # row_groups::     an Array per row group of its Chunks
  # group_rows::     the rows of each row group
  # ordinals::       the number each row group states for its place in the
  #                  file, or nil where it states none
  # fields::         the numbers of the fields of FileMetaData that are set
  Footer = Data.define(:version, :num_rows, :created_by, :key_values, :column_orders, :row_groups, :group_rows, :ordinals, :fields)

  class << self
    # The footer of the file whose bytes are +bytes+.
    def read(bytes)
      bytes = bytes.b
      raise ArgumentError, "no Parquet file: it does not end in PAR1" unless bytes.byteslice(-4, 4) == "PAR1"

      length = bytes.unpack1("V", offset: bytes.bytesize - 8)
      raw = Thrift.new(bytes.byteslice(bytes.bytesize - 8 - length, length)).struct
      groups = raw.fetch(4, [])
      Footer.new(version: raw[1], num_rows: raw[3], created_by: raw[6]&.force_encoding(Encoding::UTF_8),
                 key_values: key_values(raw[5]), column_orders: raw[7]&.map { |order| column_order(order) },
                 row_groups: groups.map { |group| group.fetch(1).map { |chunk| chunk(chunk) } },
                 group_rows: groups.map { |group| group[3] }, ordinals: groups.map { |group| group[7] }, fields: raw.keys.sort)
    end

    # The header of the page that starts at +offset+ of the file whose
    # bytes are +bytes+:
    #
    #   type::         one of PAGE_TYPES
    #   size::         the bytes of the page after its header
    #   header_size::  the bytes of the header itself
    #   num_values::   of a data page or a dictionary page
    #   encoding::     of its values
    #   statistics::   of a data page, as Chunk#statistics has them; nil
    #                  if the page has none
    def page_header(bytes, offset)
      thrift = Thrift.new(bytes.b, offset)
      raw = thrift.struct
      type = PAGE_TYPES.fetch(raw.fetch(1))
      inner = raw[{ data_page: 5, dictionary_page: 7, data_page_v2: 8 }[type]] || {}
      # The statistics are field 5 of a v1 data page header and field 8 of
      # a v2 one; the encoding is field 2 of the first and of a dictionary
      # page header, and field 4 of a v2 one.
      { type:, size: raw.fetch(3), header_size: thrift.at - offset, num_values: inner[1],
        encoding: ENCODINGS[type == :data_page_v2 ? inner[4] : inner[2]],
        statistics: named_statistics(inner[type == :data_page_v2 ? 8 : 5]) }
    end

    # The headers of all the pages of +chunk+, a Chunk of the file whose
    # bytes are +bytes+, in the order they are in.
    def page_headers(bytes, chunk)
      headers = []
      at = chunk.range.begin
      while at < chunk.range.end
        headers << page_header(bytes, at)
        at += headers.last[:header_size] + headers.last[:size]
      end
      headers
    end

    private

    def key_values(pairs)
      (pairs || []).to_h { |pair| [pair.fetch(1).force_encoding(Encoding::UTF_8), pair[2]&.force_encoding(Encoding::UTF_8)] }
    end

    def column_order(union)
      member = union.keys.first
      COLUMN_ORDERS.fetch(member, member)
    end

    # +raw+ is a ColumnChunk struct; its field 3 is the ColumnMetaData.
    def chunk(raw)
      meta = raw.fetch(3)
      # The dictionary page comes before the data pages where there is one.
      start = [meta[11], meta.fetch(9)].compact.min
      Chunk.new(path: meta.fetch(3).map { |part| part.force_encoding(Encoding::UTF_8) }.join("."),
                physical: PHYSICAL_TYPES.fetch(meta.fetch(1)), encodings: meta.fetch(2).map { |code| ENCODINGS.fetch(code, code) },
                num_values: meta.fetch(5), range: (start...(start + meta.fetch(7))), statistics: named_statistics(meta[12]),
                column_index: (raw[6]...(raw[6] + raw.fetch(7)) if raw[6]), offset_index: (raw[4]...(raw[4] + raw.fetch(5)) if raw[4]))
    end

    def named_statistics(raw)
      raw&.to_h { |number, value| [STATISTICS.fetch(number, number), value] }
    end
  end
end
