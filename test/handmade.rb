# frozen_string_literal: true

# Parquet files written byte by byte, for what no writer at hand produces:
# columns nested hundreds or thousands of levels deep, page headers that
# misstate what their pages hold, INT96 timestamps of any year, chunks
# marked as encrypted. The tests that need them build them at run time,
# and so do the child processes those tests start, which is why this is
# a file of its own.
module Handmade
  # The Thrift compact protocol, as far as a Parquet footer needs it. A
  # field is [id, type, encoded value]; the helpers return the last two.
  module Thrift
    I32 = 5
    I64 = 6
    BINARY = 8
    LIST = 9
    STRUCT = 12

    module_function

    def varint(number)
      out = "".b
      loop do
        byte = number & 0x7f
        number >>= 7
        return out << byte if number.zero?

        out << (byte | 0x80)
      end
    end

    def zigzag(number) = varint((number << 1) ^ (number >> 63))
    def i32(number) = [I32, zigzag(number)]
    def i64(number) = [I64, zigzag(number)]
    def string(text) = [BINARY, varint(text.bytesize) + text.b]
    def nested(fields) = [STRUCT, struct(fields)]

    # +items+ are already encoded; +type+ is what they are.
    def list(type, items)
      head = items.size < 15 ? ((items.size << 4) | type).chr : (0xf0 | type).chr + varint(items.size)
      [LIST, head.b + items.join]
    end

    # +fields+ in ascending order of id.
    def struct(fields)
      out = "".b
      last = 0
      fields.each do |id, type, value|
        delta = id - last
        delta.between?(1, 15) ? out << ((delta << 4) | type) : out << type << zigzag(id)
        out << value
        last = id
      end
      out << 0
    end
  end

  INT32 = 1
  FIXED_LEN_BYTE_ARRAY = 7
  REQUIRED = 0
  REPEATED = 2

  # The 16 bytes of row +index+ of the "tail" column of Handmade.deep.
  def self.tail_value(index) = index.chr.b * 16

  # A complete file of +rows+ rows and one row group, with three columns:
  #
  #   flat  REQUIRED INT32, the row index
  #   deep  a REQUIRED INT32 leaf "v", the row index again, wrapped in
  #         +groups+ groups named "deep", "g", "g", ...: REQUIRED ones, or
  #         with +repeated+ REPEATED ones that hold one element each
  #   tail  REQUIRED FIXED_LEN_BYTE_ARRAY(16) annotated UUID, tail_value
  #
  # The schema nests groups + 1 levels deep. "tail" comes last so that a
  # reader that loses count of the leaves under "deep" gets its type wrong.
  def self.deep(groups, repeated: false, rows: 3)
    t = Thrift
    numbers = (0...rows).to_a.pack("l<*")
    pages = [
      page(rows, numbers),
      page(rows, (repeated ? levels(rows, 0, groups) + levels(rows, groups, groups) : "".b) + numbers),
      page(rows, (0...rows).map { |index| tail_value(index) }.join)
    ]
    body = "PAR1".b
    offsets = pages.map do |bytes|
      offset = body.bytesize
      body << bytes
      offset
    end

    schema = [group("schema", 3, nil), leaf("flat", INT32)]
    schema.concat(Array.new(groups) { |index| group(index.zero? ? "deep" : "g", 1, repeated ? REPEATED : REQUIRED) })
    schema << leaf("v", INT32)
    schema << t.struct([[1, *t.i32(FIXED_LEN_BYTE_ARRAY)], [2, *t.i32(16)], [3, *t.i32(REQUIRED)],
                        [4, *t.string("tail")], [10, *t.nested([[14, Thrift::STRUCT, "\0".b]])]])
    paths = [["flat"], ["deep"] + (["g"] * (groups - 1)) + ["v"], ["tail"]]
    types = [INT32, INT32, FIXED_LEN_BYTE_ARRAY]
    chunks = pages.each_index.map { |index| chunk(types[index], paths[index], rows, offsets[index], pages[index]) }
    row_group = t.struct([[1, *t.list(Thrift::STRUCT, chunks)], [2, *t.i64(pages.sum(&:bytesize))],
                          [3, *t.i64(rows)]])
    footer = t.struct([[1, *t.i32(1)], [2, *t.list(Thrift::STRUCT, schema)], [3, *t.i64(rows)],
                       [4, *t.list(Thrift::STRUCT, [row_group])], [6, *t.string("handmade")]])
    body << footer << [footer.bytesize].pack("V") << "PAR1"
  end

  # A file with no row groups whose only column is an INT32 leaf inside
  # +groups+ OPTIONAL groups: eight bytes of footer per level, so that a
  # schema a hundred thousand levels deep is still quick to write.
  def self.deep_footer(groups)
    elements = "\x48\x06schema\x15\x02\x00".b
    elements << ("\x35\x02\x18\x01g\x15\x02\x00".b * groups)
    elements << "\x15\x02\x25\x02\x18\x01x\x00".b
    footer = "\x15\x02\x19\xFC".b + Thrift.varint(groups + 2) + elements + "\x16\x00\x19\x0C\x00".b
    "PAR1".b + footer + [footer.bytesize].pack("V") + "PAR1".b
  end

  # An uncompressed v1 data page of PLAIN values.
  def self.page(rows, payload)
    t = Thrift
    header = t.struct([[1, *t.i32(0)], [2, *t.i32(payload.bytesize)], [3, *t.i32(payload.bytesize)],
                       [5, *t.nested([[1, *t.i32(rows)], [2, *t.i32(0)], [3, *t.i32(3)], [4, *t.i32(3)]])]])
    header + payload
  end

  # One RLE run that gives every row the level +value+, out of +max+.
  def self.levels(rows, value, max)
    run = Thrift.varint(rows << 1) + [value].pack("Q<")[0, (max.bit_length + 7) / 8]
    [run.bytesize].pack("V") + run
  end

  def self.leaf(name, type)
    t = Thrift
    t.struct([[1, *t.i32(type)], [3, *t.i32(REQUIRED)], [4, *t.string(name)]])
  end

  # +repetition+ is nil for the root, which has none.
  def self.group(name, children, repetition)
    t = Thrift
    fields = [[4, *t.string(name)], [5, *t.i32(children)]]
    fields.unshift([3, *t.i32(repetition)]) if repetition
    t.struct(fields)
  end

  def self.chunk(type, path, rows, offset, page)
    t = Thrift
    names = path.map { |name| t.varint(name.bytesize) + name.b }
    t.struct([[2, *t.i64(offset)],
              [3, *t.nested([[1, *t.i32(type)], [2, *t.list(Thrift::I32, [t.zigzag(0), t.zigzag(3)])],
                             [3, *t.list(Thrift::BINARY, names)], [4, *t.i32(0)], [5, *t.i64(rows)],
                             [6, *t.i64(page.bytesize)], [7, *t.i64(page.bytesize)], [9, *t.i64(offset)]])]])
  end

  private_class_method :page, :levels, :leaf, :group, :chunk

  # --- files of any columns ---------------------------------------------
  #
  # What the tests of one damaged header, one odd encoding or one unusual
  # schema build their files from: Handmade.file puts given pages under a
  # given schema, and the methods after it make the pages.

  BOOLEAN = 0
  INT64 = 2
  INT96 = 3
  DOUBLE = 5
  BYTE_ARRAY = 6
  OPTIONAL = 1

  # Converted types.
  UTF8 = 0
  MAP = 1
  DATE = 6

  # Encodings.
  PLAIN = 0
  DELTA_LENGTH_BYTE_ARRAY = 6

  # A complete file of one row group that declares +rows+ rows.
  #
  # +schema+ is the encoded elements below the root, in file order (see
  # Handmade.element), of which +roots+ are top-level columns.
  #
  # +leaves+ has a Hash per leaf column, in file order:
  #
  #   type:    its physical type
  #   path:    the names that lead to it, as an Array
  #   pages:   the bytes of its column chunk: pages with their headers
  #   values:  how many values the chunk states (+rows+ if left out)
  #   like:    in place of +pages+, the index of an earlier leaf whose
  #            bytes this chunk points at as well
  #   chunk:   more fields for its ColumnChunk, as [id, type, value]
  #   meta:    a Proc that is given the offset of the chunk and returns
  #            more fields for its ColumnMetaData, with ids above 9
  #   uncompressed: the uncompressed size the chunk states, if not its
  #            real one
  #
  # +total+ is the row count the footer states for the whole file.
  #
  # +footer+, if given, is called with the fields of the footer, each as
  # [id, type, value], and returns the fields to write in their place.
  # Its second argument is a Proc that encodes the row group over again:
  # given Arrays like +leaves+, of which only :chunk and :meta are looked
  # at, it returns a row group with one list of column chunks for each,
  # where a row group in order has one.
  def self.file(rows, roots:, schema:, leaves:, total: rows, footer: nil)
    t = Thrift
    body = "PAR1".b
    placed = leaves.map do |leaf|
      next if leaf[:like]

      offset = body.bytesize
      body << leaf[:pages]
      [offset, leaf[:pages].bytesize]
    end
    size = body.bytesize - 4
    chunks = lambda do |described|
      described.each_with_index.map do |leaf, index|
        offset, bytes = placed[leaves[index][:like] || index]
        names = leaves[index][:path].map { |name| t.varint(name.bytesize) + name.b }
        meta = t.nested([[1, *t.i32(leaves[index][:type])], [2, *t.list(Thrift::I32, [t.zigzag(0), t.zigzag(3)])],
                         [3, *t.list(Thrift::BINARY, names)], [4, *t.i32(0)],
                         [5, *t.i64(leaves[index].fetch(:values, rows))],
                         [6, *t.i64(leaves[index].fetch(:uncompressed, bytes))], [7, *t.i64(bytes)],
                         [9, *t.i64(offset)]] + (leaf[:meta] ? leaf[:meta].call(offset) : []))
        t.struct([[2, *t.i64(offset)], [3, *meta]] + leaf.fetch(:chunk, []))
      end
    end
    row_group = lambda do |*lists|
      lists = [leaves] if lists.empty?
      t.struct(lists.map { |described| [1, *t.list(Thrift::STRUCT, chunks.call(described))] } +
               [[2, *t.i64(size)], [3, *t.i64(rows)]])
    end
    elements = [group("schema", roots, nil)] + schema
    fields = [[1, *t.i32(1)], [2, *t.list(Thrift::STRUCT, elements)], [3, *t.i64(total)],
              [4, *t.list(Thrift::STRUCT, [row_group.call])], [6, *t.string("handmade")]]
    fields = footer.call(fields, row_group) if footer
    encoded = t.struct(fields)
    body << encoded << [encoded.bytesize].pack("V") << "PAR1"
  end

  # One element of a schema: a leaf if it has a +type+, a group of
  # +children+ elements otherwise. +converted+ is a converted type,
  # +logical+ the field id of a logical type that has no parameters (6
  # for DATE, 14 for UUID), and +length+ the length of a
  # FIXED_LEN_BYTE_ARRAY.
  def self.element(name, type: nil, repetition: REQUIRED, children: nil, converted: nil, logical: nil, length: nil)
    t = Thrift
    fields = []
    fields << [1, *t.i32(type)] if type
    fields << [2, *t.i32(length)] if length
    fields << [3, *t.i32(repetition)] << [4, *t.string(name)]
    fields << [5, *t.i32(children)] if children
    fields << [6, *t.i32(converted)] if converted
    fields << [10, *t.nested([[logical, Thrift::STRUCT, "\0".b]])] if logical
    t.struct(fields)
  end

  # Levels as the runs of the RLE encoding, one run per stretch of equal
  # levels, without the length that a version 1 page puts in front.
  def self.runs(levels, max)
    width = (max.bit_length + 7) / 8
    levels.chunk_while { |one, other| one == other }
          .map { |run| Thrift.varint(run.size << 1) + [run.first].pack("Q<")[0, width] }.join.b
  end

  # The levels of a version 1 page: the runs behind their length.
  def self.v1_levels(levels, max)
    encoded = runs(levels, max)
    [encoded.bytesize].pack("V") + encoded
  end

  # An uncompressed version 1 data page that states +values+ values:
  # +payload+ is its repetition levels, its definition levels (each as
  # Handmade.v1_levels, where the column has them) and its values in
  # +encoding+.
  def self.data_page(values, payload, encoding: PLAIN)
    t = Thrift
    header = t.struct([[1, *t.i32(0)], [2, *t.i32(payload.bytesize)], [3, *t.i32(payload.bytesize)],
                       [5, *t.nested([[1, *t.i32(values)], [2, *t.i32(encoding)], [3, *t.i32(3)], [4, *t.i32(3)]])]])
    header + payload
  end

  # An uncompressed version 2 data page. Its header states +values+
  # values and +rows+ rows, which a file in order has the same number of
  # in a column that is not repeated; +levels+ is its definition levels
  # (as Handmade.runs, or bit-packed) and +payload+ its PLAIN values.
  def self.data_page_v2(values:, rows:, payload:, levels: "".b)
    t = Thrift
    size = levels.bytesize + payload.bytesize
    v2 = t.nested([[1, *t.i32(values)], [2, *t.i32(0)], [3, *t.i32(rows)], [4, *t.i32(PLAIN)],
                   [5, *t.i32(levels.bytesize)], [6, *t.i32(0)], [7, 2, "".b]])
    t.struct([[1, *t.i32(3)], [2, *t.i32(size)], [3, *t.i32(size)], [8, *v2]]) + levels + payload
  end

  # The header of a dictionary page of no values, which is all of such a
  # page, and of an index page, a kind of page that readers pass over.
  def self.empty_dictionary_page
    t = Thrift
    t.struct([[1, *t.i32(2)], [2, *t.i32(0)], [3, *t.i32(0)], [7, *t.nested([[1, *t.i32(0)], [2, *t.i32(0)]])]])
  end

  def self.empty_index_page
    t = Thrift
    t.struct([[1, *t.i32(1)], [2, *t.i32(0)], [3, *t.i32(0)]])
  end

  # An index page with +body+ behind its header.
  def self.index_page(body)
    t = Thrift
    t.struct([[1, *t.i32(1)], [2, *t.i32(body.bytesize)], [3, *t.i32(body.bytesize)]]) + body.b
  end

  # +strings+, which are all of one length, in the
  # DELTA_LENGTH_BYTE_ARRAY encoding: the lengths as DELTA_BINARY_PACKED,
  # which for equal lengths is a first value and deltas of no bits, and
  # then the bytes of all of them end to end.
  def self.delta_length(strings)
    t = Thrift
    raise ArgumentError, "the strings differ in length" unless strings.map(&:bytesize).uniq.size == 1

    lengths = t.varint(128) + t.varint(4) + t.varint(strings.size) + t.zigzag(strings.first.bytesize)
    lengths << t.zigzag(0) << ("\0".b * 4) if strings.size > 1
    lengths + strings.map(&:b).join
  end

  # A file of one column "m", a map with INT32 values. +maps+ has an
  # Array of [key, value] pairs per row, each key already encoded as a
  # PLAIN value of +key_type+; +key_converted+ is the converted type of
  # the keys, if they have one.
  def self.map_file(maps, key_type:, key_converted: nil)
    repetition = []
    definition = []
    maps.each do |pairs|
      # A map of no pairs is one level that says so.
      next repetition << 0 && definition << 0 if pairs.empty?

      pairs.each_index do |index|
        repetition << (index.zero? ? 0 : 1)
        definition << 1
      end
    end
    levels = v1_levels(repetition, 1) + v1_levels(definition, 1)
    pairs = maps.flatten(1)
    keys = data_page(repetition.size, levels + pairs.map(&:first).join)
    values = data_page(repetition.size, levels + pairs.map(&:last).pack("l<*"))
    file(maps.size, roots: 1,
                    schema: [element("m", children: 1, converted: MAP),
                             element("key_value", children: 2, repetition: REPEATED),
                             element("key", type: key_type, converted: key_converted), element("value", type: INT32)],
                    leaves: [{ type: key_type, path: %w[m key_value key], pages: keys, values: repetition.size },
                             { type: INT32, path: %w[m key_value value], pages: values, values: repetition.size }])
  end

  # An INT96 timestamp: the nanoseconds of a day, then the Julian day.
  def self.int96(julian_day, nanos) = [nanos, julian_day].pack("q<l<")

  # A file of one INT32 column "v", OPTIONAL but never null or REQUIRED,
  # whose value is the row index, in +pages+ version 2 data pages of
  # +page_rows+ rows. +stated+ maps the index of a page to what its
  # header says in place of the truth, as { values:, rows: }; the pages
  # themselves are whole.
  #
  # The definition levels of a page are one run of ones: an RLE run of
  # exactly the page's rows with +exact+, and otherwise a bit-packed run,
  # which is padded with zero bits to a multiple of eight levels, so that
  # a header that states a few values too many still finds levels to
  # read.
  def self.v2_pages(pages, page_rows, optional: true, exact: false, stated: {})
    levels = "".b
    if optional && exact
      levels = runs([1] * page_rows, 1)
    elsif optional
      bits = ("\xFF".b * (page_rows / 8)) + (page_rows % 8 > 0 ? [(1 << (page_rows % 8)) - 1].pack("C") : "".b)
      levels = Thrift.varint((page_rows.fdiv(8).ceil << 1) | 1) + bits
    end
    chunk = Array.new(pages) do |index|
      says = { values: page_rows, rows: page_rows }.merge(stated.fetch(index, {}))
      first = index * page_rows
      data_page_v2(**says, levels:, payload: (first...first + page_rows).to_a.pack("l<*"))
    end.join
    rows = pages * page_rows
    file(rows, roots: 1, schema: [element("v", type: INT32, repetition: optional ? OPTIONAL : REQUIRED)],
               leaves: [{ type: INT32, path: ["v"], pages: chunk }])
  end
end
