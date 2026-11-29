# frozen_string_literal: true

require "test_helper"
require "stringio"
require_relative "handmade"

# The types that are left: fixed-size binary, UUID, half-precision floats,
# the Null type, and INTERVAL, which is not read. Then the files of other
# writers whose embedded Arrow schema names types a Parquet schema does
# not have, and three files ported from parquet-ruby. The expected values
# are the literals of test/fixtures/gen/README.md and
# test/fixtures/pyarrow/README.md.
class TypesMiscTest < Minitest::Test
  # primitives.parquet: 8 rows in one row group, a null in row 2.
  FSB4 = ["abcd".b, "\x00\xFF\x01\x02".b, nil, "wxyz".b, "\x00\x00\x00\x00".b, "\xFF\xFF\xFF\xFF".b, "1234".b,
          "\xDE\xAD\xBE\xEF".b].freeze
  F16 = [1.5, 65_504.0, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 0.0999755859375].freeze
  F32 = [0.10000000149011612, 3.4028234663852886e+38, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY,
         1.401298464324817e-45].freeze

  # uuid.parquet: 4 rows. `raw16` holds the bytes of `id` without the UUID
  # annotation.
  UUID = {
    "id" => %w[00010203-0405-0607-0809-0a0b0c0d0e0f 550e8400-e29b-41d4-a716-446655440000
               ffffffff-ffff-ffff-ffff-ffffffffffff 00000000-0000-0000-0000-000000000000],
    "maybe" => ["123e4567-e89b-12d3-a456-426614174000", nil, "00010203-0405-0607-0809-0a0b0c0d0e0f", nil],
    "raw16" => ["\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b,
                "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b, ("\xFF".b * 16), ("\x00".b * 16)]
  }.freeze

  # misc.parquet: 3 rows. Everything but its INTERVAL column.
  MISC = {
    "id" => [1, 2, 3],
    "nothing" => [nil, nil, nil],
    "json" => ['{"a":1}', nil, "[]"],
    "enum" => ["RED".b, "GREEN".b, nil],
    "bson" => ["\x05\x00\x00\x00\x00".b, nil, "\x05\x00\x00\x00\x00".b]
  }.freeze

  INTERVAL = 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
             "use columns: to read the other columns"

  # The cells that nested.parquet and legacy_list.parquet keep UUIDs in.
  LIST_STRUCT = [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                  { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                 [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }], [nil, { "id" => nil, "n" => 5 }],
                 []].freeze
  TUPLES = [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
             { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
            [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }]].freeze
  AFTER = %w[123e4567-e89b-12d3-a456-426614174000 00010203-0405-0607-0809-0a0b0c0d0e0f
             550e8400-e29b-41d4-a716-446655440000 ffffffff-ffff-ffff-ffff-ffffffffffff].freeze

  def gen(name, &)
    Parket.open(fixture("gen", "#{name}.parquet"), &)
  end

  def pyarrow(name, &)
    Parket.open(fixture("pyarrow", "#{name}.parquet"), &)
  end

  def ported(name, &)
    Parket.open(fixture("parquet-ruby", "#{name}.parquet"), &)
  end

  # The bytes of a generated fixture with +old+, which must occur in it
  # exactly once, replaced by +new+ of the same length. The fixtures are
  # not compressed and carry no checksums, so a value can be rewritten
  # where it lies and an annotation where the footer spells it.
  def patched(name, old, new)
    bytes = File.binread(fixture("gen", "#{name}.parquet"))
    at = bytes.index(old.b)
    raise "#{name}.parquet changed: #{old.inspect} is not in it once" if at.nil? || bytes.index(old.b, at + 1)
    raise ArgumentError, "the replacement has another length" unless old.bytesize == new.bytesize

    bytes[at, old.bytesize] = new.b
    bytes
  end

  # See each_row_test: how many slots of the row scratch a scan may use.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  # Makes Floats comparable with assert_equal: NaN is not == to itself, and
  # 0.0 == -0.0 would let a lost sign through. Strings carry their encoding.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Hash then value.to_h { |key, element| [tagged(key), tagged(element)] }
    when Float then value.nan? ? :nan : [value, value.to_s]
    when String then [value, value.encoding]
    else value
    end
  end

  def hashes_of(columns)
    columns.values.transpose.map { |row| columns.keys.zip(row).to_h }
  end

  # Every way of reading the columns of +expected+ from a file of one row
  # group: rows and batches, as Hashes and as Arrays, and column by column.
  def assert_reads(expected, reader, message = nil)
    names = expected.keys
    cells = tagged(expected.values)

    assert_equal tagged(hashes_of(expected)), tagged(reader.each_row(columns: names).to_a), "#{message} hash rows"
    assert_equal cells.transpose, tagged(reader.each_row(as: :array, columns: names).to_a), "#{message} array rows"
    assert_equal tagged([expected]), tagged(reader.each_batch(columns: names).to_a), "#{message} hash batches"
    assert_equal [cells], tagged(reader.each_batch(as: :array, columns: names).to_a), "#{message} array batches"
    names.each_with_index do |name, position|
      assert_equal cells[position], tagged(reader.column(name).to_a), "#{message} column #{name}"
    end
  end

  # --- fixed-size binary -----------------------------------------------

  def test_fixed_size_binary_reads_in_rows_batches_and_columns
    gen("primitives") { |f| assert_reads({ "fsb4" => FSB4, "req_i32" => [1, -2, 3, -4, 5, -6, 7, -8] }, f) }
  end

  def test_fixed_size_binary_is_frozen_ascii_8bit_of_the_width_of_its_type
    values = gen("primitives") { |f| f.column("fsb4").to_a }

    assert_equal ["abcd".b, "\x00\xFF\x01\x02".b, nil, "wxyz".b, "\x00\x00\x00\x00".b, "\xFF\xFF\xFF\xFF".b,
                  "1234".b, "\xDE\xAD\xBE\xEF".b], values
    assert_equal [Encoding::ASCII_8BIT], values.compact.map(&:encoding).uniq
    assert_equal [4], values.compact.map(&:bytesize).uniq
    assert values.compact.all?(&:frozen?)
    assert_raises(FrozenError) { values[0] << "e" }
    assert_nil values[2]
  end

  # "abcd" and "1234" would pass for text: the column type decides the
  # encoding, never the content.
  def test_fixed_size_binary_that_would_be_valid_utf8_stays_binary
    row = gen("primitives") { |f| f.each_row(columns: %w[fsb4 str]).to_a[6] }

    assert_equal "1234".b, row["fsb4"]
    assert_equal Encoding::ASCII_8BIT, row["fsb4"].encoding
    assert_equal Encoding::UTF_8, row["str"].encoding
  end

  def test_fixed_size_binary_under_every_offset_and_limit
    gen("primitives") do |f|
      (0..8).to_a.product([0, 1, 3, nil]).each do |offset, limit|
        expected = limit ? FSB4.drop(offset).first(limit) : FSB4.drop(offset)

        assert_equal expected, f.column("fsb4", offset:, limit:).to_a, "offset #{offset}, limit #{limit.inspect}"
        assert_equal expected.map { |cell| [cell] }, f.each_row(as: :array, columns: ["fsb4"], offset:, limit:).to_a
        assert_equal expected, f.each_batch(size: 3, columns: ["fsb4"], offset:, limit:).flat_map { |cols| cols["fsb4"] }
      end
    end
  end

  # Two columns are 4 slots a Hash row: 4 slots hold one row at a time, so
  # that every chunk but the first starts inside the batch, and 2 hold no
  # row at all.
  def test_fixed_size_binary_and_float16_in_every_shape_of_the_row_loop
    expected = tagged(hashes_of({ "fsb4" => FSB4, "f16" => F16 }))

    [1024, 12, 4, 2].each do |slots|
      with_row_scratch(slots) do
        gen("primitives") do |f|
          assert_equal expected, tagged(f.each_row(columns: %w[fsb4 f16]).to_a), "slots: #{slots}"
          assert_equal expected.map(&:values), tagged(f.each_row(as: :array, columns: %w[fsb4 f16]).to_a),
                       "slots: #{slots}"
        end
      end
    end
  end

  def test_batches_are_cut_inside_fixed_size_columns
    gen("primitives") do |f|
      [1, 3, 5, 8, 9].each do |size|
        batches = f.each_batch(size:, columns: %w[fsb4 f16]).to_a

        assert_equal tagged(FSB4), tagged(batches.flat_map { |cols| cols["fsb4"] }), "size: #{size}"
        assert_equal tagged(F16), tagged(batches.flat_map { |cols| cols["f16"] }), "size: #{size}"
      end
    end
  end

  # Handmade.deep(1) with its 16-byte column `tail` rewritten to hold
  # values of no bytes at all: the type length 0 and the UUID annotation
  # gone in the footer, and a page of three values and no payload. Every
  # cell is an empty String, which leaves nothing to cut the values from.
  def test_fixed_size_binary_of_no_bytes
    bytes = Handmade.deep(1)
    payload = (0...3).map { |index| Handmade.tail_value(index) }.join
    sizes = bytes.rindex("\x15\x60\x15\x60".b, bytes.index(payload))
    element = bytes.index("\x15\x0e\x15\x20\x15\x00\x18\x04tail\x6c\xec".b)
    chunk = bytes.index("\x16\x82\x01\x16\x82\x01".b)

    # The page header is the 17 bytes before the payload, and the sizes it
    # gives are the 48 bytes of three values.
    assert_equal bytes.index(payload) - 15, sizes
    bytes[sizes, 4] = "\x15\x00\x15\x00".b
    bytes[element + 3] = "\x00".b
    bytes[element + 13] = "\x9c".b
    # The chunk is its page header and nothing else: 17 bytes, written in
    # the two bytes the old size took.
    bytes[chunk, 6] = "\x16\xa2\x00\x16\xa2\x00".b
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal "fixed_binary(0)", f.schema["tail"].to_s
      assert_reads({ "flat" => [0, 1, 2], "tail" => ["".b, "".b, "".b] }, f)
      assert_equal [{ "flat" => 0, "deep" => { "v" => 0 }, "tail" => "" }, { "flat" => 1, "deep" => { "v" => 1 }, "tail" => "" },
                    { "flat" => 2, "deep" => { "v" => 2 }, "tail" => "" }], f.each_row.to_a
      assert(f.column("tail").to_a.all? { |cell| cell.frozen? && cell.encoding == Encoding::ASCII_8BIT })
    end
  end

  # --- UUID ------------------------------------------------------------

  def test_uuid_reads_in_rows_batches_and_columns
    gen("uuid") do |f|
      assert_reads UUID, f
      assert_equal tagged(hashes_of(UUID)), tagged(f.each_row.to_a)
      assert_equal [tagged(UUID.values)], tagged(f.each_batch(as: :array).to_a)
    end
  end

  def test_uuid_is_a_frozen_utf8_string_of_36_lowercase_characters
    ids, maybe = gen("uuid") { |f| [f.column("id").to_a, f.column("maybe").to_a] }

    assert_equal %w[00010203-0405-0607-0809-0a0b0c0d0e0f 550e8400-e29b-41d4-a716-446655440000
                    ffffffff-ffff-ffff-ffff-ffffffffffff 00000000-0000-0000-0000-000000000000], ids
    assert_equal ["123e4567-e89b-12d3-a456-426614174000", nil, "00010203-0405-0607-0809-0a0b0c0d0e0f", nil], maybe
    strings = ids + maybe.compact
    assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
    assert_equal [36], strings.map(&:size).uniq
    assert strings.all?(&:valid_encoding?)
    assert strings.all?(&:ascii_only?)
    assert strings.all?(&:frozen?)
    assert(strings.all? { |uuid| uuid.match?(/\A\h{8}-\h{4}-\h{4}-\h{4}-\h{12}\z/) && uuid == uuid.downcase })
    assert_raises(FrozenError) { ids[0] << "0" }
  end

  # The digits are the bytes of the column in the order they are stored.
  def test_uuid_spells_the_bytes_of_its_column_in_order
    rows = gen("uuid") { |f| f.each_row(columns: %w[id raw16]).to_a }

    assert_equal 4, rows.size
    rows.each { |row| assert_equal row["raw16"].unpack1("H*"), row["id"].delete("-") }
  end

  def test_sixteen_bytes_without_the_uuid_annotation_stay_binary
    gen("uuid") do |f|
      raw = f.column("raw16").to_a

      assert_equal [:uuid, :uuid, :fixed_binary], f.schema.map(&:type)
      assert_equal ["\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b,
                    "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b, "\xFF".b * 16, "\x00".b * 16], raw
      assert_equal [Encoding::ASCII_8BIT], raw.map(&:encoding).uniq
      assert_equal [16], raw.map(&:bytesize).uniq
      assert raw.all?(&:frozen?)
    end
  end

  # uuid.parquet with the first value of `id` rewritten in its dictionary:
  # every hexadecimal digit, as the high half of a byte and as the low.
  def test_uuid_writes_every_digit_in_both_halves_of_a_byte
    bytes = File.binread(fixture("gen", "uuid.parquet"))
    first = (0..15).to_a.pack("C*")

    # The dictionary of `id` is the first page of the file.
    assert_equal 20, bytes.index(first)
    bytes[20, 16] = ["0123456789abcdeffedcba9876543210"].pack("H*")
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal %w[01234567-89ab-cdef-fedc-ba9876543210 550e8400-e29b-41d4-a716-446655440000
                      ffffffff-ffff-ffff-ffff-ffffffffffff 00000000-0000-0000-0000-000000000000], f.column("id").to_a
      assert_equal ["01234567-89ab-cdef-fedc-ba9876543210", "123e4567-e89b-12d3-a456-426614174000",
                    "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b], f.each_row(as: :array).first
    end
  end

  def test_uuid_under_every_offset_and_limit
    gen("uuid") do |f|
      (0..4).to_a.product([0, 1, 2, nil]).each do |offset, limit|
        expected = UUID.values.transpose.drop(offset)
        expected = expected.first(limit) if limit

        assert_equal expected, f.each_row(as: :array, offset:, limit:).to_a, "offset #{offset}, limit #{limit.inspect}"
        assert_equal expected, f.each_batch(as: :array, size: 3, offset:, limit:).flat_map(&:transpose)
        assert_equal expected.map { |row| row[1] }, f.column("maybe", offset:, limit:).to_a
      end
    end
  end

  # Three columns are 6 slots a Hash row: 6 slots hold one row at a time,
  # so that every chunk but the first starts inside the batch, and 2 hold
  # no row at all.
  def test_uuid_in_every_shape_of_the_row_loop
    [1024, 6, 2].each do |slots|
      with_row_scratch(slots) do
        gen("uuid") do |f|
          assert_equal tagged(hashes_of(UUID)), tagged(f.each_row.to_a), "slots: #{slots}"
          assert_equal tagged(UUID.values.transpose), tagged(f.each_row(as: :array).to_a), "slots: #{slots}"
        end
      end
    end
  end

  # nested.parquet: the UUID is the fourteenth leaf of the file, inside a
  # struct inside a list, after lists, maps and structs of other leaves.
  # The Arrow type of `id` is 16 bytes of binary; only the Parquet leaf
  # found beside it says UUID.
  def test_uuid_inside_a_list_of_structs
    gen("nested") do |f|
      assert_equal "list<struct<id: uuid, n: int32>>", f.schema["list_struct"].to_s
      assert_reads({ "list_struct" => LIST_STRUCT, "after" => [10, 11, 12, 13, 14, 15] }, f)
      assert_equal LIST_STRUCT, f.each_row.map { |row| row["list_struct"] }
      uuids = f.column("list_struct").to_a.flatten.compact.filter_map { |struct| struct["id"] }

      assert_equal %w[00010203-0405-0607-0809-0a0b0c0d0e0f 550e8400-e29b-41d4-a716-446655440000
                      ffffffff-ffff-ffff-ffff-ffffffffffff], uuids
      assert_equal [Encoding::UTF_8], uuids.map(&:encoding).uniq
      assert uuids.all?(&:frozen?)
    end
  end

  # legacy_list.parquet: a UUID inside a repeated group that is itself the
  # element, and one in a top-level column after a two-level list, that
  # group, a `_tuple` group and a bare repeated field.
  def test_uuid_inside_and_after_the_legacy_list_layouts
    gen("legacy_list") do |f|
      assert_equal ["list<struct<id: uuid, n: int32>>", "uuid"], f.schema.fields.values_at(2, 5).map(&:to_s)
      assert_reads({ "tuples" => TUPLES, "after" => AFTER }, f)
      assert_equal [0, [1, 2], TUPLES[0], [{ "s" => "p" }], [7, 8], "123e4567-e89b-12d3-a456-426614174000"],
                   f.each_row(as: :array).first
      assert_equal AFTER.reverse, f.each_row(as: :array, columns: %w[after id]).to_a.reverse.map(&:first)
      assert(f.column("after").to_a.all? { |uuid| uuid.frozen? && uuid.encoding == Encoding::UTF_8 })
    end
  end

  # legacy_list.parquet with the LIST annotation of `tuples` rewritten to
  # MAP in its footer: the repeated group of a REQUIRED UUID and an
  # OPTIONAL int32 is then the key and value of a map.
  def test_uuid_as_the_key_of_a_map
    bytes = patched("legacy_list", "\x18\x06tuples\x15\x02\x15\x06\x4c\x3c", "\x18\x06tuples\x15\x02\x15\x02\x4c\x2c")

    Parket.open(StringIO.new(bytes)) do |f|
      maps = [{ "00010203-0405-0607-0809-0a0b0c0d0e0f" => 1, "550e8400-e29b-41d4-a716-446655440000" => nil }, nil, {},
              { "ffffffff-ffff-ffff-ffff-ffffffffffff" => 3 }]

      assert_equal "map<uuid, int32>", f.schema["tuples"].to_s
      assert_reads({ "tuples" => maps, "after" => AFTER }, f)
      assert_equal 1, f.column("tuples").to_a[0]["00010203-0405-0607-0809-0a0b0c0d0e0f"]
      keys = f.column("tuples").to_a.compact.flat_map(&:keys)
      assert_equal [Encoding::UTF_8], keys.map(&:encoding).uniq
      assert keys.all?(&:frozen?)
    end
  end

  # nested.parquet with the UUID annotation of list_struct's `id` rewritten
  # in its footer to the one logical type the format leaves unassigned,
  # which a reader ignores. The same 16 bytes, in the same struct in the
  # same list, are then binary.
  def test_sixteen_bytes_inside_a_list_of_structs_are_a_uuid_only_if_the_file_says_so
    bytes = patched("nested", "\x18\x02id\x6c\xec\x00\x00", "\x18\x02id\x6c\x9c\x00\x00")

    Parket.open(StringIO.new(bytes)) do |f|
      raw = [[{ "id" => "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b, "n" => 1 },
              { "id" => "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b, "n" => nil }], nil, [],
             [{ "id" => "\xFF".b * 16, "n" => 3 }], [nil, { "id" => nil, "n" => 5 }], []]

      assert_equal "list<struct<id: fixed_binary(16), n: int32>>", f.schema["list_struct"].to_s
      assert_reads({ "list_struct" => raw, "after" => [10, 11, 12, 13, 14, 15] }, f)
    end
  end

  # uuid.parquet with a REQUIRED group put around its three columns in
  # the footer: one struct column whose first two leaves are UUIDs and
  # whose third is not. Each field has to be given its own Parquet leaf,
  # not the first of the struct, nor the one after its own.
  def test_uuids_and_sixteen_plain_bytes_side_by_side_in_a_struct
    bytes = File.binread(fixture("gen", "uuid.parquet"))
    head = "\x15\x02\x19\x4c\x48\x0carrow_schema\x15\x06\x00".b
    length = bytes[-8, 4].unpack1("V")

    # The footer starts with the version and a schema of four elements,
    # the root with three children first.
    assert_equal bytes.bytesize - 8 - length, bytes.index(head)
    bytes[bytes.index(head), head.bytesize] =
      "\x15\x02\x19\x5c\x48\x0carrow_schema\x15\x02\x00\x35\x00\x18\x01g\x15\x06\x00".b
    bytes[-8, 4] = [length + 8].pack("V")
    Parket.open(StringIO.new(bytes)) do |f|
      structs = hashes_of(UUID)

      assert_equal "g: struct<id: uuid, maybe: uuid, raw16: fixed_binary(16)> not null", f.schema.to_s
      assert_reads({ "g" => structs }, f)
      assert_equal [Encoding::UTF_8, Encoding::UTF_8, Encoding::ASCII_8BIT],
                   f.column("g").to_a[0].values.map(&:encoding)
      assert_equal({ "id" => "550e8400-e29b-41d4-a716-446655440000", "maybe" => nil,
                     "raw16" => "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b }, f.each_row.to_a[1]["g"])
    end
  end

  # uuid.parquet, written by DuckDB: one row.
  def test_the_parquet_ruby_uuid_fixture
    ported("uuid") do |f|
      assert_equal :uuid, f.schema["id"].type
      assert_reads({ "id" => ["15e22a2e-ada2-448d-adf4-4e54fc84c70c"] }, f)
      assert_equal [{ "id" => "15e22a2e-ada2-448d-adf4-4e54fc84c70c" }], f.each_row.to_a
    end
  end

  # --- Float16 ---------------------------------------------------------

  # With the float32 column beside it: row 0 of one is 1.5 and of the
  # other the float nearest to 0.1.
  def test_float16_reads_in_rows_batches_and_columns
    gen("primitives") { |f| assert_reads({ "f16" => F16, "f32" => F32 }, f) }
  end

  # Row 1 is the largest half-precision value and row 7 the one nearest to
  # 0.1, which is not the float32 nearest to 0.1, nor the double.
  def test_float16_widens_exactly
    f16 = gen("primitives") { |f| f.column("f16").to_a }

    assert_equal [1.5, 65_504.0], f16.first(2)
    assert_nil f16[2]
    assert_equal 0.0999755859375, f16[7]
    refute_equal 0.1, f16[7]
    assert_equal [Float], f16.compact.map(&:class).uniq
  end

  def test_float16_nan_infinities_and_negative_zero
    f16 = gen("primitives") { |f| f.each_row(columns: ["f16"]).map { |row| row["f16"] } }

    assert_predicate f16[3], :nan?
    assert_equal "-0.0", f16[4].to_s
    assert_equal(-Float::INFINITY, 1 / f16[4])
    assert_equal [Float::INFINITY, -Float::INFINITY], f16[5, 2]
  end

  # primitives.parquet with the seven values of the f16 dictionary
  # rewritten, as bit patterns: the smallest and the largest subnormal,
  # the smallest normal, a negative subnormal, a NaN with a payload, a
  # NaN with the sign set, and the value nearest to one third.
  def test_float16_subnormals_and_other_bit_patterns
    old = [0x3E00, 0x7BFF, 0x7E00, 0x8000, 0x7C00, 0xFC00, 0x2E66].pack("v*")
    bytes = patched("primitives", old, [0x0001, 0x03FF, 0x0400, 0x8001, 0x7E01, 0xFE00, 0x3555].pack("v*"))

    Parket.open(StringIO.new(bytes)) do |f|
      f16 = f.column("f16").to_a

      assert_equal [5.960464477539063e-08, 6.097555160522461e-05, nil, 6.103515625e-05, -5.960464477539063e-08],
                   f16.first(5)
      assert_equal [2.0**-24, 1023 * (2.0**-24), 2.0**-14, -(2.0**-24)], f16.values_at(0, 1, 3, 4)
      assert_predicate f16[5], :nan?
      assert_predicate f16[6], :nan?
      assert_equal 0.333251953125, f16[7]
      assert_equal tagged(f16), tagged(f.each_row(as: :array, columns: ["f16"]).map(&:first))
      assert_equal [tagged(f16)], tagged(f.each_batch(as: :array, columns: ["f16"]).first)
    end
  end

  # --- the Null type ---------------------------------------------------

  # misc.parquet: `nothing` is an INT32 column annotated UNKNOWN. It is
  # read after `id` and after `json`: a cell that was not written would
  # still hold what the column before it left there.
  def test_null_type_reads_as_nil_in_rows_batches_and_columns
    gen("misc") do |f|
      assert_equal :null, f.schema["nothing"].type
      assert_reads({ "id" => [1, 2, 3], "nothing" => [nil, nil, nil] }, f)
      assert_reads({ "json" => ['{"a":1}', nil, "[]"], "nothing" => [nil, nil, nil], "enum" => ["RED".b, "GREEN".b, nil] }, f)
      assert_equal [nil, nil, nil], f.column("nothing").to_a
      assert_equal [{ "nothing" => [nil] }, { "nothing" => [nil] }],
                   f.each_batch(size: 1, columns: ["nothing"], limit: 2).to_a
      assert_equal [{ "nothing" => nil }], f.each_row(columns: ["nothing"], offset: 2).to_a
    end
  end

  # null_type.parquet, written by pyarrow from a column of Arrow's null
  # type: two rows.
  def test_null_type_written_by_pyarrow
    pyarrow("null_type") do |f|
      assert_equal :null, f.schema["c"].type
      assert_reads({ "c" => [nil, nil] }, f)
      assert_equal [{ "c" => nil }, { "c" => nil }], f.each_row.to_a
      assert_equal 2, f.each_row.size
    end
  end

  # nested.parquet with the UNKNOWN annotation added to the element of
  # `list` in its footer: a list of nulls, which still has its lengths.
  def test_null_type_inside_a_list
    bytes = File.binread(fixture("gen", "nested.parquet"))
    element = "\x15\x02\x25\x02\x18\x07element\x00".b
    at = bytes.index(element)
    length = bytes[-8, 4].unpack1("V")

    # The first INT32 element of the schema, which is in the footer.
    assert_operator at, :>, bytes.bytesize - 8 - length
    bytes[at + element.bytesize - 1, 0] = "\x6c\xbc\x00\x00".b
    bytes[-8, 4] = [length + 4].pack("V")
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal "list<null>", f.schema["list"].to_s
      assert_reads({ "list" => [[nil, nil, nil], nil, [], [nil], [nil, nil], [nil]],
                     "list_str" => [["a", nil], nil, [], ["bc", ""], ["d"], %w[e f g]], "list_struct" => LIST_STRUCT }, f)
    end
  end

  # --- INTERVAL --------------------------------------------------------

  def test_interval_raises_when_it_is_selected
    gen("misc") do |f|
      assert_equal :interval, f.schema["interval"].type
      [-> { f.each_row(columns: ["interval"]) { flunk } },
       -> { f.each_row(as: :array, columns: %w[id interval]) { flunk } },
       -> { f.each_batch(columns: %w[interval id]) { flunk } },
       -> { f.each_row(columns: ["interval"]) },
       -> { f.each_batch(as: :array, columns: ["interval"]) },
       -> { f.column("interval").to_a }].each_with_index do |scan, index|
        error = assert_raises(Parket::UnsupportedError, "scan #{index}", &scan)

        assert_equal INTERVAL, error.message
      end
    end
  end

  # It is the last column of the file, and the only one without a
  # converter: a scan of every column names it and yields nothing.
  def test_interval_fails_a_scan_of_every_column_before_anything_is_yielded
    gen("misc") do |f|
      yielded = 0

      assert_equal INTERVAL, assert_raises(Parket::UnsupportedError) { f.each_row { yielded += 1 } }.message
      assert_equal INTERVAL, assert_raises(Parket::UnsupportedError) { f.each_batch { yielded += 1 } }.message
      assert_equal INTERVAL, assert_raises(Parket::UnsupportedError) { f.each_row }.message
      assert_equal 0, yielded
    end
  end

  def test_interval_is_not_an_error_unless_selected
    gen("misc") do |f|
      assert_reads MISC, f
      assert_equal 3, f.each_row(columns: MISC.keys).size
      assert_equal "interval", f.column("interval").name
      assert_equal [1, 2, 3], f.column("id").to_a
    end
  end

  # misc.parquet with a REQUIRED group put around its last four columns
  # in the footer: a struct<json, enum, bson, interval>. The error names
  # the top-level column, which is what `columns:` can leave out.
  def test_interval_inside_a_struct_raises_when_the_struct_is_selected
    bytes = File.binread(fixture("gen", "misc.parquet"))
    length = bytes[-8, 4].unpack1("V")
    footer = bytes.bytesize - 8 - length
    head = "\x15\x02\x19\x7c\x48\x0carrow_schema\x15\x0c\x00".b
    json = "\x15\x0c\x25\x02\x18\x04json".b

    # The footer starts with a schema of seven elements, the root with
    # its six children first.
    assert_equal footer, bytes.index(head)
    assert_operator bytes.index(json), :>, footer
    bytes[bytes.index(json), 0] = "\x35\x00\x18\x01g\x15\x08\x00".b
    bytes[footer, head.bytesize] = "\x15\x02\x19\x8c\x48\x0carrow_schema\x15\x06\x00".b
    bytes[-8, 4] = [length + 8].pack("V")
    Parket.open(StringIO.new(bytes)) do |f|
      message = 'column "g" contains the Arrow type Interval(DayTime), which parket cannot read; ' \
                "use columns: to read the other columns"

      assert_equal "struct<json: string, enum: binary, bson: binary, interval: interval>", f.schema["g"].to_s
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.column("g").to_a }.message
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.each_row { flunk } }.message
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.each_batch(columns: %w[id g]) }.message
      assert_reads({ "id" => [1, 2, 3], "nothing" => [nil, nil, nil] }, f)
    end
  end

  # --- files with an embedded Arrow schema -----------------------------

  # Written by pyarrow from dictionary, large_string, string_view and null
  # columns. Each file carries an ARROW:schema that names the Arrow type,
  # which parket ignores: the Parquet schema says string, int64 or null.
  def test_pyarrow_dictionary_columns_read_as_their_values
    pyarrow("dictionary_string") do |f|
      assert_equal ["ARROW:schema"], f.metadata.keys
      assert_equal "string", f.schema["c"].to_s
      assert_reads({ "c" => ["a", "b", "a", nil] }, f)
      strings = f.column("c").to_a.compact
      assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
      assert strings.all?(&:frozen?)
    end
    pyarrow("dictionary_int") do |f|
      assert_equal ["ARROW:schema"], f.metadata.keys
      assert_equal "int64", f.schema["c"].to_s
      assert_reads({ "c" => [1, 2, 1, nil] }, f)
    end
  end

  # The dictionary type of the embedded Arrow schema decides nothing. A
  # column is read as keys into its dictionaries where that is faster
  # (see DictionaryTest), which four rows are too few for, and reads the
  # same either way.
  def test_pyarrow_dictionary_columns_read_the_same_with_and_without_the_dictionary_hint
    %w[dictionary_string dictionary_int].each do |name|
      pyarrow(name) do |f|
        reads = -> { [f.each_row.to_a, f.each_batch(as: :array).to_a, f.column("c").to_a] }
        hinted = reads.call
        previous = Parket.__send__(:_dictionary_hint, false)
        plain = begin
          reads.call
        ensure
          Parket.__send__(:_dictionary_hint, previous)
        end

        assert_equal tagged(plain), tagged(hinted), name
      end
    end
    pyarrow("dictionary_string") do |f|
      cells = f.column("c").to_a

      assert_equal ["a", "b", "a", nil], cells
      refute_same cells[0], cells[2]
    end
  end

  def test_pyarrow_large_string_and_string_view_columns_read_as_strings
    %w[large_string string_view].each do |name|
      pyarrow(name) do |f|
        assert_equal ["ARROW:schema"], f.metadata.keys, name
        assert_equal "string", f.schema["c"].to_s, name
        assert_reads({ "c" => ["a", nil, "ccc"] }, f, name)
        assert_equal [{ "c" => "a" }, { "c" => nil }, { "c" => "ccc" }], f.each_row.to_a, name
        assert(f.column("c").to_a.compact.all? { |cell| cell.frozen? && cell.encoding == Encoding::UTF_8 }, name)
      end
    end
  end

  # --- files ported from parquet-ruby ----------------------------------

  # binary.parquet, written by DuckDB: one row.
  def test_the_parquet_ruby_binary_fixture
    ported("binary") do |f|
      assert_reads({ "id" => [1], "binary_col" => ["\x00\x01\x02\x03\x04".b] }, f)
      assert_equal [{ "id" => 1, "binary_col" => "\x00\x01\x02\x03\x04".b }], f.each_row.to_a
      assert_equal Encoding::ASCII_8BIT, f.column("binary_col").to_a[0].encoding
      assert_predicate f.column("binary_col").to_a[0], :frozen?
    end
  end

  # snowflake_export.parquet, written by parquet-cpp: one row of twelve
  # columns. Its decimals are FIXED_LEN_BYTE_ARRAY of 8 and of 16 bytes,
  # its time of day is in milliseconds, and its timestamp carries only
  # the legacy TIMESTAMP_MILLIS annotation.
  def test_the_parquet_ruby_snowflake_export_fixture
    expected = {
      "census_sync_tracking_internal_id" => ["f2ea4cf1-941c-4262-b1ea-19f7b9ed2f8c"],
      "BALANCE_PRECISE_542" => [BigDecimal("99999.99")],
      "BALANCE_USD_541" => [1234.56],
      "EXTRA_OBJ_550" => ['{"key":"value"}'],
      "ID_538" => [BigDecimal("42")],
      "IS_BOOL_540" => [true],
      "META_548" => ['{"points":1337,"tier":"gold"}'],
      "NAME_539" => ["John Doe"],
      "SIGNUP_DATE_543" => [Date.new(2025, 5, 14)],
      "SIGNUP_TIME_544" => [49_062_000_000_000],
      "TAGS_549" => ['["tag1","tag2"]'],
      "TS_NTZ_545" => [Time.utc(2025, 5, 14, 13, 37, 42)]
    }

    ported("snowflake_export") do |f|
      assert_reads expected, f
      row = f.each_row.first

      assert_equal expected.transform_values(&:first), row
      assert_equal expected.keys, row.keys
      assert_equal [String, BigDecimal, Float, String, BigDecimal, TrueClass, String, String, Date, Integer, String,
                    Time], row.values.map(&:class)
      assert_predicate row["TS_NTZ_545"], :utc?
      assert_equal [13, 37, 42], (row["SIGNUP_TIME_544"] / 1_000_000_000).divmod(3600).then { |h, s| [h, *s.divmod(60)] }
      assert_equal [expected.values], f.each_batch(as: :array).to_a
    end
  end

  # --- every fixture ---------------------------------------------------

  # Every column of every checked-in file holds the same cells whichever
  # way it is read. Only the INTERVAL column of misc.parquet cannot be
  # read, and dup_names.parquet has no Hash rows and no way to name its
  # later columns.
  def test_every_fixture_reads_the_same_in_rows_batches_and_columns
    files = Dir[File.join(__dir__, "fixtures", "{gen,pyarrow,parquet-ruby}", "*.parquet")]

    assert_equal 40, files.size
    files.each do |path|
      name = File.basename(path)
      Parket.open(path) do |f|
        names = f.column_names - ["interval"]
        options = names == f.column_names ? {} : { columns: names }
        arrays = f.each_row(as: :array, **options).to_a
        wanted = tagged(arrays)

        assert_equal f.num_rows, arrays.size, name
        assert_equal wanted, tagged(f.each_batch(as: :array, **options).flat_map(&:transpose)), name
        assert_equal wanted, tagged(f.each_batch(as: :array, size: 7, **options).flat_map(&:transpose)), name
        next if names.uniq.size < names.size

        assert_equal wanted, tagged(f.each_row(**options).map { |row| row.values_at(*names) }), name
        assert_equal wanted, tagged(f.each_batch(**options).flat_map { |cols| cols.values_at(*names).transpose }), name
        # A thousand scans for wide1000.parquet; a spread of them will do.
        (names.size > 50 ? names.each_slice(97).map(&:first) : names).each do |column|
          position = names.index(column)

          assert_equal wanted.map { |row| row[position] }, tagged(f.column(column).to_a), "#{name} #{column}"
        end
      end
    end
  end
end
