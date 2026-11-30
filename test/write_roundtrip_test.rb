# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# What Parket.write writes, read back through Parket.open: every type the
# writer takes values for, with and without nulls, through every way of
# appending; the schema, the key-value metadata and the statistics of the
# file; and the same under the garbage collector at its worst.
class WriteRoundtripTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  # Five values of every type the writer takes values for. The integers
  # are the ends of their type and the values around the ends of the next
  # narrower one; -(2**63), 2**62 and everything past them are Integers
  # that Ruby keeps on the heap.
  VALUES = {
    "boolean" => [true, false, false, true, true],
    "int8" => [-128, -1, 0, 1, 127],
    "int16" => [-32_768, -129, 0, 128, 32_767],
    "int32" => [-2_147_483_648, -32_769, 0, 32_768, 2_147_483_647],
    "int64" => [-9_223_372_036_854_775_808, -2_147_483_649, 0, 4_611_686_018_427_387_904, 9_223_372_036_854_775_807],
    "uint8" => [0, 1, 127, 128, 255],
    "uint16" => [0, 255, 256, 32_768, 65_535],
    "uint32" => [0, 65_536, 2_147_483_647, 2_147_483_648, 4_294_967_295],
    "uint64" => [0, 4_294_967_296, 9_223_372_036_854_775_807, 9_223_372_036_854_775_808, 18_446_744_073_709_551_615],
    "float32" => [0.5, -3.25, 16_777_216.0, -1.401298464324817e-45, 3.4028234663852886e38],
    "float64" => [0.5, -1.0e-300, 4.9e-324, 1.7976931348623157e308, -9_007_199_254_740_993.0],
    "string" => ["", "a", "héllo", "日本語 🦀", "x" * 300],
    "binary" => ["".b, "\x00\xFF".b, "abc".b, "\xFE\xFF\x00".b, ("\x01\x80" * 150).b],
    # The first and the last day of the type, and days either side of
    # the reform of the calendar.
    "date" => [Date.new(1970, 1, 1), Date.new(2024, 2, 29), Date.new(1582, 10, 4), Date.jd(2_440_588 - (2**31)),
               Date.jd(2_440_588 + (2**31) - 1)],
    # Times in UTC, as a reader gives them out: the instant of a column
    # of instants, and what the clock read in a column without a zone.
    # The first and the last instant of each unit are among them.
    "timestamp(ms, UTC)" => [Time.at(0).utc, Time.utc(2026, 11, 29, 12, 34, 56.789r), Time.at(-1, 999, :millisecond).utc,
                             Time.at(-9_223_372_036_854_776, 192, :millisecond).utc,
                             Time.at(9_223_372_036_854_775, 807, :millisecond).utc],
    "timestamp(us, UTC)" => [Time.at(0).utc, Time.utc(2026, 11, 29, 12, 34, 56.789012r), Time.at(-1, 999_999, :usec).utc,
                             Time.at(-9_223_372_036_855, 224_192, :usec).utc, Time.at(9_223_372_036_854, 775_807, :usec).utc],
    "timestamp(ns, UTC)" => [Time.at(0).utc, Time.utc(2026, 11, 29, 12, 34, 56.789012345r),
                             Time.at(-1, 999_999_999, :nsec).utc, Time.at(-9_223_372_037, 145_224_192, :nsec).utc,
                             Time.at(9_223_372_036, 854_775_807, :nsec).utc],
    "timestamp(ms)" => [Time.at(0).utc, Time.utc(1999, 12, 31, 23, 59, 59.999r), Time.utc(1, 1, 1),
                        Time.utc(9999, 12, 31), Time.at(-1, 1, :millisecond).utc],
    "timestamp(us)" => [Time.at(0).utc, Time.utc(1999, 12, 31, 23, 59, 59.999999r), Time.utc(1, 1, 1),
                        Time.utc(9999, 12, 31), Time.at(-1, 1, :usec).utc],
    "timestamp(ns)" => [Time.at(0).utc, Time.utc(1999, 12, 31, 23, 59, 59.999999999r), Time.utc(1677, 9, 22),
                        Time.utc(2262, 4, 11), Time.at(-1, 1, :nsec).utc],
    # A decimal in each of its three storages, at both ends of each.
    "decimal(1, 0)" => [BigDecimal("0"), BigDecimal("-9"), BigDecimal("9"), BigDecimal("1"), BigDecimal("-1")],
    "decimal(9, 2)" => [BigDecimal("0"), BigDecimal("-9999999.99"), BigDecimal("9999999.99"), BigDecimal("0.01"),
                        BigDecimal("-123.45")],
    "decimal(12, 2)" => [BigDecimal("0"), BigDecimal("-9999999999.99"), BigDecimal("9999999999.99"), BigDecimal("0.01"),
                         BigDecimal("12.34")],
    "decimal(18, 18)" => [BigDecimal("0"), BigDecimal("-0.#{"9" * 18}"), BigDecimal("0.#{"9" * 18}"), BigDecimal("1e-18"),
                          BigDecimal("0.5")],
    "decimal(19, 0)" => [BigDecimal("0"), BigDecimal("-#{"9" * 19}"), BigDecimal("9" * 19), BigDecimal("1"),
                         BigDecimal("-9223372036854775809")],
    "decimal(38, 10)" => [BigDecimal("0"), BigDecimal("-#{"9" * 28}.#{"9" * 10}"), BigDecimal("#{"9" * 28}.#{"9" * 10}"),
                          BigDecimal("1e-10"), BigDecimal("12345678901234567890.0123456789")]
  }.each_value(&:freeze).freeze

  # Runs the block with GC.stress off: making the rows of a test is not
  # what a test under GC.stress is about, and takes most of its time.
  CALM = lambda do |&block|
    stress = GC.stress
    GC.stress = false
    block.call
  ensure
    GC.stress = stress
  end

  # The rows as Hashes, by the names of the columns as Strings or, with
  # +symbols+, as Symbols.
  HASHES = lambda do |w, rows, symbols|
    CALM.call do
      keys = symbols ? w.schema.names.map(&:to_sym) : w.schema.names
      rows.map { |row| keys.zip(row).to_h }
    end
  end

  # Every way of appending rows, given as Arrays in schema order.
  SHAPES = {
    "<<" => ->(w, rows) { rows.each { |row| w << row } },
    "append_rows" => ->(w, rows) { w.append_rows(rows) },
    "<< of Hashes with String keys" => ->(w, rows) { HASHES.call(w, rows, false).each { |row| w << row } },
    "<< of Hashes with Symbol keys" => ->(w, rows) { HASHES.call(w, rows, true).each { |row| w << row } },
    "append_rows of Hashes with String keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, false)) },
    "append_rows of Hashes with Symbol keys" => ->(w, rows) { w.append_rows(HASHES.call(w, rows, true)) },
    # A column a row has nil for is one it need not have a key for.
    "append_rows of Hashes without their nils" => lambda { |w, rows|
      w.append_rows(CALM.call { HASHES.call(w, rows, true).map(&:compact) })
    },
    # Arrays and Hashes of both kinds by turns, and Hashes that have some
    # columns under their Strings and the others under their Symbols.
    "append_rows of Arrays and Hashes" => lambda { |w, rows|
      strings = HASHES.call(w, rows, false)
      symbols = HASHES.call(w, rows, true)
      mixed = CALM.call do
        rows.each_index.map do |index|
          case index % 4
          when 0 then symbols[index]
          when 1 then rows[index]
          when 2 then strings[index]
          else strings[index].each_with_index.to_h { |(name, cell), column| [column.odd? ? name.to_sym : name, cell] }
          end
        end
      end
      w.append_rows(mixed)
    },
    "append_batch of a Hash with String keys" => lambda { |w, rows|
      w.append_batch(w.schema.names.each_with_index.to_h { |name, index| [name, rows.map { |row| row[index] }] })
    },
    "append_batch of a Hash with Symbol keys" => lambda { |w, rows|
      w.append_batch(w.schema.names.each_with_index.to_h { |name, index| [name.to_sym, rows.map { |row| row[index] }] })
    },
    "append_batch of Arrays" => lambda { |w, rows|
      w.append_batch(Array.new(w.schema.size) { |index| rows.map { |row| row[index] } })
    }
  }.freeze

  def with_tuning(**settings)
    previous = Parket.__send__(:_write_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_write_tuning, **previous) if previous
  end

  def stressed
    GC.stress = true
    yield
  ensure
    GC.stress = false
  end

  # Floats by their text as well, which tells -0.0 from 0.0, and Strings
  # with their encoding.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Float then value.nan? ? :nan : [value, value.to_s]
    when String then [value, value.encoding]
    else value
    end
  end

  def write(schema, rows, shape: "append_rows", **options)
    Parket.write(@out, schema:, **options) { |w| SHAPES.fetch(shape).call(w, rows) }
  end

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  # --- every type, every null pattern, every shape ---------------------

  VALUES.each do |type, values|
    SHAPES.each_key do |shape|
      define_method("test_#{type}_values_through_#{shape}") do
        file = write({ "c" => "#{type} not null" }, values.map { |value| [value] }, shape:)

        assert_equal 5, file.num_rows
        assert_equal tagged(values.map { |value| [value] }), tagged(read_rows)
      end

      define_method("test_#{type}_values_and_nulls_through_#{shape}") do
        cells = [values[0], nil, values[1], nil, nil, values[2], values[3], nil, values[4]]
        write({ "c" => type }, cells.map { |cell| [cell] }, shape:)

        assert_equal tagged(cells.map { |cell| [cell] }), tagged(read_rows)
      end

      define_method("test_#{type}_nothing_but_nulls_through_#{shape}") do
        write({ "c" => type }, [[nil]] * 7, shape:)

        assert_equal [[nil]] * 7, read_rows
      end
    end
  end

  def test_strings_read_back_as_utf8_and_binary_as_bytes
    write({ s: :string, b: :binary }, [["é", "é".b]])
    s, b = read_rows[0]

    assert_equal Encoding::UTF_8, s.encoding
    assert_equal Encoding::BINARY, b.encoding
    assert_equal "é", s
    assert_equal "\xC3\xA9".b, b
  end

  # A string column takes text by its bytes: whatever the encoding of the
  # String says, as long as the bytes are ASCII, and a Symbol by its name.
  def test_a_string_column_takes_ascii_in_any_encoding_and_symbols
    rows = [["abc".encode("US-ASCII")], ["abc".b], ["abc".encode("ISO-8859-1")], ["abc".encode("Shift_JIS")],
            [:abc], [:"é"], [:"with space"], ["frozen"], [+"unfrozen"], [Class.new(String).new("subclass")]]
    write({ s: "string not null" }, rows)

    assert_equal tagged([["abc"]] * 5 + [["é"], ["with space"], ["frozen"], ["unfrozen"], ["subclass"]]),
                 tagged(read_rows)
  end

  def test_a_binary_column_takes_the_bytes_of_a_string_in_any_encoding
    utf16 = "é".encode("UTF-16LE")
    write({ b: "binary not null" }, [["é"], [utf16], ["\xFF"], ["ascii"]])

    assert_equal tagged([["\xC3\xA9".b], ["\xE9\x00".b], ["\xFF".b], ["ascii".b]]), tagged(read_rows)
  end

  # An Integer is a value of a float column if a float holds it exactly.
  def test_float_columns_take_integers_they_hold_exactly
    rows = [[0, 0], [-1, -1], [16_777_216, 9_007_199_254_740_992], [-16_777_216, -9_007_199_254_740_992]]
    write({ f32: "float32 not null", f64: "float64 not null" }, rows)

    assert_equal tagged([[0.0, 0.0], [-1.0, -1.0], [16_777_216.0, 9_007_199_254_740_992.0],
                         [-16_777_216.0, -9_007_199_254_740_992.0]]), tagged(read_rows)
  end

  def test_floats_keep_nan_the_infinities_and_the_sign_of_zero
    values = [Float::NAN, Float::INFINITY, -Float::INFINITY, 0.0, -0.0]
    SHAPES.each_key do |shape|
      write({ f32: "float32 not null", f64: "float64 not null" }, values.map { |value| [value, value] }, shape:)

      assert_equal tagged(values.map { |value| [value, value] }), tagged(read_rows), shape
    end
  end

  # A Float is rounded to the nearest float32, as the type says.
  def test_a_float32_column_rounds_to_the_nearest_float
    write({ f: "float32 not null" }, [[0.1], [1.0e-50], [16_777_217.0]])

    assert_equal [[0.10000000149011612], [0.0], [16_777_216.0]], read_rows
  end

  # A decimal column takes an Integer as the number it is, and a date
  # column a DateTime as its day.
  def test_decimal_columns_take_integers_and_date_columns_date_times
    write({ "d" => "decimal(12, 2) not null", "big" => "decimal(30, 0)", "day" => :date },
          [[5, 2**90, DateTime.new(2026, 1, 2, 23, 59, 59, "-08:00")], [-7, nil, Date.new(2026, 1, 2)]])

    assert_equal [[BigDecimal("5"), BigDecimal(2**90), Date.new(2026, 1, 2)], [BigDecimal("-7"), nil, Date.new(2026, 1, 2)]],
                 read_rows
    assert(read_rows.flatten.compact.all? { |value| value.is_a?(BigDecimal) || value.instance_of?(Date) })
  end

  # A Time in any zone is the instant it is in a column of instants, and
  # reads back in UTC.
  def test_timestamp_columns_take_times_in_any_zone
    noon = Time.new(2026, 7, 1, 12, 0, 0.5r, "+08:00")
    write({ "at" => "timestamp(us, UTC)", "wall" => "timestamp(us)" }, [[noon, noon], [noon.getutc, noon.getutc]])

    assert_equal [[noon, Time.utc(2026, 7, 1, 12, 0, 0.5r)], [noon, Time.utc(2026, 7, 1, 4, 0, 0.5r)]], read_rows
    assert(read_rows.flatten.all?(&:utc?))
  end

  # --- all the types in one file, across hand-offs and row groups ------

  MIXED = {
    "id" => "int64 not null", "flag" => "boolean", "tiny" => "int8", "small" => "uint16 not null",
    "wide" => "uint64", "ratio" => "float32", "score" => "float64 not null", "name" => "string not null",
    "cat" => "string", "blob" => "binary"
  }.freeze

  def mixed_row(index)
    [index, (index.even? unless (index % 7).zero?), (index % 256) - 128, index % 65_536,
     ((2**64) - 1 - index unless (index % 5).zero?), (index * 0.25 unless (index % 3).zero?), index * -0.5,
     "user-#{index}", (%w[alpha beta gamma][index % 3] unless (index % 11).zero?),
     (index % 4 == 1 ? nil : [index].pack("N") * (index % 3))]
  end

  def test_all_types_in_one_file_through_every_shape
    rows = Array.new(1000) { |index| mixed_row(index) }
    SHAPES.each_key do |shape|
      file = write(MIXED, rows, shape:)

      assert_equal 1000, file.num_rows, shape
      assert_equal tagged(rows), tagged(read_rows), shape
    end
  end

  # With a hand-off every seven rows, on a grid of three, and a row group
  # every sixty-four, the rows pass through every boundary there is.
  def test_rows_cross_chunks_hand_offs_and_row_groups_in_order
    rows = Array.new(1000) { |index| mixed_row(index) }
    with_tuning(handoff_rows: 7, grid_rows: 3) do
      SHAPES.each_key do |shape|
        file = write(MIXED, rows, shape:, row_group_rows: 64)

        assert_equal ([64] * 15) + [40], file.row_groups.map(&:num_rows), shape
        assert_equal tagged(rows), tagged(read_rows), shape
      end
    end
  end

  # The same again with the rows converted inside a protect, which is how
  # a file is written once one of its columns calls Ruby for its values.
  def test_rows_converted_inside_a_protect
    rows = Array.new(300) { |index| mixed_row(index) }
    with_tuning(protect: true, handoff_rows: 50, grid_rows: 16) do
      SHAPES.each_key do |shape|
        write(MIXED, rows, shape:, row_group_rows: 120)

        assert_equal tagged(rows), tagged(read_rows), shape
      end
    end
  end

  # Slices of every size, so that a call ends before, on and after the
  # grid and the hand-off.
  def test_bulk_appends_of_every_size
    rows = Array.new(200) { |index| mixed_row(index) }
    with_tuning(handoff_rows: 12, grid_rows: 5) do
      (1..25).each do |size|
        Parket.write(@out, schema: MIXED) do |w|
          rows.each_slice(size).with_index do |slice, index|
            index.even? ? w.append_rows(slice) : SHAPES.fetch("append_batch of Arrays").call(w, slice)
          end
        end

        assert_equal tagged(rows), tagged(read_rows), "slices of #{size}"
      end
    end
  end

  # A column of strings is handed off the moment it holds as many bytes
  # as a hand-off has, whatever the row.
  def test_long_values_are_handed_off_as_they_come
    rows = Array.new(40) { |index| [index, (index % 36).to_s(36) * (index * 97 % 1500), "t#{index}"] }
    with_tuning(column_bytes: 1000) do
      SHAPES.each_key do |shape|
        write({ id: "int32 not null", text: :string, tag: "string not null" }, rows, shape:)

        assert_equal rows, read_rows, shape
      end
    end
  end

  def test_values_of_megabytes
    rows = Array.new(20) { |index| [index, (65 + index).chr * ((1 << 20) + index), ((index % 256).chr * (3 << 19)).b] }
    SHAPES.each_key do |shape|
      write({ id: :int32, text: :string, blob: :binary }, rows, shape:)

      assert_equal rows, read_rows, shape
    end
  end

  def test_empty_appends_add_nothing
    file = Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      w.append_rows([])
      w.append_batch([[], []])
      w.append_batch({ "a" => [], "b" => [] })
      w << [1, "x"]
      w.append_rows([])
    end

    assert_equal 1, file.num_rows
    assert_equal [[1, "x"]], read_rows
  end

  # --- zero rows -------------------------------------------------------

  def test_a_file_of_no_rows_is_a_file
    file = Parket.write(@out, schema: MIXED) { |_w| nil }

    assert_equal 0, file.num_rows
    assert_equal 0, file.num_row_groups
    assert_empty file.row_groups
    assert_equal File.size(@out), file.bytesize
    Parket.open(@out) do |f|
      assert_equal 0, f.num_rows
      assert_equal 0, f.num_row_groups
      assert_equal file.schema, f.schema
      assert_empty f.each_row.to_a
      assert_empty f.each_batch.to_a
    end
  end

  # --- the schema ------------------------------------------------------

  # What a reader finds is what the writer said it would write, for every
  # type the writer takes values for, nullable and not.
  def test_the_schema_of_the_file_is_the_schema_of_the_writer
    VALUES.each_key do |type|
      [type, "#{type} not null"].each do |text|
        writer = Parket.write(@out, schema: { "c" => text })
        writer.close

        Parket.open(@out) do |f|
          assert_equal writer.schema, f.schema, text
          assert_equal({ "c" => text }, f.schema.to_h, text)
          assert_same f.schema["c"].name, f.column_names[0]
        end
      end
    end
  end

  def test_the_schema_of_all_types_in_one_file
    file = Parket.write(@out, schema: MIXED) { |w| w << mixed_row(1) }

    Parket.open(@out) do |f|
      assert_equal file.schema, f.schema
      assert_equal MIXED, f.schema.to_h
      assert_equal %i[int64 boolean int32 int32 int64 float double byte_array byte_array byte_array],
                   f.schema.map(&:physical_type)
    end
  end

  def test_a_schema_object_and_the_schema_of_a_reader_are_schemas_to_write
    made = Parket::Schema.new(id: "int64 not null", name: :string)
    first = Parket.write(@out, schema: made) { |w| w << [1, "a"] }

    assert_same made, first.schema
    copy = File.join(@dir, "copy.parquet")
    Parket.open(@out) do |f|
      second = Parket.write(copy, schema: f.schema) { |w| w << [2, "b"] }

      assert_equal f.schema, second.schema
    end
    assert_equal [[2, "b"]], read_rows(copy)
  end

  def test_column_names_of_every_kind
    names = ["plain", "with space", "dot.ted", "a.b.c", "中文欄位", "été", "🦀 crab", "it's", "semi;colon", ""]
    schema = names.to_h { |name| [name, "int32 not null"] }
    file = Parket.write(@out, schema:) do |w|
      w << (1..names.size).to_a
      w.append_batch(names.each_with_index.to_h { |name, index| [name, [index * 10]] })
    end

    Parket.open(@out) do |f|
      assert_equal names, f.column_names
      assert_equal file.schema, f.schema
      assert_equal [names.zip(1..names.size).to_h, names.each_with_index.to_h { |name, index| [name, index * 10] }],
                   f.each_row.to_a
    end
    assert_equal names, file.row_groups[0].columns.map(&:path)
  end

  # --- the key-value metadata and the footer ---------------------------

  def test_the_file_has_the_metadata_of_the_writer_and_no_arrow_schema
    file = Parket.write(@out, schema: { a: :int32 }, metadata: { "export_version" => "3", origin: "test" }) do |w|
      w << [1]
      w.metadata["watermark"] = "2026-11-29"
      w.metadata[:rows] = "1"
    end
    expected = { "export_version" => "3", "origin" => "test", "watermark" => "2026-11-29", "rows" => "1" }

    assert_equal expected, file.metadata
    assert_predicate file.metadata, :frozen?
    Parket.open(@out) do |f|
      assert_equal expected, f.metadata
      assert_equal expected.keys, f.metadata.keys
    end
  end

  def test_a_file_without_metadata_has_none
    file = Parket.write(@out, schema: { a: :int32 }) { |w| w << [1] }

    assert_equal({}, file.metadata)
    Parket.open(@out) { |f| assert_equal({}, f.metadata) }
  end

  def test_the_metadata_option_is_copied
    given = { "a" => "1" }
    Parket.write(@out, schema: { a: :int32 }, metadata: given) { |w| w.metadata["b"] = "2" }

    assert_equal({ "a" => "1" }, given)
    Parket.open(@out) { |f| assert_equal({ "a" => "1", "b" => "2" }, f.metadata) }
  end

  def test_metadata_in_utf8
    writer = Parket.write(@out, schema: { a: :int32 }, metadata: { "名前" => "値 🦀", "ascii".encode("US-ASCII") => "v".b })
    file = writer.close

    assert_equal({ "名前" => "値 🦀", "ascii" => "v" }, file.metadata)
    assert_equal [Encoding::UTF_8] * 4, file.metadata.flatten.map(&:encoding)
    Parket.open(@out) { |f| assert_equal file.metadata, f.metadata }
  end

  def test_the_footer_names_parket_and_arrow_rs
    Parket.write(@out, schema: { a: :int32 }) { |w| w << [1] }

    Parket.open(@out) do |f|
      assert_match(/\Aparket version #{Regexp.escape(Parket::VERSION)} \(parquet-rs version \d+\.\d+\.\d+\)\z/,
                   f.created_by)
      assert_equal 1, f.format_version
    end
  end

  # --- what the call returns -------------------------------------------

  def test_the_written_file_says_what_was_written
    rows = Array.new(100) { |index| mixed_row(index) }
    file = write(MIXED, rows, row_group_rows: 30, metadata: { "k" => "v" })

    assert_instance_of Parket::WrittenFile, file
    assert_equal @out, file.path
    assert_predicate file.path, :frozen?
    assert_equal 100, file.num_rows
    assert_equal 4, file.num_row_groups
    assert_equal File.size(@out), file.bytesize
    assert_equal MIXED, file.schema.to_h
    assert_equal({ "k" => "v" }, file.metadata)
    assert_equal "#<Parket::WrittenFile path=#{@out.inspect} rows=100 row_groups=4 bytes=#{File.size(@out)}>",
                 file.inspect
    assert_raises(NoMethodError) { Parket::WrittenFile.new(nil, nil, nil, nil, nil) }
  end

  # The row groups the writer reports are the ones a reader finds: the
  # same objects, value for value, sizes and statistics included.
  def test_the_row_groups_of_the_written_file_are_those_of_the_file
    rows = Array.new(500) { |index| mixed_row(index) }
    %i[zstd snappy uncompressed].each do |compression|
      file = write(MIXED, rows, row_group_rows: 128, compression:)

      Parket.open(@out) do |f|
        assert_equal f.row_groups, file.row_groups, compression
        assert_equal [128, 128, 128, 116], file.row_groups.map(&:num_rows)
        assert_equal [0, 1, 2, 3], file.row_groups.map(&:index)
      end
      assert_same file.row_groups, file.row_groups
      assert_predicate file.row_groups, :frozen?
      assert_same file.schema["id"].name, file.row_groups[0]["id"].path
    end
  end

  def test_the_row_groups_of_a_file_without_statistics
    file = write(MIXED, Array.new(50) { |index| mixed_row(index) }, statistics: false)

    Parket.open(@out) { |f| assert_equal f.row_groups, file.row_groups }
    assert_equal [nil] * MIXED.size, file.row_groups[0].columns.map(&:statistics)
  end

  # --- the types whose values are read by asking Ruby -------------------

  # The six columns of a payment and four more: dates, timestamps of
  # every kind and decimals in their three storages. Their values are
  # read by calling Ruby, so the rows of this file are converted inside
  # a protect, by itself.
  PAID = {
    "id" => "int64 not null", "user_id" => "int32 not null", "state" => "string", "amount" => "decimal(12, 2)",
    "currency" => "string", "paid_at" => "timestamp(us, UTC)", "day" => "date", "wall" => "timestamp(ms) not null",
    "exact" => "timestamp(ns, UTC)", "cents" => "decimal(9, 0) not null", "rate" => "decimal(38, 10)"
  }.freeze

  def paid_row(index)
    instant = 1_767_225_600 + (index * 61)
    [index, index % 60_000, (%w[paid refunded failed][index % 3] unless (index % 13).zero?),
     (BigDecimal("#{index * 7}.#{format("%02d", index % 100)}") unless (index % 5).zero?), %w[TWD USD JPY][index % 3],
     # A Time at an offset, in UTC, or none: the instant is what counts.
     ((index.even? ? Time.at(instant, index, :usec, in: "+08:00") : Time.at(instant, index, :usec).utc) unless (index % 7).zero?),
     (Date.new(2026, 1, 1) + index unless (index % 4).zero?), Time.at(instant, index % 1000, :millisecond).utc,
     (Time.at(instant, index * 1_000_003 % 1_000_000_000, :nsec) unless (index % 9).zero?),
     # An Integer and a BigDecimal by turns.
     (index.even? ? index * 3 : BigDecimal(index * 3)),
     (BigDecimal("#{index}e18") + BigDecimal("0.#{format("%010d", index)}") unless (index % 6).zero?)]
  end

  def test_the_types_that_ask_ruby_in_one_file_through_every_shape
    rows = Array.new(1000) { |index| paid_row(index) }
    SHAPES.each_key do |shape|
      file = write(PAID, rows, shape:)

      assert_equal 1000, file.num_rows, shape
      assert_equal rows, read_rows, shape
      Parket.open(@out) { |f| assert_equal file.schema, f.schema }
    end
  end

  def test_the_types_that_ask_ruby_cross_chunks_hand_offs_and_row_groups
    rows = Array.new(1000) { |index| paid_row(index) }
    with_tuning(handoff_rows: 7, grid_rows: 3) do
      SHAPES.each_key do |shape|
        file = write(PAID, rows, shape:, row_group_rows: 64)

        assert_equal ([64] * 15) + [40], file.row_groups.map(&:num_rows), shape
        assert_equal rows, read_rows, shape
      end
    end
  end

  # Both ways of reading a BigDecimal write the same file.
  def test_the_two_decimal_routes_write_the_same_bytes
    rows = Array.new(500) { |index| paid_row(index) }
    files = %i[to_s exponent].map do |route|
      with_tuning(decimal_route: route) { write(PAID, rows, row_group_rows: 200) }
      assert_equal rows, read_rows, route
      File.binread(@out)
    end

    assert_equal files[0], files[1]
  end

  def test_the_types_that_ask_ruby_under_gc_stress
    rows = Array.new(40) { |index| paid_row(index) }
    with_tuning(handoff_rows: 9, grid_rows: 4) do
      SHAPES.each_key do |shape|
        %i[to_s exponent].each do |route|
          with_tuning(decimal_route: route) { stressed { write(PAID, rows, shape:, row_group_rows: 25) } }

          assert_equal rows, read_rows, [shape, route]
        end
      end
    end
  end

  def test_the_types_that_ask_ruby_with_the_heap_compacted_between_appends
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(90) { |index| paid_row(index) }
    SHAPES.each do |shape, append|
      error = nil
      Parket.write(@out, schema: PAID) do |w|
        rows.each_slice(30) do |slice|
          GC.verify_compaction_references(expand_heap: true, toward: :empty)
          append.call(w, slice)
        end
        GC.verify_compaction_references(expand_heap: true, toward: :empty)
        bad = PAID.keys.zip(paid_row(90)).to_h { |name, cell| [name, [name == "amount" ? BigDecimal("1.005") : cell]] }
        error = assert_raises(RangeError) { w.append_batch(bad) }
      end

      assert_equal 'row 90, column "amount" (decimal(12, 2)): 1.005 has 3 fractional digits and the column keeps 2',
                   error.message, shape
      assert_equal "amount", error.column
      assert_equal rows, read_rows, shape
    end
  end

  def test_the_types_that_ask_ruby_with_auto_compact
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(200) { |index| paid_row(index) }
    previous = GC.auto_compact
    GC.auto_compact = true
    with_tuning(handoff_rows: 16, grid_rows: 8) do
      SHAPES.each do |shape, append|
        Parket.write(@out, schema: PAID, row_group_rows: 70) do |w|
          rows.each_slice(20) do |slice|
            append.call(w, slice)
            GC.start
          end
        end

        assert_equal rows, read_rows, shape
      end
    end
  ensure
    GC.auto_compact = previous unless previous.nil?
  end

  # Value errors of these columns with a collection at every allocation:
  # the message of a decimal is made of the text the value prints.
  def test_value_errors_of_the_types_that_ask_ruby_under_gc_stress
    refused = []
    stressed do
      Parket.write(@out, schema: { d: "date not null", t: "timestamp(ms)", n: "decimal(5, 2)" }) do |w|
        [[Date.new(2026, 1, 1), Time.at(1).utc, BigDecimal("1.5")], [Time.at(0), nil, nil], [Date.new(2026, 1, 2), 5, 1],
         [Date.new(2026, 1, 3), Time.at(2**70), 1], [Date.new(2026, 1, 4), nil, BigDecimal("1.234")],
         [Date.new(2026, 1, 5), nil, BigDecimal("1000")], [Date.new(2026, 1, 6), nil, 0.5],
         [Date.new(2026, 1, 7), Time.at(2).utc, -7]].each do |row|
          w.append_rows([row])
        rescue Parket::RowError => error
          refused << [error.row, error.column, error.class, error.message[/: (.*)/, 1]]
        end
      end
    end

    assert_equal [[Date.new(2026, 1, 1), Time.at(1), BigDecimal("1.5")], [Date.new(2026, 1, 7), Time.at(2), BigDecimal("-7")]],
                 read_rows
    assert_equal [
      [1, "d", TypeError, "expected a Date, got Time; which zone's day? call to_date"],
      [1, "t", TypeError, "expected a Time, got Integer 5; a number has no unit: make a Time of it, as in Time.at(seconds)"],
      [1, "t", RangeError, "this Time is out of range for timestamp(ms), which holds the 292 million years either side of 1970"],
      [1, "n", RangeError, "1.234 has 3 fractional digits and the column keeps 2"],
      [1, "n", RangeError, "1000 is out of range for decimal(5, 2)"],
      [1, "n", TypeError, "expected a BigDecimal or an Integer, got Float 0.5; a Float is not exact: use BigDecimal"]
    ], refused
  end

  # --- statistics ------------------------------------------------------

  # The smallest and the largest value and the null count of every chunk,
  # against the same computed here: in the order of the type, which for
  # the unsigned integers is not the order of the bits they are stored as.
  STATISTICS = VALUES.except("float32", "float64", "string", "binary").merge(
    "float32" => [0.5, -3.25, 16_777_216.0, 1.5, 3.4028234663852886e38],
    "float64" => [0.5, -1.0e-300, 4.9e-324, 1.7976931348623157e308, -9_007_199_254_740_993.0],
    "string" => ["b", "a", "héllo", "日本語", "Zed"],
    "binary" => ["b".b, "\x00\xFF".b, "abc".b, "\xFE\xFF\x00".b, "\x01".b]
  ).freeze

  STATISTICS.each do |type, values|
    define_method("test_statistics_of_#{type}") do
      cells = [values[0], nil, values[1], values[2], nil, values[3], values[4]]
      file = write({ "c" => type, "all" => "#{type} not null" }, cells.map { |cell| [cell, cell.nil? ? values[0] : cell] })
      ordered = type == "boolean" ? [false, true] : values.minmax
      nullable, required = file.row_groups[0].columns.map(&:statistics)

      assert_equal tagged(ordered), tagged([nullable.min, nullable.max])
      assert_equal tagged(ordered), tagged([required.min, required.max])
      assert_equal [2, 0], [nullable.null_count, required.null_count]
      assert_equal [true, true], [nullable.min_exact?, nullable.max_exact?]
      assert_predicate nullable.max, :frozen?
      Parket.open(@out) { |f| assert_equal f.row_groups, file.row_groups }
    end
  end

  def test_statistics_of_a_chunk_of_nothing_but_nulls
    file = write(VALUES.keys.to_h { |type| [type, type] }, [[nil] * VALUES.size] * 6)

    file.row_groups[0].columns.each do |chunk|
      assert_equal [nil, nil, 6], [chunk.statistics.min, chunk.statistics.max, chunk.statistics.null_count], chunk.path
    end
  end

  def test_statistics_of_each_row_group
    rows = Array.new(100) { |index| [index, "s#{format("%03d", index)}"] }
    file = write({ id: "int64 not null", s: "string not null" }, rows, row_group_rows: 40)

    assert_equal [[0, 39], [40, 79], [80, 99]], file.row_groups.map { |g| g["id"].statistics.then { [_1.min, _1.max] } }
    assert_equal [%w[s000 s039], %w[s040 s079], %w[s080 s099]],
                 file.row_groups.map { |g| g["s"].statistics.then { [_1.min, _1.max] } }
  end

  # A long string is cut to 64 bytes in the statistics, and what is left
  # of the largest is raised so that it is still not below any value.
  def test_statistics_of_long_strings_are_bounds
    file = write({ s: "string not null" }, [["a" * 200], ["b" * 200], ["c" * 200]])
    statistics = file.row_groups[0]["s"].statistics

    assert_equal ["a" * 64, ("c" * 63) + "d"], [statistics.min, statistics.max]
    assert_equal [false, false], [statistics.min_exact?, statistics.max_exact?]
  end

  # --- copying a file --------------------------------------------------

  # What each_batch yields is what append_batch takes.
  def test_a_file_copied_batch_by_batch
    {
      %w[gen readme.parquet] => 1000, %w[gen codecs.parquet] => 100, %w[gen dict.parquet] => 600,
      %w[gen names.parquet] => 3, %w[gen empty.parquet] => 0, %w[gen wide1000.parquet] => 2
    }.each do |name, count|
      Parket.open(fixture(*name)) do |f|
        [{}, { as: :array }, { size: 7 }].each do |shape|
          file = Parket.write(@out, schema: f.schema) { |w| f.each_batch(**shape) { |columns| w.append_batch(columns) } }

          assert_equal count, file.num_rows, name
          Parket.open(@out) do |copy|
            assert_equal f.schema.to_h, copy.schema.to_h, name
            assert_equal tagged(f.each_row(as: :array).to_a), tagged(copy.each_row(as: :array).to_a), name
          end
        end
      end
    end
  end

  def test_a_file_copied_row_by_row_and_in_one_append
    Parket.open(fixture("gen", "readme.parquet")) do |f|
      rows = f.each_row(as: :array).to_a
      Parket.write(@out, schema: f.schema) { |w| f.each_row(as: :array) { |row| w << row } }

      assert_equal rows, read_rows
      Parket.write(@out, schema: f.schema) { |w| w.append_rows(rows) }

      assert_equal rows, read_rows
    end
  end

  def test_the_columns_of_a_fixture_that_the_writer_takes
    names = %w[bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64]
    Parket.open(fixture("gen", "primitives.parquet")) do |f|
      schema = f.schema.to_h.slice(*names)
      Parket.write(@out, schema:) { |w| f.each_batch(columns: names) { |columns| w.append_batch(columns) } }

      assert_equal tagged(f.each_row(as: :array, columns: names).to_a), tagged(read_rows)
      Parket.open(@out) { |copy| assert_equal names.map { |name| f.schema[name] }, copy.schema.fields }
    end
  end

  # --- the garbage collector -------------------------------------------

  # Every shape with a collection at every allocation, and hand-offs and
  # row groups in between.
  def test_every_shape_under_gc_stress
    rows = Array.new(60) { |index| mixed_row(index) }
    with_tuning(handoff_rows: 9, grid_rows: 4) do
      SHAPES.each_key do |shape|
        file = stressed { write(MIXED, rows, shape:, row_group_rows: 25, metadata: { "k" => "v" }) }
        groups = stressed { file.row_groups }

        assert_equal [25, 25, 10], groups.map(&:num_rows), shape
        assert_equal tagged(rows), tagged(read_rows), shape
      end
    end
  end

  def test_every_shape_under_gc_stress_inside_a_protect
    rows = Array.new(40) { |index| mixed_row(index) }
    with_tuning(protect: true, handoff_rows: 9, grid_rows: 4) do
      SHAPES.each_key do |shape|
        stressed { write(MIXED, rows, shape:) }

        assert_equal tagged(rows), tagged(read_rows), shape
      end
    end
  end

  def test_value_errors_under_gc_stress
    refused = []
    stressed do
      Parket.write(@out, schema: { a: "int8 not null", b: :string }) do |w|
        [[1, "a"], [300, "b"], [2, 5], [nil, "c"], [3, "\xFF"], [2**80, "d"], :row, { a: 3, c: "x" }, { "b" => "y" },
         { a: 300, "a" => 1 }, { a: 3 }.compare_by_identity, { a: 4, "b" => "z" }].each do |row|
          w << row
        rescue Parket::RowError => error
          refused << [error.row, error.column, error.class, error.message]
        end
      end
    end

    assert_equal [[1, "a"], [4, "z"]], read_rows
    assert_equal [
      [1, "a", RangeError, 'row 1, column "a" (int8 not null): 300 is out of range for int8'],
      [1, "b", TypeError, 'row 1, column "b" (string): expected a String or a Symbol, got Integer 5'],
      [1, "a", TypeError, 'row 1, column "a" (int8 not null): nil in a column that is not nullable'],
      [1, "b", EncodingError, 'row 1, column "b" (string): a String that is not valid UTF-8'],
      [1, "a", RangeError, 'row 1, column "a" (int8 not null): 1208925819614629174706176 is out of range for int8'],
      [1, nil, TypeError, "row 1: expected an Array of 2 values or a Hash keyed by column name, got Symbol"],
      [1, nil, ArgumentError, 'row 1: unknown column "c"; the schema has "a", "b"'],
      [1, "a", TypeError, 'row 1, column "a" (int8 not null): nil in a column that is not nullable'],
      [1, nil, ArgumentError, 'row 1: column "a" twice, as a String and as a Symbol'],
      [1, nil, ArgumentError, "row 1: a Hash that compares its keys by identity (compare_by_identity) cannot be " \
                              "looked up by the names of the columns"]
    ], refused
  end

  # Everything that may move is moved between the appends of one writer:
  # the rows, their Strings, and the names the writer keeps of its
  # columns, by which a Hash of columns is read and an error names one.
  def test_every_shape_with_the_heap_compacted_between_appends
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(90) { |index| mixed_row(index) }
    SHAPES.each do |shape, append|
      error = nil
      Parket.write(@out, schema: MIXED) do |w|
        rows.each_slice(30) do |slice|
          GC.verify_compaction_references(expand_heap: true, toward: :empty)
          append.call(w, slice)
        end
        GC.verify_compaction_references(expand_heap: true, toward: :empty)
        bad = MIXED.keys.zip(mixed_row(90)).to_h { |name, cell| [name, [name == "cat" ? 5 : cell]] }
        error = assert_raises(TypeError) { w.append_batch(bad) }
      end

      assert_equal 'row 90, column "cat" (string): expected a String or a Symbol, got Integer 5', error.message, shape
      assert_equal "cat", error.column
      assert_equal tagged(rows), tagged(read_rows), shape
    end
  end

  def test_every_shape_with_auto_compact
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(200) { |index| mixed_row(index) }
    previous = GC.auto_compact
    GC.auto_compact = true
    with_tuning(handoff_rows: 16, grid_rows: 8) do
      SHAPES.each do |shape, append|
        Parket.write(@out, schema: MIXED, row_group_rows: 70) do |w|
          rows.each_slice(20) do |slice|
            append.call(w, slice)
            GC.start
          end
        end

        assert_equal tagged(rows), tagged(read_rows), shape
      end
    end
  ensure
    GC.auto_compact = previous unless previous.nil?
  end

  # A row is converted when it is appended: what becomes of it afterwards
  # is nothing to the file.
  def test_rows_changed_or_dropped_after_they_were_appended
    Parket.write(@out, schema: { id: :int32, s: :string, b: :binary }) do |w|
      100.times do |index|
        row = [index, +"value-#{index}", +"bytes-#{index}"]
        w << row
        row[1].replace("changed")
        row[2].clear
        row.clear
      end
      rows = Array.new(100) { |index| [index + 100, +"value-#{index + 100}", +"bytes-#{index + 100}"] }
      w.append_rows(rows)
      rows.each { |row| row.each { |cell| cell.clear if cell.is_a?(String) } }
      rows.clear
      GC.start
      # And rows that are Hashes.
      100.times do |index|
        row = { :id => index + 200, "s" => +"value-#{index + 200}", :b => +"bytes-#{index + 200}" }
        w << row
        row["s"].replace("changed")
        row[:b].clear
        row.clear
      end
      rows = Array.new(100) { |index| { "id" => index + 300, "s" => +"value-#{index + 300}", "b" => +"bytes-#{index + 300}" } }
      w.append_rows(rows)
      rows.each do |row|
        row.each_value { |cell| cell.clear if cell.is_a?(String) }
        row.clear
      end
      rows.clear
      GC.start
    end

    assert_equal Array.new(400) { |index| [index, "value-#{index}", "bytes-#{index}".b] }, read_rows
  end
end
