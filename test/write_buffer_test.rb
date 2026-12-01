# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Writer#append_batch with columns as Parket::Buffer, what Column#to_buffer
# returns: the values of a column packed, and which of them are null. A
# buffer goes into a column of the type it was read from, is copied as it
# is, and comes back out of the file as the values it held. And
# Parket::Buffer.for, which makes a buffer of packed values that no file
# held: what it takes, what it refuses, and that what it makes is written
# like a buffer of a reader.
class WriteBufferTest < Minitest::Test
  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
    @seed = File.join(@dir, "seed.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  def read_columns(path = @out)
    Parket.open(path) { |f| f.schema.names.to_h { |name| [name, f.column(name).to_a] } }
  end

  # Writes +columns+ (name to values) as Arrays and yields a reader of
  # the file: where the buffers of a test come from.
  def seeded(schema, columns, **options, &)
    Parket.write(@seed, schema:, **options) { |w| w.append_batch(columns) }
    Parket.open(@seed, &)
  end

  # A Parket::Buffer that no reader made.
  def buffer(field, type, data, validity, size)
    nulls = validity.is_a?(String) ? size - validity.unpack1("b#{size}").count("1") : 0
    Parket::Buffer.__send__(:new, field, type, data, validity, nulls, size)
  end

  NUMBERS = {
    "flag" => [:boolean, [true, false, nil, true, false, false, nil, true, true]],
    "i8" => [:int8, [-128, 127, 0, nil, -1, 1, 5, nil, -7]],
    "i16" => [:int16, [-32_768, 32_767, 0, -1, nil, 1000, -1000, 7, nil]],
    "i32" => [:int32, [-(2**31), (2**31) - 1, nil, 0, -1, 1, 123_456, nil, 9]],
    "i64" => [:int64, [-(2**63), (2**63) - 1, 0, nil, -1, 1, 2**40, nil, 9]],
    "u8" => [:uint8, [0, 255, nil, 1, 128, 127, 2, nil, 9]],
    "u16" => [:uint16, [0, 65_535, 1, nil, 32_768, 32_767, 2, nil, 9]],
    "u32" => [:uint32, [0, (2**32) - 1, nil, 2**31, (2**31) - 1, 1, 2, nil, 9]],
    "u64" => [:uint64, [0, (2**64) - 1, 2**63, nil, (2**63) - 1, 1, 2, nil, 9]],
    "f32" => [:float32, [0.0, -0.0, 1.5, nil, -2.25, Float::INFINITY, -Float::INFINITY, nil, 2.0**100]],
    "f64" => [:float64, [0.0, -0.0, 1.5, nil, Float::MAX, Float::MIN, -Float::INFINITY, nil, 1e300]]
  }.freeze

  # --- every packed type, there and back --------------------------------

  def test_the_buffer_of_a_column_is_written_as_the_column
    schema = NUMBERS.transform_values(&:first)
    columns = NUMBERS.transform_values(&:last)
    seeded(schema, columns) do |f|
      buffers = f.schema.names.to_h { |name| [name, f.column(name).to_buffer] }

      assert_equal %i[uint8 int8 int16 int32 int64 uint8 uint16 uint32 uint64 float32 float64], buffers.values.map(&:type)
      assert(buffers.values.all? { |buffer| buffer.null_count == 2 })
      file = Parket.write(@out, schema: f.schema) { |w| assert_same w, w.append_batch(buffers) }

      assert_equal 9, file.num_rows
      assert_equal f.schema, file.schema
    end
    assert_equal columns, read_columns
    assert_equal read_rows(@seed), read_rows
  end

  # A column without nulls has a buffer without validity, and is written
  # as one that may hold none: into a column that takes none, too.
  def test_buffers_without_nulls
    columns = NUMBERS.transform_values { |_type, values| values.compact }
    [NUMBERS.transform_values(&:first), NUMBERS.transform_values { |type, _values| "#{type} not null" }].each do |schema|
      seeded(schema, columns) do |f|
        buffers = f.schema.names.map { |name| f.column(name).to_buffer }

        assert(buffers.none?(&:validity))
        Parket.write(@out, schema: f.schema) { |w| w.append_batch(buffers) }
      end

      assert_equal columns, read_columns
      Parket.open(@out) { |f| assert_equal [0] * 11, f.row_groups[0].columns.map { |chunk| chunk.statistics.null_count } }
    end
  end

  # The statistics of the file are those of the values, the nulls left
  # out: what is in the bytes of a null is not looked at.
  def test_the_bytes_of_a_null_are_not_values
    seeded({ n: :int64 }, { "n" => [5, nil, 7] }) do |f|
      made = f.column("n").to_buffer
      odd = buffer(made.field, :int64, [5, -999, 7].pack("q<*"), made.validity, 3)
      file = Parket.write(@out, schema: f.schema) { |w| w.append_batch([odd]) }

      assert_equal [5, 7, 1], file.row_groups[0]["n"].statistics.then { |s| [s.min, s.max, s.null_count] }
    end
    assert_equal [[5], [nil], [7]], read_rows
  end

  # The buffers of the fixture with the extremes of every type, and a
  # file read in pieces: each piece appended as it was read.
  def test_a_file_is_copied_column_by_column_and_piece_by_piece
    Parket.open(fixture("gen", "primitives.parquet")) do |f|
      names = %w[bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 req_i32]
      schema = Parket::Schema.new(names.to_h { |name| [name, "#{f.schema[name]}#{" not null" unless f.schema[name].nullable?}"] })
      Parket.write(@out, schema:) { |w| w.append_batch(names.to_h { |name| [name, f.column(name).to_buffer] }) }

      assert_equal names.to_h { |name| [name, f.column(name).to_a] }.transform_values { |values| values.map { |v| nanless(v) } },
                   read_columns.transform_values { |values| values.map { |v| nanless(v) } }
    end
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      names = %w[id n x sparse flag]
      schema = Parket::Schema.new(names.to_h { |name| [name, "#{f.schema[name]}#{" not null" unless f.schema[name].nullable?}"] })
      Parket.write(@out, schema:, row_group_rows: 300) do |w|
        f.row_groups.each_index { |group| w.append_batch(names.map { |name| f.column(name, row_groups: group).to_buffer }) }
        w.append_batch(names.map { |name| f.column(name, offset: 990).to_buffer })
      end

      expected = names.to_h { |name| [name, f.column(name).to_a + f.column(name).to_a.last(10)] }

      assert_equal expected, read_columns
      Parket.open(@out) { |copy| assert_equal [300, 300, 300, 110], copy.row_groups.map(&:num_rows) }
    end
  end

  def nanless(value)
    value.is_a?(Float) && value.nan? ? :nan : value
  end

  # Buffers of more rows than a hand-off, and than a row group: copied a
  # piece at a time, with the validity bits of each piece.
  def test_buffers_longer_than_a_hand_off
    count = 50_000
    columns = { "id" => Array.new(count) { |index| index },
                "n" => Array.new(count) { |index| (index % 7).zero? ? nil : index * 2 },
                "x" => Array.new(count) { |index| (index % 1000) < 400 ? nil : index * 0.5 },
                "flag" => Array.new(count) { |index| (index % 5).zero? ? nil : index.odd? } }
    seeded({ id: "int64 not null", n: :int32, x: :float64, flag: :boolean }, columns) do |f|
      buffers = f.schema.names.map { |name| f.column(name).to_buffer }
      [0, 4].each do |threads|
        file = Parket.write(@out, schema: f.schema, threads:, row_group_rows: 20_000) { |w| w.append_batch(buffers) }

        assert_equal [20_000, 20_000, 10_000], file.row_groups.map(&:num_rows)
        nulls = file.row_groups.map { |group| group.columns.map { |chunk| chunk.statistics.null_count } }

        assert_equal [0, 7143, 20_000, 10_000], nulls.transpose.map(&:sum)
        assert_equal columns, read_columns
      end
    end
  end

  # Buffers and Arrays in one batch, in an Array and in a Hash.
  def test_buffers_beside_arrays
    columns = { "id" => [1, 2, 3], "name" => %w[a b c], "x" => [0.5, nil, 1.5] }
    seeded({ id: "int64 not null", name: :string, x: :float64 }, columns) do |f|
      id = f.column("id").to_buffer
      x = f.column("x").to_buffer
      Parket.write(@out, schema: f.schema) do |w|
        w.append_batch([id, %w[a b c], x])
        w.append_batch({ "x" => [0.5, nil, 1.5], name: %w[a b c], "id" => id })
        w.append_batch([[1, 2, 3], %w[a b c], x])
      end
    end

    assert_equal columns.transform_values { |values| values * 3 }, read_columns
  end

  # --- the temporal types -----------------------------------------------

  # A date and a timestamp are packed as the numbers the file stores, and
  # written from them as they are.
  def test_dates_and_timestamps_are_written_from_their_buffers
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      names = f.schema.names.reject { |name| f.schema[name].type == :time }
      schema = f.schema.to_h.slice(*names)
      buffers = names.to_h { |name| [name, f.column(name).to_buffer] }

      assert_equal %i[int32 int64 int64 int64 int64 int64 int64], buffers.values.map(&:type)
      file = Parket.write(@out, schema:) { |w| w.append_batch(buffers) }

      assert_equal names.map { |name| f.schema[name] }, file.schema.fields
      assert_equal f.each_row(as: :array, columns: names).to_a, read_rows
      Parket.open(@out) do |copy|
        assert_equal file.schema, copy.schema
        assert_equal names.map { |name| f.row_groups[0][name].statistics.then { [_1.min, _1.max] } },
                     copy.row_groups[0].columns.map { |chunk| [chunk.statistics.min, chunk.statistics.max] }
      end
    end
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      Parket.write(@out, schema: { d: :date }) { |w| w.append_batch([f.column("d").to_buffer]) }

      assert_equal f.column("d").to_a, read_columns["d"]
    end
    # An INT96 column is read as nanoseconds, and written as an INT64 of
    # them.
    Parket.open(fixture("pyarrow", "ts_int96.parquet")) do |f|
      name = f.schema.names.find { |column| f.schema[column].physical_type == :int96 }
      file = Parket.write(@out, schema: { t: f.schema[name].to_s }) { |w| w.append_batch([f.column(name).to_buffer]) }

      assert_equal :int64, file.schema["t"].physical_type
      assert_equal f.column(name).to_a, read_columns["t"]
    end
  end

  # A buffer beside the values of the same column as Dates and Times: one
  # file, and the same whichever way a batch came.
  def test_dates_and_timestamps_as_buffers_and_as_values_in_one_file
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      names = %w[date ts_ns ts_us_utc]
      columns = names.to_h { |name| [name, f.column(name).to_a] }
      Parket.write(@out, schema: f.schema.to_h.slice(*names)) do |w|
        w.append_batch(names.to_h { |name| [name, f.column(name).to_buffer] })
        w.append_batch(columns)
        w.append_batch([f.column("date").to_buffer, columns["ts_ns"], f.column("ts_us_utc").to_buffer])
        w.append_rows(columns.values.transpose)
      end

      assert_equal columns.transform_values { |values| values * 4 }, read_columns
    end
  end

  # A buffer holds the numbers of the file, and is not looked at: one
  # that a column would refuse as a value, were there such a value, goes
  # in as it is. A timestamp column holds every int64 and a date column
  # every int32.
  def test_the_numbers_of_a_temporal_buffer_are_not_checked
    ends = [-(2**63), (2**63) - 1, 0]
    days = [-(2**31), (2**31) - 1, 0]
    Parket.write(@out, schema: { t: "timestamp(ns, UTC)", d: :date }) do |w|
      w.append_batch([buffer(nil, :int64, ends.pack("q<*"), nil, 3), buffer(nil, :int32, days.pack("l<*"), nil, 3)])
    end

    Parket.open(@out) do |f|
      assert_equal ends, f.column("t").to_buffer.to_s.unpack("q<*")
      assert_equal days, f.column("d").to_buffer.to_s.unpack("l<*")
    end
  end

  # A time of day is packed the same way, in the unit of its column: the
  # whole fixture, times of day and all.
  def test_times_of_day_are_written_from_their_buffers
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      buffers = f.schema.names.to_h { |name| [name, f.column(name).to_buffer] }

      assert_equal %i[int32 int32 int64 int64 int64 int64 int64 int64 int64 int64], buffers.values.map(&:type)
      file = Parket.write(@out, schema: f.schema) { |w| w.append_batch(buffers) }

      assert_equal f.schema, file.schema
      assert_equal f.each_row(as: :array).to_a, read_rows
      Parket.open(@out) do |copy|
        assert_equal f.schema, copy.schema
        assert_equal f.row_groups[0].columns.map { |chunk| [chunk.statistics.min, chunk.statistics.max] },
                     copy.row_groups[0].columns.map { |chunk| [chunk.statistics.min, chunk.statistics.max] }
      end
    end
  end

  # A buffer of times of day beside the same times as the Integers a
  # reader gives for them, which are nanoseconds whatever the unit, and
  # as the rows of the file.
  def test_times_of_day_as_buffers_and_as_values_in_one_file
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      names = %w[time_ms time_us time_ns]
      columns = names.to_h { |name| [name, f.column(name).to_a] }

      assert_equal %w[time(ms) time(us) time(ns)], names.map { |name| f.schema[name].to_s }
      Parket.write(@out, schema: f.schema.to_h.slice(*names)) do |w|
        w.append_batch(names.to_h { |name| [name, f.column(name).to_buffer] })
        w.append_batch(columns)
        w.append_batch([columns["time_ms"], f.column("time_us").to_buffer, columns["time_ns"]])
        w.append_rows(columns.values.transpose)
      end

      assert_equal columns.transform_values { |values| values * 4 }, read_columns
    end
  end

  # The numbers of a buffer of times of day are counts of the unit of the
  # column, where a value of the column is nanoseconds: 1,500 ms is the
  # Integer 1,500,000,000. They are not looked at either: a day has no
  # 90,000,000th millisecond, and a buffer may say so.
  def test_a_time_buffer_counts_in_the_unit_of_its_column
    schema = { ms: "time(ms)", us: "time(us) not null", ns: "time(ns)" }
    Parket.write(@out, schema:) do |w|
      w.append_batch([Parket::Buffer.for(:int32, [1500, 0, 86_399_999].pack("l<*"), validity: "\x05"),
                      Parket::Buffer.for(:int64, [1500, 0, 86_399_999_999].pack("q<*")),
                      Parket::Buffer.for(:int64, [1500, 0, 86_399_999_999_999].pack("q<*"))])
      w.append_rows([[1_500_000_000, 1_500_000, 1500]])
    end

    assert_equal [[1_500_000_000, 1_500_000, 1500], [nil, 0, 0], [86_399_999_000_000, 86_399_999_999_000, 86_399_999_999_999],
                  [1_500_000_000, 1_500_000, 1500]], read_rows
    Parket.write(@out, schema: { ms: "time(ms)" }) { |w| w.append_batch([Parket::Buffer.for(:int32, [90_000_000, -1].pack("l<*"))]) }

    Parket.open(@out) { |f| assert_equal [90_000_000, -1], f.column("ms").to_buffer.to_a }
  end

  # --- Buffer.for --------------------------------------------------------

  # What Array#pack takes for the elements of each type.
  PACK = { int8: "c", int16: "s<", int32: "l<", int64: "q<", uint8: "C", uint16: "S<", uint32: "L<", uint64: "Q<",
           float32: "e", float64: "E" }.freeze

  # The element type each column type is packed as.
  ELEMENTS = { boolean: :uint8, date: :int32 }.freeze

  # +values+ packed as +element+s, with a zero for every nil, and the
  # bits that say which of them are not nil: one per value, the first in
  # the lowest bit of the first byte, and no byte more than they take.
  def packed(element, values)
    numbers = values.map do |value|
      case value
      when nil then 0
      when true then 1
      when false then 0
      else value
      end
    end
    [numbers.pack("#{PACK.fetch(element)}*"), [values.map { |value| value.nil? ? "0" : "1" }.join].pack("b*")]
  end

  def test_buffer_for_makes_the_buffer_of_packed_values
    NUMBERS.each do |name, (type, values)|
      element = ELEMENTS.fetch(type, type)
      bytes, validity = packed(element, values)
      [element, element.to_s].each do |given|
        made = Parket::Buffer.for(given, bytes, validity:)

        assert_equal [element, 9, 2, nil], [made.type, made.size, made.null_count, made.field], name
        assert_equal bytes, made.to_s
        assert_equal 9 * made.item_size, made.bytesize
        assert_equal PACK.fetch(element), made.pack_format
        assert_equal "#<Parket::Buffer #{element} size=9 nulls=2>", made.inspect
        assert_equal values.map { |value| { true => 1, false => 0 }.fetch(value, value) }, made.to_a
        assert_equal made.to_a, made.each.to_a
        assert_equal made.to_a, Array.new(9) { |index| made[index] }
        assert_predicate made, :frozen?
      end
    end
  end

  # A buffer that Buffer.for made is written like the one a reader makes
  # of the column: every packed type, with nulls, into nullable columns;
  # without, into both kinds; and the file is the same bytes.
  def test_the_buffers_of_buffer_for_are_written_as_the_columns
    schema = NUMBERS.transform_values(&:first)
    columns = NUMBERS.transform_values(&:last)
    made = NUMBERS.transform_values do |type, values|
      bytes, validity = packed(ELEMENTS.fetch(type, type), values)
      Parket::Buffer.for(ELEMENTS.fetch(type, type), bytes, validity:)
    end
    file = Parket.write(@out, schema:) { |w| assert_same w, w.append_batch(made) }

    assert_equal 9, file.num_rows
    assert_equal columns, read_columns
    assert_equal [2] * 11, file.row_groups[0].columns.map { |chunk| chunk.statistics.null_count }
    seeded(schema, columns) do |f|
      assert_equal File.binread(@seed), File.binread(@out)
      assert_equal(f.schema.names.to_h { |name| [name, f.column(name).to_buffer.to_s] }, made.transform_values(&:to_s))
      assert_equal(f.schema.names.to_h { |name| [name, f.column(name).to_buffer.validity] },
                   made.transform_values(&:validity))
    end
    whole = NUMBERS.transform_values { |_type, values| values.compact }
    [schema, NUMBERS.transform_values { |type, _values| "#{type} not null" }].each do |declared|
      buffers = NUMBERS.transform_values { |type, values| Parket::Buffer.for(ELEMENTS.fetch(type, type), packed(ELEMENTS.fetch(type, type), values.compact)[0]) }

      assert(buffers.each_value.none?(&:validity))
      Parket.write(@out, schema: declared) { |w| w.append_batch(buffers.values) }

      assert_equal whole, read_columns
    end
  end

  # The numbers of the temporal types: days, and counts of the unit of
  # the column. A buffer of no column goes into any that is packed as it
  # is.
  def test_buffer_for_of_the_numbers_of_dates_and_timestamps
    days = [0, 19_782, -1, -141_427]
    counts = [0, 1_764_506_096_789, -1, 253_402_300_799_999]
    Parket.write(@out, schema: { d: :date, ms: "timestamp(ms, UTC)", us: "timestamp(us)", ns: "timestamp(ns, UTC)", n: :int64 }) do |w|
      stamps = Parket::Buffer.for(:int64, counts.pack("q<*"))
      w.append_batch([Parket::Buffer.for(:int32, days.pack("l<*")), stamps, stamps, stamps, stamps])
    end

    assert_equal [days.map { |day| Date.new(1970, 1, 1) + day },
                  counts.map { |count| Time.at(count.to_r / 1000).utc },
                  counts.map { |count| Time.at(count.to_r / 1_000_000).utc },
                  counts.map { |count| Time.at(count.to_r / 1_000_000_000).utc }, counts], read_columns.values
  end

  # The bytes are not copied, and they are the buffer's all the same:
  # what is done to the String they were given in afterwards is done to
  # that String. The buffer and its bytes are frozen, whatever the String
  # was, which is left as it was.
  def test_buffer_for_holds_bytes_that_cannot_change
    values = Array.new(5000) { |index| index * 3 }
    bytes = values.pack("q<*")
    given = bytes.dup
    made = Parket::Buffer.for(:int64, given)

    assert_predicate made, :frozen?
    assert_predicate made.to_s, :frozen?
    assert_same made.to_s, made.to_s
    assert_equal Encoding::BINARY, made.to_s.encoding
    refute_predicate given, :frozen?
    given.setbyte(0, 99)
    given << "more"
    given.replace("x")

    assert_equal bytes, made.to_s
    assert_equal values, made.to_a
    Parket.write(@out, schema: { n: "int64 not null" }) { |w| w.append_batch([made]) }

    assert_equal values, read_columns["n"]
    # A frozen String, one in another encoding, and one of a subclass
    # whose methods say other things than a String's.
    odd = Class.new(String) do
      def b = raise("b was called")
      def bytesize = 3
      def frozen? = raise("frozen? was called")
      def dup = raise("dup was called")
      def encoding = raise("encoding was called")
    end
    [bytes.dup.freeze, bytes.dup.force_encoding("UTF-8"), bytes.dup.force_encoding("UTF-16LE").freeze, odd.new(bytes)].each do |string|
      encoding = String.instance_method(:encoding).bind_call(string)
      made = Parket::Buffer.for(:int64, string)

      assert_equal [5000, bytes, Encoding::BINARY, true], [made.size, made.to_s, made.to_s.encoding, made.to_s.frozen?]
      assert_instance_of String, made.to_s
      assert_equal encoding, String.instance_method(:encoding).bind_call(string)
      Parket.write(@out, schema: { n: "int64 not null" }) { |w| w.append_batch([made]) }

      assert_equal values, read_columns["n"]
    end
  end

  # The validity is kept as a buffer of a reader has it: none if every
  # element has a value, and otherwise a String of the buffer's own, with
  # zeros after the last element, to a multiple of eight bytes.
  def test_the_validity_of_buffer_for
    bytes = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10].pack("l<*")
    { "\xFF\x03" => [nil, 0], "\xFF\xFF" => [nil, 0], "\xFF\xFF\x00\x00\x00garbage" => [nil, 0],
      "\xFE\x03" => ["\xFE\x03\0\0\0\0\0\0", 1], "\xFE\xFF" => ["\xFE\x03\0\0\0\0\0\0", 1],
      "\x00\xFC" => ["\0" * 8, 10], "\x55\x01more than it takes" => ["\x55\x01\0\0\0\0\0\0", 5],
      "\x00\x00" => ["\0" * 8, 10] }.each do |given, (kept, nulls)|
      given = given.b
      made = Parket::Buffer.for(:int32, bytes, validity: given)

      assert_equal [kept&.b, nulls], [made.validity, made.null_count], given.inspect
      assert_equal (0...10).map { |index| given.getbyte(index >> 3)[index & 7] == 1 ? index + 1 : nil }, made.to_a
      next unless kept

      assert_predicate made.validity, :frozen?
      assert_equal Encoding::BINARY, made.validity.encoding
      Parket.write(@out, schema: { n: :int32 }) { |w| w.append_batch([made]) }

      assert_equal made.to_a, read_columns["n"]
    end
    # A copy: what is done to the String afterwards is not done to it.
    given = +"\x0F\x00"
    made = Parket::Buffer.for(:int32, bytes, validity: given)
    given.setbyte(0, 0xFF)
    given.replace("")

    assert_equal [1, 2, 3, 4, nil, nil, nil, nil, nil, nil], made.to_a
    # Of exactly eight, sixteen and sixty-four elements, and of one.
    [1, 8, 16, 63, 64, 65, 1000].each do |size|
      values = Array.new(size) { |index| (index % 3).zero? ? nil : index }
      data, validity = packed(:int64, values)
      made = Parket::Buffer.for(:int64, data, validity:)

      assert_equal [values, values.count(nil), ((size + 63) / 64) * 8], [made.to_a, made.null_count, made.validity.bytesize], size
      Parket.write(@out, schema: { n: :int64 }) { |w| w.append_batch([made]) }

      assert_equal values, read_columns["n"], size
    end
  end

  # No elements, and bytes that are in the object of their String, which
  # a collection may move: copied where they are at the time.
  def test_buffer_for_of_few_bytes_and_of_none
    none = Parket::Buffer.for(:float64, "")

    assert_equal [0, 0, [], nil], [none.size, none.bytesize, none.to_a, none.validity]
    assert_equal [0, nil], Parket::Buffer.for(:int8, "", validity: "").then { |made| [made.size, made.validity] }
    Parket.write(@out, schema: { x: :float64, n: :int16 }) do |w|
      w.append_batch([none, Parket::Buffer.for(:int16, "")])
      w.append_batch([Parket::Buffer.for(:float64, [1.5].pack("E")), Parket::Buffer.for(:int16, [-2].pack("s<"), validity: "\x01")])
      w.append_batch([Parket::Buffer.for(:float64, [2.5].pack("E"), validity: "\x00"), Parket::Buffer.for(:int16, [7].pack("s<"))])
    end

    assert_equal [[1.5, -2], [nil, 7]], read_rows
  end

  # A String that starts in the middle of another: its bytes are at an
  # address that no number could be read from in place.
  def test_buffer_for_of_bytes_at_an_odd_address
    values = Array.new(2000) { |index| index - 1000 }
    [1, 3, 5, 7].each do |shift|
      padded = ("\x7F" * shift) + values.pack("q<*")
      odd = padded.byteslice(shift, values.size * 8)
      made = Parket::Buffer.for(:int64, odd)
      Parket.write(@out, schema: { n: "int64 not null" }) { |w| w.append_batch([made]) }

      assert_equal values, read_columns["n"], shift
    end
  end

  def test_what_buffer_for_refuses
    bytes = [1, 2, 3].pack("q<*")
    types = ":int8, :int16, :int32, :int64, :uint8, :uint16, :uint32, :uint64, :float32, :float64"
    {
      -> { Parket::Buffer.for(:int7, bytes) } => [ArgumentError, "unknown element type :int7; the types are #{types}"],
      -> { Parket::Buffer.for("INT64", bytes) } => [ArgumentError, "unknown element type \"INT64\"; the types are #{types}"],
      -> { Parket::Buffer.for(:boolean, bytes) } => [ArgumentError, "unknown element type :boolean; the types are #{types}"],
      -> { Parket::Buffer.for(:timestamp, bytes) } => [ArgumentError, "unknown element type :timestamp; the types are #{types}"],
      -> { Parket::Buffer.for("", bytes) } => [ArgumentError, "unknown element type \"\"; the types are #{types}"],
      -> { Parket::Buffer.for(nil, bytes) } => [TypeError, "type must be a Symbol or a String, got NilClass"],
      -> { Parket::Buffer.for(64, bytes) } => [TypeError, "type must be a Symbol or a String, got Integer"],
      -> { Parket::Buffer.for(:int64, nil) } => [TypeError, "bytes must be a String, got NilClass"],
      -> { Parket::Buffer.for(:int64, [1, 2, 3]) } => [TypeError, "bytes must be a String, got Array"],
      -> { Parket::Buffer.for(:int64, :bytes) } => [TypeError, "bytes must be a String, got Symbol"],
      -> { Parket::Buffer.for(:int64, IO::Buffer.for(bytes)) } => [TypeError, "bytes must be a String, got IO::Buffer"],
      -> { Parket::Buffer.for(:int64, bytes[0, 23]) } =>
        [ArgumentError, "23 bytes are not a whole number of int64 elements, which take 8 each"],
      -> { Parket::Buffer.for(:int16, "abc") } => [ArgumentError, "3 bytes are not a whole number of int16 elements, which take 2 each"],
      -> { Parket::Buffer.for(:float32, "abcdefg") } =>
        [ArgumentError, "7 bytes are not a whole number of float32 elements, which take 4 each"],
      -> { Parket::Buffer.for(:int64, bytes, validity: 7) } => [TypeError, "validity must be a String or nil, got Integer"],
      -> { Parket::Buffer.for(:int64, bytes, validity: [true, true, false]) } =>
        [TypeError, "validity must be a String or nil, got Array"],
      -> { Parket::Buffer.for(:int64, bytes, validity: "") } => [ArgumentError, "a validity of 0 bytes for 3 elements, which take 1"],
      -> { Parket::Buffer.for(:int8, "x" * 17, validity: "\xFF\xFF") } =>
        [ArgumentError, "a validity of 2 bytes for 17 elements, which take 3"]
    }.each do |call, (error_class, message)|
      error = assert_raises(error_class) { call.call }

      assert_instance_of error_class, error
      assert_equal message, error.message
    end
    assert_raises(ArgumentError) { Parket::Buffer.for(:int64) }
    assert_raises(ArgumentError) { Parket::Buffer.for(:int64, bytes, "\xFF") }
    assert_raises(ArgumentError) { Parket::Buffer.for(:int64, bytes, field: nil) }
  end

  # A buffer of no column is of a layout, and goes into a column that is
  # packed that way and into no other.
  def test_a_buffer_of_buffer_for_goes_into_a_column_that_is_packed_as_it_is
    four = Parket::Buffer.for(:int32, [1, 2].pack("l<*"))
    eight = Parket::Buffer.for(:int64, [1, 2].pack("q<*"))
    one = Parket::Buffer.for(:uint8, "\x01\x00")
    { ["int64", four] => "a Parket::Buffer of int32 elements, and the column is packed as int64",
      ["timestamp(us, UTC)", four] => "a Parket::Buffer of int32 elements, and the column is packed as int64",
      ["time(ns)", four] => "a Parket::Buffer of int32 elements, and the column is packed as int64",
      ["int32", eight] => "a Parket::Buffer of int64 elements, and the column is packed as int32",
      ["date", eight] => "a Parket::Buffer of int64 elements, and the column is packed as int32",
      ["time(ms)", eight] => "a Parket::Buffer of int64 elements, and the column is packed as int32",
      ["uint64", eight] => "a Parket::Buffer of int64 elements, and the column is packed as uint64",
      ["float64", eight] => "a Parket::Buffer of int64 elements, and the column is packed as float64",
      ["uint32", four] => "a Parket::Buffer of int32 elements, and the column is packed as uint32",
      ["float32", four] => "a Parket::Buffer of int32 elements, and the column is packed as float32",
      ["int8", one] => "a Parket::Buffer of uint8 elements, and the column is packed as int8",
      ["boolean", four] => "a Parket::Buffer of int32 elements, and the column is packed as uint8" }.each do |(type, given), what|
      Parket.write(@out, schema: { c: type }) do |w|
        error = assert_raises(ArgumentError) { w.append_batch([given]) }

        assert_equal %(column "c" (#{type}): #{what}), error.message
        refute_kind_of Parket::RowError, error
        assert_equal 0, w.num_rows
      end
    end
    Parket.write(@out, schema: { a: :uint8, b: :boolean, c: :int32, d: :date, e: "time(ms)", f: :int64, g: "time(us)" }) do |w|
      w.append_batch([one, one, four, four, four, eight, eight])
    end

    assert_equal [[1, true, 1, Date.new(1970, 1, 2), 1_000_000, 1, 1000], [0, false, 2, Date.new(1970, 1, 3), 2_000_000, 2, 2000]],
                 read_rows
  end

  # What a buffer holds is looked at where it is copied, as for every
  # buffer: a byte that is no boolean, and a null for a column that
  # takes none, with the row they are in.
  def test_what_a_buffer_of_buffer_for_holds_is_refused_with_its_row
    Parket.write(@out, schema: { flag: :boolean, n: "int64 not null" }) do |w|
      flags = Parket::Buffer.for(:uint8, "\x01\x00\x01\x02\x01")
      numbers = Parket::Buffer.for(:int64, [1, 2, 3, 4, 5].pack("q<*"))
      error = assert_raises(RangeError) { w.append_batch([flags, numbers]) }

      assert_kind_of Parket::RowError, error
      assert_equal 'row 3, column "flag" (boolean): a byte of 2 in a buffer of booleans, which holds 0 for false and 1 for true',
                   error.message
      assert_equal [3, "flag", 3], [error.row, error.column, w.num_rows]
      # The byte of a null is a boolean like any other, a zero or a one.
      odd = Parket::Buffer.for(:uint8, "\x01\x00\x07", validity: "\x03")
      error = assert_raises(RangeError) { w.append_batch([odd, Parket::Buffer.for(:int64, [1, 2, 3].pack("q<*"))]) }

      assert_equal [5, "flag", 5], [error.row, error.column, w.num_rows]
      flags = Parket::Buffer.for(:uint8, "\x01\x00\x01", validity: "\x03")
      sparse = Parket::Buffer.for(:int64, [1, 2, 3].pack("q<*"), validity: "\x05")
      error = assert_raises(TypeError) { w.append_batch([flags, sparse]) }

      assert_equal 'row 6, column "n" (int64 not null): nil in a column that is not nullable', error.message
      assert_equal [6, "n", 6], [error.row, error.column, w.num_rows]
      w.append_batch([flags, Parket::Buffer.for(:int64, [7, 8, 9].pack("q<*"))])
    end

    assert_equal [[true, 1], [false, 2], [true, 3], [true, 1], [false, 2], [true, 1], [true, 7], [false, 8], [nil, 9]],
                 read_rows
  end

  # --- buffers that do not go with their column --------------------------

  def test_a_buffer_goes_into_a_column_of_its_type
    seeded({ i32: :int32, i64: :int64, u32: :uint32, f32: :float32, f64: :float64, u8: :uint8, flag: :boolean },
           { "i32" => [1], "i64" => [1], "u32" => [1], "f32" => [1.0], "f64" => [1.0], "u8" => [1], "flag" => [true] }) do |f|
      {
        %w[i64 i32] => 'column "c" (int64): a Parket::Buffer of int32 elements, and the column is packed as int64',
        %w[i32 i64] => 'column "c" (int32): a Parket::Buffer of int64 elements, and the column is packed as int32',
        %w[i32 u32] => 'column "c" (int32): a Parket::Buffer of uint32 elements, and the column is packed as int32',
        %w[f64 i64] => 'column "c" (float64): a Parket::Buffer of int64 elements, and the column is packed as float64',
        %w[f32 i32] => 'column "c" (float32): a Parket::Buffer of int32 elements, and the column is packed as float32',
        %w[i32 f32] => 'column "c" (int32): a Parket::Buffer of float32 elements, and the column is packed as int32',
        # The same bytes, and another column.
        %w[flag u8] => 'column "c" (boolean): a Parket::Buffer of a uint8 column; a buffer goes into a column of ' \
                       "the type it was read from",
        %w[u8 flag] => 'column "c" (uint8): a Parket::Buffer of a boolean column; a buffer goes into a column of ' \
                       "the type it was read from"
      }.each do |(column, given), message|
        Parket.write(@out, schema: { c: f.schema[column].to_s }) do |w|
          error = assert_raises(ArgumentError) { w.append_batch([f.column(given).to_buffer]) }

          assert_equal message, error.message
          refute_kind_of Parket::RowError, error
          assert_equal 0, w.num_rows
        end
      end
    end
  end

  def test_a_buffer_of_another_unit_or_zone_is_refused
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      { ["timestamp(us, UTC)", "ts_us"] => "timestamp(us)", ["timestamp(us)", "ts_ms"] => "timestamp(ms)",
        ["timestamp(ns)", "ts_ns_utc"] => "timestamp(ns, UTC)", ["timestamp(ns)", "time_ns"] => "time(ns)",
        %w[int64 ts_us] => "timestamp(us)", %w[int32 date] => "date", %w[date time_ms] => "time(ms)" }
        .each do |(type, given), printed|
        Parket.write(@out, schema: { c: type }) do |w|
          error = assert_raises(ArgumentError) { w.append_batch([f.column(given).to_buffer]) }

          assert_equal %(column "c" (#{type}): a Parket::Buffer of a #{printed} column; a buffer goes into a column ) +
                       "of the type it was read from", error.message
          assert_equal 0, w.num_rows
        end
      end
      # The numbers of a column without the column they were read from
      # go wherever they are packed alike.
      made = f.column("ts_us").to_buffer
      bare = buffer(nil, :int64, made.to_s, made.validity, made.size)
      Parket.write(@out, schema: { c: "timestamp(ms, UTC)" }) { |w| w.append_batch([bare]) }

      assert_equal f.column("ts_us").to_a.map { |time| time && (time.to_r * 1_000_000).to_i },
                   read_columns["c"].map { |time| time && (time.to_r * 1000).to_i }
    end
  end

  # The same for a column of times of day.
  def test_a_time_buffer_of_another_unit_is_refused
    Parket.open(fixture("gen", "temporal.parquet")) do |f|
      { ["time(us)", "time_ns"] => "time(ns)", ["time(ns)", "ts_ns"] => "timestamp(ns)",
        ["time(ns)", "time_us"] => "time(us)" }.each do |(type, given), printed|
        Parket.write(@out, schema: { c: type }) do |w|
          error = assert_raises(ArgumentError) { w.append_batch([f.column(given).to_buffer]) }

          assert_equal %(column "c" (#{type}): a Parket::Buffer of a #{printed} column; a buffer goes into a column ) +
                       "of the type it was read from", error.message
        end
      end
      # Milliseconds are packed in four bytes and the other units in eight.
      Parket.write(@out, schema: { c: "time(ms)" }) do |w|
        error = assert_raises(ArgumentError) { w.append_batch([f.column("time_us").to_buffer]) }

        assert_equal 'column "c" (time(ms)): a Parket::Buffer of int64 elements, and the column is packed as int32',
                     error.message
      end
    end
  end

  def test_columns_without_a_packed_form_take_no_buffer
    seeded({ n: :int64 }, { "n" => [1] }) do |f|
      made = f.column("n").to_buffer
      { "string" => "string", "binary" => "binary", "decimal(9, 2)" => "decimal", "decimal(18, 0)" => "decimal",
        "decimal(38, 10)" => "decimal", "uuid" => "uuid", "fixed_binary(8)" => "fixed_binary",
        "fixed_binary(16) not null" => "fixed_binary" }.each do |type, plain|
        Parket.write(@out, schema: { c: type }) do |w|
          kind = type.delete_suffix(" not null")
          [made, Parket::Buffer.for(:uint8, "x" * 16), Parket::Buffer.for(:int64, [1, 2].pack("q<*"))].each do |given|
            error = assert_raises(TypeError) { w.append_batch([given]) }

            assert_equal %(column "c" (#{kind}): a #{plain} column takes no Parket::Buffer; give its values as an Array),
                         error.message
            refute_kind_of Parket::RowError, error
          end
          assert_equal 0, w.num_rows
        end
      end
    end
  end

  def test_buffers_and_arrays_of_one_length
    seeded({ a: :int64, b: :int64 }, { "a" => [1, 2, 3], "b" => [4, 5, 6] }) do |f|
      three = f.column("a").to_buffer
      two = f.column("b", limit: 2).to_buffer
      Parket.write(@out, schema: f.schema) do |w|
        [[three, two], [two, three], [three, [1, 2]], [[1, 2], three]].each do |batch|
          error = assert_raises(ArgumentError) { w.append_batch(batch) }

          assert_match(/\Acolumn "b" has [23] values and column "a" has [23]\z/, error.message)
        end
        error = assert_raises(TypeError) { w.append_batch([three, three.to_s]) }

        assert_equal 'column "b": expected an Array or a Parket::Buffer, got String', error.message
        error = assert_raises(TypeError) { w.append_batch([three.to_io_buffer, three]) }

        assert_equal 'column "a": expected an Array or a Parket::Buffer, got IO::Buffer', error.message
        assert_equal 0, w.num_rows
        w.append_batch([three, three])
      end
    end

    assert_equal [[1, 1], [2, 2], [3, 3]], read_rows
  end

  # A buffer that was put together by hand is believed nothing: its
  # bytes are as many as its elements take, or it is refused.
  def test_a_buffer_that_does_not_hold_what_it_says
    seeded({ n: :int64 }, { "n" => [1, nil, 3] }) do |f|
      made = f.column("n").to_buffer
      field = made.field
      {
        buffer(field, :int64, made.to_s[0, 23], nil, 3) =>
          'column "n" (int64): a Parket::Buffer of 3 int64 elements holds 23 bytes, and they take 24',
        buffer(field, :int64, made.to_s, nil, 4) =>
          'column "n" (int64): a Parket::Buffer of 4 int64 elements holds 24 bytes, and they take 32',
        buffer(field, :int64, made.to_s + made.to_s, nil, 3) =>
          'column "n" (int64): a Parket::Buffer of 3 int64 elements holds 48 bytes, and they take 24',
        buffer(field, :int64, "\0".b * 800, "\xFF".b * 8, 100) =>
          'column "n" (int64): a Parket::Buffer of 100 elements with a validity of 8 bytes, and they take 13',
        buffer(field, :int64, :not_bytes, nil, 3) =>
          'column "n": a Parket::Buffer whose type, size, bytes or validity are not what a buffer has',
        buffer(field, :int64, made.to_s, nil, -3) =>
          'column "n": a Parket::Buffer whose type, size, bytes or validity are not what a buffer has',
        buffer(field, :int64, made.to_s, nil, 2**70) =>
          'column "n": a Parket::Buffer whose type, size, bytes or validity are not what a buffer has',
        buffer(field, :int64, made.to_s, nil, 3.0) =>
          'column "n": a Parket::Buffer whose type, size, bytes or validity are not what a buffer has',
        buffer("int64", :int64, made.to_s, 5, 3) =>
          'column "n": a Parket::Buffer whose type, size, bytes or validity are not what a buffer has',
        buffer(Object.new, :int64, made.to_s, nil, 3) => /\Acolumn "n" \(int64\): a Parket::Buffer of a #<Object:0x\h+> column; /,
        buffer(:int32, :int64, made.to_s, nil, 3) => /\Acolumn "n" \(int64\): a Parket::Buffer of a int32 column; /
      }.each do |odd, message|
        Parket.write(@out, schema: f.schema) do |w|
          error = assert_raises(ArgumentError) { w.append_batch([odd]) }

          assert_match message, error.message if message.is_a?(Regexp)
          assert_equal message, error.message if message.is_a?(String)
          assert_equal 0, w.num_rows
        end
      end
      # What prints the type of the column is taken for the column.
      Parket.write(@out, schema: f.schema) { |w| w.append_batch([buffer("int64", :int64, made.to_s, made.validity, 3)]) }
    end

    assert_equal [[1], [nil], [3]], read_rows
  end

  # The bytes of a buffer are copied from wherever they are: a String
  # that starts in the middle of another, at an address no number could
  # be read from in place, is as good as any.
  def test_bytes_at_an_odd_address
    values = Array.new(4000) { |index| (index * 7) - 100 }
    floats = values.map { |value| value / 4.0 }
    { int64: "q<", int32: "l<", int16: "s<", float64: "E", float32: "e" }.each do |type, format|
      column = type.start_with?("float") ? floats : values
      (1..3).each do |shift|
        # A String long enough to have its bytes outside the object, and
        # a part of it that shares them from byte `shift` on.
        whole = ("\0" * shift) + column.pack("#{format}*") + ("\0" * 64)
        part = whole.byteslice(shift, whole.bytesize - shift - 64)
        Parket.write(@out, schema: { c: "#{type} not null" }) { |w| w.append_batch([buffer(nil, type, part, nil, 4000)]) }

        assert_equal column, read_columns["c"], "#{type} at +#{shift}"
      end
    end
  end

  # A buffer of some other class is no buffer; one of a subclass is.
  def test_only_a_parket_buffer_is_a_buffer
    seeded({ n: :int64 }, { "n" => [1, 2, 3] }) do |f|
      made = f.column("n").to_buffer
      lookalike = Struct.new(:type, :field, :size, :to_s, :validity).new(:int64, made.field, 3, made.to_s, nil)
      heir = Class.new(Parket::Buffer).__send__(:new, made.field, :int64, made.to_s, nil, 0, 3)
      Parket.write(@out, schema: f.schema) do |w|
        assert_raises(TypeError) { w.append_batch([lookalike]) }
        w.append_batch([heir])
      end
    end

    assert_equal [[1], [2], [3]], read_rows
  end

  # --- values a column does not take -------------------------------------

  # A null in a buffer for a column that takes none is refused as a nil
  # in an Array is: the rows before it are appended, and the error names
  # the row.
  def test_a_null_for_a_column_that_is_not_nullable
    count = 20_000
    seeded({ a: :int64, b: :int64 }, { "a" => Array.new(count) { |index| index },
                                       "b" => Array.new(count) { |index| index == 17_000 ? nil : index } }) do |f|
      buffers = [f.column("a").to_buffer, f.column("b").to_buffer]
      writer = Parket.write(@out, schema: { a: "int64 not null", b: "int64 not null" })
      writer << [-1, -1]
      error = assert_raises(TypeError) { writer.append_batch(buffers) }

      assert_equal 'row 17001, column "b" (int64 not null): nil in a column that is not nullable', error.message
      assert_kind_of Parket::RowError, error
      assert_equal [17_001, "b"], [error.row, error.column]
      assert_equal 17_001, writer.num_rows
      writer.close
    end

    assert_equal [[-1, -1]] + Array.new(17_000) { |index| [index, index] }, read_rows
  end

  # A boolean is a byte of 0 or 1. What a reader packs is that; a byte
  # of anything else is no boolean to write.
  def test_a_byte_that_is_no_boolean
    seeded({ flag: :boolean }, { "flag" => [true, false, true, nil, true] }) do |f|
      made = f.column("flag").to_buffer
      bytes = made.to_s.dup
      bytes.setbyte(2, 2)
      writer = Parket.write(@out, schema: f.schema)
      error = assert_raises(RangeError) { writer.append_batch([buffer(made.field, :uint8, bytes, made.validity, 5)]) }

      assert_equal 'row 2, column "flag" (boolean): a byte of 2 in a buffer of booleans, which holds 0 for false ' \
                   "and 1 for true", error.message
      assert_kind_of Parket::RowError, error
      assert_equal [2, "flag"], [error.row, error.column]
      assert_equal 2, writer.num_rows
      # Under a null as well: the byte is copied, and has to be one.
      bytes = made.to_s.dup
      bytes.setbyte(3, 255)
      error = assert_raises(RangeError) { writer.append_batch([buffer(made.field, :uint8, bytes, made.validity, 5)]) }

      assert_equal 5, error.row
      assert_equal 5, writer.num_rows
      writer.close
    end

    assert_equal [[true], [false], [true], [false], [true]], read_rows
  end

  # --- a buffer that is changed under the writer --------------------------

  # The bytes of a buffer are looked at where they are copied, a piece at
  # a time, and not believed to be what they were when the append began.
  # Here the field of a buffer, which is asked for its type after the
  # buffer was looked at, takes most of the bytes away: the rows that are
  # still there are appended, and the error names the first that is not.
  def test_a_buffer_whose_bytes_go_away_during_the_append
    count = 40_000
    { 0 => 0, 8 * 5000 => 4096, (8 * 20_000) - 1 => 19_456 }.each do |left, appended|
      bytes = Array.new(count) { |index| index }.pack("q<*")
      field = Object.new
      field.define_singleton_method(:to_s) do
        bytes.replace(bytes.byteslice(0, left))
        "int64"
      end
      writer = Parket.write(@out, schema: { n: "int64 not null" })
      error = assert_raises(ArgumentError) { writer.append_batch([buffer(field, :int64, bytes, nil, count)]) }

      assert_equal %(row #{appended}, column "n" (int64 not null): the buffer it was read from was changed ) +
                   "during the append", error.message
      assert_kind_of Parket::RowError, error
      assert_equal appended, writer.num_rows
      writer.close

      assert_equal (0...appended).to_a, read_columns["n"]
    end
  end

  # A validity that goes away is found out the same way.
  def test_a_buffer_whose_validity_goes_away_during_the_append
    count = 40_000
    bytes = Array.new(count) { |index| index }.pack("q<*")
    validity = "\xFF".b * (count / 8)
    field = Object.new
    field.define_singleton_method(:to_s) do
      validity.replace(validity.byteslice(0, 1000))
      "int64"
    end
    writer = Parket.write(@out, schema: { n: :int64 })
    error = assert_raises(ArgumentError) { writer.append_batch([buffer(field, :int64, bytes, validity, count)]) }

    assert_equal 'row 7168, column "n" (int64): the buffer it was read from was changed during the append', error.message
    assert_equal 7168, writer.num_rows
    writer.abort
  end

  # The copy of a file that its batches make, as the README has it, with
  # its numeric columns as buffers.
  def test_each_batch_and_to_buffer_copy_a_file
    Parket.open(fixture("gen", "rg8.parquet")) do |f|
      names = %w[id n x s g flag]
      schema = Parket::Schema.new(names.to_h { |name| [name, "#{f.schema[name]}#{" not null" unless f.schema[name].nullable?}"] })
      Parket.write(@out, schema:, row_group_rows: 125) do |w|
        f.row_groups.each_index do |group|
          columns = f.each_batch(columns: %w[s g], row_groups: [group], size: 125).first
          %w[id n x flag].each { |name| columns[name] = f.column(name, row_groups: group).to_buffer }
          w.append_batch(columns)
        end
      end

      assert_equal f.each_row(as: :array, columns: names).to_a, read_rows
    end
  end
end
