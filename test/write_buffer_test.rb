# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Writer#append_batch with columns as Parket::Buffer, what Column#to_buffer
# returns: the values of a column packed, and which of them are null. A
# buffer goes into a column of the type it was read from, is copied as it
# is, and comes back out of the file as the values it held.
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

  # A time of day is packed the same way. The writer takes no other value
  # for a time column yet, and so does not open for one: a test asks it
  # to, to write such a column the one way it can.
  def test_times_of_day_are_written_from_their_buffers
    with_write_tuning(buffers_only: true) do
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
  end

  def test_a_column_that_is_only_written_from_buffers_takes_no_other_value
    with_write_tuning(buffers_only: true) do
      Parket.write(@out, schema: { t: "time(ms)", n: :int32 }) do |w|
        [-> { w << [Time.at(0), 1] }, -> { w.append_rows([[19_000, 1]]) }, -> { w.append_batch([[nil], [1]]) }]
          .each do |call|
          error = assert_raises(TypeError) { call.call }

          assert_match(/\Arow 0, column "t" \(time\(ms\)\): expected the column as a Parket::Buffer, got (Time|Integer 19000|nil)\z/,
                       error.message)
          assert_kind_of Parket::RowError, error
        end

        assert_equal 0, w.num_rows
      end
      # Only what has a packed form is opened this way.
      assert_raises(Parket::UnsupportedError) { Parket.write(@out, schema: { u: :uuid }) }
      assert_raises(Parket::UnsupportedError) { Parket.write(@out, schema: { b: "fixed_binary(4)" }) }
    end
    assert_raises(Parket::UnsupportedError) { Parket.write(@out, schema: { t: "time(ms)" }) }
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

  # The same for a column of times of day, which is opened for the test.
  def test_a_time_buffer_of_another_unit_is_refused
    with_write_tuning(buffers_only: true) do
      Parket.open(fixture("gen", "temporal.parquet")) do |f|
        { ["time(us)", "time_ns"] => "time(ns)", ["time(ns)", "ts_ns"] => "timestamp(ns)" }.each do |(type, given), printed|
          Parket.write(@out, schema: { c: type }) do |w|
            error = assert_raises(ArgumentError) { w.append_batch([f.column(given).to_buffer]) }

            assert_equal %(column "c" (#{type}): a Parket::Buffer of a #{printed} column; a buffer goes into a column ) +
                         "of the type it was read from", error.message
          end
        end
      end
    end
  end

  def test_columns_without_a_packed_form_take_no_buffer
    seeded({ n: :int64 }, { "n" => [1] }) do |f|
      made = f.column("n").to_buffer
      { "string" => "string", "binary" => "binary", "decimal(9, 2)" => "decimal", "decimal(18, 0)" => "decimal",
        "decimal(38, 10)" => "decimal" }.each do |type, plain|
        Parket.write(@out, schema: { c: type }) do |w|
          error = assert_raises(TypeError) { w.append_batch([made]) }

          assert_equal %(column "c" (#{type}): a #{plain} column takes no Parket::Buffer; give its values as an Array),
                       error.message
          refute_kind_of Parket::RowError, error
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
