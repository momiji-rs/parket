# frozen_string_literal: true

require "test_helper"
require "stringio"
require "timeout"
require "tmpdir"

# Column#to_buffer and Parket::Buffer: a column as packed little-endian
# numbers. The expected values are the literals and closed forms of
# test/fixtures/gen/README.md, written here as what the column holds, nil
# for a null, and packed with the format the buffer is to have.
class BufferTest < Minitest::Test
  class Halt < StandardError; end

  # --- helpers ---------------------------------------------------------

  # The bytes of a buffer of `values`: a null is packed as zero.
  def packed(values, format)
    values.map { |value| value || 0 }.pack("#{format}*")
  end

  # The validity bitmap of a buffer of `values`: a bit per value, the
  # first in the lowest bit of the first byte, zero-padded to 8 bytes.
  def bitmap(values)
    bits = values.map { |value| value.nil? ? "0" : "1" }.join
    [bits.ljust(-(-bits.size / 64) * 64, "0")].pack("b*")
  end

  def hex(string)
    string.unpack1("H*")
  end

  # NaN is not equal to itself, so Arrays that hold one are compared by
  # what they print.
  def assert_same_values(expected, actual, message = nil)
    assert_equal expected.inspect, actual.inspect, message
    assert_equal expected.map(&:class), actual.map(&:class), message
  end

  # Everything a buffer says about its contents, against `values`.
  def assert_buffer(values, type, format, buffer, message = nil)
    assert_equal type, buffer.type, message
    assert_equal format, buffer.pack_format, message
    assert_equal hex(packed(values, format)), hex(buffer.to_s), message
    assert_equal values.size, buffer.size, message
    assert_equal values.count(nil), buffer.null_count, message
    if values.include?(nil)
      assert_equal hex(bitmap(values)), hex(buffer.validity), message
    else
      assert_nil buffer.validity, message
    end
    assert_same_values values, buffer.to_a, message
  end

  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # A read keeps the GVL for its first five milliseconds, which is all
  # the read of a fixture takes, and lets go of it for the rest. With a
  # hold of nothing it lets go at once. The same code packs the column
  # either way, but it does not run under the same rules, so the block
  # is run both ways.
  def each_hold
    yield "holding the GVL at first"
    with_tuning(hold_us: 0) { yield "letting go of the GVL at once" }
  end

  # Decodes `rows` rows at a time where a column is packed, in place of
  # 65,536: no fixture has a row group that long.
  def with_buffer_rows(rows)
    previous = Parket.__send__(:_buffer_rows, rows)
    yield
  ensure
    Parket.__send__(:_buffer_rows, previous) if previous
  end

  # run_ruby for a script that broken code leaves waiting for ever. A
  # read that runs out of stack while the GVL is released, for one, does
  # not end the process: it stops it. The script and whatever it started
  # are killed, and the test fails, after half a minute.
  def run_ruby_or_give_up(script, *arguments)
    child = start_ruby(script, *arguments, pgroup: true)
    Timeout.timeout(30) { finish_ruby(child) }
  rescue Timeout::Error
    Process.kill("KILL", -child.pid)
    child.close
    flunk "the script was still running after half a minute"
  end

  def primitives(&)
    Parket.open(fixture("gen", "primitives.parquet"), &)
  end

  def temporal(&)
    Parket.open(fixture("gen", "temporal.parquet"), &)
  end

  def rg8(threads: nil, &)
    Parket.open(fixture("gen", "rg8.parquet"), threads:, &)
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  # Starts the block on a thread and returns the thread once it is asleep,
  # which for a block that reads a column is inside the read.
  def asleep(&)
    thread = Thread.new(&)
    thread.report_on_exception = false
    Thread.pass until thread.status == "sleep" || !thread.alive?
    thread
  end

  # --- every type that has a packed form -------------------------------

  # primitives.parquet: 8 rows, a null in row 2 of every OPTIONAL column.
  # Per column: the element type, its pack format and IO::Buffer type, the
  # bytes of an element, and the values.
  PRIMITIVES = {
    "i8" => [:int8, "c", :S8, 1, [-128, 127, nil, 0, -1, 1, 42, -42]],
    "i16" => [:int16, "s<", :s16, 2, [-32_768, 32_767, nil, 0, -1, 1, 1000, -1000]],
    "i32" => [:int32, "l<", :s32, 4, [-2_147_483_648, 2_147_483_647, nil, 0, -1, 1, 100_000, -100_000]],
    "i64" => [:int64, "q<", :s64, 8,
              [-9_223_372_036_854_775_808, 9_223_372_036_854_775_807, nil, 0, 4_611_686_018_427_387_903,
               4_611_686_018_427_387_904, -4_611_686_018_427_387_904, -4_611_686_018_427_387_905]],
    "u8" => [:uint8, "C", :U8, 1, [0, 255, nil, 1, 127, 128, 200, 7]],
    "u16" => [:uint16, "S<", :u16, 2, [0, 65_535, nil, 1, 32_767, 32_768, 50_000, 7]],
    "u32" => [:uint32, "L<", :u32, 4, [0, 4_294_967_295, nil, 1, 2_147_483_647, 2_147_483_648, 3_000_000_000, 7]],
    "u64" => [:uint64, "Q<", :u64, 8,
              [0, 18_446_744_073_709_551_615, nil, 1, 4_611_686_018_427_387_903, 4_611_686_018_427_387_904,
               9_223_372_036_854_775_808, 7]],
    "f32" => [:float32, "e", :f32, 4,
              [0.10000000149011612, 3.4028234663852886e+38, nil, Float::NAN, -0.0, Float::INFINITY,
               -Float::INFINITY, 1.401298464324817e-45]],
    "f64" => [:float64, "E", :f64, 8,
              [0.1, 1.7976931348623157e+308, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 5.0e-324]],
    "req_i32" => [:int32, "l<", :s32, 4, [1, -2, 3, -4, 5, -6, 7, -8]]
  }.freeze

  def test_integers_and_floats_are_packed_at_their_own_width
    primitives do |f|
      PRIMITIVES.each do |name, (type, format, _io_type, _width, values)|
        assert_buffer values, type, format, f.column(name).to_buffer, name
      end
    end
  end

  # The same, spelled out byte by byte for three of the columns, so that
  # the byte order does not rest on String#pack alone.
  def test_the_bytes_are_little_endian
    primitives do |f|
      assert_equal "0080ff7f00000000ffff0100e80318fc", hex(f.column("i16").to_buffer.to_s)
      assert_equal "cdcccc3dffff7f7f000000000000c07f000000800000807f000080ff01000000",
                   hex(f.column("f32").to_buffer.to_s)
      assert_equal "0000000000000000ffffffffffffffff00000000000000000100000000000000" \
                   "ffffffffffffff3f000000000000004000000000000000800700000000000000",
                   hex(f.column("u64").to_buffer.to_s)
    end
  end

  def test_what_a_buffer_says_about_its_elements
    primitives do |f|
      PRIMITIVES.each do |name, (type, format, io_type, width, values)|
        buffer = f.column(name).to_buffer

        assert_equal [type, format, io_type, width, 8 * width],
                     [buffer.type, buffer.pack_format, buffer.io_type, buffer.item_size, buffer.bytesize], name
        # Both name the same layout: the view reads what unpack reads.
        assert_same_values buffer.to_s.unpack("#{format}*"), buffer.to_io_buffer.values(io_type), name
        assert_same_values values.map { |value| value || (type.start_with?("float") ? 0.0 : 0) },
                           buffer.to_io_buffer.values(io_type), name
      end
    end
  end

  # A boolean is a byte, 0 or 1: Arrow's bits are of no use to a consumer
  # that takes elements at a fixed width.
  def test_booleans_are_bytes
    primitives do |f|
      buffer = f.column("bool").to_buffer

      assert_buffer [1, 0, nil, 1, 0, 0, 1, nil], :uint8, "C", buffer
      assert_equal "0100000100000100", hex(buffer.to_s)
      assert_equal "7b00000000000000", hex(buffer.validity)
      assert_equal [:U8, 1, 8, 2], [buffer.io_type, buffer.item_size, buffer.bytesize, buffer.null_count]
      assert_equal :boolean, buffer.field.type
    end
  end

  def test_required_booleans_across_row_groups
    rg8 do |f|
      buffer = f.column("flag").to_buffer

      assert_buffer (0...1000).map { |row| row.even? ? 1 : 0 }, :uint8, "C", buffer
      assert_equal "01000100", hex(buffer.to_s[0, 4])
    end
  end

  # v2_zstd.parquet: `flag` is nil when `i % 7 == 6`, else `i.even?`.
  def test_optional_booleans
    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      values = [1, 0, 1, 0, 1, 0, nil, 0, 1, 0, 1, 0, 1, nil, 1, 0, 1, 0, 1, 0, nil, 0, 1]

      assert_buffer values, :uint8, "C", f.column("flag").to_buffer
      assert_same_values values.map { |value| value && value == 1 }, f.column("flag").to_a
    end
  end

  # temporal.parquet: epoch, 2023-11-14 22:13:20.123456789, null, one unit
  # before the epoch, 1900-01-01, the latest value, the earliest value.
  # A date is its day number and the rest the number the file stores, in
  # the column's unit.
  TEMPORAL = {
    "date" => [:int32, "l<", [0, 19_782, nil, -1, -25_567, 2_932_896, -719_162]],
    "time_ms" => [:int32, "l<", [0, 45_296_789, nil, 1, 3_600_000, 86_399_999, 1000]],
    "time_us" => [:int64, "q<", [0, 45_296_789_012, nil, 1, 3_600_000_000, 86_399_999_999, 1_000_000]],
    "time_ns" => [:int64, "q<", [0, 45_296_789_012_345, nil, 1, 3_600_000_000_000, 86_399_999_999_999, 1_000_000_000]],
    "ts_ms" => [:int64, "q<",
                [0, 1_700_000_000_123, nil, -1, -2_208_988_800_000, 253_402_300_799_999, -62_135_596_800_000]],
    "ts_us" => [:int64, "q<",
                [0, 1_700_000_000_123_456, nil, -1, -2_208_988_800_000_000, 253_402_300_799_999_999,
                 -62_135_596_800_000_000]],
    "ts_ns" => [:int64, "q<",
                [0, 1_700_000_000_123_456_789, nil, -1, -2_208_988_800_000_000_000, 9_223_372_036_854_775_807,
                 -9_223_372_036_854_775_808]]
  }.freeze

  def test_dates_times_and_timestamps_are_the_stored_numbers
    temporal do |f|
      TEMPORAL.each do |name, (type, format, values)|
        assert_buffer values, type, format, f.column(name).to_buffer, name
      end
      # UTC-adjusted or not, a timestamp is the same number.
      %w[ts_ms ts_us ts_ns].each do |name|
        _type, _format, values = TEMPORAL.fetch(name)

        assert_buffer values, :int64, "q<", f.column("#{name}_utc").to_buffer, "#{name}_utc"
      end
    end
  end

  # What the numbers count is in the field, not in the buffer's type.
  def test_the_field_says_what_the_numbers_mean
    temporal do |f|
      described = %w[date time_ms time_us time_ns ts_ms ts_us_utc ts_ns].map do |name|
        buffer = f.column(name).to_buffer
        [buffer.type, buffer.field.type, buffer.field.unit, buffer.field.utc]
      end

      assert_equal [[:int32, :date, nil, nil], [:int32, :time, :ms, nil], [:int64, :time, :us, nil],
                    [:int64, :time, :ns, nil], [:int64, :timestamp, :ms, false], [:int64, :timestamp, :us, true],
                    [:int64, :timestamp, :ns, false]], described
      assert_same f.schema["ts_us_utc"], f.column("ts_us_utc").to_buffer.field
    end
  end

  # The numbers are those of the values `to_a` builds.
  def test_temporal_numbers_agree_with_the_objects_of_to_a
    temporal do |f|
      dates = f.column("date").to_a.map { |date| date && (date.jd - 2_440_588) }
      millis = f.column("ts_ms_utc").to_a.map { |time| time && (time.to_r * 1000).to_i }
      nanos = f.column("ts_ns").to_a.map { |time| time && (time.to_r * 1_000_000_000).to_i }
      of_day = f.column("time_us").to_a.map { |time| time && (time / 1000) }

      assert_equal dates, f.column("date").to_buffer.to_a
      assert_equal millis, f.column("ts_ms_utc").to_buffer.to_a
      assert_equal nanos, f.column("ts_ns").to_buffer.to_a
      assert_equal of_day, f.column("time_us").to_buffer.to_a
    end
  end

  # INT96 timestamps come out of arrow-rs as nanoseconds.
  def test_int96_timestamps_are_nanoseconds
    Parket.open(fixture("pyarrow", "ts_int96.parquet")) do |f|
      buffer = f.column("c").to_buffer

      assert_buffer [1_700_000_000_000_000_001, nil, 0, -1], :int64, "q<", buffer
      assert_equal [:timestamp, :ns, false], [buffer.field.type, buffer.field.unit, buffer.field.utc]
    end
  end

  def test_dictionary_encoded_integers
    Parket.open(fixture("pyarrow", "dictionary_int.parquet")) do |f|
      assert_buffer [1, 2, 1, nil], :int64, "q<", f.column("c").to_buffer
    end
  end

  # How a value of `to_a` reads as the number a buffer holds.
  def raw_number(field, value)
    case field.type
    when :boolean then value ? 1 : 0
    when :date then value.jd - 2_440_588
    when :time then value / { ms: 1_000_000, us: 1000, ns: 1 }.fetch(field.unit)
    when :timestamp then (value.to_r * { ms: 1000, us: 1_000_000, ns: 1_000_000_000 }.fetch(field.unit)).to_i
    else value
    end
  end

  PACKABLE = %i[boolean int8 int16 int32 int64 uint8 uint16 uint32 uint64 float32 float64 date time timestamp].freeze
  FORMAT_OF = { int8: "c", int16: "s<", int32: "l<", int64: "q<", uint8: "C", uint16: "S<", uint32: "L<",
                uint64: "Q<", float32: "e", float64: "E" }.freeze

  # The one test here without literals: every column of every fixture that
  # has a packed form is the same column as `to_a` reads it. The literal
  # tests above and below pin what that is.
  def test_every_packable_column_of_every_fixture_holds_what_to_a_returns
    checked = 0
    each_hold do |hold|
      Dir[File.join(FixtureHelper::FIXTURE_ROOT, "{gen,pyarrow,parquet-ruby}", "*.parquet")].each do |path|
        Parket.open(path) do |f|
          # A thousand columns of one kind: the first and the last will do.
          fields = f.schema.size > 100 ? [f.schema[0], f.schema[-1]] : f.schema.to_a
          fields.select { |field| PACKABLE.include?(field.type) }.each do |field|
            column = f.column(field.name)
            buffer = column.to_buffer
            values = column.to_a.map { |value| value.nil? ? nil : raw_number(field, value) }

            assert_buffer values, buffer.type, FORMAT_OF.fetch(buffer.type), buffer, "#{path}: #{field.name}, #{hold}"
            checked += 1
          end
        end
      end
    end

    assert_equal 2 * 101, checked
  end

  # --- nulls -----------------------------------------------------------

  # rg8.parquet: 1000 rows in eight row groups of 125, every column a
  # closed form of the row index.
  RG8 = {
    "id" => [:int64, "q<", ->(row) { row }],
    "n" => [:int32, "l<", ->(row) { row % 7 == 3 ? nil : (row * 3) - 1000 }],
    "x" => [:float64, "E", ->(row) { row % 11 == 5 ? nil : row * 0.25 }],
    "d" => [:int32, "l<", ->(row) { (row % 13).zero? ? nil : row }],
    "sparse" => [:int32, "l<", ->(row) { (row / 125).odd? ? row : nil }],
    "flag" => [:uint8, "C", ->(row) { row.even? ? 1 : 0 }]
  }.freeze

  def rg8_values(name, rows = 0...1000)
    rows.map(&RG8.fetch(name)[2])
  end

  def assert_rg8(name, rows, buffer, message = nil)
    type, format, = RG8.fetch(name)

    assert_buffer rg8_values(name, rows), type, format, buffer, message
  end

  def test_columns_across_row_groups
    each_hold do |hold|
      rg8 do |f|
        RG8.each_key { |name| assert_rg8 name, 0...1000, f.column(name).to_buffer, "#{name}, #{hold}" }
        assert_equal [143, 91, 77, 500],
                     %w[n x d sparse].map { |name| f.column(name).to_buffer.null_count }
      end
    end
  end

  # The bitmap of `n`: rows 3, 10, 17, ... are null. Eight rows a byte,
  # the first in the lowest bit.
  def test_validity_is_one_bit_per_row_lowest_bit_first
    rg8 do |f|
      validity = f.column("n").to_buffer.validity

      assert_equal "f7fbfd7e", hex(validity[0, 4])
      assert_equal 128, validity.bytesize
      assert_equal Encoding::BINARY, validity.encoding
      assert_predicate validity, :frozen?
      # 1000 rows are 125 bytes; the three after them are padding.
      assert_equal "000000", hex(validity[125, 3])
      assert_equal 857, validity.unpack1("b*").count("1")
    end
  end

  # The bits after the last row are zero whatever the row count, and the
  # bitmap is a whole number of 8 bytes.
  def test_validity_is_zero_padded_to_eight_bytes
    rg8 do |f|
      # From row 4 on, the nulls are the 7th row, the 14th, and so on.
      {
        7 => "3f00000000000000",
        8 => "bf00000000000000",
        9 => "bf01000000000000",
        63 => "bfdfeff7fbfd7e3f",
        64 => "bfdfeff7fbfd7ebf",
        65 => "bfdfeff7fbfd7ebf0100000000000000"
      }.each do |limit, bits|
        buffer = f.column("n", offset: 4, limit:).to_buffer

        assert_equal bits, hex(buffer.validity), "limit: #{limit}"
        assert_equal limit, buffer.size
      end
      # Row 3 alone: one null, and 63 bits of padding that say the same.
      assert_equal "0000000000000000", hex(f.column("n", offset: 3, limit: 1).to_buffer.validity)
    end
  end

  def test_a_column_without_nulls_has_no_validity
    Parket.open(fixture("gen", "readme.parquet")) do |f|
      # OPTIONAL in the file, and no row is null.
      assert_predicate f.schema["id"], :nullable?
      buffer = f.column("id").to_buffer

      assert_nil buffer.validity
      assert_equal 0, buffer.null_count
      assert_equal (0...1000).to_a.pack("q<*"), buffer.to_s
    end
    rg8 do |f|
      # Nor is one of the rows that were asked for.
      buffer = f.column("sparse", row_groups: [1, 3]).to_buffer

      assert_nil buffer.validity
      assert_equal [*125...250, *375...500], buffer.to_a
    end
  end

  # No bitmap is kept until a null turns up. When one does, the rows that
  # went before are valid in it, and so are those of a later batch that
  # has no null.
  def test_validity_starts_at_the_first_null
    rg8 do |f|
      buffer = f.column("sparse", row_groups: [1, 0, 3]).to_buffer
      values = [*125...250, *Array.new(125), *375...500]

      assert_buffer values, :int32, "l<", buffer
      assert_equal 48, buffer.validity.bytesize
      assert_equal ("1" * 125) + ("0" * 125) + ("1" * 125) + ("0" * 9), buffer.validity.unpack1("b*")
    end
  end

  def test_a_column_of_nothing_but_nulls
    rg8 do |f|
      buffer = f.column("sparse", row_groups: [0, 2]).to_buffer

      assert_equal [250, 250, 1000], [buffer.size, buffer.null_count, buffer.bytesize]
      assert_equal "\0".b * 1000, buffer.to_s
      assert_equal "\0".b * 32, buffer.validity
      assert_equal Array.new(250), buffer.to_a
    end
  end

  # The decoder leaves in the slot of a null whatever was there: the
  # value that then moved on to its own row. In the buffer it is zero.
  def test_the_bytes_of_a_null_are_zero
    rg8 do |f|
      %w[n x d].each do |name|
        buffer = f.column(name).to_buffer
        nulls = (0...1000).select { |row| rg8_values(name, [row]).first.nil? }
        slots = nulls.map { |row| buffer.to_s.byteslice(row * buffer.item_size, buffer.item_size) }

        assert_equal ["\0".b * buffer.item_size], slots.uniq, name
      end
    end
    primitives do |f|
      %w[bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64].each do |name|
        buffer = f.column(name).to_buffer

        assert_equal "\0".b * buffer.item_size, buffer.to_s.byteslice(2 * buffer.item_size, buffer.item_size), name
      end
    end
  end

  # --- the Buffer object -----------------------------------------------

  def test_inspect
    rg8 do |f|
      assert_equal "#<Parket::Buffer int64 size=1000 nulls=0>", f.column("id").to_buffer.inspect
      assert_equal "#<Parket::Buffer float64 size=1000 nulls=91>", f.column("x").to_buffer.inspect
      assert_equal "#<Parket::Buffer uint8 size=10 nulls=0>", f.column("flag", limit: 10).to_buffer.inspect
    end
  end

  def test_a_buffer_is_frozen_and_so_is_what_it_holds
    rg8 do |f|
      buffer = f.column("n").to_buffer

      assert_instance_of Parket::Buffer, buffer
      assert_predicate buffer, :frozen?
      assert_predicate buffer.to_s, :frozen?
      assert_predicate buffer.validity, :frozen?
      assert_predicate buffer.pack_format, :frozen?
      assert_equal [Encoding::BINARY, Encoding::BINARY], [buffer.to_s.encoding, buffer.validity.encoding]
      assert_raises(FrozenError) { buffer.instance_variable_set(:@size, 1) }
      assert_raises(FrozenError) { buffer.to_s << "x" }
      assert_raises(FrozenError) { buffer.validity.setbyte(0, 0) }
      assert Ractor.shareable?(buffer)
    end
  end

  def test_to_s_is_the_backing_string_and_not_a_copy
    rg8 do |f|
      buffer = f.column("id").to_buffer

      assert_same buffer.to_s, buffer.to_s
      assert_instance_of String, buffer.to_s
      assert_equal 8000, buffer.to_s.bytesize
    end
  end

  # A buffer is not a String and does not pass for one.
  def test_a_buffer_does_not_convert_to_a_string_by_itself
    rg8 do |f|
      buffer = f.column("id", limit: 2).to_buffer

      refute_respond_to buffer, :to_str
      assert_nil String.try_convert(buffer)
      assert_raises(TypeError) { String.new << buffer }
      assert_raises(TypeError) { "bytes: " + buffer }
      assert_raises(TypeError) { File.join("a", buffer) }
    end
  end

  def test_buffers_only_come_from_columns
    assert_raises(NoMethodError) { Parket::Buffer.new(nil, :int8, "", nil, 0, 0) }
    rg8 do |f|
      assert_raises(NoMethodError) { f._column_to_buffer("id", nil, 0, nil) }
    end
  end

  def test_size_item_size_and_bytesize
    rg8 do |f|
      measured = %w[id n x flag].map do |name|
        buffer = f.column(name, offset: 10, limit: 300).to_buffer
        [buffer.size, buffer.item_size, buffer.bytesize]
      end

      assert_equal [[300, 8, 2400], [300, 4, 1200], [300, 8, 2400], [300, 1, 300]], measured
    end
  end

  def test_to_io_buffer_is_a_read_only_view_of_the_bytes
    rg8 do |f|
      buffer = f.column("n").to_buffer
      view = buffer.to_io_buffer

      assert_instance_of IO::Buffer, view
      assert_predicate view, :readonly?
      assert_predicate view, :external?
      assert_equal 4000, view.size
      assert_equal buffer.to_s, view.get_string
      assert_raises(IO::Buffer::AccessError) { view.set_value(:s32, 0, 1) }
      assert_raises(IO::Buffer::AccessError) { view.clear }
      assert_equal "18fcffff", hex(buffer.to_s[0, 4])
    end
  end

  def test_to_io_buffer_reads_typed_values
    rg8 do |f|
      ids = f.column("id").to_buffer
      xs = f.column("x").to_buffer

      assert_equal [0, 1, 999], [0, 8, 7992].map { |at| ids.to_io_buffer.get_value(ids.io_type, at) }
      assert_equal (0...1000).to_a, ids.to_io_buffer.values(:s64)
      assert_equal [0.0, 0.25, 249.75], [0, 8, 7992].map { |at| xs.to_io_buffer.get_value(xs.io_type, at) }
      # A null reads as zero through a view, which knows no validity.
      assert_in_delta(0.0, xs.to_io_buffer.get_value(:f64, 5 * 8))
      assert_equal [-1000, -997, -994, 0], f.column("n").to_buffer.to_io_buffer.values(:s32, 0, 4)
    end
    primitives do |f|
      assert_equal [0, 255, 0, 1, 127, 128, 200, 7], f.column("u8").to_buffer.to_io_buffer.values(:U8)
      assert_equal [-128, 127, 0, 0, -1, 1, 42, -42], f.column("i8").to_buffer.to_io_buffer.values(:S8)
      assert_equal [0, 65_535, 0, 1, 32_767, 32_768, 50_000, 7], f.column("u16").to_buffer.to_io_buffer.values(:u16)
      assert_equal [0.10000000149011612, 3.4028234663852886e+38],
                   f.column("f32").to_buffer.to_io_buffer.values(:f32, 0, 2)
    end
  end

  def test_to_a_is_a_new_array_each_time
    rg8 do |f|
      buffer = f.column("n", limit: 5).to_buffer

      assert_equal [-1000, -997, -994, nil, -988], buffer.to_a
      refute_same buffer.to_a, buffer.to_a
      refute_predicate buffer.to_a, :frozen?
    end
  end

  def test_element_reference
    rg8 do |f|
      buffer = f.column("n").to_buffer

      assert_equal [-1000, -997, nil, 1997], [buffer[0], buffer[1], buffer[3], buffer[999]]
      assert_equal [1997, 1994, -1000], [buffer[-1], buffer[-2], buffer[-1000]]
      assert_nil buffer[1000]
      assert_nil buffer[-1001]
      assert_nil buffer[10**30]
      assert_equal rg8_values("n"), (0...1000).map { |row| buffer[row] }
    end
    primitives do |f|
      assert_equal [18_446_744_073_709_551_615, nil, 7], [1, 2, 7].map { |row| f.column("u64").to_buffer[row] }
      assert_equal [nil, 1, nil], [2, 3, 7].map { |row| f.column("bool").to_buffer[row] }
      assert_in_delta 0.1, f.column("f64").to_buffer[0]
    end
  end

  def test_element_reference_takes_an_integer
    rg8 do |f|
      buffer = f.column("id").to_buffer

      error = assert_raises(TypeError) { buffer[1.0] }
      assert_equal "index must be an Integer, got Float", error.message
      assert_raises(TypeError) { buffer[0..2] }
      assert_raises(TypeError) { buffer[nil] }
      assert_raises(TypeError) { buffer["0"] }
    end
  end

  def test_each_yields_every_element_and_returns_the_buffer
    rg8 do |f|
      buffer = f.column("n").to_buffer
      seen = []

      assert_same buffer, buffer.each { |value| seen << value }
      assert_equal rg8_values("n"), seen
    end
  end

  def test_each_without_a_block_is_an_enumerator_of_known_size
    rg8 do |f|
      buffer = f.column("x", limit: 12).to_buffer
      enumerator = buffer.each

      assert_instance_of Enumerator, enumerator
      assert_equal 12, enumerator.size
      assert_equal [0.0, 0.25, 0.5, 0.75, 1.0, nil, 1.5, 1.75, 2.0, 2.25, 2.5, 2.75], enumerator.to_a
      assert_in_delta 0.0, enumerator.next
    end
  end

  def test_a_buffer_is_enumerable
    rg8 do |f|
      buffer = f.column("n").to_buffer

      assert_kind_of Enumerable, buffer
      assert_equal [-1000, -997, -994, nil], buffer.first(4)
      assert_equal 143, buffer.count(nil)
      assert_equal 427_000, buffer.sum(&:to_i)
      assert_equal [-1000, 1997], buffer.reject(&:nil?).minmax
      assert_equal [3, 10, 17], buffer.each_with_index.select { |value, _row| value.nil? }.map(&:last).first(3)
      assert_equal [[-1000, -997, -994], [nil, -988, -985]], buffer.each_slice(3).first(2)
      assert_equal 1997, buffer.lazy.reject(&:nil?).map(&:abs).max
    end
  end

  # `each` unpacks 8192 elements at a time and `to_a` all at once. No
  # fixture has a column longer than that, so this buffer is put together
  # by hand, the way `to_buffer` does it: 20,000 elements with a null on
  # either side of each slice boundary and at every 37th row besides.
  def test_each_and_to_a_agree_beyond_one_slice
    values = (0...20_000).map do |row|
      [0, 8191].include?(row % 8192) || row % 37 == 5 ? nil : row - 10_000
    end
    field = rg8 { |f| f.schema["n"] }
    buffer = Parket::Buffer.__send__(:new, field, :int32, packed(values, "l<").freeze, bitmap(values).freeze,
                                     values.count(nil), values.size)
    seen = []
    buffer.each { |value| seen << value }

    assert_equal 546, buffer.null_count
    assert_equal [nil, -9999, -1810, nil, nil, -1807, nil, nil, 6385, 6386, 9999],
                 [0, 1, 8190, 8191, 8192, 8193, 16_383, 16_384, 16_385, 16_386, 19_999].map { |row| buffer[row] }
    assert_equal values, buffer.to_a
    assert_equal values, seen
    assert_equal values, buffer.each.to_a
    assert_equal values.each_slice(8192).map(&:size), [8192, 8192, 3616]
  end

  def test_breaking_out_of_each
    rg8 do |f|
      buffer = f.column("id").to_buffer

      assert_equal 5, buffer.each { |value| break value if value == 5 }
      assert_equal 3, buffer.find { |value| value == 3 }
    end
  end

  # --- which rows ------------------------------------------------------

  def test_row_groups_offset_and_limit_select_the_rows
    rg8 do |f|
      assert_rg8 "id", [*625...750, *250...375], f.column("id", row_groups: [5, 2]).to_buffer
      assert_rg8 "n", 120...130, f.column("n", offset: 120, limit: 10).to_buffer
      assert_rg8 "x", [*725...750, *250...285], f.column("x", row_groups: [5, 2], offset: 100, limit: 60).to_buffer
      assert_rg8 "d", 990...1000, f.column("d", offset: 990).to_buffer
      assert_rg8 "flag", 249...251, f.column("flag", row_groups: 1..2, offset: 124, limit: 2).to_buffer
      assert_rg8 "sparse", 875...1000, f.column(:sparse, row_groups: 7).to_buffer
    end
  end

  # Rows 120...130 span two row groups; rows 122 and 129 are null.
  def test_a_selection_across_a_row_group_boundary_byte_by_byte
    rg8 do |f|
      buffer = f.column("n", offset: 120, limit: 10).to_buffer

      assert_equal [-640, -637, nil, -631, -628, -625, -622, -619, -616, nil], buffer.to_a
      assert_equal "80fdffff83fdffff0000000089fdffff8cfdffff8ffdffff92fdffff95fdffff98fdffff00000000",
                   hex(buffer.to_s)
      assert_equal "fb01000000000000", hex(buffer.validity)
      assert_equal [10, 2], [buffer.size, buffer.null_count]
    end
  end

  def test_every_offset_and_limit_around_the_row_group_boundaries
    each_hold do |hold|
      rg8 do |f|
        [0, 1, 124, 125, 126, 250, 874, 999, 1000].each do |offset|
          [0, 1, 2, 125, 126, 1000].each do |limit|
            rows = (0...1000).to_a[offset, limit]

            assert_rg8 "n", rows, f.column("n", offset:, limit:).to_buffer,
                       "offset: #{offset}, limit: #{limit}, #{hold}"
          end
        end
      end
    end
  end

  def test_a_name_the_file_repeats_reads_its_first_column
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_buffer [1, 2, 3], :int32, "l<", f.column("a").to_buffer
    end
  end

  def test_columns_with_odd_names
    Parket.open(fixture("gen", "names.parquet")) do |f|
      f.column_names.each do |name|
        assert_equal f.column(name).to_a, f.column(name).to_buffer.to_a, name
      end
    end
  end

  # --- empty columns ---------------------------------------------------

  def assert_empty_buffer(buffer, type)
    assert_equal [type, 0, 0, 0], [buffer.type, buffer.size, buffer.bytesize, buffer.null_count]
    assert_equal "", buffer.to_s
    assert_equal Encoding::BINARY, buffer.to_s.encoding
    assert_predicate buffer.to_s, :frozen?
    assert_nil buffer.validity
    assert_empty buffer.to_a
    assert_nil buffer[0]
    assert_nil buffer[-1]
    assert_equal 0, buffer.each.size
    assert_equal 0, buffer.to_io_buffer.size
    buffer.each { flunk }
  end

  def test_a_file_without_row_groups
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      buffer = f.column("id").to_buffer

      assert_empty_buffer buffer, :int64
      assert_equal "#<Parket::Buffer int64 size=0 nulls=0>", buffer.inspect
    end
  end

  def test_a_selection_of_no_rows
    rg8 do |f|
      assert_empty_buffer f.column("n", limit: 0).to_buffer, :int32
      assert_empty_buffer f.column("x", offset: 1000).to_buffer, :float64
      assert_empty_buffer f.column("flag", row_groups: []).to_buffer, :uint8
      assert_empty_buffer f.column("sparse", row_groups: 0, offset: 125).to_buffer, :int32
    end
  end

  # --- columns without a packed form -----------------------------------

  NO_PACKED_FORM = "which has no packed form: to_buffer reads boolean, integer, float32, float64, date, time " \
                   "and timestamp columns; read this one with to_a"

  def assert_unpackable(reader, name, arrow_type)
    column = reader.column(name)
    error = assert_raises(Parket::UnsupportedError, name) { column.to_buffer }

    assert_equal "column #{name.inspect} has the Arrow type #{arrow_type}, #{NO_PACKED_FORM}", error.message
    # The column is as readable as before.
    refute_nil column.to_a
  end

  def test_strings_and_binary_have_no_packed_form
    primitives do |f|
      assert_unpackable f, "str", "Utf8"
      assert_unpackable f, "req_str", "Utf8"
      assert_unpackable f, "bin", "Binary"
      assert_unpackable f, "fsb4", "FixedSizeBinary(4)"
      # No consumer has a 16-bit float element.
      assert_unpackable f, "f16", "Float16"
      # The reader goes on working.
      assert_equal [1, -2, 3, -4, 5, -6, 7, -8], f.column("req_i32").to_buffer.to_a
    end
  end

  def test_decimals_have_no_packed_form
    Parket.open(fixture("gen", "decimals.parquet")) do |f|
      assert_unpackable f, "d_i32", "Decimal128(9, 2)"
      assert_unpackable f, "d_i64", "Decimal128(18, 4)"
      assert_unpackable f, "d_flba", "Decimal128(38, 10)"
      assert_unpackable f, "d_bytes", "Decimal128(10, 2)"
      assert_unpackable f, "d_scale0", "Decimal128(5, 0)"
      assert_unpackable f, "d256", "Decimal256(76, 38)"
    end
  end

  def test_nested_columns_have_no_packed_form
    Parket.open(fixture("gen", "nested.parquet")) do |f|
      assert_unpackable f, "list", "List(Int32, field: 'element')"
      assert_unpackable f, "map", 'Map("key_value": non-null Struct("key": non-null Utf8, "value": Int32), unsorted)'
      assert_unpackable f, "struct", 'Struct("x": Int32, "s": Utf8)'
      # The plain columns beside them have one.
      assert_buffer [0, 1, 2, 3, 4, 5], :int32, "l<", f.column("id").to_buffer
      assert_buffer [10, 11, 12, 13, 14, 15], :int32, "l<", f.column("after").to_buffer
    end
  end

  def test_uuids_and_the_rarely_seen_types_have_no_packed_form
    Parket.open(fixture("gen", "uuid.parquet")) do |f|
      assert_unpackable f, "id", "FixedSizeBinary(16)"
    end
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      assert_unpackable f, "nothing", "Null"
      assert_unpackable f, "json", "Utf8"
      assert_unpackable f, "enum", "Binary"
      # Not readable at all, and `to_buffer` says so in its own words.
      error = assert_raises(Parket::UnsupportedError) { f.column("interval").to_buffer }
      assert_equal "column \"interval\" has the Arrow type Interval(DayTime), #{NO_PACKED_FORM}", error.message
    end
  end

  # The type is looked at when the column is read, like every other fault
  # of a column, and before any of the file is.
  def test_the_refusal_comes_from_to_buffer_and_reads_nothing
    bytes = File.binread(fixture("gen", "primitives.parquet"))
    # Everything but the footer and the magic: no page can be read.
    footer = bytes.byteslice(-8, 4).unpack1("V") + 8
    bytes[4, bytes.bytesize - footer - 4] = "\xFF".b * (bytes.bytesize - footer - 4)
    Parket.open(StringIO.new(bytes)) do |f|
      column = f.column("str")

      assert_raises(Parket::UnsupportedError) { column.to_buffer }
      assert_raises(Parket::FormatError) { f.column("i32").to_buffer }
    end
  end

  def test_an_unsupported_error_is_a_parket_error
    primitives do |f|
      assert_raises(Parket::Error) { f.column("str").to_buffer }
    end
  end

  # --- arguments of the native call ------------------------------------

  # `Reader#column` has checked the name and the rows. The extension
  # checks them again, since arrow-rs would not survive a bad index.
  def test_the_extension_checks_what_it_is_given
    rg8 do |f|
      read = ->(*arguments) { f.__send__(:_column_to_buffer, *arguments) }

      assert_raises(Parket::ColumnNotFoundError) { read.call("nope", nil, 0, nil) }
      assert_raises(IndexError) { read.call("id", [8], 0, nil) }
      assert_raises(ArgumentError) { read.call("id", [1, 1], 0, nil) }
      assert_raises(TypeError) { read.call(nil, nil, 0, nil) }
      assert_equal [:int64, [5, 6].pack("q<*"), nil, 0, 2], read.call("id", nil, 5, 2)
      assert_equal [:int32, [0, -988].pack("l<*"), "\x02\0\0\0\0\0\0\0".b, 1, 2], read.call("n", [0], 3, 2)
    end
  end

  def test_what_the_extension_returns_is_frozen_binary
    rg8 do |f|
      type, data, validity, null_count, size = f.__send__(:_column_to_buffer, "n", nil, 0, nil)

      assert_equal [:int32, 143, 1000], [type, null_count, size]
      assert_equal [true, true], [data.frozen?, validity.frozen?]
      assert_equal [Encoding::BINARY, Encoding::BINARY], [data.encoding, validity.encoding]
      assert_equal [4000, 128], [data.bytesize, validity.bytesize]
    end
  end

  # --- closed readers --------------------------------------------------

  def test_a_closed_reader
    reader = Parket.open(fixture("gen", "rg8.parquet"))
    column = reader.column("id")
    buffer = column.to_buffer
    reader.close

    error = assert_raises(Parket::ClosedError) { column.to_buffer }
    assert_equal "reader is closed", error.message
    # A buffer owes nothing to its reader.
    assert_equal (0...1000).to_a, buffer.to_a
  end

  # Batches 100 ms apart. The reader is closed while the read waits for
  # the first, or sleeps before decoding it, and the read ends there.
  def test_closing_the_reader_ends_a_read_at_its_next_batch
    [0, 1].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: 100) do
        reader = Parket.open(fixture("gen", "rg8.parquet"), threads:)
        thread = asleep { reader.column("id").to_buffer }
        started = now
        reader.close
        error = assert_raises(Parket::ClosedError, "threads: #{threads}") { thread.value }

        assert_equal "reader is closed", error.message
        assert_operator now - started, :<, 0.6, "threads: #{threads}"
      end
    end
  end

  # --- threads, batches and tasks --------------------------------------

  # The bytes do not depend on who decodes, nor on how the rows are cut
  # into batches: one row at a time, seven (so that no batch but the last
  # ends on a byte of the bitmap), or more than a row group holds.
  def test_the_bytes_do_not_depend_on_threads_or_batches
    each_hold do |hold|
      [0, 1, 4].each do |threads|
        [1, 7, 64, 125, 1000].each do |rows|
          with_tuning(inline_bytes: 0) do
            with_buffer_rows(rows) do
              rg8(threads:) do |f|
                RG8.each_key do |name|
                  assert_rg8 name, 0...1000, f.column(name).to_buffer,
                             "#{name}, threads: #{threads}, #{rows} rows, #{hold}"
                end
              end
            end
          end
        end
      end
    end
  end

  # With a budget of one byte the decode threads can only ever hold the
  # batch that is asked for next. `task_rows` cuts every row group into
  # pieces of 21 rows, three batches of 7, for the threads to share out.
  def test_the_bytes_do_not_depend_on_the_budget_or_the_task_size
    each_hold do |hold|
      [1, 4].each do |threads|
        with_tuning(inline_bytes: 0, readahead_bytes: 1, task_rows: 16) do
          with_buffer_rows(7) do
            rg8(threads:) do |f|
              message = "threads: #{threads}, #{hold}"

              assert_rg8 "n", 0...1000, f.column("n").to_buffer, message
              assert_rg8 "x", [*500...625, *0...125], f.column("x", row_groups: [4, 0]).to_buffer, message
              assert_rg8 "sparse", 100...900, f.column("sparse", offset: 100, limit: 800).to_buffer, message
            end
          end
        end
      end
    end
  end

  def test_a_selection_read_in_small_batches
    each_hold do |hold|
      with_buffer_rows(3) do
        rg8(threads: 0) do |f|
          assert_rg8 "n", 120...130, f.column("n", offset: 120, limit: 10).to_buffer, hold
          assert_rg8 "sparse", [*125...250, *0...125, *375...500],
                     f.column("sparse", row_groups: [1, 0, 3]).to_buffer, hold
          assert_rg8 "flag", 1...1000, f.column("flag", offset: 1).to_buffer, hold
        end
      end
    end
  end

  def test_the_batch_size_parket_ships_with
    script = 'require "parket"; puts Parket.__send__(:_buffer_rows, 1), Parket.__send__(:_buffer_rows, 10**9), ' \
             "Parket.__send__(:_buffer_rows, 0), Parket.__send__(:_buffer_rows, 5)"
    output, status = run_ruby_or_give_up(script)

    assert_predicate status, :success?, output
    # 65,536 as shipped; then what each call replaced, cut to 1..65,536.
    assert_equal "65536\n1\n65536\n1\n", output
  end

  # ARGV: rg8.parquet. In a process of its own, for the count of threads.
  WORKERS = <<~'RUBY'
    require "parket"

    def workers = Parket.__send__(:_live_workers)

    Parket.__send__(:_tuning, inline_bytes: 0)
    reader = Parket.open(ARGV[0], threads: 4)
    buffer = reader.column("id").to_buffer
    puts "read #{buffer.size} rows, #{workers} threads left"

    Parket.__send__(:_tuning, delay_ms: 300)
    reading = Thread.new { reader.column("n").to_buffer }
    Thread.pass until reading.status == "sleep"
    puts "#{workers} threads at work"
    puts "read #{reading.value.null_count} nulls, #{workers} threads left"

    Parket.__send__(:_tuning, delay_ms: 0)
    inline = Parket.open(ARGV[0], threads: 0)
    reading = Thread.new { inline.column("id").to_buffer.size }
    puts "read #{reading.value} rows on the calling thread, #{workers} threads at work"
  RUBY

  def test_decode_threads_are_started_for_a_read_and_gone_after_it
    output, status = run_ruby_or_give_up(WORKERS, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      read 1000 rows, 0 threads left
      4 threads at work
      read 143 nulls, 0 threads left
      read 1000 rows on the calling thread, 0 threads at work
    TEXT
  end

  # --- the GVL ---------------------------------------------------------

  # Eight batches, 30 ms apart. A thread that ticks every millisecond
  # gets nowhere while another holds the GVL. During a read that takes
  # more than a moment it runs, whether decode threads do the decoding
  # or the reading thread does: about as often as beside a thread that
  # sleeps for as long, which is what its count is held against. (Seen
  # were 220 ticks where a sleep left room for 225 without decode
  # threads, and 415 of 420 with one. A read changed to keep the GVL for
  # all of it left the ticker none.)
  def test_other_ruby_threads_run_while_a_column_is_read
    [0, 1].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: 30) do
        rg8(threads:) do |f|
          column = f.column("n")
          assert_ticked_freely_in_one_of_three("threads: #{threads}") do
            seen, elapsed, buffer = ticks_during { column.to_buffer }

            assert_rg8 "n", 0...1000, buffer
            [seen, elapsed]
          end
        end
      end
    end
  end

  # A thread that lets go of the GVL beside a busy one waits a time
  # slice, a tenth of a second, to get it back. Thirty reads of a small
  # column take a millisecond or two as long as none of them lets go.
  def test_a_read_that_is_over_in_a_moment_does_not_let_go_of_the_gvl
    [0, 4].each do |threads|
      rg8(threads:) do |f|
        column = f.column("n")
        spinning = true
        busy = Thread.new { nil while spinning }
        started = now
        buffers = Array.new(30) { column.to_buffer }
        elapsed = now - started
        spinning = false
        busy.join

        # Three seconds if each read let go.
        assert_operator elapsed, :<, 1.0, "threads: #{threads}"
        buffers.each { |buffer| assert_rg8 "n", 0...1000, buffer }
      end
    end
  end

  # With a hold of a microsecond the read lets go of the GVL after its
  # first batch at the latest, and there are a thousand. A thread that
  # was started just before the read gets its turn then, and not after
  # the read: nothing else in these lines gives it one.
  #
  # Whether it takes the turn is up to the scheduler: the read of a
  # thousand rows is over in well under a millisecond, and a thread that
  # was only just created may not be waiting for the GVL yet (Ruby 4.0 on
  # a hosted macOS runner missed it once). So the read is tried a number
  # of times and has to be caught letting go once. A read that never lets
  # go fails every time.
  def test_a_read_that_outlasts_its_hold_lets_go_of_the_gvl
    with_tuning(hold_us: 1) do
      with_buffer_rows(1) do
        rg8(threads: 0) do |f|
          column = f.column("n")
          ran_during = 50.times.any? do
            ran = false
            other = Thread.new { ran = true }
            buffer = column.to_buffer
            seen = ran
            other.join

            assert_rg8 "n", 0...1000, buffer
            seen
          end

          assert ran_during
        end
      end
    end
  end

  # --- interrupts ------------------------------------------------------

  # How long a read may take to give in to an interrupt, in seconds. The
  # batch it is waiting for is `LONG` milliseconds away.
  PROMPT = 1.0
  LONG = 3000

  # With threads the read waits for a batch; without, it sleeps before it
  # decodes one itself. Either way it is in the middle of the column.
  def test_timeout_ends_a_read
    [0, 2].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: LONG) do
        rg8(threads:) do |f|
          started = now
          assert_raises(Timeout::Error, "threads: #{threads}") { Timeout.timeout(0.1) { f.column("id").to_buffer } }

          assert_operator now - started, :<, PROMPT, "threads: #{threads}"
          # The reader is none the worse for it.
          with_tuning(delay_ms: 0) { assert_rg8 "id", 0...1000, f.column("id").to_buffer }
        end
      end
    end
  end

  def test_thread_kill_ends_a_read
    [0, 2].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: LONG) do
        rg8(threads:) do |f|
          cleaned_up = false
          thread = asleep do
            f.column("x").to_buffer
          ensure
            cleaned_up = true
          end
          started = now
          thread.kill

          assert_same thread, thread.join(PROMPT), "threads: #{threads}"
          assert_operator now - started, :<, PROMPT
          assert_nil thread.value
          assert cleaned_up
        end
      end
    end
  end

  def test_thread_raise_ends_a_read_with_that_exception
    [0, 2].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: LONG) do
        rg8(threads:) do |f|
          thread = asleep do
            f.column("n").to_buffer
          rescue Halt => error
            # And the thread goes on to read again.
            with_tuning(delay_ms: 0) { [error.message, f.column("n", limit: 4).to_buffer.to_a] }
          end
          started = now
          thread.raise(Halt, "enough")

          assert_equal ["enough", [-1000, -997, -994, nil]], thread.value, "threads: #{threads}"
          assert_operator now - started, :<, PROMPT
        end
      end
    end
  end

  # Eight batches, 40 ms apart. The exception arrives in the middle of
  # the read and is not to be raised before the block of handle_interrupt
  # ends: the read stops, finds nothing to raise, and has to go on from
  # where it was, with every row it had packed and none of them twice.
  def test_a_deferred_interrupt_leaves_the_buffer_correct_and_complete
    [0, 1].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: 40) do
        rg8(threads:) do |f|
          buffer = nil
          thread = asleep do
            Thread.handle_interrupt(Halt => :never) { buffer = f.column("n").to_buffer }
            :not_interrupted
          rescue Halt
            :interrupted_afterwards
          end
          # Not during the first batch: some rows are packed by now.
          sleep 0.1
          thread.raise(Halt)

          assert_equal :interrupted_afterwards, thread.value, "threads: #{threads}"
          assert_rg8 "n", 0...1000, buffer, "threads: #{threads}"
        end
      end
    end
  end

  # Thirty exceptions, 5 ms apart, each stopping the read wherever it is.
  # The thread dies of the first one, after the read.
  def test_interrupts_deferred_again_and_again_leave_the_buffer_as_it_is
    [0, 4].each do |threads|
      with_tuning(inline_bytes: 0, delay_ms: 20) do
        with_buffer_rows(50) do
          rg8(threads:) do |f|
            buffer = nil
            thread = asleep do
              Thread.handle_interrupt(Halt => :never) { buffer = f.column("sparse").to_buffer }
            end
            30.times do
              thread.raise(Halt)
              sleep 0.005
            end

            assert_raises(Halt) { thread.value }
            assert_rg8 "sparse", 0...1000, buffer, "threads: #{threads}"
          end
        end
      end
    end
  end

  # ARGV: rg8.parquet. The main thread reads; signals are for it.
  SIGNALS = <<~'RUBY'
    require "parket"

    def tune(**settings) = Parket.__send__(:_tuning, inline_bytes: 0, **settings)
    def workers = Parket.__send__(:_live_workers)
    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    [0, 2].each do |threads|
      reader = Parket.open(ARGV[0], threads: threads)

      # A handled signal runs its handler and the read goes on.
      handled = 0
      trap("USR1") { handled += 1 }
      tune(delay_ms: 40)
      sender = Thread.new do
        4.times do
          sleep 0.03
          Process.kill("USR1", Process.pid)
        end
      end
      ids = reader.column("id").to_buffer
      during = handled
      sender.join
      puts "USR1: handled #{during.positive? ? "during" : "after"} a read of " \
           "#{ids.to_a == (0...1000).to_a ? "all" : ids.size} rows"

      # An unhandled one raises Interrupt in the middle of the read.
      tune(delay_ms: 3000)
      Thread.new do
        sleep 0.1
        Process.kill("INT", Process.pid)
      end
      started = now
      begin
        reader.column("id").to_buffer
        puts "INT: the read returned"
      rescue Interrupt
        puts "INT: Interrupt #{now - started < 1 ? "at once" : "late"}, #{workers} threads left"
      end
    end

    # A thread in the middle of a read does not keep the process from
    # exiting.
    reader = Parket.open(ARGV[0], threads: 2)
    reading = Thread.new { reader.column("id").to_buffer }
    Thread.pass until reading.status == "sleep"
    puts "exit: #{workers} threads at work"
    # For the test: when the script got here, by a clock both processes read.
    puts now
    $stdout.flush
  RUBY

  def test_signals_reach_a_read_and_exit_does_not_wait_for_it
    output, status = run_ruby_or_give_up(SIGNALS, fixture("gen", "rg8.parquet"))
    finished = now

    assert_predicate status, :success?, output
    *lines, exiting = output.lines
    assert_equal <<~TEXT, lines.join
      USR1: handled during a read of all rows
      INT: Interrupt at once, 0 threads left
      USR1: handled during a read of all rows
      INT: Interrupt at once, 0 threads left
      exit: 2 threads at work
    TEXT
    # The last read was three seconds from its first batch when the script
    # reached its end. Counted from there and not from the start of the
    # script, whose first four reads take a time that is the machine's.
    assert_operator finished - Float(exiting), :<, 2.5
  end

  # ARGV: rg8.parquet. A column is read into a buffer again and again for
  # a second and a half, with the GVL let go of at once, while a child
  # process sends this one a signal every tenth of a millisecond. Prints
  # how many reads there were and what any of them raised.
  STORM = <<~'RUBY'
    require "parket"

    Parket.__send__(:_tuning, hold_us: 0, inline_bytes: 0)
    trap("USR1") { nil }
    parent = Process.pid
    storm = fork do
      loop do
        Process.kill("USR1", parent)
        sleep 0.0001
      end
    rescue Errno::ESRCH
      exit!
    end
    reads = 0
    raised = Hash.new(0)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 1.5
    Parket.open(ARGV[0], threads: 2) do |reader|
      while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        begin
          raise "a buffer of other rows" unless reader.column("id").to_buffer.to_a == (0...1000).to_a
        rescue RuntimeError => error
          raised[error.message] += 1
        end
        reads += 1
      end
    end
    Process.kill("KILL", storm)
    Process.wait(storm)
    puts reads > 100 ? "reads" : "#{reads} reads only"
    puts raised.inspect
  RUBY

  # Ruby makes no wait with the GVL released while it has something noted
  # down for the thread, and a signal that arrives between the read's
  # look at its interrupts and its wait is such a note. The read then
  # found nothing done and nothing to take, and took that for a read
  # that was over and had been come back to: under this storm 5 to 30
  # reads in two seconds raised that the scan was re-entered through a
  # continuation, with no continuation anywhere. A note of Ruby's timer,
  # that another thread wants the GVL, did the same to a read in a
  # process with other threads at work, more rarely.
  def test_a_signal_just_before_the_wait_of_a_read_is_not_a_continuation
    skip "no fork on this platform" unless Process.respond_to?(:fork)
    skip "no signals to send on this platform" unless Signal.list.key?("USR1")

    output, status = run_ruby_or_give_up(STORM, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal ["reads", "{}"], output.lines(chomp: true)
  end

  # ARGV: rg8.parquet and a thread count. A signal handler runs in the
  # middle of the read and captures a continuation, which is called once
  # the read has returned: the frames of the read come back to life when
  # everything they worked on is gone.
  REENTERED = <<~'RUBY'
    require "parket"
    require "continuation"

    Parket.__send__(:_tuning, inline_bytes: 0, delay_ms: 40)
    reader = Parket.open(ARGV[0], threads: Integer(ARGV[1]))
    kept = nil
    returns = 0
    trap("USR1") { callcc { |continuation| kept ||= continuation } }
    Thread.new do
      sleep 0.06
      Process.kill("USR1", Process.pid)
    end
    begin
      buffer = reader.column("id").to_buffer
      returns += 1
      puts "return #{returns}: #{buffer.size} rows"
    rescue RuntimeError => error
      returns += 1
      puts "return #{returns}: #{error.class}: #{error.message}"
    end
    kept.call if returns < 3
    Parket.__send__(:_tuning, delay_ms: 0)
    puts "then #{reader.column("id").to_buffer.to_a == (0...1000).to_a ? "all" : "other"} rows, " \
         "#{Parket.__send__(:_live_workers)} threads left"
  RUBY

  def test_a_continuation_cannot_bring_a_finished_read_back
    [0, 2].each do |threads|
      output, status = run_ruby_or_give_up(REENTERED, fixture("gen", "rg8.parquet"), threads)

      assert_predicate status, :success?, output
      assert_equal <<~TEXT, output, "threads: #{threads}"
        return 1: 1000 rows
        return 2: RuntimeError: scan re-entered through a continuation after it moved on
        return 3: RuntimeError: scan re-entered through a continuation after it moved on
        then all rows, 0 threads left
      TEXT
    end
  end

  # ARGV: rg8.parquet. In a process of its own, for the count of threads.
  LEFT_BEHIND = <<~'RUBY'
    require "parket"
    require "timeout"

    def workers = Parket.__send__(:_live_workers)

    Parket.__send__(:_tuning, inline_bytes: 0, delay_ms: 3000)
    reader = Parket.open(ARGV[0], threads: 4)
    read = proc { reader.column("id").to_buffer }

    waiting = lambda do
      thread = Thread.new(&read)
      thread.report_on_exception = false
      Thread.pass until thread.status == "sleep"
      thread
    end

    begin
      Timeout.timeout(0.05, &read)
    rescue Timeout::Error
      puts "Timeout: #{workers} threads left"
    end

    thread = waiting.call
    during = workers
    thread.kill.join
    puts "kill: #{during} threads at work, #{workers} left"

    thread = waiting.call
    thread.raise(IOError)
    begin
      thread.join
    rescue IOError
      puts "raise: #{workers} threads left"
    end

    Parket.__send__(:_tuning, delay_ms: 0)
    puts "then #{reader.column("id").to_buffer.size} rows, #{workers} threads left"
  RUBY

  def test_an_interrupted_read_leaves_no_decode_thread_behind
    output, status = run_ruby_or_give_up(LEFT_BEHIND, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      Timeout: 0 threads left
      kill: 4 threads at work, 0 left
      raise: 0 threads left
      then 1000 rows, 0 threads left
    TEXT
  end

  # --- broken files ----------------------------------------------------

  # Byte 139 of data.parquet is the file's row count and byte 265 that of
  # its only row group: 0x06, three rows. See error_test.
  def miscounted(byte)
    bytes = File.binread(fixture("parquet-ruby", "data.parquet"))
    bytes.setbyte(139, byte)
    bytes.setbyte(265, byte)
    StringIO.new(bytes)
  end

  def test_a_row_group_that_does_not_hold_the_rows_it_declares
    {
      0x04 => "row group 0 holds more than the 2 rows its metadata declares",
      0x08 => "row group 0 holds 3 rows but its metadata declares 4"
    }.each do |byte, message|
      each_hold do |hold|
        [0, 2].each do |threads|
          with_tuning(inline_bytes: 0) do
            Parket.open(miscounted(byte), threads:) do |f|
              error = assert_raises(Parket::FormatError, hold) { f.column("id").to_buffer }

              assert_equal message, error.message, hold
            end
          end
        end
      end
    end
  end

  def test_a_file_cut_short_after_it_was_opened
    each_hold do |hold|
      Dir.mktmpdir do |dir|
        path = File.join(dir, "rg8.parquet")
        File.binwrite(path, File.binread(fixture("gen", "rg8.parquet")))
        Parket.open(path) do |f|
          File.truncate(path, 100)
          error = assert_raises(Parket::FormatError, hold) { f.column("id").to_buffer }

          assert_equal "truncated file: failed to fill whole buffer", error.message, hold
        end
      end
    end
  end

  # --- the garbage collector -------------------------------------------

  # Buffers read under GC.stress are in test/gc_test.rb, in the process
  # of the tests that run under it.

  def test_buffers_survive_compaction
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    buffers = rg8 { |f| %w[id n x].to_h { |name| [name, f.column(name).to_buffer] } }
    GC.compact
    GC.start

    buffers.each { |name, buffer| assert_rg8 name, 0...1000, buffer, name }
  end

  def test_the_state_of_a_finished_read_is_reclaimed
    cursor = Parket.const_get(:Cursor)
    count_cursors = lambda do
      3.times { GC.start }
      ObjectSpace.each_object(cursor).count
    end

    rg8 do |f|
      before = count_cursors.call
      read_many_buffers(f, 200)

      assert_operator count_cursors.call - before, :<, 20
    end
  end

  # In a method of its own so that nothing stays in a local of the test's
  # frame.
  def read_many_buffers(reader, count)
    count.times { reader.column("id", limit: 10).to_buffer }
    nil
  end

  # ARGV: rg8.parquet. With the GC off, a descriptor is only closed by
  # the code that is done with it.
  DESCRIPTORS = <<~'RUBY'
    require "parket"

    def descriptors = Dir.children("/dev/fd").size

    GC.disable
    Parket.__send__(:_tuning, inline_bytes: 0)
    before = descriptors
    [0, 2].each do |threads|
      reader = Parket.open(ARGV[0], threads: threads)
      column = reader.column("id")
      20.times { column.to_buffer }
      held = descriptors - before
      begin
        reader.column("s").to_buffer
      rescue Parket::UnsupportedError
        nil
      end
      reader.close
      puts "threads: #{threads}: #{held} held while open, #{descriptors - before} after close"
    end
  RUBY

  def test_a_finished_read_does_not_hold_the_file
    skip "no /dev/fd on this platform" unless File.directory?("/dev/fd")

    output, status = run_ruby_or_give_up(DESCRIPTORS, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_equal <<~TEXT, output
      threads: 0: 1 held while open, 0 after close
      threads: 2: 1 held while open, 0 after close
    TEXT
  end

  # --- running out of stack --------------------------------------------

  # ARGV: readme.parquet and a hold in microseconds. Recurses until the
  # stack runs out, reading a column at each of the last 400 levels: as
  # close to the end of the stack as Ruby lets a method get. `shifted`
  # moves the end about, and every distance is tried three times; see
  # NESTED_SCANS in test_helper.
  DEEP_READS = <<~'RUBY'
    require "parket"

    def dive(column, from, depth = 0)
      $deepest = depth
      column.to_buffer if depth >= from
      [nil].each { dive(column, from, depth + 1) }
    end

    def shifted(levels, &block)
      return yield if levels.zero?

      [nil].each { shifted(levels - 1, &block) }
    end

    def attempts(column)
      (0..15).flat_map do |levels|
        Array.new(3) do
          shifted(levels) do
            begin
              dive(column, Float::INFINITY)
            rescue SystemStackError
              nil
            end
            dive(column, $deepest - 400)
          end
          "returned"
        rescue SystemStackError
          "SystemStackError"
        end
      end
    end

    # A hold of nothing makes every read let go of the GVL at once.
    Parket.__send__(:_tuning, hold_us: Integer(ARGV[1]))
    Parket.open(ARGV[0]) do |reader|
      column = reader.column("id")
      stacks = {
        "main" => attempts(column),
        "thread" => Thread.new { attempts(column) }.value,
        "fiber" => Fiber.new { attempts(column) }.resume
      }
      stacks.each do |stack, outcomes|
        puts "#{stack}: #{outcomes.tally.map { |outcome, count| "#{outcome} x#{count}" }.join(", ")}"
      end
      puts "then #{column.to_buffer.size} rows"
    end
  RUBY

  def test_running_out_of_stack_in_a_read_raises_every_time
    [2000, 0].each do |hold_us|
      output, status = run_ruby_or_give_up(DEEP_READS, fixture("gen", "readme.parquet"), hold_us)

      assert_predicate status, :success?, "hold: #{hold_us} us\n#{output}"
      assert_equal <<~TEXT, output, "hold: #{hold_us} us"
        main: SystemStackError x48
        thread: SystemStackError x48
        fiber: SystemStackError x48
        then 1000 rows
      TEXT
    end
  end
end
