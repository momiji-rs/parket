# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "stringio"
require "tmpdir"

# The writer under the garbage collector at its worst: a collection at
# every allocation, the heap compacted between and inside the appends,
# for every way of appending and every kind of destination; and what
# becomes of the objects a writer was given once it has read them.
class WriteGcTest < Minitest::Test
  include WriteShapes

  def setup
    @dir = Dir.mktmpdir("parket-write")
    @out = File.join(@dir, "out.parquet")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def with_tuning(**settings)
    previous = Parket.__send__(:_write_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_write_tuning, **previous) if previous
  end

  def write(schema, rows, shape: "append_rows", **options)
    Parket.write(@out, schema:, **options) { |w| SHAPES.fetch(shape).call(w, rows) }
  end

  def read_rows(path = @out)
    Parket.open(path) { |f| f.each_row(as: :array).to_a }
  end

  # Runs the block with the heap compacted at every full collection,
  # where Ruby can do that.
  def compacting
    previous = GC.auto_compact if GC.respond_to?(:auto_compact)
    GC.auto_compact = true unless previous.nil?
    yield
  ensure
    GC.auto_compact = previous unless previous.nil?
  end

  # An object with nothing but `write`, which keeps what it is given in
  # +chunks+, an Array of the caller's.
  class Taker
    def initialize(chunks) = @chunks = chunks

    def write(bytes)
      @chunks << bytes
      bytes.bytesize
    end
  end

  # Each kind of destination: what makes one, and what gives the bytes of
  # the file that was written to it.
  def destinations
    chunks = []
    {
      "a path" => [-> { @out }, ->(_destination) { File.binread(@out) }],
      "a File" => [-> { File.open(@out, "w") }, lambda { |held|
        held.close
        File.binread(@out)
      }],
      "a StringIO" => [-> { StringIO.new }, lambda(&:string)],
      "an object with write" => [-> { Taker.new(chunks.clear) }, ->(_destination) { chunks.join }]
    }
  end

  # --- every shape, the types that are read where they are --------------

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

  # --- every shape, the types that are read by asking Ruby --------------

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

  # --- every shape, times of day, UUIDs and fixed_binary ----------------

  # The cells of a row of FIXED as a reader gives them: the values of a
  # fixed_binary column as bytes.
  def binary_cells(row)
    row.each_with_index.map { |cell, column| [6, 7].include?(column) && cell ? cell.b : cell }
  end

  # Few rows: under GC.stress every cell of these columns is a collection
  # or several, and with 60 rows this one test took a third of the time of
  # its file. The 24 still cross a hand-off, a grid and two row groups.
  def test_times_uuids_and_fixed_binary_under_gc_stress
    rows = Array.new(24) { |index| fixed_row(index) }
    expected = rows.map { |row| binary_cells(row) }
    [{ handoff_rows: 9, grid_rows: 4 }, { handoff_rows: 9, grid_rows: 4, protect: true }].each do |tuning|
      with_tuning(**tuning) do
        SHAPES.each_key do |shape|
          file = stressed { write(FIXED, rows, shape:, row_group_rows: 10, dictionary: { "uuid" => true, code: false }) }
          groups = stressed { file.row_groups }

          assert_equal [10, 10, 4], groups.map(&:num_rows), shape
          assert_equal tagged(expected), tagged(read_rows), shape
        end
      end
    end
  end

  # The rows, their Strings and the names of the columns are moved
  # between the appends: a UUID and a fixed_binary value are read from
  # the bytes of a String where they are at that moment, and most of
  # these are short enough to be in the object that moves.
  def test_times_uuids_and_fixed_binary_with_the_heap_compacted_between_appends
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(90) { |index| fixed_row(index) }
    SHAPES.each do |shape, append|
      error = nil
      Parket.write(@out, schema: FIXED) do |w|
        rows.each_slice(30) do |slice|
          GC.verify_compaction_references(expand_heap: true, toward: :empty)
          append.call(w, slice)
        end
        GC.verify_compaction_references(expand_heap: true, toward: :empty)
        bad = FIXED.keys.zip(fixed_row(90)).to_h { |name, cell| [name, [name == "key" ? "not a uuid" : cell]] }
        error = assert_raises(RangeError) { w.append_batch(bad) }
      end

      assert_match(/\Arow 90, column "key" \(uuid not null\): a String of 10 bytes that is not the 36 characters of a UUID, /,
                   error.message, shape)
      assert_equal "key", error.column
      assert_equal tagged(rows.map { |row| binary_cells(row) }), tagged(read_rows), shape
    end
  end

  def test_times_uuids_and_fixed_binary_with_auto_compact
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(200) { |index| fixed_row(index) }
    previous = GC.auto_compact
    GC.auto_compact = true
    with_tuning(handoff_rows: 16, grid_rows: 8) do
      SHAPES.each do |shape, append|
        Parket.write(@out, schema: FIXED, row_group_rows: 70) do |w|
          rows.each_slice(20) do |slice|
            append.call(w, slice)
            GC.start
          end
        end

        assert_equal tagged(rows.map { |row| binary_cells(row) }), tagged(read_rows), shape
      end
    end
  ensure
    GC.auto_compact = previous unless previous.nil?
  end

  # Value errors of these columns with a collection at every allocation.
  def test_value_errors_of_times_uuids_and_fixed_binary_under_gc_stress
    uuid = "550e8400-e29b-41d4-a716-446655440000"
    refused = []
    stressed do
      Parket.write(@out, schema: { t: "time(ms) not null", u: :uuid, f: "fixed_binary(2)" }) do |w|
        [[0, uuid, "ab"], [1, uuid, "ab"], [86_400_000_000_000, nil, nil], [Time.at(0), nil, nil], [nil, nil, nil],
         [1_000_000, uuid.delete("-"), "ab"], [1_000_000, uuid.encode("UTF-16LE"), "ab"], [1_000_000, :uuid, "ab"],
         [1_000_000, uuid, "abc"], [1_000_000, uuid, 7], { t: 2_000_000, "u" => uuid.upcase, f: "\xFF\x00".b },
         { "t" => 3_000_000, u: "x", "f" => nil }].each do |row|
          w.append_rows([row])
        rescue Parket::RowError => error
          refused << [error.row, error.column, error.class, error.message[/: (.*)/, 1]]
        end
      end
    end

    assert_equal [[0, uuid, "ab".b], [2_000_000, uuid, "\xFF\x00".b]], read_rows
    form = 'the 36 characters of a UUID, 32 hexadecimal digits in groups of 8, 4, 4, 4 and 12, as in ' \
           '"550e8400-e29b-41d4-a716-446655440000"'
    assert_equal [
      [1, "t", RangeError, "1 ns is not a whole number of milliseconds: time(ms) keeps multiples of 1000000 nanoseconds"],
      [1, "t", RangeError, "86400000000000 is out of range for time(ms), which holds the nanoseconds since midnight, " \
                           "0 to 86399999999999"],
      [1, "t", TypeError, "expected an Integer, the nanoseconds since midnight, got Time; a Time is an instant, and a " \
                          "time of day is what its clock reads: the nanoseconds since its midnight"],
      [1, "t", TypeError, "nil in a column that is not nullable"],
      [1, "u", RangeError, "a String of 32 bytes that is not #{form}"],
      [1, "u", RangeError, "a String in UTF-16LE that is not ASCII text; a uuid column takes #{form}"],
      [1, "u", TypeError, "expected a String, the 36 characters of a UUID, got Symbol"],
      [1, "f", RangeError, "a String of 3 bytes, and every value of fixed_binary(2) has 2"],
      [1, "f", TypeError, "expected a String, got Integer 7"],
      [2, "u", RangeError, "a String of 1 bytes that is not #{form}"]
    ], refused
  end

  # Parket::Buffer.for and the append of what it made, with a collection
  # at every allocation and the heap compacted in between: buffers of a
  # few bytes, which are in the object of their String and move with it,
  # and of thousands, which are shared with the String they were given
  # in, which is dropped and collected before the append.
  def test_buffer_for_under_gc_stress_with_the_heap_compacted
    values = { few: [1, nil, -3, 4], many: Array.new(3000) { |index| (index % 9).zero? ? nil : index - 1500 } }
    values.each do |size, numbers|
      flags = numbers.map { |number| number&.odd? }
      Parket.write(@out, schema: { n: :int64, d: :date, flag: :boolean, t: "time(us)" }, row_group_rows: 1000) do |w|
        3.times do
          made = stressed do
            validity = [numbers.map { |number| number.nil? ? "0" : "1" }.join].pack("b*")
            [Parket::Buffer.for(:int64, numbers.map(&:to_i).pack("q<*"), validity:),
             Parket::Buffer.for("int32", numbers.map(&:to_i).pack("l<*"), validity: validity.dup),
             Parket::Buffer.for(:uint8, flags.map { |flag| flag ? 1 : 0 }.pack("C*"), validity:),
             Parket::Buffer.for(:int64, numbers.map { |number| number.to_i.abs }.pack("q<*"), validity:)]
          end
          GC.start
          GC.verify_compaction_references(expand_heap: true, toward: :empty) if GC.respond_to?(:compact)
          stressed { w.append_batch(made) }
          stressed { assert_equal numbers, made[0].to_a }
        end
      end

      expected = [numbers, numbers.map { |number| number && (Date.new(1970, 1, 1) + number) }, flags,
                  numbers.map { |number| number && (number.abs * 1000) }].map { |column| column * 3 }

      assert_equal expected, Parket.open(@out) { |f| f.schema.names.map { |name| f.column(name).to_a } }, size
    end
  end

  # --- every kind of destination ---------------------------------------

  # Every shape into every kind of destination, with a collection that
  # compacts the heap at every allocation while the rows are appended
  # and while the file is closed: the names the writer keeps of its
  # columns, the IO it holds and the Strings it hands to it are found
  # where they are.
  def test_every_shape_into_every_destination_under_gc_stress_with_auto_compact
    mixed = Array.new(20) { |index| mixed_row(index) }
    paid = Array.new(20) { |index| paid_row(index) }
    with_tuning(handoff_rows: 6, grid_rows: 3) do
      destinations.each do |kind, (open, bytes)|
        SHAPES.each do |shape, append|
          # The two schemas by turns: half of the shapes with each.
          schema, rows = shape.length.even? ? [MIXED, mixed] : [PAID, paid]
          destination = open.call
          writer = Parket.write(destination, schema:, row_group_rows: 8)
          file = compacting do
            stressed do
              append.call(writer, rows)
              writer.close
            end
          end

          assert_equal [8, 8, 4], file.row_groups.map(&:num_rows), [kind, shape]
          Parket.open(StringIO.new(bytes.call(destination))) do |f|
            assert_equal tagged(rows), tagged(f.each_row(as: :array).to_a), [kind, shape]
          end
        end
      end
    end
  end

  # A writer is opened, and its IO put in binary mode, with a collection
  # at every allocation, for every kind of destination.
  def test_a_writer_opened_under_gc_stress
    rows = Array.new(10) { |index| mixed_row(index) }
    destinations.each do |kind, (open, bytes)|
      destination = open.call
      writer = compacting { stressed { Parket.write(destination, schema: MIXED, metadata: { "k" => "v" }) } }
      writer.append_rows(rows)
      file = compacting { stressed { writer.close } }

      assert_equal({ "k" => "v" }, file.metadata, kind)
      Parket.open(StringIO.new(bytes.call(destination))) do |f|
        assert_equal tagged(rows), tagged(f.each_row(as: :array).to_a), kind
      end
    end
  end

  # The IO of a writer is the writer's to keep alive and in place:
  # nothing else refers to this one, and everything that can be moved is
  # moved between its appends.
  def test_the_io_of_a_writer_is_kept_and_not_moved
    skip "this Ruby cannot compact its heap" unless GC.respond_to?(:compact)

    rows = Array.new(60) { |index| mixed_row(index) }
    chunks = []
    # Opened where nothing of it stays on a stack: all that is left of
    # the IO is what the writer holds.
    # It is called for every row group: for every byte there is.
    writer = Thread.new do
      with_tuning(drain_bytes: 1) { Parket.write(Taker.new(chunks), schema: MIXED, row_group_rows: 10, threads: 0) }
    end.value
    with_tuning(handoff_rows: 5, grid_rows: 5) do
      rows.each_slice(15) do |slice|
        GC.verify_compaction_references(expand_heap: true, toward: :empty)
        GC.start
        stressed { writer.append_rows(slice) }
      end
    end
    GC.verify_compaction_references(expand_heap: true, toward: :empty)
    writer.close

    assert_operator chunks.size, :>=, 6
    Parket.open(StringIO.new(chunks.join)) { |f| assert_equal tagged(rows), tagged(f.each_row(as: :array).to_a) }
  end

  # --- what was given to a writer, afterwards ----------------------------

  # A StringIO copies what it is given, so the writer empties each
  # String it has written to one: megabytes of them would otherwise wait
  # for the collector beside the copy. With the collector off, the only
  # String of the size of the file afterwards is the StringIO's own. That
  # is for the `write` of StringIO itself: one that a subclass has made
  # its own may keep what it is given, and is left with it.
  def test_the_strings_a_string_io_was_given_are_emptied
    rows = Array.new(4000) { |index| [index, "#{"x" * 200}-#{index}"] }
    schema = { id: "int64 not null", s: "string not null" }
    large = ->(except) { ObjectSpace.each_object(String).count { |string| string.bytesize > 100_000 && !string.equal?(except) } }
    kept = []
    keeping = Class.new(StringIO) do
      define_method(:write) do |bytes|
        kept << bytes
        super(bytes)
      end
    end
    GC.start
    GC.disable
    before = large.call(nil)
    io = StringIO.new
    Parket.write(io, schema:, compression: :uncompressed, row_group_rows: 1000, threads: 0) { |w| w.append_rows(rows) }

    assert_operator io.string.bytesize, :>, 800_000
    assert_equal before, large.call(io.string)
    other = keeping.new
    # A call of `write` for every row group, as a longer file is several.
    with_tuning(drain_bytes: 1) do
      Parket.write(other, schema:, compression: :uncompressed, row_group_rows: 1000, threads: 0) { |w| w.append_rows(rows) }
    end

    assert_equal io.string, other.string
    assert_equal io.string, kept.join
    assert_equal 4, kept.count { |bytes| bytes.bytesize > 100_000 }
  ensure
    GC.enable
  end

  # What an IO is given is its own: a String that the writer neither
  # keeps nor writes to again. An IO that holds on to it has the file,
  # and one that empties it has done nothing to the next.
  def test_the_strings_an_io_is_given_are_its_own
    rows = Array.new(600) { |index| mixed_row(index) }
    expected = begin
      Parket.write(@out, schema: MIXED, row_group_rows: 100) { |w| w.append_rows(rows) }
      File.binread(@out)
    end
    kept = []
    copied = +"".b
    greedy = Object.new
    greedy.define_singleton_method(:write) do |bytes|
      kept << bytes
      copied << bytes
      bytes.bytesize
    end
    Parket.write(greedy, schema: MIXED, row_group_rows: 100) do |w|
      rows.each_slice(100) do |slice|
        w.append_rows(slice)
        GC.start
      end
    end

    assert_equal expected, copied
    assert_equal expected, kept.join
    assert_equal kept.size, kept.map(&:object_id).uniq.size
    # One that takes what it is given apart.
    taken = +"".b
    careless = Object.new
    careless.define_singleton_method(:write) do |bytes|
      size = bytes.bytesize
      taken << bytes
      bytes.clear
      size
    end
    Parket.write(careless, schema: MIXED, row_group_rows: 100) { |w| w.append_rows(rows) }

    assert_equal expected, taken
  end

  # --- buffers that are copied with the GVL released ---------------------

  NUMBERS = { id: "int64 not null", n: :int32, x: :float64, flag: :boolean }.freeze

  # Forty thousand rows as the buffers a reader makes of them: Strings
  # long enough to be copied with the GVL released, and the values they
  # hold.
  def packed_numbers
    columns = [Array.new(40_000) { |index| index }, Array.new(40_000) { |index| (index % 7).zero? ? nil : index % 1000 },
               Array.new(40_000) { |index| index * 0.25 }, Array.new(40_000) { |index| (index % 11).zero? ? nil : index.odd? }]
    seed = File.join(@dir, "seed.parquet")
    Parket.write(seed, schema: NUMBERS) { |w| w.append_batch(columns) }
    [Parket.open(seed) { |f| f.schema.names.map { |name| f.column(name).to_buffer } }, columns]
  end

  # An append of buffers that has released the GVL reads their bytes
  # while other threads run, and a collection is what they may run: here
  # one collects and compacts the heap without pause, with objects made
  # and dropped in between, while the append copies. The append is
  # entered under GC.stress, where a collection comes at every
  # allocation it makes itself before it lets go.
  def test_buffers_are_copied_while_another_thread_collects_and_compacts
    packed, columns = packed_numbers
    [0, 2].each do |threads|
      with_tuning(unheld_bytes: 0, handoff_rows: 2048, small_bytes: 0, sink_delay: 2) do
        stop = false
        collector = Thread.new do
          until stop
            Array.new(500) { |index| "filler-#{index}" * 20 }
            GC.start
            GC.compact if GC.respond_to?(:compact)
          end
        end
        begin
          compacting do
            Parket.write(@out, schema: NUMBERS, threads:, row_group_rows: 4096) do |w|
              stressed { w.append_batch(packed) }
              # The buffers are let go of in the middle of the next: the
              # append is all that keeps their Strings.
              table = packed.dup
              dropper = Thread.new do
                Thread.pass until w.num_rows > 44_000
                table.clear
              end
              stressed { w.append_batch(table) }
              dropper.join
            end
          end
        ensure
          stop = true
          collector.join
        end
      end

      written = Parket.open(@out) { |f| f.schema.names.map { |name| f.column(name).to_a } }

      assert_equal(columns.map { |values| values + values }, written)
    end
  end

  # The same for the buffers Parket::Buffer.for makes: their bytes are
  # those of Strings the test gave it, which it drops, and which the
  # collector has every chance to take or to move while the append
  # copies.
  def test_the_buffers_of_buffer_for_are_copied_while_another_thread_collects_and_compacts
    columns = [Array.new(40_000) { |index| index }, Array.new(40_000) { |index| (index % 7).zero? ? nil : index % 1000 },
               Array.new(40_000) { |index| index * 0.25 }, Array.new(40_000) { |index| (index % 11).zero? ? nil : index.odd? }]
    make = lambda do
      formats = %w[q<* l<* E* C*]
      columns.zip(%i[int64 int32 float64 uint8], formats).map do |values, type, format|
        numbers = values.map { |value| { nil => 0, true => 1, false => 0 }.fetch(value, value) }
        validity = [values.map { |value| value.nil? ? "0" : "1" }.join].pack("b*")
        # Strings of this call alone: the buffer is all that keeps their
        # bytes once it returns.
        Parket::Buffer.for(type, numbers.pack(format), validity: values.include?(nil) ? validity : nil)
      end
    end
    [0, 2].each do |threads|
      with_tuning(unheld_bytes: 0, handoff_rows: 2048, small_bytes: 0, sink_delay: 2) do
        stop = false
        collector = Thread.new do
          until stop
            Array.new(500) { |index| "filler-#{index}" * 20 }
            GC.start
            GC.compact if GC.respond_to?(:compact)
          end
        end
        begin
          compacting do
            Parket.write(@out, schema: NUMBERS, threads:, row_group_rows: 4096) do |w|
              packed = make.call
              stressed { w.append_batch(packed) }
              table = make.call
              dropper = Thread.new do
                Thread.pass until w.num_rows > 44_000
                table.clear
              end
              stressed { w.append_batch(table) }
              dropper.join
            end
          end
        ensure
          stop = true
          collector.join
        end
      end

      written = Parket.open(@out) { |f| f.schema.names.map { |name| f.column(name).to_a } }

      assert_equal(columns.map { |values| values + values }, written)
    end
  end
end
