# frozen_string_literal: true

require "test_helper"
require "stringio"

# Reader#column and Parket::Column: name, field and to_a. The expected
# values are the literals and closed forms of test/fixtures/gen/README.md.
class ColumnTest < Minitest::Test
  # primitives.parquet: 8 rows in one row group, a null in row 2 of every
  # OPTIONAL column. Its f16 and fsb4 columns belong to types_misc_test.
  PRIMITIVES = {
    "bool" => [true, false, nil, true, false, false, true, nil],
    "i8" => [-128, 127, nil, 0, -1, 1, 42, -42],
    "i16" => [-32_768, 32_767, nil, 0, -1, 1, 1000, -1000],
    "i32" => [-2_147_483_648, 2_147_483_647, nil, 0, -1, 1, 100_000, -100_000],
    "i64" => [-9_223_372_036_854_775_808, 9_223_372_036_854_775_807, nil, 0, 4_611_686_018_427_387_903,
              4_611_686_018_427_387_904, -4_611_686_018_427_387_904, -4_611_686_018_427_387_905],
    "u8" => [0, 255, nil, 1, 127, 128, 200, 7],
    "u16" => [0, 65_535, nil, 1, 32_767, 32_768, 50_000, 7],
    "u32" => [0, 4_294_967_295, nil, 1, 2_147_483_647, 2_147_483_648, 3_000_000_000, 7],
    "u64" => [0, 18_446_744_073_709_551_615, nil, 1, 4_611_686_018_427_387_903, 4_611_686_018_427_387_904,
              9_223_372_036_854_775_808, 7],
    "f32" => [0.10000000149011612, 3.4028234663852886e+38, nil, Float::NAN, -0.0, Float::INFINITY,
              -Float::INFINITY, 1.401298464324817e-45],
    "f64" => [0.1, 1.7976931348623157e+308, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY,
              5.0e-324],
    "str" => ["", "héllo 🦀", nil, "a\u0000b", "日本語", "plain ascii", "  padded  ", "line\nbreak"],
    "bin" => ["".b, "\xFF\x00\xFE".b, nil, "x".b, "\xC3(".b, "\x00\x01\x02\x03".b, "plain ascii".b,
              "\xE6\x97\xA5".b],
    "req_i32" => [1, -2, 3, -4, 5, -6, 7, -8],
    "req_str" => %w[a b c d e f g h]
  }.freeze

  def primitives(&)
    Parket.open(fixture("gen", "primitives.parquet"), &)
  end

  # rg8.parquet: 1000 rows in eight row groups of 125, every column a
  # closed form of the row index.
  RG8 = {
    "id" => ->(row) { row },
    "n" => ->(row) { row % 7 == 3 ? nil : (row * 3) - 1000 },
    "x" => ->(row) { row % 11 == 5 ? nil : row * 0.25 },
    "s" => ->(row) { row % 5 == 4 ? nil : "row-#{row}" },
    "g" => ->(row) { "g#{row / 125}" },
    "d" => ->(row) { (row % 13).zero? ? nil : Date.new(1970, 1, 1) + row },
    "sparse" => ->(row) { (row / 125).odd? ? row : nil },
    "flag" => ->(row) { row.even? }
  }.freeze

  def rg8(&)
    Parket.open(fixture("gen", "rg8.parquet"), &)
  end

  # NaN is not equal to itself, so Arrays that hold one are compared by
  # what they print.
  def assert_same_values(expected, actual, message = nil)
    assert_equal expected.inspect, actual.inspect, message
    assert_equal expected.map(&:class), actual.map(&:class), message
  end

  # --- the handle ------------------------------------------------------

  def test_column_returns_a_column
    rg8 do |f|
      column = f.column("id")

      assert_instance_of Parket::Column, column
      assert_predicate column, :frozen?
      assert_equal "#<Parket::Column id: int64>", column.inspect
      assert_equal "#<Parket::Column d: date>", f.column("d").inspect
    end
  end

  def test_name_is_the_name_of_the_schema
    rg8 do |f|
      column = f.column("sparse")

      assert_equal "sparse", column.name
      assert_predicate column.name, :frozen?
      assert_equal Encoding::UTF_8, column.name.encoding
      assert_same f.schema["sparse"].name, column.name
      assert_same f.column_names[6], column.name
    end
  end

  def test_field_is_the_field_of_the_schema
    rg8 do |f|
      field = f.column("x").field

      assert_same f.schema["x"], field
      assert_equal :float64, field.type
      assert field.nullable
      assert_equal :int64, f.column("id").field.type
      refute f.column("id").field.nullable
      assert_equal :date, f.column("d").field.type
    end
  end

  def test_the_name_may_be_a_symbol
    rg8 do |f|
      column = f.column(:g)

      assert_equal "g", column.name
      assert_same f.schema["g"], column.field
      assert_equal %w[g0 g1], column.to_a.values_at(124, 125)
    end
  end

  def test_a_name_with_spaces_dots_or_non_ascii_text
    Parket.open(fixture("gen", "names.parquet")) do |f|
      f.column_names.each do |name|
        column = f.column(name)

        assert_same name, column.name
        assert_equal f.each_row(as: :array, columns: [name]).to_a.flatten(1), column.to_a, name
      end
    end
  end

  def test_there_is_no_public_constructor
    assert_raises(NoMethodError) { Parket::Column.new(nil, nil, nil, 0, nil) }
  end

  # --- to_a ------------------------------------------------------------

  def test_to_a_of_every_primitive_type
    primitives do |f|
      PRIMITIVES.each do |name, values|
        assert_same_values values, f.column(name).to_a, name
      end
    end
  end

  def test_to_a_is_the_each_row_values
    primitives do |f|
      PRIMITIVES.each_key do |name|
        rows = f.each_row(columns: [name]).map { |row| row[name] }

        assert_same_values rows, f.column(name).to_a, name
      end
    end
  end

  def test_to_a_across_row_groups_matches_the_closed_form
    rg8 do |f|
      RG8.each do |name, value|
        assert_equal (0...1000).map(&value), f.column(name).to_a, name
      end
      assert_equal [0, 1, 2], f.column("id").to_a.first(3)
      assert_equal ["row-0", "row-1", "row-2", "row-3", nil], f.column("s").to_a.first(5)
      assert_equal [nil, Date.new(1970, 1, 2), Date.new(1970, 1, 3), Date.new(1972, 9, 26)],
                   f.column("d").to_a.values_at(0, 1, 2, 999)
      assert_equal [NilClass, Date], f.column("d").to_a.first(2).map(&:class)
      assert_equal [143, 91, 200, 77, 500], %w[n x s d sparse].map { |name| f.column(name).to_a.count(&:nil?) }
    end
  end

  def test_to_a_across_row_groups_is_the_each_row_values
    rg8 do |f|
      RG8.each_key do |name|
        assert_equal f.each_row(as: :array, columns: [name]).to_a.flatten(1), f.column(name).to_a, name
      end
    end
  end

  # dict.parquet: 600 rows in three row groups of 200; code is
  # "code-<i % 50>" from a dictionary, plain is "p<i>" without one.
  def test_to_a_of_strings_in_every_page_encoding
    Parket.open(fixture("gen", "dict.parquet")) do |f|
      assert_equal (0...600).map { |i| format("code-%02d", i % 50) }, f.column("code").to_a
      assert_equal (0...600).map { |i| format("value-%04d", i) }, f.column("fallback").to_a
      assert_equal (0...600).map { |i| "p#{i}" }, f.column("plain").to_a
      assert_equal 60, f.column("cat").to_a.count(&:nil?)
    end
  end

  # repack_no_page_index.parquet: ids 0...5000 in five row groups of 1000,
  # so every decoded batch is longer than the chunk it is converted in.
  def test_to_a_of_row_groups_longer_than_a_conversion_chunk
    Parket.open(fixture("parquet-ruby", "repack_no_page_index.parquet")) do |f|
      assert_equal (0...5000).to_a, f.column("id").to_a
      assert_equal (990...2290).to_a, f.column("id", offset: 990, limit: 1300).to_a
      assert_equal [*4000...5000, *1000...1257], f.column("id", row_groups: [4, 1], limit: 1257).to_a
    end
  end

  # repack_mixed_codecs.parquet: 500 rows in one row group; a is the row
  # index and b is "xxxxxxxx" in every row.
  def test_to_a_of_strings_longer_than_a_conversion_chunk
    Parket.open(fixture("parquet-ruby", "repack_mixed_codecs.parquet")) do |f|
      assert_equal ["xxxxxxxx"] * 500, f.column("b").to_a
      assert_equal (0...500).to_a, f.column("a").to_a
      assert_equal ["xxxxxxxx"] * 257, f.column("b", offset: 243).to_a
    end
  end

  def test_to_a_returns_a_fresh_unfrozen_array_every_time
    rg8 do |f|
      column = f.column("id", limit: 3)
      first = column.to_a
      first << :mine

      refute_predicate first, :frozen?
      assert_equal [0, 1, 2], column.to_a
      refute_same column.to_a, column.to_a
    end
  end

  def test_string_values_are_frozen
    primitives do |f|
      strings = f.column("str").to_a.compact
      binaries = f.column("bin").to_a.compact

      assert_equal 7, strings.size
      assert(strings.all?(&:frozen?))
      assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
      assert(binaries.all?(&:frozen?))
      assert_equal [Encoding::BINARY], binaries.map(&:encoding).uniq
    end
  end

  def test_to_a_of_a_file_without_rows
    Parket.open(fixture("gen", "empty.parquet")) do |f|
      assert_empty f.column("id").to_a
      assert_empty f.column("s").to_a
      assert_instance_of Array, f.column("s").to_a
    end
  end

  # wide1000.parquet: two rows of 1000 int32 columns, c<k> holding
  # [10 * k, 10 * k + 1].
  def test_to_a_of_one_column_out_of_a_thousand
    Parket.open(fixture("gen", "wide1000.parquet")) do |f|
      assert_equal [0, 1], f.column("c0").to_a
      assert_equal [5000, 5001], f.column("c500").to_a
      assert_equal [9990, 9991], f.column(:c999).to_a
    end
  end

  # dup_names.parquet: columns a (int32), b, a (int32), a (string).
  def test_a_repeated_name_stands_for_its_first_column
    Parket.open(fixture("gen", "dup_names.parquet")) do |f|
      assert_equal [1, 2, 3], f.column("a").to_a
      assert_equal %w[x y z], f.column("b").to_a
      assert_same f.schema.fields[0], f.column("a").field
    end
  end

  def test_every_kind_of_source_reads_the_same
    path = fixture("gen", "rg8.parquet")
    expected = (0...1000).map(&RG8["s"])

    File.open(path, "rb") do |file|
      assert_equal expected, Parket.open(file) { |f| f.column("s").to_a }
    end
    assert_equal expected, Parket.open(StringIO.new(File.binread(path))) { |f| f.column("s").to_a }
    [0, 1, 4].each do |threads|
      assert_equal expected, Parket.open(path, threads:) { |f| f.column("s").to_a }, "threads: #{threads}"
    end
  end

  def test_to_a_inside_a_running_scan
    rg8 do |f|
      column = f.column("g", row_groups: [7, 0], limit: 126)
      seen = []
      f.each_batch(size: 100, columns: ["id"], row_groups: 3) do |cols|
        seen << [cols["id"].first, column.to_a.tally]
      end

      assert_equal [[375, { "g7" => 125, "g0" => 1 }], [475, { "g7" => 125, "g0" => 1 }]], seen
    end
  end

  # --- rows ------------------------------------------------------------

  def test_one_row_group
    rg8 do |f|
      assert_equal (375...500).to_a, f.column("id", row_groups: 3).to_a
      assert_equal (375...500).map(&RG8["s"]), f.column("s", row_groups: 3).to_a
      assert_equal [nil] * 125, f.column("sparse", row_groups: 4).to_a
    end
  end

  def test_row_groups_in_the_given_order
    rg8 do |f|
      assert_equal [*625...750, *0...125, *250...375], f.column("id", row_groups: [5, 0, 2]).to_a
      assert_equal (250...625).to_a, f.column("id", row_groups: 2..4).to_a
      assert_equal (750...1000).to_a, f.column("id", row_groups: (6..)).to_a
      assert_empty f.column("id", row_groups: []).to_a
    end
  end

  def test_offset_and_limit
    rg8 do |f|
      assert_equal (120...130).to_a, f.column("id", offset: 120, limit: 10).to_a
      assert_equal (120...130).map(&RG8["n"]), f.column("n", offset: 120, limit: 10).to_a
      assert_equal ["row-123", nil, "row-125", "row-126"], f.column("s", offset: 123, limit: 4).to_a
      assert_equal [997, 998, 999], f.column("id", offset: 997).to_a
      assert_equal [0, 1], f.column("id", limit: 2).to_a
      assert_empty f.column("id", limit: 0).to_a
      assert_empty f.column("id", offset: 1000).to_a
      assert_empty f.column("id", offset: 10**30).to_a
      assert_equal 1000, f.column("id", limit: 10**30).to_a.size
    end
  end

  def test_offset_and_limit_count_rows_after_the_row_group_selection
    rg8 do |f|
      assert_equal [*850...875, *125...150], f.column("id", row_groups: [6, 1], offset: 100, limit: 50).to_a
      assert_equal %w[g6 g1 g1], f.column("g", row_groups: [6, 1], offset: 124, limit: 3).to_a
    end
  end

  def test_every_selection_is_the_each_row_values
    selections = [
      { row_groups: [7, 2] }, { row_groups: 1..5, offset: 77 }, { offset: 124, limit: 252 }, { limit: 0 },
      { row_groups: [], limit: 5 }, { row_groups: [4, 3], offset: 1, limit: 248 }, { offset: 999 }
    ]

    rg8 do |f|
      selections.each do |selection|
        RG8.each_key do |name|
          assert_equal f.each_row(as: :array, columns: [name], **selection).to_a.flatten(1),
                       f.column(name, **selection).to_a, "#{name} #{selection.inspect}"
        end
      end
    end
  end

  # v2_zstd.parquet: 23 rows in one row group, five rows to a data page;
  # s is nil when i % 3 == 0, else "s<i>".
  def test_offset_and_limit_inside_and_across_pages
    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      assert_equal ["s7", "s8", nil, "s10", "s11", nil, "s13"], f.column("s", offset: 7, limit: 7).to_a
      assert_equal [19, 20, 21, 22], f.column("id", offset: 19).to_a
      assert_equal [false, true, nil, true], f.column("flag", offset: 11, limit: 4).to_a
    end
  end

  # A column reads its own chunks only, and only in the selected row
  # groups. The flipped bytes are inside "s" of row group 0.
  def test_only_the_selected_column_and_row_groups_are_read
    bytes = File.binread(fixture("gen", "rg8.parquet"))
    40.times { |i| bytes.setbyte(2000 + i, bytes.getbyte(2000 + i) ^ 0xFF) }

    Parket.open(StringIO.new(bytes)) do |f|
      assert_match(/\Asnappy: corrupt input/, assert_raises(Parket::FormatError) { f.column("s").to_a }.message)
      assert_equal (0...1000).to_a, f.column("id").to_a
      assert_equal (125...1000).map(&RG8["s"]), f.column("s", row_groups: (1..)).to_a
      assert_equal (125...135).map(&RG8["s"]), f.column("s", offset: 125, limit: 10).to_a
    end
  end

  # --- arguments -------------------------------------------------------

  def test_unknown_name_raises_column_not_found
    rg8 do |f|
      error = assert_raises(Parket::ColumnNotFoundError) { f.column("nope") }

      assert_equal 'column "nope" not found; available columns: "id", "n", "x", "s", "g", "d", "sparse", "flag"',
                   error.message
      assert_kind_of Parket::Error, error
      assert_raises(Parket::ColumnNotFoundError) { f.column(:ID) }
      assert_raises(Parket::ColumnNotFoundError) { f.column("") }
    end
  end

  def test_a_name_of_another_type_is_a_type_error
    rg8 do |f|
      assert_equal "a column name must be a String or Symbol, got Integer",
                   assert_raises(TypeError) { f.column(0) }.message
      assert_equal "a column name must be a String or Symbol, got NilClass",
                   assert_raises(TypeError) { f.column(nil) }.message
      assert_equal "a column name must be a String or Symbol, got Array",
                   assert_raises(TypeError) { f.column(["id"]) }.message
      assert_raises(ArgumentError) { f.column }
      assert_raises(ArgumentError) { f.column("id", "n") }
      assert_raises(ArgumentError) { f.column("id", columns: ["n"]) }
    end
  end

  # The selection is checked when the column is made, not when it is read.
  def test_the_selection_is_checked_by_column
    rg8 do |f|
      assert_equal "row group 8 is out of range for a file with 8 row groups",
                   assert_raises(IndexError) { f.column("id", row_groups: 8) }.message
      assert_equal "row group -1 is out of range for a file with 8 row groups",
                   assert_raises(IndexError) { f.column("id", row_groups: [0, -1]) }.message
      assert_equal "row group 2 is selected more than once",
                   assert_raises(ArgumentError) { f.column("id", row_groups: [2, 2]) }.message
      assert_equal "row_groups must be an Integer, an Array, a Range or nil, got String",
                   assert_raises(TypeError) { f.column("id", row_groups: "0") }.message
      assert_equal "offset must be a non-negative Integer, got -1",
                   assert_raises(ArgumentError) { f.column("id", offset: -1) }.message
      assert_equal "limit must be a non-negative Integer or nil, got 1.5",
                   assert_raises(ArgumentError) { f.column("id", limit: 1.5) }.message
    end
  end

  def test_the_selection_is_taken_when_the_column_is_made
    rg8 do |f|
      row_groups = [2]
      column = f.column("id", row_groups:)
      row_groups << 3

      assert_equal (250...375).to_a, column.to_a
    end
  end

  # misc.parquet: an interval column, which parket cannot read, beside an
  # int32 id of 1, 2, 3.
  def test_a_column_of_an_unsupported_type_fails_when_it_is_read
    Parket.open(fixture("gen", "misc.parquet")) do |f|
      column = f.column("interval")

      assert_equal "interval", column.name
      assert_equal :interval, column.field.type
      error = assert_raises(Parket::UnsupportedError) { column.to_a }
      assert_equal 'column "interval" has the Arrow type Interval(DayTime), which parket cannot read; ' \
                   "use columns: to read the other columns", error.message
      assert_equal [1, 2, 3], f.column("id").to_a
    end
  end

  # The extension resolves the name again; it must not trust the wrapper.
  def test_the_native_entry_point_validates_what_it_is_given
    rg8 do |f|
      assert_raises(Parket::ColumnNotFoundError) { f.__send__(:_column_to_a, "nope", nil, 0, nil) }
      error = assert_raises(IndexError) { f.__send__(:_column_to_a, "id", [8], 0, nil) }
      assert_equal "row group 8 is out of range for a file with 8 row groups", error.message
      assert_raises(ArgumentError) { f.__send__(:_column_to_a, "id", [0, 0], 0, nil) }
      assert_empty f.__send__(:_column_to_a, "id", nil, 2**62, 2**62)
      assert_raises(NoMethodError) { f._column_to_a("id", nil, 0, nil) }
    end
  end

  # --- close -----------------------------------------------------------

  def test_column_of_a_closed_reader_raises
    reader = rg8
    reader.close

    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { reader.column("id") }.message
  end

  def test_a_column_that_outlives_its_reader_raises_when_it_is_read
    column = rg8 { |f| f.column("id") }

    assert_equal "id", column.name
    assert_equal :int64, column.field.type
    assert_equal "reader is closed", assert_raises(Parket::ClosedError) { column.to_a }.message
  end

  # --- the garbage collector -------------------------------------------

  # Under GC.stress every allocation runs a full collection, so a value the
  # extension holds without the GC knowing is freed at once.
  def test_to_a_under_gc_stress
    values = primitives do |f|
      columns = PRIMITIVES.keys.map { |name| f.column(name) }
      GC.stress = true
      begin
        columns.map(&:to_a)
      ensure
        GC.stress = false
      end
    end

    PRIMITIVES.each_value.with_index do |expected, index|
      assert_same_values expected, values[index], PRIMITIVES.keys[index]
    end
  end

  def test_to_a_of_many_strings_under_gc_stress
    values = rg8 do |f|
      column = f.column("s", row_groups: [7, 0], offset: 100, limit: 300)
      GC.stress = true
      begin
        column.to_a
      ensure
        GC.stress = false
      end
    end

    assert_equal [*975...1000, *0...125].map(&RG8["s"]), values
  end

  def test_values_survive_compaction
    values = rg8 { |f| f.column("s").to_a }
    GC.compact
    GC.start

    assert_equal (0...1000).map(&RG8["s"]), values
  end

  def test_the_scan_of_a_finished_to_a_is_reclaimed
    cursor = Parket.const_get(:Cursor)
    count_cursors = lambda do
      3.times { GC.start }
      ObjectSpace.each_object(cursor).count
    end

    rg8 do |f|
      before = count_cursors.call
      read_many_columns(f, 200)

      assert_operator count_cursors.call - before, :<, 20
    end
  end

  # In a method of its own so that nothing stays in a local of the test's
  # frame.
  def read_many_columns(reader, count)
    count.times { reader.column("id", limit: 10).to_a }
    nil
  end

  # ARGV: rg8.parquet. Its column of dates is read fifty times, and the
  # Array of each read is dropped. `Date.jd`, which the conversion calls
  # for every date, runs the collector at the fifth date of every read
  # and counts the Arrays that hold a whole column: the one being filled
  # has four cells then, so each one counted is the Array of an earlier
  # read. In a process of its own, for a stack that nothing else has
  # written to.
  KEPT = <<~'RUBY'
    require "parket"

    $dates = 0
    $kept = 0
    Date.singleton_class.prepend(Module.new do
      def jd(*)
        $dates += 1
        if $dates == 5
          GC.start
          $kept += ObjectSpace.each_object(Array).count { |array| array.size == 1000 }
        end
        super
      end
    end)
    reader = Parket.open(ARGV[0], threads: 0)
    column = reader.column("d")
    read = -> { column.to_a }
    50.times do
      $dates = 0
      read.call
    end
    puts "#{$kept} Arrays of an earlier read"
  RUBY

  # What a method written in Rust returns is left where it was returned
  # through, and the collector reads the machine stack for what to keep.
  # A method that returned through a slot in a frame of its caller left
  # the Array there for the whole of the next read: on x86_64 Linux the
  # Array of every read was alive during the next one, 49 of 49, and the
  # collector went through all of it each time it ran. A result that is
  # returned in registers leaves nothing behind. Not none at all: the
  # collector may take any word on the stack for a reference.
  def test_the_array_of_a_read_is_not_kept_through_the_next_read
    output, status = run_ruby(KEPT, fixture("gen", "rg8.parquet"))

    assert_predicate status, :success?, output
    assert_operator Integer(output[/\A(\d+) Arrays of an earlier read\n\z/, 1]), :<, 10, output
  end
end
