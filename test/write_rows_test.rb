# frozen_string_literal: true

require "test_helper"
require "fileutils"
require "tmpdir"

# Rows and columns the writer refuses: a row of the wrong shape, a value
# its column does not take. Each is one of Ruby's own exceptions that is
# also a Parket::RowError, says which row and which column, and leaves
# the writer with the rows before that row and ready for more.
class WriteRowsTest < Minitest::Test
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

  def read_rows
    Parket.open(@out) { |f| f.each_row(as: :array).to_a }
  end

  # The error of appending +row+ to a writer of one column of +type+, by
  # `<<`, and the same checked for a bulk append and for a batch.
  def refused(type, value, error_class)
    schema = { "c" => type }
    errors = []
    Parket.write(@out, schema:) do |w|
      errors << assert_raises(error_class) { w << [value] }
      errors << assert_raises(error_class) { w.append_rows([[value]]) }
      errors << assert_raises(error_class) { w.append_batch([[value]]) }
      errors << assert_raises(error_class) { w.append_batch({ "c" => [value] }) }

      assert_equal 0, w.num_rows
    end
    errors.each do |error|
      assert_kind_of Parket::RowError, error
      assert_instance_of error_class, error
      assert_equal [0, "c"], [error.row, error.column]
      assert_equal errors[0].message, error.message
    end
    assert_empty read_rows
    errors[0].message
  end

  # --- rows of the wrong shape -----------------------------------------

  def test_a_row_has_one_value_per_column
    Parket.write(@out, schema: { a: :int32, b: :string, c: :float64 }) do |w|
      w << [1, "x", 1.0]
      [[[], 0], [[1], 1], [[1, "x"], 2], [[1, "x", 1.0, nil], 4], [[1, "x", 1.0, 2, 3, 4, 5], 7]].each do |row, size|
        error = assert_raises(ArgumentError) { w << row }

        assert_equal "row 1: #{size} values for 3 columns", error.message
        assert_kind_of Parket::RowError, error
        assert_equal [1, nil], [error.row, error.column]
      end

      assert_equal 1, w.num_rows
    end
    assert_equal [[1, "x", 1.0]], read_rows
  end

  def test_a_row_is_an_array
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      [
        [nil, "nil"], [5, "Integer 5"], ["ab", "String"], [:ab, "Symbol"], [1.5, "Float 1.5"], [(1..2), "Range"],
        [Struct.new(:a, :b).new(1, "x"), /\A#<Class:0x\h+>\z/], [[1, "x"].each, "Enumerator"],
        [Object.new, "Object"], [BasicObject.new, "BasicObject"]
      ].each do |row, got|
        error = assert_raises(TypeError) { w << row }

        assert_match(/\Arow 0: expected an Array of 2 values, got (.*)\z/, error.message)
        assert_operator got, :===, error.message[/got (.*)\z/, 1]
        assert_equal [0, nil], [error.row, error.column]
        assert_kind_of Parket::RowError, error
      end
      w << [1, "x"]
    end
    assert_equal [[1, "x"]], read_rows
  end

  # A Hash is a row the writer does not take, and says so of itself.
  def test_a_hash_row_is_refused
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      [{ a: 1, b: "x" }, { "a" => 1, "b" => "x" }, {}].each do |row|
        error = assert_raises(TypeError) { w << row }

        assert_equal "row 0: expected an Array of 2 values, got a Hash; " \
                     "this writer takes a row as an Array of its values in the order of the schema", error.message
        assert_equal [0, nil], [error.row, error.column]
      end
      error = assert_raises(TypeError) { w.append_rows([[1, "x"], { a: 2, b: "y" }]) }

      assert_equal 1, error.row
      assert_equal 1, w.num_rows
    end
    assert_equal [[1, "x"]], read_rows
  end

  # No method of a row is called to make an Array of it.
  def test_a_row_is_not_converted
    calls = []
    row = Object.new
    %i[to_a to_ary to_h each].each { |name| row.define_singleton_method(name) { calls << name and [1, "x"] } }
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      assert_raises(TypeError) { w << row }
      assert_raises(TypeError) { w.append_rows([row]) }
      assert_raises(TypeError) { w.append_rows(row) }
    end

    assert_empty calls
  end

  def test_rows_of_array_subclasses_and_frozen_rows
    subclass = Class.new(Array)
    rows = [subclass.new([1, "a"]), [2, "b"].freeze, subclass.new([3, "c"]).freeze]
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      rows.each { |row| w << row }
      w.append_rows(subclass.new(rows).freeze)
    end

    assert_equal [[1, "a"], [2, "b"], [3, "c"]] * 2, read_rows
  end

  def test_append_rows_takes_an_array_of_rows
    Parket.write(@out, schema: { a: :int32 }) do |w|
      { nil => "nil", 5 => "Integer", { a: 1 } => "Hash", [[1]].each => "Enumerator", "x" => "String" }
        .each do |rows, got|
        error = assert_raises(TypeError) { w.append_rows(rows) }

        assert_equal "append_rows takes an Array of rows, got #{got}", error.message
        refute_kind_of Parket::RowError, error
      end
      assert_raises(ArgumentError) { w.append_rows }
      assert_raises(ArgumentError) { w.append_rows([[1]], [[2]]) }
    end
  end

  def test_the_appends_return_the_writer
    Parket.write(@out, schema: { a: :int32 }) do |w|
      assert_same w, w << [1]
      assert_same w, w.append_rows([[2]])
      assert_same w, w.append_batch([[3]])
      assert_same w, w.append_batch({ "a" => [4] })
      w << [5] << [6]
    end

    assert_equal [[1], [2], [3], [4], [5], [6]], read_rows
  end

  # --- values a column does not take -----------------------------------

  def test_nil_in_a_column_that_is_not_nullable
    %w[boolean int8 int32 int64 uint64 float32 float64 string binary].each do |type|
      assert_equal %(row 0, column "c" (#{type} not null): nil in a column that is not nullable),
                   refused("#{type} not null", nil, TypeError)
    end
  end

  # true and false and nothing else: neither a number nor a word for one.
  def test_what_a_boolean_column_refuses
    { 0 => "Integer 0", 1 => "Integer 1", "true" => "String", "false" => "String", :true => "Symbol",
      1.0 => "Float 1.0", [] => "Array", Object.new => "Object" }.each do |value, got|
      assert_equal %(row 0, column "c" (boolean): expected true or false, got #{got}),
                   refused("boolean", value, TypeError)
    end
  end

  def test_what_an_integer_column_refuses
    %w[int8 int16 int32 int64 uint8 uint16 uint32 uint64].each do |type|
      { 3.0 => "Float 3.0", 1.5 => "Float 1.5", "12" => "String", :a => "Symbol", true => "true", false => "false",
        BigDecimal("3") => "BigDecimal", Rational(3, 1) => "Rational", Complex(3, 0) => "Complex", [3] => "Array",
        Float::NAN => "Float NaN", Float::INFINITY => "Float Infinity", Time.at(0) => "Time" }.each do |value, got|
        assert_equal %(row 0, column "c" (#{type}): expected an Integer, got #{got}), refused(type, value, TypeError)
      end
    end
  end

  # One below and one above what each type holds, and far beyond.
  def test_integers_out_of_range
    {
      "int8" => [-129, 128], "int16" => [-32_769, 32_768], "int32" => [-2_147_483_649, 2_147_483_648],
      "int64" => [-9_223_372_036_854_775_809, 9_223_372_036_854_775_808], "uint8" => [-1, 256],
      "uint16" => [-1, 65_536], "uint32" => [-1, 4_294_967_296], "uint64" => [-1, 18_446_744_073_709_551_616]
    }.each do |type, (below, above)|
      [below, above, -(2**64), 2**64, -(2**200), 2**200].each do |value|
        assert_equal %(row 0, column "c" (#{type}): #{quoted(value)} is out of range for #{type}),
                     refused(type, value, RangeError)
      end
    end
  end

  # A number as a message has it: whole, or its first 40 characters and
  # how many digits there are.
  def quoted(number)
    text = number.to_s
    text.size <= 40 ? text : "#{text[0, 40]}… (#{text.delete("-").size} digits)"
  end

  def test_a_long_number_makes_a_short_message
    long = 10**3000
    assert_equal %(row 0, column "c" (int64): 1#{"0" * 39}… (3001 digits) is out of range for int64),
                 refused("int64", long, RangeError)
    assert_equal %(row 0, column "c" (int64): -1#{"0" * 38}… (3001 digits) is out of range for int64),
                 refused("int64", -long, RangeError)
    assert_equal %(row 0, column "c" (string): expected a String or a Symbol, got Integer 1#{"0" * 39}… ) +
                 "(3001 digits)", refused("string", long, TypeError)
  end

  # Ruby takes seconds to print an Integer of a million digits. The
  # message says about how long it is, and takes no time.
  def test_a_number_of_a_million_digits_is_not_printed
    huge = (10**1_000_000) + 7
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    assert_equal 'row 0, column "c" (uint64): an Integer of about 1000001 digits is out of range for uint64',
                 refused("uint64", -huge, RangeError)
    assert_equal 'row 0, column "c" (float64): an Integer of about 1000001 digits cannot be stored exactly: ' \
                 "float64 holds every Integer up to 2**53", refused("float64", huge, RangeError)
    assert_equal 'row 0, column "c" (boolean): expected true or false, got Integer of about 1000001 digits',
                 refused("boolean", huge, TypeError)
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 1
  end

  def test_what_a_float_column_refuses
    %w[float32 float64].each do |type|
      { "1.5" => "String", :a => "Symbol", true => "true", BigDecimal("1.5") => "BigDecimal",
        Rational(3, 2) => "Rational", Complex(1.5, 0) => "Complex", [1.5] => "Array" }.each do |value, got|
        assert_equal %(row 0, column "c" (#{type}): expected a Float or an Integer, got #{got}),
                     refused(type, value, TypeError)
      end
    end
  end

  # An Integer past the last one that every float of the type holds.
  def test_integers_a_float_column_cannot_hold_exactly
    { "float32" => [24, 16_777_217], "float64" => [53, 9_007_199_254_740_993] }.each do |type, (bits, first)|
      [first, -first, 2**62, -(2**63), 2**64, 10**40].each do |value|
        assert_equal %(row 0, column "c" (#{type}): #{quoted(value)} cannot be stored exactly: ) +
                     "#{type} holds every Integer up to 2**#{bits}", refused(type, value, RangeError)
      end
    end
  end

  def test_a_float_too_large_for_a_float32
    { 3.5e38 => "3.5e38", -1.0e300 => "-1e300", Float::MAX => "1.7976931348623157e308" }.each do |value, text|
      assert_equal %(row 0, column "c" (float32): #{text} is out of range for float32),
                   refused("float32", value, RangeError)
    end
  end

  def test_what_a_string_column_refuses
    { 5 => "Integer 5", 1.5 => "Float 1.5", true => "true", ["a"] => "Array", { a: 1 } => "Hash",
      Time.at(0) => "Time", Object.new => "Object" }.each do |value, got|
      assert_equal %(row 0, column "c" (string): expected a String or a Symbol, got #{got}),
                   refused("string", value, TypeError)
    end
  end

  # Text is UTF-8, or ASCII in an encoding ASCII is part of. Anything
  # else is refused and never transcoded, also where every byte is below
  # 128: in UTF-16 that is a zero byte per letter.
  def test_strings_that_are_not_utf8_text
    prefix = 'row 0, column "c" (string): '
    encode = "; a string column takes UTF-8 text: call encode(\"UTF-8\")"
    {
      "\xFF" => "a String that is not valid UTF-8",
      "ab\xC3" => "a String that is not valid UTF-8",
      "é".b => "a String in ASCII-8BIT with bytes that are not ASCII; a string column takes UTF-8 text: " \
               'call force_encoding("UTF-8") if that is what the bytes are',
      "é".encode("ISO-8859-1") => "a String in ISO-8859-1#{encode}",
      "ab".encode("UTF-16LE") => "a String in UTF-16LE#{encode}",
      "ab".encode("UTF-16BE") => "a String in UTF-16BE#{encode}",
      "ab".encode("UTF-32LE") => "a String in UTF-32LE#{encode}",
      "ab".encode("UTF-16") => "a String in UTF-16#{encode}",
      "ab".encode("ISO-2022-JP") => "a String in ISO-2022-JP#{encode}",
      "ab".dup.force_encoding("UTF-7") => "a String in UTF-7#{encode}",
      "日本".encode("Shift_JIS") => "a String in Shift_JIS#{encode}",
      "\xFF".dup.force_encoding("US-ASCII") => "a String in US-ASCII#{encode}"
    }.each do |value, what|
      assert_equal prefix + what, refused("string", value, EncodingError)
    end
  end

  def test_what_a_binary_column_refuses
    { :sym => "Symbol", 5 => "Integer 5", ["a"] => "Array", true => "true" }.each do |value, got|
      assert_equal %(row 0, column "c" (binary): expected a String, got #{got}), refused("binary", value, TypeError)
    end
  end

  # Nothing is asked of a value to make it fit: an object that could turn
  # itself into what the column takes is refused, and is not asked.
  def test_no_conversion_method_of_a_value_is_called
    calls = []
    lenient = Class.new do
      %i[to_i to_int to_f to_s to_str to_sym to_r coerce inspect nil? ! == hash].each do |name|
        define_method(name) { |*| calls << name and raise "#{name} was called" }
      end
    end
    Parket.write(@out, schema: { a: :int32, b: :float64, c: :string, d: :binary, e: :boolean }) do |w|
      5.times do |column|
        row = [1, 1.0, "s", "b", true]
        row[column] = lenient.new
        error = assert_raises(TypeError) { w << row }

        assert_match(/, got #<Class:0x\h+>\z/, error.message)
        assert_raises(TypeError) { w.append_rows([row]) }
        assert_raises(TypeError) { w.append_batch(row.map { |cell| [cell] }) }
      end
    end

    assert_empty calls
  end

  # --- what a refused value leaves behind ------------------------------

  # `<<` appends its row or nothing: the columns before the one that
  # refused its value are taken back.
  def test_a_refused_row_leaves_no_part_of_itself
    Parket.write(@out, schema: { a: :int32, b: :string, c: :boolean, d: :binary, e: "float64 not null" }) do |w|
      w << [1, "one", true, "x", 1.0]
      [[2, "two", false, "y", nil], [2, "two", 7, "y", 2.0], [2, :two, true, :y, 2.0], ["2", "two", true, "y", 2.0]]
        .each { |row| assert_raises(TypeError) { w << row } }

      assert_equal 1, w.num_rows
      w << [3, "three", nil, nil, 3.0]

      assert_equal 2, w.num_rows
    end
    assert_equal [[1, "one", true, "x".b, 1.0], [3, "three", nil, nil, 3.0]], read_rows
  end

  # A bulk append that raises has appended exactly the rows before the
  # row its error names, and the writer goes on from there.
  def test_a_bulk_append_keeps_the_rows_before_the_refused_one
    rows = Array.new(10) { |index| [index, "s#{index}"] }
    rows[6] = [6, 66]
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      w << [100, "before"]
      error = assert_raises(TypeError) { w.append_rows(rows) }

      assert_equal 'row 7, column "b" (string): expected a String or a Symbol, got Integer 66', error.message
      assert_equal [7, "b"], [error.row, error.column]
      # The name is the very String the schema has for the column.
      assert_same w.schema["b"].name, error.column
      assert_predicate error.column, :frozen?
      assert_equal 7, w.num_rows
      w.append_rows(rows[7..])
    end
    assert_equal [[100, "before"]] + rows[0, 6] + rows[7..], read_rows
  end

  def test_a_batch_keeps_the_rows_before_the_refused_one
    Parket.write(@out, schema: { a: "int8 not null", b: :string }) do |w|
      w << [1, "before"]
      error = assert_raises(RangeError) { w.append_batch({ "a" => [2, 3, 4, 500, 6], "b" => %w[c d e f g] }) }

      assert_equal 'row 4, column "a" (int8 not null): 500 is out of range for int8', error.message
      assert_equal [4, "a"], [error.row, error.column]
      assert_equal 4, w.num_rows
      error = assert_raises(TypeError) { w.append_batch([[7, 8, 9], ["h", nil, 10]]) }

      assert_equal [6, "b"], [error.row, error.column]
      assert_equal 6, w.num_rows
    end
    assert_equal [[1, "before"], [2, "c"], [3, "d"], [4, "e"], [7, "h"], [8, nil]], read_rows
  end

  # Of several values that would be refused, the one in the earliest row
  # is, and of several in that row the leftmost: what appending the rows
  # one by one finds first.
  def test_the_first_refused_value_is_the_one_reported
    schema = { a: :int32, b: :int32, c: :int32 }
    rows = [[0, 0, 0], [1, 1, 1], [2, "b2", "c2"], ["a3", 3, 3], [4, 4, 4]]
    Parket.write(@out, schema:) do |w|
      error = assert_raises(TypeError) { w.append_rows(rows) }

      assert_equal [2, "b"], [error.row, error.column]
      error = assert_raises(TypeError) { w.append_rows(rows[3..]) }

      assert_equal [2, "a"], [error.row, error.column]
      error = assert_raises(TypeError) { w.append_batch(rows.transpose) }

      assert_equal [4, "b"], [error.row, error.column]
      assert_equal 4, w.num_rows
    end
    assert_equal [[0, 0, 0], [1, 1, 1]] * 2, read_rows
  end

  # A row of the wrong shape after rows that are fine, and a value that
  # would be refused after it: the shape is what is reported.
  def test_a_row_of_the_wrong_shape_in_a_bulk_append
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      error = assert_raises(ArgumentError) { w.append_rows([[1, "a"], [2, "b"], [3], [4, 4]]) }

      assert_equal "row 2: 1 values for 2 columns", error.message
      assert_equal [2, nil], [error.row, error.column]
      error = assert_raises(TypeError) { w.append_rows([[5, "e"], nil, [6, 6]]) }

      assert_equal "row 3: expected an Array of 2 values, got nil", error.message
      assert_equal 3, w.num_rows
    end
    assert_equal [[1, "a"], [2, "b"], [5, "e"]], read_rows
  end

  # The row an error names is its place in the file, whatever was handed
  # off and whichever row group it would have gone to.
  def test_the_row_of_an_error_counts_from_the_start_of_the_file
    rows = Array.new(100) { |index| [index, "s#{index}"] }
    with_tuning(handoff_rows: 7, grid_rows: 3) do
      [0, 1, 2, 3, 6, 7, 8, 20, 21, 63, 64, 99].each do |at|
        bad = rows.dup
        bad[at] = [at, at]
        Parket.write(@out, schema: { a: :int32, b: :string }, row_group_rows: 21) do |w|
          error = assert_raises(TypeError) { w.append_rows(bad) }

          assert_equal [at, "b"], [error.row, error.column], "append_rows, row #{at}"
          assert_equal at, w.num_rows
          error = assert_raises(TypeError) { w.append_batch(bad.transpose) }

          assert_equal [at * 2, "b"], [error.row, error.column], "append_batch, row #{at}"
          assert_equal at * 2, w.num_rows
          error = assert_raises(TypeError) { bad.each { |row| w << row } }

          assert_equal [at * 3, "b"], [error.row, error.column], "<<, row #{at}"
          assert_equal at * 3, w.num_rows
        end

        assert_equal rows[0, at] * 3, read_rows, "row #{at}"
      end
    end
  end

  def test_the_same_inside_a_protect
    rows = Array.new(30) { |index| [index, "s#{index}"] }
    rows[17] = [17, nil]
    with_tuning(protect: true, handoff_rows: 5, grid_rows: 2) do
      Parket.write(@out, schema: { a: :int32, b: "string not null" }) do |w|
        error = assert_raises(TypeError) { w.append_rows(rows) }

        assert_equal 'row 17, column "b" (string not null): nil in a column that is not nullable', error.message
        assert_equal 17, w.num_rows
        assert_raises(TypeError) { w << rows[17] }
        assert_raises(TypeError) { w.append_batch(rows[15, 5].transpose) }

        assert_equal 19, w.num_rows
      end
    end

    assert_equal rows[0, 17] + rows[15, 2], read_rows
  end

  # A column of long strings ends a chunk where it is full. A value that
  # is refused before that row is reported; one after it is not reached
  # until the rows up to there are appended.
  def test_a_refused_value_around_a_column_that_fills
    long = "x" * 600
    rows = [[long, 0], [long, 1], [long, 2], [long, 3], [long, 4], [long, 5]]
    with_tuning(column_bytes: 1000) do
      [1, 2, 4].each do |at|
        bad = rows.map(&:dup)
        bad[at][1] = "no"
        Parket.write(@out, schema: { s: :string, n: :int32 }) do |w|
          error = assert_raises(TypeError) { w.append_rows(bad) }

          assert_equal [at, "n"], [error.row, error.column]
          assert_equal at, w.num_rows
          error = assert_raises(TypeError) { w.append_batch(bad.transpose) }

          assert_equal [at * 2, "n"], [error.row, error.column]
        end

        assert_equal rows[0, at] * 2, read_rows
      end
    end
  end

  def test_many_refused_rows_in_one_file
    rows = Array.new(2000) { |index| [(index % 10).zero? ? "bad" : index] }
    refused = []
    Parket.write(@out, schema: { n: "int32 not null" }) do |w|
      position = 0
      loop do
        before = w.num_rows
        w.append_rows(rows[position..])
        break
      rescue Parket::RowError => error
        refused << error.row
        # The rows before the one it names are in; that one is skipped.
        position += w.num_rows - before + 1
      end
    end

    assert_equal 200, refused.size
    assert_equal (0...2000).reject { |index| (index % 10).zero? }.map { |index| [index] }, read_rows
  end

  # --- the exception ---------------------------------------------------

  def test_a_value_error_is_one_of_rubys_own_and_a_row_error
    Parket.write(@out, schema: { a: "int8 not null" }) do |w|
      {
        ["x"] => [TypeError, StandardError], [300] => [RangeError, StandardError], [1, 2] => [ArgumentError, StandardError]
      }.each do |row, (error_class, parent)|
        error = assert_raises(Parket::RowError) { w << row }

        assert_instance_of error_class, error
        assert_same error_class, error.class
        assert_kind_of parent, error
        refute_kind_of Parket::Error, error
        assert_includes error.singleton_class.ancestors, Parket::RowError
        assert_predicate error.backtrace, :any?
      end
    end

    assert_kind_of Module, Parket::RowError
    refute_kind_of Class, Parket::RowError
    assert_equal %i[column row], Parket::RowError.public_instance_methods(false).sort
  end

  def test_an_error_that_is_no_value_error_is_no_row_error
    writer = Parket.write(@out, schema: { a: :int32 })
    writer.close
    error = assert_raises(Parket::ClosedError) { writer << [1] }

    refute_kind_of Parket::RowError, error
  end

  # --- whole columns of the wrong shape --------------------------------

  def test_a_batch_is_a_hash_or_an_array_of_columns
    Parket.write(@out, schema: { a: :int32 }) do |w|
      { nil => "nil", 5 => "Integer", "a" => "String", :a => "Symbol", Object.new => "Object" }.each do |batch, got|
        error = assert_raises(TypeError) { w.append_batch(batch) }

        assert_equal "append_batch takes a Hash of column name to column or an Array of columns, got #{got}",
                     error.message
        refute_kind_of Parket::RowError, error
      end
    end
  end

  def test_a_batch_has_every_column_and_no_other
    Parket.write(@out, schema: { id: :int32, amount: :int32 }) do |w|
      {
        {} => 'the batch has no column "id"',
        { "id" => [1] } => 'the batch has no column "amount"',
        { amount: [1] } => 'the batch has no column "id"',
        { "id" => [1], "amout" => [2] } => 'the batch has no column "amount"',
        { "id" => [1], "amount" => [2], "amout" => [3] } => 'unknown column "amout"; the schema has "id", "amount"',
        { id: [1], amount: [2], extra: [3] } => 'unknown column "extra"; the schema has "id", "amount"',
        { "id" => [1], "amount" => [2], 3 => [3] } => 'a key of class Integer; the schema has "id", "amount"',
        { "id" => [1], "amount" => [2], nil => [3] } => 'a key of class nil; the schema has "id", "amount"',
        { "id" => [1], :id => [1], "amount" => [2] } => 'the batch has column "id" twice, as a String and as a Symbol',
        { "id" => [1], "amount" => [2], :amount => [2] } =>
          'the batch has column "amount" twice, as a String and as a Symbol',
        [] => "0 columns for a schema of 2",
        [[1]] => "1 columns for a schema of 2",
        [[1], [2], [3]] => "3 columns for a schema of 2"
      }.each do |batch, message|
        error = assert_raises(ArgumentError) { w.append_batch(batch) }

        assert_equal message, error.message
        refute_kind_of Parket::RowError, error
      end

      assert_equal 0, w.num_rows
    end
    assert_empty read_rows
  end

  def test_the_unknown_column_message_lists_twenty_names
    schema = (1..25).to_h { |index| ["c#{index}", :int32] }
    Parket.write(@out, schema:) do |w|
      error = assert_raises(ArgumentError) { w.append_batch(schema.keys.to_h { |name| [name, [1]] }.merge("x" => [1])) }

      assert_equal %(unknown column "x"; the schema has #{(1..20).map { |index| %("c#{index}") }.join(", ")}, ) +
                   "... (5 more)", error.message
    end
  end

  def test_the_columns_of_a_batch_are_arrays_of_one_length
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      { [[1], nil] => "nil", [[1], "x"] => "String", [[1], { 0 => "x" }] => "Hash", [[1], ["x"].each] => "Enumerator" }
        .each do |batch, got|
        error = assert_raises(TypeError) { w.append_batch(batch) }

        assert_equal %(column "b": expected an Array or a Parket::Buffer, got #{got}), error.message
        assert_raises(TypeError) { w.append_batch({ "a" => batch[0], "b" => batch[1] }) }
      end
      error = assert_raises(TypeError) { w.append_batch([7, ["x"]]) }

      assert_equal 'column "a": expected an Array or a Parket::Buffer, got Integer', error.message
      error = assert_raises(ArgumentError) { w.append_batch([[1, 2, 3], %w[x y]]) }

      assert_equal 'column "b" has 2 values and column "a" has 3', error.message
      error = assert_raises(ArgumentError) { w.append_batch({ b: [], a: [1] }) }

      assert_equal 'column "b" has 0 values and column "a" has 1', error.message
      assert_equal 0, w.num_rows
    end
  end

  # A Hash is read by the names of the columns, in whatever order it has
  # them, with a default or without.
  def test_a_batch_hash_in_any_order_and_with_a_default
    batch = Hash.new { |_hash, key| raise "asked for #{key}" }
    batch["b"] = %w[x y]
    batch[:a] = [1, 2]
    Parket.write(@out, schema: { a: :int32, b: :string }) do |w|
      w.append_batch(batch)
      w.append_batch({ "b" => ["z"], "a" => [3] }.freeze)
      w.append_batch({ "a".dup => [4], +"b" => ["w"] })
    end

    assert_equal [[1, "x"], [2, "y"], [3, "z"], [4, "w"]], read_rows
  end

  def test_a_column_of_a_batch_may_be_shared_or_frozen
    column = [1, 2, 3].freeze
    Parket.write(@out, schema: { a: :int32, b: :int32 }) { |w| w.append_batch([column, column]) }

    assert_equal [[1, 1], [2, 2], [3, 3]], read_rows
  end
end
