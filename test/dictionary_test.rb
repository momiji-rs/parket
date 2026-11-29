# frozen_string_literal: true

require "test_helper"
require "stringio"
require "handmade"

# A top-level string column whose chunks are dictionary-encoded throughout
# is read as keys into each chunk's dictionary, and a cell becomes the
# String of its value: one frozen String per dictionary value, where a
# plain read makes one per cell. That must show in nothing but the time a
# scan takes and in which cells are the same object: the values, the
# batches and the errors are those of a plain read, which is what a scan
# with the hint switched off does and what most tests here compare with.
#
# Which columns are read that way is not part of the API, and no accessor
# tells. A test sees it in the objects: a column read through its
# dictionaries yields fewer Strings than cells.
class DictionaryTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # Parquet files with one dictionary-encoded column, written byte by
  # byte: for dictionaries no fixture has, and for chunks whose pages are
  # not what their footer says.
  module Written
    T = Handmade::Thrift
    BYTE_ARRAY = 6
    PLAIN = 0
    RLE = 3
    RLE_DICTIONARY = 8
    DATA_PAGE = 0
    DICTIONARY_PAGE = 2
    UTF8 = 0
    JSON = 19

    module_function

    # Byte arrays in PLAIN encoding: each after its length.
    def plain(values) = values.map { |value| [value.bytesize].pack("V") + value.b }.join

    # Dictionary keys of +width+ bits each, bit-packed in groups of eight
    # (the last one padded with zeros), after the byte that states the
    # width.
    def keys(indices, width)
      groups = indices.each_slice(8).map do |group|
        bits = 0
        group.each_with_index { |key, position| bits |= key << (position * width) }
        Array.new(width) { |byte| (bits >> (byte * 8)) & 0xff }.pack("C*")
      end
      width.chr.b + T.varint((groups.size << 1) | 1) + groups.join
    end

    # +count+ is how many values the page header declares.
    def dictionary_page(values, count: values.size)
      payload = plain(values)
      header = T.struct([[1, *T.i32(DICTIONARY_PAGE)], [2, *T.i32(payload.bytesize)], [3, *T.i32(payload.bytesize)],
                         [7, *T.nested([[1, *T.i32(count)], [2, *T.i32(PLAIN)]])]])
      header + payload
    end

    def data_page(rows, encoding, payload)
      header = T.struct([[1, *T.i32(DATA_PAGE)], [2, *T.i32(payload.bytesize)], [3, *T.i32(payload.bytesize)],
                         [5, *T.nested([[1, *T.i32(rows)], [2, *T.i32(encoding)], [3, *T.i32(RLE)], [4, *T.i32(RLE)]])]])
      header + payload
    end

    # A file whose only column is the REQUIRED column "s", annotated
    # +converted+. Each row group is a Hash:
    #
    #   dictionary:       the values of its dictionary page
    #   pages:            its data pages, each an Array of keys, or of
    #                     Strings for a page of PLAIN values
    #   width:            the bits per key (default: what the largest key
    #                     of the dictionary takes)
    #   dictionary_page:  the dictionary page itself, to write a broken one
    #
    # Unless it is +honest+, the footer says of every chunk that all its
    # data pages are dictionary-encoded, whatever they are. With
    # +size_statistics+ it also gives the plain size of the values, as
    # newer writers do.
    def file(groups, converted: UTF8, size_statistics: true, honest: false)
      body = "PAR1".b
      row_groups = groups.map { |group| row_group(body, group, size_statistics, honest) }
      schema = [T.struct([[4, *T.string("schema")], [5, *T.i32(1)]]),
                T.struct([[1, *T.i32(BYTE_ARRAY)], [3, *T.i32(0)], [4, *T.string("s")], [6, *T.i32(converted)]])]
      footer = T.struct([[1, *T.i32(1)], [2, *T.list(T::STRUCT, schema)], [3, *T.i64(row_groups.sum(&:last))],
                         [4, *T.list(T::STRUCT, row_groups.map(&:first))], [6, *T.string("handmade")]])
      body << footer << [footer.bytesize].pack("V") << "PAR1"
    end

    # Appends the pages of +group+ to +body+ and returns its footer entry
    # and its row count.
    def row_group(body, group, size_statistics, honest)
      dictionary = group.fetch(:dictionary)
      width = group[:width] || [(dictionary.size - 1).bit_length, 1].max
      start = body.bytesize
      body << (group[:dictionary_page] || dictionary_page(dictionary))
      data_at = body.bytesize
      rows = 0
      value_bytes = 0
      plain_pages = 0
      group.fetch(:pages).each do |page|
        rows += page.size
        if page.first.is_a?(String)
          plain_pages += 1
          value_bytes += page.sum(&:bytesize)
          body << data_page(page.size, PLAIN, plain(page))
        else
          value_bytes += page.sum { |key| dictionary[key]&.bytesize || 0 }
          body << data_page(page.size, RLE_DICTIONARY, keys(page, width))
        end
      end
      size = body.bytesize - start
      stats = [T.struct([[1, *T.i32(DATA_PAGE)], [2, *T.i32(RLE_DICTIONARY)], [3, *T.i32(group[:pages].size)]]),
               T.struct([[1, *T.i32(DICTIONARY_PAGE)], [2, *T.i32(PLAIN)], [3, *T.i32(1)]])]
      if honest && plain_pages.positive?
        stats << T.struct([[1, *T.i32(DATA_PAGE)], [2, *T.i32(PLAIN)], [3, *T.i32(plain_pages)]])
      end
      meta = [[1, *T.i32(BYTE_ARRAY)], [2, *T.list(T::I32, [T.zigzag(PLAIN), T.zigzag(RLE_DICTIONARY)])],
              [3, *T.list(T::BINARY, [T.varint(1) + "s"])], [4, *T.i32(0)], [5, *T.i64(rows)],
              [6, *T.i64(size)], [7, *T.i64(size)], [9, *T.i64(data_at)], [11, *T.i64(start)],
              [13, *T.list(T::STRUCT, stats)]]
      meta << [16, *T.nested([[1, *T.i64(value_bytes)]])] if size_statistics
      chunk = T.struct([[2, *T.i64(start)], [3, *T.nested(meta)]])
      [T.struct([[1, *T.list(T::STRUCT, [chunk])], [2, *T.i64(size)], [3, *T.i64(rows)]]), rows]
    end
  end

  # Runs the block with the dictionary hint switched on or off.
  def with_hint(enabled)
    previous = Parket.__send__(:_dictionary_hint, enabled)
    yield
  ensure
    Parket.__send__(:_dictionary_hint, previous) unless previous.nil?
  end

  # Runs the block with room for the Strings of only +slots+ values of a
  # dictionary.
  def with_cache(slots)
    previous = Parket.__send__(:_dictionary_cache, slots)
    yield
  ensure
    Parket.__send__(:_dictionary_cache, previous) if previous
  end

  # See ConcurrencyTest#with_tuning.
  def with_tuning(**settings)
    previous = Parket.__send__(:_tuning, **settings)
    yield
  ensure
    Parket.__send__(:_tuning, **previous) if previous
  end

  # How many String objects the cells of +values+ are.
  def objects(values)
    values.compact.uniq(&:object_id).size
  end

  # Strings carry their encoding and whether they are frozen.
  def tagged(value)
    case value
    when Array then value.map { |element| tagged(element) }
    when Hash then value.to_h { |key, element| [tagged(key), tagged(element)] }
    when Float then value.nan? ? :nan : [value, value.to_s]
    when String then [value, value.encoding, value.frozen?]
    else value
    end
  end

  # dict.parquet: 600 rows in three row groups of 200. `cat` (5 values and
  # nulls) and `code` (50 values) are dictionary-encoded throughout;
  # `fallback` starts each chunk with a dictionary and goes on in plain
  # pages; `plain` has no dictionary.
  def dict(threads: 0, &)
    Parket.open(fixture("gen", "dict.parquet"), threads:, &)
  end

  def dict_row(row)
    [row % 10 == 9 ? nil : CATS[row % 5], format("code-%02d", row % 50), format("value-%04d", row), "p#{row}"]
  end

  DICT_COLUMNS = %w[cat code fallback plain].freeze

  def written(groups, **, &)
    Parket.open(StringIO.new(Written.file(groups, **)), threads: 0, &)
  end

  # What a read of +bytes+ ends in: the cells of "s", or the error.
  def outcome(bytes)
    Parket.open(StringIO.new(bytes), threads: 0) { |f| f.column("s").to_a }
  rescue Parket::Error => e
    [e.class, e.message]
  end

  # --- which columns, and what they yield ------------------------------

  def test_a_column_of_repeating_values_yields_one_string_per_value
    dict do |f|
      columns = DICT_COLUMNS.to_h { |name| [name, f.column(name).to_a] }

      assert_equal (0...600).map { |row| dict_row(row) }, columns.values.transpose
      # The three row groups of `cat` and of `code` list their values in
      # the same order, so one String serves all three.
      assert_equal({ "cat" => 5, "code" => 50, "fallback" => 600, "plain" => 600 }, columns.transform_values { |cells| objects(cells) })
      assert_equal 60, columns["cat"].count(&:nil?)
    end
  end

  def test_without_the_hint_every_cell_is_a_string_of_its_own
    dict do |f|
      columns = with_hint(false) { DICT_COLUMNS.to_h { |name| [name, f.column(name).to_a] } }

      assert_equal (0...600).map { |row| dict_row(row) }, columns.values.transpose
      assert_equal({ "cat" => 540, "code" => 600, "fallback" => 600, "plain" => 600 }, columns.transform_values { |cells| objects(cells) })
    end
  end

  def test_the_strings_are_frozen_valid_utf8
    dict do |f|
      strings = f.column("cat").to_a.compact + f.column("code").to_a

      assert_equal 1140, strings.size
      assert strings.all?(&:frozen?)
      assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
      assert strings.all?(&:valid_encoding?)
    end
  end

  def test_rows_batches_and_columns_yield_what_a_plain_read_yields
    dict do |f|
      reads = lambda do
        [f.each_row.to_a, f.each_row(as: :array).to_a, f.each_batch(size: 64).to_a, f.each_batch(as: :array, size: 64).to_a,
         f.each_row(columns: %w[code cat]).to_a, f.each_batch(columns: %w[plain cat], size: 600).to_a,
         DICT_COLUMNS.map { |name| f.column(name).to_a }]
      end
      hinted = reads.call
      plain = with_hint(false) { reads.call }

      assert_equal tagged(plain), tagged(hinted)
      assert_equal (0...600).map { |row| DICT_COLUMNS.zip(dict_row(row)).to_h }, hinted[0]
      assert_equal (0...600).map { |row| dict_row(row) }, hinted[1]
      # A batch ends where its row group does.
      assert_equal [64, 64, 64, 8] * 3, hinted[2].map { |cols| cols["cat"].size }
    end
  end

  def test_every_kind_of_scan_shares_the_strings
    dict do |f|
      rows = f.each_row.to_a
      arrays = f.each_row(as: :array).to_a
      batches = f.each_batch(size: 64).to_a
      lists = f.each_batch(as: :array, size: 64).to_a
      stepped = f.each_row(columns: ["code"]).then { |rows_of_code| Array.new(600) { rows_of_code.next["code"] } }

      assert_equal [5, 50], [objects(rows.map { |row| row["cat"] }), objects(rows.map { |row| row["code"] })]
      assert_equal [5, 50], [objects(arrays.map(&:first)), objects(arrays.map { |row| row[1] })]
      assert_equal [5, 50], [objects(batches.flat_map { |cols| cols["cat"] }), objects(batches.flat_map { |cols| cols["code"] })]
      assert_equal [5, 50], [objects(lists.flat_map(&:first)), objects(lists.flat_map { |cols| cols[1] })]
      assert_equal 50, objects(stepped)
      assert_equal (0...600).map { |row| format("code-%02d", row % 50) }, stepped
    end
  end

  def test_one_string_serves_every_batch_and_every_row_group_with_the_same_dictionary
    dict do |f|
      batches = f.each_batch(size: 64, columns: ["cat"]).map { |cols| cols["cat"] }

      # A batch ends where its row group does, so each of the three row
      # groups is three batches of 64 rows and one of 8.
      assert_equal 12, batches.size
      # Row 0 and row 5 in the first batch, row 200 at the head of the
      # second row group, and row 595 in the last batch.
      assert_equal %w[alpha alpha alpha alpha], [batches[0][0], batches[0][5], batches[4][0], batches[11][3]]
      assert_same batches[0][0], batches[0][5]
      assert_same batches[0][0], batches[4][0]
      assert_same batches[0][0], batches[11][3]
      # Each scan has Strings of its own.
      refute_same batches[0][0], f.column("cat").to_a[0]
    end
  end

  def test_row_groups_in_any_order
    dict do |f|
      cells = f.column("code", row_groups: [2, 0]).to_a

      assert_equal ((400...600).to_a + (0...200).to_a).map { |row| format("code-%02d", row % 50) }, cells
      assert_equal 50, objects(cells)
    end
  end

  def test_an_offset_and_a_limit_inside_the_row_groups
    dict do |f|
      rows = f.each_row(as: :array, offset: 150, limit: 300).to_a
      cells = f.column("cat", offset: 199, limit: 302).to_a
      batches = f.each_batch(as: :array, size: 100, columns: ["code"], offset: 30, limit: 400).to_a

      assert_equal (150...450).map { |row| dict_row(row) }, rows
      assert_equal [5, 50], [objects(rows.map(&:first)), objects(rows.map { |row| row[1] })]
      assert_equal (199...501).map { |row| dict_row(row)[0] }, cells
      assert_equal 5, objects(cells)
      # A batch ends where its row group does: 170 rows are left of the
      # first, and 30 of the 400 fall in the third.
      assert_equal [100, 70, 100, 100, 30], batches.map { |cols| cols[0].size }
      assert_equal (30...430).map { |row| dict_row(row)[1] }, batches.flat_map(&:first)
      assert_equal 50, objects(batches.flat_map(&:first))
    end
  end

  # Asking arrow-rs for dictionaries has a price of its own, which a scan
  # of a few rows does not earn back: 64 rows for each of the file's four
  # columns is where it starts.
  def test_a_scan_of_a_few_rows_is_read_plain
    dict do |f|
      short = f.column("code", limit: 255).to_a
      long = f.column("code", limit: 256).to_a

      assert_equal (0...255).map { |row| dict_row(row)[1] }, short
      assert_equal (0...256).map { |row| dict_row(row)[1] }, long
      assert_equal [255, 50], [objects(short), objects(long)]
    end
  end

  def test_a_scan_inside_a_scan_has_strings_of_its_own
    dict do |f|
      outer = []
      inner = []
      f.each_batch(size: 300, columns: ["cat"]) do |cols|
        outer.concat(cols["cat"])
        inner = f.column("cat").to_a
      end

      assert_equal (0...600).map { |row| dict_row(row)[0] }, outer
      assert_equal outer, inner
      assert_equal [5, 5], [objects(outer), objects(inner)]
      assert_equal 10, objects(outer + inner)
    end
  end

  # The Array a scan keeps its Strings in is not for Ruby code to find:
  # frozen, emptied or filled with something else, it would break the scan.
  def test_the_strings_a_scan_keeps_are_out_of_reach
    codes = Array.new(50) { |number| format("code-%02d", number) }
    like_codes = -> { ObjectSpace.each_object(Array).filter_map { |array| array.object_id if array == codes } }
    before = like_codes.call
    during = nil
    cells = []
    dict do |f|
      f.each_batch(size: 200, columns: ["code"]) do |cols|
        # In the first batch every value has had its String made.
        during ||= like_codes.call
        cells.concat(cols["code"])
      end
    end

    assert_equal codes * 12, cells
    assert_equal 50, objects(cells)
    assert_equal [], during - before
  end

  def test_a_scan_that_is_left_early_and_one_that_follows_it
    dict do |f|
      seen = []
      f.each_row(columns: ["cat"]) do |row|
        seen << row["cat"]
        break if seen.size == 301
      end
      error = assert_raises(RuntimeError) { f.each_batch(size: 250, columns: ["code"]) { raise "stop" } }

      assert_equal "stop", error.message
      assert_equal (0..300).map { |row| dict_row(row)[0] }, seen
      assert_equal 5, objects(seen)
      assert_equal (0...600).map { |row| dict_row(row)[1] }, f.column("code").to_a
    end
  end

  def test_a_column_read_through_its_dictionaries_still_has_no_packed_form
    dict do |f|
      error = assert_raises(Parket::UnsupportedError) { f.column("cat").to_buffer }

      assert_equal 'column "cat" has the Arrow type Utf8, which has no packed form: to_buffer reads boolean, integer, ' \
                   "float32, float64, date, time and timestamp columns; read this one with to_a", error.message
      assert_equal "string", f.schema["cat"].to_s
      assert_equal 600, f.each_row.size
      assert_equal 12, f.each_batch(size: 64, columns: ["cat"]).size
    end
  end

  def test_threads_change_neither_the_values_nor_the_strings
    expected = (0...600).map { |row| dict_row(row) }
    with_tuning(inline_bytes: 0) do
      [0, 1, 4, 8].each do |threads|
        dict(threads:) do |f|
          rows = f.each_row(as: :array).to_a
          batches = f.each_batch(as: :array, size: 64, columns: %w[code cat]).to_a

          assert_equal expected, rows, "threads: #{threads}"
          assert_equal [5, 50], [objects(rows.map(&:first)), objects(rows.map { |row| row[1] })], "threads: #{threads}"
          assert_equal expected.map { |row| row.values_at(1, 0) }, batches.flat_map(&:transpose), "threads: #{threads}"
          assert_equal [50, 5], batches.transpose.map { |cells| objects(cells.flatten) }, "threads: #{threads}"
        end
      end
    end
  end

  # --- dictionaries that change, and dictionaries too large ------------

  def test_a_row_group_with_another_dictionary_gets_strings_of_its_own
    keys = Array.new(200) { |row| row % 4 }
    same = [{ dictionary: %w[a b c d], pages: [keys] }, { dictionary: %w[a b c d], pages: [keys] }]
    other = [{ dictionary: %w[a b c d], pages: [keys] }, { dictionary: %w[d c b a], pages: [keys] }]
    letters = Array.new(200) { |row| %w[a b c d][row % 4] }

    written(same) do |f|
      cells = f.column("s").to_a

      assert_equal letters + letters, cells
      assert_equal 4, objects(cells)
    end
    written(other) do |f|
      cells = f.column("s").to_a

      assert_equal letters + letters.map { |letter| { "a" => "d", "b" => "c", "c" => "b", "d" => "a" }.fetch(letter) }, cells
      # "a" of the first row group is not "a" of the second.
      assert_equal 8, objects(cells)
      refute_same cells[0], cells[203]
      assert_same cells[0], cells[196]
      assert_same cells[203], cells[399]
    end
  end

  # Two dictionaries of as many values and as many bytes, cut differently.
  def test_dictionaries_that_differ_only_in_where_their_values_end
    keys = Array.new(200) { |row| row % 2 }
    groups = [{ dictionary: %w[ab c], pages: [keys] }, { dictionary: %w[a bc], pages: [keys] },
              { dictionary: %w[ab c], pages: [keys] }]
    written(groups) do |f|
      cells = f.column("s").to_a

      assert_equal (%w[ab c] * 100) + (%w[a bc] * 100) + (%w[ab c] * 100), cells
      assert_equal 6, objects(cells)
      assert_equal cells, with_hint(false) { f.column("s").to_a }
    end
  end

  def test_a_dictionary_per_row_group_in_a_fixture
    Parket.open(fixture("gen", "rg8.parquet"), threads: 0) do |f|
      cells = f.column("g").to_a

      assert_equal (0...1000).map { |row| "g#{row / 125}" }, cells
      assert_equal 8, objects(cells)
      assert_equal cells, with_hint(false) { f.column("g").to_a }
      assert_equal 1000, with_hint(false) { objects(f.column("g").to_a) }
    end
  end

  # The cells of `cat` in dict.parquet: 120 each of alpha, beta, gamma and
  # delta, and 60 of epsilon, which shares its rows with the nulls. Only
  # the first values of the dictionary get a String that is kept.
  def test_values_past_the_end_of_the_cache_get_a_string_per_cell
    expected = (0...600).map { |row| dict_row(row)[0] }
    { 5 => 5, 4 => 4 + 60, 2 => 2 + 120 + 120 + 60, 1 => 1 + 120 + 120 + 120 + 60, 0 => 540 }.each do |slots, strings|
      with_cache(slots) do
        dict do |f|
          cells = f.column("cat").to_a
          rows = f.each_row(columns: ["cat"]).map { |row| row["cat"] }

          assert_equal expected, cells, "#{slots} slots"
          assert_equal expected, rows, "#{slots} slots"
          assert_equal [strings, strings], [objects(cells), objects(rows)], "#{slots} slots"
        end
      end
    end
  end

  # 150,000 rows over 70,000 values, which is more than a scan keeps the
  # Strings of. Row i holds value number i * 7919 % 70,000, so every
  # value occurs two or three times, and the 4,464 values past the
  # 65,536th fill 9,562 cells between them.
  def test_a_dictionary_larger_than_the_cache
    values = Array.new(70_000) { |number| format("v%05d", number) }
    keys = Array.new(150_000) { |row| row * 7919 % 70_000 }
    written([{ dictionary: values, pages: [keys] }]) do |f|
      cells = f.column("s").to_a
      plain = with_hint(false) { f.column("s").to_a }

      assert_equal 150_000, cells.size
      assert_equal %w[v00000 v07919 v15838 v23757], cells.first(4)
      assert_equal keys.map { |key| values[key] }, cells
      assert_equal tagged(plain.first(1000)), tagged(cells.first(1000))
      assert_equal 65_536 + 9_562, objects(cells)
      assert_equal 150_000, objects(plain)
      # Value 65,535 is the last to be kept, value 65,536 the first not to.
      assert_equal 1, objects(cells.select { |cell| cell == "v65535" })
      assert_equal 2, objects(cells.select { |cell| cell == "v65536" })
    end
  end

  # --- which columns are worth it --------------------------------------

  # 200 rows a row group. Read as keys: a column whose values occur three
  # times each. Read plain: one whose values occur less than twice each.
  def test_values_have_to_repeat
    thrice = Array.new(67) { |number| "t#{number}" }
    seldom = Array.new(150) { |number| "s#{number}" }
    written([{ dictionary: thrice, pages: [Array.new(200) { |row| row % 67 }] }]) do |f|
      cells = f.column("s").to_a

      assert_equal (0...200).map { |row| "t#{row % 67}" }, cells
      assert_equal 67, objects(cells)
    end
    written([{ dictionary: seldom, pages: [Array.new(200) { |row| row % 150 }] }]) do |f|
      cells = f.column("s").to_a

      assert_equal (0...200).map { |row| "s#{row % 150}" }, cells
      assert_equal 200, objects(cells)
    end
  end

  # A dictionary of more than about a thousand values costs the GC a full
  # collection when the next one takes its place, which only a long row
  # group makes up for: 75,000 cells that repeat a value.
  def test_a_large_dictionary_has_to_repeat_often
    values = Array.new(2_000) { |number| "value-#{number}" }
    short = Array.new(6_000) { |row| row % 2_000 }
    long = Array.new(80_000) { |row| row % 2_000 }
    few = Array.new(3_000) { |row| row % 1_000 }

    written([{ dictionary: values, pages: [short] }]) do |f|
      assert_equal [6_000, 6_000], f.column("s").to_a.then { |cells| [cells.size, objects(cells)] }
    end
    written([{ dictionary: values, pages: [long] }]) do |f|
      cells = f.column("s").to_a

      assert_equal long.map { |key| "value-#{key}" }, cells
      assert_equal 2_000, objects(cells)
    end
    written([{ dictionary: values.first(1_000), pages: [few] }]) do |f|
      assert_equal [3_000, 1_000], f.column("s").to_a.then { |cells| [cells.size, objects(cells)] }
    end
  end

  # The chunks are judged together: ten rows of ten values at the end of a
  # file do not make its column a plain one.
  def test_a_short_last_row_group_does_not_decide_for_the_others
    tail = Array.new(10) { |number| "tail-#{number}" }
    groups = [{ dictionary: %w[a b c d], pages: [Array.new(200) { |row| row % 4 }] }, { dictionary: tail, pages: [(0...10).to_a] }]
    written(groups) do |f|
      cells = f.column("s").to_a

      assert_equal (0...200).map { |row| %w[a b c d][row % 4] } + tail, cells
      assert_equal 14, objects(cells)
    end
  end

  # A footer without the plain size of the values leaves the width of the
  # keys to go by. Two bits a cell say four values. Six bits say 64, but
  # compression may have hidden two bits more, so they are taken for 256,
  # which is too many for 600 rows.
  def test_a_file_without_size_statistics
    few = Array.new(200) { |row| row % 4 }
    many = Array.new(600) { |row| row % 64 }
    numbers = Array.new(64) { |number| "n#{number}" }
    written([{ dictionary: %w[a b c d], pages: [few] }], size_statistics: false) do |f|
      cells = f.column("s").to_a

      assert_equal few.map { |key| %w[a b c d][key] }, cells
      assert_equal 4, objects(cells)
    end
    written([{ dictionary: numbers, pages: [many] }], size_statistics: false) do |f|
      cells = f.column("s").to_a

      assert_equal many.map { |key| "n#{key}" }, cells
      assert_equal 600, objects(cells)
    end
    # The same column with the size of its values on record: 64 values in
    # 600 rows is nine cells for each.
    written([{ dictionary: numbers, pages: [many] }]) do |f|
      assert_equal 64, objects(f.column("s").to_a)
    end
  end

  # A chunk that starts with keys and goes on in plain pages, as the
  # chunks of `fallback` in dict.parquet do, with a footer that says so:
  # arrow-rs would hash every plain value to make a dictionary of each
  # batch, so the column is read plain however often its values repeat.
  def test_a_chunk_with_plain_pages_is_read_plain
    keys = Array.new(200) { |row| row % 4 }
    letters = keys.map { |key| %w[a b c d][key] }
    groups = [{ dictionary: %w[a b c d], pages: [keys.first(100), letters.last(100)] }]
    written(groups, honest: true) do |f|
      cells = f.column("s").to_a

      assert_equal letters, cells
      assert_equal 200, objects(cells)
    end
    written(groups) do |f|
      cells = f.column("s").to_a

      assert_equal letters, cells
      assert_equal 4, objects(cells)
    end
  end

  # arrow-rs checks the strings of a column annotated UTF8 as it decodes
  # them. Those of a JSON column are checked cell by cell as they are
  # converted, so such a column is read plain, and a bad value fails where
  # it did before.
  def test_a_json_column_is_read_plain
    keys = Array.new(200) { |row| row % 4 }
    written([{ dictionary: %w[1 2 3 4], pages: [keys] }], converted: Written::JSON) do |f|
      cells = f.column("s").to_a

      assert_equal keys.map { |key| (key + 1).to_s }, cells
      assert_equal 200, objects(cells)
    end
    broken = Written.file([{ dictionary: ["1", "2\xFF", "3", "4"], pages: [keys] }], converted: Written::JSON)

    assert_equal [Parket::FormatError, "a JSON column holds bytes that are not valid UTF-8"], outcome(broken)
    assert_equal [Parket::FormatError, "a JSON column holds bytes that are not valid UTF-8"], with_hint(false) { outcome(broken) }
  end

  # --- files that are not what their footer says -----------------------

  # The footer of each of these says that every data page of the chunk is
  # dictionary-encoded, so the column is asked for as keys. arrow-rs then
  # finds a page of plain values and makes a dictionary of its own for
  # every batch from there on.
  def test_plain_pages_in_a_chunk_that_claims_to_have_none
    keys = Array.new(200) { |row| row % 4 }
    letters = keys.map { |key| %w[a b c d][key] }
    doubled = letters.map { |letter| letter * 2 }
    files = {
      "all plain" => [[{ dictionary: %w[a b c d], pages: [letters] }], letters],
      "keys, then plain" => [[{ dictionary: %w[a b c d], pages: [keys.first(100), doubled.last(100)] }],
                             letters.first(100) + doubled.last(100)],
      "plain, then keys" => [[{ dictionary: %w[a b c d], pages: [doubled.first(100), keys.last(100)] }],
                             doubled.first(100) + letters.last(100)]
    }
    files.each do |name, (groups, expected)|
      written(groups) do |f|
        cells = f.column("s").to_a
        batches = f.each_batch(as: :array, size: 30).flat_map(&:first)
        plain = with_hint(false) { [f.column("s").to_a, f.each_batch(as: :array, size: 30).flat_map(&:first)] }

        assert_equal expected, cells, name
        assert_equal expected, batches, name
        assert_equal tagged(plain), tagged([cells, batches]), name
        assert_equal expected.uniq.size, objects(cells), name
      end
    end
  end

  def test_keys_outside_the_dictionary
    keys = Array.new(200) { |row| row % 4 }
    files = {
      "the last key" => Written.file([{ dictionary: %w[a b c d], width: 3, pages: [keys.first(199) + [5]] }]),
      "the first key" => Written.file([{ dictionary: %w[a b c d], width: 3, pages: [[7] + keys.first(199)] }]),
      "a key in the second page" => Written.file([{ dictionary: %w[a b c d], width: 3, pages: [keys.first(100), keys.first(99) + [4]] }])
    }
    files.each do |name, bytes|
      failure = [Parket::FormatError, "dictionary key beyond bounds of dictionary: 0..4"]

      assert_equal failure, outcome(bytes), name
      assert_equal failure, with_hint(false) { outcome(bytes) }, name
    end
  end

  def test_a_dictionary_page_that_miscounts_its_values
    keys = Array.new(200) { |row| row % 4 }
    letters = %w[a b c d]
    files = {
      "none" => [Written.file([{ dictionary: [], width: 2, pages: [keys] }]),
                 "insufficient values read from column - expected: 200, got: 0"],
      "two declared as four" => [Written.file([{ dictionary: letters, pages: [keys],
                                                 dictionary_page: Written.dictionary_page(%w[a b], count: 4) }]),
                                 "dictionary key beyond bounds of dictionary: 0..2"],
      "four declared as two" => [Written.file([{ dictionary: letters, pages: [keys],
                                                 dictionary_page: Written.dictionary_page(letters, count: 2) }]),
                                 "dictionary key beyond bounds of dictionary: 0..2"]
    }
    files.each do |name, (bytes, message)|
      assert_equal [Parket::FormatError, message], outcome(bytes), name
      assert_equal [Parket::FormatError, message], with_hint(false) { outcome(bytes) }, name
    end
  end

  def test_a_dictionary_value_that_is_not_utf8
    keys = Array.new(200) { |row| row % 4 }
    bytes = Written.file([{ dictionary: ["a", "b\xFF", "c", "d"], pages: [keys] }])
    failure = [Parket::FormatError, "encountered non UTF-8 data: invalid utf-8 sequence of 1 bytes from index 2"]

    assert_equal failure, outcome(bytes)
    assert_equal failure, with_hint(false) { outcome(bytes) }
  end

  # One byte of dict.parquet changed, at every position in turn and in
  # two ways. A read through the dictionaries has to end as a plain read
  # does: in the same rows, or in an error of the same class after the
  # same number of rows.
  #
  # It does but for 12 of the 23,570 files. In those the byte is the one
  # that states the width of the keys of a page of `cat`. Keys of the
  # wrong width are still keys, so both reads go on with the wrong values;
  # the plain read then decodes past the end of the page, where it finds a
  # key that is too large, and the read of the keys alone stops in time.
  # In 12 more files the two reads fail with different words.
  def test_a_damaged_file_ends_as_a_plain_read_of_it_does
    bytes = File.binread(fixture("gen", "dict.parquet"))
    ending = lambda do |data|
      rows = []
      Parket.open(StringIO.new(data), threads: 0) { |f| f.each_row(as: :array) { |row| rows << row } }
      [:rows, rows]
    rescue Parket::Error, ArgumentError, IndexError, RangeError, NoMemoryError => e
      [e.class, rows.size, e.message]
    end
    tally = Hash.new(0)
    lenient = []
    bytes.bytesize.times do |at|
      [0xff, 0x01].each do |mask|
        data = bytes.dup
        data.setbyte(at, data.getbyte(at) ^ mask)
        hinted = ending.call(data)
        plain = with_hint(false) { ending.call(data) }
        tally[if hinted == plain then :same
              elsif hinted.first(2) == plain.first(2) then :other_words
              elsif hinted.first == :rows && plain.first == Parket::FormatError then :rows_where_plain_fails
              else
                :different
              end] += 1
        lenient << [at, plain] if hinted.first == :rows && hinted != plain
      end
    end

    assert_equal({ same: 23_546, other_words: 12, rows_where_plain_fails: 12 }, tally)
    assert_equal [97, 151, 205, 259, 3041, 3095, 3149, 3203, 5976, 6030, 6084, 6138], lenient.map(&:first)
    assert_equal ["Invalid or corrupted RLE value 68 exceeds bit width 2"], lenient.map { |_, plain| plain[2] }.uniq
  end

  # --- every fixture ---------------------------------------------------

  def test_every_fixture_reads_as_it_does_without_the_hint
    files = Dir[File.join(FixtureHelper::FIXTURE_ROOT, "{gen,pyarrow,parquet-ruby}", "*.parquet")]
    read = lambda do |path|
      Parket.open(path, threads: 0) do |f|
        [f.each_row(as: :array).to_a, f.each_batch(size: 7).to_a, f.column_names.map { |name| f.column(name, offset: 1).to_a }]
      end
    rescue Parket::Error => e
      [e.class, e.message]
    end
    read_through_dictionaries = files.select do |path|
      hinted = read.call(path)
      plain = with_hint(false) { read.call(path) }

      assert_equal tagged(plain), tagged(hinted), path
      strings = ->(result) { result[0].is_a?(Class) ? 0 : result[0].flatten.grep(String).uniq(&:object_id).size }
      strings.call(hinted) < strings.call(plain)
    end

    assert_equal 40, files.size
    assert_equal %w[dict.parquet readme.parquet repack_mixed_codecs.parquet rg8.parquet],
                 read_through_dictionaries.map { |path| File.basename(path) }.sort
  end

  def test_the_switches_are_not_part_of_the_api
    refute_respond_to Parket, :_dictionary_hint
    refute_respond_to Parket, :_dictionary_cache
    assert_equal [true, 65_536], [Parket.__send__(:_dictionary_hint, true), Parket.__send__(:_dictionary_cache, 1 << 40)]
    assert_equal 65_536, Parket.__send__(:_dictionary_cache, 65_536)
  end
end
