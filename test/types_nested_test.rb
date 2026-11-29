# frozen_string_literal: true

require "test_helper"
require "stringio"
require_relative "handmade"

# Lists, maps and structs: a list is an Array, a map a Hash keyed by
# whatever its keys are, a struct a Hash keyed by field name, and a null
# is nil at every level. The expected values are the literals of
# test/fixtures/gen/README.md and test/fixtures/pyarrow/README.md.
class TypesNestedTest < Minitest::Test
  CATS = %w[alpha beta gamma delta epsilon].freeze

  # nested.parquet: 6 rows in one row group. Row 1 is null in every nested
  # column and row 2 is empty where the type allows it. The structs of
  # list_struct hold a UUID; row 4 is a null struct and a struct whose
  # UUID is null.
  NESTED = {
    "id" => [0, 1, 2, 3, 4, 5],
    "list" => [[1, nil, 3], nil, [], [4], [5, 6], [nil]],
    "list_str" => [["a", nil], nil, [], ["bc", ""], ["d"], %w[e f g]],
    "list_list" => [[["a", nil], nil, []], nil, [], [["b"]], [[], %w[c d]], [nil]],
    "map" => [{ "a" => 1, "b" => nil }, nil, {}, { "c" => 3 }, { "k" => 2 }, { "x" => 10, "y" => 20, "z" => 30 }],
    "map_int" => [{ 1 => "one", 2 => nil }, nil, {}, { -5 => "neg" }, { 9_223_372_036_854_775_807 => "max" },
                  { 0 => "zero", 1 => "uno" }],
    "struct" => [{ "x" => 1, "s" => "a" }, nil, { "x" => nil, "s" => "b" }, { "x" => 3, "s" => nil },
                 { "x" => nil, "s" => nil }, { "x" => 6, "s" => "f" }],
    "deep" => [{ "inner" => { "n" => 1, "tags" => %w[x y] }, "flag" => true }, nil,
               { "inner" => nil, "flag" => false }, { "inner" => { "n" => nil, "tags" => nil }, "flag" => nil },
               { "inner" => { "n" => 5, "tags" => [] }, "flag" => true },
               { "inner" => { "n" => 6, "tags" => [nil, "z"] }, "flag" => false }],
    "list_struct" => [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                       { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                      [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }],
                      [nil, { "id" => nil, "n" => 5 }], []],
    "after" => [10, 11, 12, 13, 14, 15]
  }.freeze
  NESTED_COLUMNS = NESTED.keys.freeze
  NESTED_ROWS = NESTED.values.transpose.freeze

  # legacy_list.parquet: 4 rows of the LIST layouts that predate the
  # standard one, read as arrow-rs maps them. `bare` is a repeated field,
  # which cannot be null. The structs of `tuples` hold a REQUIRED UUID,
  # and `after` is a UUID column that follows all of them.
  LEGACY = {
    "id" => [0, 1, 2, 3],
    "two_level" => [[1, 2], nil, [], [3]],
    "tuples" => [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                  { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                 [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }]],
    "singles" => [[{ "s" => "p" }], nil, [], [{ "s" => nil }, { "s" => "q" }]],
    "bare" => [[7, 8], [], [9], []],
    "after" => %w[123e4567-e89b-12d3-a456-426614174000 00010203-0405-0607-0809-0a0b0c0d0e0f
                  550e8400-e29b-41d4-a716-446655440000 ffffffff-ffff-ffff-ffff-ffffffffffff]
  }.freeze

  def nested(&)
    Parket.open(fixture("gen", "nested.parquet"), &)
  end

  def nested_rg(&)
    Parket.open(fixture("gen", "nested_rg.parquet"), &)
  end

  # How many slots each level of a nested column converts its children
  # into at a time: 64 unless a test asks for fewer. With a handful, the
  # few values of a fixture overflow the chunk, as a long list, a large
  # map and a wide struct do.
  def with_nested_chunk(slots)
    previous = Parket.__send__(:_nested_chunk, slots)
    yield
  ensure
    Parket.__send__(:_nested_chunk, previous) if previous
  end

  # See each_row_test: how many slots of the row scratch a scan may use.
  def with_row_scratch(slots)
    previous = Parket.__send__(:_row_scratch, slots)
    yield
  ensure
    Parket.__send__(:_row_scratch, previous) if previous
  end

  def hashes_of(columns)
    columns.values.transpose.map { |row| columns.keys.zip(row).to_h }
  end

  # Every way of reading the columns of +expected+ from a file of one row
  # group: rows and batches, as Hashes and as Arrays, and column by column.
  def assert_reads(expected, reader, message = nil)
    names = expected.keys

    assert_equal hashes_of(expected), reader.each_row(columns: names).to_a, "#{message} hash rows"
    assert_equal expected.values.transpose, reader.each_row(as: :array, columns: names).to_a, "#{message} array rows"
    assert_equal [expected], reader.each_batch(columns: names).to_a, "#{message} hash batches"
    assert_equal [expected.values], reader.each_batch(as: :array, columns: names).to_a, "#{message} array batches"
    names.each { |name| assert_equal expected[name], reader.column(name).to_a, "#{message} column #{name}" }
  end

  # The value at the bottom of a cell that is one container inside
  # another all the way down, and how many containers it sits in.
  def core(cell, levels = 0)
    case cell
    when Hash then core(cell.values.first, levels + 1)
    when Array then core(cell.first, levels + 1)
    else [levels, cell]
    end
  end

  # --- every nested type, every way of reading -------------------------

  def test_every_nested_type_reads_in_rows_batches_and_columns
    nested { |f| assert_reads NESTED, f }
  end

  def test_batches_are_cut_inside_lists_maps_and_structs
    batches = nested { |f| f.each_batch(size: 4, columns: NESTED_COLUMNS).to_a }

    assert_equal [4, 2], batches.map { |cols| cols["id"].size }
    assert_equal NESTED, NESTED_COLUMNS.to_h { |name| [name, batches.flat_map { |cols| cols.fetch(name) }] }
    assert_equal NESTED_ROWS, nested { |f| f.each_batch(size: 1, as: :array, columns: NESTED_COLUMNS).flat_map(&:transpose) }
  end

  def test_enumerators_of_nested_columns
    nested do |f|
      rows = f.each_row(columns: %w[list map])

      assert_equal 6, rows.size
      assert_equal({ "list" => [1, nil, 3], "map" => { "a" => 1, "b" => nil } }, rows.next)
      assert_equal({ "list" => nil, "map" => nil }, rows.next)
      assert_equal({ "list" => [], "map" => {} }, rows.peek)
      assert_equal 2, f.each_batch(size: 4, columns: ["deep"]).size
      structs = f.each_row(as: :array, columns: ["struct"]).lazy.map(&:first)
      assert_equal [{ "x" => 6, "s" => "f" }], structs.select { |cell| cell && cell["x"] == 6 }.first(1)
    end
  end

  # --- lists -----------------------------------------------------------

  def test_list_of_integers_with_null_elements_a_null_list_and_an_empty_one
    lists = nested { |f| f.column("list").to_a }

    assert_equal [[1, nil, 3], nil, [], [4], [5, 6], [nil]], lists
    assert_equal [Array, NilClass, Array, Array, Array, Array], lists.map(&:class)
    assert_equal [3, nil, 0, 1, 2, 1], lists.map { |list| list&.size }
  end

  def test_list_of_strings
    lists = nested { |f| f.each_row(columns: ["list_str"]).map { |row| row["list_str"] } }

    assert_equal [["a", nil], nil, [], ["bc", ""], ["d"], %w[e f g]], lists
    strings = lists.compact.flatten.compact
    assert_equal ["a", "bc", "", "d", "e", "f", "g"], strings
    assert strings.all?(&:frozen?)
    assert_equal [Encoding::UTF_8], strings.map(&:encoding).uniq
  end

  def test_list_of_lists_with_nulls_at_both_levels
    lists = nested { |f| f.each_batch(as: :array, columns: ["list_list"]).to_a }

    assert_equal [[[[["a", nil], nil, []], nil, [], [["b"]], [[], %w[c d]], [nil]]]], lists
  end

  def test_lists_are_fresh_and_unfrozen_every_time
    first, second = nested { |f| Array.new(2) { f.column("list_list").to_a } }

    refute_predicate first[0], :frozen?
    refute_predicate first[0][0], :frozen?
    first[0][0] << "more"
    first[2] << "filled"

    assert_equal [["a", nil], nil, []], second[0]
    assert_equal [], second[2]
    refute_same first[2], second[2]
  end

  # Row 2 of every list column is empty, and so is the last element of row
  # 0 of list_list: each one is an Array of its own.
  def test_empty_lists_are_separate_objects
    rows = nested { |f| f.each_row(as: :array, columns: %w[list list_str list_list]).to_a }
    empties = [*rows[2], rows[0][2][2]]

    assert_equal [[], [], [], []], empties
    assert_equal 4, empties.map(&:object_id).uniq.size
  end

  # v2_zstd.parquet: 23 rows; tags is nil when i % 4 == 3, else
  # Array.new(i % 4) { |k| "t#{i}-#{k}" }, in three data pages.
  def test_lists_across_data_pages
    expected = (0...23).map { |i| i % 4 == 3 ? nil : Array.new(i % 4) { |k| "t#{i}-#{k}" } }

    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      assert_equal expected, f.column("tags").to_a
      assert_equal expected.zip(0...23), f.each_row(as: :array, columns: %w[tags id]).to_a
      assert_equal expected.each_slice(5).to_a, f.each_batch(size: 5, columns: ["tags"]).map { |cols| cols["tags"] }
      assert_equal [0, nil, "alpha", true, []], f.each_row(as: :array).first
      assert_equal [22, "s22", "gamma", true, %w[t22-0 t22-1]], f.each_row(as: :array).to_a.last
      assert_equal 5, f.column("tags").to_a.count(&:nil?)
    end
  end

  # --- maps ------------------------------------------------------------

  def test_map_with_string_keys_null_values_a_null_map_and_an_empty_one
    maps = nested { |f| f.column("map").to_a }

    assert_equal [{ "a" => 1, "b" => nil }, nil, {}, { "c" => 3 }, { "k" => 2 }, { "x" => 10, "y" => 20, "z" => 30 }],
                 maps
    assert_equal [Hash, NilClass, Hash, Hash, Hash, Hash], maps.map(&:class)
    assert_equal %w[x y z], maps[5].keys
    assert maps.compact.flat_map(&:keys).all? { |key| key.frozen? && key.encoding == Encoding::UTF_8 }
  end

  def test_map_keys_keep_their_own_type
    maps = nested { |f| f.each_row(columns: ["map_int"]).map { |row| row["map_int"] } }

    assert_equal [{ 1 => "one", 2 => nil }, nil, {}, { -5 => "neg" }, { 9_223_372_036_854_775_807 => "max" },
                  { 0 => "zero", 1 => "uno" }], maps
    assert_equal [Integer], maps.compact.flat_map(&:keys).map(&:class).uniq
    assert_equal [0, 1], maps[5].keys
    assert_equal "max", maps[4][(2**63) - 1]
  end

  # Row 4 of `map` stores the key "k" twice, with the values 1 and then 2.
  def test_a_key_stored_twice_keeps_its_last_value
    nested do |f|
      assert_equal({ "k" => 2 }, f.column("map").to_a[4])
      assert_equal [{ "k" => 2 }], f.each_row(as: :array, columns: ["map"], offset: 4, limit: 1).first
      assert_equal [{ "k" => 2 }], f.each_batch(columns: ["map"], offset: 4, limit: 1).first["map"]
    end
  end

  # map_dup_keys.parquet, written by pyarrow: one row, a map<string,
  # string> that stores "k" => "a" and then "k" => "b".
  def test_a_duplicate_key_written_by_pyarrow_keeps_its_last_value
    Parket.open(fixture("pyarrow", "map_dup_keys.parquet")) do |f|
      assert_reads({ "c" => [{ "k" => "b" }] }, f)
      assert_equal 1, f.column("c").to_a[0].size
    end
  end

  # With room for one pair at a time, the two "k" entries are inserted by
  # separate calls: the second has to replace the first, not join it.
  def test_a_duplicate_key_keeps_its_last_value_however_the_map_is_cut
    [1, 2, 3, 4].each do |slots|
      with_nested_chunk(slots) do
        Parket.open(fixture("pyarrow", "map_dup_keys.parquet")) do |f|
          assert_equal [{ "c" => { "k" => "b" } }], f.each_row.to_a, "slots: #{slots}"
        end
        nested { |f| assert_equal NESTED["map"], f.column("map").to_a, "slots: #{slots}" }
      end
    end
  end

  # --- maps whose keys Ruby hashes by calling a method -----------------

  DAY_ZERO = Date.new(1970, 1, 1)

  # A map<date, int32> column "m": row r has `sizes[r]` pairs, whose keys
  # are the days 1000 r, 1000 r + 1 and so on after 1970-01-01, and
  # whose values are 10 r, 10 r + 1 and so on.
  def dated_maps(sizes)
    maps = sizes.each_with_index.map do |size, row|
      Array.new(size) { |index| [[(row * 1000) + index].pack("l<"), (row * 10) + index] }
    end
    Handmade.map_file(maps, key_type: Handmade::INT32, key_converted: Handmade::DATE)
  end

  def dated_map(size, row)
    Array.new(size) { |index| [DAY_ZERO + (row * 1000) + index, (row * 10) + index] }.to_h
  end

  # Maps of 100, 20, 33, 1, 0 and 17 pairs: more than the 32 that are
  # converted at a time, and fewer. A Date is a key that Ruby asks for
  # its `hash`, so these go into their Hash one pair at a time; see
  # test_a_date_hash_that_returns_twice_does_not_corrupt_a_map.
  def test_map_with_date_keys_of_every_size
    sizes = [100, 20, 33, 1, 0, 17]
    expected = sizes.each_with_index.map { |size, row| dated_map(size, row) }

    [0, 4].each do |threads|
      Parket.open(StringIO.new(dated_maps(sizes)), threads:) do |f|
        assert_equal "m: map<date, int32> not null", f.schema.to_s
        assert_equal expected, f.column("m").to_a
        assert_equal expected.map(&:keys), f.column("m").to_a.map(&:keys)
        assert_equal expected.map { |map| { "m" => map } }, f.each_row.to_a
        assert_equal expected.each_slice(4).map { |maps| [maps] }, f.each_batch(size: 4, as: :array).to_a
        assert_equal expected.drop(2), f.column("m", offset: 2).to_a
      end
    end
    [1, 2, 5, 64].each do |slots|
      with_nested_chunk(slots) do
        Parket.open(StringIO.new(dated_maps(sizes))) { |f| assert_equal expected, f.column("m").to_a, "slots: #{slots}" }
      end
    end
  end

  # ARGV: handmade.rb, a mode, and how often to call the continuation.
  #
  # The first of 400 rows is a map of 100 dates and the others hold one
  # date each. `Date#hash` is wrapped so that its third call, which is
  # for the third key of the first map, takes a continuation. That is
  # then called again: with "batch" from later calls of `hash` while the
  # same batch is converted, and with "after" once the scan has
  # returned.
  DATE_HASH_RETURNS_TWICE = <<~'RUBY'
    require "continuation"
    require "parket"
    require "stringio"
    require ARGV[0]

    mode = ARGV[1]
    again = Integer(ARGV[2])
    $calls = 0
    $jumps = 0
    Date.prepend(Module.new do
      define_method(:hash) do
        $calls += 1
        callcc { |continuation| $taken = continuation } if $calls == 3 && $taken.nil?
        if mode == "batch" && $jumps < again && $calls == 150 * ($jumps + 1)
          $jumps += 1
          $taken.call
        end
        super()
      end
    end)

    maps = Array.new(400) { |row| Array.new(row.zero? ? 100 : 1) { |index| [[(row * 1000) + index].pack("l<"), index] } }
    bytes = Handmade.map_file(maps, key_type: Handmade::INT32, key_converted: Handmade::DATE)
    first = nil
    errors = []
    begin
      Parket.open(StringIO.new(bytes), threads: 0) do |f|
        f.each_row { |row| first ||= row["m"] }
      end
    rescue RuntimeError => e
      errors << e.message
    end
    if mode == "after" && $jumps < again
      $jumps += 1
      $taken.call
    end
    GC.start
    first.rehash
    puts "#{$jumps} jumps; the first map has #{first.size} pairs and #{first.keys.uniq.size} keys, its last #{first.keys.last}"
    # Not Hash#inspect, which Ruby 3.4 changed: this prints as 3.4 does.
    counts = errors.tally.map { |message, count| "#{message.inspect} => #{count}" }
    puts "errors: {#{counts.join(", ")}}"
  RUBY

  def date_hash_returns_twice(mode, again, **options)
    output, status = run_ruby_within(120, DATE_HASH_RETURNS_TWICE, File.expand_path("handmade.rb", __dir__), mode, again,
                                     **options)

    assert_predicate status, :success?, output
    output
  end

  # A method can return twice, and `hash` is a method. Ruby's call for
  # inserting many pairs at once makes room for them once and then writes
  # each without looking again, after calling `hash` on its key; a second
  # return from that call, once the Hash was complete, wrote the pairs
  # that were still to come past the end of the Hash's table. The process
  # then died in a later GC, or the map came out a pair short. Now the
  # second return sets pairs that are already there.
  def test_a_date_hash_that_returns_twice_does_not_corrupt_a_map
    whole = "the first map has 100 pairs and 100 keys, its last 1970-04-10"

    assert_equal "0 jumps; #{whole}\nerrors: {}\n", date_hash_returns_twice("batch", 0)
    # Within its batch a continuation resumes the scan, as for a block.
    assert_equal "8 jumps; #{whole}\nerrors: {}\n", date_hash_returns_twice("batch", 8)
    # After the scan it finds its batch gone, and is told so each time.
    assert_equal "8 jumps; #{whole}\n" \
                 "errors: {\"scan re-entered through a continuation after it moved on\" => 8}\n",
                 date_hash_returns_twice("after", 8)
  end

  GUARD_MALLOC = "/usr/lib/libgmalloc.dylib"

  # The same under an allocator that puts every block against a page it
  # cannot write to, where a write past the end of a Hash's table ends
  # the process on the spot. Without it the damage only showed in some
  # runs.
  def test_a_date_hash_that_returns_twice_writes_nothing_past_a_map
    skip "no Guard Malloc on this platform" unless File.exist?(GUARD_MALLOC)

    output = date_hash_returns_twice("after", 1, env: { "DYLD_INSERT_LIBRARIES" => GUARD_MALLOC })

    assert_equal ["1 jumps; the first map has 100 pairs and 100 keys, its last 1970-04-10\n",
                  "errors: {\"scan re-entered through a continuation after it moved on\" => 1}\n"],
                 output.lines.grep_v(/\AGuardMalloc/)
  end

  # --- keys that are two values to the file and one to a Hash ----------

  # A map<double, int32>: row 0 holds 0.0 => 1 and -0.0 => 2, row 1
  # holds -0.0 => 3, 0.0 => 4 and 1.5 => 5. The two zeros are different
  # keys of a Parquet map and `eql?` in Ruby, so a Hash keeps one entry
  # for them, as it does for a key the file repeats: the key that came
  # first, with the value that came last.
  def test_a_map_with_both_zeros_as_keys_keeps_one_of_them
    maps = [[[0.0, 1], [-0.0, 2]], [[-0.0, 3], [0.0, 4], [1.5, 5]]]
    bytes = Handmade.map_file(maps.map { |pairs| pairs.map { |key, value| [[key].pack("E"), value] } },
                              key_type: Handmade::DOUBLE)

    [1, 64].each do |slots|
      with_nested_chunk(slots) do
        Parket.open(StringIO.new(bytes)) do |f|
          read = f.column("m").to_a

          assert_equal "m: map<float64, int32> not null", f.schema.to_s
          # As text: 0.0 == -0.0, which would hide which of them it is.
          assert_equal [[["0.0", 2]], [["-0.0", 4], ["1.5", 5]]],
                       read.map { |map| map.map { |key, value| [key.to_s, value] } }, "slots: #{slots}"
          assert_equal read, f.each_row.map { |row| row["m"] }
          assert_equal [read], f.each_batch.map { |columns| columns["m"] }
        end
      end
    end
  end

  def test_maps_are_fresh_and_unfrozen_every_time
    first, second = nested { |f| Array.new(2) { f.column("map").to_a } }

    refute_predicate first[0], :frozen?
    first[0]["more"] = 1
    first[2]["filled"] = 2

    assert_equal({ "a" => 1, "b" => nil }, second[0])
    assert_equal({}, second[2])
  end

  # --- structs ---------------------------------------------------------

  def test_struct_with_null_fields_and_a_null_struct
    structs = nested { |f| f.column("struct").to_a }

    assert_equal [{ "x" => 1, "s" => "a" }, nil, { "x" => nil, "s" => "b" }, { "x" => 3, "s" => nil },
                  { "x" => nil, "s" => nil }, { "x" => 6, "s" => "f" }], structs
    assert_equal [Hash, NilClass, Hash, Hash, Hash, Hash], structs.map(&:class)
    assert_equal [%w[x s]], structs.compact.map(&:keys).uniq
  end

  # A struct of a struct that holds a list: a null at each of the three
  # levels, and a null and an empty list at the bottom.
  def test_struct_of_struct_of_list_with_nulls_at_every_level
    cells = nested { |f| f.each_row(columns: ["deep"]).map { |row| row["deep"] } }

    assert_equal [{ "inner" => { "n" => 1, "tags" => %w[x y] }, "flag" => true }, nil,
                  { "inner" => nil, "flag" => false }, { "inner" => { "n" => nil, "tags" => nil }, "flag" => nil },
                  { "inner" => { "n" => 5, "tags" => [] }, "flag" => true },
                  { "inner" => { "n" => 6, "tags" => [nil, "z"] }, "flag" => false }], cells
    assert_equal %w[inner flag], cells[0].keys
    assert_equal %w[n tags], cells[0]["inner"].keys
  end

  # The keys are the Strings the schema names the fields with: frozen, and
  # the same objects in every struct of every scan.
  def test_struct_keys_are_the_frozen_names_of_the_schema
    nested do |f|
      names = f.schema["struct"].children.map(&:name)
      inner = f.schema["deep"].children[0].children.map(&:name)
      rows = f.each_row(columns: %w[struct deep]).to_a
      batch = f.each_batch(columns: %w[deep struct]).first

      assert_equal %w[x s], names
      [rows[0]["struct"], rows[5]["struct"], batch["struct"][3], f.column("struct").to_a[2]].each do |struct|
        struct.keys.zip(names) { |key, name| assert_same name, key }
      end
      [rows[0]["deep"]["inner"], batch["deep"][5]["inner"]].each do |struct|
        struct.keys.zip(inner) { |key, name| assert_same name, key }
      end
      assert names.all?(&:frozen?)
      assert_equal [Encoding::UTF_8], (names + inner).map(&:encoding).uniq
    end
  end

  def test_structs_are_fresh_and_unfrozen_every_time
    first, second = nested { |f| Array.new(2) { f.each_row(columns: %w[struct deep]).to_a } }

    refute_predicate first[0]["struct"], :frozen?
    refute_predicate first[0]["deep"]["inner"], :frozen?
    first[0]["struct"]["x"] = :changed
    first[0]["deep"]["inner"]["tags"] << "more"

    assert_equal({ "x" => 1, "s" => "a" }, second[0]["struct"])
    assert_equal %w[x y], second[0]["deep"]["inner"]["tags"]
    assert_predicate second[0]["struct"]["s"], :frozen?
  end

  # A struct inside a list inside a struct inside a list. Handmade.deep
  # wraps an INT32 leaf "v", the row index, in repeated groups that hold
  # one element each: every group is a list of one struct.
  def test_struct_inside_list_inside_struct_inside_list
    Parket.open(StringIO.new(Handmade.deep(3, repeated: true))) do |f|
      assert_equal "list<struct<g: list<struct<g: list<struct<v: int32>>>>>>", f.schema["deep"].to_s
      assert_reads({ "flat" => [0, 1, 2],
                     "deep" => [[{ "g" => [{ "g" => [{ "v" => 0 }] }] }], [{ "g" => [{ "g" => [{ "v" => 1 }] }] }],
                                [{ "g" => [{ "g" => [{ "v" => 2 }] }] }]] }, f)
    end
  end

  # --- leaves inside containers ----------------------------------------

  # What a leaf is can depend on its Parquet column, not only on its Arrow
  # type: 16 bytes are a UUID if the file says so. Inside a container the
  # Parquet column is found by counting leaves, and `id` is the fourteenth
  # of nested.parquet.
  def test_uuid_inside_a_list_of_structs
    nested do |f|
      cells = f.column("list_struct").to_a

      assert_equal [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                     { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                    [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }], [nil, { "id" => nil, "n" => 5 }],
                    []], cells
      assert_equal cells, f.each_row(columns: ["list_struct"]).map { |row| row["list_struct"] }
      assert_equal cells, f.each_row.map { |row| row["list_struct"] }
      assert_equal [cells], f.each_batch(as: :array, columns: ["list_struct"]).first
      uuids = cells.flatten.compact.filter_map { |struct| struct["id"] }
      assert_equal [Encoding::UTF_8], uuids.map(&:encoding).uniq
      assert_equal [36], uuids.map(&:size).uniq
      assert uuids.all?(&:frozen?)
      # A null struct, and a struct whose UUID is null.
      assert_equal [nil, { "id" => nil, "n" => 5 }], cells[4]
    end
  end

  # The columns on either side of the UUID read as what they are: a walk
  # that lost count would hand one of them the UUID's leaf, or the UUID
  # theirs.
  def test_the_neighbours_of_a_uuid_inside_a_list_of_structs
    nested do |f|
      rows = f.each_row(as: :array, columns: %w[after list_struct deep]).to_a

      assert_equal NESTED.values_at("after", "list_struct", "deep").transpose, rows
      assert_equal [Integer], rows.flat_map { |row| row[1].to_a.compact.filter_map { |struct| struct["n"] } }.map(&:class).uniq
      assert_equal %w[x y z], rows.flat_map { |row| row[2]&.dig("inner", "tags").to_a }.compact
    end
  end

  def test_uuid_inside_a_legacy_list_and_after_it
    Parket.open(fixture("gen", "legacy_list.parquet")) do |f|
      assert_equal [[{ "id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1 },
                     { "id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil }], nil, [],
                    [{ "id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3 }]], f.column("tuples").to_a
      assert_equal %w[123e4567-e89b-12d3-a456-426614174000 00010203-0405-0607-0809-0a0b0c0d0e0f
                      550e8400-e29b-41d4-a716-446655440000 ffffffff-ffff-ffff-ffff-ffffffffffff],
                   f.column("after").to_a
      assert_equal LEGACY.values_at("after", "tuples", "bare").transpose,
                   f.each_row(as: :array, columns: %w[after tuples bare]).to_a
      uuids = f.column("tuples").to_a.compact.flatten.map { |struct| struct["id"] } + f.column("after").to_a
      assert_equal [Encoding::UTF_8], uuids.map(&:encoding).uniq
      assert uuids.all?(&:frozen?)
    end
  end

  # nested.parquet with a byte of "bc", an element of list_str, set to
  # 0xFF in the dictionary page: not UTF-8 any more. The column is
  # annotated STRING, so arrow-rs checks its bytes itself.
  def test_a_string_inside_a_list_that_is_not_utf8
    bytes = File.binread(fixture("gen", "nested.parquet"))
    at = bytes.index("\x02\x00\x00\x00bc".b)

    assert_nil bytes.index("\x02\x00\x00\x00bc".b, at + 1)
    bytes[at + 4] = "\xFF".b
    Parket.open(StringIO.new(bytes)) do |f|
      message = "encountered non UTF-8 data: invalid utf-8 sequence of 1 bytes from index 1"

      assert_equal message, assert_raises(Parket::FormatError) { f.column("list_str").to_a }.message
      assert_equal message, assert_raises(Parket::FormatError) { f.each_row { flunk } }.message
      assert_equal NESTED["list_list"], f.column("list_list").to_a
    end
  end

  # The same file with list_str's element annotated JSON instead of STRING
  # in the footer. arrow-rs reads a JSON column as strings without looking
  # at the bytes, so the check is parket's own, and it depends on finding
  # the Parquet leaf of a field inside a list: the neighbours of this one
  # are an int32 and a STRING, and taking the element for the STRING
  # would hand back a String with a broken encoding.
  def test_a_json_string_inside_a_list_that_is_not_utf8
    bytes = File.binread(fixture("gen", "nested.parquet"))
    element = "\x18\x07element\x25\x00\x4c\x1c".b
    at = bytes.index(element)
    broken = bytes.index("\x02\x00\x00\x00bc".b)

    # The first string element of the schema is that of list_str.
    assert_operator at, :<, bytes.index("\x18\x09list_list".b)
    bytes[at + 9, 4] = "\x25\x26\x4c\xcc".b
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal "list<string>", f.schema["list_str"].to_s
      assert_reads NESTED, f
      assert_equal [Encoding::UTF_8], f.column("list_str").to_a.flatten.compact.map(&:encoding).uniq
    end
    bytes[broken + 4] = "\xFF".b
    Parket.open(StringIO.new(bytes)) do |f|
      message = "a JSON column holds bytes that are not valid UTF-8"

      assert_equal message, assert_raises(Parket::FormatError) { f.column("list_str").to_a }.message
      assert_equal message, assert_raises(Parket::FormatError) { f.each_row(columns: %w[id list_str]).to_a }.message
      assert_equal message, assert_raises(Parket::FormatError) { f.each_batch(as: :array) { flunk } }.message
      assert_equal NESTED.values_at("list", "list_list", "list_struct").transpose,
                   f.each_row(as: :array, columns: %w[list list_list list_struct]).to_a
    end
  end

  # primitives.parquet with a REQUIRED group put around its last five
  # columns in the footer, and the last of them, req_str, annotated JSON:
  # a struct<str: string, bin: binary, fsb4: fixed_binary(4), req_i32:
  # int32, req_str: string> in which only the first string is checked by
  # arrow-rs. A field that was read by the leaf of the first field of
  # its struct would have the JSON bytes pass for checked ones.
  def test_a_json_string_after_a_string_in_a_struct_that_is_not_utf8
    bytes = File.binread(fixture("gen", "primitives.parquet"))
    length = bytes[-8, 4].unpack1("V")
    footer = bytes.bytesize - 8 - length
    head = "\x15\x02\x19\xfc\x12\x48\x0carrow_schema\x15\x22\x00".b
    str = "\x15\x0c\x25\x02\x18\x03str\x25\x00\x4c\x1c\x00\x00\x00".b
    req_str = "\x15\x0c\x25\x00\x18\x07req_str\x25\x00\x4c\x1c\x00\x00\x00".b
    values = ("a".."h").map { |value| "\x01\x00\x00\x00".b + value }.join

    # The footer starts with a schema of 18 elements, the root with its
    # 17 children first; the dictionary of req_str is its eight values.
    assert_equal footer, bytes.index(head)
    assert_operator bytes.index(str), :>, footer
    assert_nil bytes.index(values, bytes.index(values) + 1)
    bytes[bytes.index(req_str) + 13, 4] = "\x25\x26\x4c\xcc".b
    bytes[bytes.index(str), 0] = "\x35\x00\x18\x01g\x15\x0a\x00".b
    bytes[footer, head.bytesize] = "\x15\x02\x19\xfc\x13\x48\x0carrow_schema\x15\x1a\x00".b
    bytes[-8, 4] = [length + 8].pack("V")
    Parket.open(StringIO.new(bytes)) do |f|
      assert_equal "struct<str: string, bin: binary, fsb4: fixed_binary(4), req_i32: int32, req_str: string>",
                   f.schema["g"].to_s
      assert_equal 13, f.schema.size
      structs = [{ "str" => "", "bin" => "".b, "fsb4" => "abcd".b, "req_i32" => 1, "req_str" => "a" },
                 { "str" => "héllo 🦀", "bin" => "\xFF\x00\xFE".b, "fsb4" => "\x00\xFF\x01\x02".b, "req_i32" => -2,
                   "req_str" => "b" },
                 { "str" => nil, "bin" => nil, "fsb4" => nil, "req_i32" => 3, "req_str" => "c" }]

      assert_equal structs, f.column("g", limit: 3).to_a
      assert_equal structs.zip([0.1, 1.7976931348623157e+308, nil]),
                   f.each_row(as: :array, columns: %w[g f64], limit: 3).to_a
      assert_equal [{ "g" => structs }], f.each_batch(columns: ["g"], limit: 3).to_a
      assert_equal structs[0], f.each_row.first["g"]
      assert_equal [Encoding::UTF_8, Encoding::ASCII_8BIT, Encoding::ASCII_8BIT, Encoding::UTF_8],
                   f.column("g").to_a[1].values_at("str", "bin", "fsb4", "req_str").map(&:encoding)
    end
    bytes[bytes.index(values) + 4] = "\xFF".b
    Parket.open(StringIO.new(bytes)) do |f|
      message = "a JSON column holds bytes that are not valid UTF-8"

      assert_equal message, assert_raises(Parket::FormatError) { f.column("g").to_a }.message
      assert_equal message, assert_raises(Parket::FormatError) { f.each_row(columns: ["g"]) { flunk } }.message
      assert_equal message, assert_raises(Parket::FormatError) { f.each_batch(as: :array).to_a }.message
      assert_equal [0.1, 1.7976931348623157e+308], f.column("f64", limit: 2).to_a
    end
  end

  # --- the layouts that predate the standard LIST ----------------------

  def test_legacy_list_layouts_read_as_arrow_maps_them
    Parket.open(fixture("gen", "legacy_list.parquet")) do |f|
      assert_equal ["int32", "list<int32>", "list<struct<id: uuid, n: int32>>", "list<struct<s: string>>",
                    "list<int32>", "uuid"], f.schema.map(&:to_s)
      assert_reads LEGACY, f
      assert_equal hashes_of(LEGACY), f.each_row.to_a
      assert_equal [LEGACY.values], f.each_batch(as: :array).to_a
    end
  end

  # complex.parquet, written by DuckDB: one row. Its map_col is a group of
  # one field, not a Parquet MAP, so it is a struct.
  def test_the_parquet_ruby_complex_fixture
    Parket.open(fixture("parquet-ruby", "complex.parquet")) do |f|
      assert_reads({ "id" => [1], "int_array" => [[1, 2, 3]], "map_col" => [{ "key" => "value" }],
                     "struct_col" => [{ "nested" => { "field" => 42 } }], "nullable_col" => [nil] }, f)
      assert_equal [{ "id" => 1, "int_array" => [1, 2, 3], "map_col" => { "key" => "value" },
                      "struct_col" => { "nested" => { "field" => 42 } }, "nullable_col" => nil }], f.each_row.to_a
      assert_equal [[[1], [[1, 2, 3]], [{ "key" => "value" }], [{ "nested" => { "field" => 42 } }], [nil]]],
                   f.each_batch(as: :array).to_a
    end
  end

  # --- several row groups ----------------------------------------------

  # Stateless splitmix64 of (column, row), as test/fixtures/gen/README.md
  # defines it: it decides the nulls of nested_rg.parquet.
  def h(col, row)
    mask = 0xFFFF_FFFF_FFFF_FFFF
    z = (row + (col * 0x9E3779B97F4A7C15) + 0x9E3779B97F4A7C15) & mask
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & mask
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & mask
    z ^ (z >> 31)
  end

  # nested_rg.parquet: 60 rows in four row groups of 15. A nested cell is
  # nil when h(col, i) % 100 < 10, with col 1 for tags, 2 for nums, 3 for
  # point and 4 for attrs.
  def nested_rg_row(row)
    [row,
     h(1, row) % 100 < 10 ? nil : Array.new(row % 4) { |k| CATS[(row + k) % 5] },
     h(2, row) % 100 < 10 ? nil : Array.new(h(20, row) % 6) { |k| (row * 10) + k },
     h(3, row) % 100 < 10 ? nil : { "x" => row * 0.5, "y" => -row.to_f, "label" => CATS[row % 5] },
     h(4, row) % 100 < 10 ? nil : (0...(row % 3)).to_h { |k| ["k#{k}", (row % 1000) + k] }]
  end

  RG_COLUMNS = %w[id tags nums point attrs].freeze

  def test_rows_across_row_groups
    rows = nested_rg { |f| f.each_row(as: :array).to_a }

    assert_equal 60, rows.size
    assert_equal [0, nil, [0, 1, 2], { "x" => 0.0, "y" => -0.0, "label" => "alpha" }, {}], rows[0]
    assert_equal [1, ["beta"], [10, 11, 12, 13], { "x" => 0.5, "y" => -1.0, "label" => "beta" }, { "k0" => 1 }], rows[1]
    assert_equal [2, %w[gamma delta], [20, 21, 22, 23, 24], { "x" => 1.0, "y" => -2.0, "label" => "gamma" },
                  { "k0" => 2, "k1" => 3 }], rows[2]
    assert_equal [59, %w[epsilon alpha beta], [590, 591, 592, 593], { "x" => 29.5, "y" => -59.0, "label" => "epsilon" },
                  { "k0" => 59, "k1" => 60 }], rows[59]
    assert_equal (0...60).map { |row| nested_rg_row(row) }, rows
    assert_equal [0, 9, 6, 7, 9], rows.transpose.map { |column| column.count(&:nil?) }
    # 0.0 == -0.0, so the sign of row 0's y is asserted on its own.
    assert_equal(-Float::INFINITY, 1 / rows[0][3]["y"])
    assert_equal (0...60).map { |row| RG_COLUMNS.zip(nested_rg_row(row)).to_h }, nested_rg { |f| f.each_row.to_a }
  end

  def test_batches_across_row_groups
    nested_rg do |f|
      batches = f.each_batch(size: 8).to_a

      assert_equal [8, 7] * 4, batches.map { |cols| cols["id"].size }
      assert_equal (0...60).map { |row| nested_rg_row(row) }, batches.flat_map { |cols| cols.values.transpose }
      assert_equal (0...60).map { |row| nested_rg_row(row) },
                   f.each_batch(as: :array).flat_map(&:transpose)
      assert_equal [15] * 4, f.each_batch(as: :array).map { |cols| cols[3].size }
    end
  end

  def test_columns_across_row_groups
    nested_rg do |f|
      RG_COLUMNS.each_with_index do |name, position|
        assert_equal (0...60).map { |row| nested_rg_row(row)[position] }, f.column(name).to_a, name
      end
    end
  end

  def test_row_groups_in_the_order_asked_for
    nested_rg do |f|
      rows = [*30...45, *0...15].map { |row| nested_rg_row(row).values_at(4, 1) }

      assert_equal rows, f.each_row(as: :array, columns: %w[attrs tags], row_groups: [2, 0]).to_a
      assert_equal rows, f.each_batch(as: :array, columns: %w[attrs tags], row_groups: [2, 0]).flat_map(&:transpose)
      assert_equal rows.map(&:first), f.column("attrs", row_groups: [2, 0]).to_a
    end
  end

  # --- offset and limit: arrays that do not start at their first value --

  # Every offset with every limit. A scan that starts inside a row group
  # gets arrays whose first list does not start at the first value.
  def test_every_offset_and_limit_of_a_small_file
    nested do |f|
      (0..6).to_a.product([0, 1, 2, 5, 6, nil]).each do |offset, limit|
        expected = limit ? NESTED_ROWS.drop(offset).first(limit) : NESTED_ROWS.drop(offset)
        options = { columns: NESTED_COLUMNS, offset:, limit: }

        assert_equal expected, f.each_row(as: :array, **options).to_a, options.inspect
        assert_equal expected, f.each_batch(as: :array, **options).flat_map(&:transpose), options.inspect
        assert_equal expected, f.each_batch(as: :array, size: 2, **options).flat_map(&:transpose), options.inspect
      end
    end
  end

  def test_columns_with_offset_and_limit
    nested do |f|
      NESTED.each do |name, cells|
        assert_equal cells[3, 2], f.column(name, offset: 3, limit: 2).to_a, name
        assert_equal cells[5, 1], f.column(name, offset: 5).to_a, name
      end
    end
  end

  def test_offset_and_limit_across_row_groups
    all = (0...60).map { |row| nested_rg_row(row) }

    nested_rg do |f|
      [[0, 60], [1, 1], [7, 10], [13, 20], [14, 1], [15, 15], [29, 2], [44, 100], [59, 1], [60, 5]].each do |offset, limit|
        expected = all.drop(offset).first(limit)

        assert_equal expected, f.each_row(as: :array, offset:, limit:).to_a, "offset #{offset}, limit #{limit}"
        assert_equal expected, f.each_batch(as: :array, size: 4, offset:, limit:).flat_map(&:transpose),
                     "offset #{offset}, limit #{limit}"
        assert_equal expected.map { |row| row[4] }, f.column("attrs", offset:, limit:).to_a
      end
      # Row group 3 is rows 45 to 59 and row group 1 rows 15 to 29.
      assert_equal all.values_at(*50...60, *15...20),
                   f.each_row(as: :array, row_groups: [3, 1], offset: 5, limit: 15).to_a
    end
  end

  # v2_zstd.parquet: the list column has three data pages, so these
  # offsets land inside a page and on the edge of one.
  def test_offsets_inside_and_between_data_pages
    expected = (0...23).map { |i| [i, i % 4 == 3 ? nil : Array.new(i % 4) { |k| "t#{i}-#{k}" }] }

    Parket.open(fixture("gen", "v2_zstd.parquet")) do |f|
      (0..23).each do |offset|
        assert_equal expected.drop(offset).first(4), f.each_row(as: :array, columns: %w[id tags], offset:, limit: 4).to_a,
                     "offset #{offset}"
        assert_equal expected.drop(offset).map(&:last), f.column("tags", offset:).to_a, "offset #{offset}"
      end
    end
  end

  # --- every shape of the loops ----------------------------------------

  # Ten columns are 20 slots a Hash row: 1024 slots hold all six rows,
  # 40 hold two, 20 one, so that every chunk after the first starts inside
  # the batch, and 4 hold none.
  def test_rows_in_every_shape_of_the_row_loop
    [1024, 40, 20, 4].each do |slots|
      with_row_scratch(slots) do
        nested do |f|
          assert_equal hashes_of(NESTED), f.each_row(columns: NESTED_COLUMNS).to_a, "slots: #{slots}"
          assert_equal NESTED_ROWS, f.each_row(as: :array, columns: NESTED_COLUMNS).to_a, "slots: #{slots}"
        end
      end
    end
  end

  # A chunk of one, two or three slots is too small for most lists and
  # maps of the fixtures and for every struct, which then take the paths
  # of a list longer than 64 elements, a map of more than 32 entries and
  # a struct of more than 32 fields. Five slots hold a struct of two
  # fields and nothing more; 64 is the real size.
  def test_every_chunk_size_reads_the_same_values
    [1, 2, 3, 4, 5, 7, 64].each do |slots|
      with_nested_chunk(slots) do
        nested { |f| assert_reads NESTED, f, "slots: #{slots}," }
        Parket.open(fixture("gen", "legacy_list.parquet")) { |f| assert_reads LEGACY, f, "slots: #{slots}," }
        nested_rg do |f|
          assert_equal (0...60).map { |row| nested_rg_row(row) }, f.each_row(as: :array).to_a, "slots: #{slots}"
          assert_equal (0...60).map { |row| nested_rg_row(row) }, f.each_batch(as: :array, size: 7).flat_map(&:transpose),
                       "slots: #{slots}"
        end
      end
    end
  end

  def test_small_chunks_and_small_row_scratch_together
    with_nested_chunk(2) do
      with_row_scratch(20) do
        nested { |f| assert_equal hashes_of(NESTED), f.each_row(columns: NESTED_COLUMNS).to_a }
      end
      with_row_scratch(2) do
        nested { |f| assert_equal NESTED_ROWS, f.each_row(as: :array, columns: NESTED_COLUMNS).to_a }
      end
    end
  end

  def test_the_chunk_setting_is_kept_between_one_and_its_real_size
    assert_equal 64, Parket.__send__(:_nested_chunk, 1000)
    assert_equal 64, Parket.__send__(:_nested_chunk, 0)
    assert_equal 1, Parket.__send__(:_nested_chunk, 64)
    assert_equal 64, Parket.__send__(:_nested_chunk, 64)
    refute_respond_to Parket, :_nested_chunk
  ensure
    Parket.__send__(:_nested_chunk, 64)
  end

  # Four lists of one struct each around the leaf, in a file of 200 rows:
  # more values than a chunk holds, at every level.
  def test_more_rows_than_a_chunk_holds_at_every_level
    Parket.open(StringIO.new(Handmade.deep(4, repeated: true, rows: 200))) do |f|
      expected = (0...200).map { |row| [{ "g" => [{ "g" => [{ "g" => [{ "v" => row }] }] }] }] }

      assert_equal expected, f.column("deep").to_a
      assert_equal expected.zip(0...200), f.each_row(as: :array, columns: %w[deep flat]).to_a
      assert_equal expected.each_slice(128).to_a, f.each_batch(size: 128, columns: ["deep"]).map { |cols| cols["deep"] }
      assert_equal expected[150, 7], f.column("deep", offset: 150, limit: 7).to_a
    end
  end

  # --- what cannot be read ---------------------------------------------

  # Handmade.deep(32, repeated: true) is 32 lists of one struct each
  # around its leaf: 64 containers, the most a column may nest.
  def test_a_column_nested_64_deep_is_read
    Parket.open(StringIO.new(Handmade.deep(32, repeated: true))) do |f|
      cells = f.column("deep").to_a

      assert_equal [[64, 0], [64, 1], [64, 2]], cells.map { |cell| core(cell) }
      assert_equal cells, f.each_row(columns: ["deep"]).map { |row| row["deep"] }
      assert_equal [cells], f.each_batch(as: :array, columns: ["deep"]).first
      assert_equal 3, f.each_row(columns: ["deep"]).size
    end
    Parket.open(StringIO.new(Handmade.deep(63))) do |f|
      assert_equal [[63, 0], [63, 1], [63, 2]], f.each_row(as: :array, columns: ["deep"]).map { |row| core(row[0]) }
    end
  end

  def test_a_column_nested_deeper_than_64_is_refused_when_it_is_selected
    Parket.open(StringIO.new(Handmade.deep(33, repeated: true))) do |f|
      message = 'column "deep" nests deeper than 64 levels, which parket cannot read; ' \
                "use columns: to read the other columns"

      assert_equal message, assert_raises(Parket::UnsupportedError) { f.each_row(columns: ["deep"]) { flunk } }.message
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.each_batch(columns: %w[flat deep]) }.message
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.column("deep").to_a }.message
      assert_equal [0, 1, 2], f.column("flat").to_a
      assert_equal [{ "flat" => 0 }, { "flat" => 1 }, { "flat" => 2 }], f.each_row(columns: ["flat"]).to_a
    end
  end

  # nested.parquet with the name of struct.s changed to "x" in its footer:
  # a struct<x: int32, x: string>. A Hash would hold one of the two.
  def test_a_struct_with_two_fields_of_one_name_is_refused_when_it_is_selected
    bytes = File.binread(fixture("gen", "nested.parquet"))
    name = "\x18\x01s".b
    at = bytes.index(name)

    assert_nil bytes.index(name, at + 1)
    bytes[at + 2] = "x"
    Parket.open(StringIO.new(bytes)) do |f|
      message = 'column "struct" has a struct with more than one field named "x", which a Hash cannot hold; ' \
                "use columns: to read the other columns"

      assert_equal "struct<x: int32, x: string>", f.schema["struct"].to_s
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.each_row(columns: ["struct"]) }.message
      assert_equal message,
                   assert_raises(Parket::UnsupportedError) { f.each_batch(as: :array, columns: ["struct"]) { flunk } }.message
      assert_equal message, assert_raises(Parket::UnsupportedError) { f.column("struct").to_a }.message
      assert_equal NESTED["deep"], f.column("deep").to_a
      assert_equal NESTED_ROWS.map { |row| row.values_at(0, 1, 7) }, f.each_row(as: :array, columns: %w[id list deep]).to_a
    end
  end
end
