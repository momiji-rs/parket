# frozen_string_literal: true

require "test_helper"

# The schema of a file to write: Parket::Schema.new on a Hash of column name
# to type, Parket::Field.parse, Schema#to_h, and what a writer asks a schema
# for. A type is the text Field#to_s prints, so the two are pinned to each
# other here: on every type the writer has, and on the schema of every
# fixture, which either comes back from its own text or is refused, and
# which of the two is stated per fixture.
class WriteSchemaTest < Minitest::Test
  # Every type the writer has: what Field#type is, the Parquet type it is
  # stored as (the "written" column of the type table), and the members
  # that are not nil.
  WRITABLE = {
    "boolean" => [:boolean, :boolean],
    "int8" => [:int8, :int32],
    "int16" => [:int16, :int32],
    "int32" => [:int32, :int32],
    "int64" => [:int64, :int64],
    "uint8" => [:uint8, :int32],
    "uint16" => [:uint16, :int32],
    "uint32" => [:uint32, :int32],
    "uint64" => [:uint64, :int64],
    "float32" => [:float32, :float],
    "float64" => [:float64, :double],
    "string" => [:string, :byte_array],
    "binary" => [:binary, :byte_array],
    "date" => [:date, :int32],
    "uuid" => [:uuid, :fixed_len_byte_array, { length: 16 }],
    # A decimal is stored in the narrowest type that holds its digits.
    "decimal(1, 0)" => [:decimal, :int32, { precision: 1, scale: 0 }],
    "decimal(9, 2)" => [:decimal, :int32, { precision: 9, scale: 2 }],
    "decimal(9, 9)" => [:decimal, :int32, { precision: 9, scale: 9 }],
    "decimal(10, 0)" => [:decimal, :int64, { precision: 10, scale: 0 }],
    "decimal(12, 2)" => [:decimal, :int64, { precision: 12, scale: 2 }],
    "decimal(18, 4)" => [:decimal, :int64, { precision: 18, scale: 4 }],
    "decimal(19, 0)" => [:decimal, :fixed_len_byte_array, { precision: 19, scale: 0 }],
    "decimal(38, 10)" => [:decimal, :fixed_len_byte_array, { precision: 38, scale: 10 }],
    "decimal(38, 38)" => [:decimal, :fixed_len_byte_array, { precision: 38, scale: 38 }],
    "timestamp(ms)" => [:timestamp, :int64, { unit: :ms, utc: false }],
    "timestamp(us)" => [:timestamp, :int64, { unit: :us, utc: false }],
    "timestamp(ns)" => [:timestamp, :int64, { unit: :ns, utc: false }],
    "timestamp(ms, UTC)" => [:timestamp, :int64, { unit: :ms, utc: true }],
    "timestamp(us, UTC)" => [:timestamp, :int64, { unit: :us, utc: true }],
    "timestamp(ns, UTC)" => [:timestamp, :int64, { unit: :ns, utc: true }],
    "time(ms)" => [:time, :int32, { unit: :ms }],
    "time(us)" => [:time, :int64, { unit: :us }],
    "time(ns)" => [:time, :int64, { unit: :ns }],
    "fixed_binary(1)" => [:fixed_binary, :fixed_len_byte_array, { length: 1 }],
    "fixed_binary(4)" => [:fixed_binary, :fixed_len_byte_array, { length: 4 }],
    "fixed_binary(16)" => [:fixed_binary, :fixed_len_byte_array, { length: 16 }],
    "fixed_binary(2147483647)" => [:fixed_binary, :fixed_len_byte_array, { length: 2_147_483_647 }]
  }.freeze

  UNKNOWN_TYPE = "unknown type; the types are boolean, int8, int16, int32, int64, uint8, uint16, uint32, uint64, " \
                 "float32, float64, string, binary, date, uuid, decimal(P, S), timestamp(ms|us|ns), " \
                 'timestamp(ms|us|ns, UTC), time(ms|us|ns) and fixed_binary(N), and " not null" may follow each'

  ONE_HASH = 'a schema is one Hash of column name to type, as in { "id" => "int64 not null", "name" => "string" }, ' \
             "not an Array of Hashes"

  NO_LIST = "parket cannot write list columns"

  # What becomes of the schema of each fixture when it is written out as
  # text and read back in, Schema.new(schema.to_h):
  #
  # - {}: the same schema, == to the one the file has;
  # - a Hash of column => [stored as, written as]: the same text, and those
  #   columns in another Parquet type than the file keeps them in;
  # - [class, message]: refused.
  FIXTURES = {
    "gen/codecs.parquet" => {},
    "gen/decimals.parquet" => [Parket::UnsupportedError,
                               'column "d256": "decimal(76, 38)": parket cannot write decimals of more than 38 digits'],
    "gen/dict.parquet" => {},
    "gen/dup_names.parquet" => [ArgumentError, 'column "a": more than one column has this name'],
    "gen/empty.parquet" => {},
    "gen/legacy_list.parquet" => [Parket::UnsupportedError, %(column "two_level": "list<int32>": #{NO_LIST})],
    "gen/misc.parquet" => [Parket::UnsupportedError, 'column "nothing": "null": parket cannot write null columns'],
    "gen/names.parquet" => {},
    "gen/nested.parquet" => [Parket::UnsupportedError, %(column "list": "list<int32>": #{NO_LIST})],
    "gen/nested_rg.parquet" => [Parket::UnsupportedError, %(column "tags": "list<string>": #{NO_LIST})],
    "gen/primitives.parquet" => [Parket::UnsupportedError,
                                 'column "f16": "float16": parket cannot write float16 columns'],
    "gen/readme.parquet" => {},
    "gen/rg8.parquet" => {},
    "gen/temporal.parquet" => {},
    "gen/uuid.parquet" => {},
    "gen/v2_zstd.parquet" => [Parket::UnsupportedError, %(column "tags": "list<string>": #{NO_LIST})],
    "gen/wide1000.parquet" => {},
    "parquet-ruby/3-byte-decimal.parquet" => {
      "decimal_precision_type" => %i[fixed_len_byte_array int32],
      "numeric_precision_type" => %i[fixed_len_byte_array int32]
    },
    "parquet-ruby/big-decimal.parquet" => [
      Parket::UnsupportedError,
      'column "big_decimal_value": "decimal(76, 38)": parket cannot write decimals of more than 38 digits'
    ],
    "parquet-ruby/binary.parquet" => {},
    "parquet-ruby/complex.parquet" => [Parket::UnsupportedError, %(column "int_array": "list<int32>": #{NO_LIST})],
    "parquet-ruby/data.parquet" => {},
    "parquet-ruby/decimal.parquet" => {},
    "parquet-ruby/empty_table.parquet" => {},
    "parquet-ruby/numeric.parquet" => {},
    "parquet-ruby/repack_mixed_codecs.parquet" => {},
    "parquet-ruby/repack_no_kv_metadata.parquet" => {},
    "parquet-ruby/repack_no_page_index.parquet" => {},
    "parquet-ruby/repack_pandas_kv_metadata.parquet" => {},
    "parquet-ruby/repack_zero_row_group.parquet" => {},
    "parquet-ruby/repeated_cols.parquet" => {},
    # ID_538 is a decimal(38, 0), which stays in bytes.
    "parquet-ruby/snowflake_export.parquet" => { "BALANCE_PRECISE_542" => %i[fixed_len_byte_array int64] },
    "parquet-ruby/uuid.parquet" => {},
    "pyarrow/dictionary_int.parquet" => {},
    "pyarrow/dictionary_string.parquet" => {},
    "pyarrow/large_string.parquet" => {},
    "pyarrow/map_dup_keys.parquet" => [Parket::UnsupportedError,
                                       'column "c": "map<string, string>": parket cannot write map columns'],
    "pyarrow/null_type.parquet" => [Parket::UnsupportedError, 'column "c": "null": parket cannot write null columns'],
    "pyarrow/string_view.parquet" => {},
    "pyarrow/ts_int96.parquet" => { "c" => %i[int96 int64] }
  }.freeze

  # Builds the expected Field. Comparing whole Fields checks every
  # attribute at once, including the ones a leaf leaves nil.
  def field(name, type, physical_type = nil, nullable: true, precision: nil, scale: nil, unit: nil,
            utc: nil, length: nil, children: [])
    Parket::Field.new(name:, type:, nullable:, physical_type:, precision:, scale:, unit:, utc:,
                      length:, children:)
  end

  def schema_of(name)
    Parket.open(fixture(name), &:schema)
  end

  # The message of the ArgumentError that Schema.new raises for +columns+.
  def refusal(columns, error = ArgumentError)
    assert_raises(error, columns.inspect) { Parket::Schema.new(columns) }.message
  end

  # A schema of every writable type, every other column required.
  def every_type
    WRITABLE.keys.each_with_index.to_h { |text, index| ["c#{index}", index.odd? ? "#{text} not null" : text] }
  end

  # --- every writable type ---------------------------------------------

  def test_every_writable_type_parses
    WRITABLE.each do |text, (type, physical_type, members)|
      members ||= {}

      assert_equal field("c", type, physical_type, **members), Parket::Field.parse("c", text), text
      assert_equal field("c", type, physical_type, nullable: false, **members),
                   Parket::Field.parse("c", "#{text} not null"), text
      assert_equal text, Parket::Field.parse("c", text).to_s
      assert_equal text, Parket::Field.parse("c", "#{text} not null").to_s
    end
  end

  def test_a_name_and_a_type_are_a_string_or_a_symbol
    expected = field("amount", :decimal, :int64, nullable: false, precision: 12, scale: 2)

    assert_equal expected, Parket::Field.parse("amount", "decimal(12, 2) not null")
    assert_equal expected, Parket::Field.parse(:amount, "decimal(12, 2) not null")
    assert_equal expected, Parket::Field.parse("amount", :"decimal(12, 2) not null")
    assert_equal expected, Parket::Field.parse(:amount, :"decimal(12, 2) not null")
    WRITABLE.each do |text, (type, physical_type, members)|
      assert_equal field("c", type, physical_type, **members || {}), Parket::Field.parse(:c, text.to_sym), text
    end
  end

  def test_the_space_after_a_comma_is_optional
    schema = Parket::Schema.new(a: "decimal(12,2)", b: "decimal(12,   2) not null", c: "timestamp(us,UTC)",
                                d: "timestamp(ns,  UTC) not null")

    assert_equal [field("a", :decimal, :int64, precision: 12, scale: 2),
                  field("b", :decimal, :int64, nullable: false, precision: 12, scale: 2),
                  field("c", :timestamp, :int64, unit: :us, utc: true),
                  field("d", :timestamp, :int64, nullable: false, unit: :ns, utc: true)], schema.fields
    assert_equal({ "a" => "decimal(12, 2)", "b" => "decimal(12, 2) not null", "c" => "timestamp(us, UTC)",
                   "d" => "timestamp(ns, UTC) not null" }, schema.to_h)
  end

  # --- Schema.new on a Hash --------------------------------------------

  # The schema of the issue's acceptance scenario.
  def test_a_schema_from_a_hash
    schema = Parket::Schema.new(id: "int64 not null", "user_id" => "int32 not null", state: :string,
                                amount: "decimal(12, 2)", "currency" => :string, paid_at: "timestamp(us, UTC)")

    assert_equal [
      field("id", :int64, :int64, nullable: false),
      field("user_id", :int32, :int32, nullable: false),
      field("state", :string, :byte_array),
      field("amount", :decimal, :int64, precision: 12, scale: 2),
      field("currency", :string, :byte_array),
      field("paid_at", :timestamp, :int64, unit: :us, utc: true)
    ], schema.fields
    assert_equal %w[id user_id state amount currency paid_at], schema.names
    assert_equal 6, schema.size
    assert_equal field("amount", :decimal, :int64, precision: 12, scale: 2), schema[:amount]
    assert_equal field("user_id", :int32, :int32, nullable: false), schema.fetch("user_id")
    assert_equal field("paid_at", :timestamp, :int64, unit: :us, utc: true), schema[-1]
    assert schema.key?(:currency)
    refute schema.key?("nope")
    assert_equal "id: int64 not null\nuser_id: int32 not null\nstate: string\namount: decimal(12, 2)\n" \
                 "currency: string\npaid_at: timestamp(us, UTC)", schema.to_s
    assert_equal "#<Parket::Schema id: int64, user_id: int32, state: string, amount: decimal(12, 2), " \
                 "currency: string, paid_at: timestamp(us, UTC)>", schema.inspect
  end

  def test_to_h
    schema = Parket::Schema.new(id: "int64 not null", "user_id" => "int32 not null", state: :string,
                                amount: "decimal(12, 2)", "currency" => :string, paid_at: "timestamp(us, UTC)")
    expected = { "id" => "int64 not null", "user_id" => "int32 not null", "state" => "string",
                 "amount" => "decimal(12, 2)", "currency" => "string", "paid_at" => "timestamp(us, UTC)" }

    assert_equal expected, schema.to_h
    assert_equal expected.keys, schema.to_h.keys
    # A Hash of the caller's own each time, which it may change.
    refute_same schema.to_h, schema.to_h
    refute_predicate schema.to_h, :frozen?
  end

  # Enumerable#to_h, which a Schema had before it had one of its own.
  def test_to_h_with_a_block_is_still_enumerables
    schema = Parket::Schema.new(id: "int64 not null", name: :string)

    assert_equal({ "id" => :int64, "name" => :string }, schema.to_h { |column| [column.name, column.type] })
    # Also where two columns have one name, and the last of them stays.
    assert_equal({ "a" => :string, "b" => :string },
                 schema_of("gen/dup_names.parquet").to_h { |column| [column.name, column.type] })
  end

  def test_every_writable_type_round_trips_by_to_h
    schema = Parket::Schema.new(every_type)

    assert_equal every_type, schema.to_h
    assert_equal schema.to_h, Parket::Schema.new(schema.to_h).to_h
    assert_equal schema, Parket::Schema.new(schema.to_h)
    assert_equal schema.hash, Parket::Schema.new(schema.to_h).hash
    assert_equal WRITABLE.size, schema.size
  end

  # A schema made from text is the same kind of object as one a reader made.
  def test_a_schema_from_a_hash_is_frozen_all_the_way_down
    name = +"café"
    schema = Parket::Schema.new(name => :int32, id: :uuid, "plain" => "string not null")

    assert_predicate schema, :frozen?
    assert_predicate schema.fields, :frozen?
    assert_predicate schema.names, :frozen?
    assert(schema.names.all?(&:frozen?))
    assert(schema.all? { |column| column.children.frozen? })
    assert Ractor.shareable?(schema)
    # A Symbol of ASCII has a name in US-ASCII; a reader's names are UTF-8.
    assert_equal [Encoding::UTF_8] * 3, schema.names.map(&:encoding)
    assert_equal ["café", "id", "plain"], schema.names
    assert_equal Encoding::US_ASCII, :id.name.encoding
  end

  def test_the_name_of_a_field_is_not_the_callers_string
    name = +"amount"
    parsed = Parket::Field.parse(name, :int64)
    name << "_cents"

    assert_equal "amount", parsed.name
    assert_predicate parsed.name, :frozen?
    refute_predicate name, :frozen?
  end

  # --- the fixtures ----------------------------------------------------

  def test_every_fixture_is_listed
    root = FixtureHelper::FIXTURE_ROOT
    files = Dir[File.join(root, "{gen,pyarrow,parquet-ruby}", "*.parquet")].map { |path| path.delete_prefix("#{root}/") }

    assert_equal files.sort, FIXTURES.keys.sort
  end

  def test_the_schema_of_a_fixture_round_trips_by_to_h_or_is_refused
    FIXTURES.each do |name, expected|
      read = schema_of(name)
      if expected.is_a?(Array)
        error = assert_raises(expected[0], name) { Parket::Schema.new(read.to_h) }
        assert_equal expected[1], error.message, name
        next
      end

      written = Parket::Schema.new(read.to_h)

      assert_equal read.to_h, written.to_h, name
      assert_equal read.names, written.names, name
      # Only the storage of a column may differ, and only where stated.
      stored = read.zip(written).reject { |was, is| was == is }
      assert_equal expected, stored.to_h { |was, is| [was.name, [was.physical_type, is.physical_type]] }, name
      assert_equal read.map { |column| column.with(physical_type: nil) },
                   written.map { |column| column.with(physical_type: nil) }, name
      assert_equal expected.empty?, read == written, name
    end
  end

  # A type the writer lacks still has its text: it is Schema.new that
  # refuses it. to_h itself raises for one thing only, a repeated name.
  def test_to_h_of_a_schema_that_cannot_be_written
    assert_equal({ "id" => "int32 not null", "nothing" => "null", "json" => "string", "enum" => "binary",
                   "bson" => "binary", "interval" => "interval" }, schema_of("gen/misc.parquet").to_h)
    assert_equal({ "id" => "int32 not null", "two_level" => "list<int32>",
                   "tuples" => "list<struct<id: uuid, n: int32>>", "singles" => "list<struct<s: string>>",
                   "bare" => "list<int32> not null", "after" => "uuid not null" },
                 schema_of("gen/legacy_list.parquet").to_h)
    assert_equal({ "c" => "map<string, string>" }, schema_of("pyarrow/map_dup_keys.parquet").to_h)
    assert_equal({ "big_decimal_value" => "decimal(76, 38)" }, schema_of("parquet-ruby/big-decimal.parquet").to_h)

    error = assert_raises(ArgumentError) { schema_of("gen/dup_names.parquet").to_h }
    assert_equal 'column "a": more than one column has this name', error.message
  end

  def test_to_h_of_fixtures
    assert_equal({ "date" => "date", "time_ms" => "time(ms)", "time_us" => "time(us)", "time_ns" => "time(ns)",
                   "ts_ms" => "timestamp(ms)", "ts_us" => "timestamp(us)", "ts_ns" => "timestamp(ns)",
                   "ts_ms_utc" => "timestamp(ms, UTC)", "ts_us_utc" => "timestamp(us, UTC)",
                   "ts_ns_utc" => "timestamp(ns, UTC)" }, schema_of("gen/temporal.parquet").to_h)
    assert_equal({ "id" => "uuid not null", "maybe" => "uuid", "raw16" => "fixed_binary(16) not null" },
                 schema_of("gen/uuid.parquet").to_h)
    assert_equal({ "census_sync_tracking_internal_id" => "string not null", "BALANCE_PRECISE_542" => "decimal(10, 2)",
                   "BALANCE_USD_541" => "float64", "EXTRA_OBJ_550" => "string", "ID_538" => "decimal(38, 0)",
                   "IS_BOOL_540" => "boolean", "META_548" => "string", "NAME_539" => "string",
                   "SIGNUP_DATE_543" => "date", "SIGNUP_TIME_544" => "time(ms)", "TAGS_549" => "string",
                   "TS_NTZ_545" => "timestamp(ms, UTC)" }, schema_of("parquet-ruby/snowflake_export.parquet").to_h)
    assert_equal({ "c" => "timestamp(ns)" }, schema_of("pyarrow/ts_int96.parquet").to_h)
  end

  # What can be said before a file is written about `reader.schema ==
  # writer.schema`: these files are arrow-rs's, as parket's will be, and a
  # Field parsed from the text of one of their columns is the Field the
  # reader made of that column, physical type included, unless the file
  # keeps the column in a type the writer does not choose. The test on
  # files parket wrote belongs to the step that writes one.
  def test_a_parsed_field_is_the_field_a_reader_made_of_the_same_storage
    same = 0
    stored_otherwise = []
    refused = []
    FIXTURES.each_key do |name|
      schema_of(name).each do |read|
        text = read.nullable ? read.to_s : "#{read} not null"
        parsed = begin
          Parket::Field.parse(read.name, text)
        rescue Parket::UnsupportedError
          refused << text
          next
        end
        if parsed == read
          same += 1
        else
          stored_otherwise << [name, read.name, text, read.physical_type, parsed.physical_type]
        end
      end
    end

    assert_equal [
      ["parquet-ruby/3-byte-decimal.parquet", "decimal_precision_type", "decimal(5, 2)", :fixed_len_byte_array, :int32],
      ["parquet-ruby/3-byte-decimal.parquet", "numeric_precision_type", "decimal(5, 2)", :fixed_len_byte_array, :int32],
      ["parquet-ruby/snowflake_export.parquet", "BALANCE_PRECISE_542", "decimal(10, 2)", :fixed_len_byte_array, :int64],
      ["pyarrow/ts_int96.parquet", "c", "timestamp(ns)", :int96, :int64],
      # decimals.parquet has one decimal in a BYTE_ARRAY.
      ["gen/decimals.parquet", "d_bytes", "decimal(10, 2)", :byte_array, :int64]
    ].sort, stored_otherwise.sort
    assert_equal ["decimal(76, 38)", "float16", "interval", "list<int32>", "list<int32> not null", "list<int64>",
                  "list<list<string>>", "list<string>", "list<struct<id: uuid, n: int32>>",
                  "list<struct<s: string>>", "map<int64, string>", "map<string, int32>", "map<string, string>", "null",
                  "struct<inner: struct<n: int64, tags: list<string>>, flag: boolean>", "struct<key: string>",
                  "struct<nested: struct<field: int32>>", "struct<x: float64, y: float64, label: string>",
                  "struct<x: int32, s: string>"], refused.uniq.sort
    assert_equal 1169, same
  end

  # The same, type by type, for the columns the fixtures have in the
  # writer's storage.
  def test_a_parsed_field_equals_the_field_of_a_fixture
    primitives = schema_of("gen/primitives.parquet")
    decimals = schema_of("gen/decimals.parquet")
    uuid = schema_of("gen/uuid.parquet")
    {
      "bool" => "boolean", "i8" => "int8", "i16" => "int16", "i32" => "int32", "i64" => "int64", "u8" => "uint8",
      "u16" => "uint16", "u32" => "uint32", "u64" => "uint64", "f32" => "float32", "f64" => "float64",
      "str" => "string", "bin" => "binary", "fsb4" => "fixed_binary(4)", "req_i32" => "int32 not null",
      "req_str" => "string not null"
    }.each { |name, text| assert_equal primitives[name], Parket::Field.parse(name, text), name }
    { "d_i32" => "decimal(9, 2)", "d_i64" => "decimal(18, 4)", "d_flba" => "decimal(38, 10)",
      "d_scale0" => "decimal(5, 0)" }.each do |name, text|
      assert_equal decimals[name], Parket::Field.parse(name, text), name
    end
    { "id" => "uuid not null", "maybe" => "uuid", "raw16" => "fixed_binary(16) not null" }.each do |name, text|
      assert_equal uuid[name], Parket::Field.parse(name, text), name
    end
    assert_equal schema_of("gen/temporal.parquet"),
                 Parket::Schema.new(date: :date, time_ms: "time(ms)", time_us: "time(us)", time_ns: "time(ns)",
                                    ts_ms: "timestamp(ms)", ts_us: "timestamp(us)", ts_ns: "timestamp(ns)",
                                    ts_ms_utc: "timestamp(ms, UTC)", ts_us_utc: "timestamp(us, UTC)",
                                    ts_ns_utc: "timestamp(ns, UTC)")
  end

  # --- no defaults -----------------------------------------------------

  def test_a_timestamp_has_no_default_unit_or_zone
    message = 'column "t": "timestamp": write "timestamp(us, UTC)" for instants, which is what a Time is, ' \
              'or "timestamp(us)" for wall-clock readings without a zone'

    assert_equal message, refusal({ t: :timestamp })
    assert_equal message, refusal({ "t" => "timestamp" })
    assert_equal message, assert_raises(ArgumentError) { Parket::Field.parse(:t, :timestamp) }.message
    assert_equal 'column "t": "timestamp not null": write "timestamp(us, UTC)" for instants, which is what a ' \
                 'Time is, or "timestamp(us)" for wall-clock readings without a zone',
                 refusal({ t: "timestamp not null" })
  end

  def test_a_decimal_has_no_default_precision_or_scale
    hint = 'write its precision and scale, as in "decimal(12, 2)"'

    assert_equal %(column "d": "decimal": #{hint}), refusal({ d: :decimal })
    assert_equal %(column "d": "decimal not null": #{hint}), refusal({ "d" => "decimal not null" })
    assert_equal %(column "d": "decimal(12)": #{hint}), refusal({ d: "decimal(12)" })
    assert_equal %(column "d": "decimal()": #{hint}), refusal({ d: "decimal()" })
  end

  def test_a_time_and_a_fixed_binary_have_no_default_either
    assert_equal 'column "t": "time": write "time(UNIT)", where UNIT is ms, us or ns', refusal({ t: :time })
    assert_equal 'column "f": "fixed_binary": write its length in bytes, as in "fixed_binary(16)"',
                 refusal({ f: :fixed_binary })
  end

  # --- bad text --------------------------------------------------------

  def test_parameters_a_type_does_not_have
    timestamp = 'write "timestamp(UNIT, UTC)" or "timestamp(UNIT)", where UNIT is ms, us or ns'
    time = 'write "time(UNIT)", where UNIT is ms, us or ns'
    decimal = 'write its precision and scale, as in "decimal(12, 2)"'
    fixed_binary = 'write its length in bytes, as in "fixed_binary(16)"'
    {
      # Seconds are not a unit of Parquet's, and the zone is "UTC" or absent.
      "timestamp(s)" => timestamp, "timestamp(us, utc)" => timestamp, "timestamp(us, Asia/Taipei)" => timestamp,
      "timestamp(us, UTC, x)" => timestamp, "timestamp()" => timestamp, "timestamp(US)" => timestamp,
      "timestamp(us , UTC)" => timestamp, "timestamp( us)" => timestamp, "timestamp(us,\tUTC)" => timestamp,
      "time(s)" => time, "time(us, UTC)" => time, "time()" => time,
      "decimal(12, 2, 1)" => decimal, "decimal(12; 2)" => decimal, "decimal(12, -2)" => decimal,
      "decimal(12.0, 2)" => decimal, "decimal(a, b)" => decimal, "decimal(12 ,2)" => decimal,
      # A number is written as Field#to_s prints it.
      "decimal(012, 2)" => decimal, "decimal(12, 02)" => decimal, "decimal(+12, 2)" => decimal,
      "decimal(1_2, 2)" => decimal, "decimal(12, 2" => decimal,
      "fixed_binary()" => fixed_binary, "fixed_binary(016)" => fixed_binary, "fixed_binary(-1)" => fixed_binary,
      "fixed_binary(4, 4)" => fixed_binary, "fixed_binary(n)" => fixed_binary
    }.each do |text, hint|
      assert_equal %(column "c": #{text.inspect}: #{hint}), refusal({ c: text })
      assert_equal %(column "c": #{"#{text} not null".inspect}: #{hint}), refusal({ c: "#{text} not null" })
    end
  end

  def test_parameters_out_of_range
    assert_equal 'column "d": "decimal(0, 0)": the precision must be at least 1', refusal({ d: "decimal(0, 0)" })
    assert_equal 'column "d": "decimal(5, 6)": the scale must not be larger than the precision',
                 refusal({ d: "decimal(5, 6)" })
    # Not a type at all, so not one the writer merely lacks.
    assert_equal 'column "d": "decimal(40, 41) not null": the scale must not be larger than the precision',
                 refusal({ d: "decimal(40, 41) not null" })
    assert_equal 'column "f": "fixed_binary(0)": the length must be from 1 to 2147483647',
                 refusal({ f: "fixed_binary(0)" })
    assert_equal 'column "f": "fixed_binary(2147483648)": the length must be from 1 to 2147483647',
                 refusal({ f: "fixed_binary(2147483648)" })
  end

  def test_text_that_is_no_type
    [
      "varchar", "integer", "double", "float", "int", "bool", "utf8", "int128", "date32", "timestamp_millis",
      "time_millis", "timestamptz", "decimal128(12, 2)", "datetime", "json", "enum",
      # Names are case-sensitive, and so is the rest.
      "INT64", "Int64", "String", "UUID", "int64 NOT NULL", "int64 Not Null",
      # Nothing but what Field#to_s prints, and " not null".
      "", " ", "not null", " int64", "int64 ", "int64  not null", "int64 not null ", "int64 not null not null",
      "int64 null", "int64?", "int64!", "int64, not null", "int64\n", "int64\nnot null", "int64()", "uuid(16)",
      "string(10)", "date(ms)", "list", "list<", "list<int32", "map", "struct", "struct<>x", "<int32>",
      "array<int32>", "inté64"
    ].each do |text|
      assert_equal %(column "c": #{text.inspect}: #{UNKNOWN_TYPE}), refusal({ c: text }), text
    end
    assert_equal %(column "c": "integer": #{UNKNOWN_TYPE}), refusal({ c: :integer })
    assert_equal %(column "c": "integer": #{UNKNOWN_TYPE}),
                 assert_raises(ArgumentError) { Parket::Field.parse("c", "integer") }.message
  end

  # A pattern cannot be matched against such text, and the error of trying
  # would not name the column.
  def test_text_in_an_encoding_a_type_cannot_be_in
    assert_equal %(column "c": "int\\xFF": #{UNKNOWN_TYPE}), refusal({ c: "int\xFF" })
    assert_equal %(column "c": "decimal(12, 2\\xFF)": #{UNKNOWN_TYPE}), refusal({ c: "decimal(12, 2\xFF)" })
    assert_equal 'column "c": "int64": a type is written in ASCII, and this is UTF-16LE',
                 refusal({ c: "int64".encode("UTF-16LE") })
    assert_equal 'column "c": "list<int32>": a type is written in ASCII, and this is UTF-32BE',
                 refusal({ c: "list<int32>".encode("UTF-32BE") })
    # A type the writer lacks is told from no type in any encoding it can be read in.
    assert_equal 'column "c": "struct<\x{93FA}\x{967B}: int32>": parket cannot write struct columns',
                 refusal({ c: "struct<日本: int32>".encode("Shift_JIS") }, Parket::UnsupportedError)
    # Bytes that say the same in every encoding ASCII fits in are a type.
    assert_equal field("c", :int64, :int64), Parket::Field.parse("c", "int64".b)
    assert_equal field("c", :decimal, :int32, nullable: false, precision: 5, scale: 2),
                 Parket::Field.parse("c", "decimal(5, 2) not null".encode("Shift_JIS"))
  end

  # The forms other libraries take for one column: keywords, a pair, a class.
  def test_a_type_that_is_not_text
    got = lambda do |type|
      %(column "price": the type must be a String or Symbol such as "int64 not null" or "decimal(12, 2)", got #{type})
    end

    assert_equal got["Hash"], refusal({ price: { type: :decimal, precision: 10, scale: 2 } })
    assert_equal got["Array"], refusal({ price: [:decimal, 10, 2] })
    assert_equal got["Array"], refusal({ "price" => [:int64, { nullable: false }] })
    assert_equal got["Class"], refusal({ price: Integer })
    assert_equal got["NilClass"], refusal({ price: nil })
    assert_equal got["Integer"], refusal({ price: 64 })
    assert_equal got["Parket::Field"], refusal({ price: Parket::Field.parse("price", :int64) })
    assert_equal got["Hash"], assert_raises(ArgumentError) { Parket::Field.parse(:price, { type: :int64 }) }.message
  end

  def test_the_first_column_that_is_wrong_is_the_one_named
    assert_equal %(column "b": "nope": #{UNKNOWN_TYPE}), refusal({ a: :int64, b: :nope, c: :timestamp })
    assert_equal 'column "b": "list<int32>": parket cannot write list columns',
                 refusal({ a: :int64, b: "list<int32>", c: :nope }, Parket::UnsupportedError)
    assert_equal %(column "b": "nope": #{UNKNOWN_TYPE}), refusal({ a: :int64, b: :nope, c: "list<int32>" })
  end

  # --- types the writer lacks ------------------------------------------

  def test_types_the_writer_lacks_are_unsupported
    {
      "float16" => "parket cannot write float16 columns",
      "interval" => "parket cannot write interval columns",
      "null" => "parket cannot write null columns",
      "list<int32>" => "parket cannot write list columns",
      "list<list<string>>" => "parket cannot write list columns",
      "list<struct<id: uuid, n: int32>>" => "parket cannot write list columns",
      "map<string, int32>" => "parket cannot write map columns",
      "struct<x: int32, s: string>" => "parket cannot write struct columns",
      # The name of a member may be anything.
      "struct<café: int32, a>b: string>" => "parket cannot write struct columns",
      "struct<a\nb: int32>" => "parket cannot write struct columns",
      "decimal(39, 0)" => "parket cannot write decimals of more than 38 digits",
      "decimal(76, 38)" => "parket cannot write decimals of more than 38 digits",
      "decimal(1000, 1000)" => "parket cannot write decimals of more than 38 digits"
    }.each do |text, what|
      assert_equal %(column "c": #{text.inspect}: #{what}), refusal({ c: text }, Parket::UnsupportedError)
      assert_equal %(column "c": #{"#{text} not null".inspect}: #{what}),
                   refusal({ "c" => "#{text} not null" }, Parket::UnsupportedError)
      error = assert_raises(Parket::UnsupportedError) { Parket::Field.parse("c", text.to_sym) }
      assert_equal %(column "c": #{text.inspect}: #{what}), error.message
    end
    assert_operator Parket::UnsupportedError, :<, Parket::Error
  end

  # --- names -----------------------------------------------------------

  def test_a_name_twice
    message = 'column "a": more than one column has this name'

    assert_equal message, refusal({ "a" => :int64, a: :string })
    assert_equal message, refusal({ a: :int64, b: :int64, "a" => :int64, "b" => :int64 })
    # Two Strings that are one name: such a Hash looks its keys up by identity.
    twice = {}.compare_by_identity
    twice[+"a"] = :int64
    twice[+"a"] = :int64

    assert_equal message, refusal(twice)
  end

  def test_names_differ_by_case_and_by_anything_else
    schema = Parket::Schema.new("a" => :int64, "A" => :int64, " a" => :int64, "" => :int64, "a.b" => :int64,
                                "not null" => :int64)

    assert_equal ["a", "A", " a", "", "a.b", "not null"], schema.names
    assert_equal schema, Parket::Schema.new(schema.to_h)
  end

  def test_a_schema_needs_a_column
    assert_equal "a schema needs at least one column", refusal({})
  end

  def test_a_name_is_a_string_or_a_symbol
    error = assert_raises(TypeError) { Parket::Schema.new(1 => :int64) }
    assert_equal "expected a String or Symbol column name, got Integer", error.message
    error = assert_raises(TypeError) { Parket::Schema.new(nil => :int64) }
    assert_equal "expected a String or Symbol column name, got NilClass", error.message
    error = assert_raises(TypeError) { Parket::Field.parse(["id"], :int64) }
    assert_equal "expected a String or Symbol column name, got Array", error.message
  end

  # A Parquet file has its names in UTF-8, and parket does not convert.
  def test_a_name_is_utf8
    assert_equal 'column "a\xFF": the name is not valid UTF-8', refusal({ "a\xFF" => :int64 })
    assert_equal 'column "caf\xE9": the name must be UTF-8, and it is ISO-8859-1',
                 refusal({ (+"caf\xE9").force_encoding("ISO-8859-1") => :int64 })
    assert_equal 'column "a\xFF": the name must be UTF-8, and it is ASCII-8BIT', refusal({ "a\xFF".b => :int64 })
    assert_equal 'column "ab": the name must be UTF-8, and it is UTF-16LE', refusal({ "ab".encode("UTF-16LE") => :int64 })
    # ASCII is the same bytes in UTF-8, whatever it is labelled.
    assert_equal ["ab", Encoding::UTF_8], Parket::Field.parse("ab".b, :int64).name.then { |name| [name, name.encoding] }
    assert_equal ["ab", Encoding::UTF_8],
                 Parket::Field.parse("ab".encode("Shift_JIS"), :int64).name.then { |name| [name, name.encoding] }
    assert_equal ["中文", "\u{1F980} crab"],
                 Parket::Schema.new("中文" => :int32, "\u{1F980} crab": :int32).names
  end

  # --- the schema forms of other libraries -----------------------------

  # The three forms parquet-ruby documents for `schema:`, as its README
  # writes them: an Array with a Hash per column, the result of its DSL,
  # and a Hash with `fields`.
  def test_the_forms_parquet_ruby_documents
    assert_equal %(column "id": #{ONE_HASH}),
                 refusal([{ "id" => "int64" }, { "name" => "string" }, { "score" => "double" }])
    assert_equal %(column "x": #{ONE_HASH}),
                 refusal([{ name: "x", type: :decimal, precision: 12, scale: 2 }, { name: "y", type: :string }])
    # Parquet::Schema.define { field :id, :int64, nullable: false } returns this.
    assert_equal %(column "type": "struct": #{UNKNOWN_TYPE}),
                 refusal({ type: :struct, fields: [{ name: "id", type: :int64, nullable: false }] })
    assert_equal 'column "fields": the type must be a String or Symbol such as "int64 not null" or ' \
                 '"decimal(12, 2)", got Array', refusal({ fields: [{ name: "id", type: :int64 }] })
  end

  # The three it documents or accepts and gets wrong: the first two raise
  # a RuntimeError about a conversion there, and the third writes a file
  # with one column, named "type".
  def test_the_forms_parquet_ruby_gets_wrong
    assert_equal %(column "price": #{ONE_HASH}), refusal([{ "price" => "decimal", "precision" => 10, "scale" => 2 }])
    assert_equal %(column "id": #{ONE_HASH}), refusal([{ "id" => :int64 }])
    assert_equal %(column "id": #{ONE_HASH}), refusal([{ "name" => "id", "type" => "int64" }])
    # The same three as one Hash, which is the form parket has. The second
    # is then a schema.
    assert_equal 'column "price": "decimal": write its precision and scale, as in "decimal(12, 2)"',
                 refusal({ "price" => "decimal", "precision" => 10, "scale" => 2 })
    assert_equal({ "id" => "int64" }, Parket::Schema.new({ "id" => :int64 }).to_h)
    assert_equal %(column "name": "id": #{UNKNOWN_TYPE}), refusal({ "name" => "id", "type" => "int64" })
  end

  def test_an_array_of_hashes_that_names_no_column
    assert_equal ONE_HASH, refusal([{}])
    assert_equal ONE_HASH, refusal([{ 1 => 2 }])
    assert_equal ONE_HASH, refusal([{ name: 5 }])
    # After Fields, too: the first element that is not a Field decides.
    assert_equal %(column "b": #{ONE_HASH}), refusal([Parket::Field.parse("a", :int64), { b: :int64 }])
  end

  # What Schema.new took before it took a Hash, and takes as before.
  def test_an_array_of_fields_is_taken_as_it_is
    list = field("xs", :list, children: [field("element", :int32, :int32)])
    twice = [field("x", :decimal, :byte_array, precision: 10, scale: 2), field("x", :float16, :fixed_len_byte_array)]

    assert_equal [list], Parket::Schema.new([list]).fields
    assert_equal twice, Parket::Schema.new(twice).fields
    assert_equal 0, Parket::Schema.new([]).size
    error = assert_raises(TypeError) { Parket::Schema.new([list, :int64]) }
    assert_equal "expected Parket::Field, got Symbol", error.message
    error = assert_raises(TypeError) { Parket::Schema.new("id: int64") }
    assert_equal "expected an Array of Parket::Field, got String", error.message
  end

  # --- what a writer asks a schema for ---------------------------------

  def written(schema)
    schema.__send__(:written)
  end

  def native(schema)
    schema.__send__(:to_native)
  end

  def test_what_the_writer_asks_for_is_private
    schema = Parket::Schema.new(id: :int64)

    refute_respond_to schema, :written
    refute_respond_to schema, :to_native
    refute_includes schema.public_methods, :written
    refute_includes schema.public_methods, :to_native
    # Field.parse is all that a Field has gained in public.
    assert_equal %i[parse], Parket::Field.singleton_methods(false) - Data.define(:a).singleton_methods(false)
  end

  def test_a_schema_from_text_is_what_is_written
    schema = Parket::Schema.new(id: "int64 not null", amount: "decimal(12, 2)", paid_at: "timestamp(us, UTC)")

    assert_same schema, written(schema)
    assert_equal [
      ["id", :int64, false, :int64, nil, nil, nil, nil, nil, []],
      ["amount", :decimal, true, :int64, 12, 2, nil, nil, nil, []],
      ["paid_at", :timestamp, true, :int64, nil, nil, :us, true, nil, []]
    ], native(schema)
  end

  # One row per column, in Field's member order: what a reader's schema is
  # built from, so the two directions are one format.
  def test_the_rows_of_every_writable_type
    schema = Parket::Schema.new(every_type)
    rows = native(schema)

    assert_equal WRITABLE.size, rows.size
    assert_equal schema, Parket::Schema.__send__(:from_native, rows)
    assert_equal Parket::Field.members, %i[name type nullable physical_type precision scale unit utc length children]
    assert_equal ["c14", :uuid, true, :fixed_len_byte_array, nil, nil, nil, nil, 16, []], rows[14]
    assert_equal ["c21", :decimal, false, :fixed_len_byte_array, 19, 0, nil, nil, nil, []], rows[21]
    assert_equal ["c24", :timestamp, true, :int64, nil, nil, :ms, false, nil, []], rows[24]
    assert_equal ["c30", :time, true, :int32, nil, nil, :ms, nil, nil, []], rows[30]
    assert_equal ["c31", :time, false, :int64, nil, nil, :us, nil, nil, []], rows[31]
    assert_equal ["c36", :fixed_binary, true, :fixed_len_byte_array, nil, nil, nil, nil, 2_147_483_647, []], rows[36]
  end

  # A copy re-encodes: the schema a writer writes for the schema of a file
  # has the writer's storage, whatever the file has.
  def test_what_is_written_for_the_schema_of_a_file
    read = schema_of("parquet-ruby/3-byte-decimal.parquet")
    decimal = field("decimal_precision_type", :decimal, :int32, precision: 5, scale: 2)

    assert_equal field("decimal_precision_type", :decimal, :fixed_len_byte_array, precision: 5, scale: 2),
                 read["decimal_precision_type"]
    assert_equal decimal, written(read)["decimal_precision_type"]
    assert_equal read.to_h, written(read).to_h
    refute_equal read, written(read)
    assert_equal written(read), written(written(read))
    assert_equal ["decimal_precision_type", :decimal, true, :int32, 5, 2, nil, nil, nil, []], native(read)[7]
    assert_equal native(written(read)), native(read)

    assert_equal [["c", :timestamp, true, :int64, nil, nil, :ns, false, nil, []]],
                 native(schema_of("pyarrow/ts_int96.parquet"))
    assert_equal [["id", :uuid, false, :fixed_len_byte_array, nil, nil, nil, nil, 16, []],
                  ["maybe", :uuid, true, :fixed_len_byte_array, nil, nil, nil, nil, 16, []],
                  ["raw16", :fixed_binary, false, :fixed_len_byte_array, nil, nil, nil, nil, 16, []]],
                 native(schema_of("gen/uuid.parquet"))
    # A file in the writer's storage already: an equal schema.
    assert_equal schema_of("gen/temporal.parquet"), written(schema_of("gen/temporal.parquet"))
  end

  def test_what_is_written_for_fields_made_by_hand
    schema = Parket::Schema.new([field("d", :decimal, :byte_array, precision: 10, scale: 2),
                                 field("t", :timestamp, :int96, nullable: false, unit: :ns, utc: false)])

    assert_equal [field("d", :decimal, :int64, precision: 10, scale: 2),
                  field("t", :timestamp, :int64, nullable: false, unit: :ns, utc: false)], written(schema).fields
    # Members that make no type are refused as the text they print as.
    broken = Parket::Schema.new([field("d", :decimal, :int32), field("u", :timestamp, :int64, unit: :s, utc: true)])
    error = assert_raises(ArgumentError) { written(broken) }
    assert_equal 'column "d": "decimal(, )": write its precision and scale, as in "decimal(12, 2)"', error.message
  end

  def test_a_schema_that_cannot_be_written_says_so_when_asked
    {
      "gen/nested.parquet" => [Parket::UnsupportedError, 'column "list": "list<int32>": parket cannot write list columns'],
      "gen/primitives.parquet" => [Parket::UnsupportedError,
                                   'column "f16": "float16": parket cannot write float16 columns'],
      "gen/dup_names.parquet" => [ArgumentError, 'column "a": more than one column has this name']
    }.each do |name, (error, message)|
      read = schema_of(name)

      assert_equal message, assert_raises(error, name) { written(read) }.message
      assert_equal message, assert_raises(error, name) { native(read) }.message
    end
    assert_equal "a schema needs at least one column",
                 assert_raises(ArgumentError) { written(Parket::Schema.new([])) }.message
    assert_equal "a schema needs at least one column",
                 assert_raises(ArgumentError) { native(Parket::Schema.new([])) }.message
  end
end
