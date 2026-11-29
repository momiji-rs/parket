# frozen_string_literal: true

require "test_helper"

class SchemaTest < Minitest::Test
  # Builds the expected Field. Comparing whole Fields checks every
  # attribute at once, including the ones a leaf leaves nil.
  def field(name, type, physical_type = nil, nullable: true, precision: nil, scale: nil, unit: nil,
            utc: nil, length: nil, children: [])
    Parket::Field.new(name:, type:, nullable:, physical_type:, precision:, scale:, unit:, utc:,
                      length:, children:)
  end

  def schema_of(name)
    Parket.open(fixture("parquet-ruby", name), &:schema)
  end

  # The schema of a file under test/fixtures/gen or test/fixtures/pyarrow,
  # whose README lists the Parquet schema these expectations follow.
  def generated(name)
    Parket.open(fixture("gen", "#{name}.parquet"), &:schema)
  end

  def pyarrow(name)
    Parket.open(fixture("pyarrow", "#{name}.parquet"), &:schema)
  end

  # --- every fixture ---------------------------------------------------

  def test_data
    expected = [field("id", :int32, :int32), field("name", :string, :byte_array)]

    assert_equal expected, schema_of("data.parquet").fields
    assert_equal expected, schema_of("empty_table.parquet").fields
  end

  def test_repeated_cols
    assert_equal [
      field("id", :int32, :int32),
      field("name", :string, :byte_array),
      field("name_1", :string, :byte_array)
    ], schema_of("repeated_cols.parquet").fields
  end

  def test_numeric
    assert_equal [
      field("int8_col", :int8, :int32),
      field("int16_col", :int16, :int32),
      field("int32_col", :int32, :int32),
      field("int64_col", :int64, :int64),
      field("float32_col", :float32, :float),
      field("float64_col", :float64, :double),
      field("date_col", :date, :int32),
      field("timestamp_col", :timestamp, :int64, unit: :us, utc: false),
      field("timestamptz_col", :timestamp, :int64, unit: :us, utc: true)
    ], schema_of("numeric.parquet").fields
  end

  def test_binary
    assert_equal [
      field("id", :int32, :int32),
      field("binary_col", :binary, :byte_array)
    ], schema_of("binary.parquet").fields
  end

  def test_decimal_on_int32
    assert_equal [
      field("decimal_5_2", :decimal, :int32, precision: 5, scale: 2),
      field("decimal_9_3", :decimal, :int32, precision: 9, scale: 3),
      field("negative_decimal", :decimal, :int32, precision: 5, scale: 2)
    ], schema_of("decimal.parquet").fields
  end

  def test_decimal_256_on_fixed_len_byte_array
    assert_equal [
      field("big_decimal_value", :decimal, :fixed_len_byte_array, precision: 76, scale: 38)
    ], schema_of("big-decimal.parquet").fields
  end

  def test_uuid
    assert_equal [
      field("id", :uuid, :fixed_len_byte_array, length: 16)
    ], schema_of("uuid.parquet").fields
  end

  # DuckDB wrote map_col as a struct with one member, not as a Parquet MAP.
  def test_nested
    assert_equal [
      field("id", :int32, :int32),
      field("int_array", :list, children: [field("element", :int32, :int32)]),
      field("map_col", :struct, children: [field("key", :string, :byte_array)]),
      field("struct_col", :struct, children: [
              field("nested", :struct, children: [field("field", :int32, :int32)])
            ]),
      field("nullable_col", :int32, :int32)
    ], schema_of("complex.parquet").fields
  end

  def test_required_column_and_time_of_day
    assert_equal [
      field("census_sync_tracking_internal_id", :string, :byte_array, nullable: false),
      field("BALANCE_PRECISE_542", :decimal, :fixed_len_byte_array, precision: 10, scale: 2),
      field("BALANCE_USD_541", :float64, :double),
      field("EXTRA_OBJ_550", :string, :byte_array),
      field("ID_538", :decimal, :fixed_len_byte_array, precision: 38, scale: 0),
      field("IS_BOOL_540", :boolean, :boolean),
      field("META_548", :string, :byte_array),
      field("NAME_539", :string, :byte_array),
      field("SIGNUP_DATE_543", :date, :int32),
      field("SIGNUP_TIME_544", :time, :int32, unit: :ms),
      field("TAGS_549", :string, :byte_array),
      # Carries only the legacy TIMESTAMP_MILLIS annotation, which the
      # format defines as adjusted to UTC.
      field("TS_NTZ_545", :timestamp, :int64, unit: :ms, utc: true)
    ], schema_of("snowflake_export.parquet").fields
  end

  def test_postgres_style_table
    timestamp = { unit: :us, utc: true }
    decimal = { precision: 5, scale: 2 }

    assert_equal [
      field("smallint_type", :int16, :int32),
      field("int2_type", :int16, :int32),
      field("integer_type", :int32, :int32),
      field("bigint_type", :int64, :int64),
      field("int_type", :int32, :int32),
      field("int4_type", :int32, :int32),
      field("int8_type", :int64, :int64),
      field("decimal_precision_type", :decimal, :fixed_len_byte_array, **decimal),
      field("numeric_precision_type", :decimal, :fixed_len_byte_array, **decimal),
      field("real_type", :float32, :float),
      field("float4_type", :float32, :float),
      field("double_precision_type", :float64, :double),
      field("float8_type", :float64, :double),
      field("float_type", :float64, :double),
      field("char_type", :string, :byte_array),
      field("character_type", :string, :byte_array),
      field("varchar_type", :string, :byte_array),
      field("character_varying_type", :string, :byte_array),
      field("text_type", :string, :byte_array),
      field("date_type", :date, :int32),
      field("timestamp_type", :timestamp, :int64, **timestamp),
      field("timestamp_without_tz_type", :timestamp, :int64, **timestamp),
      field("timestamp_with_tz_type", :timestamp, :int64, **timestamp),
      field("timestamptz_type", :timestamp, :int64, **timestamp),
      field("interval_type", :string, :byte_array),
      field("interval_day_to_second", :string, :byte_array),
      field("boolean_type", :boolean, :boolean),
      field("bool_type", :boolean, :boolean),
      field("json_type", :string, :byte_array),
      field("jsonb_type", :string, :byte_array),
      field("integer_array_type", :string, :byte_array),
      field("text_array_type", :string, :byte_array),
      field("multidimensional_array_type", :string, :byte_array),
      field("array_literal_type", :string, :byte_array),
      field("bit_type", :binary, :byte_array),
      field("bit_varying_type", :binary, :byte_array),
      field("varbit_type", :binary, :byte_array),
      field("bytea_type", :binary, :byte_array)
    ], schema_of("3-byte-decimal.parquet").fields
  end

  # These five files embed an ARROW:schema, which parket ignores in favour
  # of the Parquet schema.
  def test_pyarrow_files
    id = [field("id", :int64, :int64)]

    assert_equal id, schema_of("repack_no_kv_metadata.parquet").fields
    assert_equal id, schema_of("repack_no_page_index.parquet").fields
    assert_equal id, schema_of("repack_pandas_kv_metadata.parquet").fields
    assert_equal id, schema_of("repack_zero_row_group.parquet").fields
    assert_equal [
      field("a", :int64, :int64),
      field("b", :string, :byte_array)
    ], schema_of("repack_mixed_codecs.parquet").fields
  end

  # --- the generated fixtures ------------------------------------------

  # Unsigned integers and float16 are annotations on wider physical types;
  # a FIXED_LEN_BYTE_ARRAY without one keeps its length.
  def test_unsigned_integers_float16_and_fixed_binary
    assert_equal [
      field("bool", :boolean, :boolean),
      field("i8", :int8, :int32),
      field("i16", :int16, :int32),
      field("i32", :int32, :int32),
      field("i64", :int64, :int64),
      field("u8", :uint8, :int32),
      field("u16", :uint16, :int32),
      field("u32", :uint32, :int32),
      field("u64", :uint64, :int64),
      field("f16", :float16, :fixed_len_byte_array),
      field("f32", :float32, :float),
      field("f64", :float64, :double),
      field("str", :string, :byte_array),
      field("bin", :binary, :byte_array),
      field("fsb4", :fixed_binary, :fixed_len_byte_array, length: 4),
      field("req_i32", :int32, :int32, nullable: false),
      field("req_str", :string, :byte_array, nullable: false)
    ], generated("primitives").fields
  end

  def test_times_and_timestamps_in_every_unit
    assert_equal [
      field("date", :date, :int32),
      field("time_ms", :time, :int32, unit: :ms),
      field("time_us", :time, :int64, unit: :us),
      field("time_ns", :time, :int64, unit: :ns),
      field("ts_ms", :timestamp, :int64, unit: :ms, utc: false),
      field("ts_us", :timestamp, :int64, unit: :us, utc: false),
      field("ts_ns", :timestamp, :int64, unit: :ns, utc: false),
      field("ts_ms_utc", :timestamp, :int64, unit: :ms, utc: true),
      field("ts_us_utc", :timestamp, :int64, unit: :us, utc: true),
      field("ts_ns_utc", :timestamp, :int64, unit: :ns, utc: true)
    ], generated("temporal").fields
  end

  # INT96 has no annotation: it is a timestamp in nanoseconds by
  # convention, and never adjusted to UTC.
  def test_int96_timestamp
    assert_equal [field("c", :timestamp, :int96, unit: :ns, utc: false)], pyarrow("ts_int96").fields
  end

  def test_decimal_on_every_physical_type
    assert_equal [
      field("d_i32", :decimal, :int32, precision: 9, scale: 2),
      field("d_i64", :decimal, :int64, precision: 18, scale: 4),
      field("d_flba", :decimal, :fixed_len_byte_array, precision: 38, scale: 10),
      field("d_bytes", :decimal, :byte_array, precision: 10, scale: 2),
      field("d_scale0", :decimal, :int32, precision: 5, scale: 0),
      field("d256", :decimal, :fixed_len_byte_array, precision: 76, scale: 38)
    ], generated("decimals").fields
  end

  # A UUID is told from other 16-byte columns by its Parquet annotation.
  def test_uuid_beside_sixteen_bytes_that_are_not_one
    assert_equal [
      field("id", :uuid, :fixed_len_byte_array, nullable: false, length: 16),
      field("maybe", :uuid, :fixed_len_byte_array, length: 16),
      field("raw16", :fixed_binary, :fixed_len_byte_array, nullable: false, length: 16)
    ], generated("uuid").fields
  end

  # UNKNOWN is the Null type whatever it annotates; JSON is a string, and
  # ENUM and BSON are binary. INTERVAL has a type although it has no
  # reader.
  def test_null_json_enum_bson_and_interval
    assert_equal [
      field("id", :int32, :int32, nullable: false),
      field("nothing", :null, :int32),
      field("json", :string, :byte_array),
      field("enum", :binary, :byte_array),
      field("bson", :binary, :byte_array),
      field("interval", :interval, :fixed_len_byte_array)
    ], generated("misc").fields
    assert_equal [field("c", :null, :int32)], pyarrow("null_type").fields
  end

  # The children of a list are its element, of a map its key and value,
  # of a struct its fields. `id` is the fourteenth Parquet leaf and
  # `after` the sixteenth: each has the physical type of its own leaf.
  def test_lists_maps_and_structs
    string = field("element", :string, :byte_array)

    assert_equal [
      field("id", :int32, :int32, nullable: false),
      field("list", :list, children: [field("element", :int32, :int32)]),
      field("list_str", :list, children: [string]),
      field("list_list", :list, children: [field("element", :list, children: [string])]),
      field("map", :map, children: [field("key", :string, :byte_array, nullable: false),
                                    field("value", :int32, :int32)]),
      field("map_int", :map, children: [field("key", :int64, :int64, nullable: false),
                                        field("value", :string, :byte_array)]),
      field("struct", :struct, children: [field("x", :int32, :int32), field("s", :string, :byte_array)]),
      field("deep", :struct, children: [
              field("inner", :struct, children: [field("n", :int64, :int64),
                                                 field("tags", :list, children: [string])]),
              field("flag", :boolean, :boolean)
            ]),
      field("list_struct", :list, children: [
              field("element", :struct, children: [field("id", :uuid, :fixed_len_byte_array, length: 16),
                                                   field("n", :int32, :int32)])
            ]),
      field("after", :int32, :int32, nullable: false)
    ], generated("nested").fields
  end

  def test_map_written_by_pyarrow
    assert_equal [
      field("c", :map, children: [field("key", :string, :byte_array, nullable: false),
                                  field("value", :string, :byte_array)])
    ], pyarrow("map_dup_keys").fields
  end

  # The layouts older than the standard LIST: a repeated leaf is its own
  # element, and so is a repeated group of more than one field or one
  # named `array` or `<list>_tuple`. Such an element cannot be null, and
  # a bare repeated field is a list that cannot be null either.
  def test_legacy_lists
    assert_equal [
      field("id", :int32, :int32, nullable: false),
      field("two_level", :list, children: [field("element", :int32, :int32, nullable: false)]),
      field("tuples", :list, children: [
              field("array", :struct, nullable: false, children: [
                      field("id", :uuid, :fixed_len_byte_array, nullable: false, length: 16),
                      field("n", :int32, :int32)
                    ])
            ]),
      field("singles", :list, children: [
              field("singles_tuple", :struct, nullable: false, children: [field("s", :string, :byte_array)])
            ]),
      field("bare", :list, nullable: false, children: [field("bare", :int32, :int32, nullable: false)]),
      field("after", :uuid, :fixed_len_byte_array, nullable: false, length: 16)
    ], generated("legacy_list").fields
  end

  # These files embed an ARROW:schema that says dictionary, large_string
  # and string_view. The Parquet schema says string and int64.
  def test_arrow_types_a_parquet_schema_does_not_have
    string = [field("c", :string, :byte_array)]

    assert_equal string, pyarrow("dictionary_string").fields
    assert_equal string, pyarrow("large_string").fields
    assert_equal string, pyarrow("string_view").fields
    assert_equal [field("c", :int64, :int64)], pyarrow("dictionary_int").fields
  end

  def test_field_to_s_on_generated_files
    assert_equal %w[boolean int8 int16 int32 int64 uint8 uint16 uint32 uint64 float16 float32 float64 string binary
                    fixed_binary(4) int32 string], generated("primitives").map(&:to_s)
    assert_equal ["date", "time(ms)", "time(us)", "time(ns)", "timestamp(ms)", "timestamp(us)", "timestamp(ns)",
                  "timestamp(ms, UTC)", "timestamp(us, UTC)", "timestamp(ns, UTC)"], generated("temporal").map(&:to_s)
    assert_equal ["int32", "list<int32>", "list<string>", "list<list<string>>", "map<string, int32>",
                  "map<int64, string>", "struct<x: int32, s: string>",
                  "struct<inner: struct<n: int64, tags: list<string>>, flag: boolean>",
                  "list<struct<id: uuid, n: int32>>", "int32"], generated("nested").map(&:to_s)
    assert_equal ["int32", "list<int32>", "list<struct<id: uuid, n: int32>>", "list<struct<s: string>>",
                  "list<int32>", "uuid"], generated("legacy_list").map(&:to_s)
    assert_equal %w[int32 null string binary binary interval], generated("misc").map(&:to_s)
    assert_equal %w[uuid uuid fixed_binary(16)], generated("uuid").map(&:to_s)
    assert_equal "timestamp(ns)", pyarrow("ts_int96")["c"].to_s
    assert_equal "id: int32 not null\nnothing: null\njson: string\nenum: binary\nbson: binary\ninterval: interval",
                 generated("misc").to_s
  end

  # --- Field -----------------------------------------------------------

  def test_field_predicates
    assert_predicate field("a", :int32, :int32), :nullable?
    refute_predicate field("a", :int32, :int32, nullable: false), :nullable?

    assert_predicate field("t", :timestamp, :int64, unit: :us, utc: true), :utc?
    refute_predicate field("t", :timestamp, :int64, unit: :us, utc: false), :utc?
    refute_predicate field("a", :int32, :int32), :utc?
  end

  def test_field_to_s_for_leaves
    assert_equal "int32", field("a", :int32, :int32).to_s
    assert_equal "string", field("a", :string, :byte_array).to_s
    assert_equal "uuid", field("a", :uuid, :fixed_len_byte_array, length: 16).to_s
    assert_equal "decimal(12, 2)", field("a", :decimal, :int64, precision: 12, scale: 2).to_s
    assert_equal "fixed_binary(4)", field("a", :fixed_binary, :fixed_len_byte_array, length: 4).to_s
    assert_equal "time(ns)", field("a", :time, :int64, unit: :ns).to_s
    assert_equal "timestamp(ms)", field("a", :timestamp, :int64, unit: :ms, utc: false).to_s
    assert_equal "timestamp(us, UTC)", field("a", :timestamp, :int64, unit: :us, utc: true).to_s
  end

  def test_field_to_s_for_nested_types
    element = field("element", :int32, :int32)
    list = field("xs", :list, children: [element])
    key = field("key", :string, :byte_array, nullable: false)
    value = field("value", :decimal, :int32, precision: 5, scale: 2)

    assert_equal "list<int32>", list.to_s
    assert_equal "list<list<int32>>", field("xss", :list, children: [field("element", :list, children: [element])]).to_s
    assert_equal "map<string, decimal(5, 2)>", field("m", :map, children: [key, value]).to_s
    assert_equal "struct<xs: list<int32>, key: string>", field("s", :struct, children: [list, key]).to_s
  end

  def test_field_to_s_on_files
    assert_equal ["int8", "int16", "int32", "int64", "float32", "float64", "date", "timestamp(us)",
                  "timestamp(us, UTC)"], schema_of("numeric.parquet").map(&:to_s)
    assert_equal ["int32", "list<int32>", "struct<key: string>", "struct<nested: struct<field: int32>>", "int32"],
                 schema_of("complex.parquet").map(&:to_s)
    assert_equal ["decimal(76, 38)"], schema_of("big-decimal.parquet").map(&:to_s)
    assert_equal "time(ms)", schema_of("snowflake_export.parquet")["SIGNUP_TIME_544"].to_s
  end

  # --- Schema ----------------------------------------------------------

  def test_names_and_size
    schema = schema_of("numeric.parquet")

    assert_equal %w[int8_col int16_col int32_col int64_col float32_col float64_col date_col timestamp_col
                    timestamptz_col], schema.names
    assert_equal 9, schema.size
    assert_equal 9, schema.length
  end

  def test_lookup_by_name_symbol_and_index
    schema = schema_of("data.parquet")
    id = field("id", :int32, :int32)
    name = field("name", :string, :byte_array)

    assert_equal id, schema["id"]
    assert_equal name, schema[:name]
    assert_equal id, schema[0]
    assert_equal name, schema[-1]
    assert_nil schema["nope"]
    assert_nil schema[:nope]
    assert_nil schema[2]
    assert_nil schema[-3]
    assert_raises(TypeError) { schema[1.0] }
    assert_raises(TypeError) { schema[nil] }
  end

  def test_key
    schema = schema_of("data.parquet")

    assert schema.key?("id")
    assert schema.key?(:name)
    refute schema.key?("ID")
    refute schema.key?("nope")
  end

  def test_fetch
    schema = schema_of("data.parquet")

    assert_equal field("name", :string, :byte_array), schema.fetch("name")
    assert_equal field("id", :int32, :int32), schema.fetch(:id)
    assert_equal field("name", :string, :byte_array), schema.fetch(1)
    assert_equal "no nope", schema.fetch("nope") { |key| "no #{key}" }
    error = assert_raises(IndexError) { schema.fetch(2) }
    assert_equal "index 2 outside of schema bounds: -2...2", error.message
  end

  def test_enumerable
    schema = schema_of("data.parquet")

    assert_kind_of Enumerable, schema
    assert_equal %w[id name], schema.map(&:name)
    assert_equal [:int32, :string], schema.map(&:type)
    assert_equal field("name", :string, :byte_array), schema.find { |f| f.type == :string }
    assert_same schema, schema.each { |_| nil }
    assert_equal 2, schema.each.size
    assert_equal schema.fields, schema.each.to_a
  end

  def test_name_lookup_finds_the_first_of_repeated_names
    first = field("x", :int32, :int32)
    second = field("x", :string, :byte_array)
    schema = Parket::Schema.new([first, second])

    assert_equal %w[x x], schema.names
    assert_equal first, schema["x"]
    assert_equal second, schema[1]
  end

  def test_new_rejects_anything_but_fields
    error = assert_raises(TypeError) { Parket::Schema.new([field("x", :int32, :int32), "y"]) }
    assert_equal "expected Parket::Field, got String", error.message
    error = assert_raises(TypeError) { Parket::Schema.new(nil) }
    assert_equal "expected an Array of Parket::Field, got NilClass", error.message
  end

  def test_equality
    assert_equal schema_of("data.parquet"), schema_of("empty_table.parquet")
    assert_equal schema_of("data.parquet").hash, schema_of("empty_table.parquet").hash
    refute_equal schema_of("data.parquet"), schema_of("binary.parquet")
    refute_equal schema_of("data.parquet"), schema_of("data.parquet").fields
  end

  def test_schema_to_s_and_inspect
    assert_equal "id: int32\nname: string", schema_of("data.parquet").to_s
    assert_equal "#<Parket::Schema id: int32, name: string>", schema_of("data.parquet").inspect
    assert_equal "census_sync_tracking_internal_id: string not null",
                 schema_of("snowflake_export.parquet").to_s.lines.first.chomp
  end

  # --- frozen ----------------------------------------------------------

  def test_schema_is_frozen_all_the_way_down
    schema = schema_of("complex.parquet")
    struct = schema["struct_col"]

    assert_predicate schema, :frozen?
    assert_predicate schema.fields, :frozen?
    assert_predicate schema.names, :frozen?
    assert(schema.names.all?(&:frozen?))
    assert(schema.all?(&:frozen?))
    assert_predicate struct.name, :frozen?
    assert_predicate struct.children, :frozen?
    assert_predicate struct.children[0].children, :frozen?
    assert_predicate schema["id"].children, :frozen?
    assert_raises(FrozenError) { schema.fields << schema[0] }
    assert_raises(FrozenError) { struct.children.clear }
    assert_raises(FrozenError) { struct.name << "x" }
    # Shareable means no mutable object is reachable from the schema at all.
    assert Ractor.shareable?(schema)
  end

  def test_field_names_are_utf8
    assert_equal [Encoding::UTF_8] * 3, schema_of("repeated_cols.parquet").names.map(&:encoding)
  end
end
