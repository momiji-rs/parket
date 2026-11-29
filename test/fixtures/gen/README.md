# Generated Parquet fixtures

Do not edit anything in this directory by hand. `bundle exec rake fixtures`
rewrites every `.parquet` file and this README from the `fixtures` module of
`benchmark/tools/src/lib.rs`. `bundle exec rake fixtures:verify` decodes the
checked-in files and fails if they, or this README, no longer match the
generator.

Every file is written by arrow-rs with `created_by` set to
`parket-bench datagen v1` and without an embedded `ARROW:schema`. Generation is
byte-deterministic, so regenerating with the same arrow-rs changes nothing.

## Reading a section

Each section is rendered from the file after decoding it, not from the values
the generator meant to write:

- the Parquet schema, as arrow-rs prints it;
- one row per top-level column, with its type in parket's vocabulary.
  `Field#type` is the leading word as a Symbol (`timestamp(us, utc)` is
  `:timestamp` with `unit: :us` and `utc: true`; `decimal(9, 2)` has
  `precision: 9, scale: 2`; `fixed_binary(4)` has `length: 4`), and the text
  inside `<...>` describes `children`;
- one row per Parquet leaf column. "dictionary-only" is yes when every row
  group's chunk has a dictionary page and only dictionary-encoded data pages;
- the values, as Ruby literals of what parket is specified to return.

Small fixtures list every value per column. The closed-form fixtures list the
first three rows and the last one, and give the formula in the notes.

`cargo run --release -p parket-bench --bin datagen -- show FILE...` prints any
other small Parquet file in the same form, for example one of the files under
`../parquet-ruby`.

Conventions in the Ruby literals:

- `"...".b` is an ASCII-8BIT String; every other String is UTF-8.
- `Float::NAN` stands for a NaN, which is not `==` to itself: assert `nan?`.
- A `-0.0` is negative zero: `0.0 == -0.0`, so assert `1 / value` or `to_s`.
- Timestamps are `Time.utc(year, month, day, hour, minute, second, microseconds)`.
  A Rational such as `123456.789r` carries nanoseconds: `nsec` is 123456789.
  Naive and UTC-adjusted columns produce the same `Time`.
- Dates are proleptic Gregorian. Before 1582-10-15 the literal passes
  `Date::GREGORIAN`, because `Date.new(1, 1, 1)` alone means a Julian date.
  `Date#==` compares the day, not the calendar, so the literal equals the
  `Date.jd` value parket builds.
- Time of day is an Integer count of nanoseconds since midnight.
- Decimals are `BigDecimal`, at any scale.
- A map prints as the Hash it becomes: a repeated key keeps the last value.

Two definitions the closed forms refer to:

```ruby
CATS = %w[alpha beta gamma delta epsilon].freeze

# Stateless splitmix64 of (column, row); decides the nulls of `nested_rg` and
# of the benchmark shapes.
def h(col, i)
  mask = 0xFFFF_FFFF_FFFF_FFFF
  z = (i + col * 0x9E3779B97F4A7C15 + 0x9E3779B97F4A7C15) & mask
  z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & mask
  z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & mask
  z ^ (z >> 31)
end
```

## Files

| file | rows | row groups | bytes | contents |
|---|---|---|---|---|
| `primitives.parquet` | 8 | 1 | 3834 | Every primitive type at its limits, with a null in row 2 of each OPTIONAL column. |
| `decimals.parquet` | 6 | 1 | 1952 | DECIMAL on each physical type: INT32, INT64, FIXED_LEN_BYTE_ARRAY and BYTE_ARRAY, plus a 256-bit column. |
| `temporal.parquet` | 7 | 1 | 2764 | DATE, TIME and TIMESTAMP in every unit, both UTC-adjusted and naive. |
| `nested.parquet` | 6 | 1 | 4186 | LIST, MAP and STRUCT with a null at every level, empty containers, and a UUID leaf inside list<struct>. |
| `legacy_list.parquet` | 4 | 1 | 1822 | The pre-standard LIST encodings: a two-level list, a repeated group that is itself the element, and a bare repeated field. |
| `uuid.parquet` | 4 | 1 | 900 | FIXED_LEN_BYTE_ARRAY(16) with and without the UUID logical type. |
| `misc.parquet` | 3 | 1 | 1192 | The rarely seen annotations: the Null type, JSON, ENUM, BSON and INTERVAL. |
| `dict.parquet` | 600 | 3 | 11785 | String columns that are fully dictionary-encoded, partly dictionary-encoded, and plain. |
| `v2_zstd.parquet` | 23 | 1 | 2232 | Data page v2 with zstd, five rows per page, and the v2-only encodings. |
| `codecs.parquet` | 100 | 1 | 6098 | One REQUIRED string column per compression codec the extension is built with. |
| `rg8.parquet` | 1000 | 8 | 37105 | 1000 rows in eight row groups of 125, every column a closed form of the row index. |
| `nested_rg.parquet` | 60 | 4 | 9283 | The benchmark nested shape cut to 60 rows in four row groups of 15: lists, a struct and a map across row-group boundaries. |
| `readme.parquet` | 1000 | 4 | 22154 | The benchmark base shape cut to 1000 rows in four row groups of 250. `readme_test` runs the README examples against it as `t.parquet`. |
| `names.parquet` | 3 | 1 | 2360 | Column names with spaces, dots, non-ASCII text and punctuation. |
| `dup_names.parquet` | 3 | 1 | 768 | A file whose top-level column name `a` occurs three times. |
| `wide1000.parquet` | 2 | 1 | 76538 | 1000 REQUIRED int32 columns `c0` to `c999` and two rows. |
| `empty.parquet` | 0 | 0 | 94 | A schema and no row groups. |

17 files, 185067 bytes.

## `primitives.parquet`

Every primitive type at its limits, with a null in row 2 of each OPTIONAL column.

- 8 rows, 1 row group
- 3834 bytes, sha256 `102524b3abaf2c566d3fe10ed1f452d4f24492560bf1fb9a01ef69ba28612307`
- `i64` and `u64` rows 4 to 7 straddle the Fixnum range (`2**62 - 1` is the last Fixnum).
- `f32` row 0 is `0.1f32`, which widens exactly to `0.10000000149011612`; row 7 is the smallest subnormal.
- `f16` row 7 is the half-precision float nearest to 0.1.
- `bin` row 4 is not valid UTF-8 and row 7 is the UTF-8 encoding of "日"; both stay ASCII-8BIT.
- `req_i32` and `req_str` are REQUIRED, so their `Field#nullable` is false.

```text
message arrow_schema {
  OPTIONAL BOOLEAN bool;
  OPTIONAL INT32 i8 (INTEGER(8,true));
  OPTIONAL INT32 i16 (INTEGER(16,true));
  OPTIONAL INT32 i32;
  OPTIONAL INT64 i64;
  OPTIONAL INT32 u8 (INTEGER(8,false));
  OPTIONAL INT32 u16 (INTEGER(16,false));
  OPTIONAL INT32 u32 (INTEGER(32,false));
  OPTIONAL INT64 u64 (INTEGER(64,false));
  OPTIONAL FIXED_LEN_BYTE_ARRAY (2) f16 (FLOAT16);
  OPTIONAL FLOAT f32;
  OPTIONAL DOUBLE f64;
  OPTIONAL BYTE_ARRAY str (STRING);
  OPTIONAL BYTE_ARRAY bin;
  OPTIONAL FIXED_LEN_BYTE_ARRAY (4) fsb4;
  REQUIRED INT32 req_i32;
  REQUIRED BYTE_ARRAY req_str (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `bool` | `boolean` | true |
| `i8` | `int8` | true |
| `i16` | `int16` | true |
| `i32` | `int32` | true |
| `i64` | `int64` | true |
| `u8` | `uint8` | true |
| `u16` | `uint16` | true |
| `u32` | `uint32` | true |
| `u64` | `uint64` | true |
| `f16` | `float16` | true |
| `f32` | `float32` | true |
| `f64` | `float64` | true |
| `str` | `string` | true |
| `bin` | `binary` | true |
| `fsb4` | `fixed_binary(4)` | true |
| `req_i32` | `int32` | false |
| `req_str` | `string` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `bool` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE | 1 data v1 | no |
| `i8` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `i16` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `i32` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `i64` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `u8` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `u16` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `u32` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `u64` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `f16` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `f32` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `f64` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `str` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `bin` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `fsb4` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `req_i32` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `req_str` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "bool" => [true, false, nil, true, false, false, true, nil],
  "i8" => [-128, 127, nil, 0, -1, 1, 42, -42],
  "i16" => [-32768, 32767, nil, 0, -1, 1, 1000, -1000],
  "i32" => [-2147483648, 2147483647, nil, 0, -1, 1, 100000, -100000],
  "i64" => [-9223372036854775808, 9223372036854775807, nil, 0, 4611686018427387903, 4611686018427387904, -4611686018427387904, -4611686018427387905],
  "u8" => [0, 255, nil, 1, 127, 128, 200, 7],
  "u16" => [0, 65535, nil, 1, 32767, 32768, 50000, 7],
  "u32" => [0, 4294967295, nil, 1, 2147483647, 2147483648, 3000000000, 7],
  "u64" => [0, 18446744073709551615, nil, 1, 4611686018427387903, 4611686018427387904, 9223372036854775808, 7],
  "f16" => [1.5, 65504.0, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 0.0999755859375],
  "f32" => [0.10000000149011612, 3.4028234663852886e+38, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 1.401298464324817e-45],
  "f64" => [0.1, 1.7976931348623157e+308, nil, Float::NAN, -0.0, Float::INFINITY, -Float::INFINITY, 5.0e-324],
  "str" => ["", "héllo 🦀", nil, "a\u0000b", "日本語", "plain ascii", "  padded  ", "line\nbreak"],
  "bin" => ["".b, "\xFF\x00\xFE".b, nil, "x".b, "\xC3(".b, "\x00\x01\x02\x03".b, "plain ascii".b, "\xE6\x97\xA5".b],
  "fsb4" => ["abcd".b, "\x00\xFF\x01\x02".b, nil, "wxyz".b, "\x00\x00\x00\x00".b, "\xFF\xFF\xFF\xFF".b, "1234".b, "\xDE\xAD\xBE\xEF".b],
  "req_i32" => [1, -2, 3, -4, 5, -6, 7, -8],
  "req_str" => ["a", "b", "c", "d", "e", "f", "g", "h"],
}
```

## `decimals.parquet`

DECIMAL on each physical type: INT32, INT64, FIXED_LEN_BYTE_ARRAY and BYTE_ARRAY, plus a 256-bit column.

- 6 rows, 1 row group
- 1952 bytes, sha256 `862e110b0593b050d815919dfa398d98dc29b35e51aaacbc7b87c56d6bf5e19a`
- `d_bytes` stores each value in a different number of bytes (2, 5, 1, 1, 1).
- `d_scale0` has scale 0 and still reads as `BigDecimal`.
- `d256` is decimal(76, 38) on FIXED_LEN_BYTE_ARRAY(32): row 0 is 76 nines, row 4 is `1e-38`, row 5 is exactly 1.

```text
message arrow_schema {
  OPTIONAL INT32 d_i32 (DECIMAL(9,2));
  OPTIONAL INT64 d_i64 (DECIMAL(18,4));
  OPTIONAL FIXED_LEN_BYTE_ARRAY (16) d_flba (DECIMAL(38,10));
  OPTIONAL BYTE_ARRAY d_bytes (DECIMAL(10,2));
  OPTIONAL INT32 d_scale0 (DECIMAL(5,0));
  OPTIONAL FIXED_LEN_BYTE_ARRAY (32) d256 (DECIMAL(76,38));
}
```

| column | logical type | nullable |
|---|---|---|
| `d_i32` | `decimal(9, 2)` | true |
| `d_i64` | `decimal(18, 4)` | true |
| `d_flba` | `decimal(38, 10)` | true |
| `d_bytes` | `decimal(10, 2)` | true |
| `d_scale0` | `decimal(5, 0)` | true |
| `d256` | `decimal(76, 38)` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `d_i32` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d_i64` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d_flba` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d_bytes` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d_scale0` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d256` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "d_i32" => [BigDecimal("123.45"), BigDecimal("-9999999.99"), nil, BigDecimal("0.00"), BigDecimal("0.01"), BigDecimal("-0.01")],
  "d_i64" => [BigDecimal("99999999999999.9999"), BigDecimal("-99999999999999.9999"), nil, BigDecimal("0.0000"), BigDecimal("1.0000"), BigDecimal("-0.0001")],
  "d_flba" => [BigDecimal("9999999999999999999999999999.9999999999"), BigDecimal("-9999999999999999999999999999.9999999999"), nil, BigDecimal("0.0000000000"), BigDecimal("0.0000000001"), BigDecimal("-1234567890.1234567890")],
  "d_bytes" => [BigDecimal("123.45"), BigDecimal("-99999999.99"), nil, BigDecimal("0.00"), BigDecimal("0.01"), BigDecimal("-0.01")],
  "d_scale0" => [BigDecimal("42"), BigDecimal("-7"), nil, BigDecimal("0"), BigDecimal("99999"), BigDecimal("-99999")],
  "d256" => [BigDecimal("99999999999999999999999999999999999999.99999999999999999999999999999999999999"), BigDecimal("-99999999999999999999999999999999999999.99999999999999999999999999999999999999"), nil, BigDecimal("0.00000000000000000000000000000000000000"), BigDecimal("0.00000000000000000000000000000000000001"), BigDecimal("1.00000000000000000000000000000000000000")],
}
```

## `temporal.parquet`

DATE, TIME and TIMESTAMP in every unit, both UTC-adjusted and naive.

- 7 rows, 1 row group
- 2764 bytes, sha256 `3e791e68dd3f9d824e2e00317b85021112d1c65a09c1a22595953785ac14764e`
- The naive columns (`ts_ms`, `ts_us`, `ts_ns`) hold the same raw integers as the `_utc` ones; only `Field#utc?` differs.
- Rows: epoch, 2023-11-14 22:13:20.123456789, null, one unit before the epoch, 1900-01-01, the latest value, the earliest value.
- The latest and earliest `ts_ns` values are the int64 extremes, 2262-04-11 and 1677-09-21.
- `time_*` values read as Integer nanoseconds since midnight, whatever the stored unit.
- `date` rows 5 and 6 are 9999-12-31 and 0001-01-01 in the proleptic Gregorian calendar. `Date.jd` builds a Date that prints 0001-01-03 (Julian) for row 6 but compares equal to the literal below.

```text
message arrow_schema {
  OPTIONAL INT32 date (DATE);
  OPTIONAL INT32 time_ms (TIME(MILLIS,false));
  OPTIONAL INT64 time_us (TIME(MICROS,false));
  OPTIONAL INT64 time_ns (TIME(NANOS,false));
  OPTIONAL INT64 ts_ms (TIMESTAMP(MILLIS,false));
  OPTIONAL INT64 ts_us (TIMESTAMP(MICROS,false));
  OPTIONAL INT64 ts_ns (TIMESTAMP(NANOS,false));
  OPTIONAL INT64 ts_ms_utc (TIMESTAMP(MILLIS,true));
  OPTIONAL INT64 ts_us_utc (TIMESTAMP(MICROS,true));
  OPTIONAL INT64 ts_ns_utc (TIMESTAMP(NANOS,true));
}
```

| column | logical type | nullable |
|---|---|---|
| `date` | `date` | true |
| `time_ms` | `time(ms)` | true |
| `time_us` | `time(us)` | true |
| `time_ns` | `time(ns)` | true |
| `ts_ms` | `timestamp(ms)` | true |
| `ts_us` | `timestamp(us)` | true |
| `ts_ns` | `timestamp(ns)` | true |
| `ts_ms_utc` | `timestamp(ms, utc)` | true |
| `ts_us_utc` | `timestamp(us, utc)` | true |
| `ts_ns_utc` | `timestamp(ns, utc)` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `date` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `time_ms` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `time_us` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `time_ns` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_ms` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_us` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_ns` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_ms_utc` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_us_utc` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `ts_ns_utc` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "date" => [Date.new(1970, 1, 1), Date.new(2024, 2, 29), nil, Date.new(1969, 12, 31), Date.new(1900, 1, 1), Date.new(9999, 12, 31), Date.new(1, 1, 1, Date::GREGORIAN)],
  "time_ms" => [0, 45296789000000, nil, 1000000, 3600000000000, 86399999000000, 1000000000],
  "time_us" => [0, 45296789012000, nil, 1000, 3600000000000, 86399999999000, 1000000000],
  "time_ns" => [0, 45296789012345, nil, 1, 3600000000000, 86399999999999, 1000000000],
  "ts_ms" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123000), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999000), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(9999, 12, 31, 23, 59, 59, 999000), Time.utc(1, 1, 1, 0, 0, 0)],
  "ts_us" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123456), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999999), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(9999, 12, 31, 23, 59, 59, 999999), Time.utc(1, 1, 1, 0, 0, 0)],
  "ts_ns" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123456.789r), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999999.999r), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(2262, 4, 11, 23, 47, 16, 854775.807r), Time.utc(1677, 9, 21, 0, 12, 43, 145224.192r)],
  "ts_ms_utc" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123000), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999000), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(9999, 12, 31, 23, 59, 59, 999000), Time.utc(1, 1, 1, 0, 0, 0)],
  "ts_us_utc" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123456), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999999), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(9999, 12, 31, 23, 59, 59, 999999), Time.utc(1, 1, 1, 0, 0, 0)],
  "ts_ns_utc" => [Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(2023, 11, 14, 22, 13, 20, 123456.789r), nil, Time.utc(1969, 12, 31, 23, 59, 59, 999999.999r), Time.utc(1900, 1, 1, 0, 0, 0), Time.utc(2262, 4, 11, 23, 47, 16, 854775.807r), Time.utc(1677, 9, 21, 0, 12, 43, 145224.192r)],
}
```

## `nested.parquet`

LIST, MAP and STRUCT with a null at every level, empty containers, and a UUID leaf inside list<struct>.

- 6 rows, 1 row group
- 4186 bytes, sha256 `3d325f71da3788048eb175dcf1edc7085f46b34653868d5f9639288190f799f9`
- Row 1 is null in every nested column and row 2 is empty where the type allows it.
- `map` row 4 stores the key "k" twice (values 1 then 2); the last value wins.
- `map_int` has Integer keys, which stay Integer.
- `list_struct` row 4 holds a null struct followed by a struct whose `id` is null.
- `id` and `after` are REQUIRED scalars on either side of the nested columns, to catch a leaf walk that drifts.

```text
message arrow_schema {
  REQUIRED INT32 id;
  OPTIONAL group list (LIST) {
    REPEATED group list {
      OPTIONAL INT32 element;
    }
  }
  OPTIONAL group list_str (LIST) {
    REPEATED group list {
      OPTIONAL BYTE_ARRAY element (STRING);
    }
  }
  OPTIONAL group list_list (LIST) {
    REPEATED group list {
      OPTIONAL group element (LIST) {
        REPEATED group list {
          OPTIONAL BYTE_ARRAY element (STRING);
        }
      }
    }
  }
  OPTIONAL group map (MAP) {
    REPEATED group key_value {
      REQUIRED BYTE_ARRAY key (STRING);
      OPTIONAL INT32 value;
    }
  }
  OPTIONAL group map_int (MAP) {
    REPEATED group key_value {
      REQUIRED INT64 key;
      OPTIONAL BYTE_ARRAY value (STRING);
    }
  }
  OPTIONAL group struct {
    OPTIONAL INT32 x;
    OPTIONAL BYTE_ARRAY s (STRING);
  }
  OPTIONAL group deep {
    OPTIONAL group inner {
      OPTIONAL INT64 n;
      OPTIONAL group tags (LIST) {
        REPEATED group list {
          OPTIONAL BYTE_ARRAY element (STRING);
        }
      }
    }
    OPTIONAL BOOLEAN flag;
  }
  OPTIONAL group list_struct (LIST) {
    REPEATED group list {
      OPTIONAL group element {
        OPTIONAL FIXED_LEN_BYTE_ARRAY (16) id (UUID);
        OPTIONAL INT32 n;
      }
    }
  }
  REQUIRED INT32 after;
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int32` | false |
| `list` | `list<int32>` | true |
| `list_str` | `list<string>` | true |
| `list_list` | `list<list<string>>` | true |
| `map` | `map<string, int32>` | true |
| `map_int` | `map<int64, string>` | true |
| `struct` | `struct<x: int32, s: string>` | true |
| `deep` | `struct<inner: struct<n: int64, tags: list<string>>, flag: boolean>` | true |
| `list_struct` | `list<struct<id: uuid, n: int32>>` | true |
| `after` | `int32` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `list.list.element` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `list_str.list.element` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `list_list.list.element.list.element` | 5 / 2 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `map.key_value.key` | 2 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `map.key_value.value` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `map_int.key_value.key` | 2 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `map_int.key_value.value` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `struct.x` | 2 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `struct.s` | 2 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `deep.inner.n` | 3 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `deep.inner.tags.list.element` | 5 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `deep.flag` | 2 / 0 | UNCOMPRESSED | PLAIN, RLE | 1 data v1 | no |
| `list_struct.list.element.id` | 4 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `list_struct.list.element.n` | 4 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `after` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "id" => [0, 1, 2, 3, 4, 5],
  "list" => [[1, nil, 3], nil, [], [4], [5, 6], [nil]],
  "list_str" => [["a", nil], nil, [], ["bc", ""], ["d"], ["e", "f", "g"]],
  "list_list" => [[["a", nil], nil, []], nil, [], [["b"]], [[], ["c", "d"]], [nil]],
  "map" => [{"a" => 1, "b" => nil}, nil, {}, {"c" => 3}, {"k" => 2}, {"x" => 10, "y" => 20, "z" => 30}],
  "map_int" => [{1 => "one", 2 => nil}, nil, {}, {-5 => "neg"}, {9223372036854775807 => "max"}, {0 => "zero", 1 => "uno"}],
  "struct" => [{"x" => 1, "s" => "a"}, nil, {"x" => nil, "s" => "b"}, {"x" => 3, "s" => nil}, {"x" => nil, "s" => nil}, {"x" => 6, "s" => "f"}],
  "deep" => [{"inner" => {"n" => 1, "tags" => ["x", "y"]}, "flag" => true}, nil, {"inner" => nil, "flag" => false}, {"inner" => {"n" => nil, "tags" => nil}, "flag" => nil}, {"inner" => {"n" => 5, "tags" => []}, "flag" => true}, {"inner" => {"n" => 6, "tags" => [nil, "z"]}, "flag" => false}],
  "list_struct" => [[{"id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1}, {"id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil}], nil, [], [{"id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3}], [nil, {"id" => nil, "n" => 5}], []],
  "after" => [10, 11, 12, 13, 14, 15],
}
```

## `legacy_list.parquet`

The pre-standard LIST encodings: a two-level list, a repeated group that is itself the element, and a bare repeated field.

- 4 rows, 1 row group
- 1822 bytes, sha256 `9582e6acfc1994ec31f2890d92e3b8fe20b935b39eee55afd4edb452b8d38f48`
- arrow-rs never derives these layouts. The writer is handed this schema together with Arrow lists that have the same definition and repetition levels.
- `tuples` and `after` carry UUID leaves on either side of the legacy groups: UUID detection walks Parquet leaves beside the Arrow fields and must stay in step here.
- `bare` is a REQUIRED list (a repeated field cannot be null), so its rows are empty rather than nil.

```text
message schema {
  REQUIRED INT32 id;
  OPTIONAL group two_level (LIST) {
    REPEATED INT32 element;
  }
  OPTIONAL group tuples (LIST) {
    REPEATED group array {
      REQUIRED FIXED_LEN_BYTE_ARRAY (16) id (UUID);
      OPTIONAL INT32 n;
    }
  }
  OPTIONAL group singles (LIST) {
    REPEATED group singles_tuple {
      OPTIONAL BYTE_ARRAY s (STRING);
    }
  }
  REPEATED INT32 bare;
  REQUIRED FIXED_LEN_BYTE_ARRAY (16) after (UUID);
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int32` | false |
| `two_level` | `list<int32>` | true |
| `tuples` | `list<struct<id: uuid, n: int32>>` | true |
| `singles` | `list<struct<s: string>>` | true |
| `bare` | `list<int32>` | false |
| `after` | `uuid` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `two_level.element` | 2 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `tuples.array.id` | 2 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `tuples.array.n` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `singles.singles_tuple.s` | 3 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `bare` | 1 / 1 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `after` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "id" => [0, 1, 2, 3],
  "two_level" => [[1, 2], nil, [], [3]],
  "tuples" => [[{"id" => "00010203-0405-0607-0809-0a0b0c0d0e0f", "n" => 1}, {"id" => "550e8400-e29b-41d4-a716-446655440000", "n" => nil}], nil, [], [{"id" => "ffffffff-ffff-ffff-ffff-ffffffffffff", "n" => 3}]],
  "singles" => [[{"s" => "p"}], nil, [], [{"s" => nil}, {"s" => "q"}]],
  "bare" => [[7, 8], [], [9], []],
  "after" => ["123e4567-e89b-12d3-a456-426614174000", "00010203-0405-0607-0809-0a0b0c0d0e0f", "550e8400-e29b-41d4-a716-446655440000", "ffffffff-ffff-ffff-ffff-ffffffffffff"],
}
```

## `uuid.parquet`

FIXED_LEN_BYTE_ARRAY(16) with and without the UUID logical type.

- 4 rows, 1 row group
- 900 bytes, sha256 `ee5882080e2f5e017fe66d8fdb6c20587356e083723d629db155d7672e624e40`
- `raw16` holds the same bytes as `id` but is not annotated, so it stays a 16-byte ASCII-8BIT String.

```text
message arrow_schema {
  REQUIRED FIXED_LEN_BYTE_ARRAY (16) id (UUID);
  OPTIONAL FIXED_LEN_BYTE_ARRAY (16) maybe (UUID);
  REQUIRED FIXED_LEN_BYTE_ARRAY (16) raw16;
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `uuid` | false |
| `maybe` | `uuid` | true |
| `raw16` | `fixed_binary(16)` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `maybe` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `raw16` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "id" => ["00010203-0405-0607-0809-0a0b0c0d0e0f", "550e8400-e29b-41d4-a716-446655440000", "ffffffff-ffff-ffff-ffff-ffffffffffff", "00000000-0000-0000-0000-000000000000"],
  "maybe" => ["123e4567-e89b-12d3-a456-426614174000", nil, "00010203-0405-0607-0809-0a0b0c0d0e0f", nil],
  "raw16" => ["\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0A\x0B\x0C\x0D\x0E\x0F".b, "U\x0E\x84\x00\xE2\x9BA\xD4\xA7\x16DfUD\x00\x00".b, "\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF".b, "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00".b],
}
```

## `misc.parquet`

The rarely seen annotations: the Null type, JSON, ENUM, BSON and INTERVAL.

- 3 rows, 1 row group
- 1192 bytes, sha256 `feadbff296eac4b6b58d01074bb4d35f1ad53a1661c920e77f079b02222e601c`
- `nothing` is INT32 annotated UNKNOWN: every value is nil.
- `json` reads as a UTF-8 String; `enum` and `bson` follow Arrow and read as ASCII-8BIT.
- `interval` is unsupported: a scan that selects it raises `Parket::UnsupportedError`, and a scan of the other columns works.

```text
message arrow_schema {
  REQUIRED INT32 id;
  OPTIONAL INT32 nothing (UNKNOWN);
  OPTIONAL BYTE_ARRAY json (JSON);
  OPTIONAL BYTE_ARRAY enum (ENUM);
  OPTIONAL BYTE_ARRAY bson (BSON);
  OPTIONAL FIXED_LEN_BYTE_ARRAY (12) interval (INTERVAL);
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int32` | false |
| `nothing` | `null` | true |
| `json` | `string` | true |
| `enum` | `binary` | true |
| `bson` | `binary` | true |
| `interval` | `interval` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `nothing` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `json` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `enum` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `bson` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `interval` | 1 / 0 | UNCOMPRESSED | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "id" => [1, 2, 3],
  "nothing" => [nil, nil, nil],
  "json" => ["{\"a\":1}", nil, "[]"],
  "enum" => ["RED".b, "GREEN".b, nil],
  "bson" => ["\x05\x00\x00\x00\x00".b, nil, "\x05\x00\x00\x00\x00".b],
  # "interval" raises Parket::UnsupportedError when selected
}
```

## `dict.parquet`

String columns that are fully dictionary-encoded, partly dictionary-encoded, and plain.

- 600 rows, 3 row groups of 200 rows
- 11785 bytes, sha256 `0a4466084f9c43d843607d0ed717183662fe944dbee622b4fb9dd7e2fb36232d`
- Row `i` of 600: `cat` is nil when `i % 10 == 9`, else `%w[alpha beta gamma delta epsilon][i % 5]`; `code` is `format("code-%02d", i % 50)`; `fallback` is `format("value-%04d", i)`; `plain` is `"p#{i}"`.
- `cat` and `code` pass the dictionary gate in every row group (a dictionary page, and every data page RLE_DICTIONARY).
- `fallback` starts each chunk dictionary-encoded and falls back to PLAIN once its 300-byte dictionary limit is hit, so it has a dictionary page but fails the gate.
- `plain` has dictionary encoding switched off.
- Data pages hold 50 rows, so each 200-row chunk spans four pages that share one dictionary.

```text
message arrow_schema {
  OPTIONAL BYTE_ARRAY cat (STRING);
  REQUIRED BYTE_ARRAY code (STRING);
  OPTIONAL BYTE_ARRAY fallback (STRING);
  OPTIONAL BYTE_ARRAY plain (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `cat` | `string` | true |
| `code` | `string` | false |
| `fallback` | `string` | true |
| `plain` | `string` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `cat` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 4 data v1 | yes |
| `code` | 0 / 0 | SNAPPY | PLAIN, RLE_DICTIONARY | 1 dictionary, 4 data v1 | yes |
| `fallback` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 4 data v1 | no |
| `plain` | 1 / 0 | SNAPPY | PLAIN, RLE | 4 data v1 | no |

```ruby
# rows as `each_row(as: :array)` yields them
["alpha", "code-00", "value-0000", "p0"], # row 0
["beta", "code-01", "value-0001", "p1"], # row 1
["gamma", "code-02", "value-0002", "p2"], # row 2
[nil, "code-49", "value-0599", "p599"], # row 599
# nil cells per column: cat 60
```

## `v2_zstd.parquet`

Data page v2 with zstd, five rows per page, and the v2-only encodings.

- 23 rows, 1 row group
- 2232 bytes, sha256 `8a1014506e53ebae87c6f478e108ec1d76b56aa9872e172d8cfd1a6dd674edf6`
- Row `i` of 23: `id` is `i`; `s` is nil when `i % 3 == 0`, else `"s#{i}"`; `cat` is `%w[alpha beta gamma delta epsilon][i % 5]`; `flag` is nil when `i % 7 == 6`, else `i.even?`; `tags` is nil when `i % 4 == 3`, else `Array.new(i % 4) { |k| "t#{i}-#{k}" }`.
- `id` and `s` have dictionary encoding off, so they use DELTA_BINARY_PACKED and DELTA_BYTE_ARRAY; `flag` uses RLE.
- The scalar chunks have five data pages each and `tags` has three, so `offset:` and `limit:` land inside and across pages.

```text
message arrow_schema {
  REQUIRED INT64 id;
  OPTIONAL BYTE_ARRAY s (STRING);
  REQUIRED BYTE_ARRAY cat (STRING);
  OPTIONAL BOOLEAN flag;
  OPTIONAL group tags (LIST) {
    REPEATED group list {
      OPTIONAL BYTE_ARRAY element (STRING);
    }
  }
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int64` | false |
| `s` | `string` | true |
| `cat` | `string` | false |
| `flag` | `boolean` | true |
| `tags` | `list<string>` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | ZSTD(ZstdLevel(1)) | DELTA_BINARY_PACKED | 5 data v2 | no |
| `s` | 1 / 0 | ZSTD(ZstdLevel(1)) | RLE, DELTA_BYTE_ARRAY | 5 data v2 | no |
| `cat` | 0 / 0 | ZSTD(ZstdLevel(1)) | PLAIN, RLE_DICTIONARY | 1 dictionary, 5 data v2 | yes |
| `flag` | 1 / 0 | ZSTD(ZstdLevel(1)) | RLE | 5 data v2 | no |
| `tags.list.element` | 3 / 1 | ZSTD(ZstdLevel(1)) | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 3 data v2 | yes |

```ruby
# rows as `each_row(as: :array)` yields them
[0, nil, "alpha", true, []], # row 0
[1, "s1", "beta", false, ["t1-0"]], # row 1
[2, "s2", "gamma", true, ["t2-0", "t2-1"]], # row 2
[22, "s22", "gamma", true, ["t22-0", "t22-1"]], # row 22
# nil cells per column: s 8, flag 3, tags 5
```

## `codecs.parquet`

One REQUIRED string column per compression codec the extension is built with.

- 100 rows, 1 row group
- 6098 bytes, sha256 `76bc01f91244e4c95921dba227b2082fbbbc30c2f9d5fc9d01f85846ecaea77f`
- Row `i` of 100 in column `c` is `format("%s-%03d", c, i)`, for example `"gzip-042"`.
- `lz4` is the Hadoop-framed LZ4 codec; `lz4_raw` is the block format.

```text
message arrow_schema {
  REQUIRED BYTE_ARRAY uncompressed (STRING);
  REQUIRED BYTE_ARRAY snappy (STRING);
  REQUIRED BYTE_ARRAY gzip (STRING);
  REQUIRED BYTE_ARRAY brotli (STRING);
  REQUIRED BYTE_ARRAY lz4 (STRING);
  REQUIRED BYTE_ARRAY lz4_raw (STRING);
  REQUIRED BYTE_ARRAY zstd (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `uncompressed` | `string` | false |
| `snappy` | `string` | false |
| `gzip` | `string` | false |
| `brotli` | `string` | false |
| `lz4` | `string` | false |
| `lz4_raw` | `string` | false |
| `zstd` | `string` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `uncompressed` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `snappy` | 0 / 0 | SNAPPY | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `gzip` | 0 / 0 | GZIP(GzipLevel(6)) | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `brotli` | 0 / 0 | BROTLI(BrotliLevel(1)) | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `lz4` | 0 / 0 | LZ4 | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `lz4_raw` | 0 / 0 | LZ4_RAW | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `zstd` | 0 / 0 | ZSTD(ZstdLevel(1)) | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# rows as `each_row(as: :array)` yields them
["uncompressed-000", "snappy-000", "gzip-000", "brotli-000", "lz4-000", "lz4_raw-000", "zstd-000"], # row 0
["uncompressed-001", "snappy-001", "gzip-001", "brotli-001", "lz4-001", "lz4_raw-001", "zstd-001"], # row 1
["uncompressed-002", "snappy-002", "gzip-002", "brotli-002", "lz4-002", "lz4_raw-002", "zstd-002"], # row 2
["uncompressed-099", "snappy-099", "gzip-099", "brotli-099", "lz4-099", "lz4_raw-099", "zstd-099"], # row 99
```

## `rg8.parquet`

1000 rows in eight row groups of 125, every column a closed form of the row index.

- 1000 rows, 8 row groups of 125 rows
- 37105 bytes, sha256 `5785d38b4d601224d1664960b1e544cda41dfc7d0f499620a4176220eea38b4a`
- Row group `g` holds rows `125 * g ... 125 * (g + 1)`.
- Row `i`: `id` is `i`; `n` is nil when `i % 7 == 3`, else `i * 3 - 1000`; `x` is nil when `i % 11 == 5`, else `i * 0.25`; `s` is nil when `i % 5 == 4`, else `"row-#{i}"`; `g` is `"g#{i / 125}"`; `d` is nil when `i % 13 == 0`, else `Date.new(1970, 1, 1) + i`; `sparse` is `i` in the odd row groups and nil in the even ones; `flag` is `i.even?`.
- `sparse` is entirely null in row groups 0, 2, 4 and 6, so their statistics have no min or max.
- `g` is constant within a row group, so its statistics have `min == max`.
- The file key-value metadata is `{"purpose" => "row-group pushdown tests", "empty" => "", "no_value" => nil, "unicode κλειδί" => "値 ✓"}`.

```text
message arrow_schema {
  REQUIRED INT64 id;
  OPTIONAL INT32 n;
  OPTIONAL DOUBLE x;
  OPTIONAL BYTE_ARRAY s (STRING);
  REQUIRED BYTE_ARRAY g (STRING);
  OPTIONAL INT32 d (DATE);
  OPTIONAL INT32 sparse;
  REQUIRED BOOLEAN flag;
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int64` | false |
| `n` | `int32` | true |
| `x` | `float64` | true |
| `s` | `string` | true |
| `g` | `string` | false |
| `d` | `date` | true |
| `sparse` | `int32` | true |
| `flag` | `boolean` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 0 / 0 | SNAPPY | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `n` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `x` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `s` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `g` | 0 / 0 | SNAPPY | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `d` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `sparse` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `flag` | 0 / 0 | SNAPPY | PLAIN | 1 data v1 | no |

```ruby
# rows as `each_row(as: :array)` yields them
[0, -1000, 0.0, "row-0", "g0", nil, nil, true], # row 0
[1, -997, 0.25, "row-1", "g0", Date.new(1970, 1, 2), nil, false], # row 1
[2, -994, 0.5, "row-2", "g0", Date.new(1970, 1, 3), nil, true], # row 2
[999, 1997, 249.75, nil, "g7", Date.new(1972, 9, 26), 999, false], # row 999
# nil cells per column: n 143, x 91, s 200, d 77, sparse 500
```

## `nested_rg.parquet`

The benchmark nested shape cut to 60 rows in four row groups of 15: lists, a struct and a map across row-group boundaries.

- 60 rows, 4 row groups of 15 rows
- 9283 bytes, sha256 `ffdaa9400ce18e5a45a345e4b3d6479cd82f977dc8a4ca489724bfa08df9fd5d`
- Row `i`, with `h` and `CATS` as defined under "Reading a section": `id` is `i`; `tags` is `Array.new(i % 4) { |k| CATS[(i + k) % 5] }`; `nums` is `Array.new(h(20, i) % 6) { |k| i * 10 + k }`; `point` is `{"x" => i * 0.5, "y" => -(i.to_f), "label" => CATS[i % 5]}` (so `y` is `-0.0` in row 0); `attrs` is `(0...i % 3).to_h { |k| ["k#{k}", i % 1000 + k] }`.
- A nested cell is nil when `h(col, i) % 100 < 10`, with `col` 1 for `tags`, 2 for `nums`, 3 for `point` and 4 for `attrs`.
- Every column is OPTIONAL; `id` has no nulls.

```text
message arrow_schema {
  OPTIONAL INT64 id;
  OPTIONAL group tags (LIST) {
    REPEATED group list {
      OPTIONAL BYTE_ARRAY element (STRING);
    }
  }
  OPTIONAL group nums (LIST) {
    REPEATED group list {
      OPTIONAL INT64 element;
    }
  }
  OPTIONAL group point {
    OPTIONAL DOUBLE x;
    OPTIONAL DOUBLE y;
    OPTIONAL BYTE_ARRAY label (STRING);
  }
  OPTIONAL group attrs (MAP) {
    REPEATED group key_value {
      REQUIRED BYTE_ARRAY key (STRING);
      OPTIONAL INT32 value;
    }
  }
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int64` | true |
| `tags` | `list<string>` | true |
| `nums` | `list<int64>` | true |
| `point` | `struct<x: float64, y: float64, label: string>` | true |
| `attrs` | `map<string, int32>` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `tags.list.element` | 3 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `nums.list.element` | 3 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `point.x` | 2 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `point.y` | 2 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `point.label` | 2 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `attrs.key_value.key` | 2 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `attrs.key_value.value` | 3 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# rows as `each_row(as: :array)` yields them
[0, nil, [0, 1, 2], {"x" => 0.0, "y" => -0.0, "label" => "alpha"}, {}], # row 0
[1, ["beta"], [10, 11, 12, 13], {"x" => 0.5, "y" => -1.0, "label" => "beta"}, {"k0" => 1}], # row 1
[2, ["gamma", "delta"], [20, 21, 22, 23, 24], {"x" => 1.0, "y" => -2.0, "label" => "gamma"}, {"k0" => 2, "k1" => 3}], # row 2
[59, ["epsilon", "alpha", "beta"], [590, 591, 592, 593], {"x" => 29.5, "y" => -59.0, "label" => "epsilon"}, {"k0" => 59, "k1" => 60}], # row 59
# nil cells per column: tags 9, nums 6, point 7, attrs 9
```

## `readme.parquet`

The benchmark base shape cut to 1000 rows in four row groups of 250. `readme_test` runs the README examples against it as `t.parquet`.

- 1000 rows, 4 row groups of 250 rows
- 22154 bytes, sha256 `2cf19484f23067901ab39b3dd7d371902736770d17030d7f1cb3e18439397532`
- Row `i`: `id` is `i`; `age` is `i % 100`; `score` is `i * 0.5`; `name` is `"user-#{i}"`; `cat` is `%w[alpha beta gamma delta epsilon][i % 5]`.
- Every column is OPTIONAL and none has a null, like the 2M-row `benchmark/data/base.parquet`.
- The file key-value metadata is `{"dataset" => "readme"}`.

```text
message arrow_schema {
  OPTIONAL INT64 id;
  OPTIONAL INT32 age;
  OPTIONAL DOUBLE score;
  OPTIONAL BYTE_ARRAY name (STRING);
  OPTIONAL BYTE_ARRAY cat (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int64` | true |
| `age` | `int32` | true |
| `score` | `float64` | true |
| `name` | `string` | true |
| `cat` | `string` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `id` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `age` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `score` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `name` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `cat` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# rows as `each_row(as: :array)` yields them
[0, 0, 0.0, "user-0", "alpha"], # row 0
[1, 1, 0.5, "user-1", "beta"], # row 1
[2, 2, 1.0, "user-2", "gamma"], # row 2
[999, 99, 499.5, "user-999", "epsilon"], # row 999
```

## `names.parquet`

Column names with spaces, dots, non-ASCII text and punctuation.

- 3 rows, 1 row group
- 2360 bytes, sha256 `10ff5464bdd9435365c8625580d1e6f9c9a094f504c6853526457d07e3e40ed1`
- Column `k` (0-based) holds `[10 * k, 10 * k + 1, 10 * k + 2]`.
- `dot.ted` and `a.b.c` are single top-level columns, not paths.

```text
message arrow_schema {
  REQUIRED INT32 plain;
  REQUIRED INT32 with space;
  REQUIRED INT32 dot.ted;
  REQUIRED INT32 a.b.c;
  REQUIRED INT32 中文欄位;
  REQUIRED INT32 été;
  REQUIRED INT32 🦀 crab;
  REQUIRED INT32 CamelCase;
  REQUIRED INT32 1digit;
  REQUIRED INT32 kebab-case;
  REQUIRED INT32 it's;
  REQUIRED INT32 semi;colon;
}
```

| column | logical type | nullable |
|---|---|---|
| `plain` | `int32` | false |
| `with space` | `int32` | false |
| `dot.ted` | `int32` | false |
| `a.b.c` | `int32` | false |
| `中文欄位` | `int32` | false |
| `été` | `int32` | false |
| `🦀 crab` | `int32` | false |
| `CamelCase` | `int32` | false |
| `1digit` | `int32` | false |
| `kebab-case` | `int32` | false |
| `it's` | `int32` | false |
| `semi;colon` | `int32` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `plain` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `with space` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `dot.ted` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `a.b.c` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `中文欄位` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `été` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `🦀 crab` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `CamelCase` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `1digit` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `kebab-case` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `it's` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `semi;colon` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "plain" => [0, 1, 2],
  "with space" => [10, 11, 12],
  "dot.ted" => [20, 21, 22],
  "a.b.c" => [30, 31, 32],
  "中文欄位" => [40, 41, 42],
  "été" => [50, 51, 52],
  "🦀 crab" => [60, 61, 62],
  "CamelCase" => [70, 71, 72],
  "1digit" => [80, 81, 82],
  "kebab-case" => [90, 91, 92],
  "it's" => [100, 101, 102],
  "semi;colon" => [110, 111, 112],
}
```

## `dup_names.parquet`

A file whose top-level column name `a` occurs three times.

- 3 rows, 1 row group
- 768 bytes, sha256 `e7b2731d2fcb383e605fddba9449d4391e925359e0ccf598cd1daad0dc8ff0d6`
- `columns: ["a"]` resolves to the first `a` (the Integers 1, 2, 3).
- A hash-shaped scan of all columns raises `Parket::Error`; `as: :array` yields all four values per row.

```text
message arrow_schema {
  REQUIRED INT32 a;
  REQUIRED BYTE_ARRAY b (STRING);
  REQUIRED INT32 a;
  REQUIRED BYTE_ARRAY a (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `a` | `int32` | false |
| `b` | `string` | false |
| `a` | `int32` | false |
| `a` | `string` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `a` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `b` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `a` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `a` | 0 / 0 | UNCOMPRESSED | PLAIN, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# rows as `each_row(as: :array)` yields them
[1, "x", 10, "p"], # row 0
[2, "y", 20, "q"], # row 1
[3, "z", 30, "r"], # row 2
```

## `wide1000.parquet`

1000 REQUIRED int32 columns `c0` to `c999` and two rows.

- 2 rows, 1 row group
- 76538 bytes, sha256 `12029c2c6171d8c1f3140ce1d978b43653a23cda495dc7b1070167c08d061312`
- Column `c#{k}` holds `[10 * k, 10 * k + 1]`.
- Statistics, dictionaries and the offset index are switched off to keep the file small.

```text
message arrow_schema {
  REQUIRED INT32 c0;
  REQUIRED INT32 c1;
  REQUIRED INT32 c2;
  ... 995 more columns of the same form ...
  REQUIRED INT32 c998;
  REQUIRED INT32 c999;
}
```

| column | logical type | nullable |
|---|---|---|
| `c0` | `int32` | false |
| `c1` | `int32` | false |
| `c2` | `int32` | false |
| ... 995 more ... | | |
| `c998` | `int32` | false |
| `c999` | `int32` | false |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c0` | 0 / 0 | UNCOMPRESSED | PLAIN | 1 data v1 | no |
| `c1` | 0 / 0 | UNCOMPRESSED | PLAIN | 1 data v1 | no |
| `c2` | 0 / 0 | UNCOMPRESSED | PLAIN | 1 data v1 | no |
| ... 995 more ... | | | | | |
| `c998` | 0 / 0 | UNCOMPRESSED | PLAIN | 1 data v1 | no |
| `c999` | 0 / 0 | UNCOMPRESSED | PLAIN | 1 data v1 | no |

```ruby
# rows as `each_row(as: :array)` yields them
# row 0: [0, 10, 20, ... 995 more ..., 9980, 9990]
# row 1: [1, 11, 21, ... 995 more ..., 9981, 9991]
```

## `empty.parquet`

A schema and no row groups.

- 0 rows, no row groups
- 94 bytes, sha256 `784db0df09ed345f1946510789de0ebfc094a86b7e343700ec856eedc48d03cb`
- `each_row` and `each_batch` yield nothing; `num_rows` and `num_row_groups` are 0.

```text
message arrow_schema {
  REQUIRED INT64 id;
  OPTIONAL BYTE_ARRAY s (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `id` | `int64` | false |
| `s` | `string` | true |

```ruby
# column => every value, in row order
{
  "id" => [],
  "s" => [],
}
```
