# pyarrow fixtures

Do not edit anything in this directory by hand except `gen.py`.
`bundle exec rake fixtures:pyarrow` runs `gen.py` under pyarrow
26.0.1 (it needs `uv` and network access) and rewrites this
README from the files. `bundle exec rake fixtures:verify` fails if the
README no longer matches them.

These are files arrow-rs cannot write: an embedded `ARROW:schema` that
names dictionary, large, view and null types, INT96 timestamps, and a map
with a repeated key. `gen.py` says why each one exists.

The sections below are printed by `datagen show`, which decodes each file
the way parket does (the embedded Arrow schema is ignored) and lists the
values parket is specified to return. `../gen/README.md` explains the
layout and the conventions of the Ruby literals.

## `dictionary_int.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 4 rows, 1 row group
- 524 bytes, sha256 `31f515c76f2e19c6fc517e576af815a96fd90f6ba0039ad150c34bd9cc9b3c1a`

```text
message schema {
  OPTIONAL INT64 c;
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `int64` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => [1, 2, 1, nil],
}
```

## `dictionary_string.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 4 rows, 1 row group
- 456 bytes, sha256 `3a4dd226f3dad474cd5f533e66a2c337c3c453dd88a42e086c022be1cc6d4549`

```text
message schema {
  OPTIONAL BYTE_ARRAY c (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `string` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => ["a", "b", "a", nil],
}
```

## `large_string.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 3 rows, 1 row group
- 420 bytes, sha256 `33c52cf4141274c116610cd681911b7430803fefc125511590e090885944d2fc`

```text
message schema {
  OPTIONAL BYTE_ARRAY c (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `string` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => ["a", nil, "ccc"],
}
```

## `map_dup_keys.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 1 row, 1 row group
- 838 bytes, sha256 `388be38e97e0be84c908cc73e6933a9ce32d29209401214d87e6cb62fbaa75ea`

```text
message schema {
  OPTIONAL group c (MAP) {
    REPEATED group key_value {
      REQUIRED BYTE_ARRAY key (STRING);
      OPTIONAL BYTE_ARRAY value (STRING);
    }
  }
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `map<string, string>` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c.key_value.key` | 2 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |
| `c.key_value.value` | 3 / 1 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => [{"k" => "b"}],
}
```

## `null_type.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 2 rows, 1 row group
- 371 bytes, sha256 `660fbf9535644032ba3f53ffe6fe320e867bc6052d5a0ad574980271eb6e11c9`

```text
message schema {
  OPTIONAL INT32 c (UNKNOWN);
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `null` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => [nil, nil],
}
```

## `string_view.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 3 rows, 1 row group
- 420 bytes, sha256 `9980c4a6981a894cecb0da59cb3aea9aa6f8ebd7e61a96bf048789695007a88a`

```text
message schema {
  OPTIONAL BYTE_ARRAY c (STRING);
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `string` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => ["a", nil, "ccc"],
}
```

## `ts_int96.parquet`

Written by `parquet-cpp-arrow version 26.0.1`; file key-value metadata keys: ["ARROW:schema"].

- 4 rows, 1 row group
- 406 bytes, sha256 `aa63a692b8cfa569fd8c430fe640f0deffd0f4a52eda4c7bfc8e871066ef5246`

```text
message schema {
  OPTIONAL INT96 c;
}
```

| column | logical type | nullable |
|---|---|---|
| `c` | `timestamp(ns)` | true |

| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |
|---|---|---|---|---|---|
| `c` | 1 / 0 | SNAPPY | PLAIN, RLE, RLE_DICTIONARY | 1 dictionary, 1 data v1 | yes |

```ruby
# column => every value, in row order
{
  "c" => [Time.utc(2023, 11, 14, 22, 13, 20, 0.001r), nil, Time.utc(1970, 1, 1, 0, 0, 0), Time.utc(1969, 12, 31, 23, 59, 59, 999999.999r)],
}
```
