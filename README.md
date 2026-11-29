# parket

[![CI](https://github.com/momiji-rs/parket/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/momiji-rs/parket/actions/workflows/ci.yml)
[![Gem Version](https://img.shields.io/gem/v/parket)](https://rubygems.org/gems/parket)
[![Ruby](https://img.shields.io/badge/ruby-%3E%3D%203.3-CC342D)](parket.gemspec)
[![License](https://img.shields.io/github/license/momiji-rs/parket)](LICENSE)

Parket reads [Apache Parquet](https://parquet.apache.org/) files from Ruby.
It is a Rust extension on the Apache arrow-rs `parquet` crate (60.2), and
its own code is the layer between Arrow and Ruby: it turns decoded Arrow
arrays straight into Ruby objects, hands numeric columns over as packed
buffers without making an object per value, decodes on threads of its own,
and reads only the columns, row groups and rows a scan asks for.

```ruby
require "parket"

Parket.open("t.parquet") do |f|
  f.num_rows                                    # => 1000
  f.each_row(limit: 1).first
  # => {"id" => 0, "age" => 0, "score" => 0.0, "name" => "user-0", "cat" => "alpha"}
end
```

## Status

Version 0.1 is the first milestone: **the read path only**. There is no
writer yet; writing is the second milestone.

- Released on RubyGems.org as precompiled gems for six platforms and as a
  source gem (see [Install](#install)), and as the `parket` crate on
  crates.io, which is the Rust source of the extension.
- Developed on macOS (arm64) with Ruby 3.4. CI runs the suite with Ruby
  3.3 (the oldest the gemspec allows), 3.4 and 4.0 on Linux x86_64 and
  arm64 (glibc) and on macOS arm64, and with Ruby 3.4 on Alpine (musl,
  x86_64). The suite has not been run on macOS x86_64 or on musl arm64;
  on those the precompiled gem is installed and reads fixtures before a
  release, and no more.
- Windows is not supported: the extension reads files with `pread` and
  refuses to compile for a target that is not unix. Big-endian targets are
  refused as well.
- The API below is what the code does today. It may still change before
  1.0.

The [known limitations](#robustness-and-known-limitations) are part of the
status: read them before pointing parket at files you do not trust.

## Install

```sh
gem install parket
```

or `gem "parket"` in a Gemfile. Ruby 3.3 or later.

Nothing is compiled where a precompiled gem fits. There is one for each
of these platforms, each with a binary for Ruby 3.3, 3.4 and 4.0:

| platform | runs on |
|---|---|
| `x86_64-linux-gnu`, `aarch64-linux-gnu` | Linux with glibc 2.30 or later (Ubuntu 20.04, Debian 11, RHEL 9, Amazon Linux 2023 and newer) |
| `x86_64-linux-musl`, `aarch64-linux-musl` | Alpine and other musl systems |
| `arm64-darwin`, `x86_64-darwin` | macOS |

Anywhere else (another Ruby minor version, another platform) RubyGems
installs the source gem and compiles the extension, which takes a minute
or two and needs Rust 1.88 or later with `cargo`, a C compiler and
libclang.

One case where the precompiled gem that gets installed does not work: **a
glibc older than 2.30** (RHEL 8, Amazon Linux 2). The gem installs, and
`require "parket"` then raises a `LoadError` that says what to do, which
is to compile it instead: `gem install parket --platform ruby`, or with
Bundler `bundle config set force_ruby_platform true`.

On an image without a C compiler, such as a bare `ruby:3.4-alpine`,
`gem install parket` works as it is. `bundle install` does not, and the
reason is not parket: its dependency `bigdecimal` has no precompiled gems,
and Bundler resolves it to the newest version instead of the one Ruby
ships, then has to compile it. Either give the image a C compiler
(`apk add build-base`; no Rust is needed), or pin bigdecimal to the
version that Ruby comes with, for example `gem "bigdecimal", "3.1.8"` on
Ruby 3.4.13, which Bundler then uses as installed.

The glibc gems are named `-linux-gnu` and not `-linux` on purpose: next to
a musl gem of the same version, RubyGems 3.5 and 3.6 install a plain
`-linux` gem on Alpine, where it cannot load.

From a checkout:

```sh
git clone https://github.com/momiji-rs/parket
cd parket
bundle install
bundle exec rake compile        # builds the extension into lib/parket/
bundle exec rake test
```

The gem depends on `bigdecimal` (decimal columns read as `BigDecimal`) and
`rb_sys`. `require "parket"` loads `date` and `bigdecimal`.

## Quick start

Every example in this README is run by the test suite against
[`test/fixtures/gen/readme.parquet`](test/fixtures/gen/README.md), copied
to `t.parquet`: 1000 rows in four row groups of 250, where row `i` has
`id` = `i` (int64), `age` = `i % 100` (int32), `score` = `i * 0.5`
(float64), `name` = `"user-#{i}"` and `cat` = one of five words. Results
are shown as Ruby 3.4 prints them.

```ruby
require "parket"

Parket.open("t.parquet") do |f|
  f.num_rows                                    # => 1000
  f.num_row_groups                              # => 4
  f.column_names                                # => ["id", "age", "score", "name", "cat"]
  f.schema["score"].type                        # => :float64

  # Rows, one Hash each (or one Array each with as: :array).
  f.each_row(columns: %w[id name], limit: 2).to_a
  # => [{"id" => 0, "name" => "user-0"}, {"id" => 1, "name" => "user-1"}]
  f.each_row(as: :array).first                  # => [0, 0, 0.0, "user-0", "alpha"]

  # Batches: one Array per column. This file has four row groups of 250
  # rows, and a batch never spans two row groups.
  f.each_batch(columns: %w[age]).map { |cols| cols["age"].sum }
  # => [11125, 13625, 11125, 13625]

  # One numeric column as packed bytes, with no Ruby object per value.
  f.column("score").to_buffer                   # => #<Parket::Buffer float64 size=1000 nulls=0>
end
```

`Parket.open` with a block closes the reader when the block exits and
returns the block's value. Without a block it returns the
`Parket::Reader`, which the caller closes:

```ruby
reader = Parket.open("t.parquet")
reader.inspect      # => "#<Parket::Reader path=\"t.parquet\" rows=1000 row_groups=4>"
reader.close        # => nil
reader.closed?      # => true
reader.close        # => nil
```

A reader that is never closed is closed when it is garbage collected.

## Rows

`each_row` yields one row at a time and returns the reader. A row is a
`Hash` of column name to value, or with `as: :array` an `Array` of the
values in column order.

```ruby
Parket.open("t.parquet") do |f|
  rows = f.each_row(limit: 3).to_a
  rows[1]
  # => {"id" => 1, "age" => 1, "score" => 0.5, "name" => "user-1", "cat" => "beta"}

  f.each_row(as: :array, columns: %w[name id]).first    # => ["user-0", 0]

  # Each row is a new, unfrozen container.
  rows[0].frozen?                                       # => false
  # Keys are frozen Strings: the same objects in every row and in the schema.
  rows[0].keys[0].frozen?                               # => true
  rows[0].keys[0].equal?(rows[1].keys[0])               # => true
  rows[0].keys[0].equal?(f.schema.names[0])             # => true
  # Every String value is frozen too.
  rows[0]["name"].frozen?                               # => true
end
```

What to know about the values:

- **Every String is frozen**, keys and values alike. Call `dup` (or unary
  `+`) on one you want to change.
- **The same String object may appear in more than one row.** A string
  column whose values repeat is read through its dictionary, with one
  String per distinct value, when the file stores it that way and the scan
  is long enough for that to pay. Which columns and scans are read this
  way is a matter of speed and not part of the API: rely on the values,
  not on `equal?`.
- Hashes, Arrays, `Time` and `Date` values are new objects for every cell
  and are not frozen. A `BigDecimal` is frozen, as every `BigDecimal` is.
- `nil` stands for a null at every level.

Without a block, `each_row` returns an `Enumerator` that knows its size.
The arguments are checked when the Enumerator is made, not at its first
`next`, and every run of it is a scan of its own.

```ruby
Parket.open("t.parquet") do |f|
  f.each_row.size                                       # => 1000
  f.each_row(row_groups: 0, offset: 200).size           # => 50

  f.each_row.lazy.select { |row| row["age"] > 97 }.map { |row| row["id"] }.first(3)
  # => [98, 99, 198]
  f.each_row(columns: %w[id]).each_slice(400).map(&:size)   # => [400, 400, 200]

  rows = f.each_row(columns: %w[id])
  rows.next                                             # => {"id" => 0}
  rows.peek                                             # => {"id" => 1}
end
```

`break`, `next`, `return`, `throw` and an exception raised in the block
behave as in any Ruby iterator, and a scan may run inside the block of
another scan of the same reader:

```ruby
Parket.open("t.parquet") do |f|
  f.each_row { |row| break row["name"] if row["id"] == 2 }      # => "user-2"
  f.each_row(limit: 1) { |row| row }.equal?(f)                  # => true
end
```

A file in which two columns have the same name cannot be read as Hashes:
that raises `Parket::Error`. Read it with `as: :array`, or select columns
by name, in which case a name stands for the first column that has it.

## Batches

`each_batch` yields the file a batch of rows at a time: a `Hash` of column
name to `Array` of values, or with `as: :array` an `Array` of those Arrays
in column order. It is the faster way to loop over a file in Ruby, because
it builds one container per batch and column instead of one per row.

```ruby
Parket.open("t.parquet") do |f|
  f.each_batch(size: 2, columns: %w[id cat]).first
  # => {"id" => [0, 1], "cat" => ["alpha", "beta"]}
  f.each_batch(size: 2, as: :array, columns: %w[id cat]).first
  # => [[0, 1], ["alpha", "beta"]]

  # size: is the most rows of a batch; the default is 8192.
  f.each_batch(size: 100).map { |cols| cols["id"].size }.tally  # => {100 => 8, 50 => 4}
  f.each_batch(size: 100).size                                  # => 12
  f.each_batch.size                                             # => 4

  total = 0
  f.each_batch(columns: %w[age]) { |cols| total += cols["age"].sum }
  total                                                         # => 49500
end
```

- A batch holds at most `size` rows and **never spans two row groups**.
  Within a row group every batch but the last holds exactly `size` of the
  rows selected there, so batch shapes do not depend on the thread count.
- A file with no rows yields nothing.
- The Hash and its Arrays are new and unfrozen. Keys and String values are
  frozen and may be shared, as for rows.
- Without a block, `each_batch` returns an Enumerator whose `size` is the
  number of batches.

## Selecting data

`each_row`, `each_batch` and `column` take the same options for reading
less than the whole file. Only the selected columns are decoded, and row
groups that a scan does not need are never read from the file.

| option | value | meaning |
|---|---|---|
| `columns:` | Array of String or Symbol | Top-level column names, matched exactly (a name with a `.` in it is a name like any other). The output has these columns in this order. `nil`, the default, reads every column in file order. |
| `row_groups:` | Integer, Array of Integers, or Range | The row groups to read, in the order given. A Range may be open at either end. An empty Array or Range selects no rows. `nil` reads all of them in file order. |
| `offset:` | Integer | How many of the selected rows to skip first. Default 0. |
| `limit:` | Integer or `nil` | How many rows to read after that. `nil` reads the rest. |
| `size:` | Integer, at least 1 | `each_batch` only: the most rows of a batch. Default 8192. |
| `as:` | `:hash` or `:array` | `each_row` and `each_batch` only: the shape of what is yielded. |

`offset:` and `limit:` count rows after `row_groups:` is applied, in the
order the row groups are read.

```ruby
Parket.open("t.parquet") do |f|
  f.each_row(columns: [:cat, :id], limit: 1).first              # => {"cat" => "alpha", "id" => 0}
  f.each_row(row_groups: 2, columns: %w[id]).first              # => {"id" => 500}
  f.each_row(row_groups: 1..2).size                             # => 500
  f.each_row(row_groups: 2.., columns: %w[id]).first            # => {"id" => 500}

  # Row group 3 first, then row group 0; skip 249 rows, read 3.
  f.each_row(row_groups: [3, 0], offset: 249, limit: 3, columns: %w[id]).map { |row| row["id"] }
  # => [999, 0, 1]

  f.column("id", row_groups: 3, limit: 3).to_a                  # => [750, 751, 752]
end
```

Arguments are checked before anything is read:

| mistake | raises |
|---|---|
| an unknown column name | `Parket::ColumnNotFoundError`, whose message lists the first 20 names of the file |
| `columns: []`, or a name given twice | `ArgumentError` |
| a column name that is not a String or Symbol | `TypeError` |
| a row group index that is negative or past the last row group (negative indices do not count from the end, also as the end of a Range) | `IndexError` |
| a row group given twice | `ArgumentError` |
| a row group index that is not an Integer | `TypeError` |
| a negative or non-Integer `offset:` or `limit:`, a `size:` below 1, an `as:` other than `:hash` or `:array` | `ArgumentError` |

An `offset:`, `limit:` or `size:` larger than the file means the same as
the number of rows in the file.

Within a row group, the rows before `offset:` are passed over by their
page headers without being decoded, unless a list or a map column is
selected: then they are decoded and dropped, 8,192 rows at a time, which
takes as long as reading them. Such a scan is decoded on a decode thread
if the reader has any, whatever its `limit:`.

### Pruning row groups by their statistics

Parket has no `where:`. What it gives a caller is each row group's
statistics and a `row_groups:` option, so that a scan can leave out the
row groups that cannot hold what it is looking for:

```ruby
Parket.open("t.parquet") do |f|
  f.row_groups.map { |g| [g["id"].statistics.min, g["id"].statistics.max] }
  # => [[0, 249], [250, 499], [500, 749], [750, 999]]

  groups = f.row_groups.select { |g| g["id"].statistics.max >= 600 }.map(&:index)
  groups                                                        # => [2, 3]
  f.each_row(row_groups: groups, columns: %w[id]).count { |row| row["id"] >= 600 }
  # => 400
end
```

The row groups left in still hold rows the condition does not match (here
ids 500 to 599), so the condition is applied to the rows as well.

A file need not have statistics, and a chunk of nothing but nulls has no
largest value. Where that can happen, ask for `g["id"].statistics&.max`
and keep the row group when the answer is `nil`. See
[Schema and metadata](#schema-and-metadata) for when else `min` and `max`
are `nil`.

## Typed buffers

`column(name).to_buffer` reads one column into a `Parket::Buffer`: a
frozen binary String holding every value at a fixed width, little-endian,
one after the other. No Ruby object is made per value.

```ruby
Parket.open("t.parquet") do |f|
  buffer = f.column("score").to_buffer
  buffer                                        # => #<Parket::Buffer float64 size=1000 nulls=0>
  buffer.type                                   # => :float64
  buffer.size                                   # => 1000
  buffer.item_size                              # => 8
  buffer.bytesize                               # => 8000

  # to_s is the packed String itself: frozen, binary, not a copy.
  buffer.to_s.bytesize                          # => 8000
  buffer.to_s.frozen?                           # => true
  buffer.to_s.encoding == Encoding::BINARY      # => true
  buffer.to_s.equal?(buffer.to_s)               # => true

  # pack_format is the String#unpack directive of one element.
  buffer.pack_format                            # => "E"
  buffer.to_s.unpack("#{buffer.pack_format}3")  # => [0.0, 0.5, 1.0]

  # to_io_buffer is a read-only IO::Buffer over the same bytes.
  buffer.io_type                                # => :f64
  buffer.to_io_buffer.readonly?                 # => true
  buffer.to_io_buffer.get_value(buffer.io_type, 2 * buffer.item_size)   # => 1.0

  # Nulls: none in this column.
  buffer.null_count                             # => 0
  buffer.validity                               # => nil

  # The row selection options of a scan apply.
  f.column("age", row_groups: 1, limit: 4).to_buffer.to_a       # => [50, 51, 52, 53]
end
```

What each column type is packed as:

| column type | `Buffer#type` | `pack_format` | `io_type` | the numbers are |
|---|---|---|---|---|
| boolean | `:uint8` | `"C"` | `:U8` | 0 or 1 |
| int8, int16, int32, int64 | `:int8` … `:int64` | `"c"`, `"s<"`, `"l<"`, `"q<"` | `:S8`, `:s16`, `:s32`, `:s64` | the values |
| uint8, uint16, uint32, uint64 | `:uint8` … `:uint64` | `"C"`, `"S<"`, `"L<"`, `"Q<"` | `:U8`, `:u16`, `:u32`, `:u64` | the values |
| float32, float64 | `:float32`, `:float64` | `"e"`, `"E"` | `:f32`, `:f64` | the values |
| date | `:int32` | `"l<"` | `:s32` | days since 1970-01-01 |
| time | `:int32` (ms) or `:int64` (us, ns) | `"l<"` or `"q<"` | `:s32` or `:s64` | time since midnight in the column's unit, `buffer.field.unit` |
| timestamp | `:int64` | `"q<"` | `:s64` | time since 1970-01-01 00:00:00 in the column's unit; `buffer.field.utc?` says whether that is an instant in UTC |

Every other type (strings, binary, fixed-length binary, UUID, decimal,
float16, list, map, struct) has no packed form: `to_buffer` raises
`Parket::UnsupportedError`, and `column(name).to_a` reads the column as
Ruby objects instead.

```ruby
Parket.open("t.parquet") do |f|
  f.column("name").to_a.first(2)                # => ["user-0", "user-1"]
  begin
    f.column("name").to_buffer
  rescue Parket::UnsupportedError => e
    e.message.include?("has no packed form")    # => true
  end
end
```

**Nulls.** The bytes of a null are zero, which a consumer cannot tell from
a value of zero. `null_count` says whether the column has any. If it has,
`validity` is a frozen binary String with one bit per element, the first
element in the lowest bit of the first byte, set where the element has a
value; it is `nil` when there is no null. The bits after the last element
are zero, and the bitmap is padded with zero bytes to a multiple of 8
bytes.

**Reading a buffer from Ruby.** `to_a`, `[]` and `each` (a Buffer is
`Enumerable`) unpack the bytes into Integers and Floats, with `nil` for
nulls. The numbers are the stored ones: a date is its day count and a
timestamp its count in the column's unit, not a `Date` or a `Time`.

```ruby
Parket.open("t.parquet") do |f|
  buffer = f.column("id", offset: 10, limit: 5).to_buffer
  buffer.to_a                                   # => [10, 11, 12, 13, 14]
  buffer[0]                                     # => 10
  buffer[-1]                                    # => 14
  buffer[5]                                     # => nil
  buffer.sum                                    # => 60
end
```

**When not to use a buffer.** A buffer does not make a loop in Ruby
faster. `to_a`, `[]` and `each` build the Integers and Floats that
`each_batch` would have built directly, after an extra copy. Use a buffer
when the consumer takes the column whole and never makes a Ruby object per
value: a numeric library, `IO::Buffer`, a C extension, a socket. For a
loop in Ruby, use `each_batch`.

Nor is reading a buffer always much cheaper than reading an Array. Ruby
holds small Integers and most Floats without allocating anything, so an
Array of an integer or float column costs little more than its buffer.
The difference is large where every value would be an object: a date or a
timestamp column, whose Array holds a `Date` or a `Time` per row.

A buffer does not convert to a String by itself (there is no `to_str`):
ask for `to_s`.

With [numo-narray](https://github.com/ruby-numo/numo-narray), which wraps
a frozen String without copying it. This block is **not run by the test
suite**, because parket does not depend on Numo:

```rb
require "numo/narray"

Parket.open("t.parquet") do |f|
  buffer = f.column("score").to_buffer
  scores = Numo::DFloat.from_binary(buffer.to_s)      # raises on an empty column
  scores.sum

  if buffer.validity
    valid = Numo::Bit.from_binary(buffer.validity, [buffer.validity.bytesize * 8])
  end
end
```

A buffer read holds the whole column in memory twice at its end, once in
Rust and once as the Ruby String. An INT96 timestamp column is packed as
64-bit nanoseconds; if the selected rows hold a moment outside the years
1677 to 2262, `to_buffer` raises `Parket::UnsupportedError` rather than
pack another moment in its place (`to_a` reads such a column exactly).
Finding that out takes a second decode of the column; see
[INT96 timestamps](#int96-timestamps).

## Schema and metadata

```ruby
Parket.open("t.parquet") do |f|
  schema = f.schema
  schema.names                                  # => ["id", "age", "score", "name", "cat"]
  schema.size                                   # => 5
  schema.map(&:type)                            # => [:int64, :int32, :float64, :string, :string]
  schema.key?(:score)                           # => true
  schema.to_s.lines.first                       # => "id: int64\n"

  field = schema["score"]
  field.name                                    # => "score"
  field.type                                    # => :float64
  field.nullable?                               # => true
  field.physical_type                           # => :double
  field.to_s                                    # => "float64"
  schema[0].equal?(schema[:id])                 # => true
  schema["nope"]                                # => nil

  f.metadata                                    # => {"dataset" => "readme"}
  f.created_by                                  # => "parket-bench datagen v1"
  f.format_version                              # => 1
  f.path                                        # => "t.parquet"
end
```

`Parket::Schema` is the top-level fields of the file, in file order. It is
`Enumerable` over `Parket::Field`, and has `fields`, `names`, `size`,
`[]` (by String, Symbol or Integer index; `nil` if there is none), `fetch`
(raises `Parket::ColumnNotFoundError` or `IndexError`, or calls its block),
`key?` and `to_s`.

`Parket::Field` is a frozen `Data` object:

| member | value |
|---|---|
| `name` | frozen String |
| `type` | `:boolean`, `:int8`, `:int16`, `:int32`, `:int64`, `:uint8`, `:uint16`, `:uint32`, `:uint64`, `:float16`, `:float32`, `:float64`, `:string`, `:binary`, `:fixed_binary`, `:uuid`, `:date`, `:time`, `:timestamp`, `:decimal`, `:interval`, `:list`, `:map`, `:struct` or `:null` |
| `nullable` (`nullable?`) | whether a value may be `nil` |
| `physical_type` | the Parquet storage type of a leaf: `:boolean`, `:int32`, `:int64`, `:int96`, `:float`, `:double`, `:byte_array` or `:fixed_len_byte_array`; `nil` for a list, map or struct |
| `precision`, `scale` | Integers for `:decimal`, otherwise `nil` |
| `unit` | `:ms`, `:us` or `:ns` for `:time` and `:timestamp`, otherwise `nil` |
| `utc` (`utc?`) | for `:timestamp`: `true` if the values are instants adjusted to UTC, `false` if they are wall-clock readings without a zone; `nil` for every other type |
| `length` | the byte width of `:fixed_binary` and `:uuid`, otherwise `nil` |
| `children` | frozen Array of Fields: the element of a list, the key and value of a map, the members of a struct; empty for a leaf |

`Field#to_s` is the type as text: `"int32"`, `"decimal(12, 2)"`,
`"timestamp(us, UTC)"`, `"time(ms)"`, `"fixed_binary(16)"`, `"list<int32>"`,
`"map<string, int32>"`, `"struct<x: int32, s: string>"`.

Row groups, their column chunks and the statistics of each chunk:

```ruby
Parket.open("t.parquet") do |f|
  f.row_groups.size                             # => 4
  group = f.row_groups[1]
  group.index                                   # => 1
  group.num_rows                                # => 250
  group.compressed_size                         # => 4734
  group.byte_size                               # => 8760
  group.columns.map(&:path)                     # => ["id", "age", "score", "name", "cat"]

  chunk = group["name"]
  chunk.physical_type                           # => :byte_array
  chunk.compression                             # => :snappy
  chunk.encodings                               # => [:plain, :rle, :rle_dictionary]
  chunk.num_values                              # => 250
  chunk.compressed_size                         # => 1336
  chunk.uncompressed_size                       # => 3302

  stats = chunk.statistics
  stats.min                                     # => "user-250"
  stats.max                                     # => "user-499"
  stats.null_count                              # => 0
  stats.distinct_count                          # => nil
  stats.min_exact?                              # => true
end
```

- `Reader#row_groups` is a frozen Array of `Parket::RowGroup`
  (`index`, `num_rows`, `byte_size`, `compressed_size`, `columns`), in
  file order. It holds no reference to the reader and stays valid after
  `close`.
- `RowGroup#[]` takes the path of a leaf column (String or Symbol) or an
  Integer position in `columns`. The path of a top-level column is its
  name; a column inside a list, map or struct is named by the way down to
  it, as in `group["tags.list.element"]`.
- `Parket::ColumnChunk` has `path`, `physical_type`, `compression`,
  `encodings`, `num_values`, `compressed_size`, `uncompressed_size` and
  `statistics`. Counts and sizes are the file's own figures.
- `Parket::Statistics` has `min`, `max`, `null_count`, `distinct_count`,
  `min_exact` and `max_exact`. `ColumnChunk#statistics` is `nil` when the
  file keeps none for the chunk.
- `min` and `max` are the objects a cell of the column reads as (an
  Integer, a Float, a String, a `Date`, a `Time`, a `BigDecimal`, `true`
  or `false`), and they are frozen. They are what the writer stated;
  nothing compares them with the data.
- `min` and `max` are `nil` when the file does not state them, always for
  a column inside a list, map or struct, and when what the file states
  cannot be relied on: values an old writer compared in another order
  than the type's (unsigned integers, strings, binary), INT96 timestamps,
  NaN, or a string cut inside a character.
- `min_exact` / `max_exact` say whether the file states that the bound is
  a value the chunk really holds; a writer may shorten a long string to
  something that is still a bound. They are `false` when the file does
  not say.

`Reader#num_rows` is the sum of the row groups' row counts.

## Type mapping

Types come from the Parquet schema alone. The Arrow schema that pyarrow
and other Arrow writers embed in a file is ignored, so a pandas
categorical column, a `large_string` or a `string_view` column reads as
the plain string column it is stored as, and the name of a time zone is
not available.

`nil` stands for a null at every level.

| Parquet type | `Field#type` | Ruby value | `to_buffer` |
|---|---|---|---|
| BOOLEAN | `:boolean` | `true` / `false` | `:uint8`, 0 or 1 |
| INT32 / INT64, also annotated INT(8…64, signed) | `:int8` … `:int64` | `Integer` | same width |
| INT(8…64, unsigned) | `:uint8` … `:uint64` | `Integer` (a uint64 above 2^63 is read as itself, not as a negative number) | same width |
| FLOAT16 | `:float16` | `Float` | no |
| FLOAT | `:float32` | `Float`, widened exactly: 0.1 stored as a float reads as `0.10000000149011612` | `:float32` |
| DOUBLE | `:float64` | `Float` | `:float64` |
| BYTE_ARRAY annotated STRING (UTF8) or JSON | `:string` | frozen UTF-8 `String` | no |
| BYTE_ARRAY without annotation, ENUM, BSON | `:binary` | frozen ASCII-8BIT `String` | no |
| FIXED_LEN_BYTE_ARRAY(n) | `:fixed_binary` | frozen ASCII-8BIT `String` of n bytes | no |
| FIXED_LEN_BYTE_ARRAY(16) annotated UUID | `:uuid` | frozen UTF-8 `String` of 36 characters, lowercase, as in `"550e8400-e29b-41d4-a716-446655440000"` | no |
| DATE | `:date` | `Date` | `:int32`, days |
| TIME (ms, us, ns) | `:time` | `Integer`: nanoseconds since midnight, whatever the column's unit | `:int32` (ms) or `:int64`, in the column's unit |
| TIMESTAMP (ms, us, ns), adjusted to UTC | `:timestamp`, `utc?` true | `Time` in UTC, nanoseconds kept | `:int64`, in the column's unit |
| TIMESTAMP (ms, us, ns), not adjusted to UTC | `:timestamp`, `utc?` false | `Time` labelled UTC that carries the wall-clock reading | `:int64`, in the column's unit |
| INT96 | `:timestamp`, unit `:ns`, `utc?` false | `Time` labelled UTC, exact also outside the range of 64-bit nanoseconds | `:int64` nanoseconds (raises outside 1677 to 2262) |
| DECIMAL on INT32, INT64, FIXED_LEN_BYTE_ARRAY or BYTE_ARRAY, precision up to 76 | `:decimal` | `BigDecimal`, also at scale 0 | no |
| LIST, including the legacy two-level layouts | `:list` | `Array` | no |
| MAP | `:map` | `Hash`; keys are converted like any value of their type | no |
| group (struct) | `:struct` | `Hash` with frozen String keys | no |
| a column of the UNKNOWN type (always null) | `:null` | `nil` | no |
| INTERVAL | `:interval` | cannot be read: `Parket::UnsupportedError` | no |

Details that differ from what one might expect:

- **Time of day is an Integer**, not a `Time`: a count of nanoseconds
  since midnight has no date to be on.
- **A timestamp without a zone is still a UTC `Time`.** Ruby has no
  zoneless time, so the `Time` carries the wall-clock fields the file
  holds (`hour`, `min`, …) under a UTC label. `field.utc?` tells the two
  kinds of timestamp column apart.
- **A `Date` before 1582-10-15 prints in the Julian calendar.** Parquet
  dates are proleptic Gregorian day counts and parket builds them with
  `Date.jd`, so the day is right and `==` to
  `Date.new(year, month, day, Date::GREGORIAN)`, but `to_s` shows what
  Ruby's default calendar calls that day. Call `gregorian` on the value to
  print it as stored.
- **JSON columns are checked.** A STRING column is validated as UTF-8 by
  arrow-rs when it is decoded; a JSON column is validated by parket cell
  by cell. Either raises `Parket::FormatError` on bytes that are not
  UTF-8, so a UTF-8 String from parket always has a valid encoding. ENUM
  and BSON columns are binary.
- **A map keeps one entry per Ruby key.** If a file repeats a key in one
  map, the last value wins. Keys that are different in the file but the
  same key to a Ruby Hash collapse the same way: a map with both `0.0`
  and `-0.0` as keys reads as one entry.
- A struct with two members of the same name cannot be a Hash: selecting
  such a column raises `Parket::UnsupportedError`.
- A column whose type parket cannot read raises
  `Parket::UnsupportedError`, naming the column, **only if it is
  selected**: `columns:` reads the rest of the file.

### INT96 timestamps

An INT96 value is a day number and the nanoseconds of that day, and it
can name moments far outside what 64-bit nanoseconds hold (1677 to 2262).
arrow-rs hands it out as one 64-bit count that wraps around, so parket
decodes every INT96 leaf twice, once as nanoseconds and once as seconds,
and puts the two together: `each_row`, `each_batch` and `Column#to_a`
return the exact moment for every value the 96 bits can hold, and
`Column#to_buffer` raises rather than pack a wrapped one.

- **Cost.** Only the INT96 leaves are decoded twice, not the other
  members of a struct, list or map they sit in. Measured on two million
  INT96 values in four row groups (snappy), against a single decode:
  `to_buffer` takes about twice as long (30 ms against 14 ms on the
  calling thread, 9 ms against 4.5 ms on four threads), and `to_a` and
  `each_batch` 20 to 30% longer. A single-pass decode is not possible
  through arrow-rs 60.2 and is left for later.
- **Spark's last years.** Spark keeps timestamps as 64-bit microseconds
  and its conversion to INT96 wraps around for moments after about the
  year 287,600: they are written as a day some 300,000 years before the
  epoch. Parket reads exactly that range of values back as Spark means
  them (years 287,600 to 294,247). A file from another writer that means
  a moment between about 297,000 BC and 290,300 BC cannot say so, and
  reads as Spark's.

## Input sources

`Parket.open(source, threads: nil)` takes:

| source | how it is read |
|---|---|
| `String` | Always a path. Its bytes are used as given, in any encoding. The path has to name a regular file: a FIFO, socket or device raises `Errno::ESPIPE`, a directory `Errno::EISDIR`. |
| `File` | Flushed, then read at offsets through a duplicate of its descriptor. Its position is neither used nor moved, and it may be closed while the reader is open. A `Tempfile` is read the same way, also after it was unlinked. `Reader#path` is `nil`. |
| any other `IO`, or a `File` that is a pipe or socket | Read to its end, as bytes, and held in memory. |
| an object with `read` and no `to_path` (`StringIO`) | `read` is called once and the bytes are held in memory. |
| an object with `to_path` (`Pathname`) | Treated as a path. |
| anything else | `TypeError` |

A String is never taken for the bytes of a file. For bytes in memory:

```ruby
require "stringio"

bytes = File.binread("t.parquet")
Parket.open(StringIO.new(bytes)) { |f| f.num_rows }             # => 1000
Parket.open(StringIO.new(bytes)) { |f| f.path }                 # => nil

File.open("t.parquet", "rb") do |io|
  io.read(4)                                                    # => "PAR1"
  Parket.open(io) { |f| f.each_row(columns: %w[id]).first }     # => {"id" => 0}
  io.pos                                                        # => 4
end
```

A source that is not a path or a `File` is held in memory whole for as
long as the reader is open; there is no streaming read.

A `Parket::Reader` is immutable once it is open. It may be shared between
threads, and every scan keeps its own state, so scans of one reader may
run side by side and inside one another.

`close` is idempotent. After it, every method that reads raises
`Parket::ClosedError`, an Enumerator made earlier included; `path`,
`inspect`, `closed?` and `close` still answer. A scan that is under way
when its reader is closed raises `Parket::ClosedError` at its next batch
of rows, which for `each_row` can be some rows later.

## Threads and the GVL

`threads:` is the most decode threads a scan on the reader starts. `nil`
uses `Parket.default_threads`, which starts as the environment variable
`PARKET_THREADS` if that is set, and otherwise as the number of processors
or 4, whichever is less. `0` decodes on the calling thread.

```ruby
Parket.open("t.parquet", threads: 0) { |f| f.each_row.count }   # => 1000
Parket.open("t.parquet", threads: 8) { |f| f.each_row.count }   # => 1000

before = Parket.default_threads
Parket.default_threads = 2
Parket.default_threads                                          # => 2
Parket.default_threads = before
```

A scan yields the same values in the same order and the same batches
whatever the count. What the threads do:

- **They only decode.** Decompressing pages and decoding them into Arrow
  arrays happens on the decode threads, which run no Ruby code. Ruby
  objects are built, and the block is called, on the calling thread.
- A scan starts its own threads and they end with it; there is no pool. A
  scan of less than about 128 KiB of compressed data starts none and
  decodes on the calling thread, which is faster for a file that small.
- Each row group is one decode task. A long row group of flat columns
  whose pages are large is cut into ranges of rows, so that several
  threads share it; a row group with a list or a map column selected is
  always one task. A scan starts no more threads than it has tasks.
- A scan holds decoded batches ready ahead of the calling thread: up to
  about 8 MiB per decode thread and 64 MiB in all. That memory is outside
  Ruby's heap.
- An Enumerator that is abandoned half-read keeps its threads and what
  they have decoded until it is garbage collected.

What happens to the other Ruby threads of the process:

- **`each_row`, `each_batch` and `Column#to_a` hold the GVL while they
  build Ruby objects**, which is most of their time. They are scheduled
  like any Ruby code that computes: other Ruby threads get their turn at
  Ruby's normal time slice (about 100 ms), not sooner. Decode threads make
  these scans faster; they do not make them yield more often. A scan
  releases the GVL only while it waits for a decode thread, and only once
  such a wait has lasted five milliseconds.
- **`Column#to_buffer` releases the GVL** after its first five
  milliseconds and keeps it released for the rest of the read, with
  `threads: 0` as well. A read that takes less than that never lets go.
- With `threads: 0`, `each_row`, `each_batch` and `to_a` never release the
  GVL.
- Opening a file reads its footer with the GVL held.

The five milliseconds exist because giving up the GVL beside a busy Ruby
thread costs a whole time slice to get it back; a read shorter than that
is better off not letting go.

**Fork.** Decode threads do not exist in a process forked while a scan is
under way. Such a scan raises `Parket::Error` in the child once it has
used up what was decoded before the fork. A scan started in the child, on
the same reader, works.

**Ractors.** The extension is not marked Ractor-safe.

## Errors

| class | raised for |
|---|---|
| `Parket::Error` (`< StandardError`) | The base class. Raised itself for two columns of one name read as a Hash, and for a threaded scan continued in a forked child. |
| `Parket::FormatError` | Not a Parquet file, a truncated or corrupt one, or a panic inside arrow-rs (the message then starts with `arrow-rs panicked:`). |
| `Parket::UnsupportedError` | A column type parket cannot read (when selected), an encrypted file, an encrypted column (when a scan reads it), a compression codec the extension is not built with, a schema nested deeper than 64 levels, `to_buffer` on a type with no packed form. |
| `Parket::ColumnNotFoundError` | An unknown column name. The message lists the first 20 names of the file. |
| `Parket::ClosedError` | Any read after `close`. |

All four subclasses inherit from `Parket::Error`.

- Errors of the operating system keep their class: `Errno::ENOENT`,
  `Errno::EISDIR`, `Errno::EACCES` and so on, or `IOError`.
- Mistakes in arguments raise `ArgumentError`, `TypeError` or
  `IndexError`, as listed under [Selecting data](#selecting-data).
- An exception raised by the `read` of a source passes through unchanged.
- A scan that runs out of stack raises `SystemStackError`.

```ruby
require "stringio"

begin
  Parket.open("missing.parquet")
rescue SystemCallError => e
  e.class                                       # => Errno::ENOENT
end

begin
  Parket.open(StringIO.new("this is not a Parquet file"))
rescue Parket::Error => e
  e.class                                       # => Parket::FormatError
  e.message                                     # => "Invalid Parquet file. Corrupt footer"
end

Parket.open("t.parquet") do |f|
  begin
    f.each_row(columns: %w[nope]) { |row| row }
  rescue Parket::ColumnNotFoundError => e
    e.message
    # => "column \"nope\" not found; available columns: \"id\", \"age\", \"score\", \"name\", \"cat\""
  end
end

reader = Parket.open("t.parquet")
rows = reader.each_row
reader.close
begin
  rows.next
rescue Parket::ClosedError => e
  e.message                                     # => "reader is closed"
end
```

The text of a `FormatError` is mostly arrow-rs's own and changes with its
version; rescue the class.

## Robustness and known limitations

What parket does about files that are not sound:

- A damaged file ends in `Parket::FormatError`, or reads. arrow-rs panics
  on some damage instead of failing; parket catches the panic, on the
  calling thread and on decode threads, and raises `FormatError`.
- The suite reads 2,000 mutated copies of small files on every run (bits
  flipped, bytes cut and inserted, files truncated, footers swapped), in
  every way a file can be read, and requires each call to return or raise
  a `Parket::Error`, without crashing, hanging or printing; see
  `test/malformed_test.rb`.
- The rows a row group decodes to are counted against what its metadata
  declares, and a difference is a `FormatError`.
- Page checksums are **not** verified, so damage that still decodes reads
  as wrong values, without an error.

Known limitations, stated plainly:

- **A crafted file can make a scan allocate gigabytes.** A page header
  states how large its page is once decompressed and how many values a
  dictionary holds, and arrow-rs allocates and zero-fills that much before
  anything can check it. A 12 KB file with that field patched in one
  column made a scan hold 2 GiB, and 5.7 GiB with it patched in four
  selected columns; the scan need not even fail afterwards. Parket does
  not bound this. **Do not read
  untrusted files without a memory limit from outside the process** (a
  container or cgroup limit, `ulimit -v` where it is enforced), and expect
  the process to be killed when the limit is hit.
- **A column with a logical type its storage type cannot have makes the
  whole file unopenable.** For example an INT32 column annotated as UUID:
  arrow-rs refuses the schema while it decodes the footer, so
  `Parket.open` raises `FormatError` (`Cannot annotate ...`) and
  `columns:` cannot be used to read the other columns. pyarrow reads such
  files by ignoring the annotation.
- **Two file layouts written by parquet-mr and its forks are refused by
  arrow-rs 60.2**, although pyarrow reads them: a footer whose
  `ColumnMetaData` field 15 has another type than the format gives it
  (`dict-page-offset-zero.parquet` in apache/parquet-testing; fails at
  open), and a column chunk whose stated size leaves out its dictionary
  page header (`nation.dict-malformed.parquet`; the affected columns raise
  `FormatError: truncated file: Invalid page header`, the others read).
- **A column chunk with an index page is refused.** The format defines a
  page type that is neither data nor a dictionary (`INDEX_PAGE`), and no
  writer is known to produce it. arrow-rs 60.2 passes over such a page in
  two ways that disagree when the page has a body, so a scan with
  `offset:` or on several threads could return other rows than a scan of
  the whole column. Parket raises `FormatError` (`a column chunk holds a
  page that is neither a data page nor a dictionary page`) from every
  scan that gets to such a page, also when the page is empty; rows before
  it in the chunk still read.
- **`offset:` into a list or map column costs a decode of the rows
  before it** in the row group, because arrow-rs 60.2 can hang while it
  skips such rows in a damaged file. Measured on row groups of 125,000
  rows with `offset:` 120,000 rows in: 11.3 ms for all five columns of
  the nested benchmark file where skipping took 4.6 ms, and 1.8 ms
  against 0.27 ms for one list column alone. The cost grows with the
  offset inside the row group; columns that are not repeated are not
  affected.
- **INT96 timestamps are decoded twice**; see
  [INT96 timestamps](#int96-timestamps) for what that costs and for the
  one range of values that is read as Spark means it.
- **A map with both `0.0` and `-0.0` as keys reads as one entry**, because
  a Ruby Hash takes them for one key. The same holds for any two keys
  that are `eql?` in Ruby.
- **A schema nested deeper than 64 levels is refused at open** with
  `Parket::UnsupportedError`, flat columns of that file included. A
  top-level column is one level and each group around a column adds one.
- **Windows is not supported.** Big-endian targets are not either.
- **Where the suite runs** is listed under [Status](#status): Linux x86_64
  and arm64 with glibc, Alpine x86_64, macOS arm64. On macOS x86_64 and musl
  arm64 only the precompiled gem's install and a read of fixtures are
  checked.

Not implemented:

- Writing.
- Filters (`where:`), page-index and bloom-filter pruning. Pruning is by
  row-group statistics, by hand.
- Selecting part of a nested column: `columns:` takes top-level names.
- Statistics for columns inside a list, map or struct, and for INT96.
- INTERVAL columns, the LZO codec, decryption. A file with an encrypted
  footer raises `UnsupportedError` at open. A file with a plain footer and
  some encrypted columns opens and its other columns read. A scan that
  reads an encrypted column raises `UnsupportedError` when it gets to the
  column's pages, not before: an Enumerator over such a column can be
  made and asked its `size`, and a scan of no rows (`limit: 0`) returns.
- Streaming from a non-seekable source: an `IO` is read whole into memory.
- Named time zones, and everything else the embedded Arrow schema would
  add.
- Ractor support.

## Benchmarks

The benchmark compares three things on the same files, in one run:

- **parket**,
- **parquet-ruby** (the `parquet` gem, 0.9.0, its precompiled build),
- **the floor**: a Rust program that decodes the same columns with
  arrow-rs, using the same plan (threads, row ranges, batch size) as
  parket, and builds no Ruby object. It is what the read would cost if the
  binding were free.

```sh
bundle exec rake bench             # the quick suite: about 60 cases on four 2M-row files
bundle exec rake bench:full        # adds numeric, dictionary, temporal, nested and wide files
BENCH_ARGS="--only R1,B2,T1 --rounds 2" bundle exec rake bench
```

The first run builds the Rust tools into `target/bench`, installs
parquet-ruby into `benchmark/vendor/bundle` (which needs network access)
and generates the data files into `benchmark/data` (about 290 MB for the
full suite). Results are printed and also written to
`benchmark/results/<time>-<host>-<commit>.json`. The quick suite takes
about ten minutes.

How it measures: one fresh process per implementation and case, YJIT on,
three rounds of one warm-up and five repetitions with the order of the
implementations rotated per round, a `GC.start` before each repetition. A
separate untimed pass per case checks that every implementation read the
same values (against a closed form of the data where there is one).

How to read the table:

| column | meaning |
|---|---|
| `best`, `median`, `spread` | Milliseconds per call over all repetitions. Ratios use `best`. |
| `x floor` | The time divided by the floor's time: how many times the arrow-rs decode alone the call took. 1.0 would mean the binding costs nothing. For row and batch cases most of the distance is Ruby object construction, which no binding can avoid. |
| `pq/parket` | parquet-ruby's time divided by parket's, for the same data. Above 1, parket is faster. |
| `allocs` | Ruby objects allocated per call. |
| `gc (share)` | Collections per call and the share of the time spent in them. A case that is a third or more collection is listed separately: its time says more about Ruby's heap than about either gem. |
| `rss MB (scan)` | Peak resident memory of a process that makes one scan, and how much of it the scan added. |
| `stall ms` | The longest time a second Ruby thread, which wants to run every millisecond, was kept waiting during the scan. |
| `check` | Whether the values read matched. |
| `shape` | `like` if both gems hand out the same kind of objects; `native` if parket's result is cheaper by design (frozen or shared Strings, a buffer in place of an Array), so that the ratio is not like for like. |

Case names: `R` rows, `B` batches, `T` typed buffers, `O` open, `L`
limit / offset / row-group selection, `P1` the same scans at `threads:` 0,
1, 4 and 8, `C1` a scan beside a busy Ruby thread, `F` loops in pure Ruby
that build the same containers, `X` the other file shapes.

Things to keep in mind when reading a result:

- Compare within one run. The same code differs by 20% between runs on
  one machine, and by more under load; the report prints the load average
  before and after.
- Ratios against parquet-ruby on `native` cases are real for a caller who
  can use frozen, shared Strings or a buffer, and overstate the gain for
  one who cannot.
- The floor reads the file as parket does, with `pread` through one
  descriptor, so on any number of threads `x floor` compares the same
  I/O and the same decode.
- All of it is one machine and synthetic data.

### Guarding against regressions

```sh
bundle exec rake bench bench:guard   # run the quick suite, then compare it
bundle exec rake bench:guard         # compare the newest run in benchmark/results
RESULT=benchmark/results/<file>.json bundle exec rake bench:guard
```

`bench:guard` compares a run with `benchmark/baseline.json` and fails if
something moved. It never compares seconds, which differ from one session
to the next. It compares, per case:

- the Ruby objects parket allocates per call, to 0.1%: a property of the
  code, the same on any machine and under any load;
- the two ratios of the run, `x floor` and `pq/parket`, to 15% either way;
- the longest GVL stall, against a ceiling of twice the baseline's (or
  10 ms over it, where that is more).

Ratios and stalls are still times, and some are not stable enough to pin:
every case of the temporal and decimal file, every scan of all columns in
batches, and whatever a run reports as `GC BOUND` or `MAJOR GC`. For
those only the allocations are compared, and the guard lists them. On a
busy machine the ratios move by more than the tolerance; the guard says
so when the load average of the run was high.

`bundle exec rake bench:baseline` writes the baseline from a run (the
newest, or `RESULT=`). It belongs to a run of the full suite on a quiet
machine, and is committed with the change that moved the numbers.

### Results

Four runs, made within an hour on 2026-11-28 (local time, UTC-6; the
result files are named by their start in UTC, which was already
2026-11-29). The code is the working tree this README describes, not yet
committed: the report prints it as `6a52010 (dirty)`.

| run | command | started | load average before | load average after | problems the report listed |
|---|---|---|---|---|---|
| A | `bundle exec rake bench` | 22:48 | 6.54 10.02 11.31 | 8.38 9.35 10.13 | 1 |
| B | `BENCH_ARGS="--rounds 2 --reps 3" bundle exec rake bench:full` | 22:57 | 7.71 9.07 10.0 | 6.33 6.49 7.79 | 3 |
| C | `bundle exec rake bench` | 23:08 | 4.51 5.85 7.41 | 6.6 6.5 7.0 | none |
| D | `bundle exec rake bench` | 23:36 | 3.38 3.9 4.78 | 4.1 4.18 4.51 | 1 |

- **Machine.** Mac Studio, Apple M2 Max (8 performance and 4 efficiency
  cores), 32 GB, macOS 26.6.2 (Darwin 25.6.0, arm64).
- **Software.** Ruby 3.4.13 with YJIT; rustc 1.99.1 (Homebrew); parquet and
  arrow 60.2.0, magnus 0.9.4, rb-sys 0.9.130; parquet-ruby 0.9.0, its
  precompiled arm64-darwin gem. `Parket.default_threads` was 4.
- **Load. The machine was not idle in any of the runs.** Test suites of
  other projects ran on it throughout, and the one-minute load average
  was between 3.4 and 8.4 at the ends of the runs, on 12 cores. The ratios
  of a run compare times taken minutes apart under the same load and
  stand; the milliseconds are not those of an idle machine.
- **Checks.** In all four runs every worker finished, every result was
  checked (`ok` against the closed form of the data; in run B, where a
  shape has none, `agree` between the two gems, or `mapped` for the one
  column they read as different objects by design, a time of day), and
  the report called the run sound.

The tables below are run D, the quietest of the four. Times are the best
of 15 repetitions (3 processes of 5) in milliseconds per call, as the
report prints them. Each file holds two million rows of five columns
(`id` int64, `age` int32, `score` float64, `name` a string that is
different in every row, `cat` one of five strings), snappy, 26.7 MB in
one row group unless the case says otherwise.

| case | what | parket | parquet-ruby | floor | pq/parket | x floor | pq/parket in runs A, B, C |
|---|---|---:|---:|---:|---:|---:|---:|
| R1 | rows as hashes: `each_row` | 258.5 | 853.2 | 15.63 | 3.30 | 16.54 | 2.99, 3.14, 3.37 |
| R2 | rows as arrays: `each_row(as: :array)` | 162.6 | 717.4 | 15.63 | 4.41 | 10.40 | 4.17, 4.23, 4.27 |
| B1 | batches, all five columns: `each_batch` | 76.77 | 543.2 | 15.63 | 7.08 | 4.91 | 6.13, 6.75, 5.99 |
| B2 | batches, three numeric columns: `each_batch(columns: %w[id age score])` | 8.79 | 217.0 | 7.91 | 24.70 | 1.11 | 21.39, 22.80, 19.42 |
| B4 | batches, one string column: `each_batch(columns: %w[name])` | 66.82 | 171.6 | 6.92 | 2.57 | 9.65 | 2.70, 2.64, 2.70 |
| T1 | typed buffer: `column("score").to_buffer` | 4.00 | 61.41 | 3.38 | 15.37 | 1.18 | 14.80, 17.61, 15.37 |
| T3 | typed buffers of `id`, `age` and `score` | 9.18 | 193.6 | 7.53 | 21.08 | 1.22 | 19.97, 20.97, 21.03 |
| L1 | limit: `each_row(limit: 1000)` | 1.90 | 2.50 | 1.76 | 1.31 | 1.08 | 1.33, 1.34, 1.32 |
| L2 | offset and limit: `each_row(offset: 1_000_000, limit: 1000)` | 0.7999 | 412.5 | 0.6578 | 516 | 1.22 | 501, 525, 546 |
| L3 | one row group of sixteen: `each_row(row_groups: 15)`, 125,000 rows | 17.88 | 830.9 | 3.17 | 46.47 | 5.64 | 47.65, 48.78, 47.19 |
| O1 | open: `Parket.open { num_rows }` | 0.0142 | 0.0340 | 0.0121 | 2.39 | 1.18 | 2.33, 2.34, 2.35 |

What parquet-ruby runs in each row: `Parquet.each_row` for R1 and R2,
`Parquet.each_column(batch_size: 8192)` with the same columns for the B
cases, and for O1 `Parquet.metadata`. It has no buffers, so T1 and T3
set a parket buffer against its `each_column` Arrays of the same columns.
It has no `offset:` or `row_groups:` either, so in L2 and L3 it reads and
throws away the rows before the ones asked for (a million, and 1,875,000),
and L1 is `each_row` with a `break` after 1,000 rows. The L2 and L3 ratios
are what pushdown is worth against having none, not a decoding speed.

`threads:`, from the same run. Each cell is parket's time and, in
brackets, the floor's on the same number of threads:

| scan | file | `threads: 0` | `threads: 1` | `threads: 4` | `threads: 8` |
|---|---|---:|---:|---:|---:|
| `each_row` | one row group | 298.2 (42.95) | 262.9 (43.29) | 265.7 (15.63) | 268.9 (10.20) |
| `each_batch` | one row group | 118.5 (42.95) | 76.08 (43.29) | 76.66 (15.63) | 76.73 (10.20) |
| `each_batch`, three numeric columns | one row group | 24.12 (20.58) | 21.67 (20.77) | 8.82 (7.91) | 6.95 (5.41) |
| `column("score").to_buffer` | one row group | 10.61 (10.32) | 10.91 (10.37) | 3.96 (3.38) | 3.15 (2.30) |
| `each_row` | 16 row groups | 307.8 (52.92) | 256.6 (51.89) | 264.1 (14.39) | 268.0 (8.60) |
| `each_batch` | 16 row groups | 127.0 (52.92) | 75.86 (51.89) | 75.70 (14.39) | 76.74 (8.60) |
| `each_batch`, three numeric columns | 16 row groups | 28.51 (24.16) | 25.24 (24.30) | 8.14 (6.75) | 7.02 (4.26) |
| `column("score").to_buffer` | 16 row groups | 12.94 (12.04) | 12.80 (12.03) | 3.98 (3.36) | 2.85 (2.09) |

Threads pay where decoding is most of the work: numeric batches and
buffers are 2.7 to 3.5 times faster on four threads than on none, and
stay at 1.1 to 1.2 times their floor. Rows gain 10 to 20%. Batches of
all columns are 1.5 to 1.7 times faster with one decode thread than with
none and gain nothing from more, because what is left is building Ruby
objects on the calling thread. Eight threads against four made numeric
batches and buffers 1.2 to 1.4 times faster and left the others where
they were. One decode thread gives a buffer nothing: on the file of one
row group `to_buffer` was 3% slower with one thread than with none
(10.91 ms against 10.61 ms), which is the problem the report of run D
listed.

The other file shapes, from run B (the full suite, at two rounds of three
repetitions, so the best of 6):

| case | file | what | parket | parquet-ruby | floor | pq/parket | x floor |
|---|---|---|---:|---:|---:|---:|---:|
| X.numeric.R1 | 2M rows of 8 numeric and boolean columns | `each_row` | 303.1 | 1156.2 | 9.25 | 3.82 | 32.77 |
| X.numeric.B1 | | `each_batch` | 56.56 | 636.8 | 9.25 | 11.26 | 6.12 |
| X.numeric.T | | all 8 columns `to_buffer` | 15.01 | 692.6 | 9.72 | 46.13 | 1.55 |
| X.dict.R1 | 2M rows of 4 string columns with 5 to 100,000 distinct values | `each_row` | 273.5 | 865.7 | 8.74 | 3.17 | 31.30 |
| X.dict.B1 | | `each_batch` | 120.8 | 599.7 | 8.74 | 4.96 | 13.83 |
| X.temporal_decimal.R1 | 1M rows: 2 timestamps, date, time, 3 decimals, 10% nulls | `each_row` | 876.2 | 4524.1 | 15.04 | 5.16 | 58.25 |
| X.temporal_decimal.B1 | | `each_batch` | 853.0 | 4964.2 | 15.04 | 5.82 | 56.71 |
| X.temporal_decimal.T | | the 4 temporal columns `to_buffer` | 9.78 | 2842.0 | none | 291 | |
| X.nested.R1 | 500,000 rows: 2 lists, a struct, a map, 10% nulls | `each_row` | 174.6 | 692.3 | 12.64 | 3.96 | 13.82 |
| X.nested.B1 | | `each_batch` | 158.3 | 599.7 | 12.64 | 3.79 | 12.52 |
| X.wide.R1 | 100,000 rows of 200 columns | `each_row` | 393.3 | 1610.4 | 24.61 | 4.09 | 15.98 |
| X.wide.B1 | | `each_batch` | 40.32 | 815.8 | 22.04 | 20.24 | 1.83 |

What to hold against these numbers:

- **One machine, synthetic data, and a busy machine.** The values are
  closed forms of the row number: nothing here is a real dataset, and
  other widths, cardinalities and string lengths will move every ratio.
- **Best of N.** Every time is the fastest repetition. Medians were
  higher (R1 in run D: 267.7 ms for parket and 870.4 ms for
  parquet-ruby), and the slowest repetition of a case in the first table
  was 2 to 26% over its fastest.
- **The ratios moved between runs, by up to 27%.** The last column of the
  first table is the same ratio in the three other runs. The largest
  movement is in B2, from 19.42 to 24.70, and it is all parquet-ruby's:
  its time for that case is steady within a process and different from
  one process to the next (167 ms in the fastest process of the four
  runs, 217 to 220 ms in all three processes of run D), while parket's
  best was 8.62 to 9.01 ms in every run. T1 and B1 moved by 19 and 18%,
  again mostly through parquet-ruby's time. Read B2's `pq/parket` as
  "about 20", not as the figure of one run.
- **Most of these comparisons are not like for like.** Parket returns
  frozen Strings, and for a column the file stores through a dictionary
  (`cat` here) it returns one String object per distinct value, where
  parquet-ruby allocates a new, unfrozen String for every cell. In R1
  parket allocated 4,000,009 objects and parquet-ruby 6,000,008. A caller
  who needs a String of its own per cell has to `dup` and gives part of
  the gain back. Of the first table only B2 and O1 hand out the same
  objects from both gems; in the buffer cases parket returns bytes where
  parquet-ruby returns Arrays.
- **Batches of string columns are half garbage collection.** In run D
  52% of parket's time in B1 and 45% in B4 was spent collecting (60
  collections per call). How often Ruby collects depends on the heap the
  process starts with, so these times, and the ratios taken from them,
  hold for the heap of a benchmark worker (a process under `bundle
  exec`) and not for every program. Run B also reported the two cases of
  the dictionary file as dominated by major collections, and during
  development the cases of the temporal and decimal file gave two
  different times in alternate processes of one build. `bench:guard`
  compares only the allocations of all of these.
- **What the floor is.** A Rust program that decodes the same columns
  with arrow-rs under the plan parket makes (as many threads, the same
  pieces of a long row group, the same batch size, `cat` left as
  dictionary keys) and builds no Ruby object. Where `x floor` is near 1
  (the numeric batches of B2, buffers, open, limit and offset) the
  binding adds little. Where it is between about 5 and 58 (rows, strings,
  lists, timestamps, decimals, and the integers of X.numeric that are too
  large for Ruby to hold without allocating) the time is Ruby object
  construction, which the floor does not do and no binding can leave
  out: a loop in plain Ruby that builds the same two million hashes and
  reads no file took 452.0 ms in run D, where parket's R1, which also
  reads the file, took 258.5 ms.
- **Memory.** Parket holds decoded batches ahead of the caller, and its
  process peaked higher in the row cases: 86.8 MB against 41.8 MB of
  resident memory for R1.
- **Other Ruby threads.** Row and batch scans of either gem kept a second
  Ruby thread waiting for a whole time slice (about 120 ms in run D;
  parket's B1 is shorter than that and stalled it for 83 ms). `to_buffer`
  stalled it for 7 ms. Beside a Ruby thread that never stops computing,
  parket's R1 took 1.89 times as long (median 505.9 ms against 267.7 ms)
  and the numeric batches of B2 about the same time (9.36 ms against
  8.95 ms).
- The other problems the reports listed: in run A one buffer case at
  1.51 times its floor, where the report expects at most 1.5 (`score` on
  eight threads over 16 row groups); in run B the buffers of all eight
  numeric columns at 1.55 times their floor, and the two dictionary
  cases named above. No run had a failed worker, a wrong checksum, or a
  case where parket was slower than parquet-ruby.

`benchmark/baseline.json` was written from run D, so it covers the 55
cases of the quick suite and not the other file shapes. Of the three
other runs only run A passes `bench:guard` against it. Run B has two
`pq/parket` ratios of the buffer cases 17 and 18% over the baseline, and
run C four of the numeric-batch cases 21 to 25% under it: all six through
the parquet-ruby times described above, which move by more than the
guard's 15%. No allocation count, no `x floor` ratio and no stall moved
in any run. Until the guard stops pinning those ratios, or a baseline is
taken on an idle machine and holds there, a `pq/parket` deviation in the
B2 and T1 cases says more about parquet-ruby's process than about
parket.

Two sets of figures elsewhere in this README are not from these runs,
because the benchmark has no case for them: the cost of
[INT96 timestamps](#int96-timestamps) and of `offset:` into a list or
map column (under [known limitations](#robustness-and-known-limitations)).
Both were measured during development, on this machine, against builds
that still had the path they are compared with, which the code no longer
has. Parket's side of them was measured again between these runs, with a
script outside the harness (the best of 15 to 40 calls in one process):
30.7 ms and 8.9 ms for `to_buffer` of two million INT96 values on the
calling thread and on four threads, and 11 ms for ten rows of all five
columns at `offset:` 120,000 in a row group of the nested file. Alone,
its list of strings took 1.6 ms there and its list of integers 3.6 ms.

## Differences from parquet-ruby

Parket is not a drop-in replacement for the `parquet` gem
([njaremko/parquet-ruby](https://github.com/njaremko/parquet-ruby)): the
API is different on purpose, and there is no compatibility layer. The
right-hand column is parquet-ruby 0.9.0 as observed by running it.

API:

| | parket | parquet-ruby 0.9.0 |
|---|---|---|
| Entry point | `Parket.open(source)` returns a reader that is opened once and scanned any number of times | `Parquet.each_row(source)` / `Parquet.each_column(source)`, module functions that open the file per call |
| Rows | `reader.each_row(as: :hash)` | `Parquet.each_row(result_type: :hash)` |
| Batches | `reader.each_batch(size: 8192)` | `Parquet.each_column(batch_size: 1024)` |
| Return value with a block | the reader | `nil` |
| Enumerator `size` | exact, from metadata | `nil` |
| Projection | `columns:`, String or Symbol | `columns:`, String |
| Row-group selection, `offset:`, `limit:`, statistics | yes | no |
| Typed buffers | `column(name).to_buffer` | no |
| Decode threads, GVL released while waiting and in `to_buffer` | yes | the GVL is held for the whole read |
| A `String` source | always a path | always a path |
| `Pathname` | treated as a path | the read does not return |
| A pipe | read whole into memory | raises |
| A `File` | its position is neither used nor moved | read from its start, and its position is moved |
| Errors | `Parket::Error` subclasses, `Errno::*` kept | mostly `RuntimeError` |
| Writing | no | yes |

Values:

| | parket | parquet-ruby 0.9.0 |
|---|---|---|
| String values | **frozen**; equal values may be the same object | mutable by default (`string_storage:` chooses) |
| Hash keys | frozen Strings, shared | frozen Strings, shared |
| FLOAT (32-bit) | widened exactly: `0.10000000149011612` | the shortest decimal of the float: `0.1` |
| TIME | **Integer nanoseconds** since midnight | a `Time`, on the day of the read for ms and us and on 1970-01-01 for ns |
| TIMESTAMP | `Time` in UTC; `field.utc?` tells adjusted from not | `Time` in UTC |
| DECIMAL | **always `BigDecimal`**, also at scale 0 | `BigDecimal` |
| Embedded Arrow schema | ignored, so dictionary, `large_string`, `string_view` and null-typed columns read | honoured, and those types raise |
| A map with a repeated key | the last value wins | the last value wins |

If you are moving code over:

- Code that changes a String it read (`row["name"] << "x"`,
  `gsub!`, `force_encoding`) needs a `dup` first.
- Code that compares 32-bit floats with literals such as `0.1` will no
  longer match; compare with a tolerance, or `round`.
- Code that expects a `Time` for a time-of-day column gets an Integer.
- `Parquet.each_column` yields batches of 1,024 rows by default;
  `each_batch` yields 8,192 and never crosses a row group.

## Development

```sh
bundle install
bundle exec rake compile          # build the extension (release profile)
bundle exec rake test             # compile, then the whole suite
```

Rake tasks:

| task | what it does |
|---|---|
| `rake compile` | Builds the extension into `lib/parket/`. |
| `rake test` | The suite, with the default settings. `TEST=test/open_test.rb` runs one file and `TESTOPTS="--name=/pattern/"` passes options to minitest; both work for the `test:` tasks below as well. |
| `rake test:inline` | The suite with `PARKET_THREADS=0`: every scan decodes on the calling thread. |
| `rake test:threaded` | The suite with every scan forced onto decode threads, however small the file, and with a read-ahead budget of one byte so that every thread also waits for room. |
| `rake test:gc` | The suite with `PARKET_GC=stress`: the first scans of every test run under `GC.stress`, up to an allowance per test that `rakelib/test.rake` describes. Takes about four times as long as `rake test`. |
| `rake test:all` | `test`, `test:inline`, `test:threaded` and `test:gc`, one after the other. |
| `rake fixtures` | Regenerates `test/fixtures/gen` and its README. `fixtures:verify` checks the checked-in files against the generator. `fixtures:pyarrow` regenerates `test/fixtures/pyarrow` (needs `uv` and network access). |
| `rake bench`, `rake bench:full` | The benchmark; see [Benchmarks](#benchmarks). `bench:test` tests the harness itself. |
| `rake bench:guard` | Compares a benchmark run with `benchmark/baseline.json`; see [Guarding against regressions](#guarding-against-regressions). `bench:baseline` writes that file from a run. |
| `rake package:verify` | Builds the gem with `gem build --strict`, lists its files, installs it from source into a scratch `GEM_HOME` (a release build of the extension, from the files of the gem alone) and reads a fixture with the installed gem from another directory. `PACKAGE_DIR=dir` keeps the scratch directory. |
| `rake release:check` | Checks that the gem, the crate, `Cargo.lock` and `CHANGELOG.md` agree on the version, and with `TAG=v1.2.3` that the tag names it. `release:notes` prints the changelog section of the version. See [Releasing](#releasing). |

Tests and fixtures:

- `test/fixtures/gen` is written by `benchmark/tools` (`datagen`), and its
  [README](test/fixtures/gen/README.md) lists every column and value.
  `test/fixtures/pyarrow` holds files arrow-rs cannot write, and
  `test/fixtures/parquet-ruby` the fixtures of parquet-ruby (MIT).
- `test/readme_test.rb` runs every block of this file that is fenced as
  `ruby`, in a directory where `t.parquet` is
  `test/fixtures/gen/readme.parquet`, and compares each `# =>` with what
  the expression gives. A block that should not run is fenced as `rb` or
  `sh`.
- `test/malformed_test.rb` is the mutation run described under
  [Robustness](#robustness-and-known-limitations). `PARKET_FUZZ_MUTATIONS`
  sets how many files it reads (2,000 by default) and `PARKET_FUZZ_SEED`
  which ones; the file's header lists the rest.
- `test/packaging_test.rb` builds the gem and holds it to a list of
  files: the sources of the extension, `lib/`, the cargo workspace
  (`Cargo.toml`, `Cargo.lock`), the license, the changelog and this file. Two files of
  the benchmark crate are among them, a manifest and a list of modules,
  because cargo loads no workspace with a member missing; nothing else
  of the benchmark or the tests ships. A new source file has to be
  added to that list.
- `.github/workflows/ci.yml` runs `rake test`, `rake test:inline`,
  `rake test:threaded` and `rake package:verify` (which starts with
  `gem build --strict`) with Ruby 3.3, 3.4 and 4.0 on Linux x86_64 and
  arm64 and on macOS arm64, and the suite, `test:threaded` and
  `package:verify` in a `ruby:3.4-alpine` container.

### Releasing

The gem (RubyGems.org) and the Rust crate of the extension (crates.io,
also named `parket`) are published together by
`.github/workflows/release.yml` when a version tag is pushed:

1. Set the version in `lib/parket/version.rb` and
   `ext/parket/Cargo.toml`, run `cargo update -p parket` and
   `bundle install` so that `Cargo.lock` and `Gemfile.lock` follow (commit
   both), and add a `## x.y.z - date` section to
   `CHANGELOG.md`. `bundle exec rake release:check` says whether they
   agree; the test suite checks the same.
2. Merge that to `main` and wait for CI.
3. `git tag vx.y.z && git push origin vx.y.z`.

The workflow checks the tag against the version, runs the suite, builds
the source gem and installs it, packages the crate, cross-compiles the
six precompiled gems with `rb-sys-dock`, and installs each of those on a
runner of its platform under Ruby 3.3, 3.4 and 4.0
(`script/check_installed_gem.rb`: Bundler and `gem install` each have to
pick the right gem among the seven, and what they pick has to load and
read fixtures). All of that happens before it publishes anything. It
then publishes the crate, pushes the seven gems, creates the GitHub
release from the changelog section, and installs the release from
RubyGems.org with Bundler on Alpine, Linux and macOS
(`script/check_published_gem.rb`). A version cannot be replaced on
either registry, so a job skips what is already there: a run that failed
half way can be started again. Started by hand from the Actions tab the
workflow does everything except publish.

There is no registry token in the repository. Both registries trust that
workflow file in the `release` environment of this repository as a
trusted publisher (OIDC), and hand it a token that lives for minutes and
can publish only `parket`. The trust is configured on each registry,
under the crate's and the gem's settings, with these four values:
repository owner `momiji-rs`, repository `parket`, workflow
`release.yml`, environment `release`. The `release` environment accepts
only tags that match `v*`.

Parket is released under the [MIT license](LICENSE).
