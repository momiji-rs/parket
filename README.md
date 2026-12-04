# parket

[![CI](https://github.com/momiji-rs/parket/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/momiji-rs/parket/actions/workflows/ci.yml)
[![Gem Version](https://img.shields.io/gem/v/parket)](https://rubygems.org/gems/parket)
[![Ruby](https://img.shields.io/badge/ruby-%3E%3D%203.3-CC342D)](parket.gemspec)
[![License](https://img.shields.io/github/license/momiji-rs/parket)](LICENSE)

Parket reads and writes [Apache Parquet](https://parquet.apache.org/) files
from Ruby. It is a Rust extension on the Apache arrow-rs `parquet` crate
(60.2), and its own code is the layer between Arrow and Ruby. Reading, it
turns decoded Arrow arrays straight into Ruby objects, hands numeric
columns over as packed buffers without making an object per value, decodes
on threads of its own, and reads only the columns, row groups and rows a
scan asks for. Writing, it takes rows, column batches or packed buffers
for a schema that is declared, refuses a value it would have to guess
at, encodes and compresses on threads of its own, and puts a file at its
path only once the file is complete.

```ruby
require "parket"

Parket.open("t.parquet") do |f|
  f.num_rows                                    # => 1000
  f.each_row(limit: 1).first
  # => {"id" => 0, "age" => 0, "score" => 0.0, "name" => "user-0", "cat" => "alpha"}
end

file = Parket.write("out.parquet", schema: { id: "int64 not null", name: :string }) do |w|
  w << [1, "a"]
  w.append_rows([[2, "b"], [3, nil]])
end
file.num_rows                                   # => 3
```

## Status

Two milestones are done: **reading** (version 0.1) and **writing**
(version 0.2). The writer writes flat schemas: every type of the
[table under Type mapping](#what-a-column-takes-when-it-is-written), and
no list, map or struct.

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
status: read them before pointing parket at files you do not trust, and
before counting on what other engines make of the files it writes.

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

The gem depends on `bigdecimal` (decimal columns are read as `BigDecimal`
and written from it; versions 3.1 to 4.x) and `rb_sys`. `require "parket"`
loads `date` and `bigdecimal`.

## Quick start

Every example in this README is run by the test suite against
[`test/fixtures/gen/readme.parquet`](test/fixtures/gen/README.md), copied
to `t.parquet`: 1000 rows in four row groups of 250, where row `i` has
`id` = `i` (int64), `age` = `i % 100` (int32), `score` = `i * 0.5`
(float64), `name` = `"user-#{i}"` and `cat` = one of five words. Results
are shown as Ruby 3.4 prints them. An example that writes a file writes
it into the directory it runs in, which is its own.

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

Writing a file is `Parket.write` with a schema and a block. The block
is given a `Parket::Writer`; when it returns, the file is completed
and put at its path, and the call returns a `Parket::WrittenFile`:

```ruby
schema = { id: "int64 not null", name: :string, score: :float64 }

file = Parket.write("out.parquet", schema: schema) do |w|
  w << [1, "ann", 9.5]                              # one row
  w << { id: 2, name: "bob" }                       # a row as a Hash; score is nil
  w.append_rows([[3, "cy", 7.25], [4, nil, 8.0]])   # many rows at once: the fast way
end

file.path                                           # => "out.parquet"
file.num_rows                                       # => 4
file.num_row_groups                                 # => 1
file.bytesize == File.size("out.parquet")           # => true

Parket.open("out.parquet") { |f| f.each_row(as: :array).to_a }
# => [[1, "ann", 9.5], [2, "bob", nil], [3, "cy", 7.25], [4, nil, 8.0]]
```

`append_rows` takes an Array of rows and converts them in one call.
`<<` pays for a method call per row, and taking a row in that way costs
about three times what it costs in `append_rows`. Use `<<` where rows
come one at a time and `append_rows` where they come in batches, as from
a database.
[Writing](#writing) has the rest.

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

A buffer goes back into a file the same way: `Writer#append_batch` takes
one for a column, and `Parket::Buffer.for` makes one of packed values
that did not come from a file. See
[Batches and buffers](#batches-and-buffers).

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

## Writing

`Parket.write(destination, schema:, **options)` writes one file. The
schema says what the columns are; the rows are appended to the
`Parket::Writer` the block is given.

```ruby
require "parket"

schema = {
  id: "int64 not null",
  state: :string,
  amount: "decimal(12, 2)",
  paid_at: "timestamp(us, UTC)"
}

file = Parket.write("out.parquet", schema: schema) do |w|
  w << [1, "paid", BigDecimal("19.99"), Time.utc(2026, 3, 1, 9, 30)]
  w.append_rows([
    [2, "refunded", BigDecimal("5"), Time.utc(2026, 3, 1, 9, 31)],
    [3, nil, nil, nil]
  ])
end
file.num_rows                                   # => 3

Parket.open("out.parquet") do |f|
  f.schema.to_s.lines(chomp: true)
  # => ["id: int64 not null", "state: string", "amount: decimal(12, 2)", "paid_at: timestamp(us, UTC)"]
  row = f.each_row.first
  row["amount"].to_s("F")                       # => "19.99"
  row["paid_at"]                                # => 2026-03-01 09:30:00 UTC
  f.each_row(as: :array).to_a.last              # => [3, nil, nil, nil]
end
```

How a write ends:

- **With a block**, `Parket.write` yields the writer. If the block
  returns, the file is completed and the call returns its
  `Parket::WrittenFile`, not the block's value as `Parket.open` does.
- **Only a block that finishes publishes a file.** If the block is left in
  any other way (an exception, `break`, `throw`, a `return` through it, a
  `Timeout`, the thread being killed), the file is given up: nothing
  appears at the destination, and a file that was there before is still
  there. `next` finishes the block like any return. A `break` is still a
  `break`: its value is what the call evaluates to.
- A block that calls `w.abort` gives the file up on purpose, and the call
  returns `nil`.
- **Without a block** it returns the writer. `close` completes the file
  and returns the `WrittenFile`, the same one on every later call;
  `abort` gives the file up and returns `nil`. A writer that is neither
  closed nor aborted is aborted when it is garbage collected, and when the
  process exits in the ordinary way.
- The options are checked, the schema is read and the destination is
  opened **before the block runs**: a mistake there raises with nothing
  created.

```ruby
writer = Parket.write("out.parquet", schema: { id: :int64 })
writer << [1] << [2]
writer.num_rows                                 # => 2
writer.inspect                                  # => "#<Parket::Writer path=\"out.parquet\" rows=2>"
File.exist?("out.parquet")                      # => false
file = writer.close
File.exist?("out.parquet")                      # => true
writer.closed?                                  # => true
writer.close.equal?(file)                       # => true

given_up = Parket.write("other.parquet", schema: { id: :int64 })
given_up << [1]
given_up.abort                                  # => nil
File.exist?("other.parquet")                    # => false

Parket.write("other.parquet", schema: { id: :int64 }) { |w| break :left }   # => :left
File.exist?("other.parquet")                    # => false
```

A writer is for one thread at a time. An append, a `close` or an `abort`
made while another call of the same writer is under way raises
`Parket::Error` (`writer is in use`); `schema`, `path`, `metadata`,
`num_rows`, `closed?` and `inspect` answer at any time, from any thread.

### Declaring a schema

`schema:` is a Hash of column name to type, in the order of the columns.
A name is a String or a Symbol. A type is a String or a Symbol too:
**the text that `Parket::Field#to_s` prints** for such a column of a file
that parket has read, followed by ` not null` if the column takes no
`nil`. A column takes `nil` unless it says so.

| type | a column of |
|---|---|
| `boolean` | `true` and `false` |
| `int8`, `int16`, `int32`, `int64` | signed integers of that many bits |
| `uint8`, `uint16`, `uint32`, `uint64` | unsigned integers |
| `float32`, `float64` | floats |
| `string` | UTF-8 text |
| `binary` | bytes |
| `fixed_binary(N)` | bytes, exactly N in every value |
| `uuid` | UUIDs |
| `date` | calendar days |
| `time(ms)`, `time(us)`, `time(ns)` | times of day, kept to that unit |
| `timestamp(ms, UTC)`, `timestamp(us, UTC)`, `timestamp(ns, UTC)` | instants, kept to that unit |
| `timestamp(ms)`, `timestamp(us)`, `timestamp(ns)` | wall-clock readings without a zone |
| `decimal(P, S)` | exact numbers of P digits, S of them after the point: 1 ≤ P ≤ 38, 0 ≤ S ≤ P |

What each takes for a value is under
[Type mapping](#what-a-column-takes-when-it-is-written).

The text has one spelling. The space after a comma may be left out and
nothing else may differ, and **no parameter has a default**: a type
written without the parameters it has raises an error that says what to
write.

```ruby
schema = Parket::Schema.new(id: "int64 not null", amount: "decimal(12, 2)", paid_at: "timestamp(us, UTC)")
schema.names                                    # => ["id", "amount", "paid_at"]
schema["amount"].to_s                           # => "decimal(12, 2)"
schema["amount"].physical_type                  # => :int64
schema["id"].nullable?                          # => false
schema.to_h
# => {"id" => "int64 not null", "amount" => "decimal(12, 2)", "paid_at" => "timestamp(us, UTC)"}
Parket::Field.parse(:amount, "decimal(12,2)") == schema["amount"]   # => true

begin
  Parket::Schema.new(paid_at: :timestamp)
rescue ArgumentError => e
  e.message
  # => "column \"paid_at\": \"timestamp\": write \"timestamp(us, UTC)\" for instants, which is what a Time is, or \"timestamp(us)\" for wall-clock readings without a zone"
end

begin
  Parket::Schema.new(tags: "list<string>")
rescue Parket::UnsupportedError => e
  e.message                                     # => "column \"tags\": \"list<string>\": parket cannot write list columns"
end
```

`Parket::Schema.new(hash)` is what `Parket.write` makes of a Hash, for a
schema that is kept in a constant and checked when it is loaded.
`Schema#to_h` gives the Hash back, and `Parket::Field.parse(name, text)`
makes one field.

**The schema of a file is a schema to write.** Because the text is what a
reader prints, `reader.schema` can be passed as `schema:`, and
`reader.schema.to_h` is the Hash to change a column of first:

```ruby
Parket.open("t.parquet") do |f|
  f.schema.to_h
  # => {"id" => "int64", "age" => "int32", "score" => "float64", "name" => "string", "cat" => "string"}

  copy = Parket.write("copy.parquet", schema: f.schema) do |w|
    f.each_batch { |columns| w.append_batch(columns) }
  end
  copy.num_rows                                 # => 1000
  copy.schema == f.schema                       # => true

  # The same rows with another type for one column, and one column less.
  wider = f.schema.to_h.except("cat").merge("age" => "int64 not null")
  Parket.write("wider.parquet", schema: wider) do |w|
    f.each_row(columns: wider.keys) { |row| w << row }
  end
  Parket.open("wider.parquet") { |g| g.schema.to_h }
  # => {"id" => "int64", "age" => "int64 not null", "score" => "float64", "name" => "string"}
end
```

What such a copy keeps is the types and the values, not how the file
stored them. The writer has one storage for each type, so a decimal that a
file keeps as bytes is written as an INT32 or an INT64 if its precision
fits one, an INT96 timestamp is written as INT64 nanoseconds (which hold
1677 to 2262), and a JSON, ENUM or BSON column is written as the plain
string or binary column it reads as. `copy.schema == reader.schema` is
then false, because `Field#physical_type` differs, and
`copy.schema.to_h == reader.schema.to_h` is true. The row groups are the
writer's own as well.

What a schema is refused for, before anything is created:

| mistake | raises |
|---|---|
| text that is no type, a parameter that is missing or out of range | `ArgumentError`, naming the column |
| a name that two columns have (`"a"` and `:a` are one name); a schema without columns; a name that is not UTF-8 | `ArgumentError` |
| a type parket reads and does not write: `list<…>`, `map<…>`, `struct<…>`, `float16`, `interval`, `null`, a decimal of more than 38 digits, a `fixed_binary` of more than 1 GiB | `Parket::UnsupportedError`, naming the column |
| a name that is neither a String nor a Symbol; a `schema:` that is neither a Hash nor a `Parket::Schema` | `TypeError` |

### Appending rows

```ruby
schema = { id: "int64 not null", name: :string, score: :float64 }

Parket.write("out.parquet", schema: schema) do |w|
  w << [1, "ann", 9.5]                          # an Array: one value per column, in schema order
  w << { id: 2, name: "bob", score: 8.0 }       # a Hash: column name => value
  w << { "name" => "cy", "id" => 3 }            # String keys, any order; a missing key is nil
  w.append_rows([[4, nil, 7.0], { id: 5 }])     # an Array of rows of either kind
  (w << [6, "di", 1.0]).equal?(w)               # => true
  w.num_rows                                    # => 6
end

Parket.open("out.parquet") { |f| f.column("name").to_a }
# => ["ann", "bob", "cy", nil, nil, "di"]
```

- `w << row` appends one row, `w.append_rows(rows)` an Array of rows.
  Both return the writer.
- **A row is an Array** with exactly one value per column, in the order of
  the schema, **or a Hash** keyed by column name, as Strings or as
  Symbols. Nothing is converted into a row: `append_rows` takes an Array
  and not an Enumerator, and a row is not asked for `to_a` or `to_h`.
- **In a Hash row a missing key is `nil`**, which a `not null` column
  refuses. **An unknown key raises** `ArgumentError`, naming it: it is a
  misspelled column more often than a value that was meant to be dropped,
  so slice a record's attributes to the columns first. The Hash's
  default and its default proc are never asked. A column that is there
  under both its String and its Symbol, a key that is neither, and a Hash
  that compares by identity are refused as well.
- What a value has to be for each type of column is under
  [Type mapping](#what-a-column-takes-when-it-is-written).
- The file does not depend on how its rows were appended: the same rows
  through `<<`, `append_rows` or `append_batch`, in calls of any size,
  give the same bytes.

**Which to use.** `<<` and `append_rows` do the same work per value, and
`<<` adds a method call per row. Taking in a row of five columns
(integers, a float, two strings) cost 55 ns through `<<` and 16 ns in
`append_rows` on arm64-darwin, 62 ns and 25 ns on x86_64-linux (the
last table of [Results: writing](#results-writing)): two and a half to
three and a half times as much per row, before anything is encoded.
Where rows come in batches (`pluck`, the batches of `in_batches`, a
slice of a CSV), hand each batch to `append_rows`.
Where they come one at a time, use `<<`. A Hash row costs a lookup per
column more than an Array row. String keys as Hash literals and
`JSON.parse` make them are interned, and are found sooner than a String
that was frozen without being interned, which cost 3 to 7 ns more per
cell.

Once a column is not a plain number or string, what its values cost
matters more than the call. Per cell, on two machines of those
platforms: a `Time` 12 to 24 ns, an `ActiveSupport::TimeWithZone` 85 to 114 ns, a
`BigDecimal` 127 to 150 ns, so that most of the time a row of payments
takes is its amount. One case to know: **a `Time` made by adding a
Float to a Time (`start + i * 8.64`) or by `Time.at(float)` costs 1.5
to 2.0 microseconds**, a hundred times an ordinary one. Such a `Time`
holds the binary fraction of the Float and not a whole number of
nanoseconds. `time.round(6)` or `time.floor(6)` makes an ordinary `Time`
of it, and the `parquet` gem pays for such a `Time` as well. The
figures of this paragraph are approximate: they were taken while the
writer was being tuned, with encoding switched off.

### Batches and buffers

`w.append_batch(columns)` appends whole columns: what `each_batch`
yields. `columns` is a Hash of column name to column, or an Array of
columns in schema order. Every column of the schema has to be there, no
other, and all of one length. A column is an Array of values, or a
`Parket::Buffer` of packed numbers.

```ruby
Parket.write("out.parquet", schema: { id: "int64 not null", name: :string }) do |w|
  w.append_batch("id" => [1, 2, 3], "name" => ["ann", nil, "cy"])
  w.append_batch([[4, 5], %w[di ed]])
  w.num_rows                                    # => 5
end
```

Data that is already in columns goes in as it is: no Array per row has
to be made. The values of an Array column follow the same rules as the
values of a row.

A `Parket::Buffer` goes in without a Ruby object per value. It is what
`Column#to_buffer` returns, or what `Parket::Buffer.for` makes of packed
values of your own:

```ruby
# The numeric columns of a file, straight from the reader's buffers.
Parket.open("t.parquet") do |f|
  Parket.write("numbers.parquet", schema: { id: :int64, score: :float64 }) do |w|
    w.append_batch(id: f.column("id").to_buffer, score: f.column("score").to_buffer)
  end
end
Parket.open("numbers.parquet") { |f| f.column("score").to_a.last }      # => 499.5

# Packed values of your own: little-endian, as Array#pack makes them.
prices = Parket::Buffer.for(:float64, [1.5, 0.0, 2.25].pack("E*"), validity: [0b101].pack("C"))
prices                                          # => #<Parket::Buffer float64 size=3 nulls=1>
prices.to_a                                     # => [1.5, nil, 2.25]
days = Parket::Buffer.for(:int32, [20_513, 20_514, 20_515].pack("l<*"))

Parket.write("prices.parquet", schema: { day: "date not null", price: :float64 }) do |w|
  w.append_batch(day: days, price: prices)
end
Parket.open("prices.parquet") { |f| f.each_row(as: :array).map { |day, price| [day.to_s, price] } }
# => [["2026-03-01", 1.5], ["2026-03-02", nil], ["2026-03-03", 2.25]]
```

`Parket::Buffer.for(type, bytes, validity: nil)`:

- `type` is an element type, as a Symbol or a String: `:int8` to
  `:int64`, `:uint8` to `:uint64`, `:float32`, `:float64`.
- `bytes` is a String of whole elements, little-endian, one after the
  other: what `Array#pack` makes with `Buffer#pack_format`, or a numeric
  library's `to_binary`. **The bytes are shared, not copied**; changing
  the String afterwards does not change the buffer, because Ruby copies
  them for the String that is changed.
- `validity` is `nil` if no element is null, or a String with one bit per
  element, the first element in the lowest bit of the first byte, set
  where the element has a value: what `Buffer#validity` returns. It is
  copied. What the bytes of a null element hold is not written.
- The buffer's `field` is `nil`.

Which buffer goes into which column:

- A column takes a buffer of the element type it is packed as, by the
  table under [Typed buffers](#typed-buffers): integers and floats at
  their own width, a boolean as `:uint8`, a date as `:int32` days, a
  timestamp as `:int64` and a time of day as `:int32` (ms) or `:int64`,
  **counted in the unit of the column**. That differs from a time of day
  given as a value, which is nanoseconds whatever the unit.
- A buffer that came from `Column#to_buffer` knows the column it was read
  from and goes only into a column of the same type as text: the buffer
  of a `timestamp(ms, UTC)` column is refused by a `timestamp(us, UTC)`
  one. A buffer from `Buffer.for` goes wherever its element type fits,
  and what its numbers mean is up to the caller.
- The numbers of a buffer are not looked at: a timestamp column takes any
  int64 and a date column any int32. The one exception is a boolean,
  whose bytes have to be 0 or 1 (`RangeError` with the row).
- A null in a buffer for a `not null` column is refused with its row,
  like a `nil` value.
- `string`, `binary`, `fixed_binary`, `uuid` and `decimal` columns have no
  packed form and take no buffer (`TypeError`). A buffer of another
  element type than the column's is an `ArgumentError`.

### When a value is refused

A value that a column does not take raises one of Ruby's own exceptions,
extended with **`Parket::RowError`**, which says where:

```ruby
schema = { id: "int64 not null", state: :string, amount: "decimal(12, 2)" }
rows = [
  [1, "paid", BigDecimal("19.99")],
  [2, "paid", 5.5],                             # a Float is not an amount
  [3, "refunded", BigDecimal("1.00")],
  [nil, "paid", BigDecimal("2.00")],            # id is not nullable
  [5, "paid", BigDecimal("3.00")]
]

rejected = []
file = Parket.write("out.parquet", schema: schema) do |w|
  pending = rows
  begin
    first = w.num_rows                          # the row of the file that pending[0] will be
    w.append_rows(pending)
  rescue Parket::RowError => e
    at = e.row - first
    rejected << [pending[at][0], e.class, e.column, e.message]
    pending = pending.drop(at + 1)              # the rows before it are in the file; go on after it
    retry
  end
end

file.num_rows                                   # => 3
rejected.map { |id, error, column,| [id, error, column] }
# => [[2, TypeError, "amount"], [nil, TypeError, "id"]]
rejected[0][3]
# => "row 1, column \"amount\" (decimal(12, 2)): expected a BigDecimal or an Integer, got Float 5.5; a Float is not exact: use BigDecimal"
rejected[1][3]
# => "row 2, column \"id\" (int64 not null): nil in a column that is not nullable"
```

- **The class is a core class**, not a `Parket::Error`: `TypeError` for a
  value of a class the column does not take and for `nil` in a `not null`
  column, `RangeError` for a value the type cannot hold, `EncodingError`
  for a String that is not UTF-8 text, `ArgumentError` for a row that
  does not have one value per column or a Hash row with a key that is no
  column. `rescue Parket::Error` does not catch bad data;
  `rescue Parket::RowError` catches exactly that.
- `error.row` is the index of the row in the file, from 0: what
  `Writer#num_rows` is after the append that raised. `error.column` is the
  name of the column, or `nil` when the fault is the row's as a whole (its
  length, its keys). The message starts with both, and with the type of
  the column.
- **The writer stays usable, and nothing is half appended.** `<<` appends
  its row or nothing. `append_rows` and `append_batch` that raise have
  appended exactly the rows before the row the error names, so the call
  can be repeated from that row, or from the one after it. Of several
  values that would be refused, the first row's is reported, and in it
  the leftmost column's.
- A message names the class of the value and, for a number, the number
  (cut to 40 digits). The text of a String is never in it, and `inspect`
  is never called.

An error that is not about a value is a different matter: see
[Errors](#errors) for what fails a writer and what it says afterwards.

### Options

| option | default | values | what it does |
|---|---|---|---|
| `compression:` | `:zstd` | `:zstd`, `:snappy`, `:gzip`, `:brotli`, `:lz4_raw`, `:uncompressed`, as a Symbol or a String | The codec of every column. `:lz4` is refused: that name is the Hadoop framing, which readers do not agree on; write `:lz4_raw`. |
| `compression_level:` | `nil`: 1 for zstd, 6 for gzip, 1 for brotli | Integer: -131072 to 22 for zstd, 0 to 9 for gzip, 0 to 11 for brotli | The level of the codec. `ArgumentError` out of range, and for a codec that has no levels. |
| `row_group_rows:` | 131,072 | Integer, at least 1 | A row group ends after exactly this many rows. |
| `row_group_bytes:` | 64 MiB | Integer, at least 1 | A row group ends early once the values appended to it take this many bytes **before they are encoded and compressed** (8 for an int64, the bytes of a string and 4 more). Whichever of the two limits comes first. The row group in the file is usually much smaller. |
| `statistics:` | `true` | `true`, `false` | The smallest and the largest value and the null count of every column chunk and page. `false` writes none. |
| `dictionary:` | `:auto` | `:auto`, `true`, `false`, or a Hash of column name to one of them | Whether columns are written through a dictionary. `:auto` decides per column and row group, by its first values; a Hash decides for the columns it names (`{ id: false, state: true }`) and leaves the others to `:auto`. |
| `delta:` | `true` | `true`, `false` | `false` writes PLAIN where the default writes the differences between one value and the next (DELTA_BINARY_PACKED): in integer, date, time and timestamp columns and in decimals of up to 18 digits, where they are not written through a dictionary. One setting for the file. |
| `metadata:` | `nil` | Hash of String or Symbol to String | The key-value metadata of the file; what `Writer#metadata` starts as. |
| `threads:` | `nil` | Integer, 0 or more | How many threads encode and compress; `nil` is `Parket.default_threads` and 0 does it all on the calling thread. The file is the same bytes whatever the number. See [Threads and the GVL](#threads-and-the-gvl). |
| `fsync:` | `false` | `true`, `false` | `true` has the operating system put the file on its device before `close` returns. For a path and a `File`; `ArgumentError` with an IO. |

An option that is not in this table raises `ArgumentError`
(`unknown keyword`), a value of the wrong class `TypeError`, and a value
that is out of range `ArgumentError`, all before the block runs.

```ruby
rows = Array.new(1000) { |i| [i, "user-#{i % 7}"] }
schema = { id: "int64 not null", name: :string }

# Told nothing: zstd, one row group, each column encoded by what it holds.
plain = Parket.write("default.parquet", schema: schema) { |w| w.append_rows(rows) }
plain.row_groups.map(&:num_rows)                # => [1000]
plain.row_groups[0]["id"].compression           # => :zstd
plain.row_groups[0]["id"].encodings             # => [:delta_binary_packed]
plain.row_groups[0]["name"].encodings           # => [:plain, :rle, :rle_dictionary]

tuned = Parket.write("tuned.parquet", schema: schema, compression: :snappy, row_group_rows: 400,
                                      dictionary: { name: false }, delta: false,
                                      metadata: { "source" => "readme" }) do |w|
  w.append_rows(rows)
end
tuned.row_groups.map(&:num_rows)                # => [400, 400, 200]

Parket.open("tuned.parquet") do |f|
  f.metadata                                    # => {"source" => "readme"}
  f.row_groups[0]["id"].compression             # => :snappy
  f.row_groups[0]["id"].encodings               # => [:plain]
  f.row_groups[0]["name"].encodings             # => [:plain, :rle]
  f.row_groups[1]["id"].statistics.min          # => 400
end

bare = Parket.write("bare.parquet", schema: schema, statistics: false) { |w| w.append_rows(rows) }
bare.row_groups[0]["id"].statistics             # => nil

# compression_level: a higher level of zstd makes a smaller file of the same rows.
text = Array.new(5000) { |i| [i, "payment #{i} of user #{i % 97} in #{%w[Taipei Tokyo Paris][i % 3]}"] }
sizes = [1, 19].map do |level|
  Parket.write("level.parquet", schema: schema, compression_level: level) { |w| w.append_rows(text) }.bytesize
end
sizes[1] < sizes[0]                             # => true

# row_group_bytes: counts the values as they are appended, not as they end up in the file.
megabyte = "x" * (1 << 20)
long = Parket.write("long.parquet", schema: { body: "binary not null" }, row_group_bytes: 8 << 20) do |w|
  24.times { w << [megabyte] }
end
long.row_groups.map(&:num_rows)                 # => [8, 8, 8]
long.bytesize < 100_000                         # => true

# fsync: for a path and for a File.
Parket.write("synced.parquet", schema: schema, fsync: true) { |w| w.append_rows(rows) }.num_rows    # => 1000
```

What the defaults are for, and what changing them costs:

- **`compression: :zstd` at level 1.** DuckDB, pyarrow and the `parquet`
  gem write snappy unless they are told otherwise. zstd at level 1 takes
  more time to compress than snappy and gives a smaller file; where the
  writer has encoder threads the compressing is theirs, not the
  appending thread's. Ask for `:snappy` to write what those tools write,
  and for a higher `compression_level:` when the size of the file
  matters more than the time.
- **Row groups of 131,072 rows.** A row group is the unit a reader skips
  by its statistics, so a file of a million rows has eight of them to
  prune by. Smaller row groups prune more finely and cost a dictionary
  and a set of statistics each: a column with tens of thousands of
  distinct strings repeats its dictionary in every row group. A million
  rows of 20,000 distinct strings in random order were 1.2 times the
  size in the eight row groups of the default that they were in one.
- **`row_group_bytes: 64 MiB`** only matters for long values, which reach
  it before they reach the row count. It is also what the writer's memory
  goes by; see [What the writer holds in memory](#what-the-writer-holds-in-memory).
- **`dictionary: :auto`.** Each column chunk is judged by the first rows
  of its row group (up to 8,192 of them). A string or binary column gets
  a dictionary unless there are 4,096 rows or more to judge by and at
  most one in ten of them repeats an earlier value. Any other column
  gets one if at most half of the values looked at are distinct, and a
  boolean column never. A dictionary that grows past a page is given
  up for the rest of the chunk, which is then written in the column's
  direct encoding. Force a column to `true` or `false` when its first
  rows are not like the rest.
- **`delta: true`.** Integers and timestamps that are sorted or evenly
  spaced take a small fraction of their plain size as differences. It
  is the default because DuckDB 2.0.1 and pyarrow 26.0.1 read it;
  `delta: false` is for a reader that does not.
- **`statistics: true`** is what makes a file prunable. A string or a
  binary value longer than 64 bytes is cut to 64 in the statistics, so
  that it is a bound and no longer a value (`min_exact?` is then false).
  A `fixed_binary` column of more than 64 bytes has no statistics
  whatever the option says: arrow-rs would cut its bounds as well, a
  bound that is cut is no value of such a column, and pyarrow 26 ends
  the process over a file that has one.
- **`fsync: false`.** Without it a file that `close` returned for can
  still be lost to a power failure, as any file can. With it the file is
  synced before it is renamed and its directory after: two syncs per
  file.

Not written, and there is no option for them: bloom filters, distinct
counts, the embedded Arrow schema (`ARROW:schema`), data page v2. The
footer's `created_by` is `parket version X (parquet-rs version Y)`.

### Where it writes

| destination | how it is written |
|---|---|
| `String`, or an object with `to_path` that is not an open `File` (`Pathname`, a closed `Tempfile`) | A path, **atomically**; see below. `Writer#path` and `WrittenFile#path` are that path. |
| `File` on a regular file, also behind a delegator (an open `Tempfile`) | Flushed, then written through a duplicate of its descriptor by the extension, without a call of its methods. It has to be open for writing (`IOError`), **empty and at offset 0** (`ArgumentError`): a Parquet file is the whole file. Its position moves with what is written. It is neither closed nor renamed, and it may be closed by the caller before the writer is. `path` is `nil`. |
| any other `IO` (a pipe, a socket), a `File` that is not a regular file, any object with `write` (`StringIO`) | Put in binary mode if it has `binmode`, then given the file by calls of `write` on the thread that appends. `path` is `nil`. |
| anything else | `TypeError`, before the block |

```ruby
require "stringio"

schema = { id: "int64 not null", name: :string }

# In memory.
io = StringIO.new
Parket.write(io, schema: schema) { |w| w << [1, "a"] }
io.string.encoding == Encoding::BINARY          # => true
Parket.open(StringIO.new(io.string)) { |f| f.each_row.to_a }    # => [{"id" => 1, "name" => "a"}]

# A File the caller opened: it has to be empty.
File.open("held.parquet", "wb") do |held|
  file = Parket.write(held, schema: schema) { |w| w << [1, "a"] }
  file.path                                     # => nil
  held.pos == file.bytesize                     # => true
  begin
    Parket.write(held, schema: schema) { |w| w << [2, "b"] }
  rescue ArgumentError => e
    e.message.sub(/\d+ bytes/, "N bytes")
    # => "the File is not empty: it holds N bytes; a Parquet file is the whole file: truncate it, or pass a path"
  end
end

# A path: under another name until the file is complete.
Parket.write("out.parquet", schema: schema) do |w|
  w << [1, "a"]
  Dir.children(".").grep(/out/).map { |name| name.sub(/\d+\.\d+/, "PID.N") }    # => [".out.parquet.PID.N.tmp"]
  Dir.glob("*.parquet").include?("out.parquet")                                 # => false
end
Dir.children(".").grep(/out/)                   # => ["out.parquet"]
```

**A path is written atomically.** The file is written beside its
destination, in the same directory, as `.<name>.<pid>.<n>.tmp` (the name
of the destination, the process id, a counter; `.parket.<pid>.<n>.tmp`
where the name is too long to add to), and is renamed onto the
destination by `close`. So:

- A reader never sees half a file at the path: there is the file that was
  there before, or nothing, and then the complete new one. A reader that
  has the old file open goes on reading the old file.
- A file that is already there is replaced at that moment and not before,
  and the new file takes over its mode. A new file gets the mode any new
  file gets (0666 less the umask). A destination that is a symbolic link
  is followed, and what it points at is replaced.
- No listing of `*.parquet` matches a file that is still being written.
- The directory has to exist (`Errno::ENOENT`), and the destination must
  not be a directory (`Errno::EISDIR`); both are found before the block
  runs. Two writers of one destination have a stage each, and the last
  to close is the file.
- A write that is given up or fails removes its stage: after an
  exception, an `abort`, a writer that was collected, an ordinary exit of
  the process. **A process that is killed, or leaves by `exit!`, removes
  nothing**: its stage stays beside the destination, is not a Parquet
  file to any reader, and has the process id in its name, so a job can
  sweep the stages of processes that are gone.

**A `File` or an IO is not written atomically.** A write that fails or is
given up leaves it with the first part of a file and no footer, which
parket, DuckDB and pyarrow all refuse to read. A `File` that something
else writes to, moves or truncates while the writer has it gets no
footer: `close` raises `IOError`.

**How an IO is called.** `write` is called with binary Strings of 4 to
8 MiB as they become ready, and once more at `close` with what is left
and the footer, so a file of less than 4 MiB is one call. A `write` that
returns fewer bytes than it was given is called again with the rest; one
that returns 0, or no Integer, raises `Parket::Error`. What `write` raises
is raised as it is, by the append or the `close` that made the call, and
fails the writer. Parket cannot see what the IO held before: start it
empty. Beside a Ruby thread that is busy, each call of `IO#write` on a
real file costs the caller a time slice (about 100 ms) to get the GVL
back, which is why the calls are few and large. A `StringIO` does not
let go of the GVL and does not pay that, and a `File` on a regular file
does not go through `write` at all.

**`close`.** For a path: if `close` returns, the file is in place and
complete; if it raises, nothing is at the destination that was not there
before. (One exception, under `fsync: true`: a sync of the directory that
fails does so after the rename, and is raised with the file in place.)
For a `File` or an IO: if `close` returns, the footer was written; if it
raises, what was written is no Parquet file. `close` also raises, and
leaves the writer open, if `Writer#metadata` holds something that cannot
be written (`TypeError` or `ArgumentError`, naming the key); from a block
that has returned, the same error gives the file up.

### What it returns

`close`, and `Parket.write` with a block, return a `Parket::WrittenFile`:

```ruby
file = Parket.write("out.parquet", schema: { id: "int64 not null", at: "timestamp(ms, UTC)" },
                                   row_group_rows: 2, metadata: { "source" => "readme" }) do |w|
  w.append_rows([[1, Time.utc(2026, 3, 1)], [2, Time.utc(2026, 3, 2)], [3, Time.utc(2026, 3, 3)]])
  w.metadata["last_id"] = "3"                   # read when the file is closed
end

file.path                                       # => "out.parquet"
file.num_rows                                   # => 3
file.num_row_groups                             # => 2
file.bytesize == File.size("out.parquet")       # => true
file.metadata                                   # => {"source" => "readme", "last_id" => "3"}
file.schema.to_h                                # => {"id" => "int64 not null", "at" => "timestamp(ms, UTC)"}
file.row_groups.map { |g| [g.num_rows, g["at"].statistics.min, g["at"].statistics.max] }
# => [[2, 2026-03-01 00:00:00 UTC, 2026-03-02 00:00:00 UTC], [1, 2026-03-03 00:00:00 UTC, 2026-03-03 00:00:00 UTC]]

Parket.open("out.parquet") { |f| [f.schema == file.schema, f.metadata == file.metadata] }   # => [true, true]
```

- `path` is a frozen String, or `nil` for a `File` or an IO. `metadata`
  is a frozen Hash of String to String.
- `schema` is the `Parket::Schema` a reader finds in the file.
- `row_groups` is what `Reader#row_groups` returns for the file, the
  statistics of every column chunk included, made from what the footer
  was written from: a manifest can list the smallest and the largest value
  of each file without opening it again.
- **`Writer#metadata`** is a Hash that starts as a copy of the `metadata:`
  option and is read at `close`, so that what is only known at the end (a
  watermark, a count) can be set while the rows are written. Keys are
  Strings or Symbols and values Strings, all UTF-8; the key
  `ARROW:schema` is refused, because readers believe what they find
  under it over the file's own schema.

### What the writer holds in memory

Beyond the rows it is given, a writer holds **at most two row groups of
values as they were appended** (or one row group and 64 MiB, if that is
less: four row groups where they are 16 MiB or smaller), **and 64 MiB
besides**. That is 192 MiB with the default `row_group_bytes:` of 64 MiB
and 128 MiB at 16 MiB, whatever the size of the file and however slowly
the destination takes it. `threads: 0` holds one row group.

- Those are the worst cases, reached by long values that do not compress.
  A row group of ordinary rows is far smaller: 131,072 payments of six
  columns are about 6 MB as they are appended, and the suite holds a job
  that streams 1.6 million of them to 56 MiB more than its process had
  before, to a path and to an IO.
- **Lower `row_group_bytes:` to hold less.** The rows of a row group are
  not the limit to change for that: 131,072 rows of long values are cut
  by their bytes first.
- The memory is outside Ruby's heap. What the process reports (RSS) can
  be higher than what the writer holds, by what the allocator keeps of
  memory the writer has given back: about a row group more on macOS.
- The rows themselves are the caller's: an Array of a million rows given
  to `append_rows` is a million rows in Ruby's heap, whatever the writer
  does. Append in batches of some thousands to keep that small.
- A writer that is ahead of its encoder threads or of its destination
  waits inside the append; it does not queue without limit.

### A partitioned export

A month of payments per file, in a hive layout, each file streamed in
batches and never held whole, with a manifest written last:

```ruby
require "fileutils"
require "json"
require "time"

schema = { id: "int64 not null", user_id: "int32 not null", state: :string,
           amount: "decimal(12, 2)", currency: :string, paid_at: "timestamp(us, UTC)" }

# In place of the database: the payments of a month, in the order they were paid, a batch at a time.
payments = lambda do |month, &batch|
  opened = Time.utc(2026, month, 1)
  (0...3000).each_slice(1000) do |ids|
    batch.call(ids.map do |i|
      [(month * 10_000) + i, i % 97, %w[paid refunded][i % 2], BigDecimal(i) / 100, "TWD", opened + (i * 600)]
    end)
  end
end

manifest = [2, 3].map do |month|
  directory = format("payments/month=2026-%02d", month)
  FileUtils.mkdir_p(directory)
  file = Parket.write("#{directory}/part0.parquet", schema: schema, row_group_rows: 1000,
                                                    metadata: { "export_version" => "3" }) do |w|
    last = nil
    payments.call(month) do |rows|
      w.append_rows(rows)
      last = rows.last[5]
    end
    w.metadata["watermark"] = last.iso8601(6)
  end
  { "path" => file.path, "rows" => file.num_rows,
    "paid_at" => file.row_groups.map { |g| g["paid_at"].statistics.then { |s| [s.min.iso8601, s.max.iso8601] } } }
end
File.write("payments/manifest.json", JSON.generate(manifest))

manifest[1]["path"]                             # => "payments/month=2026-03/part0.parquet"
manifest[1]["rows"]                             # => 3000
manifest[1]["paid_at"][0]                       # => ["2026-03-01T00:00:00Z", "2026-03-07T22:30:00Z"]

# One day of March: the statistics name the row groups that can hold it.
day = Time.utc(2026, 3, 10)...Time.utc(2026, 3, 11)
Parket.open("payments/month=2026-03/part0.parquet") do |f|
  f.metadata["watermark"]                       # => "2026-03-21T19:50:00.000000Z"
  groups = f.row_groups.select do |g|
    found = g["paid_at"].statistics
    found.max >= day.begin && found.min < day.end
  end
  groups.map(&:index)                           # => [1]
  f.each_row(row_groups: groups.map(&:index), columns: %w[paid_at]).count { |row| day.cover?(row["paid_at"]) }
  # => 144
end
```

- **Pruning needs rows in the order of the column.** The statistics of a
  row group are its smallest and its largest value; if the payments
  arrive in no order, every row group spans the month and nothing can be
  skipped. Append them sorted by the column that will be filtered on.
  (ActiveRecord's `in_batches` ignores the order of the relation it is
  called on and walks by primary key unless it is given `cursor:`. That
  is read from ActiveRecord 8.1, not run against a database here.)
- DuckDB skips row groups of such files by `paid_at` in the same way, and
  reads `month` from the name of the directory: the suite writes a month
  of payments like this and checks both.
- The manifest is written after the files it lists, so a reader of the
  manifest never finds a file that is not complete.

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

### What a column takes when it is written

The types of a [schema to write](#declaring-a-schema), and what a value
of each has to be. `nil` is a null in a nullable column and a
`TypeError` in a `not null` one. A refusal is an exception of the class
given, with [the row and the column](#when-a-value-is-refused) on it.
The last column is what DuckDB 2.0.1 and pyarrow 26.0.1 call the column
when they read the file.

| type | takes | refuses | stored as | DuckDB / pyarrow |
|---|---|---|---|---|
| `boolean` | `true`, `false` | everything else, `0` and `"false"` included: `TypeError` | BOOLEAN | `BOOLEAN` / `bool` |
| `int8`, `int16`, `int32`, `int64` | an `Integer` in the range of the type | a `Float` (also `3.0`), a String, a `BigDecimal`, `true`: `TypeError`. Out of range: `RangeError` | INT32, or INT64 for `int64`; annotated INT(8) and INT(16) for the narrow ones | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` / `int8` … `int64` |
| `uint8`, `uint16`, `uint32`, `uint64` | an `Integer` in the range of the type | as above; a negative number is out of range | INT32, or INT64 for `uint64`, annotated as unsigned | `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT` / `uint8` … `uint64` |
| `float64` | a `Float`, NaN and the infinities included; an `Integer` up to 2^53 either way | a larger `Integer`: `RangeError`. A String, a `BigDecimal`, a `Rational`: `TypeError` | DOUBLE | `DOUBLE` / `double` |
| `float32` | a `Float`, rounded to the nearest 32-bit float; an `Integer` up to 2^24 either way | a finite `Float` too large for 32 bits, a larger `Integer`: `RangeError` | FLOAT | `FLOAT` / `float` |
| `string` | a `String` that is valid UTF-8, or ASCII-only in any encoding ASCII fits in; a `Symbol` | a `String` in another encoding, or with bytes that are not UTF-8: `EncodingError`. Other classes: `TypeError` | BYTE_ARRAY, STRING | `VARCHAR` / `string` |
| `binary` | a `String`, its bytes as they are, whatever its encoding | a `Symbol` and every other class: `TypeError` | BYTE_ARRAY | `BLOB` / `binary` |
| `fixed_binary(n)` | a `String` of exactly n bytes | another length: `RangeError`. Not a String: `TypeError` | FIXED_LEN_BYTE_ARRAY(n) | `BLOB` / `fixed_size_binary[n]` |
| `uuid` | a `String` of the 36 characters of a UUID, in either case: `"550e8400-e29b-41d4-a716-446655440000"` | any other String, the 32 digits without hyphens and the 16 raw bytes included: `RangeError`. Not a String: `TypeError` | FIXED_LEN_BYTE_ARRAY(16), UUID | `UUID` / `extension<arrow.uuid>` |
| `date` | a `Date`; a `DateTime`, as its own calendar day | a `Time` (`which zone's day? call to_date`), a String, an `Integer`: `TypeError`. Outside 32-bit days: `RangeError` | INT32, DATE | `DATE` / `date32[day]` |
| `time(ms)`, `time(us)`, `time(ns)` | an `Integer`: **nanoseconds since midnight**, whatever the unit, from 0 to 86,399,999,999,999, and a whole number of the unit | not a whole number of the unit, or out of range: `RangeError`. A `Time`, a `Float`: `TypeError` | INT32 (ms) or INT64, TIME | `TIME` (`TIME_NS` for ns) / `time32[ms]`, `time64[us]`, `time64[ns]` |
| `timestamp(ms, UTC)`, `timestamp(us, UTC)`, `timestamp(ns, UTC)` | a `Time` in any zone: its instant. An object that is not a `Time` and whose `utc` returns one (`ActiveSupport::TimeWithZone`) | a `Date`, a `DateTime` (`call to_time`), an `Integer`, a `Float`, a String: `TypeError`. Outside 64 bits of the unit: `RangeError` | INT64, TIMESTAMP adjusted to UTC | `TIMESTAMP WITH TIME ZONE` (`TIMESTAMPTZ_NS` for ns) / `timestamp[ms, tz=UTC]` and so on |
| `timestamp(ms)`, `timestamp(us)`, `timestamp(ns)` | the same objects: what the value's own clock reads, its instant plus its own UTC offset | as above | INT64, TIMESTAMP not adjusted to UTC | `TIMESTAMP` (`TIMESTAMP_NS` for ns) / `timestamp[ms]` and so on |
| `decimal(p, s)` | a `BigDecimal` with at most s digits after the point (zeros at the end do not count); an `Integer` | a `Float`: `TypeError` (`a Float is not exact: use BigDecimal`). A String, a `Rational`: `TypeError`. More digits after the point than s, more digits than p, NaN, an infinity: `RangeError` | INT32 for p up to 9, INT64 up to 18, FIXED_LEN_BYTE_ARRAY up to 38; DECIMAL(p, s) | `DECIMAL(p,s)` / `decimal128(p, s)` |

The rules behind the table:

- **A value is taken as what it is, or refused.** Nothing is converted
  through `to_s`, `to_str`, `to_i`, `to_int`, `to_f` or `coerce`, and
  nothing but `true` and `false` is a boolean. A lenient conversion can
  write another value than the one that was given, and a file cannot
  say that it did. Two exceptions, neither of which can change a value:
  a `BigDecimal` is asked for its digits, and an object that is not a
  `Time` is asked for its `utc` (and, for a column without a zone, its
  `utc_offset`).
- **Two conversions lose something, by rule.** What a `Time` holds below
  the unit of its column is dropped, towards the past: in a
  `timestamp(ms)` column 1.999999 s after 1970 is stored as 1.999 s, and
  0.9995 s before 1970 as 1 s before it. And a `Float` is rounded to the
  nearest value a `float32` column can hold. Everything else is stored
  exactly or refused.
- **A decimal never passes through a Float.** A `BigDecimal` is stored by
  its digits: `BigDecimal("1.5")` in a `decimal(12, 2)` column is 150
  hundredths, and `BigDecimal("12.345")` is refused, not rounded.
- **A date is a calendar day, and no instant.** That is why a `Time` is
  refused: its day depends on the zone it is asked in. The writer never
  asks for the time zone of the process (`TZ`): what is written depends
  on the values alone.
- **Which timestamp.** A `Time` is an instant, and
  `timestamp(us, UTC)` is the column for it; the zone the `Time` is in
  does not change what is stored. `timestamp(us)` stores what a clock on
  the wall read, for data that has no zone: for a `Time` at 12:00 +08:00
  it stores 12:00, and a reader gets 12:00 back under a UTC label.
- **A value is never changed.** A `Time` is not converted in place (a
  frozen one is fine), and a String is not re-encoded: text in another
  encoding is refused with a message that says to `encode("UTF-8")`.
- A single value may have at most 1 GiB (`RangeError`).
- A time of day is an `Integer` because that is what the reader returns
  for one, so a row that was read can be appended as it is.

```ruby
types = {
  flag: :boolean, n: :int32, x: :float64, name: :string, raw: :binary, key: :uuid,
  day: :date, at: "timestamp(ms, UTC)", wall: "timestamp(ms)", lunch: "time(ms)", price: "decimal(9, 2)"
}
noon = Time.new(2026, 7, 1, 12, 0, 0, "+08:00")
row = [true, 7, 1, :ann, "\xFF".b, "550E8400-E29B-41D4-A716-446655440000",
       Date.new(2026, 7, 1), noon, noon, 12 * 3600 * 1_000_000_000, BigDecimal("1.5")]

Parket.write("types.parquet", schema: types) { |w| w << row }
read = Parket.open("types.parquet") { |f| f.each_row.first }
read["x"]                                       # => 1.0
read["name"]                                    # => "ann"
read["key"]                                     # => "550e8400-e29b-41d4-a716-446655440000"
read["at"]                                      # => 2026-07-01 04:00:00 UTC
read["wall"]                                    # => 2026-07-01 12:00:00 UTC
read["lunch"]                                   # => 43200000000000
read["price"].to_s("F")                         # => "1.5"

refused = lambda do |type, value|
  Parket.write("refused.parquet", schema: { c: type }) { |w| w << [value] }
rescue Parket::RowError => e
  [e.class, e.message]
end
refused.call(:boolean, 0)
# => [TypeError, "row 0, column \"c\" (boolean): expected true or false, got Integer 0"]
refused.call(:int8, 300)
# => [RangeError, "row 0, column \"c\" (int8): 300 is out of range for int8"]
refused.call(:int64, 3.0)
# => [TypeError, "row 0, column \"c\" (int64): expected an Integer, got Float 3.0"]
refused.call(:date, Time.utc(2026, 7, 1))
# => [TypeError, "row 0, column \"c\" (date): expected a Date, got Time; which zone's day? call to_date"]
refused.call("decimal(9, 2)", BigDecimal("12.345"))
# => [RangeError, "row 0, column \"c\" (decimal(9, 2)): 12.345 has 3 fractional digits and the column keeps 2"]
refused.call("time(ms)", 1_500)
# => [RangeError, "row 0, column \"c\" (time(ms)): 1500 ns is not a whole number of milliseconds: time(ms) keeps multiples of 1000000 nanoseconds"]
refused.call(:string, "caf\xE9".b)
# => [EncodingError, "row 0, column \"c\" (string): a String in ASCII-8BIT with bytes that are not ASCII; a string column takes UTF-8 text: call force_encoding(\"UTF-8\") if that is what the bytes are"]
```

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

`close` also ends the scans that are still open on the reader. An
Enumerator that was asked for a few rows and then dropped is such a
scan: it never gets to its end, and until the reader is closed it keeps
the file open and its decode threads parked. `close` stops those threads
and closes the file's descriptor, whatever still refers to the
Enumerator; neither waits for the garbage collector. Asked again, the
Enumerator yields what is left of the batch it had in hand and then
raises:

```ruby
reader = Parket.open("t.parquet")
rows = reader.each_row(columns: %w[id])
rows.next                                       # => {"id" => 0}
reader.close
249.times { rows.next }                         # the rest of a row group of 250
begin
  rows.next
rescue Parket::ClosedError => e
  e.message                                     # => "reader is closed"
end
```

`close` waits for the threads it stopped, as the end of a scan waits for
its own: a few milliseconds with the GVL held, then with the GVL
released, for one second at most. Ruby makes no wait of the second kind
for a thread that it has something pending for, a signal or another
thread that wants the GVL, and `close` then returns after the first:
a thread that is still decoding a batch ends when it has, some
milliseconds later. A thread that is held up for longer than the wait,
in a read from a device that does not answer, ends when that read
returns, and the descriptor is closed then. The wait depends on nothing
that a Ruby thread does, so `close` can be called from the block of a
scan, from another thread while a scan is under way, from a signal
handler and from `at_exit`. What an abandoned scan keeps until it is
garbage collected is memory: the footer, the batch it was in the middle
of, and the bytes of a source that is held in memory.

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
  they have decoded until its reader is closed, which stops them; see
  [Input sources](#input-sources). On a reader that is never closed it
  keeps them until it is garbage collected.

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

### Threads of a writer

`Parket.write(destination, schema:, threads:)` takes the same option:
the most threads that encode and compress for the writer. `nil` is
`Parket.default_threads`, and `0` has the thread that appends do
everything. The file is the same bytes whatever the number.

```ruby
rows = Array.new(50_000) { |i| [i, "user-#{i % 100}"] }
write = lambda do |threads|
  Parket.write("threads-#{threads}.parquet", schema: { id: :int64, name: :string }, threads: threads) do |w|
    w.append_rows(rows)
  end
  File.binread("threads-#{threads}.parquet")
end
write.call(0) == write.call(4)                  # => true
```

What the threads do:

- **The thread that appends converts, and the others encode.** Ruby
  values are checked and copied out of Ruby on the calling thread, with
  the GVL held. What was taken is handed over in pieces: every 16,384
  rows, sooner where values are long (after 4 MiB of them), and at the
  end of a row group. The encoder threads run no Ruby code. They encode
  and compress one column of one row group at a time, so one long row
  group already uses several of them, and they put the finished row
  groups into the file in order.
- Threads are started as pieces find none idle, up to `threads:`, and end
  with the writer; there is no pool. A file that is closed before its
  first piece was handed over (fewer than 16,384 rows of short values)
  is encoded by the thread that closes it and starts none, and so is
  any file of 64 KiB of values or less.
- The thread that appends waits, inside its append, when 8 MiB of values
  are handed over and not yet encoded, and when the row groups that are
  not in the file yet are as many as
  [the writer may hold](#what-the-writer-holds-in-memory).
- What an encoder thread fails with (a full disk, an error inside
  arrow-rs) is raised by the next append or `close` of the thread that
  appends, in its own class; see [Errors](#errors).

What happens to the other Ruby threads of the process:

- **An append holds the GVL while it converts**, and for rows and for
  Arrays of values that is all it does unless it has to wait. It
  behaves towards other threads as Ruby code that computes does: they get
  their turn at Ruby's time slice (about 100 ms). It looks for
  interrupts at every hand-over, so a `Timeout`, a `Thread#raise` or a
  `Thread#kill` ends it there.
- **Waits release the GVL** once they add up to five milliseconds since
  the last release: a writer that waits for its encoders lets other
  threads run, and `close`, which waits for all of them, does too.
- **An `append_batch` of `Parket::Buffer`s alone, of 32 MiB or more
  together, runs with the GVL released** from its first row to its last,
  since nothing of it needs Ruby. It takes the GVL back to call the
  `write` of an IO, to raise, and when the thread is interrupted. A
  smaller batch of buffers is copied with the GVL held.
- With `threads: 0`, encoding and compressing happen inside the appends,
  on the calling thread, with the GVL held.
- A path and a `File` are written by the encoder threads, without the
  GVL. An IO is written by its `write`, which is Ruby, on the thread
  that appends: beside a busy Ruby thread each such call costs a time
  slice, as under [Where it writes](#where-it-writes).

**An append that was interrupted has appended the rows it had handed
over, and nothing else.** In the block form the interrupt leaves the
block and the file is given up, with no file and no thread left behind.
A caller that rescues the interrupt, or holds the writer itself, can go
on: `num_rows` says how many rows are in, and a `close` that was
interrupted can be called again.

**Fork.** A writer cannot be used in a process forked from the one that
opened it. There its appends raise `Parket::Error` as soon as they have
rows to hand over, and `close` raises it too. The child, also when it
exits, leaves the parent's file and what is written of it alone, and
the parent goes on writing. A writer opened in the child works.

**Continuations.** A continuation (`callcc`) that brings back a frame of
an append or a `close` after the call has gone on raises `RuntimeError`
(`writer re-entered through a continuation …`). One that leaves an
append of buffers or a `write` to an IO half done fails the writer. In
neither case is a row written twice.

## Errors

| class | raised for |
|---|---|
| `Parket::Error` (`< StandardError`) | The base class. Raised itself for two columns of one name read as a Hash, and for a threaded scan continued in a forked child. Of a writer: a call made while another call of the same writer is under way (`writer is in use`), a writer used in a process forked from the one that opened it, an IO whose `write` returns 0 or no Integer. |
| `Parket::FormatError` | Not a Parquet file, a truncated or corrupt one, or a panic inside arrow-rs (the message then starts with `arrow-rs panicked:`). Of a writer: an error or a panic inside arrow-rs while it encodes. |
| `Parket::UnsupportedError` | A column type parket cannot read (when selected), an encrypted file, an encrypted column (when a scan reads it), a compression codec the extension is not built with, a schema nested deeper than 64 levels, `to_buffer` on a type with no packed form. A schema to write with a type the writer does not have. |
| `Parket::ColumnNotFoundError` | An unknown column name. The message lists the first 20 names of the file. |
| `Parket::ClosedError` | Any read after `close`. An append to a writer after `close` or `abort` (`writer is closed`), `close` after `abort` (`writer was aborted`), and every append and `close` of a writer that failed (`writer failed:` and what it failed with). |
| `Parket::RowError` (a module) | Not a class: what the exception for a value a writer refused is extended with. It adds `row` and `column`. The exception is a `TypeError`, `RangeError`, `EncodingError` or `ArgumentError`, and no `Parket::Error`; see [When a value is refused](#when-a-value-is-refused). |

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

A writer tells two kinds of error apart:

- **A value it refuses leaves it open and usable**, with the rows before
  that value appended. Those are the errors with `Parket::RowError`. A
  batch of the wrong shape and metadata that cannot be written leave it
  usable too; they raise `ArgumentError` or `TypeError` without
  `Parket::RowError`.
- **A failure of the destination or of the encoder fails the writer.**
  The error is raised once, in its own class (`Errno::ENOSPC`, whatever
  the `write` of an IO raised, `Parket::FormatError`), by the append or
  the `close` that meets it, which can be a later call than the one
  whose rows did not fit. A path's stage file is removed. After that
  the writer is closed, every append and `close` raises
  `Parket::ClosedError` with the text of the failure, and `abort`
  returns `nil`.

```ruby
full = Object.new
def full.write(_bytes) = raise(Errno::ENOSPC)

writer = Parket.write(full, schema: { id: :int64 })
writer << [1]
begin
  writer.close
rescue SystemCallError => e
  e.class                                       # => Errno::ENOSPC
end
writer.closed?                                  # => true
writer.inspect                                  # => "#<Parket::Writer path=nil rows=1 (failed)>"
begin
  writer << [2]
rescue Parket::ClosedError => e
  e.message                                     # => "writer failed: Errno::ENOSPC: No space left on device"
end
writer.abort                                    # => nil

closed = Parket.write("out.parquet", schema: { id: :int64 })
closed.close
begin
  closed << [1]
rescue Parket::ClosedError => e
  e.message                                     # => "writer is closed"
end
```

Mistakes in the options of `Parket.write` raise `ArgumentError` or
`TypeError`, a destination that cannot be opened its `Errno`, and a
schema what [Declaring a schema](#declaring-a-schema) lists, all before
anything is created.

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
- **A scan that is dropped half-read is ended by `close`, not by being
  dropped.** On a reader that stays open, an Enumerator that was read
  half-way keeps the decode threads of its scan, and up to 64 MiB that
  they decoded ahead, until the garbage collector frees it, and nothing
  says when that is: on x86_64 Linux a scan abandoned on the main thread
  was seen to outlive one full collection after another, kept by a stale
  reference in the machine stack. `close`, and the block form of
  `Parket.open`, stop the threads and close the descriptor at once, and
  leave the collector the footer and the batch the scan had in hand. A
  decode thread that is held up in a read for more than a second
  outlasts the `close` that stopped it, until the read returns.
- **Windows is not supported.** Big-endian targets are not either.
- **Where the suite runs** is listed under [Status](#status): Linux x86_64
  and arm64 with glibc, Alpine x86_64, macOS arm64. On macOS x86_64 and musl
  arm64 only the precompiled gem's install and a read of fixtures are
  checked.

Of the writer:

- **Flat schemas only.** A list, a map or a struct cannot be written, nor
  can `float16`, `interval`, the null type, or a decimal of more than 38
  digits. A schema with one raises `Parket::UnsupportedError`, so a file
  with such a column cannot be copied whole; copy its other columns.
- **Only a path is written atomically.** A `File` or an IO that a write
  fails on, or is given up on, holds the start of a file and no footer.
  A process that is killed leaves its stage file
  (`.<name>.<pid>.<n>.tmp`) beside a path's destination; nothing sweeps
  those but the caller. See [Where it writes](#where-it-writes).
- **A path that exists is replaced.** There is no mode that refuses to,
  and none that appends: Parquet has no way to add rows to a file, so
  write another file beside it.
- **Two conversions drop digits without an error**: a `Time` is cut to
  the unit of its timestamp column, towards the past, and a `Float` is
  rounded to `float32`. Ask for `timestamp(ns, UTC)` or `float64` where
  that matters.
- **`timestamp(ns)` columns hold 1677-09-21 to 2262-04-11**, which is
  what 64 bits of nanoseconds hold; a `Time` outside is a `RangeError`.
  An INT96 timestamp column of another file is written as such a
  column.
- **Memory goes by the row group, up to 192 MiB by default** beyond the
  caller's rows, for values that are long and do not compress, and the
  process can show a row group more than the writer holds. See
  [What the writer holds in memory](#what-the-writer-holds-in-memory).
- **More row groups, more dictionaries.** A column with tens of
  thousands of distinct strings is written with a dictionary per row
  group, so the default row groups of 131,072 rows make such a file
  larger than one large row group would (1.2 times, for a million rows
  of 20,000 distinct strings). Raise `row_group_rows:` where pruning is
  not needed.
- **A write that only converts holds the GVL as Ruby code does**: other
  threads get their time slice and no more, and a write shorter than a
  time slice can keep them waiting for all of it. Only waits, and large
  appends of buffers, let go. See
  [Threads of a writer](#threads-of-a-writer).
- **`statistics:` is one setting for the file.** There is none per
  column. A `fixed_binary` column of more than 64 bytes never has
  statistics, and strings and binary values of more than 64 bytes have
  bounds that are cut to 64.

What other engines make of the files. The suite reads every type parket
writes with DuckDB 2.0.1 and pyarrow 26.0.1, under every codec, and
requires identical values, types and nullability
(`test/write_interop_test.rb`, `test/write_acceptance_test.rb`); other
engines and older versions of these two are not tested. What it found:

- **pyarrow 26 ignores the smallest and largest value of `float32` and
  `float64` columns** in parket's files. arrow-rs 60.2 writes them in
  the IEEE 754 total order that parquet-format 2.13 added, and has no
  setting for the older order. The format tells a reader that does not
  know an order to ignore such bounds, and pyarrow 26.0.1 does: it reads
  every value and every null count, and prunes nothing by a float
  column. Older versions were not run, and can be expected to do the
  same. DuckDB 2.0.1 uses the bounds, and answers correctly where a
  column holds NaN.
- **DuckDB reads four values as infinities**: in a timestamp column the
  largest 64-bit count and the smallest but one, and in a date column
  the largest 32-bit day and the smallest but one. To parket and to
  pyarrow they are moments like any other: the last one and the first
  but one that the column can hold, which for `timestamp(ns)` is
  2262-04-11 23:47:16.854775807.
- **DuckDB cannot read a `timestamp(ms)` value outside the range of
  microseconds** (about 292,000 years either side of 1970): it reads
  milliseconds into microseconds and fails on the file
  (`Could not convert Timestamp(MS) to Timestamp(US)`). parket and
  pyarrow read every value.
- **DELTA_BINARY_PACKED is the default encoding of integers, dates and
  timestamps.** Both engines read it; for a reader that does not, write
  with `delta: false`.
- Neither engine is given an Arrow schema: parket writes none
  (`ARROW:schema`), so both go by the Parquet schema, as parket's reader
  does.

Not implemented:

- Writing lists, maps and structs, and the other types named above.
  Appending to a file, a refusal to replace one, ending a row group by
  hand, sort order metadata, bloom filters, data page v2, encryption,
  options per column for compression or statistics.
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

This section is about reading; writing is measured by the same harness
in the same way, against the same two, and is under
[Results: writing](#results-writing).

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

The baseline is kept by platform (`arm64-darwin`, `x86_64-linux`), for
reading and for writing apart, and `bench:baseline` replaces the part
its run is of and leaves the others. For a run on a platform that has
no baseline yet the guard says that nothing was compared, and fails.

A run of the write benchmark (`bundle exec rake bench:write
bench:guard`) is held to two things. First to the gates of the writer,
which are ratios of that one run: against parquet-ruby in every case,
against the floor, what a write costs another Ruby thread, what it adds
in memory, the objects it allocates per row, and the size of its files
against the floor's and parquet-ruby's. `benchmark/write_gates.json`
holds, per platform, what each gate measured when it was pinned and the
threshold that follows from it; a failure names the gate, the case, the
measured value and the pin. Then to the baseline, as a read run is,
with the sizes of the files added, to 1%. `bench:baseline` after a
write run pins the gates of its platform anew.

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

### Results: writing

Measured on 2026-12-02 (local time, UTC-6) at 0.2.1, commit 6c7f393, on
two machines. Times are milliseconds per file, the best repetition;
`floor` is the arrow-rs encode of the same columns on as many threads,
and `pq/parket` is parquet-ruby's time divided by parket's.

- **arm64-darwin.** A MacBook Pro, Apple M5 Max (18 logical CPUs, 6 and
  12 in the two performance levels macOS reports), 128 GB, on mains
  power, rustc 1.99.1. Not the machine of the reading results above. All
  343 cases at the default three rounds; load average 2.1 before, 1.8
  after.
- **x86_64-linux.** A desktop with 32 logical CPUs, glibc, rustc 1.99.1.
  All 343 cases at three rounds; load average 1.7 before, 1.2 after.
- **Software, both.** Ruby 3.4.13 with YJIT; parquet and arrow 60.2.0,
  magnus 0.9.4, rb-sys 0.9.130; parquet-ruby 0.9.0, its precompiled gem
  for the platform; bigdecimal 4.1.3, and 3.3.1 where a row says so.
  `Parket.default_threads` was 4.

Two kinds of rows:

- **default**: each gem told nothing. parket writes zstd level 1, row
  groups of 131,072 rows, and picks the encoding of every column chunk;
  parquet-ruby writes snappy, a dictionary in every column, and one row
  group. This is what a user gets, and it is **not like for like**: the
  codecs differ, and so do the files (see the sizes below).
- **like**: parket is told to write what parquet-ruby 0.9.0 always
  writes (the same codec, a dictionary in every column, its row groups).
  This compares the two bindings on one file.

In every one of the 278 comparisons of the board, on both platforms,
parket was the faster: by 1.4 times at the least on arm64-darwin and 1.5
on x86_64-linux, in like runs of rows with a 4 KiB string, of 1 KiB
strings and of 100 KiB binaries, where the encoder and the codec are
nearly all of the time of both gems.

| case | what is written | arm64-darwin: parket | parquet-ruby | floor | pq/parket | x86_64-linux: parket | parquet-ruby | floor | pq/parket | note |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `WR.base.default` | 2M rows x 5 columns, `append_rows(rows)`, default | 33.3 | 1099 | 22.7 | 33.0 | 55.8 | 1683 | 30.5 | 30.2 |  |
| `WR.base.snappy` | the same, like (snappy) | 36.7 | 1099 | 31.9 | 29.9 | 59.2 | 1683 | 40.8 | 28.4 |  |
| `WR.base.default.t0` | the same, default, `threads: 0` | 125 | 1099 | 86.0 | 8.8 | 163 | 1683 | 106 | 10.3 |  |
| `WC.base.default` | the same data, `append_batch(columns)` of 65,536 rows, default | 34.0 | 865 | 22.7 | 25.5 | 47.8 | 1296 | 30.6 | 27.1 |  |
| `WA.base.default` | the same data, `rows.each { |row| w << row }`, default | 110 | 1099 | 22.7 | 10.0 | 132 | 1683 | 30.4 | 12.7 |  |
| `WH.base.sym.default` | the same data as Hash rows (Symbol keys), `append_rows(hashes)`, default | 99.7 | 1293 | 22.7 | 13.0 | 131 | 2165 | 30.0 | 16.6 | (1) |
| `WS.base.default` | the same rows built inside the clock, `w << row(i)`, default | 275 | 1431 | 22.9 | 5.2 | 317 | 2324 | 30.6 | 7.3 | (2) |
| `WI.base.file.default` | `append_rows(rows)` to a `File`, default | 33.3 | 1108 | 22.8 | 33.3 | 55.2 | 1683 | 30.4 | 30.5 |  |
| `WI.base.stringio.default` | `append_rows(rows)` to a `StringIO`, default | 33.7 | 1116 | 22.8 | 33.2 | 53.7 | 1707 | 30.6 | 31.8 |  |
| `WR.pay500k.default` | 500k payments (int64, int32, string, decimal(12,2), string, timestamp), `append_rows`, default | 52.4 | 484 | 4.68 | 9.2 | 69.2 | 868 | 6.26 | 12.5 |  |
| `WR.pay500k.snappy` | the same, like (snappy) | 54.9 | 484 | 11.9 | 8.8 | 69.6 | 868 | 14.7 | 12.5 |  |
| `WR.pay500k.snappy.bd3` | the same, like, under bigdecimal 3.3.1 | 63.6 | 494 | 11.9 | 7.8 | 89.4 | 898 | 14.6 | 10.0 |  |
| `WC.pay500k.default` | the payments, `append_batch(columns)`, default | 43.8 | 413 | 4.76 | 9.4 | 63.4 | 732 | 6.29 | 11.5 |  |
| `WA.pay500k.default` | the payments, `w << row`, default | 74.5 | 484 | 4.73 | 6.5 | 88.4 | 868 | 6.30 | 9.8 |  |
| `WH.pay500k.sym.default` | the payments as Hash rows, default | 97.0 | 535 | 4.76 | 5.5 | 78.0 | 1002 | 6.15 | 12.8 | (1) |
| `WR.payrails.default` | the payments with `ActiveSupport::TimeWithZone` cells, `append_rows`, default | 83.1 | 581 | 4.76 | 7.0 | 97.7 | 1110 | 6.30 | 11.4 | (3) |
| `WS.pay500k.default` | the payments built inside the clock, `w << row(i)`, default | 242 | 709 | 4.76 | 2.9 | 410 | 1208 | 6.26 | 2.9 | (2) |
| `WR.numeric.default` | 2M rows x 3 numeric columns, `append_rows`, default | 10.3 | 662 | 8.64 | 64.1 | 16.4 | 891 | 12.0 | 54.5 |  |
| `WC.numeric.default` | the same, `append_batch(columns)`, default | 11.1 | 400 | 8.62 | 35.9 | 13.0 | 547 | 12.1 | 42.2 |  |
| `WT.numeric.default` | the same as `Parket::Buffer` columns, `append_batch(buffers)`, default | 9.14 | 400 | 8.67 | 43.8 | 11.5 | 547 | 12.0 | 47.6 | (4) |
| `WT.numeric20m.default` | 20M rows x 3 numeric columns as buffers, default | 86.0 | 3861 | 83.3 | 44.9 | 105 | 5145 | 110 | 48.8 | (4) |
| `WT.temporal.default` | 2M rows of two timestamps and a date as buffers, default | 3.32 | 954 | 2.92 | 287 | 5.55 | 1458 | 5.16 | 263 | (4) |
| `WR.strhigh.default` | 2M distinct strings, `append_rows`, default | 17.7 | 641 | 9.49 | 36.2 | 26.9 | 849 | 13.5 | 31.6 |  |
| `WR.strlow.default` | 2M strings of five values, `append_rows`, default | 11.1 | 574 | 5.32 | 51.6 | 13.7 | 800 | 6.16 | 58.4 |  |
| `WR.strmid.default` | 2M strings of 20,000 values, `append_rows`, default | 48.4 | 722 | 9.14 | 14.9 | 137 | 1080 | 13.8 | 7.9 |  |
| `WR.wide.default` | 50k rows x 200 int64 columns, `append_rows`, default | 23.6 | 814 | 6.08 | 34.5 | 49.2 | 1346 | 10.2 | 27.4 |  |
| `WC.wide.default` | the same, `append_batch(columns)`, default | 17.1 | 813 | 6.08 | 47.4 | 26.3 | 1314 | 10.3 | 50.0 |  |
| `WR.fatrow.default` | 50k rows with a 4 KiB string, `append_rows`, default | 221 | 583 | 82.8 | 2.6 | 262 | 807 | 105 | 3.1 | (5) |
| `WR.fatrow.snappy` | the same, like (snappy) | 380 | 583 | 376 | 1.5 | 461 | 807 | 460 | 1.7 | (5) |
| `WR.str1k.default` | 100k strings of 1 KiB, `append_rows`, default | 120 | 312 | 84.0 | 2.6 | 153 | 431 | 108 | 2.8 | (5) |
| `WR.blob.default` | 1,000 binaries of 100 KiB, `append_rows`, default | 114 | 283 | 77.8 | 2.5 | 138 | 413 | 98.3 | 3.0 | (5) |
| `WR.blob.snappy` | the same, like (snappy) | 200 | 283 | 200 | 1.4 | 249 | 413 | 249 | 1.7 | (5) |
| `WR.basenull20.default` | the 2M x 5 rows with 20% nulls, `append_rows`, default | 78.4 | 1132 | 33.6 | 14.4 | 134 | 1886 | 39.6 | 14.0 |  |
| `WF.tiny.default` | a 100-row file, `append_rows`, default (per file) | 0.124 | 1.57 | 0.069 | 12.7 | 0.085 | 0.433 | 0.041 | 5.1 |  |
| `WF.pay20k.default` | a 20,000-row file of payments, `append_rows`, default | 2.29 | 21.6 | 0.354 | 9.4 | 2.98 | 33.0 | 0.493 | 11.1 |  |

1. parquet-ruby takes no Hash rows; it is handed
   `hashes.lazy.map(&:values)`. Not like for like.
2. The rows are built inside the clock: the time includes the Ruby loop
   that makes them (see the stream table below).
3. parquet-ruby refuses a `TimeWithZone`; its rows go through
   `row[5].utc` as they are handed over.
4. parquet-ruby has no buffers; it is handed the same columns as Arrays
   (and Times for the dates).
5. Long values: the encoder and the codec are most of the time of both
   gems, and in a like run parket is at the floor, so the binding has
   little left to win. In a default run parket hands long values to
   its encoders 8 MiB at a time, which keeps what it holds in memory
   bounded and uses its threads less than the floor does.

What the tables do not compare like for like, beyond the default rows:
`threads:` (parquet-ruby has no such option), `<<` (it has one way to
take rows, so the `WA` rows borrow its `write_rows` time), and `x floor`,
which is not a comparison of gems at all: the floor converts nothing.
For rows, most of the distance to it is reading Ruby objects, which no
binding avoids; for buffers it is 1.0 within noise.

**File sizes**, in bytes; the same on both platforms unless a cell has
two numbers (arm64-darwin first). `floor, default` is the floor's own
reading of parket's rules, written without looking at parket's file: all
278 files of each platform were the same bytes, chunk by chunk.

| data | parket, default | parquet-ruby (snappy, what it writes told nothing) | default / parquet-ruby | parket, like (snappy) | floor, default | cases |
|---|---:|---:|---:|---:|---:|---|
| base | 2,767,160 | 26,723,159 | 0.104 | 26,678,563 | 2,767,160 | `WR.base.default`, `WR.base.snappy` |
| pay500k | 3,939,972 | 9,740,596 | 0.404 | 9,759,492 | 3,939,972 | `WR.pay500k.default`, `WR.pay500k.snappy` |
| numeric | 1,943,161 | 16,661,583 | 0.117 | 16,631,842 | 1,943,161 | `WR.numeric.default`, `WR.numeric.snappy` |
| strhigh | 812,659 | 10,013,392 / 10,013,103 | 0.081 / 0.081 | 10,004,384 | 812,659 | `WR.strhigh.default`, `WR.strhigh.snappy` |
| strmid | 4,636,932 | 3,867,689 | 1.199 | 3,861,308 | 4,636,932 | `WR.strmid.default`, `WR.strmid.snappy` |
| strlow | 11,848 | 47,643 | 0.249 | 42,458 | 11,848 | `WR.strlow.default`, `WR.strlow.snappy` |
| drift | 951,863 | 9,934,801 / 9,934,773 | 0.096 / 0.096 | 9,927,771 | 951,863 | `WR.drift.default`, `WR.drift.snappy` |
| wide | 106,453 | 57,636,951 | 0.002 | 57,611,245 | 106,453 | `WR.wide.default`, `WR.wide.snappy` |
| fatrow | 77,918,492 | 157,693,086 / 157,662,093 | 0.494 / 0.494 | 157,700,277 | 77,918,492 | `WR.fatrow.default`, `WR.fatrow.snappy` |
| str1k | 40,084,791 | 77,840,031 | 0.515 | 77,834,230 | 40,084,791 | `WR.str1k.default`, `WR.str1k.snappy` |
| blob | 39,939,682 | 80,367,180 | 0.497 | 80,473,926 | 39,939,682 | `WR.blob.default`, `WR.blob.snappy` |
| basenull20 | 7,301,305 | 24,911,651 | 0.293 | 24,866,496 | 7,301,305 | `WR.basenull20.default`, `WR.basenull20.snappy` |
| numeric20m | 16,805,331 | 159,272,486 | 0.106 | 159,007,778 | 16,805,331 | `WT.numeric20m.default`, `WT.numeric20m.snappy` |
| temporal | 27,419 | 30,717,401 | 0.001 | 30,700,631 | 27,419 | `WT.temporal.default`, `WT.temporal.snappy` |
| tiny | 1,548 | 3,729 | 0.415 | 3,196 | 1,548 | `WF.tiny.default`, `WF.tiny.snappy` |

The one data set where parket's default file is the larger is `strmid`,
20,000 distinct strings in two million rows: a dictionary per row group
of 131,072 rows repeats what parquet-ruby's single row group stores
once. `row_group_rows:` is the option for such a column.

**Encoder threads**, with the floor on as many threads in brackets:

| case | what | arm64-darwin t0 | arm64-darwin t1 | arm64-darwin t4 | arm64-darwin t8 | x86_64-linux t0 | x86_64-linux t1 | x86_64-linux t4 | x86_64-linux t8 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `WP.WR.base.default.t{0,1,4,8}` | 2M x 5 rows, `append_rows`, default | 124 (85.4) | 93.5 (85.2) | 33.4 (22.8) | 33.4 (13.3) | 165 (106) | 115 (106) | 56.0 (30.0) | 55.7 (17.3) |
| `WP.WR.base.snappy.t{0,1,4,8}` | the same, like (snappy) | 124 (87.3) | 93.9 (87.9) | 36.5 (31.9) | 36.7 (31.9) | 153 (105) | 107 (104) | 59.0 (41.3) | 59.8 (40.1) |
| `WP.WC.base.default.t{0,1,4,8}` | the same data, `append_batch(columns)`, default | 124 (85.8) | 93.2 (86.0) | 33.7 (22.8) | 33.6 (13.3) | 154 (107) | 113 (106) | 48.9 (30.7) | 48.1 (17.6) |
| `WT.numeric20m.default{.t0,,.t8}` | 20M x 3 numeric rows as buffers, default | 336 (320) | - | 86.0 (83.3) | 48.8 (47.9) | 414 (412) | - | 105 (110) | 57.4 (58.9) |

Rows and columns stop gaining at four threads, because one thread, the
caller's, converts: at four the encoders already keep up with it.
Buffers convert nothing and go on to eight.

**A stream**: rows built inside the clock and appended one at a time,
which is what an export from a database is. `RSS` is what the write adds
to a process that only runs the loop, in MB.

| case | platform | parket | the Ruby loop alone | serial floor | parket / (loop + serial floor) | parquet-ruby | pq/parket | RSS the write adds to the loop: parket | parquet-ruby told nothing | parquet-ruby at `flush_threshold: 8 MiB` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `WS.base.default` | arm64-darwin | 275 | 179 | 86.1 | 1.0 | 1431 | 5.2 | 10.0 | 150.4 | 37.6 |
| `WS.base.default` | x86_64-linux | 317 | 209 | 106 | 1.0 | 2324 | 7.3 | 12.9 | 157.0 | 38.7 |
| `WS.pay500k.default` | arm64-darwin | 242 | 174 | 16.8 | 1.3 | 709 | 2.9 | 8.1 | 172.1 | 30.4 |
| `WS.pay500k.default` | x86_64-linux | 410 | 261 | 21.7 | 1.4 | 1208 | 2.9 | 7.9 | 122.7 | 26.0 |

**Beside a Ruby thread that never yields** (medians): what the write
takes there and alone, and how long the other thread was kept from
running. A time slice, the longest that Ruby code keeps a thread that
wants to run waiting, measured 120 ms on arm64-darwin and 100 to 105 ms
on x86_64-linux in the same probes.

| case | what | platform | parket beside it | parket alone | parquet-ruby beside it | the other thread lost (median of 5 writes) | parket's conversion alone |
|---|---|---|---:|---:|---:|---:|---:|
| `WB.WR.pay500k.default` | 500k payments, `append_rows`, default | arm64-darwin | 54.4 | 54.8 | 968 | 61.0 | 51.8 |
| `WB.WR.pay500k.default` | 500k payments, `append_rows`, default | x86_64-linux | 70.2 | 70.8 | 1685 | 97.2 | 67.9 |
| `WB.WC.base.default` | 2M x 5, `append_batch(columns)`, default | arm64-darwin | 35.1 | 34.7 | 1701 | 39.1 | 32.4 |
| `WB.WC.base.default` | 2M x 5, `append_batch(columns)`, default | x86_64-linux | 50.5 | 50.9 | 2480 | 52.0 | 43.8 |
| `WB.WT.numeric20m.default` | 20M x 3 as buffers in one `append_batch` (381 MiB: runs with the GVL released) | arm64-darwin | 206 | 88.4 | 6989 | 8.34 | 11.1 |
| `WB.WT.numeric20m.default` | 20M x 3 as buffers in one `append_batch` (381 MiB: runs with the GVL released) | x86_64-linux | 213 | 109 | 8131 | 7.13 | 30.0 |
| `WB.WT.numeric20m.b64k.default` | the same buffers in batches of 65,536 rows (1.25 MiB each: the GVL is held) | arm64-darwin | 1321 | 87.4 | 6989 | 77.4 | 11.7 |
| `WB.WT.numeric20m.b64k.default` | the same buffers in batches of 65,536 rows (1.25 MiB each: the GVL is held) | x86_64-linux | 1118 | 107 | 8131 | 115 | 31.3 |

An append of rows or columns costs the other thread about its own
conversion, a time slice at the most. Buffers of 32 MiB or more in one
`append_batch` are copied with the GVL released; the same buffers in
small batches are copied with it held, and that write then takes its
turns with the other thread, a time slice at a time.

**What converting costs**: the same calls with the encoders switched
off, in nanoseconds per row.

| case | call | rows | arm64-darwin | x86_64-linux |
|---|---|---:|---:|---:|
| `WR.base.conv` | `append_rows(rows)`, 2M x 5 | 2,000,000 | 16.0 | 25.4 |
| `WC.base.conv` | `append_batch(columns)`, 2M x 5 | 2,000,000 | 16.2 | 21.9 |
| `WA.base.conv` | `w << row`, 2M x 5 | 2,000,000 | 54.6 | 62.1 |
| `WH.base.sym.conv` | `append_rows(hashes)`, 2M x 5 | 2,000,000 | 49.0 | 64.0 |
| `WR.pay500k.conv` | `append_rows(rows)`, payments | 500,000 | 103.6 | 135.7 |
| `WR.pay500k.conv.bd3` | the same under bigdecimal 3.3.1 | 500,000 | 120.3 | 166.7 |
| `WA.pay500k.conv` | `w << row`, payments | 500,000 | 152.4 | 169.9 |
| `WR.payrails.conv` | `append_rows(rows)`, payments with TimeWithZone | 500,000 | 164.3 | 194.1 |
| `WR.wide.conv` | `append_rows(rows)`, 50k x 200 | 50,000 | 460.8 | 1014.3 |
| `WT.numeric20m.conv` | `append_batch(buffers)`, 20M x 3 | 20,000,000 | 0.6 | 1.5 |

Reproducing it:

```sh
bundle exec rake bench:write                 # the 38 headline cases: 9 to 13 minutes
bundle exec rake bench:write:full            # all 343 write cases: 1.5 to 2 hours
BENCH_ARGS="--only 'WR.base.*,WC.base.*' --rounds 2" bundle exec rake bench:write:full
BENCH_ARGS="--rounds 1 --reps 1 --warmup 0 --own-layout" bundle exec rake bench:write:full
```

The write suites need no data files: every case builds its input from a
closed form, writes under `benchmark/data/out`, reads the file back
through parket's reader and compares it, cell by cell, with what was
given. Case names: `WR` `append_rows`, `WA` `<<`, `WH` Hash rows, `WC`
`append_batch` of Arrays, `WT` of buffers, `WS` a stream, `WI` a File or
an IO, `WF` small files, `WP` thread counts, `WB` beside a busy thread.
All of it is two machines and synthetic data.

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
| Writing | `Parket.write`; see [Writing, against parquet-ruby](#writing-against-parquet-ruby) | `Parquet.write_rows`, `Parquet.write_columns` |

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

### Writing, against parquet-ruby

`Parquet.write_rows` and `Parquet.write_columns` pull rows from an
Enumerable and return `nil`. `Parket.write` hands out a writer that rows
are pushed to, and returns what was written. The same rows both ways:

```rb
# parquet-ruby
schema = [{ "id" => "int64" }, { "name" => "string" }, { "paid_at" => "timestamp_micros" }]
Parquet.write_rows(rows.each, schema: schema, write_to: "out.parquet", compression: "zstd")

# parket
schema = { id: :int64, name: :string, paid_at: "timestamp(us, UTC)" }
Parket.write("out.parquet", schema: schema) do |w|
  rows.each_slice(10_000) { |slice| w.append_rows(slice) }
end
```

| | parket | parquet-ruby 0.9.0 |
|---|---|---|
| Rows | `w << row`, `w.append_rows(rows)`: Arrays or Hashes, pushed | `write_rows(enumerable)`: Arrays, pulled; a Hash row raises `TypeError` |
| Column batches | `w.append_batch(columns)`: Arrays or packed `Parket::Buffer`s, by name or by position | `write_columns(enumerable)`: batches of Arrays by position |
| Return value | a `Parket::WrittenFile`: path, rows, row groups, size, statistics | `nil` |
| Schema | one Hash of name to type text; no inference, no defaults | an Array of one Hash per column, a DSL (`Parquet::Schema.define`), or `nil` to infer string columns named `f0`, `f1`, … |
| Nullability | ` not null` after the type; nullable otherwise | `nullable: false` in the DSL; nullable otherwise |
| Lists, maps, structs | **not written** | written, through the DSL |
| Decimals of more than 38 digits | **not written** | a precision of 40 was written |
| Time of day | `time(ms)`, `time(us)`, `time(ns)` from Integer nanoseconds | `time_millis`, `time_micros` from a `Time`; an Integer raises |
| UUID | `uuid`, from the 36-character text | no such type (`Unknown primitive type: uuid`) |
| `compression:` | a Symbol or a String; zstd level 1 unless told; `compression_level:`; no `:lz4` | a String (`:zstd` raises `TypeError`); snappy unless told; no level; `"lz4"` writes the Hadoop LZ4 codec |
| Row groups | `row_group_rows:` (131,072) and `row_group_bytes:` | by `flush_threshold:` alone, in bytes (100 MiB): 300,000 rows of one integer were one row group |
| Key-value metadata | `metadata:`, `Writer#metadata`; no embedded Arrow schema | none of the caller's; the Arrow schema is embedded (`ARROW:schema`) |
| `statistics:`, `dictionary:`, `delta:` | yes | no options; statistics are written, a dictionary for every column |
| A path | written beside the destination, renamed when complete | the same |
| A `Pathname` | a path | taken for an IO, and raises (`Failed to flush IO object`) |
| An IO | given the file as it is written, in calls of 4 to 8 MiB | the file is written to a temporary file on disk first, then copied to the IO |
| A directory that does not exist | `Errno::ENOENT`, before any row is asked for | `RuntimeError` (`Failed to create staging file`) |
| A value that is refused | a core class with `Parket::RowError`: the row and the column by name | `RuntimeError` without the row: a `nil` in the third row of a required column is reported `at row[0]` |
| Encoder threads, GVL | encodes on threads of its own; waits and large appends of buffers release the GVL | no threads, and by its source nothing in its write path releases the GVL |
| Repacking a file | no helper: read with `each_batch`, write with `append_batch` | `Parquet.repack` |

Its schema, in parket's words. The right-hand column is what parket's
reader prints for a file parquet-ruby wrote with the left:

| parquet-ruby | parket |
|---|---|
| `"int8"` … `"int64"`, `"uint8"` … `"uint64"`, `"boolean"`, `"string"`, `"binary"` | the same words |
| `"float"`, `"double"` | `float32`, `float64` |
| `"date32"` | `date` |
| `"timestamp_millis"`, `"timestamp_micros"`, `"timestamp_nanos"` | `timestamp(ms, UTC)`, `timestamp(us, UTC)`, `timestamp(ns, UTC)` |
| the same with `has_timezone: false`, in the DSL | `timestamp(ms)`, `timestamp(us)`, `timestamp(ns)`, **with other values**; see below |
| `"timestamp_second"` | parquet-ruby writes a plain `int64` of seconds; parket has no unit of seconds, so write `int64` and `time.to_i`, or `timestamp(ms, UTC)` |
| `"time_millis"`, `"time_micros"` | `time(ms)`, `time(us)` |
| `"decimal(12,2)"`, or `:decimal` with `precision:` and `scale:` | `decimal(12, 2)` |
| `nullable: false` | ` not null` after the type |

Its options:

| parquet-ruby | parket |
|---|---|
| `write_to:` | the first argument |
| `compression: "zstd"` | `compression: :zstd`, or nothing. `"none"` is `:uncompressed`. Say `compression: :snappy` to keep what parquet-ruby writes by default. Its `"lz4"` has no counterpart: parket writes `:lz4_raw`, which is another codec |
| `flush_threshold:` | `row_group_bytes:`, and `row_group_rows:` beside it |
| `batch_size:`, `sample_size:` | none: the size of an `append_rows` is the caller's, and nothing is sampled to size batches |
| `string_cache:`, `logger:` | none |

What changes for the values, since parket converts nothing it would have
to guess at. Each line was run against parquet-ruby 0.9.0:

- **Booleans.** parquet-ruby takes anything by its truthiness (`0` and
  `"false"` are written as `true`); parket takes `true` and `false`.
- **Integers.** parquet-ruby writes `3.7` as 3 and the String `"42"` as
  42; parket refuses both. Convert with `Integer(value)` or `value.round`.
- **Strings.** parquet-ruby writes `to_s` of anything (the Integer 12 as
  `"12"`, an Array as its `inspect`); parket takes Strings and Symbols.
- **Decimals.** parquet-ruby drops digits past the scale
  (`BigDecimal("1.239")` is written as 1.23 in a `decimal(12,2)` column)
  and takes Floats and Strings; parket takes a `BigDecimal` or an
  `Integer` that fits the scale, and raises for the rest. Round first:
  `amount.round(2)`.
- **Dates.** parquet-ruby takes a `Time` and refuses a `Date`
  (`Cannot convert Date to date32`); parket takes a `Date` and refuses a
  `Time`. Call `to_date`, in the zone the day is meant in.
- **Timestamps.** parquet-ruby calls `utc` on the caller's `Time`, which
  changes it, and raises on a frozen one; parket reads the instant and
  leaves the `Time` alone.
- **Timestamps without a zone.** In a `has_timezone: false` column
  parquet-ruby stores the instant in UTC: a `Time` at 12:00 +09:00 is
  written as 03:00. In a `timestamp(us)` column parket stores what the
  `Time`'s own clock reads: 12:00. For Times that are in UTC the two are
  the same.
- **Time of day.** parquet-ruby takes a `Time`; parket takes the
  nanoseconds since midnight as an Integer, which is also what parket
  reads.

What parquet-ruby does that parket does not: nested types, schema
inference, seconds as a unit and decimals of more than 38 digits,
`Parquet.repack`, and pulling from an Enumerable, so that a lazy source
needs a loop around `append_rows`. Its README also says that it keeps
the owner and the group of a file it replaces; parket keeps the mode.
How the two compare in speed is under [Benchmarks](#benchmarks).

## Development

```sh
bundle install
bundle exec rake compile          # build the extension (release profile)
bundle exec rake test             # compile, then the whole suite, in two processes
```

Rake tasks:

| task | what it does |
|---|---|
| `rake compile` | Builds the extension into `lib/parket/`. |
| `rake test` | The suite, with the default settings, in two processes: `test/gc_test.rb` and `test/write_gc_test.rb`, whose tests run under `GC.stress`, in one of their own (`rake test:stressed`; `rake test:rest` is the other), where the heap is small and a collection quick. `PARKET_TEST_AT_ONCE=1` runs the two at the same time, in two thirds of the time on three processors or more, as CI does on Linux. `PARKET_SLOWEST=15` lists the tests that took longest. `TEST=test/open_test.rb` runs one file and `TESTOPTS="--name=/pattern/"` passes options to minitest; both work for the `test:` tasks below as well. |
| `rake test:inline` | The suite, but for the tests of `test/gc_test.rb` and `test/write_gc_test.rb`, with `PARKET_THREADS=0`: every scan decodes, and every file is encoded, on the calling thread. |
| `rake test:threaded` | The suite, but for the same two files, with every scan forced onto decode threads, however small the file, and with a read-ahead budget of one byte so that every thread also waits for room; and with every file written on encoder threads, with one byte of room for rows that are not encoded yet. |
| `rake test:gc` | The suite with `PARKET_GC=stress`: the first scans and writes of every test run under `GC.stress`, up to an allowance per test that `rakelib/test.rake` describes. Takes about five times as long as `rake test`. |
| `rake test:all` | `test`, `test:inline`, `test:threaded` and `test:gc`, one after the other. |
| `rake test:interop` | The tests that read parket's files with DuckDB and pyarrow, which run under [uv](https://docs.astral.sh/uv/) (it fetches both; needs network access the first time). Under `rake test` the same tests run where uv is installed and skip where it is not; here a missing uv is a failure. |
| `rake fixtures` | Regenerates `test/fixtures/gen` and its README. `fixtures:verify` checks the checked-in files against the generator. `fixtures:pyarrow` regenerates `test/fixtures/pyarrow` (needs `uv` and network access). |
| `rake bench`, `rake bench:full` | The benchmark of reading; see [Benchmarks](#benchmarks). `bench:test` tests the harness itself. |
| `rake bench:write`, `rake bench:write:full` | The benchmark of writing; see [Results: writing](#results-writing). |
| `rake bench:guard` | Compares a benchmark run with `benchmark/baseline.json`, and a write run with `benchmark/write_gates.json` first; see [Guarding against regressions](#guarding-against-regressions). `bench:baseline` writes that file from a run. |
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
- The `test/write_*_test.rb` files are the writer's. Among them,
  `write_interop_test.rb` and `write_acceptance_test.rb` read what was
  written with DuckDB and pyarrow, at the versions pinned in
  `test/interop_helper.rb`.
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
