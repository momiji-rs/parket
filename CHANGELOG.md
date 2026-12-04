# Changelog

Parket follows [Semantic Versioning](https://semver.org/). Until 1.0 a minor
release may change the API; the changes are listed here.

## 0.2.2 - 2026-12-04

- `Reader#close`, and the block form of `Parket.open`, now end the scans
  that are still open on the reader. A scan that was abandoned half-read,
  an Enumerator that was asked for a few rows and then dropped, kept its
  decode threads and the file's descriptor after the reader was closed,
  until the garbage collector freed it, and the collector may not for a
  long time: on x86_64 Linux a scan abandoned on the main thread
  outlived every collection. `close` stops the threads, waits for them
  as the end of a scan does (one second at most), and closes the
  descriptor, also for a scan that decodes on the calling thread. Such a
  scan still holds its memory until it is collected: the footer, the
  batch it was in the middle of, and the bytes of a source that is held
  in memory.
- A scan that is waiting for its decode threads when another thread
  closes its reader raises `Parket::ClosedError` at once, and no longer
  when its next batch arrives. What a scan raises after a close, and
  where, is as before: an Enumerator yields the rest of the batch it had
  in hand first.
- A continuation (`callcc`) captured in a handler of a signal while a
  reader raises, and called after the method has raised, no longer ends
  the process (#5). Ruby runs such a handler when the exception has been
  made, and the frame that the continuation brought back freed the
  message of the error a second time, or the path of a file that could
  not be opened: every error of a reader that says more than a fixed
  sentence, `Errno::ENOENT` from `Parket.open` included. The exception
  is now made when nothing of the reader is left on the stack, and the
  frame that comes back raises it again. The writer was changed in this
  way in 0.2.0.
- The same for a continuation captured the first time a process opened
  a file, or wrote one, in an `Object.const_get` that was redefined: it
  made a second reader, or a second writer, of the first, and the
  process ended. The extension no longer looks a class up by name after
  it is loaded.
- A continuation captured where a scan lets signals have their turn,
  between two batches or after waiting for its decode threads, and
  called when the scan has gone on or ended, now raises `RuntimeError:
  scan re-entered through a continuation after it moved on`, as one
  captured in the block of the scan always did (#6). It used to raise
  `Parket::ClosedError` for a reader that was open, or return as if the
  scan had read the file to its end; and called from the block of a
  later batch, it ended the scan in a way that left its decode threads
  running until the reader was closed or collected.

## 0.2.1 - 2026-12-01

- `Column#to_buffer` no longer raises `RuntimeError: scan re-entered
  through a continuation after it moved on` where there was no
  continuation. In 0.2.0 a read whose wait for its decode threads came
  just after a signal arrived, or just after Ruby noted that another
  thread wanted the GVL, took a wait that Ruby did not make for a read
  that was over. It was rare: about one read in ten thousand with a
  signal every 0.2 ms. The read can be repeated. `each_row`, `each_batch`
  and writing were not affected, and neither was 0.1.

## 0.2.0 - 2026-12-01

The write path: `Parket.write`. Reading is as in 0.1, but for the fix
and the three small changes listed at the end.

Writing:

- `Parket.write(destination, schema:)` writes a Parquet file. With a
  block it yields a `Parket::Writer` and returns a `Parket::WrittenFile`
  when the block returns; a block that is left by an exception, `break`,
  `throw`, `return`, a `Timeout` or a kill publishes nothing. Without a
  block it returns the writer, to `close` or to `abort`.
- `Writer#<<` takes one row, `Writer#append_rows` an Array of rows (the
  faster of the two per row), `Writer#append_batch` whole columns, as
  `Reader#each_batch` yields them. A row is an Array or a Hash keyed by
  column name; in a Hash a missing key is `nil` and an unknown key
  raises.
- A schema is a Hash of column name to type, where a type is the text
  `Parket::Field#to_s` prints, with ` not null` for a required column:
  `{ id: "int64 not null", amount: "decimal(12, 2)", paid_at: "timestamp(us, UTC)" }`.
  New for it: `Parket::Schema.new(hash)`, `Parket::Field.parse` and
  `Parket::Schema#to_h`. The schema of a reader is a schema to write.
- Flat columns of these types: booleans, signed and unsigned integers of
  8 to 64 bits, `float32` and `float64`, strings, binary and
  `fixed_binary(n)`, UUIDs, dates, times of day and timestamps in
  milliseconds, microseconds and nanoseconds (instants in UTC or
  wall-clock readings), and decimals of up to 38 digits. Lists, maps and
  structs are not written.
- Values are taken as what they are or refused: nothing is converted
  through `to_s`, a Float or truthiness. A decimal column takes a
  `BigDecimal` or an `Integer` and never a Float, a date column a `Date`
  and never a `Time`, a timestamp column a `Time` in any zone or an
  `ActiveSupport::TimeWithZone`. Two conversions drop digits by rule:
  a `Time` is cut to the unit of its column, towards the past, and a
  Float is rounded to `float32`.
- A value that is refused raises `TypeError`, `RangeError`,
  `EncodingError` or `ArgumentError` extended with `Parket::RowError`,
  which has the `row` and the `column`. The writer stays usable, with
  the rows before that row appended.
- `Parket::Buffer.for(type, bytes, validity: nil)` makes a buffer of
  packed values, and `append_batch` takes it, or the buffer that
  `Column#to_buffer` returned, for a numeric, boolean, date, time or
  timestamp column, without a Ruby object per value.
- Options: `compression:` (zstd at level 1 unless told; snappy, gzip,
  brotli, lz4_raw, uncompressed) and `compression_level:`,
  `row_group_rows:` (131,072) and `row_group_bytes:` (64 MiB of values
  before they are encoded), `statistics:`, `dictionary:` (chosen per
  column chunk by its first values unless told, for all columns or per
  column), `delta:`, `metadata:` with `Writer#metadata` to add to it
  while writing, `threads:` and `fsync:`.
- A path is written under another name beside it and renamed when the
  file is complete, so a reader never finds half a file and a file that
  was there stays until then. A `File` (which has to be empty) is written
  through its descriptor, and any object with `write`, such as a
  `StringIO`, in calls of 4 to 8 MiB; neither of those is atomic.
- Encoding and compression run on threads outside the GVL (`threads:`,
  `Parket.default_threads`). The thread that appends converts with the
  GVL held, releases it while it waits for the encoders, and for a large
  batch of buffers releases it for the whole call. The file is the same
  bytes whatever the thread count and however the rows were appended.
- Memory is bounded by the row group and not by the file: beyond the
  caller's rows a writer holds at most two row groups of values, or one
  and 64 MiB if that is less, and 64 MiB besides (192 MiB with the
  default row groups, for long values that do not compress).
- `WrittenFile` has `path`, `num_rows`, `num_row_groups`, `bytesize`,
  `schema`, `metadata` and `row_groups`, with the statistics of every
  column chunk, so a manifest needs no second look at the file.
- The suite reads what parket writes with DuckDB 2.0.1 and pyarrow
  26.0.1 (`rake test:interop`, and a CI job): every type, under every
  codec, with identical values. Three things about those readers are in
  the README's known limitations: pyarrow 26 ignores the smallest and
  largest value of float columns as arrow-rs 60.2 writes them, DuckDB
  reads four sentinel dates and timestamps as infinities, and DuckDB
  cannot read a millisecond timestamp outside the range of microseconds.

Reading:

- Fixed: a continuation (`callcc`) that was captured in a signal handler
  while a scan waited for its decode threads, and called after the scan
  had ended, made the scan wait again on memory it had freed. In 0.1.0
  and 0.1.1. A scan now has Ruby look at the interrupts of its thread
  after such a wait only, and no longer before it as well; an interrupt
  that is already pending still ends the wait at once.
- `Parket::Schema#to_h` returns the schema as a Hash of column name to
  type text. It used to be `Enumerable#to_h`, which raised; with a block
  it still is.
- `Parket::Schema.new` given an Array of Hashes raises `ArgumentError`,
  with a message that says what a schema is, where it raised `TypeError`.
- `rake test` passes in a shell without a UTF-8 locale (`LANG=C`), where
  it stopped while loading.

## 0.1.1 - 2026-11-29

Precompiled gems. The extension and the API are those of 0.1.0.

- Precompiled gems for `x86_64-linux-gnu` and `aarch64-linux-gnu` (glibc
  2.30 or later), `x86_64-linux-musl` and `aarch64-linux-musl` (Alpine),
  `arm64-darwin` and `x86_64-darwin`, each with a binary for Ruby 3.3, 3.4
  and 4.0. Installing on one of these compiles nothing and needs no Rust.
  The source gem remains for everything else.
- Ruby 4.0, Linux on arm64 and Alpine (musl) are now part of CI; the suite
  passes on all of them without a change to the extension.
- When a precompiled extension cannot be loaded, `require "parket"` keeps
  the dynamic loader's message and says how to compile from source
  instead.
- The extension is built without debug info: on Linux a source install is
  8 MB where it was 40.

## 0.1.0 - 2026-11-29

The first release: the read path. There is no writer yet.

- `Parket.open` reads from a path, a `File`, any `IO`, or a `Pathname`, and
  returns a `Parket::Reader`.
- `Reader#each_row` and `Reader#each_batch` yield rows or column batches as
  hashes or arrays, with `columns:`, `row_groups:`, `offset:` and `limit:`
  pushed down to the decoder, and return Enumerators of exact size without a
  block.
- `Reader#column(name)` gives `to_a` and, for fixed-width columns,
  `to_buffer`: a packed little-endian `Parket::Buffer` with a validity bitmap.
- `Reader#schema`, `Reader#row_groups` and per-chunk statistics as logical
  Ruby values.
- Every Parquet type arrow-rs maps is read, including decimals, INT96 and
  other timestamps, UUID, lists, maps and structs. See the type mapping table
  in the README.
- Decoding runs on threads outside the GVL (`threads:`,
  `Parket.default_threads`); long row groups are split across them.
- Built on the Apache arrow-rs `parquet` crate 60.2. The known limitations,
  several of them upstream, are listed in the README.
