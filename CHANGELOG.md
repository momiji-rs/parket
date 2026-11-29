# Changelog

Parket follows [Semantic Versioning](https://semver.org/). Until 1.0 a minor
release may change the API; the changes are listed here.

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
