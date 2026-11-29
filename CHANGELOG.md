# Changelog

Parket follows [Semantic Versioning](https://semver.org/). Until 1.0 a minor
release may change the API; the changes are listed here.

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
