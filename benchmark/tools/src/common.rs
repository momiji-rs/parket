//! What the shapes and the fixtures share: the generator's names, the
//! labels of `cat`, and the hash every null comes from.

use std::error::Error;

pub type Res<T> = Result<T, Box<dyn Error>>;

/// Written as `created_by` in every file and recorded in the manifest.
/// Bump it whenever a change alters the bytes of every generated file. The
/// test fixtures are checked in under this name, so a bump goes together with
/// regenerating them; a change to a benchmark shape alone bumps `BENCH_DATA`.
pub const GENERATOR: &str = "parket-bench datagen v1";

/// The version of the benchmark shapes, recorded in the manifest beside the
/// generator. Bump it whenever a change alters the bytes of a benchmark file,
/// so stale benchmark data is regenerated instead of silently compared across
/// versions. It is apart from `GENERATOR` because that is also the
/// `created_by` of the checked-in test fixtures, which a change to a
/// benchmark shape must not rewrite.
///
/// 2: the `u64` column of the numeric shape crosses 2^63.
pub const BENCH_DATA: u32 = 2;

/// The five labels of the low-cardinality `cat` column. They match the file
/// parquet-ruby wrote for the first measurements (`benchmark/data/t.parquet`).
pub const CATS: [&str; 5] = ["alpha", "beta", "gamma", "delta", "epsilon"];

/// Stateless splitmix64 of (column, row). The Ruby port is four lines:
///
/// ```ruby
/// M = 0xFFFF_FFFF_FFFF_FFFF
/// def h(col, i)
///   z = (i + col * 0x9E3779B97F4A7C15 + 0x9E3779B97F4A7C15) & M
///   z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M
///   z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M
///   z ^ (z >> 31)
/// end
/// ```
pub fn h(col: u64, i: u64) -> u64 {
    let mut z = i
        .wrapping_add(col.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Opens a file the way parket does: the embedded `ARROW:schema` is ignored,
/// so the Arrow types are the ones derived from the Parquet schema alone.
pub fn open_canonical(
    path: &std::path::Path,
) -> Res<parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder<std::fs::File>> {
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    Ok(ParquetRecordBatchReaderBuilder::try_new_with_options(
        std::fs::File::open(path)?,
        options,
    )?)
}
