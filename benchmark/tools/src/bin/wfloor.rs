//! The arrow-rs floor of the write benchmark: encode arrays that were built
//! before the clock started into a Parquet file, and do nothing else.
//!
//! A parket write cannot be faster than the arrow-rs encode it wraps, so the
//! harness reports parket and parquet-ruby times as ratios to the run here
//! that encodes the same columns with the same properties: the same codec,
//! the same row groups, the same encoding in every column chunk, and arrays
//! of the same lengths handed to the column writers. The last matters as
//! the others do: a column writer fed a whole row group at once cuts its
//! pages and gives up its dictionary at other rows than one fed 16,384 rows
//! at a time, and writes a file of another size.
//!
//! Two runs, as the harness has them:
//!
//! * `like` is what parquet-ruby 0.9.0 always writes: a dictionary in every
//!   column with PLAIN as the fallback, and the row groups the case names
//!   (`--rg-rows`; one group otherwise).
//! * `default` is what `Parket.write` does when it is told nothing: zstd,
//!   row groups of 131,072 rows or 64 MiB of raw values, and per row group
//!   and column a dictionary or the direct encoding, chosen from a sample
//!   of the group's first hand-off.
//!
//! `--like <file>` replaces the rules of either run with what a file's
//! footer says: its row groups, and for each column chunk whether it has a
//! dictionary and which direct encoding it uses. That is how the floor runs
//! under the layout parket really wrote, whatever its rules have become.
//!
//! The rules themselves (the hand-off, the row group, the sample) are
//! written here from the specification of the writer, and not taken from
//! the extension: this binary shares no code with it, so that a mistake in
//! the extension's reading of a rule shows up as a difference between the
//! two files and not as an agreement between two copies.
//!
//! The footer is the writer's too, as far as the specification says what it
//! holds: the root of the schema is named `schema`, there is no
//! `ARROW:schema`, and `--created-by` names the writer the floor stands
//! for. With those, the file of a writer that follows the rules is the
//! floor's file byte for byte, and any other size is a difference in what
//! was written.
//!
//! `--threads 1` encodes on the calling thread, column chunk after column
//! chunk. `--threads K` runs K threads over the (row group, column) tasks
//! of the file, and the calling thread appends each finished row group to
//! the file in order.
//!
//! One call times `File::create` to the footer. Nobody syncs. Each call
//! writes a path of its own, removed outside the clock. A rep is the mean
//! of as many calls as fill `MIN_REP_SECONDS`, after as many untimed ones:
//! the rule of `benchmark/worker.rb` and of the `floor` binary, so that
//! both sides of a ratio are the same statistic of an equally warm process.
//! Each run prints one JSON object on one line of stdout.

use arrow_array::cast::AsArray;
use arrow_array::{make_array, Array, ArrayRef, Decimal128Array, Decimal64Array};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use parket_bench::shapes::{self, Shape};
use parket_bench::Res;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::{
    compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory,
};
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{ColumnPath, TypePtr};
use std::collections::HashSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

const USAGE: &str = "usage:
  wfloor --shape <name> [--rows <n>] [--run like|default] [--codec snappy|zstd|none]
         [--rg-rows <n> | --like <file.parquet>] [--threads <k>]
         [--created-by <text>]
         [--reps <n>] [--warmup <n>] [--out <dir>] [--keep <file.parquet>] [--plan]
  wfloor --list

  --shape    a write shape; --list prints them with their columns
  --rows     another row count than the shape's own
  --run      like:    a dictionary in every column, PLAIN behind it, snappy,
                      one row group unless --rg-rows says otherwise
             default: what Parket.write does untold: zstd, row groups of
                      131,072 rows or 64 MiB raw, the encoding of each column
                      chunk chosen from a sample (the default run)
  --codec    the codec, whatever the run
  --rg-rows  rows per row group
  --like     take the row groups and the encoding of every column chunk from
             this file's footer; it must hold the shape's columns and rows
  --threads  1 encodes on the calling thread (the default); K runs K threads
             over the (row group, column) tasks
  --created-by  what the footer names as the writer: the name of the writer
             the floor stands for, so that the two footers are of one length
  --reps     timed reps (default 5); a rep is the mean of as many calls as
             fill 50 ms
  --warmup   untimed calls before them (default 1); 0 also turns the
             repeating of short writes off
  --out      the directory the timed files are written to and removed from
             (default: the system's temporary directory)
  --keep     write this one file, read it back against the arrays, and keep
             it; nothing is repeated
  --plan     print the row groups and hand-offs, and write nothing";

/// The values of a hand-off: an array of at most this many rows.
const HANDOFF_ROWS: usize = 16_384;
/// A hand-off ends early once it holds this many raw bytes, which is looked
/// at every `GRID_ROWS` rows only.
const HANDOFF_BYTES: usize = 4 << 20;
const GRID_ROWS: usize = 1024;
/// A hand-off ends after the row at which one string or binary column has
/// taken this many bytes of values.
const COLUMN_BYTES: usize = 8 << 20;
/// The row groups of the default run: this many rows, or the hand-off at
/// which the raw bytes of the group reach `ROW_GROUP_BYTES`.
const ROW_GROUP_ROWS: usize = 131_072;
const ROW_GROUP_BYTES: usize = 64 << 20;
/// The rows of a row group's first hand-off that the default run looks at
/// to choose the encoding of a column chunk.
const SAMPLE_ROWS: usize = 8192;
/// A string column keeps its dictionary where the first hand-off of its row
/// group has fewer rows than this.
const MIN_SAMPLE: usize = 4096;

/// A write shorter than this is repeated inside one rep until the rep is
/// this long. `benchmark/cases.rb` and the `floor` binary hold the same
/// four numbers; they have to agree for a ratio to compare like with like.
const MIN_REP_SECONDS: f64 = 0.05;
const MAX_INNER: usize = 10_000;
const CALIBRATION_PASSES: usize = 3;
const REP_LONG_ENOUGH: f64 = 0.8;

/// What the footer names as its writer unless `--created-by` says otherwise.
const CREATED_BY: &str = "parket-bench wfloor";
/// The name of the root of the Parquet schema, as the specification of the
/// writer has it (`schema_root("schema")`), and not arrow-rs's own
/// `arrow_schema`: six bytes of every footer.
const SCHEMA_ROOT: &str = "schema";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Run {
    Like,
    Default,
}

impl Run {
    fn name(self) -> &'static str {
        match self {
            Run::Like => "like",
            Run::Default => "default",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Snappy,
    Zstd,
    None,
}

impl Codec {
    fn parse(name: &str) -> Option<Codec> {
        match name {
            "snappy" => Some(Codec::Snappy),
            "zstd" => Some(Codec::Zstd),
            "none" | "uncompressed" => Some(Codec::None),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Codec::Snappy => "snappy",
            Codec::Zstd => "zstd",
            Codec::None => "none",
        }
    }

    /// zstd at level 1: the level of `Parket.write`, and the only one
    /// parquet-ruby 0.9.0 has.
    fn compression(self) -> Compression {
        match self {
            Codec::Snappy => Compression::SNAPPY,
            Codec::Zstd => Compression::ZSTD(ZstdLevel::try_new(1).expect("level 1 is valid")),
            Codec::None => Compression::UNCOMPRESSED,
        }
    }

    /// Whether a column chunk of a `--like` file was written with it,
    /// whatever its level.
    fn wrote(self, found: Compression) -> bool {
        matches!(
            (self, found),
            (Codec::Snappy, Compression::SNAPPY)
                | (Codec::Zstd, Compression::ZSTD(_))
                | (Codec::None, Compression::UNCOMPRESSED)
        )
    }
}

/// The arrays of a shape, built before any clock starts.
struct Table {
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
    rows: usize,
}

impl Table {
    fn build(shape: &Shape) -> Table {
        let batch = shape.chunk(0, shape.rows);
        let columns = batch.columns().iter().map(without_empty_validity).collect();
        Table {
            schema: batch.schema(),
            columns,
            rows: batch.num_rows(),
        }
    }
}

/// The array without its validity bitmap where no value is null. The
/// generators build every nullable column from options, and a bitmap of
/// all ones makes the writer compute levels from it; a writer that keeps
/// no bitmap until it meets a null hands over none.
fn without_empty_validity(array: &ArrayRef) -> ArrayRef {
    if array.null_count() > 0 || array.nulls().is_none() {
        return array.clone();
    }
    let data = array
        .to_data()
        .into_builder()
        .nulls(None)
        .build()
        .expect("the same data without a bitmap");
    make_array(data)
}

/// What a column adds to the raw bytes of a hand-off.
enum Width {
    Fixed(usize),
    /// The offsets of a string or binary column: its values take the
    /// difference of two of them, and four bytes of offset each.
    Bytes(OffsetBuffer<i32>),
}

struct Measure {
    width: Width,
    /// Where the column is null, if it is anywhere.
    nulls: Option<NullBuffer>,
}

impl Measure {
    fn of(array: &ArrayRef) -> Res<Measure> {
        let width = match array.data_type() {
            // A writer holds a boolean in a byte until the encoder packs it.
            DataType::Boolean => Width::Fixed(1),
            DataType::Utf8 => Width::Bytes(array.as_string::<i32>().offsets().clone()),
            DataType::Binary => Width::Bytes(array.as_binary::<i32>().offsets().clone()),
            DataType::FixedSizeBinary(width) => Width::Fixed(*width as usize),
            other => Width::Fixed(
                other
                    .primitive_width()
                    .ok_or_else(|| format!("wfloor has no hand-off rule for a {other} column"))?,
            ),
        };
        Ok(Measure {
            width,
            nulls: array
                .nulls()
                .filter(|nulls| nulls.null_count() > 0)
                .cloned(),
        })
    }

    /// The bytes of the values of rows `from..to`, for a column of bytes.
    fn value_bytes(&self, from: usize, to: usize) -> Option<usize> {
        match &self.width {
            Width::Fixed(_) => None,
            Width::Bytes(offsets) => Some((offsets[to] - offsets[from]) as usize),
        }
    }

    fn raw(&self, from: usize, to: usize) -> usize {
        let rows = to - from;
        let values = match &self.width {
            Width::Fixed(width) => width * rows,
            Width::Bytes(offsets) => (offsets[to] - offsets[from]) as usize + 4 * rows,
        };
        values
            + if self.null_in(from, to) {
                rows.div_ceil(8)
            } else {
                0
            }
    }

    /// Whether a row of `from..to` is null. The validity of a column is a
    /// bitmap that a writer allocates at the first null it is given, and
    /// what it holds starts anew at every hand-off: so rows count a bit
    /// each from the hand-off's first row once one of them is null, and
    /// nothing in a hand-off without a null, whatever the rest of the
    /// column holds.
    fn null_in(&self, from: usize, to: usize) -> bool {
        self.nulls
            .as_ref()
            .is_some_and(|nulls| nulls.slice(from, to - from).null_count() > 0)
    }
}

fn raw(measures: &[Measure], from: usize, to: usize) -> usize {
    measures.iter().map(|measure| measure.raw(from, to)).sum()
}

/// How many rows the hand-off that starts at row `pos` holds, of at most
/// `cap`: it ends after the first row at which
///
/// * it holds `cap` rows (16,384, or what is left of the row group),
/// * it holds 4 MiB of raw bytes, looked at every 1,024 rows only, or
/// * one column of bytes has taken 8 MiB of values.
///
/// So the boundaries depend on the data alone, and not on how the rows
/// were appended or on how many threads encode them.
fn next_handoff(measures: &[Measure], pos: usize, cap: usize) -> usize {
    let mut rows = cap;
    for measure in measures {
        if measure.value_bytes(pos, pos + rows).unwrap_or(0) < COLUMN_BYTES {
            continue;
        }
        // The first row count at which the column reaches the limit. The
        // bytes only grow with the rows, so it is found by halving.
        let (mut low, mut high) = (1, rows);
        while low < high {
            let middle = (low + high) / 2;
            if measure.value_bytes(pos, pos + middle).unwrap_or(0) >= COLUMN_BYTES {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        rows = low;
    }
    let mut grid = GRID_ROWS;
    while grid < rows {
        if raw(measures, pos, pos + grid) >= HANDOFF_BYTES {
            return grid;
        }
        grid += GRID_ROWS;
    }
    rows
}

/// One row group as the floor writes it.
#[derive(Debug, PartialEq)]
struct Group {
    start: usize,
    rows: usize,
    /// The rows of each array handed to the group's column writers.
    handoffs: Vec<usize>,
    /// Per column, whether its chunk has a dictionary; `None` where that is
    /// chosen from a sample when the chunk is encoded.
    dictionary: Vec<Option<bool>>,
}

/// Where the row groups come from.
enum Limits<'a> {
    /// The row counts of a file (`--like`) or of `--rg-rows`.
    Counts(&'a [usize]),
    /// The rule of the default run.
    Rule { rows: usize, bytes: usize },
}

/// Cuts the rows of a table into row groups and those into hand-offs.
fn cut(measures: &[Measure], total: usize, limits: &Limits, columns: usize) -> Vec<Group> {
    let mut groups = Vec::new();
    let mut pos = 0;
    while pos < total {
        let most = match limits {
            Limits::Counts(counts) => counts[groups.len()],
            Limits::Rule { rows, .. } => (*rows).min(total - pos),
        };
        let start = pos;
        let mut handoffs = Vec::new();
        let mut bytes = 0;
        while pos - start < most {
            let rows = next_handoff(measures, pos, HANDOFF_ROWS.min(most - (pos - start)));
            bytes += raw(measures, pos, pos + rows);
            handoffs.push(rows);
            pos += rows;
            // A group ends at the hand-off that takes it past its bytes.
            if matches!(limits, Limits::Rule { bytes: limit, .. } if bytes >= *limit) {
                break;
            }
        }
        groups.push(Group {
            start,
            rows: pos - start,
            handoffs,
            dictionary: vec![None; columns],
        });
    }
    groups
}

/// `--rg-rows`: groups of `rows` rows, the last one shorter.
fn even_counts(total: usize, rows: usize) -> Vec<usize> {
    let mut counts = vec![rows; total / rows];
    if !total.is_multiple_of(rows) {
        counts.push(total % rows);
    }
    counts
}

// ---------------------------------------------------------------------------
// Encodings
// ---------------------------------------------------------------------------

/// The encoding of a column of the default run that has no dictionary, or
/// whose dictionary grew too large: DELTA_BINARY_PACKED where the file
/// stores an INT32 or INT64, PLAIN for everything else.
fn direct_encoding(data_type: &DataType) -> Encoding {
    match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date32
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _) => Encoding::DELTA_BINARY_PACKED,
        DataType::Decimal128(precision, _) if *precision <= 18 => Encoding::DELTA_BINARY_PACKED,
        _ => Encoding::PLAIN,
    }
}

/// Whether the default run gives a column chunk a dictionary, from the
/// first hand-off of its row group.
///
/// A column of bytes keeps its dictionary unless the hand-off is 4,096 rows
/// or more and at most a tenth of the values looked at repeat an earlier
/// one. A fixed-width column takes one if at most half of the values looked
/// at, every fourth one, are distinct. A boolean never does. The sample is
/// the first 8,192 rows, and a null in it is not a value.
///
/// The 4,096 are rows of the hand-off (the specification's `n`), nulls
/// included, and not the values the sample finds in it: a hand-off of 4,500
/// rows of which a fifth are null is long enough to be looked at.
fn wants_dictionary(first: &ArrayRef) -> bool {
    let rows = first.len().min(SAMPLE_ROWS);
    let bytes = matches!(first.data_type(), DataType::Utf8 | DataType::Binary);
    if bytes && first.len() < MIN_SAMPLE {
        return true;
    }
    match first.data_type() {
        DataType::Boolean => false,
        DataType::Utf8 => {
            let values = first.as_string::<i32>();
            repeats(
                (0..rows)
                    .filter(|row| values.is_valid(*row))
                    .map(|row| values.value(row).as_bytes()),
            )
        }
        DataType::Binary => {
            let values = first.as_binary::<i32>();
            repeats(
                (0..rows)
                    .filter(|row| values.is_valid(*row))
                    .map(|row| values.value(row)),
            )
        }
        other => {
            let Some(width) = fixed_width(other) else {
                return false;
            };
            let data = first.to_data();
            let bytes = data.buffers()[0].as_slice();
            let mut looked_at = 0;
            let mut distinct = HashSet::new();
            for row in (0..rows).step_by(4).filter(|row| first.is_valid(*row)) {
                let at = (data.offset() + row) * width;
                looked_at += 1;
                distinct.insert(&bytes[at..at + width]);
            }
            distinct.len() * 2 <= looked_at
        }
    }
}

fn fixed_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::FixedSizeBinary(width) => Some(*width as usize),
        other => other.primitive_width(),
    }
}

/// True if a sample of byte values earns a dictionary. The scan stops at
/// the repeat that decides it.
fn repeats<'a>(values: impl Iterator<Item = &'a [u8]>) -> bool {
    let values: Vec<&[u8]> = values.collect();
    let allowed = values.len() / 10;
    let mut seen = HashSet::with_capacity(values.len());
    let mut repeated = 0;
    for value in values {
        if !seen.insert(value) {
            repeated += 1;
            if repeated > allowed {
                return true;
            }
        }
    }
    false
}

/// What `--like` takes from a file's footer.
#[derive(Debug)]
struct Like {
    /// The rows of each row group.
    rows: Vec<usize>,
    /// Per row group and column, whether the chunk has a dictionary.
    dictionary: Vec<Vec<bool>>,
    /// Per column, the encoding of its pages that have none.
    direct: Vec<Encoding>,
}

fn read_like(path: &Path, table: &Table, codec: Codec) -> Res<Like> {
    let name = path.display();
    let reader = SerializedFileReader::new(File::open(path).map_err(|e| format!("{name}: {e}"))?)
        .map_err(|e| format!("{name}: {e}"))?;
    let meta = reader.metadata();
    let fields = table.schema.fields();
    let found = meta.file_metadata().num_rows();
    if found != table.rows as i64 {
        return Err(format!(
            "{name} holds {found} rows where the shape has {}",
            table.rows
        )
        .into());
    }
    let leaves = meta.file_metadata().schema_descr().columns();
    let names: Vec<String> = leaves.iter().map(|leaf| leaf.path().string()).collect();
    if names.len() != fields.len() || names.iter().zip(fields).any(|(a, b)| a != b.name()) {
        return Err(format!(
            "{name} holds the columns {} where the shape has {}",
            names.join(", "),
            fields
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
        .into());
    }
    let mut like = Like {
        rows: Vec::new(),
        dictionary: Vec::new(),
        direct: vec![Encoding::PLAIN; fields.len()],
    };
    for group in meta.row_groups() {
        like.rows.push(group.num_rows() as usize);
        let mut dictionary = Vec::with_capacity(fields.len());
        for (index, chunk) in group.columns().iter().enumerate() {
            if !codec.wrote(chunk.compression()) {
                return Err(format!(
                    "{name} is compressed with {:?} where the floor was asked for {}; a floor \
                     under another codec is the floor of another write",
                    chunk.compression(),
                    codec.name()
                )
                .into());
            }
            let encodings: Vec<Encoding> = chunk.encodings().collect();
            dictionary.push(
                chunk.dictionary_page_offset().is_some()
                    || encodings.contains(&Encoding::RLE_DICTIONARY)
                    || encodings.contains(&Encoding::PLAIN_DICTIONARY),
            );
            if encodings.contains(&Encoding::DELTA_BINARY_PACKED) {
                like.direct[index] = Encoding::DELTA_BINARY_PACKED;
            }
        }
        like.dictionary.push(dictionary);
    }
    Ok(like)
}

// ---------------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------------

/// Everything a write needs that does not depend on the call: the row
/// groups with their hand-offs, and the two sets of writer properties.
struct Plan {
    groups: Vec<Group>,
    /// Where the row groups come from: "like", "rg-rows", "rule" or "one".
    layout: &'static str,
    /// How each chunk's encoding is decided: "copied" from a file,
    /// "sampled" by the rule of the default run, or "fixed" by the like run.
    policy: &'static str,
    root: TypePtr,
    /// Dictionary on, the direct encoding behind it.
    with_dictionary: Arc<WriterProperties>,
    /// Dictionary off, the direct encoding.
    without_dictionary: Arc<WriterProperties>,
    threads: usize,
}

impl Plan {
    fn handoffs(&self) -> usize {
        self.groups.iter().map(|group| group.handoffs.len()).sum()
    }

    /// The threads that encode: none but the calling one for `--threads 1`,
    /// and for a file that is one hand-off, which is not worth a thread to
    /// any writer.
    fn workers(&self, columns: usize) -> usize {
        if self.threads <= 1 || self.handoffs() <= 1 {
            0
        } else {
            self.threads.min(self.groups.len() * columns)
        }
    }
}

struct Options {
    run: Run,
    codec: Codec,
    rg_rows: Option<usize>,
    like: Option<PathBuf>,
    threads: usize,
    /// `--created-by`.
    created_by: Option<String>,
}

fn plan(table: &Table, options: &Options) -> Res<Plan> {
    let fields = table.schema.fields();
    let columns = fields.len();
    let measures: Vec<Measure> = table.columns.iter().map(Measure::of).collect::<Res<_>>()?;
    let direct: Vec<Encoding>;
    let (mut groups, layout, policy);
    if let Some(path) = &options.like {
        let like = read_like(path, table, options.codec)?;
        groups = cut(&measures, table.rows, &Limits::Counts(&like.rows), columns);
        for (group, dictionary) in groups.iter_mut().zip(&like.dictionary) {
            group.dictionary = dictionary.iter().map(|flag| Some(*flag)).collect();
        }
        direct = like.direct;
        (layout, policy) = ("like", "copied");
    } else {
        let limits = match (options.rg_rows, options.run) {
            (Some(rows), _) => ("rg-rows", even_counts(table.rows, rows)),
            (None, Run::Like) => ("one", even_counts(table.rows, table.rows.max(1))),
            (None, Run::Default) => ("rule", Vec::new()),
        };
        layout = limits.0;
        groups = match layout {
            "rule" => {
                let rule = Limits::Rule {
                    rows: ROW_GROUP_ROWS,
                    bytes: ROW_GROUP_BYTES,
                };
                cut(&measures, table.rows, &rule, columns)
            }
            _ => cut(&measures, table.rows, &Limits::Counts(&limits.1), columns),
        };
        match options.run {
            Run::Like => {
                // parquet-ruby's fixed setting: arrow-rs's own defaults.
                for group in &mut groups {
                    group.dictionary = fields
                        .iter()
                        .map(|field| Some(field.data_type() != &DataType::Boolean))
                        .collect();
                }
                direct = vec![Encoding::PLAIN; columns];
                policy = "fixed";
            }
            Run::Default => {
                direct = fields
                    .iter()
                    .map(|field| direct_encoding(field.data_type()))
                    .collect();
                policy = "sampled";
            }
        }
    }
    let properties = |dictionary: bool| {
        let mut builder = WriterProperties::builder()
            .set_created_by(options.created_by.clone().unwrap_or(CREATED_BY.to_string()))
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_compression(options.codec.compression());
        for (field, encoding) in fields.iter().zip(&direct) {
            let path = ColumnPath::from(field.name().as_str());
            builder = builder
                .set_column_dictionary_enabled(path.clone(), dictionary)
                .set_column_encoding(path, *encoding);
        }
        Arc::new(builder.build())
    };
    // No `ARROW:schema` goes into the file: the schema is converted here
    // and handed to the file writer, which knows nothing of Arrow.
    let root = ArrowSchemaConverter::new()
        .schema_root(SCHEMA_ROOT)
        .convert(&table.schema)?
        .root_schema_ptr();
    Ok(Plan {
        groups,
        layout,
        policy,
        root,
        with_dictionary: properties(true),
        without_dictionary: properties(false),
        threads: options.threads,
    })
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// The column writers of one row group: one per column from each of the
/// two factories, and `None` once a column has taken its writer.
struct GroupWriters {
    with_dictionary: Vec<Option<ArrowColumnWriter>>,
    without_dictionary: Vec<Option<ArrowColumnWriter>>,
}

struct Factories {
    with_dictionary: ArrowRowGroupWriterFactory,
    without_dictionary: ArrowRowGroupWriterFactory,
}

impl Factories {
    /// Writers are made from a factory only if a column of the group may
    /// use one of them: a group whose encodings are all known and alike
    /// needs one set.
    fn writers(&self, index: usize, group: &Group) -> parquet::errors::Result<GroupWriters> {
        let wanted = |flag: bool| {
            group
                .dictionary
                .iter()
                .any(|known| known.is_none_or(|dictionary| dictionary == flag))
        };
        type Writers = Vec<Option<ArrowColumnWriter>>;
        let from = |factory: &ArrowRowGroupWriterFactory,
                    wanted: bool|
         -> parquet::errors::Result<Writers> {
            if wanted {
                let writers = factory.create_column_writers(index)?;
                Ok(writers.into_iter().map(Some).collect())
            } else {
                Ok(group.dictionary.iter().map(|_| None).collect())
            }
        };
        Ok(GroupWriters {
            with_dictionary: from(&self.with_dictionary, wanted(true))?,
            without_dictionary: from(&self.without_dictionary, wanted(false))?,
        })
    }
}

/// Encodes one column chunk: every hand-off of the group, in order, into
/// the writer its encoding calls for.
fn encode(
    table: &Table,
    group: &Group,
    column: usize,
    with_dictionary: Option<ArrowColumnWriter>,
    without_dictionary: Option<ArrowColumnWriter>,
) -> parquet::errors::Result<ArrowColumnChunk> {
    let field = table.schema.field(column);
    let array = &table.columns[column];
    let mut at = group.start;
    let mut pieces = group.handoffs.iter().map(|rows| {
        let piece = array.slice(at, *rows);
        at += rows;
        piece
    });
    let first = pieces.next().expect("a row group has a hand-off");
    // The sample is taken here, on the thread that encodes and inside the
    // clock: it is work every write of the default run does.
    let dictionary = group.dictionary[column].unwrap_or_else(|| wants_dictionary(&first));
    let (chosen, other) = if dictionary {
        (with_dictionary, without_dictionary)
    } else {
        (without_dictionary, with_dictionary)
    };
    drop(other);
    let mut writer = chosen.expect("the group made a writer for every encoding it may use");
    for piece in std::iter::once(first).chain(pieces) {
        for leaf in compute_leaves(field, &piece)? {
            writer.write(&leaf)?;
        }
    }
    writer.close()
}

/// Writes the table to `path` and returns the footer.
fn write(table: &Table, plan: &Plan, path: &Path) -> Res<ParquetMetaData> {
    let columns = table.columns.len();
    let file = File::create(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut writer =
        SerializedFileWriter::new(file, plan.root.clone(), plan.with_dictionary.clone())?;
    // A factory takes its properties from a file writer, so the second set
    // gets a writer of its own, which writes nothing. A column chunk made
    // under either set is appended to the one real file.
    let sink = SerializedFileWriter::new(
        std::io::sink(),
        plan.root.clone(),
        plan.without_dictionary.clone(),
    )?;
    let factories = Factories {
        with_dictionary: ArrowRowGroupWriterFactory::try_new(&writer, table.schema.clone())?,
        without_dictionary: ArrowRowGroupWriterFactory::try_new(&sink, table.schema.clone())?,
    };
    let workers = plan.workers(columns);
    if workers == 0 {
        for (index, group) in plan.groups.iter().enumerate() {
            let mut writers = factories.writers(index, group)?;
            let mut chunks = Vec::with_capacity(columns);
            for column in 0..columns {
                chunks.push(encode(
                    table,
                    group,
                    column,
                    writers.with_dictionary[column].take(),
                    writers.without_dictionary[column].take(),
                )?);
            }
            let mut row_group = writer.next_row_group()?;
            for chunk in chunks {
                chunk.append_to_row_group(&mut row_group)?;
            }
            row_group.close()?;
        }
    } else {
        write_on_threads(table, plan, &factories, &mut writer, workers)?;
    }
    Ok(writer.close()?)
}

/// What the encoding threads and the calling thread share.
struct Progress {
    /// Per row group, the column chunks that are not encoded yet.
    left: Vec<usize>,
    error: Option<String>,
}

/// `workers` threads take the (row group, column) tasks in file order, and
/// the calling thread appends each row group once its chunks are all there.
fn write_on_threads(
    table: &Table,
    plan: &Plan,
    factories: &Factories,
    writer: &mut SerializedFileWriter<File>,
    workers: usize,
) -> Res<()> {
    let columns = table.columns.len();
    let tasks = plan.groups.len() * columns;
    let next = AtomicUsize::new(0);
    // The writers of a group are made by the thread that reaches the group
    // first, so that no more of them exist than groups are being encoded.
    let writers: Vec<Mutex<Option<GroupWriters>>> =
        plan.groups.iter().map(|_| Mutex::new(None)).collect();
    let chunks: Vec<Mutex<Option<ArrowColumnChunk>>> =
        (0..tasks).map(|_| Mutex::new(None)).collect();
    let progress = Mutex::new(Progress {
        left: vec![columns; plan.groups.len()],
        error: None,
    });
    let finished = Condvar::new();
    let work = || loop {
        let task = next.fetch_add(1, Ordering::Relaxed);
        if task >= tasks || progress.lock().expect("no panic").error.is_some() {
            break;
        }
        let (index, column) = (task / columns, task % columns);
        let group = &plan.groups[index];
        let encoded = (|| {
            let (with_dictionary, without_dictionary) = {
                let mut made = writers[index].lock().expect("no panic");
                if made.is_none() {
                    *made = Some(factories.writers(index, group)?);
                }
                let made = made.as_mut().expect("just made");
                (
                    made.with_dictionary[column].take(),
                    made.without_dictionary[column].take(),
                )
            };
            encode(table, group, column, with_dictionary, without_dictionary)
        })();
        let mut progress = progress.lock().expect("no panic");
        match encoded {
            Ok(chunk) => {
                *chunks[task].lock().expect("no panic") = Some(chunk);
                progress.left[index] -= 1;
            }
            Err(error) => progress.error = Some(error.to_string()),
        }
        finished.notify_all();
    };
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(work);
        }
        for index in 0..plan.groups.len() {
            let mut state = progress.lock().expect("no panic");
            while state.left[index] > 0 && state.error.is_none() {
                state = finished.wait(state).expect("no panic");
            }
            if let Some(error) = &state.error {
                return Err(error.clone().into());
            }
            drop(state);
            let mut row_group = writer.next_row_group()?;
            for column in 0..columns {
                let chunk = chunks[index * columns + column]
                    .lock()
                    .expect("no panic")
                    .take()
                    .expect("every chunk of a finished group is there");
                chunk.append_to_row_group(&mut row_group)?;
            }
            row_group.close()?;
        }
        Ok(())
    })
}

/// Reads `path` back and compares every column with the arrays it was
/// written from. A floor that writes other rows is worse than no floor.
fn verify(path: &Path, table: &Table) -> Res<()> {
    let name = path.display();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        .with_batch_size(65_536)
        .build()?;
    let mut offset = 0;
    for batch in reader {
        let batch = batch?;
        if batch.num_columns() != table.columns.len() {
            return Err(format!("{name}: {} columns read back", batch.num_columns()).into());
        }
        for (index, read) in batch.columns().iter().enumerate() {
            let written = table.columns[index].slice(offset, batch.num_rows());
            if !same_values(&written, read) {
                return Err(format!(
                    "{name}: column {} differs from the arrays in rows {offset}..{}",
                    table.schema.field(index).name(),
                    offset + batch.num_rows()
                )
                .into());
            }
        }
        offset += batch.num_rows();
    }
    if offset != table.rows {
        return Err(format!("{name}: {offset} rows read back of {}", table.rows).into());
    }
    Ok(())
}

/// Equal arrays, where a decimal that was written from 64 bits and reads
/// back in 128, which is how arrow-rs reads every decimal, is the same
/// column.
fn same_values(written: &ArrayRef, read: &ArrayRef) -> bool {
    match (
        written.as_any().downcast_ref::<Decimal64Array>(),
        read.as_any().downcast_ref::<Decimal128Array>(),
    ) {
        (Some(written), Some(read)) => {
            written.precision() == read.precision()
                && written.scale() == read.scale()
                && written.len() == read.len()
                && written
                    .iter()
                    .zip(read.iter())
                    .all(|(a, b)| a.map(i128::from) == b)
        }
        _ => written == read,
    }
}

// ---------------------------------------------------------------------------
// Timing
// ---------------------------------------------------------------------------

/// The paths of the timed files: one per call, in `dir`.
struct Paths {
    dir: PathBuf,
    next: usize,
}

impl Paths {
    fn fresh(&mut self) -> PathBuf {
        self.next += 1;
        self.dir.join(format!(
            "wfloor-{}-{}.parquet",
            std::process::id(),
            self.next
        ))
    }
}

/// What one write left behind, read after the clock stopped.
struct Written {
    bytes: u64,
    meta: ParquetMetaData,
}

/// One timed write to a fresh path, which is removed again outside the
/// clock: replacing a file is another operation than creating one.
fn call(table: &Table, plan: &Plan, paths: &mut Paths) -> Res<(f64, Written)> {
    let path = paths.fresh();
    let start = Instant::now();
    let meta = write(table, plan, &path);
    let seconds = start.elapsed().as_secs_f64();
    let bytes = std::fs::metadata(&path).map(|found| found.len());
    // Removed before an error is returned, so a failed run leaves nothing.
    let _ = std::fs::remove_file(&path);
    Ok((
        seconds,
        Written {
            bytes: bytes?,
            meta: meta?,
        },
    ))
}

/// How many calls of a write that takes `seconds` make one rep.
fn inner_for(seconds: f64) -> usize {
    if seconds >= MIN_REP_SECONDS {
        return 1;
    }
    ((MIN_REP_SECONDS / seconds.max(1e-9)).ceil() as usize).clamp(1, MAX_INNER)
}

/// One rep: the mean seconds of `inner` calls, and what the last one wrote.
fn rep(table: &Table, plan: &Plan, paths: &mut Paths, inner: usize) -> Res<(f64, Written)> {
    let mut total = 0.0;
    let mut last = None;
    for _ in 0..inner {
        let (seconds, written) = call(table, plan, paths)?;
        total += seconds;
        last = Some(written);
    }
    Ok((total / inner as f64, last.expect("inner is at least 1")))
}

struct Timing {
    warmup: usize,
    inner: usize,
    /// The first call of the process, timed or not.
    first: f64,
    times: Vec<f64>,
}

fn time(
    table: &Table,
    plan: &Plan,
    paths: &mut Paths,
    reps: usize,
    warmup: usize,
) -> Res<(Timing, Written)> {
    let mut first = None;
    let mut last = None;
    for _ in 0..warmup {
        let (seconds, _) = call(table, plan, paths)?;
        first.get_or_insert(seconds);
        last = Some(seconds);
    }
    // `--warmup 0` asks for no untimed call at all, so nothing is
    // calibrated and a rep is one call.
    let mut inner = last.map_or(1, inner_for);
    for _ in 0..CALIBRATION_PASSES {
        if inner == 1 {
            break;
        }
        let (mean, _) = rep(table, plan, paths, inner)?;
        if mean * inner as f64 >= REP_LONG_ENOUGH * MIN_REP_SECONDS {
            break;
        }
        inner = inner_for(mean);
    }
    let mut times = Vec::with_capacity(reps);
    let mut written = None;
    for _ in 0..reps {
        let (seconds, wrote) = rep(table, plan, paths, inner)?;
        first.get_or_insert(seconds);
        times.push(seconds);
        written = Some(wrote);
    }
    let timing = Timing {
        warmup,
        inner,
        first: first.expect("--reps is at least 1"),
        times,
    };
    Ok((timing, written.expect("--reps is at least 1")))
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

/// The type of a column as `Parket::Field#to_s` prints it, which is also
/// how a schema is declared to `Parket.write`.
fn type_text(data_type: &DataType) -> String {
    let unit = |unit: &TimeUnit| match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    };
    match data_type {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int32 => "int32".to_string(),
        DataType::Int64 => "int64".to_string(),
        DataType::Float64 => "float64".to_string(),
        DataType::Utf8 => "string".to_string(),
        DataType::Binary => "binary".to_string(),
        DataType::Date32 => "date".to_string(),
        DataType::Decimal64(precision, scale) | DataType::Decimal128(precision, scale) => {
            format!("decimal({precision}, {scale})")
        }
        DataType::Timestamp(by, Some(_)) => format!("timestamp({}, UTC)", unit(by)),
        DataType::Timestamp(by, None) => format!("timestamp({})", unit(by)),
        other => other.to_string(),
    }
}

fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn numbers(values: impl Iterator<Item = usize>) -> String {
    let listed: Vec<String> = values.map(|value| value.to_string()).collect();
    format!("[{}]", listed.join(","))
}

/// The line of `--list` for one shape: its rows and its columns, each as
/// [name, type, nullable]. A column that may be null is declared without
/// `not null`.
fn shape_json(shape: &Shape) -> String {
    let schema = shape.schema();
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| {
            format!(
                "[{},{},{}]",
                json_string(field.name()),
                json_string(&type_text(field.data_type())),
                field.is_nullable()
            )
        })
        .collect();
    format!(
        "{{\"shape\":{},\"kind\":{},\"rows\":{},\"null_pct\":{},\"columns\":[{}]}}",
        json_string(shape.name),
        json_string(shape.kind.name()),
        shape.rows,
        shape.null_pct,
        columns.join(",")
    )
}

/// What the run has in common whether it was timed, kept or only planned.
fn head_json(shape: &Shape, table: &Table, options: &Options, plan: &Plan) -> String {
    format!(
        "\"impl\":\"wfloor\",\"shape\":{},\"kind\":{},\"rows\":{},\"run\":{},\"codec\":{},\
         \"threads\":{},\"workers\":{},\"layout\":{},\"policy\":{},\"row_groups\":{},\
         \"handoffs\":{},\"tasks\":{}",
        json_string(shape.name),
        json_string(shape.kind.name()),
        table.rows,
        json_string(options.run.name()),
        json_string(options.codec.name()),
        plan.threads,
        plan.workers(table.columns.len()),
        json_string(plan.layout),
        json_string(plan.policy),
        numbers(plan.groups.iter().map(|group| group.rows)),
        plan.handoffs(),
        plan.groups.len() * table.columns.len(),
    )
}

/// Per column, in how many row groups its chunk has a dictionary, and the
/// encodings of its pages: what the file itself says was written.
fn columns_json(table: &Table, meta: &ParquetMetaData) -> String {
    let columns: Vec<String> = table
        .schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let chunks = || {
                meta.row_groups()
                    .iter()
                    .map(move |group| group.column(index))
            };
            let dictionary = chunks()
                .filter(|chunk| chunk.dictionary_page_offset().is_some())
                .count();
            let mut encodings: Vec<String> = chunks()
                .flat_map(|chunk| chunk.encodings())
                .map(|encoding| encoding.to_string())
                .collect();
            encodings.sort();
            encodings.dedup();
            let encodings: Vec<String> = encodings.iter().map(|name| json_string(name)).collect();
            format!(
                "{{\"name\":{},\"dictionary_groups\":{dictionary},\"encodings\":[{}]}}",
                json_string(field.name()),
                encodings.join(",")
            )
        })
        .collect();
    format!("[{}]", columns.join(","))
}

fn best_and_median(times: &[f64]) -> (f64, f64) {
    let mut sorted = times.to_vec();
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    let median = if sorted.len().is_multiple_of(2) {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    } else {
        sorted[middle]
    };
    (sorted[0], median)
}

fn result_json(head: &str, table: &Table, written: &Written, timing: &Timing) -> String {
    let (best, median) = best_and_median(&timing.times);
    let listed: Vec<String> = timing.times.iter().map(|t| format!("{t:.9}")).collect();
    format!(
        "{{{head},\"bytes\":{},\"columns\":{},\"warmup\":{},\"inner\":{},\"reps\":{},\
         \"first_s\":{:.9},\"best_s\":{best:.9},\"median_s\":{median:.9},\"times_s\":[{}]}}",
        written.bytes,
        columns_json(table, &written.meta),
        timing.warmup,
        timing.inner,
        timing.times.len(),
        timing.first,
        listed.join(",")
    )
}

/// The line of `--plan`: the hand-offs of every row group, and per column
/// whether its chunk has a dictionary where that is known before the
/// write (`null` where a sample decides).
fn plan_json(head: &str, plan: &Plan) -> String {
    let groups: Vec<String> = plan
        .groups
        .iter()
        .map(|group| {
            let dictionary: Vec<String> = group
                .dictionary
                .iter()
                .map(|known| known.map_or("null".to_string(), |flag| flag.to_string()))
                .collect();
            format!(
                "{{\"start\":{},\"rows\":{},\"handoffs\":{},\"dictionary\":[{}]}}",
                group.start,
                group.rows,
                numbers(group.handoffs.iter().copied()),
                dictionary.join(",")
            )
        })
        .collect();
    format!("{{{head},\"groups\":[{}]}}", groups.join(","))
}

// ---------------------------------------------------------------------------
// The command line
// ---------------------------------------------------------------------------

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("wfloor: {error}");
            ExitCode::FAILURE
        }
    }
}

fn count(option: &str, value: Option<&String>, min: usize) -> Res<usize> {
    value
        .and_then(|text| text.parse::<usize>().ok())
        .filter(|n| *n >= min)
        .ok_or_else(|| format!("{option} takes an integer of at least {min}").into())
}

fn run(args: &[String]) -> Res<()> {
    let mut name = None;
    let mut rows = None;
    let mut run = Run::Default;
    let mut codec = None;
    let mut rg_rows = None;
    let mut like = None;
    let mut threads = 1;
    let mut created_by = None;
    let mut reps = 5;
    let mut warmup = 1;
    let mut out = std::env::temp_dir();
    let mut keep = None;
    let mut explain = false;
    let mut list = false;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--shape" => name = Some(args.next().ok_or("--shape takes a name")?),
            "--rows" => rows = Some(count("--rows", args.next(), 0)?),
            "--run" => {
                run = match args.next().map(String::as_str) {
                    Some("like") => Run::Like,
                    Some("default") => Run::Default,
                    _ => return Err("--run takes like or default".into()),
                }
            }
            "--codec" => {
                codec = Some(
                    args.next()
                        .and_then(|name| Codec::parse(name))
                        .ok_or("--codec takes snappy, zstd or none")?,
                )
            }
            "--rg-rows" => rg_rows = Some(count("--rg-rows", args.next(), 1)?),
            "--like" => like = Some(PathBuf::from(args.next().ok_or("--like takes a path")?)),
            "--threads" => threads = count("--threads", args.next(), 1)?,
            "--created-by" => {
                created_by = Some(args.next().ok_or("--created-by takes a text")?.clone())
            }
            "--reps" => reps = count("--reps", args.next(), 1)?,
            "--warmup" => warmup = count("--warmup", args.next(), 0)?,
            "--out" => out = PathBuf::from(args.next().ok_or("--out takes a directory")?),
            "--keep" => keep = Some(PathBuf::from(args.next().ok_or("--keep takes a path")?)),
            "--plan" => explain = true,
            "--list" => list = true,
            other => return Err(format!("unknown argument {other}\n{USAGE}").into()),
        }
    }
    if list {
        for shape in shapes::write_catalog() {
            println!("{}", shape_json(&shape));
        }
        return Ok(());
    }
    let name = name.ok_or(USAGE)?;
    let mut shape = shapes::write_catalog()
        .into_iter()
        .find(|shape| shape.name == name.as_str())
        .ok_or_else(|| format!("unknown shape {name}; `wfloor --list` prints the shapes"))?;
    if let Some(rows) = rows {
        shape.rows = rows as u64;
    }
    if rg_rows.is_some() && like.is_some() {
        return Err("--rg-rows and --like both say what the row groups are".into());
    }
    let options = Options {
        run,
        // Snappy is parquet-ruby's default and zstd parket's.
        codec: codec.unwrap_or(match run {
            Run::Like => Codec::Snappy,
            Run::Default => Codec::Zstd,
        }),
        rg_rows,
        like,
        threads,
        created_by,
    };

    let table = Table::build(&shape);
    let plan = plan(&table, &options)?;
    let head = head_json(&shape, &table, &options, &plan);
    if explain {
        println!("{}", plan_json(&head, &plan));
        return Ok(());
    }
    if let Some(path) = keep {
        let start = Instant::now();
        let meta = write(&table, &plan, &path)?;
        let seconds = start.elapsed().as_secs_f64();
        verify(&path, &table)?;
        let written = Written {
            bytes: std::fs::metadata(&path)?.len(),
            meta,
        };
        let timing = Timing {
            warmup: 0,
            inner: 1,
            first: seconds,
            times: vec![seconds],
        };
        println!("{}", result_json(&head, &table, &written, &timing));
        return Ok(());
    }
    std::fs::create_dir_all(&out).map_err(|e| format!("{}: {e}", out.display()))?;
    let mut paths = Paths { dir: out, next: 0 };
    let (timing, written) = time(&table, &plan, &mut paths, reps, warmup)?;
    println!("{}", result_json(&head, &table, &written, &timing));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use parket_bench::shapes::Kind;

    fn shape(name: &str, rows: u64) -> Shape {
        let mut shape = shapes::write_catalog()
            .into_iter()
            .find(|shape| shape.name == name)
            .unwrap_or_else(|| panic!("no shape {name}"));
        shape.rows = rows;
        shape
    }

    fn options(run: Run, threads: usize) -> Options {
        Options {
            run,
            codec: match run {
                Run::Like => Codec::Snappy,
                Run::Default => Codec::Zstd,
            },
            rg_rows: None,
            like: None,
            threads,
            created_by: None,
        }
    }

    /// A directory of its own for the files of one test.
    fn scratch(test: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("wfloor-test-{}-{test}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a scratch directory");
        dir
    }

    fn measures(table: &Table) -> Vec<Measure> {
        table
            .columns
            .iter()
            .map(|column| Measure::of(column).expect("a measurable column"))
            .collect()
    }

    fn handoffs(groups: &[Group]) -> Vec<usize> {
        groups
            .iter()
            .flat_map(|group| group.handoffs.clone())
            .collect()
    }

    fn rule() -> Limits<'static> {
        Limits::Rule {
            rows: ROW_GROUP_ROWS,
            bytes: ROW_GROUP_BYTES,
        }
    }

    #[test]
    fn every_write_shape_builds_and_names_its_columns() {
        for mut shape in shapes::write_catalog() {
            shape.rows = shape.rows.min(300);
            let table = Table::build(&shape);
            assert_eq!(table.rows as u64, shape.rows, "{}", shape.name);
            assert!(table.columns.iter().all(|c| c.nulls().is_none()) || shape.null_pct > 0);
            let line = shape_json(&shape);
            assert!(
                line.starts_with(&format!("{{\"shape\":\"{}\"", shape.name)),
                "{line}"
            );
        }
        assert_eq!(
            shape_json(&shape("pay20k", 20_000)),
            "{\"shape\":\"pay20k\",\"kind\":\"pay\",\"rows\":20000,\"null_pct\":0,\"columns\":[\
             [\"id\",\"int64\",false],[\"user_id\",\"int32\",false],[\"state\",\"string\",true],\
             [\"amount\",\"decimal(12, 2)\",true],[\"currency\",\"string\",true],\
             [\"paid_at\",\"timestamp(us, UTC)\",true]]}"
        );
    }

    #[test]
    fn long_values_are_slices_of_the_text_block_behind_their_row_number() {
        let block = shapes::text_block();
        assert_eq!(block.len(), shapes::TEXT_BLOCK_BYTES);
        assert!(block.starts_with(b"k0=v0;k31=v7919;k62=v15838;"));
        let value = shapes::long_text(3, 12_345, shapes::PAYLOAD_BYTES);
        assert_eq!(value.len(), shapes::PAYLOAD_BYTES);
        assert!(value.starts_with(b"12345:"));
        let offset =
            (parket_bench::h(3, 12_345) % (shapes::TEXT_BLOCK_BYTES - 4096) as u64) as usize;
        assert_eq!(&value[6..], &block[offset..offset + 4090]);
    }

    #[test]
    fn a_narrow_table_is_handed_over_16384_rows_at_a_time() {
        let table = Table::build(&shape("base", 40_000));
        let groups = cut(&measures(&table), table.rows, &Limits::Counts(&[40_000]), 5);
        assert_eq!(handoffs(&groups), [16_384, 16_384, 7_232]);
        assert_eq!((groups[0].start, groups[0].rows), (0, 40_000));
    }

    #[test]
    fn a_row_group_ends_a_hand_off() {
        let table = Table::build(&shape("base", 40_000));
        let counts = even_counts(40_000, 15_000);
        assert_eq!(counts, [15_000, 15_000, 10_000]);
        let groups = cut(&measures(&table), table.rows, &Limits::Counts(&counts), 5);
        assert_eq!(handoffs(&groups), [15_000, 15_000, 10_000]);
        assert_eq!(
            groups.iter().map(|g| g.start).collect::<Vec<_>>(),
            [0, 15_000, 30_000]
        );
    }

    /// 200 int64 columns are 1,600 bytes a row: 4 MiB is passed at row
    /// 2,622, and seen at the next multiple of 1,024.
    #[test]
    fn four_mebibytes_end_a_hand_off_on_the_grid() {
        let table = Table::build(&shape("wide", 10_000));
        let groups = cut(&measures(&table), table.rows, &rule(), 200);
        assert_eq!(handoffs(&groups), [3072, 3072, 3072, 784]);
        assert_eq!(groups.len(), 1);
    }

    /// A 4 KiB payload fills 4 MiB within the first 1,024 rows, so the
    /// columns beside it are handed over 1,024 rows at a time; and 16 such
    /// hand-offs are the first to hold 64 MiB, which ends the row group.
    #[test]
    fn fat_rows_cut_hand_offs_and_row_groups_by_bytes() {
        let table = Table::build(&shape("fatrow", 20_000));
        let groups = cut(&measures(&table), table.rows, &rule(), 4);
        assert_eq!(
            groups.iter().map(|g| g.rows).collect::<Vec<_>>(),
            [16_384, 3_616]
        );
        assert_eq!(groups[0].handoffs, [1024; 16]);
        assert_eq!(groups[1].handoffs, [1024, 1024, 1024, 544]);
    }

    /// 100 KiB values: the 82nd is the first to take the column past
    /// 8 MiB, long before the grid is reached.
    #[test]
    fn eight_mebibytes_in_one_column_end_a_hand_off_at_that_row() {
        let table = Table::build(&shape("blob", 200));
        let groups = cut(&measures(&table), table.rows, &Limits::Counts(&[200]), 1);
        assert_eq!(handoffs(&groups), [82, 82, 36]);
    }

    #[test]
    fn the_default_run_cuts_row_groups_of_131072_rows() {
        let table = Table::build(&shape("numeric", 300_000));
        let groups = cut(&measures(&table), table.rows, &rule(), 3);
        assert_eq!(
            groups.iter().map(|g| g.rows).collect::<Vec<_>>(),
            [131_072, 131_072, 37_856]
        );
        assert_eq!(groups[0].handoffs, [16_384; 8]);
    }

    #[test]
    fn a_table_without_rows_has_no_row_group() {
        let table = Table::build(&shape("base", 0));
        assert!(cut(&measures(&table), 0, &rule(), 5).is_empty());
        let dir = scratch("empty");
        let path = dir.join("empty.parquet");
        for run in [Run::Like, Run::Default] {
            let plan = plan(&table, &options(run, 1)).expect("a plan");
            let meta = write(&table, &plan, &path).expect("an empty file");
            assert_eq!(meta.num_row_groups(), 0);
            verify(&path, &table).expect("no rows read back");
        }
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    fn sample(name: &str, rows: u64, column: usize) -> bool {
        let table = Table::build(&shape(name, rows));
        wants_dictionary(&table.columns[column].slice(0, table.rows.min(HANDOFF_ROWS)))
    }

    #[test]
    fn the_sample_keeps_a_dictionary_where_values_repeat() {
        // id, age, score, name, cat of the base shape.
        assert!(!sample("base", 20_000, 0), "a sequence of ids");
        assert!(sample("base", 20_000, 1), "100 ages");
        assert!(!sample("base", 20_000, 2), "distinct floats");
        assert!(!sample("base", 20_000, 3), "distinct names");
        assert!(sample("base", 20_000, 4), "five labels");
        // 20,000 values drawn 8,192 times: more than a tenth are repeats.
        assert!(sample("strmid", 20_000, 0));
        // Fewer than 4,096 rows say too little to give a dictionary up.
        assert!(sample("base", 4_000, 3));
        assert!(!sample("base", 4_096, 3));
        // Rows, not values: of 4,500 rows a fifth are null, and the 3,600
        // names that are left are looked at all the same.
        assert!(!sample("basenull20", 4_500, 3));
        assert!(sample("basenull20", 4_500, 4));
    }

    /// The validity of a column counts from the hand-off's first row once
    /// a row of it is null, and not at all before that.
    #[test]
    fn a_bit_per_row_is_counted_where_a_hand_off_holds_a_null() {
        let plain = Table::build(&shape("base", 2_000));
        let id = Measure::of(&plain.columns[0]).expect("a measure");
        assert_eq!(id.raw(0, 2_000), 16_000, "nullable, and never null");
        let nulls = Table::build(&shape("basenull20", 2_000));
        let column = &nulls.columns[0];
        let first = (0..2_000).find(|row| column.is_null(*row)).expect("a null");
        let id = Measure::of(column).expect("a measure");
        assert_eq!(id.raw(0, first), 8 * first, "no null yet");
        assert_eq!(
            id.raw(0, first + 1),
            8 * (first + 1) + (first + 1).div_ceil(8)
        );
    }

    #[test]
    fn the_footer_names_the_root_and_the_writer_it_is_told() {
        let table = Table::build(&shape("tiny", 100));
        let dir = scratch("footer");
        let path = dir.join("named.parquet");
        let mut asked = options(Run::Default, 1);
        asked.created_by = Some("parket version 9.9.9 (parquet-rs version 1.2.3)".to_string());
        let meta = write(&table, &plan(&table, &asked).expect("a plan"), &path).expect("a file");
        let file = meta.file_metadata();
        assert_eq!(
            file.created_by(),
            Some("parket version 9.9.9 (parquet-rs version 1.2.3)")
        );
        assert_eq!(file.schema_descr().root_schema().name(), "schema");
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    #[test]
    fn the_direct_encoding_is_delta_for_what_is_stored_as_an_integer() {
        let direct = |name: &str| -> Vec<Encoding> {
            let table = Table::build(&shape(name, 10));
            let fields = table.schema.fields();
            fields
                .iter()
                .map(|f| direct_encoding(f.data_type()))
                .collect()
        };
        use Encoding::{DELTA_BINARY_PACKED as DELTA, PLAIN};
        assert_eq!(direct("pay20k"), [DELTA, DELTA, PLAIN, DELTA, PLAIN, DELTA]);
        assert_eq!(direct("base"), [DELTA, DELTA, PLAIN, PLAIN, PLAIN]);
        assert_eq!(direct("temporal"), [DELTA, DELTA, DELTA]);
        assert_eq!(direct("blob"), [PLAIN]);
    }

    /// The chunks of a file, as (dictionary, encodings without the levels').
    fn chunks(meta: &ParquetMetaData, column: usize) -> Vec<(bool, Vec<Encoding>)> {
        meta.row_groups()
            .iter()
            .map(|group| {
                let chunk = group.column(column);
                let mut encodings: Vec<Encoding> = chunk
                    .encodings()
                    .filter(|encoding| *encoding != Encoding::RLE)
                    .collect();
                encodings.sort_by_key(|encoding| encoding.to_string());
                (chunk.dictionary_page_offset().is_some(), encodings)
            })
            .collect()
    }

    /// The first row group of the drift shape holds 16,384 rows of five
    /// values in front of its unique ones, and its sample sees only those;
    /// the second row group is sampled again and gives the dictionary up.
    #[test]
    fn the_default_run_chooses_the_encoding_for_every_row_group() {
        let table = Table::build(&shape("drift", 200_000));
        let dir = scratch("drift");
        let path = dir.join("drift.parquet");
        let plan = plan(&table, &options(Run::Default, 1)).expect("a plan");
        assert_eq!((plan.layout, plan.policy), ("rule", "sampled"));
        let meta = write(&table, &plan, &path).expect("a file");
        verify(&path, &table).expect("the rows read back");
        let found = chunks(&meta, 0);
        assert!(found[0].0, "a dictionary in the first row group");
        assert_eq!(found[1], (false, vec![Encoding::PLAIN]));
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    #[test]
    fn the_default_run_writes_delta_and_zstd_and_the_like_run_dictionaries_and_snappy() {
        let table = Table::build(&shape("pay20k", 20_000));
        let dir = scratch("runs");
        let path = dir.join("pay.parquet");
        let default = plan(&table, &options(Run::Default, 1)).expect("a plan");
        let meta = write(&table, &default, &path).expect("a file");
        verify(&path, &table).expect("the rows read back");
        // id, amount and paid_at never repeat; user_id does not within the
        // sample; state and currency have a handful of values.
        for column in [0, 1, 3, 5] {
            assert_eq!(
                chunks(&meta, column),
                [(false, vec![Encoding::DELTA_BINARY_PACKED])],
                "column {column}"
            );
        }
        for column in [2, 4] {
            assert!(chunks(&meta, column)[0].0, "column {column}");
        }
        let compression = meta.row_group(0).column(0).compression();
        assert!(
            matches!(compression, Compression::ZSTD(_)),
            "{compression:?}"
        );
        assert_eq!(meta.file_metadata().created_by(), Some(CREATED_BY));
        assert!(
            meta.file_metadata().key_value_metadata().is_none(),
            "no ARROW:schema"
        );

        let like = plan(&table, &options(Run::Like, 1)).expect("a plan");
        assert_eq!((like.layout, like.policy), ("one", "fixed"));
        let meta = write(&table, &like, &path).expect("a file");
        verify(&path, &table).expect("the rows read back");
        assert_eq!(meta.num_row_groups(), 1);
        for column in 0..6 {
            assert!(chunks(&meta, column)[0].0, "column {column}");
            assert!(!chunks(&meta, column)[0]
                .1
                .contains(&Encoding::DELTA_BINARY_PACKED));
        }
        assert_eq!(
            meta.row_group(0).column(0).compression(),
            Compression::SNAPPY
        );
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    /// Threads change who encodes a column chunk and nothing about it.
    #[test]
    fn the_file_is_the_same_bytes_on_one_thread_and_on_four() {
        let dir = scratch("threads");
        for (name, rows) in [("base", 300_000), ("basenull20", 150_000), ("wide", 9_000)] {
            let table = Table::build(&shape(name, rows));
            for run in [Run::Like, Run::Default] {
                let serial = dir.join("serial.parquet");
                let pooled = dir.join("pooled.parquet");
                let one = plan(&table, &options(run, 1)).expect("a plan");
                let four = plan(&table, &options(run, 4)).expect("a plan");
                assert_eq!(one.workers(table.columns.len()), 0);
                assert_eq!(four.workers(table.columns.len()), 4);
                write(&table, &one, &serial).expect("a file");
                write(&table, &four, &pooled).expect("a file");
                verify(&pooled, &table).expect("the rows read back");
                assert!(
                    std::fs::read(&serial).expect("bytes")
                        == std::fs::read(&pooled).expect("bytes"),
                    "{name} {run:?}"
                );
            }
        }
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    /// One hand-off is encoded where it is: no writer starts a thread for
    /// a hundred rows.
    #[test]
    fn a_file_of_one_hand_off_is_encoded_on_the_calling_thread() {
        let table = Table::build(&shape("tiny", 100));
        let plan = plan(&table, &options(Run::Default, 4)).expect("a plan");
        assert_eq!((plan.handoffs(), plan.workers(5)), (1, 0));
    }

    /// The default run of the drift shape has row groups of 131,072 rows
    /// and a dictionary in the first of them only. A like run would write
    /// one row group with a dictionary; told to write like that file, it
    /// writes the same bytes.
    #[test]
    fn like_copies_the_row_groups_and_the_encodings_of_a_file() {
        let dir = scratch("like");
        for (name, rows) in [("drift", 300_000), ("pay100k", 100_000)] {
            let table = Table::build(&shape(name, rows));
            let model = dir.join("model.parquet");
            let copy = dir.join("copy.parquet");
            let default = plan(&table, &options(Run::Default, 1)).expect("a plan");
            let written = write(&table, &default, &model).expect("a file");

            let mut asked = options(Run::Like, 4);
            asked.codec = Codec::Zstd;
            asked.like = Some(model.clone());
            let like = plan(&table, &asked).expect("a plan");
            assert_eq!((like.layout, like.policy), ("like", "copied"));
            let rows_of = |groups: &[Group]| groups.iter().map(|g| g.rows).collect::<Vec<_>>();
            assert_eq!(rows_of(&like.groups), rows_of(&default.groups));
            for (index, group) in like.groups.iter().enumerate() {
                let found: Vec<Option<bool>> = (0..table.columns.len())
                    .map(|column| Some(chunks(&written, column)[index].0))
                    .collect();
                assert_eq!(group.dictionary, found, "{name}, row group {index}");
            }
            write(&table, &like, &copy).expect("a file");
            verify(&copy, &table).expect("the rows read back");
            assert!(
                std::fs::read(&model).expect("bytes") == std::fs::read(&copy).expect("bytes"),
                "{name}"
            );
        }
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    #[test]
    fn like_refuses_a_file_of_other_rows_columns_or_codec() {
        let dir = scratch("unlike");
        let model = dir.join("model.parquet");
        let table = Table::build(&shape("base", 5_000));
        let written = plan(&table, &options(Run::Like, 1)).expect("a plan");
        write(&table, &written, &model).expect("a file");
        let like = |name: &str, rows: u64, codec: Codec| {
            let mut asked = options(Run::Like, 1);
            asked.codec = codec;
            asked.like = Some(model.clone());
            plan(&Table::build(&shape(name, rows)), &asked)
                .err()
                .map(|error| error.to_string())
        };
        assert_eq!(like("base", 5_000, Codec::Snappy), None);
        let rows = like("base", 4_999, Codec::Snappy).expect("refused");
        assert!(
            rows.ends_with("holds 5000 rows where the shape has 4999"),
            "{rows}"
        );
        let columns = like("numeric", 5_000, Codec::Snappy).expect("refused");
        assert!(
            columns.ends_with(
                "holds the columns id, age, score, name, cat where the shape has id, age, score"
            ),
            "{columns}"
        );
        let codec = like("base", 5_000, Codec::Zstd).expect("refused");
        assert!(
            codec.contains("is compressed with SNAPPY where the floor was asked for zstd"),
            "{codec}"
        );
        let missing = dir.join("missing.parquet");
        let mut asked = options(Run::Like, 1);
        asked.like = Some(missing);
        assert!(plan(&table, &asked).is_err());
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    /// Hand-offs are part of the layout: the same row groups fed whole
    /// give other pages. This holds the floor to feeding them cut.
    #[test]
    fn the_hand_offs_reach_the_column_writers() {
        let table = Table::build(&shape("strhigh", 300_000));
        let dir = scratch("handoffs");
        let cut_path = dir.join("cut.parquet");
        let whole_path = dir.join("whole.parquet");
        let cut_plan = plan(&table, &options(Run::Like, 1)).expect("a plan");
        let mut whole_plan = plan(&table, &options(Run::Like, 1)).expect("a plan");
        for group in &mut whole_plan.groups {
            group.handoffs = vec![group.rows];
        }
        write(&table, &cut_plan, &cut_path).expect("a file");
        write(&table, &whole_plan, &whole_path).expect("a file");
        verify(&whole_path, &table).expect("the rows read back");
        assert!(cut_plan.handoffs() > 1);
        assert!(
            std::fs::read(&cut_path).expect("bytes") != std::fs::read(&whole_path).expect("bytes")
        );
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    #[test]
    fn the_timed_files_are_removed_and_the_first_call_is_reported() {
        let table = Table::build(&shape("tiny", 100));
        let plan = plan(&table, &options(Run::Default, 1)).expect("a plan");
        let dir = scratch("timing");
        let mut paths = Paths {
            dir: dir.clone(),
            next: 0,
        };
        let (timing, written) = time(&table, &plan, &mut paths, 2, 1).expect("timed");
        assert_eq!(timing.times.len(), 2);
        assert!(
            timing.inner > 1,
            "a write of 100 rows is repeated to fill a rep"
        );
        assert!(timing.first > 0.0);
        assert!(written.bytes > 0);
        assert_eq!(std::fs::read_dir(&dir).expect("the directory").count(), 0);
        let (timing, _) = time(&table, &plan, &mut paths, 2, 0).expect("timed");
        assert_eq!(timing.inner, 1, "no untimed call, no repeating");
        assert_eq!(timing.first, timing.times[0]);
        std::fs::remove_dir_all(dir).expect("scratch removed");
    }

    #[test]
    fn every_kind_of_the_write_catalog_is_a_write_kind() {
        let read = [
            Kind::Numeric,
            Kind::Dict,
            Kind::TemporalDecimal,
            Kind::Nested,
            Kind::Wide,
        ];
        for shape in shapes::write_catalog() {
            assert!(!read.contains(&shape.kind), "{}", shape.name);
        }
        let names: Vec<&str> = shapes::write_catalog().iter().map(|s| s.name).collect();
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), names.len());
    }
}
