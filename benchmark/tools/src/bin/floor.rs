//! The arrow-rs floor of the benchmark: decode a file and drop the batches.
//!
//! A parket scan cannot be faster than the arrow-rs decode it wraps, so the
//! harness reports parket and parquet-ruby times as ratios to the case here
//! that does the same decode. The reader is set up the way parket sets it up:
//! the same parquet features, the embedded `ARROW:schema` ignored, the same
//! batch size, and the same plan. That plan is one reader per selected row
//! group, with the offset and the limit cut per group; a string column whose
//! values are all keys into dictionaries, and repeat, decoded as those keys;
//! and, for more than one thread, a long row group cut into pieces. Nothing
//! is done with a decoded batch except counting its rows.
//!
//! The rules of that plan are parket's, copied here from
//! `ext/parket/src/plan.rs` and `ext/parket/src/pipeline.rs` function by
//! function, each under the name it has there. A floor that plans otherwise
//! is the floor of another scan: with fewer pieces it loses to parket, and
//! with a string column decoded cell by cell where parket decodes keys, it
//! is several times slower than what it is meant to bound. The harness
//! checks what it can see of the agreement (`benchmark/test/plan_test.rb`
//! compares the constants, `run.rb` the batches, the dictionary columns and
//! the decode threads of a run).
//!
//! The I/O is parket's as well: `Positioned` below reads by position
//! (`pread`) through one descriptor, as the `Source` of the extension does.
//! arrow-rs's stock `ChunkReader` for `File` pays a dup, a seek, a read and
//! a close per range, and several threads doing that at once wait for each
//! other in the kernel, so a floor on that reader is not the floor of a
//! parket scan on threads.
//!
//! One call times everything a scan pays for: opening the file, parsing the
//! footer, planning, spawning workers and decoding. A rep is the mean of as
//! many calls as fill `MIN_REP_SECONDS`, after as many untimed ones, which is
//! the rule of `benchmark/worker.rb`: both sides of a ratio are then the same
//! statistic of an equally warm process. Each case prints one JSON object on
//! one line of stdout.

use arrow_schema::{ArrowError, DataType, FieldRef, Schema};
use parket_bench::Res;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy, RowSelector,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::{ConvertedType, Encoding, Type as PhysicalType};
use parquet::column::page::PageReader;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use std::fs::File;
use std::io::{BufReader, Read};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

const USAGE: &str = "usage:
  floor --file <file.parquet> [--case <name>]... [--batch <rows>] [--reps <n>] [--warmup <n>]
        [--no-dictionary] [--plan]
  floor --list

A case is a selection, optionally followed by how it is decoded:
  <selection>               on the calling thread: parket's plan for threads: 0
  <selection>_range_par<N>  parket's plan for threads: N, which cuts a long row
                            group into pieces; range_par<N> is all_range_par<N>
  <selection>_par<N>        one task per row group on up to N threads, uncut
  <selection>_apart...      one scan per column of the selection, one after
                            another, as `column(x).to_buffer` per column is
  open                      open the file and parse the footer, nothing else

Without --case every selection runs on the calling thread, and one the file
cannot serve (a missing column or row group, an offset past the last row)
prints a line with a \"skipped\" reason. A case named with --case must apply
to the file.
  --batch          rows per record batch (default 8192, the each_batch default)
  --reps           timed reps per case (default 5); a rep is the mean of as
                   many calls as fill 50 ms
  --warmup         untimed calls before them (default 1); 0 also turns the
                   repeating of short cases off
  --no-dictionary  decode every string column cell by cell, as parket does
                   with its dictionary hint switched off
  --plan           print how each case would be decoded, and decode nothing:
                   per scan the threads, the columns read as dictionary keys
                   and the tasks as [row group, offset, rows, cut]";

/// What parket's `each_batch` uses unless told otherwise.
const DEFAULT_BATCH_SIZE: usize = 8192;

// What parket's plan is tuned with. Each constant has the name and the value
// it has in `ext/parket/src/plan.rs` or `ext/parket/src/pipeline.rs`, where
// the measurements behind it are written down; `benchmark/test/plan_test.rb`
// fails when one of them is changed there and not here.

/// The fewest rows of a piece of a row group.
const PIECE_ROWS: usize = 131_072;
/// The fewest batches of a piece.
const PIECE_BATCHES: usize = 4;
/// The most pieces one task is cut into.
const MAX_TASK_PIECES: usize = 16;
/// What the data pages of the selected columns have to hold on average, in
/// uncompressed bytes, for their row group to be cut.
const MIN_PAGE_BYTES: u128 = 64 * 1024;
/// How many data pages of a column chunk are looked at to learn that.
const SAMPLE_PAGES: usize = 16;
/// A scan estimated to read at most this many compressed bytes is decoded by
/// the calling thread, whatever `threads:` is.
const INLINE_BYTES: u64 = 128 * 1024;
/// The fewest rows a scan reads, for every top-level column of the file, if
/// it is to ask for dictionaries.
const MIN_ROWS_PER_FIELD: u64 = 64;
/// How often each value of a dictionary has to occur, on average, for its
/// column to be read as keys.
const OCCURRENCES: f64 = 2.0;
/// The most values of a dictionary that are read as keys however few cells
/// repeat one.
const FEW_VALUES: f64 = 1024.0;
/// How many cells of a chunk have to repeat a value for a larger dictionary
/// to be read as keys.
const MANY_REPEATS: f64 = 75_000.0;
/// How much larger a dictionary is taken to be than the width of its
/// compressed keys says.
const KEY_SLACK: f64 = 4.0;

/// A case shorter than this is repeated inside one rep until the rep is this
/// long. `benchmark/cases.rb` holds the same three numbers for the Ruby
/// workers; they have to agree for a ratio to compare like with like.
const MIN_REP_SECONDS: f64 = 0.05;
const MAX_INNER: usize = 10_000;
/// The first call of a process is several times slower than a warm one, so
/// the count it suggests is too low: it is corrected from whole passes, at
/// most this many, until one comes within `REP_LONG_ENOUGH` of the target.
const CALIBRATION_PASSES: usize = 3;
const REP_LONG_ENOUGH: f64 = 0.8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Open the file and parse the footer, but build no reader.
    Open,
    /// On the calling thread, one reader per selected row group, one after
    /// another: parket's plan for `threads: 0`.
    Serial,
    /// One task per selected row group, on up to this many threads. No scan
    /// of parket's is planned like this when a row group is long enough to
    /// cut; it is here to show what the cutting is worth.
    RowGroups(usize),
    /// parket's plan for a reader opened with this many threads: the
    /// calling thread for a scan too small to be worth a thread, one thread
    /// on whole row groups for a count of 1, and past that as many threads
    /// as there are tasks, with long row groups cut into pieces.
    Plan(usize),
}

/// What a case reads: columns and rows.
struct Selection {
    name: &'static str,
    /// Top-level column names; empty reads every column.
    columns: &'static [&'static str],
    row_group: Option<usize>,
    offset: usize,
    limit: Option<usize>,
}

const fn selection(name: &'static str, columns: &'static [&'static str]) -> Selection {
    Selection {
        name,
        columns,
        row_group: None,
        offset: 0,
        limit: None,
    }
}

const ALL: &[&str] = &[];

#[rustfmt::skip] // one selection per line reads as a table
const SELECTIONS: &[Selection] = &[
    selection("all", ALL),
    selection("numeric3", &["id", "age", "score"]),
    selection("age", &["age"]),
    selection("name", &["name"]),
    selection("score", &["score"]),
    selection("id", &["id"]),
    Selection { limit: Some(1000), ..selection("limit_1000", ALL) },
    Selection { offset: 1_000_000, limit: Some(1000), ..selection("offset_1m_limit_1000", ALL) },
    Selection { row_group: Some(15), ..selection("row_group_15", ALL) },
];

/// One line of the floor's output: a selection and how it is decoded.
#[derive(Clone, Debug)]
struct Case {
    name: String,
    /// Top-level column names; empty reads every column.
    columns: &'static [&'static str],
    row_group: Option<usize>,
    offset: usize,
    limit: Option<usize>,
    mode: Mode,
    /// One scan per column, one after another, where `false` is one scan of
    /// all the columns. That is what several `column(x).to_buffer` reads
    /// are, each with a plan of its own: a column whose pages are too short
    /// to be cut stays whole there, where a scan of it beside two columns
    /// with long pages would cut all three.
    apart: bool,
}

fn case(name: &str, columns: &'static [&'static str], mode: Mode) -> Case {
    Case {
        name: name.to_string(),
        columns,
        row_group: None,
        offset: 0,
        limit: None,
        mode,
        apart: false,
    }
}

impl Case {
    /// The case a name stands for, by the grammar in `USAGE`.
    fn named(name: &str) -> Option<Case> {
        if name == "open" {
            return Some(case(name, ALL, Mode::Open));
        }
        // "_range_par" first: it ends in "_par<N>" too.
        let (rest, mode) = if let Some((rest, threads)) = threads_suffix(name, "_range_par") {
            (rest, Mode::Plan(threads))
        } else if let Some(("", threads)) = threads_suffix(name, "range_par") {
            ("all", Mode::Plan(threads))
        } else if let Some((rest, threads)) = threads_suffix(name, "_par") {
            (rest, Mode::RowGroups(threads))
        } else {
            (name, Mode::Serial)
        };
        let (rest, apart) = match rest.strip_suffix("_apart") {
            Some(rest) => (rest, true),
            None => (rest, false),
        };
        let selection = SELECTIONS.iter().find(|selection| selection.name == rest)?;
        Some(Case {
            name: name.to_string(),
            columns: selection.columns,
            row_group: selection.row_group,
            offset: selection.offset,
            limit: selection.limit,
            mode,
            apart,
        })
    }
}

/// `name` split at its last `marker`, if a thread count of at least 1
/// follows it: written in digits alone, as the harness writes it.
fn threads_suffix<'a>(name: &'a str, marker: &str) -> Option<(&'a str, usize)> {
    let (rest, digits) = name.rsplit_once(marker)?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let threads = digits.parse::<usize>().ok()?;
    (threads >= 1).then_some((rest, threads))
}

/// Rows `offset .. offset + limit` of row group `rg`: one reader's share of
/// a scan. Always within one row group: a reader given several fills its
/// batches across their boundaries, which parket never does.
#[derive(Clone, Copy, Debug)]
struct Task {
    rg: usize,
    offset: usize,
    limit: usize,
    cut: Cut,
}

/// Where the rows of a task come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    /// They are what the selection asks of the row group: all of it, or the
    /// part that the offset and the limit leave.
    Asked,
    /// They are one of the pieces such a task was cut into; see `pieces`.
    Piece {
        /// The piece is the last of a row group that is read whole. Its
        /// reader asks for one row more than it has, as parket's does to
        /// find out whether the pages go on past what the footer declares.
        to_the_end: bool,
    },
}

/// What a look at the first data pages of one column chunk found; see
/// `pieces`.
struct Sample {
    /// How many pages were looked at.
    pages: usize,
    /// The rows in them.
    rows: usize,
    /// The rows in the longest of them.
    longest: usize,
    /// Whether they are all the data pages the chunk has.
    whole: bool,
}

/// One scan of a case, resolved against one file's footer.
struct Plan {
    /// The footer, and the Arrow schema the columns are decoded to: the
    /// file's own, except for the columns `hinted` picked.
    meta: ArrowReaderMetadata,
    mask: ProjectionMask,
    batch_size: usize,
    tasks: Vec<Task>,
    /// How many threads decode; 0 decodes on the calling thread.
    workers: usize,
    /// Rows the tasks select in total, from the footer alone.
    rows: usize,
    /// The columns that are decoded as keys into dictionaries.
    dictionary: Vec<String>,
}

#[derive(Clone, Copy, Default)]
struct Counts {
    rows: usize,
    batches: usize,
}

impl Counts {
    fn add(&mut self, other: Counts) {
        self.rows += other.rows;
        self.batches += other.batches;
    }
}

/// A file read by position, as `Source` in `ext/parket/src/source.rs` reads
/// it: one descriptor, `pread`, and the length taken once at open. A clone
/// is another handle on the same descriptor, and no clone moves an offset
/// that another one reads from, so one of these serves every thread.
///
/// What it is worth over the stock reader for `File`, same plans, best of 7
/// reps, in ms:
///
/// | base.parquet                       | stock       | pread      |
/// |------------------------------------|-------------|------------|
/// | all columns, calling thread        | 41.7        | 41.2       |
/// | all columns, 4 / 8 threads         | 17.1 / 14.3 | 15.0 / 9.6 |
/// | id+age+score, calling thread       | 19.9        | 19.8       |
/// | id+age+score, 4 / 8 threads        | 8.8 / 8.2   | 7.6 / 5.1  |
/// | score in 65,536-row batches, 4 / 8 | 3.56 / 2.63 | 3.32 / 2.15 |
/// | 1000 rows from row 1,000,000       | 0.745       | 0.627      |
#[derive(Clone)]
struct Positioned {
    file: Arc<File>,
    len: u64,
}

impl Positioned {
    fn open(path: &Path) -> std::io::Result<Positioned> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Positioned {
            file: Arc::new(file),
            len,
        })
    }
}

impl Length for Positioned {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Positioned {
    type T = BufReader<Sequential>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(Sequential {
            file: Arc::clone(&self.file),
            position: start,
        }))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        let mut buffer = vec![0; length];
        self.file.read_exact_at(&mut buffer, start)?;
        Ok(buffer.into())
    }
}

/// A read position of its own over the shared descriptor.
struct Sequential {
    file: Arc<File>,
    position: u64,
}

impl Read for Sequential {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read_at(buffer, self.position)?;
        self.position += read as u64;
        Ok(read)
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("floor: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Res<()> {
    let mut file = None;
    let mut names = Vec::new();
    let mut batch_size = DEFAULT_BATCH_SIZE;
    let mut reps = 5;
    let mut warmup = 1;
    let mut list = false;
    let mut hint = true;
    let mut explain = false;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" => file = Some(args.next().ok_or("--file takes a path")?),
            "--case" => names.push(args.next().ok_or("--case takes a case name")?),
            "--batch" => batch_size = count("--batch", args.next(), 1)?,
            "--reps" => reps = count("--reps", args.next(), 1)?,
            "--warmup" => warmup = count("--warmup", args.next(), 0)?,
            "--no-dictionary" => hint = false,
            "--plan" => explain = true,
            "--list" => list = true,
            other => return Err(format!("unknown argument {other}\n{USAGE}").into()),
        }
    }
    if list {
        for selection in SELECTIONS {
            println!("{}", selection.name);
        }
        println!("open");
        return Ok(());
    }
    let file = file.ok_or(USAGE)?;
    let path = Path::new(file);

    let sweep = names.is_empty();
    let mut cases = Vec::new();
    for name in &names {
        let found = Case::named(name);
        cases.push(
            found.ok_or_else(|| {
                format!("unknown case {name}; `floor --list` prints the selections")
            })?,
        );
    }
    if sweep {
        let selections = SELECTIONS.iter().map(|selection| selection.name);
        cases.extend(selections.chain(["open"]).filter_map(Case::named));
    }

    // Resolve every case before timing any of them, so a case that was asked
    // for by name and cannot run fails the command before it prints results.
    let opened = Positioned::open(path).map_err(|error| format!("{file}: {error}"))?;
    let meta = load(&opened).map_err(|error| format!("{file}: {error}"))?;
    let mut planned = Vec::new();
    for case in cases {
        let plans = plans(&meta, &opened, &case, batch_size, hint);
        if let (false, Err(reason)) = (sweep, &plans) {
            return Err(format!("case {} does not apply to {file}: {reason}", case.name).into());
        }
        planned.push((case, plans));
    }

    for (case, plans) in planned {
        let plans = match plans {
            Ok(plans) => plans,
            Err(reason) => {
                println!(
                    "{{\"impl\":\"floor\",\"case\":{},\"file\":{},\"skipped\":{}}}",
                    json_string(&case.name),
                    json_string(file),
                    json_string(&reason)
                );
                continue;
            }
        };
        if explain {
            println!("{}", plan_json(file, &case, &plans));
            continue;
        }
        let inner = warm_up(path, &case, batch_size, hint, warmup)?;
        let mut times = Vec::with_capacity(reps);
        let mut counts = Counts::default();
        for _ in 0..reps {
            let (seconds, decoded) = rep(path, &case, batch_size, hint, inner)?;
            times.push(seconds);
            counts = decoded;
        }
        let timing = Timing {
            warmup,
            inner,
            times: &times,
        };
        println!("{}", result_json(file, &case, &plans, counts, &timing));
    }
    Ok(())
}

fn count(option: &str, value: Option<&String>, min: usize) -> Res<usize> {
    value
        .and_then(|text| text.parse::<usize>().ok())
        .filter(|n| *n >= min)
        .ok_or_else(|| format!("{option} takes an integer of at least {min}").into())
}

/// Parses the footer the way parket's open does: types come from the Parquet
/// schema alone, so the floor decodes into the arrays parket converts.
fn load(file: &Positioned) -> Result<ArrowReaderMetadata, ArrowError> {
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    Ok(ArrowReaderMetadata::load(file, options)?)
}

/// The scans of a case on one file, or why the file cannot serve it: one
/// scan of all its columns, or one per column for a case that reads them
/// apart.
fn plans(
    meta: &ArrowReaderMetadata,
    file: &Positioned,
    case: &Case,
    batch_size: usize,
    hint: bool,
) -> Result<Vec<Plan>, String> {
    if !case.apart {
        return Ok(vec![plan(
            meta,
            file,
            case,
            case.columns,
            batch_size,
            hint,
        )?]);
    }
    let fields = meta.schema().fields();
    let every: Vec<&str> = fields.iter().map(|field| field.name().as_str()).collect();
    let names = match case.columns {
        [] => every.as_slice(),
        columns => columns,
    };
    let scan = |name: &&str| plan(meta, file, case, &[*name], batch_size, hint);
    names.iter().map(scan).collect()
}

/// Resolves one scan of a case, of `columns`, against a footer, or says why
/// the file cannot serve it. `file` is what the page headers are read from
/// where the plan has to look at them.
///
/// Everything is checked here because arrow-rs panics on a row group or a
/// column index that is out of range.
fn plan(
    meta: &ArrowReaderMetadata,
    file: &Positioned,
    case: &Case,
    columns: &[&str],
    batch_size: usize,
    hint: bool,
) -> Result<Plan, String> {
    let schema = meta.parquet_schema();
    let footer = meta.metadata();
    let groups = footer.num_row_groups();
    let group_rows = |index: usize| footer.row_group(index).num_rows() as usize;
    let total = footer.file_metadata().num_rows() as usize;

    // The selected top-level columns as schema indices, in output order.
    let roots: Vec<usize> = if columns.is_empty() {
        (0..schema.root_schema().get_fields().len()).collect()
    } else {
        let fields = schema.root_schema().get_fields();
        let mut indices = Vec::with_capacity(columns.len());
        for name in columns {
            let index = fields.iter().position(|field| field.name() == *name);
            indices.push(index.ok_or_else(|| format!("no top-level column named {name}"))?);
        }
        indices
    };
    let mask = if columns.is_empty() {
        ProjectionMask::all()
    } else {
        ProjectionMask::roots(schema, roots.iter().copied())
    };
    let unplanned = |tasks, rows| Plan {
        meta: meta.clone(),
        mask: mask.clone(),
        batch_size,
        tasks,
        workers: 0,
        rows,
        dictionary: Vec::new(),
    };
    if case.mode == Mode::Open {
        return Ok(unplanned(Vec::new(), total));
    }

    let selected = match case.row_group {
        Some(index) if index >= groups => {
            return Err(format!("no row group {index}: the file has {groups}"));
        }
        Some(index) => index..index + 1,
        None => 0..groups,
    };
    let available: usize = selected.clone().map(group_rows).sum();
    // A scan that selects nothing would time the open, not a decode.
    if case.offset > 0 && case.offset >= available {
        return Err(format!(
            "offset {} is past the last of {available} rows",
            case.offset
        ));
    }
    let selected = selected.map(|index| (index, group_rows(index)));
    let (tasks, rows) = split_rows(selected, case.offset, case.limit);

    let leaves = leaves_below(meta, &roots);
    let read = match hint {
        true => hinted(meta, &roots, &leaves, &tasks, rows as u64),
        false => None,
    };
    let dictionary = match &read {
        Some(read) => dictionary_columns(read, &roots),
        None => Vec::new(),
    };
    let read = read.unwrap_or_else(|| meta.clone());

    let (tasks, workers) = match case.mode {
        Mode::Open | Mode::Serial => (tasks, 0),
        Mode::RowGroups(threads) => {
            let workers = threads.min(tasks.len());
            (tasks, workers)
        }
        // `BatchSource::start` of parket's pipeline.
        Mode::Plan(threads) => {
            // A scan with something to read is never estimated at nothing.
            let worthwhile = estimate_bytes(meta, &mask, &tasks).max(1) > INLINE_BYTES;
            if threads == 0 || !worthwhile {
                (tasks, 0)
            } else {
                // A long row group is cut into pieces only for threads to
                // share: one thread would pay for the cutting and gain
                // nothing.
                let cut = (threads > 1)
                    .then(|| {
                        let flat = is_flat(meta, &leaves);
                        let mut source = None;
                        pieces(&read, &tasks, &leaves, flat, batch_size, &mut |rg, leaf| {
                            if source.is_none() {
                                source = Some(Arc::new(file.clone()));
                            }
                            sample_pages(source.as_ref()?, &read, rg, leaf)
                        })
                    })
                    .flatten();
                let tasks = cut.unwrap_or(tasks);
                let workers = threads.min(tasks.len());
                (tasks, workers)
            }
        }
    };

    Ok(Plan {
        meta: read,
        dictionary,
        workers,
        ..unplanned(tasks, rows)
    })
}

/// The tasks of a scan and the rows they select, from (row group, its row
/// count) pairs in scan order. This is `split_rows` of parket's plan: one
/// task per row group, the offset and the limit counted across the groups
/// and cut into per-group ranges, and a group left with no rows dropped. A
/// single reader given the global offset instead would walk every page of
/// the groups before it; parket never opens them.
fn split_rows(
    groups: impl IntoIterator<Item = (usize, usize)>,
    offset: usize,
    limit: Option<usize>,
) -> (Vec<Task>, usize) {
    let mut to_skip = offset;
    let mut to_take = limit.unwrap_or(usize::MAX);
    let mut tasks = Vec::new();
    let mut selected = 0;
    for (rg, rows) in groups {
        if to_take == 0 {
            break;
        }
        let skipped = to_skip.min(rows);
        to_skip -= skipped;
        let taken = (rows - skipped).min(to_take);
        to_take -= taken;
        if taken > 0 {
            tasks.push(Task {
                rg,
                offset: skipped,
                limit: taken,
                cut: Cut::Asked,
            });
            selected += taken;
        }
    }
    (tasks, selected)
}

// ---------------------------------------------------------------------------
// parket's plan. From here to `sample_pages`, every function is the one of
// the same name in `ext/parket/src/plan.rs` (the last one in `pipeline.rs`),
// without what only a binding needs: the error handling for a footer that
// lies, and the test switches. The reasons and the measurements behind each
// rule are written down there and not repeated here.
// ---------------------------------------------------------------------------

/// For each of `roots`, the Parquet leaves below that top-level column: a
/// Parquet schema lists its leaves depth-first, so they are a run of them.
fn leaves_below(meta: &ArrowReaderMetadata, roots: &[usize]) -> Vec<Range<usize>> {
    let schema = meta.parquet_schema();
    let mut held = vec![0usize; schema.root_schema().get_fields().len()];
    for leaf in 0..schema.num_columns() {
        if let Some(count) = held.get_mut(schema.get_column_root_idx(leaf)) {
            *count += 1;
        }
    }
    let mut first = 0;
    let runs: Vec<Range<usize>> = held
        .iter()
        .map(|count| {
            let run = first..first + count;
            first = run.end;
            run
        })
        .collect();
    roots
        .iter()
        .map(|&root| runs.get(root).cloned().unwrap_or(0..0))
        .collect()
}

/// Whether none of the Parquet leaves in `leaves` is repeated. arrow-rs
/// skips a page without decoding it only in such a column, so no plan with
/// a repeated leaf is cut into pieces.
fn is_flat(meta: &ArrowReaderMetadata, leaves: &[Range<usize>]) -> bool {
    let columns = meta.parquet_schema().columns();
    leaves.iter().all(|run| {
        columns
            .get(run.clone())
            .is_some_and(|leaves| leaves.iter().all(|leaf| leaf.max_rep_level() == 0))
    })
}

/// The compressed size of the projected column chunks of every task, scaled
/// by the fraction of the row group the task reads.
fn estimate_bytes(meta: &ArrowReaderMetadata, mask: &ProjectionMask, tasks: &[Task]) -> u64 {
    let leaves = meta.parquet_schema().num_columns();
    let groups = meta.metadata().row_groups();
    let mut total: u128 = 0;
    for task in tasks {
        let Some(group) = groups.get(task.rg) else {
            continue;
        };
        let rows = u128::try_from(group.num_rows()).unwrap_or(0);
        if rows == 0 {
            continue;
        }
        let bytes: u128 = group
            .columns()
            .iter()
            .enumerate()
            .take(leaves)
            .filter(|(leaf, _)| mask.leaf_included(*leaf))
            .map(|(_, chunk)| u128::try_from(chunk.compressed_size()).unwrap_or(0))
            .sum();
        total = total.saturating_add(bytes.saturating_mul(task.limit as u128) / rows);
    }
    u64::try_from(total).unwrap_or(u64::MAX)
}

/// `meta` with a schema that asks arrow-rs to hand over some of the selected
/// string columns as keys into each chunk's dictionary, in place of a copy
/// of the bytes of every cell. `None` if no column is picked.
///
/// A column is picked if it is a top-level string column annotated as UTF-8,
/// every chunk the scan reads says of itself that it has a dictionary page
/// and no data page with another encoding, and its values repeat; and none
/// is picked for a scan of `rows` rows that is too short to earn back what
/// asking costs.
fn hinted(
    meta: &ArrowReaderMetadata,
    roots: &[usize],
    leaves: &[Range<usize>],
    tasks: &[Task],
    rows: u64,
) -> Option<ArrowReaderMetadata> {
    let fields = meta.schema().fields();
    if rows / MIN_ROWS_PER_FIELD < fields.len() as u64 {
        return None;
    }
    let columns = meta.parquet_schema().columns();
    let groups = meta.metadata().row_groups();
    let mut picked = vec![false; fields.len()];
    for (&root, run) in roots.iter().zip(leaves) {
        // A plain column is one leaf; anything else is nested.
        let (true, Some(DataType::Utf8)) = (
            run.len() == 1,
            fields.get(root).map(|field| field.data_type()),
        ) else {
            continue;
        };
        let leaf = run.start;
        let annotated = columns.get(leaf).is_some_and(|column| {
            column.physical_type() == PhysicalType::BYTE_ARRAY
                && column.converted_type() == ConvertedType::UTF8
        });
        let chunks = || {
            tasks.iter().map(move |task| {
                groups
                    .get(task.rg)
                    .and_then(|group| group.columns().get(leaf))
            })
        };
        let worth = annotated
            && chunks().all(|chunk| chunk.is_some_and(dictionary_only))
            && repeats(chunks().flatten());
        if let (true, Some(slot)) = (worth, picked.get_mut(root)) {
            *slot = true;
        }
    }
    if !picked.contains(&true) {
        return None;
    }
    // arrow-rs wants a field for every top-level column, selected or not,
    // each with the name, the nullability and the metadata it derives
    // itself; so every field is the file's own but for its type.
    let asked: Vec<FieldRef> = fields
        .iter()
        .zip(&picked)
        .map(|(field, &picked)| match picked {
            true => Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Utf8),
            ))),
            false => Arc::clone(field),
        })
        .collect();
    let schema = Schema::new_with_metadata(asked, meta.schema().metadata().clone());
    // As the file was opened: its embedded Arrow schema is ignored.
    let options = ArrowReaderOptions::new()
        .with_skip_arrow_metadata(true)
        .with_schema(Arc::new(schema));
    ArrowReaderMetadata::try_new(Arc::clone(meta.metadata()), options).ok()
}

/// The names of the selected columns that `read` decodes as keys into
/// dictionaries, in output order.
fn dictionary_columns(read: &ArrowReaderMetadata, roots: &[usize]) -> Vec<String> {
    let fields = read.schema().fields();
    let selected = roots.iter().filter_map(|&root| fields.get(root));
    selected
        .filter(|field| matches!(field.data_type(), DataType::Dictionary(_, _)))
        .map(|field| field.name().clone())
        .collect()
}

/// Whether a column chunk says that all its values are keys into its
/// dictionary. A chunk without the statistics that say so is taken not to
/// be.
fn dictionary_only(chunk: &ColumnChunkMetaData) -> bool {
    chunk.dictionary_page_offset().is_some()
        && chunk.page_encoding_stats_mask().is_some_and(|pages| {
            pages.is_only(Encoding::RLE_DICTIONARY) || pages.is_only(Encoding::PLAIN_DICTIONARY)
        })
}

/// Whether the values of these column chunks, which are all keys into
/// dictionaries, repeat often enough for reading them as keys to pay: the
/// values occur `OCCURRENCES` times each on average, and either a dictionary
/// holds no more than `FEW_VALUES` of them, or a chunk has `MANY_REPEATS`
/// cells that repeat one.
///
/// The footer does not say how many values a dictionary holds, so this goes
/// by sizes, taken over all the chunks together.
fn repeats<'a>(chunks: impl Iterator<Item = &'a ColumnChunkMetaData>) -> bool {
    // Over the chunks: their bytes before compression, what their values
    // would take written out one after the other, the compressed bytes of
    // their data pages, the cells that are not null, and the chunks.
    let (mut encoded, mut plain, mut pages) = (0u128, 0u128, 0u128);
    let (mut present, mut count) = (0u128, 0u128);
    let mut sized = true;
    for chunk in chunks {
        let cells = u128::try_from(chunk.num_values()).unwrap_or(0);
        let nulls = chunk
            .statistics()
            .and_then(|statistics| statistics.null_count_opt())
            .map_or(0, u128::from);
        let valid = cells.saturating_sub(nulls);
        present += valid;
        count += 1;
        encoded += u128::try_from(chunk.uncompressed_size()).unwrap_or(0);
        match chunk.unencoded_byte_array_data_bytes() {
            // A plain value is its bytes after four bytes of length.
            Some(bytes) => plain += u128::try_from(bytes).unwrap_or(0) + 4 * valid,
            None => sized = false,
        }
        // The dictionary page comes first, and the data pages after it are
        // the rest of the chunk.
        let dictionary = chunk
            .dictionary_page_offset()
            .map_or(0, |at| chunk.data_page_offset().saturating_sub(at));
        let all = u128::try_from(chunk.compressed_size()).unwrap_or(0);
        pages += all.saturating_sub(u128::try_from(dictionary).unwrap_or(0));
    }
    if present == 0 {
        return false;
    }
    // Per chunk: the cells with a value, and an estimate of the values its
    // dictionary holds that errs on the side of more.
    let cells = present as f64 / count as f64;
    let values = if sized {
        cells * encoded.saturating_sub(pages) as f64 / plain as f64
    } else {
        (8.0 * pages as f64 / present as f64).exp2() * KEY_SLACK
    };
    // A NaN, from sizes that make no sense, compares false and so reads as
    // "does not repeat".
    values * OCCURRENCES <= cells && (values <= FEW_VALUES || cells - values >= MANY_REPEATS)
}

/// `tasks` with every task that is long enough cut into consecutive pieces,
/// for several threads to decode one row group. `None` if no task is cut.
///
/// A piece is a whole number of batches, counted from the first row of its
/// task, so the batches of the pieces are the batches of the task.
///
/// `sample` looks at the first pages of a leaf column of a row group, given
/// as (row group, leaf); `None` if it cannot. It is asked only about the
/// first row group that has the rows to be cut, whose pages stand for those
/// of all the others.
fn pieces(
    meta: &ArrowReaderMetadata,
    tasks: &[Task],
    leaves: &[Range<usize>],
    flat: bool,
    batch_size: usize,
    sample: &mut dyn FnMut(usize, usize) -> Option<Sample>,
) -> Option<Vec<Task>> {
    if !flat {
        return None;
    }
    let asked = PIECE_ROWS.max(batch_size.saturating_mul(PIECE_BATCHES));
    let shortest = asked.checked_next_multiple_of(batch_size)?;
    let mut pieces = Vec::new();
    let mut cut = false;
    let mut longest = None;
    for task in tasks {
        let rows = match task.limit / 2 < shortest {
            // Before any page is looked at: most row groups are too short
            // to be cut whatever their pages are like.
            true => None,
            false => longest
                .get_or_insert_with(|| longest_page(meta, task.rg, leaves, sample))
                .and_then(|longest| piece_rows(task.limit, shortest, longest)),
        };
        // A task with less than two pieces' worth of rows stays whole.
        let Some(rows) = rows.filter(|rows| task.limit / 2 >= *rows) else {
            pieces.push(*task);
            continue;
        };
        cut = true;
        let declared = meta.metadata().row_groups().get(task.rg);
        let whole = task.offset == 0
            && declared.is_some_and(|group| group.num_rows() as usize == task.limit);
        let mut done = 0;
        while done < task.limit {
            let limit = rows.min(task.limit - done);
            let last = done + limit == task.limit;
            pieces.push(Task {
                rg: task.rg,
                offset: task.offset + done,
                limit,
                cut: Cut::Piece {
                    to_the_end: whole && last,
                },
            });
            done += limit;
        }
    }
    cut.then_some(pieces)
}

/// The rows of the longest data page of row group `rg`, over the selected
/// columns, each weighted by its bytes. `None` if the pages are too short
/// for the row group to be cut, or cannot be told.
fn longest_page(
    meta: &ArrowReaderMetadata,
    rg: usize,
    leaves: &[Range<usize>],
    sample: &mut dyn FnMut(usize, usize) -> Option<Sample>,
) -> Option<usize> {
    let group = meta.metadata().row_groups().get(rg)?;
    let group_rows = u128::try_from(group.num_rows()).ok()?;
    // Over the selected leaves: their uncompressed bytes, their data pages,
    // and the rows of the longest page of each, weighted by the bytes of
    // its column.
    let (mut bytes, mut pages, mut weighted) = (0u128, 0u128, 0u128);
    for leaf in leaves.iter().flat_map(Range::clone) {
        let chunk = group.columns().get(leaf)?;
        let found = sample(rg, leaf)?;
        if found.pages == 0 || found.rows == 0 {
            return None;
        }
        // The pages after the ones looked at are taken to be like them.
        let count = match found.whole {
            true => found.pages as u128,
            false => (found.pages as u128)
                .saturating_mul(group_rows)
                .div_ceil(found.rows as u128),
        };
        let size = u128::try_from(chunk.uncompressed_size()).unwrap_or(0);
        bytes = bytes.saturating_add(size);
        pages = pages.saturating_add(count);
        weighted = weighted.saturating_add(size.saturating_mul(found.longest as u128));
    }
    if bytes == 0 || bytes < pages.saturating_mul(MIN_PAGE_BYTES) {
        return None;
    }
    usize::try_from(weighted / bytes).ok()
}

/// How long the pieces of a task of `limit` rows are to be: at least
/// `shortest`, no more than `MAX_TASK_PIECES` of them, and twice as long as
/// the longest page, in multiples of the shortest piece.
fn piece_rows(limit: usize, shortest: usize, longest_page: usize) -> Option<usize> {
    shortest
        .max(limit.div_ceil(MAX_TASK_PIECES))
        .max(longest_page.checked_mul(2)?)
        .checked_next_multiple_of(shortest)
}

/// The row counts of the first data pages of leaf column `leaf` of row group
/// `rg`, from their headers. `None` if they cannot be read.
fn sample_pages(
    file: &Arc<Positioned>,
    meta: &ArrowReaderMetadata,
    rg: usize,
    leaf: usize,
) -> Option<Sample> {
    let group = meta.metadata().row_groups().get(rg)?;
    let chunk = group.columns().get(leaf)?;
    let rows = usize::try_from(group.num_rows()).ok()?;
    let mut pages = SerializedPageReader::new(Arc::clone(file), chunk, rows, None).ok()?;
    let mut sample = Sample {
        pages: 0,
        rows: 0,
        longest: 0,
        whole: false,
    };
    loop {
        let Some(page) = pages.peek_next_page().ok()? else {
            sample.whole = true;
            break;
        };
        if !page.is_dict {
            if sample.pages == SAMPLE_PAGES {
                break;
            }
            // Only columns that are not repeated are asked about, where a
            // level is a row. A v1 page states its levels and a v2 page its
            // rows.
            let rows = page.num_rows.or(page.num_levels)?;
            sample.pages += 1;
            sample.rows = sample.rows.saturating_add(rows);
            sample.longest = sample.longest.max(rows);
        }
        pages.skip_next_page().ok()?;
    }
    Some(sample)
}

// ---------------------------------------------------------------------------
// Timing
// ---------------------------------------------------------------------------

/// How many calls of a case that takes `seconds` make one rep.
fn inner_for(seconds: f64) -> usize {
    if seconds >= MIN_REP_SECONDS {
        return 1;
    }
    // The cast saturates, and the clamp bounds it either way.
    ((MIN_REP_SECONDS / seconds.max(1e-9)).ceil() as usize).clamp(1, MAX_INNER)
}

/// Runs the untimed calls and returns how many calls make one rep.
///
/// `--warmup 0` asks for no untimed call at all, so nothing is calibrated
/// and a rep is one call.
fn warm_up(path: &Path, case: &Case, batch_size: usize, hint: bool, warmup: usize) -> Res<usize> {
    let mut last = None;
    for _ in 0..warmup {
        last = Some(call(path, case, batch_size, hint)?.0);
    }
    let Some(seconds) = last else {
        return Ok(1);
    };
    let mut inner = inner_for(seconds);
    for _ in 0..CALIBRATION_PASSES {
        if inner == 1 {
            break;
        }
        // A whole pass at the current count: it warms the process as much as
        // one rep will, and its mean is a warm call's time.
        let (mean, _) = rep(path, case, batch_size, hint, inner)?;
        if mean * inner as f64 >= REP_LONG_ENOUGH * MIN_REP_SECONDS {
            break;
        }
        inner = inner_for(mean);
    }
    Ok(inner)
}

/// One rep: the mean seconds of `inner` calls, and what the last decoded.
fn rep(
    path: &Path,
    case: &Case,
    batch_size: usize,
    hint: bool,
    inner: usize,
) -> Res<(f64, Counts)> {
    let mut total = 0.0;
    let mut counts = Counts::default();
    for _ in 0..inner {
        let (seconds, decoded) = call(path, case, batch_size, hint)?;
        total += seconds;
        counts = decoded;
    }
    Ok((total / inner as f64, counts))
}

/// One timed run of a case: seconds, and what was decoded.
fn call(path: &Path, case: &Case, batch_size: usize, hint: bool) -> Res<(f64, Counts)> {
    let start = Instant::now();
    let file = Positioned::open(path)?;
    let meta = load(&file)?;
    let mut counts = Counts::default();
    if case.mode == Mode::Open {
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, meta);
        counts.rows = builder.metadata().file_metadata().num_rows() as usize;
    } else {
        // Planned and read scan by scan, as the reads of several columns
        // are when each is a call of its own.
        for plan in plans(&meta, &file, case, batch_size, hint)? {
            let decoded = match plan.workers {
                0 => read_serial(&file, &plan)?,
                _ => read_parallel(&file, &plan)?,
            };
            // A floor that decodes the wrong rows is worse than no floor.
            if decoded.rows != plan.rows {
                return Err(format!(
                    "case {} decoded {} rows where the footer promises {}",
                    case.name, decoded.rows, plan.rows
                )
                .into());
            }
            counts.add(decoded);
        }
    }
    Ok((start.elapsed().as_secs_f64(), counts))
}

/// A reader over exactly the rows of `task`, built as `Draining::open` of
/// parket's pipeline builds it.
fn reader(
    file: Positioned,
    plan: &Plan,
    task: &Task,
) -> Result<ParquetRecordBatchReader, ArrowError> {
    let declared = plan.meta.metadata().row_group(task.rg).num_rows() as usize;
    let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, plan.meta.clone())
        .with_row_groups(vec![task.rg])
        .with_projection(plan.mask.clone())
        .with_batch_size(plan.batch_size);
    match task.cut {
        // Left unset for a whole row group: an offset or a limit turns the
        // read into a row selection, which a plain scan does not pay for.
        Cut::Asked => {
            if task.offset != 0 || task.limit != declared {
                builder = builder.with_offset(task.offset).with_limit(task.limit);
            }
        }
        // The selection that an offset and a limit turn into, given as such
        // because parket gives it so: the last piece of a row group asks for
        // one row more than it has, and the selection is always read as the
        // skip and the run that it is, never through a mask.
        Cut::Piece { to_the_end } => {
            let rows = task.limit + usize::from(to_the_end);
            let selection = vec![RowSelector::skip(task.offset), RowSelector::select(rows)];
            builder = builder
                .with_row_selection(RowSelection::from(selection))
                .with_row_selection_policy(RowSelectionPolicy::Selectors);
        }
    }
    Ok(builder.build()?)
}

fn read(file: Positioned, plan: &Plan, task: &Task) -> Result<Counts, ArrowError> {
    let mut counts = Counts::default();
    for batch in reader(file, plan, task)? {
        counts.rows += batch?.num_rows();
        counts.batches += 1;
    }
    Ok(counts)
}

/// The tasks one after another, on the calling thread.
fn read_serial(file: &Positioned, plan: &Plan) -> Result<Counts, ArrowError> {
    let mut done = Counts::default();
    for task in &plan.tasks {
        done.add(read(file.clone(), plan, task)?);
    }
    Ok(done)
}

/// Workers claim tasks in order and drop what they decode. Handing batches to
/// a consumer in task order is the binding's cost, not the decoder's.
fn read_parallel(file: &Positioned, plan: &Plan) -> Result<Counts, ArrowError> {
    let next = AtomicUsize::new(0);
    let worker = || -> Result<Counts, ArrowError> {
        let mut done = Counts::default();
        while let Some(task) = plan.tasks.get(next.fetch_add(1, Ordering::Relaxed)) {
            // One descriptor for every worker: a read by position moves no
            // offset that another reader depends on.
            done.add(read(file.clone(), plan, task)?);
        }
        Ok(done)
    };
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..plan.workers).map(|_| scope.spawn(worker)).collect();
        let mut total = Counts::default();
        for handle in workers {
            let done = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            total.add(done?);
        }
        Ok(total)
    })
}

/// How a case was timed: `times` holds one mean of `inner` calls per rep.
struct Timing<'a> {
    warmup: usize,
    inner: usize,
    times: &'a [f64],
}

/// The line of one case. `plans` are its scans as they were planned before
/// the timing, which is how every call plans them again.
///
/// `threads` is the count the case names, as `threads:` of `Parket.open`
/// (0 for a case that names none), and `workers` the most threads a scan of
/// it decodes on, 0 being the calling thread. `tasks` are counted over all
/// the scans, as `rows` and `batches` are.
fn result_json(file: &str, case: &Case, plans: &[Plan], counts: Counts, timing: &Timing) -> String {
    let times = timing.times;
    let strings = |names: &mut dyn Iterator<Item = &str>| {
        let names: Vec<String> = names.map(json_string).collect();
        format!("[{}]", names.join(","))
    };
    let columns = match case.columns {
        [] => "null".to_string(),
        columns => strings(&mut columns.iter().copied()),
    };
    let threads = match case.mode {
        Mode::Open | Mode::Serial => 0,
        Mode::RowGroups(threads) | Mode::Plan(threads) => threads,
    };
    let dictionary = plans.iter().flat_map(|plan| &plan.dictionary);
    let (best, median) = best_and_median(times);
    let listed: Vec<String> = times.iter().map(|t| format!("{t:.9}")).collect();
    format!(
        "{{\"impl\":\"floor\",\"case\":{},\"file\":{},\"columns\":{},\"batch_size\":{},\
         \"threads\":{},\"workers\":{},\"scans\":{},\"tasks\":{},\"dictionary\":{},\
         \"rows\":{},\"batches\":{},\"warmup\":{},\"inner\":{},\
         \"reps\":{},\"best_s\":{:.9},\"median_s\":{:.9},\"times_s\":[{}]}}",
        json_string(&case.name),
        json_string(file),
        columns,
        plans.first().map_or(0, |plan| plan.batch_size),
        threads,
        plans.iter().map(|plan| plan.workers).max().unwrap_or(0),
        plans.len(),
        plans.iter().map(|plan| plan.tasks.len()).sum::<usize>(),
        strings(&mut dictionary.map(String::as_str)),
        counts.rows,
        counts.batches,
        timing.warmup,
        timing.inner,
        times.len(),
        best,
        median,
        listed.join(",")
    )
}

/// The line `--plan` prints for a case: its scans, each with the threads it
/// decodes on, the columns it reads as dictionary keys, and its tasks as
/// [row group, offset, rows, cut]. The cut is "asked" for what the selection
/// asks of a row group, "piece" for a piece of that, and "end" for the piece
/// that looks past the end of its row group.
fn plan_json(file: &str, case: &Case, plans: &[Plan]) -> String {
    let scan = |plan: &Plan| {
        let task = |task: &Task| {
            let cut = match task.cut {
                Cut::Asked => "asked",
                Cut::Piece { to_the_end: false } => "piece",
                Cut::Piece { to_the_end: true } => "end",
            };
            format!("[{},{},{},\"{cut}\"]", task.rg, task.offset, task.limit)
        };
        let tasks: Vec<String> = plan.tasks.iter().map(task).collect();
        let dictionary: Vec<String> = plan
            .dictionary
            .iter()
            .map(|name| json_string(name))
            .collect();
        format!(
            "{{\"batch_size\":{},\"workers\":{},\"dictionary\":[{}],\"tasks\":[{}]}}",
            plan.batch_size,
            plan.workers,
            dictionary.join(","),
            tasks.join(",")
        )
    };
    let scans: Vec<String> = plans.iter().map(scan).collect();
    format!(
        "{{\"impl\":\"floor\",\"case\":{},\"file\":{},\"scans\":[{}]}}",
        json_string(&case.name),
        json_string(file),
        scans.join(",")
    )
}

/// `times` holds at least one rep; `--reps` rejects 0.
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, RecordBatchReader};
    use parket_bench::shapes::{Codec, Kind, Shape, Suite};
    use std::path::PathBuf;

    /// A generated file, removed when the test ends.
    struct Generated {
        path: PathBuf,
        file: Positioned,
        meta: ArrowReaderMetadata,
    }

    /// A task as (row group, offset, limit): the limit is `None` for a row
    /// group that is read whole, with no row selection.
    type Triple = (Option<usize>, usize, Option<usize>);

    impl Generated {
        fn new(name: &'static str, kind: Kind, rows: u64, group_rows: Option<usize>) -> Generated {
            Generated::with_nulls(name, kind, rows, group_rows, 0)
        }

        /// As `new`, with `null_pct` percent of the cells of every nullable
        /// column null.
        fn with_nulls(
            name: &'static str,
            kind: Kind,
            rows: u64,
            group_rows: Option<usize>,
            null_pct: u64,
        ) -> Generated {
            let shape = Shape {
                name,
                suite: Suite::Quick,
                kind,
                rows,
                row_group_rows: group_rows,
                codec: Codec::Snappy,
                null_pct,
            };
            let file = format!("parket-floor-{}-{name}.parquet", std::process::id());
            let path = std::env::temp_dir().join(file);
            shape.write_to(&path).unwrap();
            let file = Positioned::open(&path).unwrap();
            let meta = load(&file).unwrap();
            Generated { path, file, meta }
        }

        /// The one scan of a case that reads its columns together.
        fn plan(&self, case: &Case, batch_size: usize) -> Plan {
            plan(&self.meta, &self.file, case, case.columns, batch_size, true).unwrap()
        }

        fn refusal(&self, case: &Case) -> Option<String> {
            plan(&self.meta, &self.file, case, case.columns, 8192, true).err()
        }

        fn tasks(&self, case: &Case, batch_size: usize) -> Vec<Triple> {
            let plan = self.plan(case, batch_size);
            let declared = |rg: usize| self.meta.metadata().row_group(rg).num_rows() as usize;
            let triple = |task: &Task| {
                let whole =
                    task.cut == Cut::Asked && task.offset == 0 && task.limit == declared(task.rg);
                (Some(task.rg), task.offset, (!whole).then_some(task.limit))
            };
            plan.tasks.iter().map(triple).collect()
        }

        /// How each task of a case came about.
        fn cuts(&self, case: &Case, batch_size: usize) -> Vec<Cut> {
            let plan = self.plan(case, batch_size);
            plan.tasks.iter().map(|task| task.cut).collect()
        }

        fn readers(&self, case: &Case) -> Vec<ParquetRecordBatchReader> {
            let plan = self.plan(case, 8192);
            let open = |task| reader(self.file.clone(), &plan, task).unwrap();
            plan.tasks.iter().map(open).collect()
        }

        /// The `id` cells a case decodes, in task order. In the base shape
        /// `id` is the row index, so they name the rows that were read.
        fn ids(&self, case: &Case) -> Vec<i64> {
            let mut ids = Vec::new();
            for batch in self.readers(case).into_iter().flatten() {
                let batch = batch.unwrap();
                let column = batch.column_by_name("id").unwrap();
                ids.extend_from_slice(column.as_primitive::<Int64Type>().values());
            }
            ids
        }

        fn column_names(&self, case: &Case) -> Vec<String> {
            let schema = self.readers(case)[0].schema();
            schema.fields().iter().map(|f| f.name().clone()).collect()
        }

        /// What one call of a case decodes, as (rows, batches).
        fn decoded(&self, case: &Case, batch_size: usize) -> (usize, usize) {
            let (_, counts) = call(&self.path, case, batch_size, true).unwrap();
            (counts.rows, counts.batches)
        }
    }

    impl Drop for Generated {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn named(name: &str) -> Case {
        Case::named(name).unwrap()
    }

    const WHOLE: Cut = Cut::Asked;
    const PIECE: Cut = Cut::Piece { to_the_end: false };
    const LAST_PIECE: Cut = Cut::Piece { to_the_end: true };

    #[test]
    fn a_name_is_a_selection_and_how_it_is_decoded() {
        let parts = |name: &str| {
            let case = Case::named(name)?;
            Some((case.columns.to_vec(), case.mode, case.apart))
        };
        let numeric3 = vec!["id", "age", "score"];
        assert_eq!(parts("all"), Some((vec![], Mode::Serial, false)));
        assert_eq!(parts("open"), Some((vec![], Mode::Open, false)));
        assert_eq!(parts("range_par4"), Some((vec![], Mode::Plan(4), false)));
        assert_eq!(
            parts("all_range_par4"),
            Some((vec![], Mode::Plan(4), false))
        );
        assert_eq!(parts("all_par8"), Some((vec![], Mode::RowGroups(8), false)));
        assert_eq!(
            parts("numeric3_range_par12"),
            Some((numeric3.clone(), Mode::Plan(12), false))
        );
        assert_eq!(
            parts("numeric3_par2"),
            Some((numeric3.clone(), Mode::RowGroups(2), false))
        );
        assert_eq!(
            parts("numeric3_apart"),
            Some((numeric3.clone(), Mode::Serial, true))
        );
        assert_eq!(
            parts("numeric3_apart_range_par4"),
            Some((numeric3, Mode::Plan(4), true))
        );
        assert_eq!(
            parts("all_apart_range_par1"),
            Some((vec![], Mode::Plan(1), true))
        );
        assert_eq!(
            parts("age_range_par1"),
            Some((vec!["age"], Mode::Plan(1), false))
        );
        let window = named("offset_1m_limit_1000_range_par4");
        assert_eq!(
            (window.offset, window.limit, window.mode),
            (1_000_000, Some(1000), Mode::Plan(4))
        );
        let group = named("row_group_15_range_par4");
        assert_eq!((group.row_group, group.mode), (Some(15), Mode::Plan(4)));
        // No selection of that name, no thread count, or not a count.
        for name in [
            "nope",
            "nope_range_par4",
            "all_range_par",
            "all_par",
            "all_par0",
            "range_par0",
            "all_range_par+4",
            "all_par4x",
            "open_par4",
            "open_range_par4",
            "_range_par4",
            "apart",
            "all_range_par4_apart",
            "",
        ] {
            assert!(Case::named(name).is_none(), "{name:?} names a case");
        }
        // Every selection has a name of its own, and runs under it.
        for selection in SELECTIONS {
            assert_eq!(named(selection.name).name, selection.name);
        }
    }

    #[test]
    fn range_tasks_tile_each_row_group() {
        let file = Generated::new("ranges", Kind::Base, 600_000, Some(300_000));
        let case = named("range_par4");
        assert_eq!(
            file.tasks(&case, 8192),
            [
                (Some(0), 0, Some(131_072)),
                (Some(0), 131_072, Some(131_072)),
                (Some(0), 262_144, Some(37_856)),
                (Some(1), 0, Some(131_072)),
                (Some(1), 131_072, Some(131_072)),
                (Some(1), 262_144, Some(37_856)),
            ]
        );
        // The last piece of a row group is the one that looks past its end.
        assert_eq!(
            file.cuts(&case, 8192),
            [PIECE, PIECE, LAST_PIECE, PIECE, PIECE, LAST_PIECE]
        );
        assert_eq!(file.plan(&case, 8192).workers, 4);
        assert_eq!(file.ids(&case), (0..600_000).collect::<Vec<i64>>());
        // Per row group: 16 + 16 full batches and 37,856 rows in 5 more.
        assert_eq!(file.decoded(&case, 8192), (600_000, 74));
    }

    #[test]
    fn a_row_group_shorter_than_two_ranges_stays_whole() {
        let file = Generated::new("whole", Kind::Base, 600_000, Some(300_000));
        // 4 batches of 65,536 make a 262,144-row piece; a group holds
        // 300,000, which is less than two of them.
        assert_eq!(
            file.tasks(&named("range_par8"), 65_536),
            [(Some(0), 0, None), (Some(1), 0, None)]
        );
        assert_eq!(file.cuts(&named("range_par8"), 65_536), [WHOLE, WHOLE]);
        let case = named("all_par4");
        assert_eq!(
            file.tasks(&case, 8192),
            [(Some(0), 0, None), (Some(1), 0, None)]
        );
        assert_eq!(file.ids(&case), (0..600_000).collect::<Vec<i64>>());
        // 300,000 rows are 36 full batches and one of 5,088, per row group.
        assert_eq!(file.decoded(&case, 8192), (600_000, 74));
    }

    #[test]
    fn a_projected_parallel_case_decodes_its_columns_on_the_tasks_of_its_mode() {
        let file = Generated::new("projected", Kind::Base, 600_000, Some(300_000));
        let groups = [(Some(0), 0, None), (Some(1), 0, None)];
        let ranges = [
            (Some(0), 0, Some(131_072)),
            (Some(0), 131_072, Some(131_072)),
            (Some(0), 262_144, Some(37_856)),
            (Some(1), 0, Some(131_072)),
            (Some(1), 131_072, Some(131_072)),
            (Some(1), 262_144, Some(37_856)),
        ];
        // The threads a case names, and the threads that decode: no more
        // than there are tasks.
        let cases: [(&str, Mode, usize, &[&str]); 8] = [
            (
                "numeric3_par4",
                Mode::RowGroups(4),
                2,
                &["id", "age", "score"],
            ),
            (
                "numeric3_par8",
                Mode::RowGroups(8),
                2,
                &["id", "age", "score"],
            ),
            (
                "numeric3_range_par4",
                Mode::Plan(4),
                4,
                &["id", "age", "score"],
            ),
            (
                "numeric3_range_par8",
                Mode::Plan(8),
                6,
                &["id", "age", "score"],
            ),
            ("score_par4", Mode::RowGroups(4), 2, &["score"]),
            ("score_par8", Mode::RowGroups(8), 2, &["score"]),
            ("score_range_par4", Mode::Plan(4), 4, &["score"]),
            ("score_range_par8", Mode::Plan(8), 6, &["score"]),
        ];
        for (name, mode, workers, columns) in cases {
            let case = named(name);
            assert_eq!(case.mode, mode, "{name}");
            assert_eq!(file.plan(&case, 8192).workers, workers, "{name}");
            assert_eq!(file.column_names(&case), columns, "{name}");
            if name.contains("range") {
                assert_eq!(file.tasks(&case, 8192), ranges, "{name}");
            } else {
                assert_eq!(file.tasks(&case, 8192), groups, "{name}");
            }
            assert_eq!(file.decoded(&case, 8192), (600_000, 74), "{name}");
        }
        // The rows of a projected range plan, in task order.
        assert_eq!(
            file.ids(&named("numeric3_range_par4")),
            (0..600_000).collect::<Vec<i64>>()
        );
        // A buffer read asks for 65,536-row batches, which makes a piece
        // 262,144 rows: a 300,000-row group is then left whole.
        assert_eq!(file.tasks(&named("score_range_par4"), 65_536), groups);
    }

    #[test]
    fn a_plan_with_a_repeated_leaf_is_not_split() {
        // One 300,000-row group: long enough to split if its leaves were flat.
        let file = Generated::new("nested", Kind::Nested, 300_000, None);
        assert_eq!(file.tasks(&named("range_par4"), 8192), [(Some(0), 0, None)]);
    }

    /// The base shape of the benchmark: two million rows in one row group.
    /// Its pages hold 20,000 to 30,000 rows, so a piece of 131,072 rows is
    /// more than twice a page, and sixteen of them cover the row group.
    #[test]
    fn one_long_row_group_is_cut_into_the_pieces_parket_cuts_it_into() {
        let file = Generated::new("long", Kind::Base, 2_000_000, None);
        let pieces = |rows: usize, count: usize| -> Vec<Triple> {
            let piece = |index: usize| {
                let offset = index * rows;
                (Some(0), offset, Some(rows.min(2_000_000 - offset)))
            };
            (0..count).map(piece).collect()
        };
        let sixteen = pieces(131_072, 16);
        assert_eq!(sixteen[15], (Some(0), 1_966_080, Some(33_920)));
        // For batches of 8192 rows, whatever the count past one thread.
        for name in [
            "range_par4",
            "range_par8",
            "range_par2",
            "numeric3_range_par4",
        ] {
            assert_eq!(file.tasks(&named(name), 8192), sixteen, "{name}");
        }
        assert_eq!(file.plan(&named("range_par4"), 8192).workers, 4);
        assert_eq!(file.plan(&named("range_par8"), 8192).workers, 8);
        let mut cuts = vec![PIECE; 15];
        cuts.push(LAST_PIECE);
        assert_eq!(file.cuts(&named("range_par4"), 8192), cuts);
        // 15 pieces of 16 batches, and 33,920 rows in 5 more: the batches of
        // the row group read whole, 244 full ones and one of 1,152.
        assert_eq!(file.decoded(&named("range_par4"), 8192), (2_000_000, 245));
        assert_eq!(file.decoded(&named("all"), 8192), (2_000_000, 245));
        assert_eq!(
            file.ids(&named("range_par4")),
            (0..2_000_000).collect::<Vec<i64>>()
        );

        // A buffer read asks for 65,536 rows at a time, and a piece is four
        // batches: eight pieces of 262,144 rows.
        let eight = pieces(262_144, 8);
        assert_eq!(eight[7], (Some(0), 1_835_008, Some(164_992)));
        assert_eq!(file.tasks(&named("score_range_par8"), 65_536), eight);
        assert_eq!(file.plan(&named("score_range_par8"), 65_536).workers, 8);
        assert_eq!(
            file.decoded(&named("score_range_par8"), 65_536),
            (2_000_000, 31)
        );

        // One thread gains nothing from pieces, and is given none; nor is
        // the calling thread, nor a plan of whole row groups.
        for name in ["range_par1", "all", "all_par4"] {
            assert_eq!(
                file.tasks(&named(name), 8192),
                [(Some(0), 0, None)],
                "{name}"
            );
        }
        assert_eq!(file.plan(&named("range_par1"), 8192).workers, 1);
        assert_eq!(file.plan(&named("all"), 8192).workers, 0);
        assert_eq!(file.plan(&named("all_par4"), 8192).workers, 1);

        // `age` is a hundred values in turn, which compress to 117 KB: a
        // scan of it alone is under the 128 KiB that a thread is started
        // for, and is decoded whole on the calling thread.
        assert_eq!(
            file.tasks(&named("age_range_par4"), 8192),
            [(Some(0), 0, None)]
        );
        assert_eq!(file.plan(&named("age_range_par4"), 8192).workers, 0);
        // Read apart, each column has a plan of its own: `id` and `score`
        // are cut and `age` is not, where one scan of the three cuts all.
        let apart = named("numeric3_apart_range_par4");
        let plans = plans(&file.meta, &file.file, &apart, 65_536, true).unwrap();
        let tasks: Vec<usize> = plans.iter().map(|plan| plan.tasks.len()).collect();
        let workers: Vec<usize> = plans.iter().map(|plan| plan.workers).collect();
        assert_eq!((tasks, workers), (vec![8, 1, 8], vec![4, 0, 4]));
        assert_eq!(file.decoded(&apart, 65_536), (6_000_000, 93));
        assert_eq!(file.tasks(&named("numeric3_range_par4"), 65_536), eight);

        // A window of the row group that is long enough is cut as well, and
        // none of its pieces is the end of the row group.
        let window = Case {
            offset: 500_000,
            limit: Some(300_000),
            ..case("window", ALL, Mode::Plan(4))
        };
        assert_eq!(
            file.tasks(&window, 8192),
            [
                (Some(0), 500_000, Some(131_072)),
                (Some(0), 631_072, Some(131_072)),
                (Some(0), 762_144, Some(37_856)),
            ]
        );
        assert_eq!(file.cuts(&window, 8192), [PIECE, PIECE, PIECE]);
        assert_eq!(file.ids(&window), (500_000..800_000).collect::<Vec<i64>>());
    }

    #[test]
    fn a_piece_is_whole_batches_at_most_a_sixteenth_and_twice_a_page() {
        // The shortest piece where the pages are short and the task is not
        // long.
        assert_eq!(piece_rows(2_000_000, 131_072, 20_000), Some(131_072));
        // No more than sixteen pieces: 4,000,000 / 16 is 250,000, and the
        // next multiple of the shortest piece is 262,144.
        assert_eq!(piece_rows(4_000_000, 131_072, 20_000), Some(262_144));
        assert_eq!(piece_rows(2_097_152, 131_072, 20_000), Some(131_072));
        assert_eq!(piece_rows(2_097_153, 131_072, 20_000), Some(262_144));
        // Twice the longest page, in whole shortest pieces.
        assert_eq!(piece_rows(2_000_000, 131_072, 65_536), Some(131_072));
        assert_eq!(piece_rows(2_000_000, 131_072, 65_537), Some(262_144));
        assert_eq!(piece_rows(2_000_000, 131_072, 2_000_000), Some(4_063_232));
        assert_eq!(piece_rows(2_000_000, 262_144, 131_072), Some(262_144));
        assert_eq!(piece_rows(2_000_000, 131_072, usize::MAX), None);
    }

    /// The rule for the pages, on what a look at them reports: the row group
    /// of `one_long_row_group...`, with made-up pages.
    #[test]
    fn a_row_group_is_cut_only_if_its_pages_are_long_in_bytes_and_short_in_rows() {
        let file = Generated::new("pages", Kind::Base, 2_000_000, None);
        let roots = [0, 2];
        let leaves = leaves_below(&file.meta, &roots);
        assert_eq!(leaves, [0..1, 2..3]);
        let chunks = file.meta.metadata().row_group(0).columns();
        let bytes = |leaf: usize| chunks[leaf].uncompressed_size() as u128;
        // `id` and `score` are eight bytes a row, more or less.
        assert!((15_000_000..17_500_000).contains(&bytes(0)), "{}", bytes(0));
        assert!((15_000_000..17_500_000).contains(&bytes(2)), "{}", bytes(2));
        let tasks = [Task {
            rg: 0,
            offset: 0,
            limit: 2_000_000,
            cut: Cut::Asked,
        }];
        let cut_with = |pages: usize, rows: usize, longest: usize, whole: bool| {
            let mut asked = Vec::new();
            let pieces = pieces(&file.meta, &tasks, &leaves, true, 8192, &mut |rg, leaf| {
                asked.push((rg, leaf));
                Some(Sample {
                    pages,
                    rows,
                    longest,
                    whole,
                })
            });
            (pieces.map(|pieces| (pieces.len(), pieces[0].limit)), asked)
        };
        // Sixteen pages of 20,000 rows were looked at, and stand for a
        // hundred: 160 KiB a page.
        assert_eq!(
            cut_with(16, 320_000, 20_000, false),
            (Some((16, 131_072)), vec![(0, 0), (0, 2)])
        );
        // Pages of 200 rows are 1.6 KiB each: not cut.
        assert_eq!(cut_with(16, 3_200, 200, false).0, None);
        // Pages of 8,000 rows are 64 KiB each, give or take what the
        // encoding adds; of 7,000 rows, under that.
        assert_eq!(cut_with(16, 112_000, 7_000, false).0, None);
        assert_eq!(cut_with(16, 144_000, 9_000, false).0, Some((16, 131_072)));
        // One page for the whole row group: a piece would have to be twice
        // as long as the row group.
        assert_eq!(cut_with(1, 2_000_000, 2_000_000, true).0, None);
        // Two pages of a million rows: the same.
        assert_eq!(cut_with(2, 2_000_000, 1_000_000, true).0, None);
        // Pages of 100,000 rows: pieces of 262,144, eight of them.
        assert_eq!(
            cut_with(16, 1_600_000, 100_000, false).0,
            Some((8, 262_144))
        );
        // A look that found no page, or no row, decides nothing.
        assert_eq!(cut_with(0, 0, 0, true).0, None);
        assert_eq!(cut_with(3, 0, 0, true).0, None);
        // A look that fails leaves the row group whole.
        let mut failing = |_: usize, _: usize| None;
        assert!(pieces(&file.meta, &tasks, &leaves, true, 8192, &mut failing).is_none());
        // A plan that is not flat is not even looked at.
        let mut unasked = |_: usize, _: usize| -> Option<Sample> { panic!("asked") };
        assert!(pieces(&file.meta, &tasks, &leaves, false, 8192, &mut unasked).is_none());
        // Nor is a row group with less than two pieces' worth of rows.
        let short = [Task {
            limit: 262_143,
            ..tasks[0]
        }];
        assert!(pieces(&file.meta, &short, &leaves, true, 8192, &mut unasked).is_none());
    }

    #[test]
    fn the_pages_of_a_chunk_are_sampled_from_their_headers() {
        let file = Generated::new("sample", Kind::Base, 2_000_000, None);
        let source = Arc::new(file.file.clone());
        let look = |leaf: usize| {
            let sample = sample_pages(&source, &file.meta, 0, leaf).unwrap();
            (sample.pages, sample.rows, sample.longest, sample.whole)
        };
        // The first sixteen data pages of each column of the shape, of some
        // hundred; a dictionary page is not one of them. The writer ends a
        // page once it holds 20,000 rows, as it finds out every 1024 rows,
        // and the first page of a chunk is longer.
        assert_eq!(look(0), (16, 322_144, 25_536, false));
        assert_eq!(look(1), (16, 347_680, 25_536, false));
        assert_eq!(look(2), (16, 322_144, 25_536, false));
        assert_eq!(look(3), (16, 347_680, 29_844, false));
        assert_eq!(look(4), (16, 347_680, 25_536, false));
        // No such row group, and no such column.
        assert!(sample_pages(&source, &file.meta, 1, 0).is_none());
        assert!(sample_pages(&source, &file.meta, 0, 5).is_none());

        // A chunk of fewer pages is seen whole.
        let short = Generated::new("sampled", Kind::Base, 50_000, None);
        let source = Arc::new(short.file.clone());
        let sample = sample_pages(&source, &short.meta, 0, 0).unwrap();
        assert_eq!(
            (sample.pages, sample.rows, sample.longest, sample.whole),
            (3, 50_000, 20_000, true)
        );
    }

    /// The columns a plan reads as keys into dictionaries.
    fn dictionary(file: &Generated, case: &Case) -> Vec<String> {
        file.plan(case, 8192).dictionary
    }

    #[test]
    fn a_string_column_of_repeating_dictionary_values_is_decoded_as_keys() {
        // `cat` is one of five values; `name` is different in every row, and
        // its chunk falls back to plain pages.
        let file = Generated::new("hinted", Kind::Base, 600_000, Some(300_000));
        for name in ["all", "range_par4", "all_par4", "range_par1", "limit_1000"] {
            assert_eq!(dictionary(&file, &named(name)), ["cat"], "{name}");
        }
        for name in ["numeric3", "name", "age", "numeric3_range_par4"] {
            assert!(dictionary(&file, &named(name)).is_empty(), "{name}");
        }
        let types = |case: &Case, hint: bool| -> Vec<String> {
            let plan = plan(&file.meta, &file.file, case, case.columns, 8192, hint).unwrap();
            let task = &plan.tasks[0];
            let mut reader = reader(file.file.clone(), &plan, task).unwrap();
            let batch = reader.next().unwrap().unwrap();
            let kind = |column: &Arc<dyn Array>| column.data_type().to_string();
            batch.columns().iter().map(kind).collect()
        };
        assert_eq!(
            types(&named("all"), true),
            [
                "Int64",
                "Int32",
                "Float64",
                "Utf8",
                "Dictionary(Int32, Utf8)"
            ]
        );
        // With the hint off, as `--no-dictionary` asks.
        assert_eq!(
            types(&named("all"), false),
            ["Int64", "Int32", "Float64", "Utf8", "Utf8"]
        );
        let plain = plan(&file.meta, &file.file, &named("all"), ALL, 8192, false).unwrap();
        assert!(plain.dictionary.is_empty());
        // The rows are the same either way.
        assert_eq!(
            file.ids(&named("range_par4")),
            (0..600_000).collect::<Vec<i64>>()
        );
        assert_eq!(file.decoded(&named("range_par4"), 8192), (600_000, 74));

        // A scan of fewer than 64 rows per column of the file does not ask:
        // 5 columns make that 320 rows.
        let rows = |limit: usize| Case {
            limit: Some(limit),
            ..case("few", ALL, Mode::Serial)
        };
        assert!(dictionary(&file, &rows(319)).is_empty());
        assert_eq!(dictionary(&file, &rows(320)), ["cat"]);
    }

    /// The dict shape: string columns of 5, 100, 10,000 and 100,000 values.
    #[test]
    fn a_dictionary_is_read_as_keys_only_if_its_values_repeat() {
        /// For each of the four columns: whether every chunk of it is keys
        /// into a dictionary throughout, and whether those repeat.
        fn rules(file: &Generated) -> [(bool, bool); 4] {
            let groups = file.meta.metadata().row_groups();
            [0, 1, 2, 3].map(|leaf| {
                let chunks = || groups.iter().map(move |group| &group.columns()[leaf]);
                (chunks().all(dictionary_only), repeats(chunks()))
            })
        }
        // In row groups of 125,000 rows, as the benchmark has them. The
        // 100,000 values of the last column outgrow the dictionary page, so
        // its chunks go on in plain pages and it is not asked about at all.
        let file = Generated::new("repeats", Kind::Dict, 500_000, Some(125_000));
        assert_eq!(dictionary(&file, &named("all")), ["c5", "c100", "c10k"]);
        assert_eq!(
            dictionary(&file, &named("range_par4")),
            ["c5", "c100", "c10k"]
        );
        let groups = file.meta.metadata().row_groups();
        let fallen_back = groups
            .iter()
            .map(|group| dictionary_only(&group.columns()[3]));
        assert_eq!(fallen_back.collect::<Vec<_>>(), [false; 4]);
        assert_eq!(rules(&file)[..3], [(true, true); 3]);

        // In row groups of 25,000 rows every column is keys throughout. The
        // 22,000 or so values that the last one has per row group do not
        // occur twice each. The 9,000 or so of `c10k` do, but they are more
        // than 1,024 and fewer than 75,000 cells repeat one.
        let short = Generated::new("short", Kind::Dict, 100_000, Some(25_000));
        assert_eq!(
            rules(&short),
            [(true, true), (true, true), (true, false), (true, false)]
        );
        assert_eq!(dictionary(&short, &named("all")), ["c5", "c100"]);
        // No chunk repeats nothing.
        assert!(!repeats(std::iter::empty()));
    }

    /// With a fifth of its cells null at random, `age` no longer compresses
    /// to nothing, so a scan of it is worth a thread; but its pages still
    /// hold their 20,000 rows in 17 KiB.
    #[test]
    fn a_column_with_short_pages_is_left_whole() {
        let file = Generated::with_nulls("guard", Kind::Base, 600_000, None, 20);
        assert_eq!(
            file.tasks(&named("age_range_par4"), 8192),
            [(Some(0), 0, None)]
        );
        assert_eq!(file.plan(&named("age_range_par4"), 8192).workers, 1);
        // Beside columns with pages long enough to outweigh them, it is cut
        // with them.
        let pieces = [
            (Some(0), 0, Some(131_072)),
            (Some(0), 131_072, Some(131_072)),
            (Some(0), 262_144, Some(131_072)),
            (Some(0), 393_216, Some(131_072)),
            (Some(0), 524_288, Some(75_712)),
        ];
        assert_eq!(file.tasks(&named("numeric3_range_par4"), 8192), pieces);
        assert_eq!(file.tasks(&named("range_par4"), 8192), pieces);
        assert_eq!(file.plan(&named("range_par4"), 8192).workers, 4);
        // 600,000 rows are 73 full batches and one of 1,984, cut or not.
        assert_eq!(file.decoded(&named("range_par4"), 8192), (600_000, 74));
        assert_eq!(file.decoded(&named("all"), 8192), (600_000, 74));
    }

    #[test]
    fn a_scan_too_small_for_a_thread_is_decoded_on_the_calling_thread() {
        let file = Generated::new("small", Kind::Base, 600_000, Some(300_000));
        // 1000 of 300,000 rows of a row group of some 4 MB: 13 KB or so.
        let few = named("limit_1000_range_par4");
        assert_eq!(file.tasks(&few, 8192), [(Some(0), 0, Some(1000))]);
        assert_eq!(file.plan(&few, 8192).workers, 0);
        assert_eq!(file.decoded(&few, 8192), (1000, 1));
        // The same rows through whole row groups on threads, which is no
        // plan of parket's, do start one.
        assert_eq!(file.plan(&named("limit_1000_par4"), 8192).workers, 1);
        // A limit of 30,000 rows is well over 128 KiB.
        let more = Case {
            limit: Some(30_000),
            ..case("more", ALL, Mode::Plan(4))
        };
        assert_eq!(file.plan(&more, 8192).workers, 1);
        let mask = ProjectionMask::all();
        let estimate = |limit: usize| {
            let (tasks, _) = split_rows([(0, 300_000), (1, 300_000)], 0, Some(limit));
            estimate_bytes(&file.meta, &mask, &tasks)
        };
        let whole: i64 = file
            .meta
            .metadata()
            .row_groups()
            .iter()
            .map(|g| g.compressed_size())
            .sum();
        assert_eq!(estimate(600_000), whole as u64);
        assert!(
            (10_000..20_000).contains(&estimate(1000)),
            "{}",
            estimate(1000)
        );
        assert!(estimate(30_000) > INLINE_BYTES);
    }

    #[test]
    fn serial_cases_decode_the_rows_they_name() {
        let file = Generated::new("serial", Kind::Base, 600_000, Some(300_000));
        assert_eq!(file.ids(&named("all")), (0..600_000).collect::<Vec<i64>>());
        assert_eq!(
            file.ids(&named("limit_1000")),
            (0..1000).collect::<Vec<i64>>()
        );
        // The offset counts rows across row groups: 400,000 is in the second.
        let offset = Case {
            offset: 400_000,
            limit: Some(1000),
            ..case("offset", ALL, Mode::Serial)
        };
        assert_eq!(file.ids(&offset), (400_000..401_000).collect::<Vec<i64>>());
        let group = Case {
            row_group: Some(1),
            ..case("group", ALL, Mode::Serial)
        };
        assert_eq!(file.ids(&group), (300_000..600_000).collect::<Vec<i64>>());

        assert_eq!(
            file.column_names(&named("all")),
            ["id", "age", "score", "name", "cat"]
        );
        assert_eq!(
            file.column_names(&named("numeric3")),
            ["id", "age", "score"]
        );
        assert_eq!(file.column_names(&named("name")), ["name"]);

        assert_eq!(file.decoded(&named("open"), 8192), (600_000, 0));
    }

    #[test]
    fn a_serial_plan_is_one_task_per_selected_row_group() {
        let file = Generated::new("split", Kind::Base, 600_000, Some(300_000));
        assert_eq!(
            file.tasks(&named("all"), 8192),
            [(Some(0), 0, None), (Some(1), 0, None)]
        );
        // The first group holds none of the rows, so it gets no reader.
        let second = Case {
            offset: 400_000,
            limit: Some(1000),
            ..case("second", ALL, Mode::Serial)
        };
        assert_eq!(file.tasks(&second, 8192), [(Some(1), 100_000, Some(1000))]);
        assert_eq!(file.ids(&second), (400_000..401_000).collect::<Vec<i64>>());
        assert_eq!(file.decoded(&second, 8192), (1000, 1));
        // A window across the boundary is the tail of one group and the head
        // of the next.
        let across = Case {
            offset: 299_500,
            limit: Some(1000),
            ..case("across", ALL, Mode::Serial)
        };
        assert_eq!(
            file.tasks(&across, 8192),
            [(Some(0), 299_500, Some(500)), (Some(1), 0, Some(500))]
        );
        assert_eq!(file.ids(&across), (299_500..300_500).collect::<Vec<i64>>());
        assert_eq!(file.decoded(&across, 8192), (1000, 2));
        // A limit that ends exactly on a boundary leaves the next group out,
        // and the group it covers is read whole.
        let first = Case {
            limit: Some(300_000),
            ..case("first", ALL, Mode::Serial)
        };
        assert_eq!(file.tasks(&first, 8192), [(Some(0), 0, None)]);
        let group = Case {
            row_group: Some(1),
            offset: 1000,
            ..case("group", ALL, Mode::Serial)
        };
        assert_eq!(file.tasks(&group, 8192), [(Some(1), 1000, Some(299_000))]);
        assert_eq!(file.ids(&group), (301_000..600_000).collect::<Vec<i64>>());
    }

    #[test]
    fn no_serial_batch_spans_a_row_group() {
        // One reader over both groups would fill 31 batches of 8192 from the
        // 250,000 rows; a reader per group ends a batch at each group's end.
        let file = Generated::new("batches", Kind::Base, 250_000, Some(125_000));
        // 125,000 rows are 15 full batches and one of 2,120, per row group.
        assert_eq!(file.decoded(&named("all"), 8192), (250_000, 32));
    }

    #[test]
    fn split_rows_cuts_the_offset_and_the_limit_per_group() {
        let triples = |offset, limit| {
            let (tasks, rows) = split_rows([(0, 10), (1, 0), (2, 10), (3, 10)], offset, limit);
            // Every group here holds 10 rows, the empty one aside.
            let task = |task: &Task| {
                assert_eq!(task.cut, Cut::Asked);
                let whole = task.offset == 0 && task.limit == 10;
                (Some(task.rg), task.offset, (!whole).then_some(task.limit))
            };
            (tasks.iter().map(task).collect::<Vec<_>>(), rows)
        };
        // An empty group selects nothing and is dropped.
        assert_eq!(
            triples(0, None),
            (
                vec![(Some(0), 0, None), (Some(2), 0, None), (Some(3), 0, None)],
                30
            )
        );
        assert_eq!(triples(10, Some(10)), (vec![(Some(2), 0, None)], 10));
        assert_eq!(
            triples(5, Some(20)),
            (
                vec![
                    (Some(0), 5, Some(5)),
                    (Some(2), 0, None),
                    (Some(3), 0, Some(5))
                ],
                20
            )
        );
        assert_eq!(triples(25, None), (vec![(Some(3), 5, Some(5))], 5));
        assert_eq!(triples(0, Some(0)), (vec![], 0));
        assert_eq!(triples(30, None), (vec![], 0));
    }

    #[test]
    fn a_short_case_is_repeated_until_a_rep_is_long_enough() {
        assert_eq!(inner_for(0.06), 1);
        assert_eq!(inner_for(0.05), 1);
        assert_eq!(inner_for(0.001), 50);
        assert_eq!(inner_for(0.000_013), 3847);
        assert_eq!(inner_for(1e-9), 10_000);
        assert_eq!(inner_for(0.0), 10_000);

        let file = Generated::new("inner", Kind::Base, 1000, None);
        let open = named("open");
        // No untimed call was asked for, so nothing is calibrated.
        assert_eq!(warm_up(&file.path, &open, 8192, true, 0).unwrap(), 1);
        // Reading a footer takes microseconds: one rep is many calls, and
        // they add up to at least half of the 50 ms a rep is meant to last.
        // The bound is loose because the machine may be busy, and the
        // attempts are several because it may be busy during the calibration
        // alone: the count is then right for calls twice as slow as those of
        // the rep that follows. A count that is wrong is wrong every time.
        let mut seen = Vec::new();
        for _ in 0..5 {
            let inner = warm_up(&file.path, &open, 8192, true, 1).unwrap();
            let (mean, counts) = rep(&file.path, &open, 8192, true, inner).unwrap();
            assert!(inner > 1, "inner is {inner}");
            assert_eq!((counts.rows, counts.batches), (1000, 0));
            let lasted = mean * inner as f64;
            if inner == MAX_INNER || lasted >= 0.5 * MIN_REP_SECONDS {
                return;
            }
            seen.push(format!("a rep of {inner} calls lasts {lasted} s"));
        }
        panic!("no rep was long enough: {}", seen.join("; "));
    }

    #[test]
    fn the_result_line_says_how_many_calls_a_rep_is() {
        let file = Generated::new("line", Kind::Base, 1000, None);
        let case = named("limit_1000");
        let plans = plans(&file.meta, &file.file, &case, 8192, true).unwrap();
        let counts = Counts {
            rows: 1000,
            batches: 1,
        };
        let timing = Timing {
            warmup: 1,
            inner: 31,
            times: &[0.002, 0.001],
        };
        assert_eq!(
            result_json("f.parquet", &case, &plans, counts, &timing),
            "{\"impl\":\"floor\",\"case\":\"limit_1000\",\"file\":\"f.parquet\",\"columns\":null,\
             \"batch_size\":8192,\"threads\":0,\"workers\":0,\"scans\":1,\"tasks\":1,\
             \"dictionary\":[\"cat\"],\"rows\":1000,\"batches\":1,\
             \"warmup\":1,\"inner\":31,\"reps\":2,\"best_s\":0.001000000,\
             \"median_s\":0.001500000,\"times_s\":[0.002000000,0.001000000]}"
        );
    }

    /// The line of a case on threads, and of one that reads columns apart.
    #[test]
    fn the_result_line_says_what_the_plan_was() {
        let file = Generated::new("planned", Kind::Base, 600_000, Some(300_000));
        let timing = Timing {
            warmup: 1,
            inner: 1,
            times: &[0.004],
        };
        let line = |name: &str, batch_size: usize, counts: (usize, usize)| {
            let case = named(name);
            let plans = plans(&file.meta, &file.file, &case, batch_size, true).unwrap();
            let counts = Counts {
                rows: counts.0,
                batches: counts.1,
            };
            let line = result_json("f.parquet", &case, &plans, counts, &timing);
            let (head, _) = line.split_once(",\"warmup\"").unwrap();
            head.to_string()
        };
        assert_eq!(
            line("range_par8", 8192, (600_000, 74)),
            "{\"impl\":\"floor\",\"case\":\"range_par8\",\"file\":\"f.parquet\",\"columns\":null,\
             \"batch_size\":8192,\"threads\":8,\"workers\":6,\"scans\":1,\"tasks\":6,\
             \"dictionary\":[\"cat\"],\"rows\":600000,\"batches\":74"
        );
        assert_eq!(
            line("numeric3_apart_range_par4", 65_536, (1_800_000, 30)),
            "{\"impl\":\"floor\",\"case\":\"numeric3_apart_range_par4\",\"file\":\"f.parquet\",\
             \"columns\":[\"id\",\"age\",\"score\"],\
             \"batch_size\":65536,\"threads\":4,\"workers\":2,\"scans\":3,\"tasks\":6,\
             \"dictionary\":[],\"rows\":1800000,\"batches\":30"
        );
        // What that case decodes: three scans of two row groups of 300,000
        // rows, each in 5 batches.
        assert_eq!(
            file.decoded(&named("numeric3_apart_range_par4"), 65_536),
            (1_800_000, 30)
        );
        // Every column apart, where the case names none.
        let every = named("all_apart");
        let plans = plans(&file.meta, &file.file, &every, 8192, true).unwrap();
        let dictionary: Vec<&[String]> = plans.iter().map(|plan| &plan.dictionary[..]).collect();
        assert_eq!(dictionary, [&[][..], &[], &[], &[], &["cat".to_string()]]);
        assert_eq!(file.decoded(&every, 8192), (3_000_000, 370));
    }

    #[test]
    fn plan_says_why_a_file_cannot_serve_a_case() {
        let file = Generated::new("refused", Kind::Base, 1000, None);
        let missing = case("missing", &["id", "nope"], Mode::Serial);
        assert_eq!(
            file.refusal(&missing),
            Some("no top-level column named nope".to_string())
        );
        assert_eq!(
            file.refusal(&named("row_group_15")),
            Some("no row group 15: the file has 1".to_string())
        );
        assert_eq!(
            file.refusal(&named("offset_1m_limit_1000")),
            Some("offset 1000000 is past the last of 1000 rows".to_string())
        );
        // On threads as on the calling thread.
        assert_eq!(
            file.refusal(&named("row_group_15_range_par4")),
            Some("no row group 15: the file has 1".to_string())
        );
        assert_eq!(
            file.refusal(&named("offset_1m_limit_1000_par4")),
            Some("offset 1000000 is past the last of 1000 rows".to_string())
        );
        assert!(file.refusal(&named("limit_1000")).is_none());
    }

    #[test]
    fn best_and_median_of_odd_and_even_reps() {
        assert_eq!(best_and_median(&[3.0, 1.0, 2.0]), (1.0, 2.0));
        assert_eq!(best_and_median(&[4.0, 1.0, 3.0, 2.0]), (1.0, 2.5));
        assert_eq!(best_and_median(&[7.0]), (7.0, 7.0));
    }

    #[test]
    fn json_string_escapes_quotes_backslashes_and_controls() {
        assert_eq!(json_string("base.parquet"), "\"base.parquet\"");
        assert_eq!(json_string("a\"b\\c\n"), "\"a\\\"b\\\\c\\u000a\"");
    }
}
