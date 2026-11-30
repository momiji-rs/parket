//! Encoding and assembling the file: one actor per column chunk (a column
//! within a row group) that takes the hand-offs of its column, the choice
//! each makes between the two encodings a column has, the splice of
//! finished row groups into the file in order, and `Parket._write_tuning`.
//!
//! Everything here runs on the thread that appends, with the GVL held.
//! Nothing here needs either: an actor takes plain vectors and calls
//! arrow-rs, and what an actor does with one hand-off is one call that a
//! thread without the GVL could make as well.

use std::{
    fs::File,
    io, process,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};

use arrow_schema::FieldRef;
use magnus::{
    function,
    scan_args::{get_kwargs, scan_args},
    Error, Module, Object, RHash, RModule, Ruby, Value,
};
use parquet::{
    arrow::arrow_writer::{
        compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory,
    },
    file::{
        metadata::{KeyValue, ParquetMetaData},
        writer::SerializedFileWriter,
    },
};

use crate::error::{guard, ScanError};

use super::{
    column::Parts,
    props::{self, Options},
    schema::{ColumnSpec, Kind, Plan},
    sink::Sink,
};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: a hand-off is
    // sixteen thousand rows and megabytes by default, and no test should
    // have to write that much to cross one.
    module
        .singleton_class()?
        .define_private_method("_write_tuning", function!(tuning, -1))?;
    Ok(())
}

/// How many rows are converted before they are handed off to be encoded.
/// Batches of 1,024 rows cost arrow-rs 1.4 times the CPU of these, and
/// from 4,096 rows up the size made no difference.
static HANDOFF_ROWS: AtomicUsize = AtomicUsize::new(16_384);

/// The rows after which the raw bytes of what was converted are added
/// up: a hand-off by bytes happens on a multiple of this many rows since
/// the last, and a bulk append converts its rows in chunks that end
/// there.
static GRID_ROWS: AtomicUsize = AtomicUsize::new(1024);

/// The raw bytes after which rows are handed off before there are
/// `HANDOFF_ROWS` of them. Without it two hundred columns of integers hold
/// 26 MiB before their first hand-off.
static HANDOFF_BYTES: AtomicUsize = AtomicUsize::new(4 << 20);

/// The bytes of one string or binary column after which rows are handed
/// off at once, whatever the row: a few values of megabytes each are a
/// hand-off of their own.
static COLUMN_BYTES: AtomicUsize = AtomicUsize::new(8 << 20);

/// Whether rows are converted inside a protect although no column of the
/// file calls Ruby for its values.
static PROTECT: AtomicBool = AtomicBool::new(false);

/// The most `COLUMN_BYTES` can be set to. A value has at most a gibibyte,
/// so a column that hands off as soon as it holds this much never holds
/// more than an Arrow array can address with 32-bit offsets.
const MOST_COLUMN_BYTES: usize = (1 << 30) - 1;

const TUNING_KEYS: [&str; 5] = [
    "handoff_rows",
    "grid_rows",
    "handoff_bytes",
    "column_bytes",
    "protect",
];

/// `Parket._write_tuning(handoff_rows:, grid_rows:, handoff_bytes:,
/// column_bytes:, protect:)`: sets the given settings for the writers
/// opened from now on, and returns all of them as they were before the
/// call, as a Hash that can be passed back to restore them.
fn tuning(ruby: &Ruby, arguments: &[Value]) -> Result<RHash, Error> {
    type Given = (
        Option<usize>,
        Option<usize>,
        Option<usize>,
        Option<usize>,
        Option<bool>,
    );
    let arguments = scan_args::<(), (), (), (), RHash, ()>(arguments)?;
    let given = get_kwargs::<_, (), Given, ()>(arguments.keywords, &[], &TUNING_KEYS)?;
    let (handoff_rows, grid_rows, handoff_bytes, column_bytes, protect) = given.optional;
    let previous = ruby.hash_new();
    let [handoff_rows_key, grid_rows_key, handoff_bytes_key, column_bytes_key, protect_key] =
        TUNING_KEYS.map(|key| ruby.to_symbol(key));
    let set = |setting: &AtomicUsize, value: Option<usize>| match value {
        Some(value) => setting.swap(value, Ordering::Relaxed),
        None => setting.load(Ordering::Relaxed),
    };
    previous.aset(handoff_rows_key, set(&HANDOFF_ROWS, handoff_rows))?;
    previous.aset(grid_rows_key, set(&GRID_ROWS, grid_rows))?;
    previous.aset(handoff_bytes_key, set(&HANDOFF_BYTES, handoff_bytes))?;
    previous.aset(column_bytes_key, set(&COLUMN_BYTES, column_bytes))?;
    let protected = match protect {
        Some(protect) => PROTECT.swap(protect, Ordering::Relaxed),
        None => PROTECT.load(Ordering::Relaxed),
    };
    previous.aset(protect_key, protected)?;
    Ok(previous)
}

/// When rows are handed off, and when a row group ends: the settings
/// above as they were when the writer was opened, and the two options of
/// `Parket.write` that say how large a row group gets.
#[derive(Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) handoff_rows: usize,
    pub(crate) grid_rows: usize,
    pub(crate) handoff_bytes: usize,
    pub(crate) column_bytes: usize,
    pub(crate) row_group_rows: usize,
    pub(crate) row_group_bytes: usize,
    pub(crate) protect: bool,
}

impl Limits {
    pub(crate) fn current(row_group_rows: usize, row_group_bytes: usize) -> Self {
        Self {
            handoff_rows: HANDOFF_ROWS.load(Ordering::Relaxed).max(1),
            grid_rows: GRID_ROWS.load(Ordering::Relaxed).max(1),
            handoff_bytes: HANDOFF_BYTES.load(Ordering::Relaxed).max(1),
            column_bytes: COLUMN_BYTES
                .load(Ordering::Relaxed)
                .clamp(1, MOST_COLUMN_BYTES),
            row_group_rows: row_group_rows.max(1),
            row_group_bytes: row_group_bytes.max(1),
            protect: PROTECT.load(Ordering::Relaxed),
        }
    }
}

/// How a column chunk comes by its encoding.
#[derive(Clone, Copy)]
enum Choice {
    /// By the first values it is given; see `props::wants_dictionary`.
    Sample,
    Dictionary,
    Direct,
}

/// What an actor needs to know of its column.
struct Lane {
    /// The field of the arrays the column is encoded from.
    field: FieldRef,
    kind: Kind,
    choice: Choice,
}

/// One column chunk in the making: a column within a row group. It takes
/// the hand-offs of its column in order and encodes each as it comes.
///
/// It holds no Ruby value and borrows nothing, so it is `Send`, and
/// neither of its two steps needs the GVL.
struct Actor {
    writer: ArrowColumnWriter,
    /// The writer of the column's other encoding, until the first values
    /// have said which of the two the chunk is written with.
    other: Option<ArrowColumnWriter>,
}

impl Actor {
    fn new(choice: Choice, dictionary: ArrowColumnWriter, direct: ArrowColumnWriter) -> Self {
        match choice {
            Choice::Sample => Self {
                writer: dictionary,
                other: Some(direct),
            },
            Choice::Dictionary => Self {
                writer: dictionary,
                other: None,
            },
            Choice::Direct => Self {
                writer: direct,
                other: None,
            },
        }
    }

    /// Encodes one hand-off of the column `lane` describes: the vectors
    /// become an array, the array pages. Calls arrow-rs, so under `guard`.
    fn accept(&mut self, lane: &Lane, parts: Parts) -> Result<(), ScanError> {
        if let Some(direct) = self.other.take() {
            // The chunk's first values. Every chunk is asked anew: what a
            // column holds may change from one row group to the next.
            if !props::wants_dictionary(&parts) {
                self.writer = direct;
            }
        }
        let array = parts.into_array(lane.kind)?;
        for leaf in compute_leaves(&lane.field, &array)? {
            self.writer.write(&leaf)?;
        }
        Ok(())
    }

    /// Ends the chunk: its pages, ready to go into the file.
    fn close(self) -> Result<ArrowColumnChunk, ScanError> {
        Ok(self.writer.close()?)
    }
}

const WRONG_WIDTH: &str = "a hand-off does not have the columns of the file";

/// The file being written, as arrow-rs has it: the file writer, the two
/// factories its column writers come from, and the actors of the row
/// group that is open.
pub(crate) struct Engine {
    file: SerializedFileWriter<Sink>,
    /// Makes the column writers that start with a dictionary.
    dictionary: ArrowRowGroupWriterFactory,
    /// Makes those that write the direct encoding of their column.
    direct: ArrowRowGroupWriterFactory,
    lanes: Vec<Lane>,
    /// The actors of the open row group, one per column; `None` between
    /// two row groups.
    group: Option<Vec<Actor>>,
    /// How many row groups were opened.
    groups: usize,
    /// Stops the sink from writing; see `Sink`.
    dead: Arc<AtomicBool>,
    /// The process that opened the file.
    pid: u32,
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Before the fields go: the file writer writes what it has
        // buffered as it is dropped, and a file is only ever complete by
        // `finish`. This is also all that the GC does to a writer nobody
        // closed, apart from freeing it.
        self.dead.store(true, Ordering::Release);
    }
}

impl Engine {
    /// Starts the file of `plan` on `sink`. Nothing is written yet.
    pub(crate) fn open(
        sink: Sink,
        plan: &Plan,
        columns: &[ColumnSpec],
        options: &Options,
    ) -> Result<Self, ScanError> {
        guard(|| {
            let dead = sink.dead();
            let (with_dictionary, without) = options.properties(columns);
            let file =
                SerializedFileWriter::new(sink, Arc::clone(&plan.root), Arc::new(with_dictionary))?;
            // A factory takes its properties from a file writer, and
            // keeps nothing else of it. So the factory of the second set
            // of properties is made from a file writer that writes
            // nowhere, and the chunks of both go into the one file: a
            // row group checks of a chunk only that it is of its column.
            let nowhere =
                SerializedFileWriter::new(io::sink(), Arc::clone(&plan.root), Arc::new(without))?;
            let dictionary = ArrowRowGroupWriterFactory::try_new(&file, Arc::clone(&plan.held))?;
            let direct = ArrowRowGroupWriterFactory::try_new(&nowhere, Arc::clone(&plan.held))?;
            let lanes = plan
                .held
                .fields()
                .iter()
                .zip(columns)
                .map(|(field, column)| Lane {
                    field: Arc::clone(field),
                    kind: column.kind,
                    choice: match (options.dictionary, column.kind) {
                        // A boolean is written without one whatever is
                        // asked: its sample would say the same.
                        (_, Kind::Boolean) | (Some(false), _) => Choice::Direct,
                        (Some(true), _) => Choice::Dictionary,
                        (None, _) => Choice::Sample,
                    },
                })
                .collect();
            Ok(Self {
                file,
                dictionary,
                direct,
                lanes,
                group: None,
                groups: 0,
                dead,
                pid: process::id(),
            })
        })
    }

    /// The process that opened the file, if this is not it: one that was
    /// forked from it, in which the file must be left alone.
    pub(crate) fn stranger(&self) -> Option<u32> {
        (process::id() != self.pid).then_some(self.pid)
    }

    /// The file the bytes go to.
    pub(crate) fn file(&self) -> &File {
        self.file.inner().file()
    }

    /// Takes one hand-off: the rows of every column since the last, in
    /// the order of the columns. They go to the row group that is open,
    /// and open one if none is.
    pub(crate) fn hand_off(&mut self, parts: Vec<Parts>) -> Result<(), ScanError> {
        guard(|| {
            if self.group.is_none() {
                self.group = Some(self.open_group()?);
            }
            let actors = match self.group.as_mut() {
                Some(actors) if actors.len() == parts.len() && self.lanes.len() == parts.len() => {
                    actors
                }
                _ => return Err(ScanError::Format(WRONG_WIDTH.to_owned())),
            };
            for ((actor, lane), parts) in actors.iter_mut().zip(&self.lanes).zip(parts) {
                actor.accept(lane, parts)?;
            }
            Ok(())
        })
    }

    /// The actors of the next row group. Each gets a column writer of
    /// either factory, and drops one of them at its first hand-off.
    fn open_group(&mut self) -> Result<Vec<Actor>, ScanError> {
        let index = self.groups;
        self.groups += 1;
        let dictionary = self.dictionary.create_column_writers(index)?;
        let direct = self.direct.create_column_writers(index)?;
        if dictionary.len() != self.lanes.len() || direct.len() != self.lanes.len() {
            return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
        }
        Ok(self
            .lanes
            .iter()
            .zip(dictionary.into_iter().zip(direct))
            .map(|(lane, (dictionary, direct))| Actor::new(lane.choice, dictionary, direct))
            .collect())
    }

    /// Ends the row group that is open, if one is: closes its chunks and
    /// splices them into the file.
    pub(crate) fn end_group(&mut self) -> Result<(), ScanError> {
        guard(|| {
            let Some(actors) = self.group.take() else {
                return Ok(());
            };
            let mut group = self.file.next_row_group()?;
            for actor in actors {
                actor.close()?.append_to_row_group(&mut group)?;
            }
            group.close()?;
            Ok(())
        })
    }

    /// Writes the footer, with `pairs` as the key-value metadata of the
    /// file, and returns what the footer says together with the size of
    /// the file. The row group that was open has to be ended first.
    pub(crate) fn finish(
        &mut self,
        pairs: Vec<(String, String)>,
    ) -> Result<(ParquetMetaData, u64), ScanError> {
        guard(|| {
            for (key, value) in pairs {
                self.file
                    .append_key_value_metadata(KeyValue::new(key, value));
            }
            let metadata = self.file.finish()?;
            Ok((metadata, self.file.bytes_written() as u64))
        })
    }
}
