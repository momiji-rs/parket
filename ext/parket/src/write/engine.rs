//! Encoding and assembling the file: one actor per column chunk (a column
//! within a row group) that takes the hand-offs of its column in order, the
//! choice each makes between the two encodings a column has, the threads
//! that encode, the splice of finished row groups into the file in their
//! order, the waits of the thread that appends, and `Parket._write_tuning`.
//! A file that goes to an IO is spliced into memory, which the thread that
//! appends is woken to write out: see `sink::Spill`.
//!
//! The thread that appends converts with the GVL held and hands the rows
//! over; it never holds the GVL around encoding that another thread does.
//! The encoder threads are not Ruby's: they take plain vectors, call
//! arrow-rs, and touch no Ruby object. A file written without threads goes
//! the same way, with the thread that appends doing what an encoder thread
//! does, one hand-off at a time.

use std::{
    collections::VecDeque,
    fs::File,
    io, mem, process,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
    },
    thread,
    time::{Duration, Instant},
};

use arrow_schema::FieldRef;
use magnus::{function, prelude::*, Error, RHash, RModule, Ruby, Symbol, TryConvert, Value};
use parquet::{
    arrow::arrow_writer::{
        compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory,
    },
    file::{
        metadata::{KeyValue, ParquetMetaData},
        writer::SerializedFileWriter,
    },
};

use crate::{
    error::{block_signals, guard, ScanError},
    ffi,
    gvl::{self, Blocking},
    pipeline::{self, LiveWorker},
};

use super::{
    cell::Route,
    column::Parts,
    props::{self, Options},
    schema::{ColumnSpec, Kind, Plan},
    sink::{self, Sink, Spill},
};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests and the benchmark only, and private for that reason: a
    // hand-off is sixteen thousand rows and megabytes by default, and no
    // test should have to write that much to cross one, or to make a
    // thread wait.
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

/// The raw bytes that may be handed off and not encoded yet. The thread
/// that appends waits before a hand-off while there are this many: what
/// is queued is then never more than this and one hand-off. A budget of
/// 1 MiB was measured as fast as one of 32 MiB with four threads.
static QUEUE_BYTES: AtomicUsize = AtomicUsize::new(8 << 20);

/// The same for rows whose bytes are mostly those of one column: long
/// values. 0 is no more than for other rows, and what a writer has.
///
/// A column chunk is encoded by one thread, in the order of its rows, so
/// where one column has the bytes, the threads have work only if rows of
/// as many row groups wait. With 8 MiB waiting they are those of one row
/// group, and long values are encoded little faster by four threads than
/// by one. With as much waiting as the row groups that are not in the
/// file yet may hold (see `OPEN_GROUPS`), 4 KiB values took 193 ms and
/// not 260, 105 and not 210 in row groups of 16 MiB, and 100 KiB values
/// 98 and not 140; more than that bought nothing.
///
/// It is not what a writer does, for what it costs in memory. Not in
/// what the writer holds: the rows that wait are rows of row groups that
/// are not in the file yet, which count by their raw bytes whether they
/// are encoded or not. But two threads that each encode megabytes at a
/// time each keep what they have freed, as the allocator has it on both
/// platforms: a write of values of 100 KB in row groups of 64 MiB, to a
/// file that is slower than the threads, added 153 MiB to its process
/// with 8 MiB waiting and 258 with 64 on x86_64-linux (150 either way
/// where every large block goes back to the system as it is freed), and
/// 203 and 312 on arm64-darwin.
static LONG_QUEUE_BYTES: AtomicUsize = AtomicUsize::new(0);

/// The row groups that may be open or complete and not in the file yet,
/// and the raw bytes they may hold together. The thread that appends
/// waits before it opens one more: without that, a sink of 100 MB/s held
/// 734 MiB of a 738 MiB file in memory.
///
/// A row group is opened while fewer than two are there, or while there
/// are fewer than the file has threads and they hold less than the bytes
/// of three row groups, and less than 64 MiB at that. So what is held of
/// row groups that are not in the file yet is never more than their raw
/// bytes, of which there are at most
///
///     max(2 x G, G + min(3 x G, 64 MiB))
///
/// where G is `row_group_bytes` and the hand-off that a row group ends
/// past it. That is the four row groups a count of four allowed while
/// they are small, and two of the size a row group has by default: a
/// write of values of 100 KB in such row groups, to a file that is
/// slower than the threads, added 281 MiB to its process under a count
/// of four and adds 153 on x86_64-linux, and 329 and 203 on
/// arm64-darwin, in the same time. And a table of numbers, whose row
/// groups are a few megabytes, has as many open as there are threads to
/// encode them, which a count of four kept from eight threads: 20
/// million rows of numbers took 77 ms with eight and take 56 (86 and 70
/// on arm64-darwin).
///
/// 0 for either is that rule; a test sets a count, or bytes, of its own.
static OPEN_GROUPS: AtomicUsize = AtomicUsize::new(0);
static OPEN_BYTES: AtomicUsize = AtomicUsize::new(0);

/// The most raw bytes that the row groups which are not in the file yet
/// hold before another is opened, whatever a row group may have.
const MOST_OPEN_BYTES: usize = 64 << 20;

/// The row groups that are opened whatever those before them hold: with
/// one, the thread that appends would wait for the whole of a row group
/// to be in the file before it began the next.
const FEWEST_OPEN_GROUPS: usize = 2;

/// The raw bytes up to which a file starts no encoder thread: what is
/// handed off before a file has this many is encoded by the thread that
/// appends, as the rows that `close` hands off are. A row group that is
/// full at the last row of a file of a hundred rows is handed off like
/// any other, and a thread started for it took longer to start than the
/// rows to encode: 46 to 80 microseconds on a file of 100 to 190.
static SMALL_BYTES: AtomicUsize = AtomicUsize::new(64 << 10);

/// The raw bytes that a file without threads gathers before it encodes
/// them, a column at a time, where it has `WIDE_DICTIONARIES` columns or
/// more that are written with a dictionary; a row group that ends is
/// encoded at once.
///
/// A file without threads encodes every hand-off as it is made: all of
/// its columns, one after the other. A dictionary in the making is
/// megabytes, of values and of the table they are found by, and two
/// hundred of them are more than a processor keeps near: gone through
/// for every three thousand rows, each is fetched from memory again for
/// its turn. Taking the rows of a column for as long as it has any, as
/// an encoder thread does, keeps one dictionary near at a time. Two
/// hundred columns of numbers, written with dictionaries, took 434 ms
/// on x86_64-linux and 265 with 32 MiB gathered (the whole row group:
/// 267), and 317 and 294 on arm64-darwin.
///
/// What is written is the same either way: a column is given the same
/// rows in the same pieces. And a file holds no more by it than its
/// bound allows, the raw bytes of a row group: what is gathered is rows
/// of the row group that is open.
///
/// Only such tables gain. The rows that wait are out of the processor's
/// reach as well by the time they are encoded, which costs where the
/// encoders are small: gathering 32 MiB made the same table written
/// without dictionaries 9% slower (58 to 63 ms), 4 KiB values 9%, and
/// ten columns with dictionaries 4%.
static GATHER_BYTES: AtomicUsize = AtomicUsize::new(32 << 20);

/// See `GATHER_BYTES`.
const WIDE_DICTIONARIES: usize = 64;

/// Whether what is handed off is encoded. A benchmark turns it off to
/// time the conversion alone: every hand-off is then dropped where it
/// would have been encoded, and the file gets row groups without rows.
static ENCODE: AtomicBool = AtomicBool::new(true);

/// A pause before every row group is written to the file, in
/// milliseconds: a sink that is slower than the encoders. Only a test or
/// a benchmark sets it. It is what makes "the row groups pile up" and
/// "the thread that appends is waiting" states they can count on. The
/// pause is made by whoever writes the row group, and ends early when
/// the file is given up; in a writer without threads that is the thread
/// that appends, which holds the GVL through it.
static SINK_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// Whether the rows that `close` hands off are encoded by the thread that
/// closes when no encoder thread was started before: a file of less than
/// one hand-off then starts none. Only a test turns it off, to have every
/// file written on threads.
static INLINE_CLOSE: AtomicBool = AtomicBool::new(true);

/// Whether a thread may be started. Only a test turns it off, to stand in
/// for an operating system that refuses one.
static SPAWN: AtomicBool = AtomicBool::new(true);

/// The bytes of a file that goes to an IO that an encoder thread may
/// leave in memory before it waits for the thread that appends to write
/// them to the IO, and the bytes from which on that thread is to write
/// them: see `sink::Spill`. Half of the first, so that an encoder thread
/// goes on while what it produced before is written.
///
/// Each write to an IO lets go of the GVL, and beside a busy thread it is
/// a time slice until it is back: a file written a row group at a time,
/// or in pieces of a few kilobytes, would take seconds. So nothing but
/// the bytes says when: a call is made for these many, and one for what
/// is left at the close, the footer with it. And the bytes on their way
/// to an IO are held twice for a moment, here and in the String the IO
/// is given.
static SPILL_BYTES: AtomicUsize = AtomicUsize::new(8 << 20);
static DRAIN_BYTES: AtomicUsize = AtomicUsize::new(4 << 20);

/// The bytes of a batch of buffers from which on the whole of its append
/// is made with the GVL released: see `batch::append_batch`.
///
/// An append that waits for its encoder threads lets go of the GVL for
/// the wait, and takes it back to go on. Beside a Ruby thread that is
/// busy, taking it back is a time slice, a tenth of a second, and a
/// batch of 20 million numbers waited some thirty times: 1.1 to 1.5 s
/// for what takes 0.1 s alone. Buffers are copied by code that needs
/// nothing of Ruby, so such an append lets go once, and is back when it
/// is done: 0.4 s.
///
/// A batch that is smaller than this goes the other way: it would let
/// go once per call where the waits of several calls let go once
/// between them, which they do about every 20 MB. Batches of 24 MB took
/// 2.3 s this way beside a busy thread, and 1.75 s the other.
static UNHELD_BYTES: AtomicUsize = AtomicUsize::new(32 << 20);

/// A pause in the encoding of every hand-off, in milliseconds, that
/// nothing cuts short: an encoder thread that is deep in arrow-rs when
/// its file is given up. Only a test sets it.
static ENCODE_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// Something that is to go wrong in the writers opened from now on,
/// which only a test asks for, to stand in for a device or a thread that
/// fails where none can be made to: see `Rigged`.
static FAULT: AtomicUsize = AtomicUsize::new(0);

/// What `FAULT` asks for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rigged {
    None,
    /// The sync of the file fails.
    FileSync,
    /// The sync of the directory fails, after the rename.
    DirectorySync,
    /// An encoder thread panics outside of every `guard`, with a
    /// hand-off in its hands.
    Panic,
}

impl Rigged {
    fn current() -> Self {
        match FAULT.load(Ordering::Relaxed) {
            1 => Self::FileSync,
            2 => Self::DirectorySync,
            3 => Self::Panic,
            _ => Self::None,
        }
    }
}

/// Whether a writer opens for a column that it reads no values for, if
/// the column has a packed form: its values can then be appended as a
/// `Parket::Buffer` and in no other way. Off unless a test or a benchmark
/// turns it on: a column the writer cannot take a row for is not one it
/// offers. The columns this is about are those of a time of day.
static BUFFERS_ONLY: AtomicBool = AtomicBool::new(false);

/// How a `BigDecimal` is read: 0 for `Route::Scientific` and 1 for
/// `Route::Plain`. Set when the extension is loaded, by the version of
/// bigdecimal it finds; a test or a benchmark sets it to have both ways
/// run under one version.
static DECIMAL_ROUTE: AtomicU8 = AtomicU8::new(0);

pub(crate) fn set_decimal_route(route: Route) {
    DECIMAL_ROUTE.store(route_code(route), Ordering::Relaxed);
}

fn route_code(route: Route) -> u8 {
    match route {
        Route::Scientific => 0,
        Route::Plain => 1,
    }
}

fn route_of(code: u8) -> Route {
    if code == 0 {
        Route::Scientific
    } else {
        Route::Plain
    }
}

/// The most `COLUMN_BYTES` can be set to. A value has at most a gibibyte,
/// so a column that hands off as soon as it holds this much never holds
/// more than an Arrow array can address with 32-bit offsets.
const MOST_COLUMN_BYTES: usize = (1 << 30) - 1;

/// A setting of `Parket._write_tuning`.
enum Setting {
    Count(&'static AtomicUsize),
    Millis(&'static AtomicU64),
    Flag(&'static AtomicBool),
    /// `:to_s` or `:exponent`; see `Route::name`.
    Route(&'static AtomicU8),
}

const SETTINGS_LEN: usize = 22;

static SETTINGS: [(&str, Setting); SETTINGS_LEN] = [
    ("handoff_rows", Setting::Count(&HANDOFF_ROWS)),
    ("grid_rows", Setting::Count(&GRID_ROWS)),
    ("handoff_bytes", Setting::Count(&HANDOFF_BYTES)),
    ("column_bytes", Setting::Count(&COLUMN_BYTES)),
    ("protect", Setting::Flag(&PROTECT)),
    ("queue_bytes", Setting::Count(&QUEUE_BYTES)),
    ("long_queue_bytes", Setting::Count(&LONG_QUEUE_BYTES)),
    ("open_groups", Setting::Count(&OPEN_GROUPS)),
    ("open_bytes", Setting::Count(&OPEN_BYTES)),
    ("small_bytes", Setting::Count(&SMALL_BYTES)),
    ("gather_bytes", Setting::Count(&GATHER_BYTES)),
    ("unheld_bytes", Setting::Count(&UNHELD_BYTES)),
    ("encode", Setting::Flag(&ENCODE)),
    ("sink_delay", Setting::Millis(&SINK_DELAY_MS)),
    ("inline_close", Setting::Flag(&INLINE_CLOSE)),
    ("spawn", Setting::Flag(&SPAWN)),
    ("buffers_only", Setting::Flag(&BUFFERS_ONLY)),
    ("decimal_route", Setting::Route(&DECIMAL_ROUTE)),
    ("spill_bytes", Setting::Count(&SPILL_BYTES)),
    ("drain_bytes", Setting::Count(&DRAIN_BYTES)),
    ("encode_delay", Setting::Millis(&ENCODE_DELAY_MS)),
    ("fault", Setting::Count(&FAULT)),
];

/// `Parket._write_tuning(handoff_rows:, grid_rows:, handoff_bytes:,
/// column_bytes:, protect:, queue_bytes:, long_queue_bytes:, open_groups:,
/// open_bytes:, small_bytes:, gather_bytes:, unheld_bytes:, encode:, sink_delay:, inline_close:,
/// spawn:, buffers_only:, decimal_route:, spill_bytes:, drain_bytes:,
/// encode_delay:, fault:)`: sets the given
/// settings for the writers opened from now on, and returns all of them as
/// they were before the call, as a Hash that can be passed back to restore
/// them.
fn tuning(ruby: &Ruby, arguments: &[Value]) -> Result<RHash, Error> {
    tuned(ruby, arguments).map_err(|error| ffi::raisable(ruby, error))
}

/// What `tuning` does. Its frame owns nothing that has a destructor
/// while a value is asked what number it is, which is a call into Ruby
/// for a value that is none: see `write::Call`.
fn tuned(ruby: &Ruby, arguments: &[Value]) -> Result<RHash, Error> {
    let given = match arguments {
        [] => None,
        [keywords] => RHash::from_value(*keywords),
        _ => None,
    };
    if given.is_none() && !arguments.is_empty() {
        return Err(Error::new(
            ruby.exception_arg_error(),
            "_write_tuning takes keywords only",
        ));
    }
    // Everything is read before anything is set: a call that is refused
    // has changed nothing.
    #[derive(Clone, Copy)]
    enum New {
        Count(usize),
        Millis(u64),
        Flag(bool),
        Route(Route),
    }
    let mut news: [Option<New>; SETTINGS_LEN] = [None; SETTINGS_LEN];
    let mut taken = 0;
    for (at, (name, setting)) in SETTINGS.iter().enumerate() {
        let value: Option<Value> = match given {
            Some(given) => given.get(ruby.to_symbol(name)),
            None => None,
        };
        taken += usize::from(value.is_some());
        let new = match (setting, value) {
            (_, None) => None,
            (Setting::Count(_), Some(value)) => Some(New::Count(usize::try_convert(value)?)),
            (Setting::Millis(_), Some(value)) => Some(New::Millis(u64::try_convert(value)?)),
            (Setting::Flag(_), Some(value)) => Some(New::Flag(bool::try_convert(value)?)),
            (Setting::Route(_), Some(value)) => {
                let named = Symbol::from_value(value).map(|name| name.name());
                match named {
                    Some(Ok(name)) => match Route::named(&name) {
                        Some(route) => Some(New::Route(route)),
                        None => {
                            return Err(Error::new(
                                ruby.exception_arg_error(),
                                "decimal_route is :to_s or :exponent",
                            ))
                        }
                    },
                    _ => {
                        return Err(Error::new(
                            ruby.exception_type_error(),
                            "decimal_route is :to_s or :exponent",
                        ))
                    }
                }
            }
        };
        if let Some(slot) = news.get_mut(at) {
            *slot = new;
        }
    }
    if let Some(given) = given {
        if given.len() != taken {
            let known: Vec<&str> = SETTINGS.iter().map(|(name, _)| *name).collect();
            let known = known.join(", ");
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!("unknown setting; the settings are {known}"),
            ));
        }
    }
    let previous = ruby.hash_new();
    for ((name, setting), new) in SETTINGS.iter().zip(news) {
        let key: Symbol = ruby.to_symbol(name);
        match (setting, new) {
            (Setting::Count(setting), Some(New::Count(new))) => {
                previous.aset(key, setting.swap(new, Ordering::Relaxed))?;
            }
            (Setting::Count(setting), _) => previous.aset(key, setting.load(Ordering::Relaxed))?,
            (Setting::Millis(setting), Some(New::Millis(new))) => {
                previous.aset(key, setting.swap(new, Ordering::Relaxed))?;
            }
            (Setting::Millis(setting), _) => previous.aset(key, setting.load(Ordering::Relaxed))?,
            (Setting::Flag(setting), Some(New::Flag(new))) => {
                previous.aset(key, setting.swap(new, Ordering::Relaxed))?;
            }
            (Setting::Flag(setting), _) => previous.aset(key, setting.load(Ordering::Relaxed))?,
            (Setting::Route(setting), new) => {
                let before = match new {
                    Some(New::Route(route)) => setting.swap(route_code(route), Ordering::Relaxed),
                    _ => setting.load(Ordering::Relaxed),
                };
                previous.aset(key, ruby.to_symbol(route_of(before).name()))?;
            }
        }
    }
    Ok(previous)
}

/// `SPILL_BYTES` and `DRAIN_BYTES` as they are now.
pub(crate) fn spill_bytes() -> (usize, usize) {
    (
        SPILL_BYTES.load(Ordering::Relaxed),
        DRAIN_BYTES.load(Ordering::Relaxed),
    )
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
    /// See `UNHELD_BYTES`.
    pub(crate) unheld_bytes: usize,
    /// See `BUFFERS_ONLY`.
    pub(crate) buffers_only: bool,
    /// See `DECIMAL_ROUTE`.
    pub(crate) decimal_route: Route,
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
            unheld_bytes: UNHELD_BYTES.load(Ordering::Relaxed),
            buffers_only: BUFFERS_ONLY.load(Ordering::Relaxed),
            decimal_route: route_of(DECIMAL_ROUTE.load(Ordering::Relaxed)),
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
    /// Whether `writer` is the one that starts with a dictionary.
    dictionary: bool,
}

impl Actor {
    fn new(choice: Choice, dictionary: ArrowColumnWriter, direct: ArrowColumnWriter) -> Self {
        match choice {
            Choice::Sample => Self {
                writer: dictionary,
                other: Some(direct),
                dictionary: true,
            },
            Choice::Dictionary => Self {
                writer: dictionary,
                other: None,
                dictionary: true,
            },
            Choice::Direct => Self {
                writer: direct,
                other: None,
                dictionary: false,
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
                self.dictionary = false;
            }
        }
        let array = parts.into_array(lane.kind)?;
        for leaf in compute_leaves(&lane.field, &array)? {
            self.writer.write(&leaf)?;
        }
        Ok(())
    }

    /// Whether the chunk is known to be written with a dictionary.
    fn keeps_dictionary(&self) -> bool {
        self.dictionary && self.other.is_none()
    }

    /// Ends the chunk: its pages, ready to go into the file.
    fn close(self) -> Result<ArrowColumnChunk, ScanError> {
        Ok(self.writer.close()?)
    }
}

/// What a hand-off holds for one column chunk.
struct Job {
    /// The rows; `None` for a hand-off that only ends the chunk.
    parts: Option<Parts>,
    /// Their raw bytes.
    bytes: usize,
    /// Whether the chunk ends with these rows: its row group is complete.
    last: bool,
}

/// One column chunk of a row group that is not in the file yet: the
/// hand-offs waiting for it, and what they are encoded into.
struct Seat {
    /// The hand-offs nobody has started on, oldest first.
    jobs: VecDeque<Job>,
    /// Their raw bytes.
    bytes: usize,
    /// The encoder of the chunk; `None` while a thread encodes with it,
    /// and once the chunk is complete. In a box: an encoder is three
    /// kilobytes, and goes from here to a thread and back with every
    /// hand-off.
    actor: Option<Box<Actor>>,
    /// The chunk, once its last rows are encoded.
    chunk: Option<Box<ArrowColumnChunk>>,
}

/// A row group that is not in the file yet.
struct Group {
    /// One per column.
    seats: Vec<Seat>,
    /// The seats that have hand-offs waiting and no thread at work on
    /// them: those a thread can take.
    ready: usize,
    /// The seats whose chunk is complete.
    complete: usize,
    /// The raw bytes that were handed off to it.
    raw: usize,
}

/// What one thread has taken to encode: every hand-off that was waiting
/// for one column chunk, and the encoder of the chunk. While a thread has
/// them, no other thread has anything of that chunk, so its rows are
/// encoded in the order they were handed off.
struct Task {
    /// The row group, by its index in the file.
    group: usize,
    column: usize,
    actor: Box<Actor>,
    jobs: VecDeque<Job>,
    bytes: usize,
}

/// What the encoder threads of a file and the thread that appends to it
/// share. Everything in it is plain Rust: it holds no Ruby value, and may
/// be dropped by whichever thread lets go of it last.
struct Shared {
    lanes: Vec<Lane>,
    state: Mutex<State>,
    /// Signalled for the encoder threads: rows were handed off, or the
    /// file is over.
    work: Condvar,
    /// Signalled for the thread that appends, when it waits: a hand-off
    /// was encoded, a row group went into the file, an encoder thread
    /// failed or ended, there is something for it to write to the IO, or
    /// Ruby has an interrupt for it.
    news: Condvar,
    /// Set, under the lock, when the file is over for whatever reason. An
    /// encoder thread reads it without the lock between two hand-offs.
    stopped: AtomicBool,
    /// See `ENCODE`.
    encode: bool,
    /// See `SINK_DELAY_MS`.
    sink_delay: Duration,
    /// See `ENCODE_DELAY_MS`.
    encode_delay: Duration,
    /// See `FAULT`.
    fault: Rigged,
    /// The memory the file is spliced into, if it goes to an IO.
    spill: Option<Arc<Spill>>,
    /// Stops the sink from writing; see `Sink`.
    dead: Arc<AtomicBool>,
}

struct State {
    /// The row groups that are not in the file yet, in the order they go
    /// there. A row group is taken off the front when it is spliced.
    groups: VecDeque<Group>,
    /// The index in the file of the row group at the front.
    first: usize,
    /// How many row groups are in the file.
    spliced: usize,
    /// The file as arrow-rs has it. `None` while a thread splices a row
    /// group into it, which is what makes the splices one at a time and
    /// in order, and for good once the file was finished or given up.
    file: Option<SerializedFileWriter<Sink>>,
    /// The raw bytes that were handed off and are not encoded yet.
    queued: usize,
    /// The raw bytes of the row groups that are not in the file yet:
    /// what was handed off to them, encoded or not.
    held: usize,
    /// The first failure of an encoder thread, until the thread that
    /// appends takes it to raise it.
    error: Option<ScanError>,
    /// Whether the file is over: finished, failed or given up. Nothing
    /// is encoded or spliced after this.
    stopped: bool,
    /// Set by Ruby's unblock function; makes a wait of the thread that
    /// appends return.
    interrupted: bool,
    /// Whether the thread that appends is waiting on `news`.
    waiting: bool,
    /// The encoder threads that have not ended.
    live: usize,
    /// Those of them that wait for work.
    idle: usize,
}

/// What a thread found to do.
///
/// The file is held in place, large as it is beside a task: what was
/// found is on the stack of the thread that looked, for the one step it
/// takes, and a box would be an allocation for every row group and
/// nothing saved.
#[allow(clippy::large_enum_variant)]
enum Found {
    Splice(SerializedFileWriter<Sink>, Group),
    Encode(Task),
    Nothing,
}

/// Parts of a file that nothing will be made of any more: what was open
/// when the file failed or was given up. They are arrow-rs's to take
/// apart, which is done under `guard`, and outside the lock.
struct Scrap {
    groups: VecDeque<Group>,
    file: Option<SerializedFileWriter<Sink>>,
    actor: Option<Box<Actor>>,
    chunk: Option<Box<ArrowColumnChunk>>,
}

impl Scrap {
    fn none() -> Self {
        Self::of(VecDeque::new(), None)
    }

    fn of(groups: VecDeque<Group>, file: Option<SerializedFileWriter<Sink>>) -> Self {
        Self {
            groups,
            file,
            actor: None,
            chunk: None,
        }
    }
}

impl Drop for Scrap {
    fn drop(&mut self) {
        let groups = mem::take(&mut self.groups);
        let file = self.file.take();
        let actor = self.actor.take();
        let chunk = self.chunk.take();
        if groups.is_empty() && file.is_none() && actor.is_none() && chunk.is_none() {
            return;
        }
        // An encoder that failed may be in any state.
        let _ = guard(move || {
            drop((groups, actor, chunk));
            // Last: the file writer writes what it has buffered as it is
            // dropped, to a sink that by now takes it and writes nothing.
            drop(file);
            Ok(())
        });
    }
}

fn wait<'a>(condvar: &Condvar, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
    condvar.wait(state).unwrap_or_else(PoisonError::into_inner)
}

const WRONG_WIDTH: &str = "a hand-off does not have the columns of the file";
const NO_FILE: &str = "the file of an open writer is not there to be finished";
const STOPPED: &str = "rows were handed off to a file that is over";
const DIED: &str = "an encoder thread stopped in the middle of a column chunk";

impl State {
    /// The next thing for a thread to do: the row group at the front, if
    /// it is complete and no thread is splicing, or else the hand-offs of
    /// a column chunk that no thread is at work on. Of those, the chunk
    /// is of the oldest row group that has any, and within it the one
    /// with the most bytes waiting: a row group is then complete as soon
    /// as it can be, and no column is left behind the others.
    fn find(&mut self) -> Found {
        if self.stopped {
            return Found::Nothing;
        }
        let complete = self
            .groups
            .front()
            .is_some_and(|group| group.complete == group.seats.len());
        if complete {
            if let Some(file) = self.file.take() {
                match self.groups.pop_front() {
                    Some(group) => {
                        self.first += 1;
                        return Found::Splice(file, group);
                    }
                    None => self.file = Some(file),
                }
            }
        }
        for (at, group) in self.groups.iter_mut().enumerate() {
            if group.ready == 0 {
                continue;
            }
            let mut best: Option<(usize, usize)> = None;
            for (column, seat) in group.seats.iter().enumerate() {
                let takes = seat.actor.is_some() && !seat.jobs.is_empty();
                if takes && best.is_none_or(|(_, bytes)| seat.bytes > bytes) {
                    best = Some((column, seat.bytes));
                }
            }
            let Some((column, _)) = best else {
                continue;
            };
            let Some(seat) = group.seats.get_mut(column) else {
                continue;
            };
            let Some(actor) = seat.actor.take() else {
                continue;
            };
            group.ready = group.ready.saturating_sub(1);
            return Found::Encode(Task {
                group: self.first + at,
                column,
                actor,
                jobs: mem::take(&mut seat.jobs),
                bytes: mem::take(&mut seat.bytes),
            });
        }
        Found::Nothing
    }

    /// Ends the file as one that failed with `error`, unless it is over
    /// already, and returns what was open to be dropped. The first
    /// failure is the one that is kept.
    fn fail(&mut self, error: ScanError) -> Scrap {
        if self.stopped {
            return Scrap::none();
        }
        self.error = Some(error);
        self.stop()
    }

    /// Ends the file, and returns what was open to be dropped.
    fn stop(&mut self) -> Scrap {
        self.stopped = true;
        self.queued = 0;
        self.held = 0;
        Scrap::of(mem::take(&mut self.groups), self.file.take())
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update of the state is a few assignments that cannot fail
        // halfway, and arrow-rs is never called with the lock held, so a
        // poisoned lock still guards a consistent state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Tells the thread that appends that something it may be waiting
    /// for has happened.
    fn tell(&self, state: &State) {
        if state.waiting {
            self.news.notify_all();
        }
    }

    /// Ends the file for the threads: they stop at their next hand-off,
    /// and whatever was waiting is dropped. May be called more than once.
    fn cancel(&self) {
        let scrap = {
            let mut state = self.lock();
            let scrap = state.stop();
            self.stopped.store(true, Ordering::Release);
            scrap
        };
        self.work.notify_all();
        self.news.notify_all();
        self.release();
        // Outside the lock: the threads need it to learn that they are
        // done.
        drop(scrap);
    }

    /// Lets go the encoder thread that waits for the thread that appends
    /// to make room in the spill: the file is over, and the sink dead.
    fn release(&self) {
        if let Some(spill) = &self.spill {
            spill.wake();
        }
    }

    /// Ends the file as one that failed with `error`; see `State::fail`.
    /// From here on the sink takes what is written to it and keeps none
    /// of it: the thread that appends is yet to hear of the failure, and
    /// until then nothing more of a file that is lost is to reach its
    /// destination.
    fn fail(&self, state: &mut State, error: ScanError) -> Scrap {
        self.dead.store(true, Ordering::Release);
        self.stopped.store(true, Ordering::Release);
        self.release();
        state.fail(error)
    }

    /// Whether there is something in the spill for the thread that
    /// appends to write to the IO.
    fn spilled(&self) -> bool {
        self.spill.as_ref().is_some_and(|spill| spill.due())
    }

    /// Whether a wait for `want` is over: it is met, or the thread that
    /// appends has something to write to the IO first.
    fn over(&self, want: Want, state: &State) -> bool {
        want.met(state) || self.spilled()
    }

    /// Tells the thread that appends, if it waits, to look at the spill.
    fn ring(&self) {
        let state = self.lock();
        self.tell(&state);
    }

    /// Does what there is to do for the file, one thing after the other:
    /// what an encoder thread does for as long as the file is open
    /// (`linger`), and what the thread that appends does for a file
    /// without threads, until nothing is left. Calls no Ruby.
    fn work(&self, linger: bool) {
        let mut state = self.lock();
        loop {
            match state.find() {
                Found::Splice(file, group) => {
                    drop(state);
                    let raw = group.raw;
                    let outcome = self.splice(file, group);
                    state = self.lock();
                    let scrap = match outcome {
                        Ok(file) if state.stopped => Scrap::of(VecDeque::new(), Some(file)),
                        Ok(file) => {
                            state.file = Some(file);
                            state.spliced += 1;
                            state.held = state.held.saturating_sub(raw);
                            Scrap::none()
                        }
                        Err(error) => self.fail(&mut state, error),
                    };
                    state = self.settle(state, scrap);
                }
                Found::Encode(task) => {
                    drop(state);
                    if linger && self.fault == Rigged::Panic {
                        // What no `guard` catches: see `Worker::drop`.
                        panic!("an encoder thread was asked to panic");
                    }
                    let (group, column, bytes) = (task.group, task.column, task.bytes);
                    let outcome = self.encode(task);
                    state = self.lock();
                    state.queued = state.queued.saturating_sub(bytes);
                    let scrap = match outcome {
                        Ok(done) if state.stopped => done.scrap(),
                        Ok(done) => {
                            let first = state.first;
                            let seat =
                                state
                                    .groups
                                    .get_mut(group.wrapping_sub(first))
                                    .map(|group| {
                                        let seat = group.seats.get_mut(column);
                                        (&mut group.ready, &mut group.complete, seat)
                                    });
                            match (seat, done) {
                                (Some((_, complete, Some(seat))), Done::Chunk(chunk)) => {
                                    seat.chunk = Some(chunk);
                                    *complete += 1;
                                    Scrap::none()
                                }
                                (Some((ready, _, Some(seat))), Done::Open(actor)) => {
                                    seat.actor = Some(actor);
                                    if !seat.jobs.is_empty() {
                                        *ready += 1;
                                    }
                                    Scrap::none()
                                }
                                // Not reached: a row group stays where it
                                // is while a thread has one of its chunks.
                                (_, done) => {
                                    drop(self.fail(&mut state, ScanError::Format(DIED.to_owned())));
                                    done.scrap()
                                }
                            }
                        }
                        Err(error) => self.fail(&mut state, error),
                    };
                    state = self.settle(state, scrap);
                }
                Found::Nothing if linger && !state.stopped => {
                    state.idle += 1;
                    state = wait(&self.work, state);
                    state.idle = state.idle.saturating_sub(1);
                }
                Found::Nothing => return,
            }
        }
    }

    /// After a step of `work`: wakes whoever the step is news for, and
    /// drops what it left over, with the lock released for that.
    fn settle<'a>(&'a self, state: MutexGuard<'a, State>, scrap: Scrap) -> MutexGuard<'a, State> {
        let stopped = state.stopped;
        if stopped {
            self.stopped.store(true, Ordering::Release);
        }
        self.tell(&state);
        drop(state);
        if stopped {
            // The file failed: the other threads have nothing left to do.
            self.work.notify_all();
        }
        drop(scrap);
        self.lock()
    }

    /// Encodes the hand-offs of `task`, in their order. The encoder and
    /// the rows are arrow-rs's to work on and to drop, also when it
    /// fails: all of it under `guard`.
    fn encode(&self, task: Task) -> Result<Done, ScanError> {
        let Task {
            column,
            mut actor,
            jobs,
            ..
        } = task;
        guard(move || {
            let Some(lane) = self.lanes.get(column) else {
                return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
            };
            if !self.encode_delay.is_zero() {
                thread::sleep(self.encode_delay);
            }
            for job in jobs {
                // A file that is over needs none of this.
                if self.stopped.load(Ordering::Acquire) {
                    return Ok(Done::Open(actor));
                }
                if let Some(parts) = job.parts {
                    if self.encode {
                        actor.accept(lane, parts)?;
                    }
                }
                if job.last {
                    return Ok(Done::Chunk(Box::new(actor.close()?)));
                }
            }
            Ok(Done::Open(actor))
        })
    }

    /// Writes `group`, whose chunks are complete, into the file as its
    /// next row group, and gives the file back.
    fn splice(
        &self,
        file: SerializedFileWriter<Sink>,
        group: Group,
    ) -> Result<SerializedFileWriter<Sink>, ScanError> {
        if !self.pause() {
            // The file is over; whoever ended it drops what is left.
            return Ok(file);
        }
        let mut file = file;
        guard(move || {
            let mut writer = file.next_row_group()?;
            for seat in group.seats {
                let Some(chunk) = seat.chunk else {
                    return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
                };
                (*chunk).append_to_row_group(&mut writer)?;
            }
            writer.close()?;
            // arrow-rs keeps the last kilobytes of what it writes until
            // there are more. A row group is to be in the sink whole when
            // it is said to be in the file: what is held of it here is
            // then what the spill counts, and nothing besides.
            file.flush().map_err(ScanError::from)?;
            Ok(file)
        })
    }

    /// Sleeps for the delay a test asked for, if any. `false` if the file
    /// is over, which also ends the sleep early.
    fn pause(&self) -> bool {
        if self.sink_delay.is_zero() {
            return true;
        }
        let until = Instant::now() + self.sink_delay;
        let mut state = self.lock();
        loop {
            if state.stopped {
                return false;
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return true;
            }
            state = self
                .work
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

/// What became of a task.
enum Done {
    /// The chunk goes on: its encoder, for the hand-offs to come.
    Open(Box<Actor>),
    /// The chunk is complete.
    Chunk(Box<ArrowColumnChunk>),
}

impl Done {
    /// For a file that is over: this, to be dropped.
    fn scrap(self) -> Scrap {
        let mut scrap = Scrap::none();
        match self {
            Done::Open(actor) => scrap.actor = Some(actor),
            Done::Chunk(chunk) => scrap.chunk = Some(chunk),
        }
        scrap
    }
}

/// An encoder thread. It is never joined and never touches Ruby: all it
/// holds is Rust memory, which it gives back when the file is over.
struct Worker {
    shared: Arc<Shared>,
    /// The thread's entry in the count of the process; `None` once it
    /// was taken out.
    counted: Option<LiveWorker>,
}

/// The stack of an encoder thread: what a thread gets from Rust by
/// default. The columns of a file to write are flat, and arrow-rs encodes
/// them without recursion; the stack is address space, not memory, until
/// it is touched.
const WORKER_STACK: usize = 2 << 20;

impl Worker {
    /// Starts one more encoder thread for `shared`, which the caller has
    /// counted in `State::live`. `false` if no thread could be had; the
    /// count is then taken back.
    fn spawn(shared: &Arc<Shared>) -> bool {
        // Counted before the thread exists, so that nothing that looks
        // right after this can miss it.
        let worker = Worker {
            shared: Arc::clone(shared),
            counted: Some(LiveWorker::new()),
        };
        if !SPAWN.load(Ordering::Relaxed) {
            return false;
        }
        // If this fails, the closure is dropped right here, and the
        // worker in it takes itself off the books.
        let started = thread::Builder::new()
            .name("parket-encode".to_owned())
            .stack_size(WORKER_STACK)
            .spawn(move || worker.run())
            .is_ok();
        if started {
            LiveWorker::started();
        }
        started
    }

    fn run(self) {
        block_signals();
        sink::encoder_thread();
        self.shared.work(true);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Off the books of the process before those of the file: whoever
        // waits for the file's threads to be gone finds the count of the
        // process already down.
        drop(self.counted.take());
        let scrap = {
            let mut state = self.shared.lock();
            state.live = state.live.saturating_sub(1);
            // A thread that ends by a panic had a hand-off in its hands
            // that will never be encoded, and `guard` did not catch it.
            // The thread that appends must then get an error, not wait
            // for a row group that will never be complete.
            if thread::panicking() {
                self.shared
                    .fail(&mut state, ScanError::Format(DIED.to_owned()))
            } else {
                Scrap::none()
            }
        };
        self.shared.work.notify_all();
        self.shared.news.notify_all();
        drop(scrap);
    }
}

/// What the thread that appends waits for.
#[derive(Clone, Copy)]
enum Want {
    /// Room for a hand-off: fewer bytes waiting than `queue`, and, if the
    /// hand-off opens a row group (`opens` is the number opened so far),
    /// fewer than `most` of them not in the file yet, which hold fewer
    /// raw bytes than `budget` unless they are fewer than `fewest`. See
    /// `OPEN_GROUPS`.
    Room {
        queue: usize,
        opens: Option<usize>,
        most: usize,
        fewest: usize,
        budget: usize,
    },
    /// Every one of the `opened` row groups in the file.
    Spliced { opened: usize },
}

impl Want {
    /// Whether the wait is over: what was waited for is there, or the
    /// file has failed and there is an error to raise instead.
    fn met(self, state: &State) -> bool {
        if state.error.is_some() || state.stopped {
            return true;
        }
        match self {
            Want::Room {
                queue,
                opens,
                most,
                fewest,
                budget,
            } => {
                state.queued < queue
                    && opens.is_none_or(|opened| {
                        let open = opened.saturating_sub(state.spliced);
                        open < most && (open < fewest || state.held < budget)
                    })
            }
            Want::Spliced { opened } => state.spliced >= opened,
        }
    }
}

/// A wait of the thread that appends, as it is made with the GVL
/// released.
struct Waiting<'a> {
    shared: &'a Shared,
    want: Want,
}

impl Blocking for Waiting<'_> {
    fn block(&self) {
        let mut state = self.shared.lock();
        state.waiting = true;
        while !(mem::take(&mut state.interrupted) || self.shared.over(self.want, &state)) {
            state = wait(&self.shared.news, state);
        }
        state.waiting = false;
    }

    fn unblock(&self) {
        // The flag, rather than a bare notification, because Ruby may
        // call this before `block` has started to wait.
        self.shared.lock().interrupted = true;
        self.shared.news.notify_all();
    }
}

/// The wait for the encoder threads of a file that is over.
struct Leaving<'a> {
    shared: &'a Shared,
    until: Instant,
}

impl Blocking for Leaving<'_> {
    fn block(&self) {
        self.shared.gone(self.until, true);
    }

    fn unblock(&self) {
        self.shared.lock().interrupted = true;
        self.shared.news.notify_all();
    }
}

impl Shared {
    /// Waits, with the GVL held, until `want` is met or there is
    /// something to write to the IO, or until `until`. Whether the wait
    /// is over for one of the two.
    fn linger(&self, want: Want, until: Instant) -> bool {
        let mut state = self.lock();
        state.waiting = true;
        let met = loop {
            if self.over(want, &state) {
                break true;
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break false;
            }
            state = self
                .news
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        };
        state.waiting = false;
        met
    }

    /// Waits until every encoder thread has ended, or until `until`; if
    /// `interruptible`, which a wait without the GVL has to be, also
    /// until Ruby's unblock function is called. Whether they are gone.
    /// Calls no Ruby.
    fn gone(&self, until: Instant, interruptible: bool) -> bool {
        let mut state = self.lock();
        loop {
            if state.live == 0 {
                return true;
            }
            let left = until.saturating_duration_since(Instant::now());
            if (interruptible && mem::take(&mut state.interrupted)) || left.is_zero() {
                return false;
            }
            state = self
                .news
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

/// How a wait of the thread that appends ended.
pub(crate) enum Waited {
    /// What was waited for is there.
    Met,
    /// There is something to write to the IO, which is the caller's to
    /// do: `write` is Ruby code. The wait is to be made again after.
    Drain,
    /// Nothing is known: the wait is to be made again. It was made with
    /// the GVL released, and Ruby may have run code when it was taken
    /// back, so the engine is not looked at again from here.
    Again,
}

/// Why a wait of the thread that appends ended without what it was for.
pub(crate) enum Halt {
    /// An encoder thread, or the sink, failed. The file is lost.
    Failed(ScanError),
    /// Ruby has something for the thread that is to be acted on now: an
    /// exception raised in it, a kill, a signal. The file is as it was.
    Raised(Error),
}

/// The file being written, as the thread that appends has it: the two
/// factories its column writers come from, the count of its row groups,
/// and what it shares with the encoder threads.
pub(crate) struct Engine {
    shared: Arc<Shared>,
    /// Makes the column writers that start with a dictionary.
    dictionary: ArrowRowGroupWriterFactory,
    /// Makes those that write the direct encoding of their column.
    direct: ArrowRowGroupWriterFactory,
    /// How many row groups were opened.
    opened: usize,
    /// Whether the last of them takes more rows.
    open: bool,
    /// The most encoder threads the file gets; 0 for a file that the
    /// thread that appends encodes itself.
    threads: usize,
    /// See `QUEUE_BYTES` and `LONG_QUEUE_BYTES`.
    queue_bytes: usize,
    long_queue_bytes: usize,
    /// Whether the rows of the next hand-off are long values; see
    /// `Engine::expect`.
    long: bool,
    /// See `OPEN_GROUPS`: the most row groups that are not in the file
    /// yet, and the raw bytes from which on no more are opened.
    open_groups: usize,
    open_bytes: usize,
    /// See `INLINE_CLOSE`.
    inline_close: bool,
    /// See `SMALL_BYTES` and `GATHER_BYTES`.
    small_bytes: usize,
    gather_bytes: usize,
    /// The raw bytes that were handed off so far.
    handed: usize,
    /// How long the waits of the thread that appends may add up to with
    /// the GVL held; see `Engine::wait`.
    hold: Duration,
    /// How long they have, since the GVL was last released for one.
    held: Duration,
    /// The file writer, from when the footer is written.
    finished: Option<SerializedFileWriter<Sink>>,
    /// The bytes of the file before its footer, once that is written.
    body: u64,
    /// Stops the sink from writing; see `Sink`.
    dead: Arc<AtomicBool>,
    /// The process that opened the file.
    pid: u32,
}

/// What ends a file from outside of every call of its writer: the same
/// as the engine does when it is dropped, for a writer that cannot be
/// asked for its engine. See `Writer::breach`.
pub(crate) struct Switch {
    shared: Arc<Shared>,
    pid: u32,
}

impl Switch {
    /// Whether this process is the one that opened the file.
    pub(crate) fn ours(&self) -> bool {
        process::id() == self.pid
    }

    /// Has the thread that appends come back to Ruby: a wait of it
    /// returns, and a stretch of an append that it makes with the GVL
    /// released ends where it next looks. What Ruby's unblock function
    /// does; it calls no Ruby, and may run on any thread.
    pub(crate) fn interrupt(&self) {
        // The flag, rather than a bare notification, because Ruby may
        // call this before the thread has started to wait.
        self.shared.lock().interrupted = true;
        self.shared.news.notify_all();
    }

    /// Ends the file: the sink writes nothing more, and the encoder
    /// threads are told. Neither waits for them nor calls Ruby.
    pub(crate) fn off(&self) {
        // In a forked child the file is not this process's to end, and
        // a lock may be held by a thread that does not exist here.
        if process::id() != self.pid {
            return;
        }
        self.shared.dead.store(true, Ordering::Release);
        self.shared.cancel();
    }
}

/// The sync of a file, as a wait with the GVL released.
struct Syncing<'a> {
    sink: &'a Sink,
    /// How it went, once it was made.
    outcome: Mutex<Option<io::Result<()>>>,
}

impl Blocking for Syncing<'_> {
    fn block(&self) {
        let outcome = self.sink.sync();
        *self.outcome.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
    }

    fn unblock(&self) {
        // Nothing cuts a sync short.
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Before anything of the file goes: the file writer writes what
        // it has buffered as it is dropped, and a file is only ever
        // complete by `finish`.
        self.dead.store(true, Ordering::Release);
        if self.stranger().is_some() {
            // A process forked from the one that opened the file. The
            // encoder threads do not exist here, a lock one of them held
            // at that moment stays locked for good, and the file is not
            // this process's: nothing is told, waited for or locked.
            return;
        }
        // This is also all that the GC does to a writer nobody closed,
        // apart from freeing it: the threads are told, and not waited for.
        self.shared.cancel();
        let finished = self.finished.take();
        let _ = guard(move || {
            drop(finished);
            Ok(())
        });
    }
}

impl Engine {
    /// Starts the file of `plan` on `sink`, to be encoded by up to
    /// `threads` threads. Nothing is written yet, and no thread started.
    pub(crate) fn open(
        sink: Sink,
        plan: &Plan,
        columns: &[ColumnSpec],
        options: &Options,
        threads: usize,
        row_group_bytes: usize,
    ) -> Result<Self, ScanError> {
        guard(|| {
            let dead = sink.dead();
            let spill = sink.spilled().cloned();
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
            let shared = Arc::new(Shared {
                lanes,
                state: Mutex::new(State {
                    groups: VecDeque::new(),
                    first: 0,
                    spliced: 0,
                    file: Some(file),
                    queued: 0,
                    held: 0,
                    error: None,
                    stopped: false,
                    interrupted: false,
                    waiting: false,
                    live: 0,
                    idle: 0,
                }),
                work: Condvar::new(),
                news: Condvar::new(),
                stopped: AtomicBool::new(false),
                encode: ENCODE.load(Ordering::Relaxed),
                sink_delay: Duration::from_millis(SINK_DELAY_MS.load(Ordering::Relaxed)),
                encode_delay: Duration::from_millis(ENCODE_DELAY_MS.load(Ordering::Relaxed)),
                fault: Rigged::current(),
                spill,
                dead: Arc::clone(&dead),
            });
            if let Some(spill) = &shared.spill {
                // Weak: the spill is held by the file writer, which the
                // state it would hold on to holds.
                let waiter = Arc::downgrade(&shared);
                spill.set_bell(Box::new(move || {
                    if let Some(shared) = waiter.upgrade() {
                        shared.ring();
                    }
                }));
            }
            let open_groups = match OPEN_GROUPS.load(Ordering::Relaxed) {
                0 => threads.max(FEWEST_OPEN_GROUPS),
                most => most,
            };
            let open_bytes = match OPEN_BYTES.load(Ordering::Relaxed) {
                0 => row_group_bytes.saturating_mul(3).min(MOST_OPEN_BYTES),
                budget => budget,
            };
            Ok(Self {
                shared,
                dictionary,
                direct,
                opened: 0,
                open: false,
                // More threads than there can be column chunks in the
                // making at once would have nothing to do.
                threads: threads.min(columns.len().saturating_mul(open_groups)),
                queue_bytes: QUEUE_BYTES.load(Ordering::Relaxed).max(1),
                long_queue_bytes: LONG_QUEUE_BYTES.load(Ordering::Relaxed),
                long: false,
                open_groups,
                open_bytes,
                inline_close: INLINE_CLOSE.load(Ordering::Relaxed),
                small_bytes: SMALL_BYTES.load(Ordering::Relaxed),
                gather_bytes: GATHER_BYTES.load(Ordering::Relaxed),
                handed: 0,
                hold: pipeline::hold(),
                held: Duration::ZERO,
                finished: None,
                body: 0,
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

    /// The file the bytes went to, if they went to one, once the footer
    /// is written.
    pub(crate) fn file(&self) -> Option<&File> {
        self.finished.as_ref().and_then(|file| file.inner().file())
    }

    /// What ends the file without the engine; see `Switch`.
    pub(crate) fn switch(&self) -> Switch {
        Switch {
            shared: Arc::clone(&self.shared),
            pid: self.pid,
        }
    }

    /// Whether the file goes to an IO, and there is something of it for
    /// the thread that appends to write there now.
    pub(crate) fn spilled(&self) -> bool {
        self.shared.spilled()
    }

    /// Moves what the file has for an IO into `into`, which is empty:
    /// all of it if `whole`, and else what is worth a call. Whether
    /// there was anything. `delivered` is to follow once it is written;
    /// see `sink::Spill`.
    pub(crate) fn take_spilled(&self, into: &mut Vec<u8>, whole: bool) -> bool {
        self.shared
            .spill
            .as_ref()
            .is_some_and(|spill| spill.take(into, whole))
    }

    pub(crate) fn delivered(&self) {
        if let Some(spill) = &self.shared.spill {
            spill.delivered();
        }
    }

    /// The most bytes an IO is given in one call.
    pub(crate) fn piece(&self) -> usize {
        self.shared
            .spill
            .as_ref()
            .map_or(usize::MAX, |spill| spill.piece())
    }

    /// Says whether the rows of the next hand-off are long values: rows
    /// whose bytes are mostly those of one column. See
    /// `LONG_QUEUE_BYTES`.
    pub(crate) fn expect(&mut self, long: bool) {
        self.long = long;
    }

    /// What the next hand-off waits for; see `make_room`.
    fn room(&self) -> Want {
        Want::Room {
            queue: match self.threads {
                // A file without threads has nobody to wait for: what it
                // has gathered is encoded by the hand-off itself.
                0 => usize::MAX,
                // And one thread encodes one column chunk at a time,
                // whatever waits.
                1 => self.queue_bytes,
                _ if self.long => self.long_queue_bytes.max(self.queue_bytes),
                _ => self.queue_bytes,
            },
            opens: (!self.open).then_some(self.opened),
            most: self.open_groups,
            fewest: FEWEST_OPEN_GROUPS,
            budget: self.open_bytes,
        }
    }

    /// Waits until there is room for the next hand-off: until fewer raw
    /// bytes than the queue takes are waiting to be encoded, and, if the
    /// hand-off opens a row group, until the row groups that are waiting
    /// to go into the file leave room for one more. An `Ok` means the
    /// hand-off can be made; nothing was changed either way.
    pub(crate) fn make_room(&mut self, ruby: &Ruby) -> Result<Waited, Halt> {
        let want = self.room();
        self.wait(ruby, want)
    }

    /// As `make_room`, for a thread that has released the GVL for the
    /// length of an append and waits without it from the start. Whether
    /// there is room. If not, the thread is wanted where it holds the
    /// GVL: Ruby has an interrupt for it, the file has failed, which is
    /// for `make_room` to find, or there are bytes to write to the IO.
    /// Nothing was changed either way. Calls no Ruby.
    pub(crate) fn make_room_unheld(&mut self) -> bool {
        let want = self.room();
        let mut state = self.shared.lock();
        state.waiting = true;
        let met = loop {
            if mem::take(&mut state.interrupted) || state.error.is_some() || state.stopped {
                break false;
            }
            if want.met(&state) {
                break true;
            }
            if self.shared.spilled() {
                break false;
            }
            state = wait(&self.shared.news, state);
        };
        state.waiting = false;
        met
    }

    /// Whether a thread that has released the GVL for the length of an
    /// append is wanted where it holds it, after a hand-off: Ruby has an
    /// interrupt for it, or there are bytes to write to the IO. What
    /// `Call::hand_off` looks for with the GVL held. Calls no Ruby.
    pub(crate) fn wanted(&self) -> bool {
        mem::take(&mut self.shared.lock().interrupted) || self.shared.spilled()
    }

    /// The failure of the file, if it has failed: what `make_room` would
    /// find, for a caller that has nothing to wait for.
    pub(crate) fn failure(&mut self) -> Option<ScanError> {
        let mut state = self.shared.lock();
        match state.error.take() {
            Some(error) => Some(error),
            None if state.stopped => Some(ScanError::Format(STOPPED.to_owned())),
            None => None,
        }
    }

    /// Waits until every row group that was opened is in the file. The
    /// last of them has to be ended first.
    pub(crate) fn await_groups(&mut self, ruby: &Ruby) -> Result<Waited, Halt> {
        let want = Want::Spliced {
            opened: self.opened,
        };
        self.wait(ruby, want)
    }

    /// Waits until `want` is met, or until there is something else for
    /// the caller to do first; see `Waited`. The caller makes the wait
    /// again for as long as it is not `Met`.
    ///
    /// A wait starts with the GVL held: giving it up costs nothing while
    /// no other Ruby thread wants it, and a whole time slice, about
    /// 100 ms, as soon as one does. But the waits of a writer come one
    /// after the other, as many as it hands off, and each is short: held
    /// through all of them, the GVL would be held for as long as the
    /// encoders are behind, which is the whole write for a caller that
    /// converts faster than they encode. So the time of the waits with
    /// the GVL held is added up, and once it comes to `hold`, the next
    /// wait is made with the GVL released, which lets every other Ruby
    /// thread run and starts the sum over.
    ///
    /// A wait with the GVL released ends when Ruby has an interrupt for
    /// this thread. One that is to be acted on now comes back as
    /// `Halt::Raised`; one that Ruby defers leaves the wait to be made
    /// again. Either way nothing of the engine is touched once the GVL
    /// is back: what Ruby runs then may be a continuation that brings
    /// this frame back long after the engine is gone, and the caller is
    /// the one who can tell.
    fn wait(&mut self, ruby: &Ruby, want: Want) -> Result<Waited, Halt> {
        {
            let mut state = self.shared.lock();
            if let Some(error) = state.error.take() {
                return Err(Halt::Failed(error));
            }
            if state.stopped {
                return Err(Halt::Failed(ScanError::Format(STOPPED.to_owned())));
            }
            if want.met(&state) {
                return Ok(Waited::Met);
            }
            if self.shared.spilled() {
                return Ok(Waited::Drain);
            }
        }
        if self.held < self.hold {
            let started = Instant::now();
            let over = self.shared.linger(want, started + (self.hold - self.held));
            self.held += started.elapsed();
            if over {
                return Ok(Waited::Again);
            }
        }
        self.held = Duration::ZERO;
        let waiting = Waiting {
            shared: &self.shared,
            want,
        };
        match gvl::without_gvl(ruby, &waiting) {
            Ok(()) => Ok(Waited::Again),
            Err(error) => Err(Halt::Raised(error)),
        }
    }

    /// Takes one hand-off: the rows of every column since the last, in
    /// the order of the columns; `None` for a hand-off without rows,
    /// which only ends the row group. They go to the row group that is
    /// open, and open one if none is. `last` says that the row group
    /// ends with them, and `closing` that the hand-off is the one `close`
    /// makes.
    ///
    /// The rows are encoded by the encoder threads, of which one more is
    /// started if none is idle and the file may have more. A file
    /// without threads has them encoded here, before this returns, and so
    /// has a file that is closed before it started a thread: one of less
    /// than a hand-off, which is written sooner than a thread is started
    /// and waited for.
    pub(crate) fn hand_off(
        &mut self,
        parts: Option<Vec<Parts>>,
        last: bool,
        closing: bool,
    ) -> Result<(), ScanError> {
        if parts
            .as_ref()
            .is_some_and(|parts| parts.len() != self.shared.lanes.len())
        {
            return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
        }
        let fresh = match self.open {
            true => None,
            false => Some(guard(|| self.new_group())?),
        };
        let width = self.shared.lanes.len();
        let jobs: Vec<Job> = match parts {
            Some(parts) => parts
                .into_iter()
                .map(|parts| Job {
                    bytes: parts.raw_bytes(),
                    parts: Some(parts),
                    last,
                })
                .collect(),
            None => (0..width)
                .map(|_| Job {
                    parts: None,
                    bytes: 0,
                    last,
                })
                .collect(),
        };
        let mut state = self.shared.lock();
        if state.stopped {
            let error = state
                .error
                .take()
                .unwrap_or_else(|| ScanError::Format(STOPPED.to_owned()));
            drop(state);
            // The column writers of a row group that never was.
            drop(Scrap::of(fresh.into_iter().collect(), None));
            return Err(error);
        }
        if let Some(group) = fresh {
            state.groups.push_back(group);
            self.opened += 1;
            self.open = true;
        }
        let Some(group) = state.groups.back_mut() else {
            return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
        };
        let mut bytes = 0usize;
        // The columns of the row group that are written with a
        // dictionary, as far as that is known; see `GATHER_BYTES`.
        let mut dictionaries = 0usize;
        for (seat, job) in group.seats.iter_mut().zip(jobs) {
            if seat.actor.is_some() && seat.jobs.is_empty() {
                group.ready += 1;
            }
            if seat
                .actor
                .as_ref()
                .is_some_and(|actor| actor.keeps_dictionary())
            {
                dictionaries += 1;
            }
            bytes = bytes.saturating_add(job.bytes);
            seat.bytes = seat.bytes.saturating_add(job.bytes);
            seat.jobs.push_back(job);
        }
        group.raw = group.raw.saturating_add(bytes);
        state.queued = state.queued.saturating_add(bytes);
        state.held = state.held.saturating_add(bytes);
        self.handed = self.handed.saturating_add(bytes);
        if last {
            self.open = false;
        }
        // No thread for what is encoded sooner than one is started: the
        // rows of a close, and all the rows of a file that is small so
        // far. A file that goes on gets its threads once it is not.
        let small = closing || self.handed <= self.small_bytes;
        let inline = self.threads == 0 || (small && self.inline_close && state.live == 0);
        // A file without threads that has many dictionaries in the making
        // lets the hand-offs wait until there are some, and then encodes
        // all that wait for a column, one column after the other, as an
        // encoder thread does; see `GATHER_BYTES`.
        let gathers = self.threads == 0
            && !last
            && !closing
            && dictionaries >= WIDE_DICTIONARIES
            && state.queued < self.gather_bytes;
        let start = !inline && state.idle == 0 && state.live < self.threads;
        if start {
            state.live += 1;
        }
        let wake = state.idle > 0;
        drop(state);
        if wake {
            self.shared.work.notify_all();
        }
        // No thread to be had for a file that has none: the rows are
        // encoded here, as if none had been asked for.
        let alone = start && !Worker::spawn(&self.shared) && self.shared.lock().live == 0;
        if (inline && !gathers) || alone {
            self.shared.work(false);
            if let Some(error) = self.shared.lock().error.take() {
                return Err(error);
            }
        }
        Ok(())
    }

    /// Ends the row group that is open, if one is, without more rows.
    pub(crate) fn end_group(&mut self, closing: bool) -> Result<(), ScanError> {
        if !self.open {
            return Ok(());
        }
        self.hand_off(None, true, closing)
    }

    /// The seats of the next row group. Each gets a column writer of
    /// either factory, and drops one of them at its first hand-off.
    /// Calls arrow-rs, so under `guard`.
    fn new_group(&self) -> Result<Group, ScanError> {
        let width = self.shared.lanes.len();
        let dictionary = self.dictionary.create_column_writers(self.opened)?;
        let direct = self.direct.create_column_writers(self.opened)?;
        if dictionary.len() != width || direct.len() != width {
            return Err(ScanError::Format(WRONG_WIDTH.to_owned()));
        }
        let seats = self
            .shared
            .lanes
            .iter()
            .zip(dictionary.into_iter().zip(direct))
            .map(|(lane, (dictionary, direct))| Seat {
                jobs: VecDeque::new(),
                bytes: 0,
                actor: Some(Box::new(Actor::new(lane.choice, dictionary, direct))),
                chunk: None,
            })
            .collect();
        Ok(Group {
            seats,
            ready: 0,
            complete: 0,
            raw: 0,
        })
    }

    /// Writes the footer, with `pairs` as the key-value metadata of the
    /// file, and returns what the footer says together with the size of
    /// the file. Every row group has to be in the file: `drain` comes
    /// first. The encoder threads have nothing left to do, and are told
    /// so; the footer is written here.
    pub(crate) fn finish(
        &mut self,
        pairs: Vec<(String, String)>,
    ) -> Result<(ParquetMetaData, u64), ScanError> {
        let file = {
            let mut state = self.shared.lock();
            if let Some(error) = state.error.take() {
                return Err(error);
            }
            let file = state.file.take();
            let scrap = state.stop();
            self.shared.stopped.store(true, Ordering::Release);
            drop(state);
            drop(scrap);
            file
        };
        self.shared.work.notify_all();
        let Some(file) = file else {
            return Err(ScanError::Format(NO_FILE.to_owned()));
        };
        let file = self.finished.insert(file);
        let body = &mut self.body;
        guard(|| {
            // Every row group is in the sink: a File the caller gave
            // must hold them and nothing else, or it gets no footer.
            file.flush().map_err(ScanError::from)?;
            *body = file.bytes_written() as u64;
            file.inner().intact(*body).map_err(ScanError::from)?;
            for (key, value) in pairs {
                file.append_key_value_metadata(KeyValue::new(key, value));
            }
            let metadata = file.finish()?;
            Ok((metadata, file.bytes_written() as u64))
        })
    }

    /// Has the operating system write the file, whose footer is written,
    /// to the device, with the GVL released: a sync takes milliseconds
    /// at best.
    ///
    /// Ruby acts on no interrupt here. The file is complete, and what a
    /// File the caller gave holds cannot be taken back: an exception
    /// from here would leave a complete file behind a `close` that
    /// raised. An interrupt waits for the `close` to return; one that
    /// is waiting already has Ruby refuse to let go of the GVL, and the
    /// sync is then made with it held.
    pub(crate) fn sync(&mut self, ruby: &Ruby) -> Result<(), ScanError> {
        let Some(file) = self.finished.as_ref() else {
            return Err(ScanError::Format(NO_FILE.to_owned()));
        };
        if self.shared.fault == Rigged::FileSync {
            return Err(io::Error::from_raw_os_error(libc::EIO).into());
        }
        let syncing = Syncing {
            sink: file.inner(),
            outcome: Mutex::new(None),
        };
        gvl::without_gvl_or_interrupts(ruby, &syncing);
        let made = syncing
            .outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Ok(made.unwrap_or_else(|| file.inner().sync())?)
    }

    /// Whether the sync of the directory is to fail; see `FAULT`.
    pub(crate) fn directory_fault(&self) -> bool {
        self.shared.fault == Rigged::DirectorySync
    }

    /// Takes the footer off a File the caller gave again: for a write
    /// that fails after the footer, whose file is not to pass for a
    /// complete one.
    pub(crate) fn unfooter(&self) {
        if let Some(file) = &self.finished {
            file.inner().cut(self.body);
        }
    }

    /// Ends the file for its encoder threads and waits, within limits,
    /// until they are gone: a writer that has returned from `close` or
    /// `abort`, or that has failed, is then not still at work.
    ///
    /// A thread stops at its next hand-off, so the wait is usually over
    /// in the time one takes to encode, and it starts with the GVL held.
    /// What is left of it after `hold` is made with the GVL released,
    /// ends when Ruby has an interrupt for this thread, and is given up
    /// after `LEAVE_WAIT` in any case: a thread that is still at work
    /// then is left to finish what it is in the middle of, and takes
    /// itself off the books when it is done. It writes nothing more: the
    /// sink is dead by then.
    ///
    /// No Ruby code runs here. The writer may be ending in an exception
    /// or a `break` that is yet to be resumed; see
    /// `gvl::without_gvl_or_interrupts`.
    pub(crate) fn leave(&mut self, ruby: &Ruby) {
        // In a forked child there are no threads to wait for, and the
        // lock may be held by one that no longer exists.
        if self.stranger().is_some() {
            return;
        }
        self.dead.store(true, Ordering::Release);
        self.shared.cancel();
        // An interrupt that was signalled while the writer waited is the
        // writer's, and has been acted on or will be. It is not to end
        // the wait below before that has begun.
        self.shared.lock().interrupted = false;
        if self.shared.gone(Instant::now() + self.hold, false) {
            return;
        }
        let leaving = Leaving {
            shared: &self.shared,
            until: Instant::now() + pipeline::LEAVE_WAIT,
        };
        gvl::without_gvl_or_interrupts(ruby, &leaving);
    }
}
