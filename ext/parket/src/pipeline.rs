//! `BatchSource`: decodes a plan's tasks inline or on worker threads and
//! hands batches to the consumer in task order under a byte budget.

use std::{
    cell::Cell,
    collections::VecDeque,
    mem, process,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak,
    },
    thread,
    time::{Duration, Instant},
};

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;
use magnus::{
    function,
    prelude::*,
    rb_sys::{protect, AsRawValue},
    Error, RHash, RModule, Ruby, TryConvert, Value,
};
use parquet::{
    arrow::arrow_reader::{ParquetRecordBatchReader, RowSelection, RowSelector},
    column::page::PageReader,
    errors::ParquetError,
    file::serialized_reader::SerializedPageReader,
};

use crate::{
    error::{block_signals, guard, guard_on_stack, Fail, ScanError, STACK_HEADROOM},
    ffi::{self, VALUE},
    gvl::{self, Blocking},
    pages::{Group, Metered, LOOK_WORK},
    plan::{group_rows, Cut, Sample, ScanPlan, Task},
    reader::Opened,
    source::CLOSED_READ,
};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason. The fixtures are a
    // few kilobytes each, far below every threshold here, so without these
    // no test would ever decode on a thread, let alone fill a budget.
    let singleton = module.singleton_class()?;
    singleton.define_private_method("_tuning", function!(tuning, -1))?;
    singleton.define_private_method("_live_workers", function!(live_workers, 0))?;
    singleton.define_private_method("_started_workers", function!(started_workers, 0))?;
    singleton.define_private_method("_sample_reads", function!(sample_reads, 0))?;
    singleton.define_private_method("_dropped_batches", function!(dropped_batches, 0))?;
    // SAFETY: registers a handler that does nothing but store to an atomic,
    // which is safe in the child of a fork however many threads the parent
    // had. The extension is never unloaded, so the handler stays valid.
    unsafe {
        libc::pthread_atfork(None, None, Some(forget_workers));
    }
    Ok(())
}

/// Runs in the child of a fork, where the threads that were counted do
/// not exist.
unsafe extern "C" fn forget_workers() {
    LIVE_WORKERS.store(0, Ordering::Release);
}

/// A scan estimated to read at most this many compressed bytes is decoded
/// by the calling thread: starting a thread and waking up for its batches
/// costs more than decoding a file this small.
static INLINE_BYTES: AtomicU64 = AtomicU64::new(128 * 1024);

/// The most bytes of decoded batches the workers of one scan may hold
/// ready before the consumer has taken them, however many workers there
/// are; see `READAHEAD_PER_WORKER`.
static READAHEAD_BYTES: AtomicUsize = AtomicUsize::new(64 << 20);

/// How many bytes of decoded batches a scan may hold ready for each of
/// its workers, up to `READAHEAD_BYTES` in all.
///
/// What is held ready is memory that a scan on the calling thread does
/// not use, and holding more than the workers need to keep going buys
/// nothing. Measured on two million rows of five columns, as the most
/// memory the process ever held: a scan of rows on one thread, which
/// decodes its one row group as far ahead as it may, peaked at 98 MB
/// with 64 MiB to fill, at 39 MB with 8 MiB, and at 31 MB with no thread
/// at all, and took as long with either. One and two threads were as
/// fast with 4 MiB between them as with 64, for rows, batches and
/// buffers alike. Four threads lost nothing at 32 MiB, and one to two
/// percent on batches of all columns at 16 MiB. Eight lost nothing at
/// 32 MiB either, two percent there at 16 MiB, and a quarter on batches
/// of three numeric columns at 8 MiB (8.8 ms against 6.8), where a
/// worker waits for room instead of decoding the piece the scan needs
/// next. Rows of a file of 200 columns peaked at 231 MB with 32 MiB,
/// against 271 MB with 64 MiB, on four threads.
const READAHEAD_PER_WORKER: usize = 8 << 20;

/// A pause every worker makes before each batch it decodes, and a
/// `to_buffer` read that decodes on the calling thread likewise; see
/// `BatchSource::pause`. Only a test sets it: it is what makes "the
/// consumer is waiting" a state a test can count on being in.
static DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// The rows of one decode task when a row group is cut into several, to
/// the next whole number of batches; 0 leaves the choice to the plan. Only
/// a test sets it: the fixtures have no row group long enough to be cut
/// otherwise.
static TASK_ROWS: AtomicUsize = AtomicUsize::new(0);

/// The most threads one scan may start. Only a test lowers it, to stand
/// in for an operating system that refuses a thread.
static SPAWN_LIMIT: AtomicUsize = AtomicUsize::new(usize::MAX);

/// How long a scan with nothing to convert waits for its decode threads
/// before it lets go of the GVL, in microseconds.
///
/// Giving up the GVL is not free: beside a Ruby thread that is busy, the
/// scan gets it back a whole time slice later, about 100 ms. A scan that
/// outruns its decode threads waits for nearly every batch, for a few
/// hundred microseconds each, and released per wait it took 118 ms where
/// the calling thread decoded the same three numeric columns in 26 ms,
/// and 950 ms with one thread on sixteen row groups. Waiting this long
/// with the GVL held first keeps those short waits from costing a time
/// slice: 1 ms was enough for both cases and 300 microseconds was not,
/// the wait for the first batch of a row group being the longest. It
/// takes nothing from the other Ruby threads that they had without
/// decode threads, when the GVL was held for the whole decode; a wait
/// that lasts longer, for a slow disk or a huge batch, lets them run.
///
/// A `to_buffer` read, which lets go of the GVL once and for all of its
/// work, works with the GVL held for this long first, for the same
/// reason: a column of a thousand rows was read in 0.04 ms, and in 112
/// to 120 ms beside a busy Ruby thread when the read let go at once. A
/// read that is over by then has cost the other threads less than a
/// time slice is long, and one that is not lets them run from there on.
///
/// Why 5 ms. What it costs is bounded by itself: another Ruby thread is
/// kept waiting for at most this long per wait, a twentieth of the time
/// slice that any Ruby thread which computes, a scan that converts
/// included, keeps it waiting for. What a shorter hold costs is a whole
/// time slice, whenever a wait outlasts it and another thread is busy.
/// Measured on two million rows, four decode threads, as the median time
/// of a scan beside a Ruby thread that spins, and the longest pause of a
/// thread that sleeps a millisecond at a time:
///
/// | hold    | three numeric columns in batches | `to_buffer` of a float64 column |
/// |---------|----------------------------------|---------------------------------|
/// | 0       | 356 ms, pause 2.0 ms             | 119 ms, pause 2.1 ms            |
/// | 300 us  | 118 ms, pause 8.4 ms             | 119 ms, pause 2.1 ms            |
/// | 1 ms    | 8.2 ms, pause 8.9 ms             | 118 ms, pause 2.3 ms            |
/// | 2 ms    | 8.3 ms, pause 9.4 ms             | 118 ms, pause 2.3 to 3.5 ms     |
/// | 5 ms    | 8.3 ms, pause 9.1 ms             | 4.0 ms, pause 5.4 ms            |
///
/// Alone, the batches take 8 ms and the buffer 4 ms at every setting. The
/// batches need 1 ms on a snappy file and more than that on a zstd one
/// (130 ms at 1 ms, 12 ms from 2 ms up), so 2 ms left no margin for a
/// slower disk or codec. The buffer is the case that moves: at 5 ms a
/// column of two million values is read before the hold is over, at the
/// price of a pause of 5 ms where it was 3. A zstd column of that size
/// takes 5.6 ms and still pays the time slice, as any read longer than
/// the hold does; 8 ms would cover it and pause other threads for 7 ms.
/// Scans of rows and of string columns pause other threads for a whole
/// time slice of about 120 ms at any setting, because they convert
/// without a break, and took 484 to 499 ms beside the spinning thread at
/// 5 ms against 494 to 608 ms at 2 ms: one time slice less where the
/// wait for the first batch used to outlast the hold.
static HOLD_MICROS: AtomicU64 = AtomicU64::new(5000);

/// The threads alive in this process that are not Ruby's: the decode
/// threads of all scans, and the encoder threads of all writers.
static LIVE_WORKERS: AtomicUsize = AtomicUsize::new(0);

const TUNING_KEYS: [&str; 6] = [
    "task_rows",
    "readahead_bytes",
    "inline_bytes",
    "delay_ms",
    "spawn_limit",
    "hold_us",
];

/// `Parket._tuning(task_rows:, readahead_bytes:, inline_bytes:, delay_ms:,
/// spawn_limit:, hold_us:)`: sets the given settings for the scans that
/// start from now on, and returns all of them as they were before the
/// call, as a Hash that can be passed back to restore them.
///
/// The keywords are looked up one by one, and not with magnus's
/// `get_kwargs`. That has Ruby raise for a keyword it does not know, and
/// Ruby makes the exception by a call that may return twice (see
/// `error::Fail`), while a frame of magnus owns the vectors it reads the
/// keywords into: a continuation captured there freed them a second
/// time. Here every value is looked at before anything is set, in a frame
/// that owns numbers, and a refusal is plain data until the method has
/// returned.
fn tuning(ruby: &Ruby, arguments: &[Value]) -> Result<RHash, Fail> {
    let given = match arguments {
        [] => None,
        [keywords] => Some(RHash::from_value(*keywords).ok_or_else(|| wrong_count(ruby, 1))?),
        more => return Err(wrong_count(ruby, more.len())),
    };
    // A Symbol is hashed and compared by Ruby itself, without a call.
    let [task_rows, readahead_bytes, inline_bytes, delay_ms, spawn_limit, hold_us] =
        TUNING_KEYS.map(|key| given.and_then(|given| given.get(ruby.to_symbol(key))));
    let known = [
        task_rows,
        readahead_bytes,
        inline_bytes,
        delay_ms,
        spawn_limit,
        hold_us,
    ]
    .iter()
    .flatten()
    .count();
    if let Some(given) = given.filter(|given| given.len() != known) {
        return Err(unknown_keywords(ruby, given));
    }
    // What a setting was given as, if it was given and is not `nil`. An
    // Integer converts without a call; a value of any other kind is
    // asked for one, by a frame that owns nothing.
    fn number<T: TryConvert>(value: Option<Value>) -> Result<Option<T>, Error> {
        value.map_or(Ok(None), Option::<T>::try_convert)
    }
    let task_rows = number::<usize>(task_rows)?;
    let readahead_bytes = number::<usize>(readahead_bytes)?;
    let inline_bytes = number::<u64>(inline_bytes)?;
    let delay_ms = number::<u64>(delay_ms)?;
    let spawn_limit = number::<usize>(spawn_limit)?;
    let hold_us = number::<u64>(hold_us)?;
    let previous = ruby.hash_new();
    let [task_rows_key, readahead_bytes_key, inline_bytes_key, delay_ms_key, spawn_limit_key, hold_us_key] =
        TUNING_KEYS.map(|key| ruby.to_symbol(key));
    previous.aset(task_rows_key, set_usize(&TASK_ROWS, task_rows))?;
    previous.aset(
        readahead_bytes_key,
        set_usize(&READAHEAD_BYTES, readahead_bytes),
    )?;
    previous.aset(inline_bytes_key, set_u64(&INLINE_BYTES, inline_bytes))?;
    previous.aset(delay_ms_key, set_u64(&DELAY_MS, delay_ms))?;
    previous.aset(spawn_limit_key, set_usize(&SPAWN_LIMIT, spawn_limit))?;
    previous.aset(hold_us_key, set_u64(&HOLD_MICROS, hold_us))?;
    Ok(previous)
}

/// The error for `given` arguments that are not keywords, in the words
/// Ruby has for a method that takes none.
fn wrong_count(ruby: &Ruby, given: usize) -> Fail {
    Fail::from(Error::new(
        ruby.exception_arg_error(),
        format!("wrong number of arguments (given {given}, expected 0)"),
    ))
}

/// The error for the keywords of `given` that are no settings, in the
/// words Ruby has for them. No method of a key is called for it: a key
/// that is neither a Symbol nor a String is not named.
fn unknown_keywords(ruby: &Ruby, given: RHash) -> Fail {
    let mut unknown = Vec::new();
    let mut note = |key: VALUE| {
        let name = match ffi::name_text(key) {
            // SAFETY: the Hash keeps its key alive, and no call into
            // Ruby is made here.
            Some(name) if unsafe { ffi::is_symbol(key) } => format!(":{name}"),
            Some(name) => format!("{name:?}"),
            None => "a key that is no Symbol".to_owned(),
        };
        let known = name
            .strip_prefix(':')
            .is_some_and(|name| TUNING_KEYS.contains(&name));
        if !known {
            unknown.push(name);
        }
        true
    };
    let hash = given.as_raw();
    // SAFETY: `ruby` proves the GVL is held; the Hash is an argument of
    // the method, on the stack of its caller; the call runs under
    // protect, in a closure that borrows what it captures; and the
    // visitor calls no Ruby and does not panic.
    let walked = protect(|| unsafe {
        ffi::hash_each_key(hash, &mut note);
        ffi::NIL
    });
    if let Err(error) = walked {
        return Fail::from(error);
    }
    let plural = if unknown.len() == 1 { "" } else { "s" };
    Fail::from(Error::new(
        ruby.exception_arg_error(),
        format!("unknown keyword{plural}: {}", unknown.join(", ")),
    ))
}

fn set_usize(setting: &AtomicUsize, value: Option<usize>) -> usize {
    match value {
        Some(value) => setting.swap(value, Ordering::Relaxed),
        None => setting.load(Ordering::Relaxed),
    }
}

fn set_u64(setting: &AtomicU64, value: Option<u64>) -> u64 {
    match value {
        Some(value) => setting.swap(value, Ordering::Relaxed),
        None => setting.load(Ordering::Relaxed),
    }
}

/// `Parket._live_workers`: how many decode threads are alive right now.
/// A thread counts from before it is started until it has given up the
/// file and everything else it held.
fn live_workers() -> usize {
    LIVE_WORKERS.load(Ordering::Acquire)
}

/// The decode threads that scans have started so far, whether they are
/// still alive or not; it only ever goes up. Only a test reads it, as the
/// difference across a scan: how many threads the scan started, and so
/// whether it decoded on the calling thread. `LIVE_WORKERS` says that
/// only while the threads are alive, and a thread is gone as soon as it
/// has nothing left to decode, however far the consumer has got: a test
/// that counted the live threads of a scan of one batch from the block
/// of that batch saw none whenever the block was late.
static STARTED_WORKERS: AtomicU64 = AtomicU64::new(0);

/// `Parket._started_workers`: see `STARTED_WORKERS`.
fn started_workers() -> u64 {
    STARTED_WORKERS.load(Ordering::Relaxed)
}

/// One thread that is not Ruby's, on the books of the process for as long
/// as this lives: `Parket._live_workers` counts the decode threads of
/// scans and the encoder threads of writers alike, through this.
///
/// It is made before the thread exists, so that a count read right after
/// the thread was asked for cannot miss it, and it goes into the thread,
/// which drops it as the last thing it does. If the thread could not be
/// started, what was to be its closure is dropped where it was made, and
/// the count is taken back there.
pub(crate) struct LiveWorker(());

impl LiveWorker {
    pub(crate) fn new() -> Self {
        LIVE_WORKERS.fetch_add(1, Ordering::AcqRel);
        Self(())
    }

    /// Counts the thread as one that was started: only one that exists
    /// is. See `STARTED_WORKERS`.
    pub(crate) fn started() {
        STARTED_WORKERS.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for LiveWorker {
    fn drop(&mut self) {
        // Never below zero: the child of a fork starts over at none, and
        // nothing that was counted before the fork is dropped there.
        let mut live = LIVE_WORKERS.load(Ordering::Acquire);
        while live > 0 {
            match LIVE_WORKERS.compare_exchange_weak(
                live,
                live - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(now) => live = now,
            }
        }
    }
}

/// The page headers that the looks of `sample_pages` have read in this
/// process so far. Only a test reads it: what a look costs is a number of
/// reads, which a test can hold to a limit where it cannot hold a time.
static SAMPLE_READS_MADE: AtomicU64 = AtomicU64::new(0);

/// `Parket._sample_reads`: see `SAMPLE_READS_MADE`.
fn sample_reads() -> u64 {
    SAMPLE_READS_MADE.load(Ordering::Relaxed)
}

/// The batches that scans in this process have decoded only to drop them,
/// because their rows come before the first row of a task that cannot
/// skip; see `ScanPlan::decoded`. Only a test reads it: how much such a
/// scan holds at a time shows in how many batches the rows before its
/// first came in.
static DROPPED_BATCHES: AtomicU64 = AtomicU64::new(0);

/// `Parket._dropped_batches`: see `DROPPED_BATCHES`.
fn dropped_batches() -> u64 {
    DROPPED_BATCHES.load(Ordering::Relaxed)
}

/// Where a scan's batches come from. It calls no Ruby, so dropping it from
/// a GC free hook is sound.
///
/// The inline source is held in place, large as it is beside the handle of
/// the threaded one: a scan has one source, inside its cursor, and a box
/// would be one more allocation per scan and nothing saved.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BatchSource {
    /// The calling thread decodes, with the GVL held, one task at a time.
    Inline(Inline),
    /// Threads that are not Ruby's decode ahead of the calling thread,
    /// which only converts.
    Threaded(Threaded),
}

pub(crate) struct Inline {
    opened: Arc<Opened>,
    plan: Arc<ScanPlan>,
    /// Whether readers may be built on the caller's stack: it had
    /// `BatchSource::build_stack` bytes free when the scan started.
    /// Without that, they are built on a thread with a stack of that size.
    roomy: bool,
    /// The index of the next task to open.
    next: usize,
    /// The task being drained.
    current: Option<Draining>,
}

/// A task whose reader is open, and how far it has got.
struct Draining {
    task: Task,
    /// The rows the metadata declares for the task's row group.
    declared: usize,
    reader: ParquetRecordBatchReader,
    /// The second decode of the INT96 timestamps of the selected columns,
    /// which yields the same rows in the same batches; see `int96`.
    twin: Option<ParquetRecordBatchReader>,
    /// The rows the reader has yet to produce before the first row of the
    /// task: more than 0 only for a task that decodes them, see
    /// `ScanPlan::decoded`.
    before: usize,
    /// The rows of the task the reader has produced so far.
    produced: usize,
}

/// What `Draining::next_batch` found.
enum Step {
    Batch(RecordBatch),
    /// A batch of rows before the first of the task, which is not handed
    /// on.
    Dropped,
    /// The task has produced all its rows.
    End,
}

/// What `BatchSource::try_next` found.
pub(crate) enum Poll {
    Batch(RecordBatch),
    /// Nothing yet: the workers are still decoding what comes next, or
    /// the calling thread has decoded rows that come before the ones the
    /// scan is to yield. The caller should `wait` and ask again.
    Empty,
    Done,
    Err(ScanError),
}

/// The stack arrow-rs is given per level of nesting when it builds the
/// readers of a nested schema: it recurses once per level, through every
/// column whether selected or not, in frames measured at 7 to 13 KiB.
const BUILD_STACK_PER_LEVEL: usize = 16 * 1024;

/// The stack of a decode thread, before what the nesting of the file adds
/// to it: the same as a thread gets from Rust by default. Measured on
/// arm64-darwin, the fixtures of plain columns decode on 32 KiB, and a
/// file nested 63 levels deep, which gets a megabyte more, needs between
/// 768 and 896 KiB in all. A thread that runs out of stack takes the
/// process with it, so the margin is wide; the stack is address space,
/// not memory, until it is touched.
const WORKER_STACK: usize = 2 << 20;

impl BatchSource {
    /// Starts the scan of `plan`: on threads if the file was opened with
    /// any, the scan is big enough to be worth them, and the operating
    /// system grants at least one; otherwise on the calling thread, with
    /// the same tasks, so that the batches are the same either way.
    pub(crate) fn start(ruby: &Ruby, opened: &Arc<Opened>, plan: &Arc<ScanPlan>) -> Self {
        // A scan with something to read is never estimated at nothing, so
        // that a threshold of 0 sends every such scan to the threads.
        let worthwhile = plan.est_bytes.max(1) > INLINE_BYTES.load(Ordering::Relaxed);
        if opened.threads > 0 && worthwhile {
            // A long row group is cut into pieces only for threads to
            // share: a piece costs a little more than its rows, which
            // one thread, or the calling thread, would pay for nothing.
            // The batches are the same either way; see `ScanPlan::pieces`.
            let pieces = (opened.threads > 1)
                .then(|| {
                    let task_rows = TASK_ROWS.load(Ordering::Relaxed);
                    // What all the looks of this scan may cost between
                    // them; see `pages::Metered`.
                    let work = Arc::new(AtomicU64::new(LOOK_WORK));
                    plan.pieces(task_rows, &mut |rg, leaf| {
                        sample_pages(opened, plan, rg, leaf, &work)
                    })
                })
                .flatten();
            let tasks = pieces.unwrap_or_else(|| plan.tasks.clone());
            let workers = opened.threads.min(tasks.len());
            if workers > 0 {
                if let Some(threaded) = Threaded::start(opened, plan, tasks, workers) {
                    return BatchSource::Threaded(threaded);
                }
            }
        }
        // The native entry point made sure of the stack that a file of
        // plain columns needs. A nested schema takes more to build its
        // readers; if the caller does not have that either, they are
        // built on a thread instead.
        let roomy = opened.nest == 0 || ffi::stack_headroom(ruby, Self::build_stack(opened));
        BatchSource::Inline(Inline {
            opened: Arc::clone(opened),
            plan: Arc::clone(plan),
            roomy,
            next: 0,
            current: None,
        })
    }

    /// The stack that building the readers of `opened` takes.
    fn build_stack(opened: &Opened) -> usize {
        STACK_HEADROOM + opened.nest * BUILD_STACK_PER_LEVEL
    }

    /// The next batch in task order. After an error the source is done.
    pub(crate) fn try_next(&mut self) -> Poll {
        match self {
            BatchSource::Inline(inline) => inline.try_next(),
            BatchSource::Threaded(threaded) => threaded.try_next(),
        }
    }

    /// Waits until `try_next` has something other than `Poll::Empty` to
    /// say, or until Ruby interrupts the calling thread: briefly with the
    /// GVL held, and with the GVL released if that was not enough. It
    /// promises nothing: the caller checks for interrupts and asks
    /// `try_next` again.
    ///
    /// Whether a wait with the GVL released was asked for, after which
    /// the caller is to have Ruby look at the interrupts of the thread
    /// at once: one of them may be what ended the wait. The look is not
    /// taken here. It runs Ruby code, a handler of a signal say, and the
    /// caller reaches this source through a borrow of its cursor, which
    /// it has to give back first; see `Cursor::wait`. No Ruby code runs
    /// here.
    pub(crate) fn wait(&self, ruby: &Ruby) -> bool {
        match self {
            // `Empty` only to have the caller look for interrupts; there
            // is never anything to wait for.
            BatchSource::Inline(_) => false,
            BatchSource::Threaded(threaded) => threaded.wait(ruby),
        }
    }

    /// Ends the scan and waits, within limits, until its threads have
    /// let go of the file; see `Shared::leave`. For the end of a scan
    /// that is running. The threads of an abandoned one are stopped by
    /// the close of its reader, which waits for them likewise (`Scans`),
    /// or by the GC when it drops the source, which does not wait.
    pub(crate) fn shutdown(&self, ruby: &Ruby) {
        if let BatchSource::Threaded(threaded) = self {
            threaded.shared.leave(ruby);
        }
    }

    /// Waits until `try_next` has something other than `Poll::Empty` to
    /// say, until the source's `Interrupter` is used, or until `until`,
    /// whichever comes first. For a consumer that decides for itself when
    /// to let go of the GVL: this calls no Ruby and neither needs the GVL
    /// nor gives it up, where `wait` needs it and gives it up.
    pub(crate) fn block(&self, until: Option<Instant>) {
        if let BatchSource::Threaded(threaded) = self {
            threaded.shared.block_until(until);
        }
    }

    /// What cuts a `block` of this source short, from any thread.
    pub(crate) fn interrupter(&self) -> Interrupter {
        Interrupter(match self {
            // Never blocks, so there is nothing to wake.
            BatchSource::Inline(_) => None,
            BatchSource::Threaded(threaded) => Some(Arc::clone(&threaded.shared)),
        })
    }

    /// Makes the pause a test asked for, see `DELAY_MS`, before a batch
    /// that the calling thread is about to decode itself: decode threads
    /// make their own. It ends early when `stop` is set, and at `until`.
    /// `true` if the pause was made in full, or there was none to make.
    pub(crate) fn pause(&self, stop: &AtomicBool, until: Option<Instant>) -> bool {
        let BatchSource::Inline(_) = self else {
            return true;
        };
        let delay = Duration::from_millis(DELAY_MS.load(Ordering::Relaxed));
        if delay.is_zero() {
            return true;
        }
        // In slices, rather than on something `stop` could signal: this
        // runs in tests only, and a millisecond is prompt enough for them.
        let end = Instant::now() + delay;
        loop {
            let now = Instant::now();
            if now >= end {
                return true;
            }
            if stop.load(Ordering::Acquire) || until.is_some_and(|until| now >= until) {
                return false;
            }
            let wake = until.map_or(end, |until| until.min(end));
            let left = wake.saturating_duration_since(now);
            thread::sleep(left.min(Duration::from_millis(1)));
        }
    }
}

/// How many data pages of a column chunk `sample_pages` looks at. Each
/// costs a small read, on the calling thread and with the GVL held, so the
/// look is kept short: the page headers of a long row group are not read
/// through to learn what the first of them say.
const SAMPLE_PAGES: usize = 16;

/// How many page headers a look at one column chunk may read: those of
/// the data pages it is after, of the one dictionary page a chunk may
/// start with, and one to see that there is no further page.
///
/// The limit is on the reads and not on the pages that were counted,
/// because a chunk may hold any number of headers that are not counted:
/// of dictionary pages, where a chunk may have one, and of pages of a
/// kind arrow-rs reads past without a word. A file of a hundred
/// kilobytes of such headers, with a thousand column chunks that all
/// point at them, once held the calling thread, and with it every Ruby
/// thread, for eighteen seconds before its scan failed in a millisecond.
///
/// A read is not of a bounded cost either, so the looks of a scan also
/// share an allowance of the bytes arrow-rs parses; see `pages::Metered`.
const SAMPLE_READS: usize = SAMPLE_PAGES + 2;

/// The row counts of the first data pages of leaf column `leaf` of row
/// group `rg`, from their headers: what the plan goes by to decide
/// whether the row group is worth cutting into pieces. `None` if they
/// cannot be read, or not within `SAMPLE_READS` and what is left of
/// `work`, which the looks of one scan share; the row group then stays
/// whole, and the scan itself says what is wrong with it, in its own
/// time.
fn sample_pages(
    opened: &Opened,
    plan: &ScanPlan,
    rg: usize,
    leaf: usize,
    work: &Arc<AtomicU64>,
) -> Option<Sample> {
    let allowance = Arc::new(AtomicUsize::new(SAMPLE_READS));
    let look = || {
        let metadata = plan.meta.metadata();
        let Some(chunk) = metadata
            .row_groups()
            .get(rg)
            .and_then(|group| group.columns().get(leaf))
        else {
            return Ok(None);
        };
        let rows = group_rows(&plan.meta, rg)?;
        let source = Arc::new(Metered::new(&opened.source, &allowance, work));
        let mut pages = SerializedPageReader::new(source, chunk, rows, None)?;
        let mut sample = Sample {
            pages: 0,
            rows: 0,
            longest: 0,
            whole: false,
        };
        let mut dictionary = false;
        loop {
            let Some(page) = pages.peek_next_page()? else {
                sample.whole = true;
                break;
            };
            if page.is_dict {
                // A chunk has one dictionary at most. The scan fails on a
                // second; there is nothing to learn from going on.
                if std::mem::replace(&mut dictionary, true) {
                    return Ok(None);
                }
            } else {
                if sample.pages == SAMPLE_PAGES {
                    break;
                }
                // The plan only asks about columns that are not repeated,
                // where a value, null or not, is a row; see `pages::Pages`.
                let Some(rows) = page.num_levels else {
                    return Ok(None);
                };
                sample.pages += 1;
                sample.rows = sample.rows.saturating_add(rows);
                sample.longest = sample.longest.max(rows);
            }
            pages.skip_next_page()?;
        }
        Ok(Some(sample))
    };
    // Under `guard` like every other call into arrow-rs: these headers
    // are bytes of the file that nothing has checked yet.
    let sample = guard(look).ok().flatten();
    let read = SAMPLE_READS.saturating_sub(allowance.load(Ordering::Relaxed));
    SAMPLE_READS_MADE.fetch_add(read as u64, Ordering::Relaxed);
    sample
}

/// How long a `to_buffer` read works with the GVL held before it lets go
/// of it; see `HOLD_MICROS`.
pub(crate) fn hold() -> Duration {
    Duration::from_micros(HOLD_MICROS.load(Ordering::Relaxed))
}

/// Makes a `BatchSource::block` that is running, or the next one to
/// start, return. It can be used from any thread and outlive the source.
pub(crate) struct Interrupter(Option<Arc<Shared>>);

impl Interrupter {
    pub(crate) fn interrupt(&self) {
        if let Some(shared) = &self.0 {
            shared.unblock();
        }
    }

    /// Ends the scan of the source this came from; see
    /// `BatchSource::shutdown`.
    pub(crate) fn leave(&self, ruby: &Ruby) {
        if let Some(shared) = &self.0 {
            shared.leave(ruby);
        }
    }
}

impl Inline {
    fn try_next(&mut self) -> Poll {
        loop {
            if self.current.is_none() {
                let Some(task) = self.plan.tasks.get(self.next) else {
                    return Poll::Done;
                };
                self.next += 1;
                match Draining::open(&self.opened, &self.plan, task, self.roomy) {
                    Ok(draining) => self.current = Some(draining),
                    Err(error) => {
                        self.next = self.plan.tasks.len();
                        return Poll::Err(self.opened.classify(&self.plan, task.rg, error));
                    }
                }
            }
            let Some(draining) = self.current.as_mut() else {
                return Poll::Done;
            };
            match draining.next_batch(&self.plan) {
                Ok(Step::Batch(batch)) => return Poll::Batch(batch),
                // Nothing to hand on yet. Said rather than looped over:
                // the caller looks for interrupts before it asks again,
                // and the rows before an `offset:` may be many.
                Ok(Step::Dropped) => return Poll::Empty,
                // This task is drained; move on to the next one.
                Ok(Step::End) => self.current = None,
                Err(error) => {
                    let rg = draining.task.rg;
                    self.current = None;
                    self.next = self.plan.tasks.len();
                    return Poll::Err(self.opened.classify(&self.plan, rg, error));
                }
            }
        }
    }
}

/// The rows of a selection that no reader gets to: what every selection
/// here ends in, to keep arrow-rs from reading it through a mask.
///
/// Left to choose, arrow-rs reads a selection whose runs are shorter than
/// 32 rows on average by decoding every row and filtering, and one that
/// selects through a mask reports a row group that ends early in words of
/// its own, where a selection read run by run ends without a word and
/// `next_batch` says what is wrong. The readers of a row group must fail
/// alike however short the rows they are after, so every selection is
/// given a last run of this many rows to skip, which makes its runs long
/// on average and is dropped before anything is read.
const UNREAD: usize = 1 << 20;

/// The most rows that a task which decodes the rows before its first asks
/// arrow-rs for at a time: the batch a scan of rows decodes by default.
const DROPPED_BATCH_ROWS: usize = 8192;

impl Draining {
    /// A reader over exactly the rows of `task`. Building one reader per
    /// row group is what keeps a batch from spanning two of them: a reader
    /// given several row groups fills each batch across their boundaries.
    ///
    /// `roomy` says the calling thread has `BatchSource::build_stack`
    /// bytes of stack free.
    fn open(opened: &Opened, plan: &ScanPlan, task: &Task, roomy: bool) -> Result<Self, ScanError> {
        let build = || {
            let declared = group_rows(&plan.meta, task.rg)?;
            let group = Group::new(&opened.source, plan.meta.metadata(), task.rg);
            let decoded = plan.decoded(task);
            // A reader makes room for a batch before it has read a row,
            // and a batch is never more than its row group. The same for
            // every reader of the row group, so that all of them ask
            // arrow-rs for rows in the same portions.
            let batch_size = plan.batch_size.min(declared.max(1));
            // A task that decodes the rows before its first is the only
            // reader of its row group, never one of several pieces, and
            // its batches are never the scan's: `each_batch` puts its own
            // together from them (`ScanPlan::regrouped`). So they need not
            // be as long as the caller's, and must not be, or a batch of
            // a million rows would hold every row before an `offset:` in
            // memory at once to yield the ten after it.
            let batch_size = match decoded {
                true => batch_size.min(DROPPED_BATCH_ROWS),
                false => batch_size,
            };
            let (skipped, selected) = match task.cut {
                // The rows before the task are decoded with it.
                Cut::Asked if decoded => (0, task.offset.saturating_add(task.limit)),
                Cut::Asked => (task.offset, task.limit),
                Cut::Piece { to_the_end: false } => (task.offset, task.limit),
                // The last piece of a row group that is read whole reads
                // on past its rows, as the reader of the whole row group
                // does: no reader stops at the end of a selection to see
                // whether the pages go on, and `next_batch` fails the scan
                // if they do. It asks for whole batches, the first that
                // end after its last row. A piece starts where a batch
                // does, so arrow-rs is then asked for a batch at a time
                // to the end, exactly as by a reader with no selection,
                // and what it reports of a row group that ends early, in
                // words that state how many rows it was asked for, reads
                // the same.
                Cut::Piece { to_the_end: true } => {
                    let batches = (task.limit / batch_size).saturating_add(1);
                    (task.offset, batches.saturating_mul(batch_size))
                }
            };
            // A whole row group needs no selection, and reads faster
            // without one.
            let whole = skipped == 0 && selected == declared && task.cut == Cut::Asked;
            let selection = (!whole).then(|| {
                let runs = [
                    RowSelector::skip(skipped),
                    RowSelector::select(selected),
                    RowSelector::skip(UNREAD),
                ];
                RowSelection::from_iter(runs.into_iter().filter(|run| run.row_count > 0))
            });
            let twin = match &plan.int96 {
                Some(int96) => Some(ParquetRecordBatchReader::try_new_with_row_groups(
                    &int96.levels,
                    &group,
                    batch_size,
                    selection.clone(),
                )?),
                None => None,
            };
            let reader = ParquetRecordBatchReader::try_new_with_row_groups(
                &plan.levels,
                &group,
                batch_size,
                selection,
            )?;
            Ok(Draining {
                task: *task,
                declared,
                reader,
                twin,
                before: if decoded { task.offset } else { 0 },
                produced: 0,
            })
        };
        // arrow-rs panics, rather than fails, on some corrupt chunk metadata.
        if roomy {
            guard(build)
        } else {
            guard_on_stack(BatchSource::build_stack(opened), build)
        }
    }

    /// The task's next batch, or `Step::End` once it has produced all its
    /// rows.
    ///
    /// The plan, the size of every Enumerator and `limit:` are computed
    /// from the row counts in the footer, and nothing in arrow-rs holds
    /// the pages to them: a row group read whole is read until its pages
    /// end, and one read in part stops early without a word. A row group
    /// that does not hold the rows it declares therefore fails here. So
    /// does one that was cut into pieces, with the same words after the
    /// same rows: its last piece reads on past its end, and every reader
    /// counts the rows of a page as the reader of the whole row group
    /// does; see `pages::Pages`.
    fn next_batch(&mut self, plan: &ScanPlan) -> Result<Step, ScanError> {
        let decoder = &mut self.reader;
        let Some(batch) = guard(|| decoder.next().transpose().map_err(scan_error))? else {
            if self.produced == self.task.limit {
                return Ok(Step::End);
            }
            // The rows the reader got through: those before the task that
            // it decoded or skipped, and those of the task.
            let held = (self.task.offset - self.before).saturating_add(self.produced);
            return Err(ScanError::Format(format!(
                "row group {} holds {} rows but its metadata declares {}",
                self.task.rg, held, self.declared
            )));
        };
        // The second decode keeps step with the first, batch for batch.
        let twin = match self.twin.as_mut() {
            Some(twin) => guard(|| twin.next().transpose().map_err(scan_error))?,
            None => None,
        };
        let rows = batch.num_rows();
        if self.before >= rows {
            self.before -= rows;
            DROPPED_BATCHES.fetch_add(1, Ordering::Relaxed);
            return Ok(Step::Dropped);
        }
        let batch = match &plan.int96 {
            Some(int96) => match twin {
                Some(twin) => int96.join(batch, &twin, plan.packed)?,
                None => {
                    return Err(ScanError::Format(
                        "the two decodes of an INT96 column do not line up".to_owned(),
                    ));
                }
            },
            None => batch,
        };
        // The batch that the first row of the task is in: the rows before
        // it are left out, which copies nothing.
        let batch = match std::mem::take(&mut self.before) {
            0 => batch,
            before => batch.slice(before, rows - before),
        };
        self.produced = self.produced.saturating_add(batch.num_rows());
        if self.produced > self.task.limit {
            // Not handed on: no scan yields more rows than its plan, which
            // is what the size of its Enumerator was computed from.
            return Err(ScanError::Format(format!(
                "row group {} holds more than the {} rows its metadata declares",
                self.task.rg, self.declared
            )));
        }
        Ok(Step::Batch(batch))
    }
}

/// The consumer's end of a threaded scan. Dropping it stops the workers.
pub(crate) struct Threaded {
    shared: Arc<Shared>,
}

/// What the consumer and the workers of one scan share. It holds no file:
/// each worker has its own handle on that, and gives it up before it
/// reports itself gone, so that a scan that has ended holds no descriptor.
struct Shared {
    plan: Arc<ScanPlan>,
    /// What the workers decode, in the order the consumer gets it: the
    /// tasks of the plan, or the pieces they were cut into.
    tasks: Vec<Task>,
    state: Mutex<State>,
    /// Signalled for the consumer: the head task has a batch, an error or
    /// its end to give, an interrupt arrived, or a worker is gone.
    ready: Condvar,
    /// Signalled for the workers: the budget has room, the head moved on,
    /// or the scan was cancelled.
    space: Condvar,
    /// Set, under the state lock, when the scan is over for whatever
    /// reason. Workers read it without the lock between batches.
    cancelled: AtomicBool,
    /// Whether the consumer asked for a wait with the GVL released that
    /// Ruby did not make; see `Threaded::wait`.
    owed: AtomicBool,
    /// The bytes of decoded batches that may wait in the slots.
    budget: usize,
    /// How many tasks, counted from the head, may be claimed: one per
    /// worker, so that the workers stay on the tasks the consumer needs
    /// next, and one more, so that a worker whose task is complete need
    /// not sit idle until the consumer has taken all of it. Without the
    /// extra one a single worker never decodes ahead across a row group
    /// boundary, which was measured slower than no worker at all.
    window: usize,
    /// See `DELAY_MS`.
    delay: Duration,
    /// See `HOLD_MICROS`.
    hold: Duration,
    /// The process that started the workers. They do not exist in a child
    /// it forks, and whatever lock one of them held at that moment stays
    /// locked there for good.
    pid: u32,
}

struct State {
    /// The first task no worker has claimed yet.
    next_task: usize,
    /// The task the consumer is draining; all before it are drained.
    head: usize,
    /// One per task. Empty once the scan is cancelled.
    slots: Vec<Slot>,
    /// The bytes of the batches waiting in all the slots together.
    buffered: usize,
    /// The workers that have a batch and wait for the budget to have room
    /// for it. Only they are woken when the consumer takes a batch.
    crowded: usize,
    /// Set by Ruby's unblock function; makes the consumer's wait return.
    interrupted: bool,
    /// The workers that have not yet let go of the file.
    live: usize,
}

/// What a task has produced that the consumer has not taken yet.
#[derive(Default)]
struct Slot {
    /// Batches in row order, each with the bytes it counts for against
    /// the budget. An error is always the last entry.
    ready: VecDeque<(Result<RecordBatch, ScanError>, usize)>,
    /// Nothing more will be added.
    done: bool,
}

/// Waits on `condvar`. As for `Shared::lock`, a poisoned lock is still a
/// consistent state.
fn wait<'a>(condvar: &Condvar, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
    condvar.wait(state).unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Every update of the state is a few assignments that cannot fail
        // halfway, so a poisoned lock still guards a consistent state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Ends the scan: the workers stop at their next batch, and whatever
    /// they had ready is dropped.
    fn cancel(&self) {
        let dropped = {
            let mut state = self.lock();
            self.cancelled.store(true, Ordering::Release);
            state.buffered = 0;
            state.head = self.tasks.len();
            mem::take(&mut state.slots)
        };
        self.space.notify_all();
        self.ready.notify_all();
        // Outside the lock: freeing a budget's worth of batches takes a
        // while, and the workers need the lock to learn that they are done.
        drop(dropped);
    }

    /// The next task for a worker, once the consumer is close enough to
    /// it; `None` when there is none left or the scan is over.
    fn claim(&self) -> Option<usize> {
        let mut state = self.lock();
        loop {
            if self.is_cancelled() || state.next_task >= self.tasks.len() {
                return None;
            }
            if state.next_task < state.head.saturating_add(self.window) {
                let index = state.next_task;
                state.next_task += 1;
                return Some(index);
            }
            state = wait(&self.space, state);
        }
    }

    /// Decodes task `index` batch by batch into its slot. `Ok(false)` if
    /// the scan was cancelled meanwhile.
    fn decode(&self, opened: &Opened, index: usize) -> Result<bool, ScanError> {
        let Some(task) = self.tasks.get(index) else {
            return Ok(true);
        };
        // A worker's stack is sized for building readers; see `Threaded::start`.
        let mut draining = Draining::open(opened, &self.plan, task, true)?;
        loop {
            if !self.pause() {
                return Ok(false);
            }
            match draining.next_batch(&self.plan)? {
                Step::Batch(batch) => {
                    if !self.push(index, Ok(batch)) {
                        return Ok(false);
                    }
                }
                Step::Dropped => {}
                Step::End => return Ok(true),
            }
        }
    }

    /// Sleeps for the delay a test asked for, if any. `false` if the scan
    /// was cancelled, which also ends the sleep early.
    fn pause(&self) -> bool {
        if self.delay.is_zero() {
            return !self.is_cancelled();
        }
        let until = Instant::now() + self.delay;
        let mut state = self.lock();
        loop {
            if self.is_cancelled() {
                return false;
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return true;
            }
            state = self
                .space
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Adds `item` to the slot of task `index`, once the budget has room
    /// for it. `false` if the scan was cancelled instead.
    ///
    /// The worker of the head task does not wait for room when its slot is
    /// empty: that batch is the one the consumer is waiting for, and with
    /// it the consumer can always go on, whatever the other workers have
    /// filled the budget with and however big the batch is.
    fn push(&self, index: usize, item: Result<RecordBatch, ScanError>) -> bool {
        let bytes = item.as_ref().map_or(0, RecordBatch::get_array_memory_size);
        let mut state = self.lock();
        loop {
            if self.is_cancelled() {
                return false;
            }
            let Some(slot) = state.slots.get(index) else {
                return false;
            };
            let awaited = state.head == index && slot.ready.is_empty();
            if awaited || state.buffered.saturating_add(bytes) <= self.budget {
                break;
            }
            state.crowded += 1;
            state = wait(&self.space, state);
            state.crowded = state.crowded.saturating_sub(1);
        }
        let head = state.head;
        let Some(slot) = state.slots.get_mut(index) else {
            return false;
        };
        slot.ready.push_back((item, bytes));
        state.buffered = state.buffered.saturating_add(bytes);
        drop(state);
        if head == index {
            self.ready.notify_all();
        }
        true
    }

    /// Ends task `index`, with `error` as the last thing it has to give if
    /// it failed. No task after a failed one is started: the consumer
    /// stops at the error.
    fn finish(&self, index: usize, error: Option<ScanError>) {
        let mut state = self.lock();
        let tasks = self.tasks.len();
        let failed = error.is_some();
        let Some(slot) = state.slots.get_mut(index) else {
            return;
        };
        if let Some(error) = error {
            slot.ready.push_back((Err(error), 0));
        }
        slot.done = true;
        if failed {
            state.next_task = tasks;
        }
        let head = state.head;
        drop(state);
        if head == index {
            self.ready.notify_all();
        }
        if failed {
            // Workers waiting for the head to move on have nothing left
            // to claim.
            self.space.notify_all();
        }
    }

    /// Whether `try_next` has something other than `Poll::Empty` to say.
    fn head_is_ready(&self, state: &State) -> bool {
        match state.slots.get(state.head) {
            Some(slot) => slot.done || !slot.ready.is_empty(),
            // Past the last task, or cancelled.
            None => true,
        }
    }
}

impl Shared {
    /// Waits, with the GVL held, for at most `hold`. Whether `try_next`
    /// now has something other than `Poll::Empty` to say.
    fn linger(&self) -> bool {
        let until = Instant::now() + self.hold;
        let mut state = self.lock();
        loop {
            if self.head_is_ready(&state) {
                return true;
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            state = self
                .ready
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl Shared {
    /// Waits until the head task has something for the consumer, until
    /// `unblock` is called, or until `until`. Calls no Ruby.
    fn block_until(&self, until: Option<Instant>) {
        let mut state = self.lock();
        loop {
            if mem::take(&mut state.interrupted) || self.head_is_ready(&state) {
                return;
            }
            let Some(until) = until else {
                state = wait(&self.ready, state);
                continue;
            };
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            state = self
                .ready
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl Blocking for Shared {
    fn block(&self) {
        self.block_until(None);
    }

    fn unblock(&self) {
        // The flag, rather than a bare notification, because Ruby may
        // call this before `block` has started to wait.
        self.lock().interrupted = true;
        self.ready.notify_all();
    }
}

impl Threaded {
    /// Starts up to `workers` threads on `tasks`, which are those of
    /// `plan` or the pieces of them. `None` if not even one could be
    /// started.
    fn start(
        opened: &Arc<Opened>,
        plan: &Arc<ScanPlan>,
        tasks: Vec<Task>,
        workers: usize,
    ) -> Option<Self> {
        let shared = Arc::new(Shared {
            plan: Arc::clone(plan),
            state: Mutex::new(State {
                next_task: 0,
                head: 0,
                slots: tasks.iter().map(|_| Slot::default()).collect(),
                buffered: 0,
                crowded: 0,
                interrupted: false,
                live: 0,
            }),
            ready: Condvar::new(),
            space: Condvar::new(),
            tasks,
            cancelled: AtomicBool::new(false),
            owed: AtomicBool::new(false),
            budget: READAHEAD_BYTES
                .load(Ordering::Relaxed)
                .min(READAHEAD_PER_WORKER.saturating_mul(workers)),
            window: workers.saturating_add(1),
            delay: Duration::from_millis(DELAY_MS.load(Ordering::Relaxed)),
            hold: Duration::from_micros(HOLD_MICROS.load(Ordering::Relaxed)),
            pid: process::id(),
        });
        // Before there is a thread: a reader that is closed from here on
        // finds this scan and stops it. One that was closed already has
        // nothing to decode, on a thread or anywhere else, and the scan
        // says so at its first look.
        if !opened.scans.enlist(&shared) {
            return None;
        }
        // A worker builds its readers on its own stack, and decodes and
        // frees what they produce there, so its stack is sized up front
        // for the deepest column of the file.
        let stack = WORKER_STACK + BatchSource::build_stack(opened);
        let allowed = workers.min(SPAWN_LIMIT.load(Ordering::Relaxed));
        let started = (0..allowed)
            .take_while(|_| Worker::spawn(&shared, opened, stack))
            .count();
        // With fewer threads than planned the scan is slower, not wrong:
        // tasks are claimed in order by whoever is free.
        (started > 0).then_some(Threaded { shared })
    }

    fn at_home(&self) -> bool {
        self.shared.at_home()
    }

    fn try_next(&mut self) -> Poll {
        if !self.at_home() {
            // Before the lock is touched: see `Threaded::pid`.
            return Poll::Err(ScanError::Forked {
                pid: self.shared.pid,
            });
        }
        let shared = &*self.shared;
        let mut state = shared.lock();
        loop {
            let head = state.head;
            let Some(slot) = state.slots.get_mut(head) else {
                return Poll::Done;
            };
            if let Some((item, bytes)) = slot.ready.pop_front() {
                let awaited = slot.ready.is_empty();
                state.buffered = state.buffered.saturating_sub(bytes);
                // A batch taken makes room in the budget and nothing else,
                // so it is news only for the workers that wait for room.
                // The others wait for the head to move on, and waking them
                // for every batch costs the consumer a system call each
                // time, to no end.
                //
                // Nor are the ones that wait for room woken for every
                // batch: a scan that converts more slowly than its threads
                // decode keeps the budget full, and would then pay that
                // system call per batch after all. They are woken once
                // half the budget is free, which no worker can still be
                // short of by more than it could by a full one, and when
                // the head task has nothing left to give: its worker may
                // push whatever the budget says, and if it is among the
                // waiting, nothing else will wake it.
                let wake = state.crowded > 0 && (awaited || state.buffered <= shared.budget / 2);
                drop(state);
                if wake {
                    shared.space.notify_all();
                }
                return match item {
                    Ok(batch) => Poll::Batch(batch),
                    Err(error) => {
                        shared.cancel();
                        Poll::Err(error)
                    }
                };
            }
            if !slot.done {
                return Poll::Empty;
            }
            // Drained: on to the next task, which lets the workers claim
            // one more and its own worker push past the budget.
            state.head += 1;
            shared.space.notify_all();
        }
    }

    /// See `BatchSource::wait`.
    fn wait(&self, ruby: &Ruby) -> bool {
        if !self.at_home() {
            // `try_next` reports it; there is nothing here to wait for.
            return false;
        }
        // Most waits are over before it is worth letting go of the GVL;
        // see `HOLD_MICROS`. Not one that comes after a wait Ruby did not
        // make: that one is owed, and is made without holding the GVL for
        // a while first; see `gvl::without_gvl_or_interrupts`.
        if !self.shared.owed.load(Ordering::Relaxed) && self.shared.linger() {
            return false;
        }
        // Noted before Ruby looks at its interrupts, which the caller
        // has it do next: what it runs then may bring the frames of the
        // scan back after the scan is over.
        let made = gvl::without_gvl_or_interrupts(ruby, &*self.shared);
        self.shared.owed.store(!made, Ordering::Relaxed);
        true
    }
}

impl Shared {
    /// Whether this is still the process that started the workers.
    fn at_home(&self) -> bool {
        process::id() == self.pid
    }

    /// Stops the workers and waits for each to let go of the file, so
    /// that a scan which has returned is not still reading it.
    ///
    /// A worker stops at its next batch, so the wait is usually over in
    /// the time a batch takes to decode, and it starts with the GVL held:
    /// see `HOLD_MICROS` for what letting go of it costs. But a worker may
    /// be held up for as long as a read of the file takes, which nothing
    /// bounds, and a wait with the GVL held stalls every Ruby thread: one
    /// decode thread that never came back once froze the whole process,
    /// after its scan had already been interrupted. So what is left of
    /// the wait after `hold` is made with the GVL released. It ends when
    /// Ruby has an interrupt for this thread, and is given up after
    /// `LEAVE_WAIT` in any case. A worker that is still at work then is
    /// left to finish what it is in the middle of, as the workers of an
    /// abandoned scan are: it takes itself off the books when it is done.
    ///
    /// No Ruby code runs here. The scan may be ending in an exception or
    /// a `break` that is yet to be resumed; see
    /// `gvl::without_gvl_or_interrupts`.
    fn leave(&self, ruby: &Ruby) {
        // In a forked child there are no workers to wait for, and the
        // lock may be held by one that no longer exists.
        if !self.at_home() {
            return;
        }
        self.cancel();
        // An interrupt that was signalled while the scan ran and never
        // waited for is the scan's, and has been acted on or will be. It
        // is not to end the wait below before that has begun.
        self.lock().interrupted = false;
        if self.gone(Instant::now() + self.hold, false) {
            return;
        }
        let leaving = Leaving {
            shared: self,
            until: Instant::now() + LEAVE_WAIT,
        };
        gvl::without_gvl_or_interrupts(ruby, &leaving);
    }
}

/// How long the end of a scan waits, at most, for its decode threads to
/// let go of the file.
pub(crate) const LEAVE_WAIT: Duration = Duration::from_secs(1);

/// The wait for the workers of a scan that is over.
struct Leaving<'a> {
    shared: &'a Shared,
    until: Instant,
}

impl Blocking for Leaving<'_> {
    fn block(&self) {
        self.shared.gone(self.until, true);
    }

    fn unblock(&self) {
        self.shared.unblock();
    }
}

impl Shared {
    /// Waits until every worker has let go of the file, or until
    /// `until`; if `interruptible`, which a wait without the GVL has to
    /// be, also until `unblock` is called. Whether the workers are gone.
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
                .ready
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl Drop for Threaded {
    fn drop(&mut self) {
        // In a forked child there are no workers to stop, and the lock
        // may be held by one that no longer exists.
        if self.at_home() {
            self.shared.cancel();
        }
    }
}

/// The scans of one open file that decode on threads and may not be over
/// yet: what `Reader#close` stops.
///
/// A scan that was abandoned half-read, an Enumerator that was asked for
/// a few rows and then dropped, is over for nobody: its threads are
/// parked on batches that will not be taken, until the GC frees its
/// cursor. That may be never, for all a program can tell: the collector
/// scans the machine stack conservatively, and a stale copy of a
/// reference there keeps a cursor alive round after round. So a reader
/// that is closed does not leave them to the collector.
///
/// The lock is taken with the GVL held, and never held while it is let
/// go of. So no thread holds it when a process forks, and the child may
/// take it, which it may not do with the lock of a `Shared`.
#[derive(Default)]
pub(crate) struct Scans(Mutex<Roll>);

#[derive(Default)]
struct Roll {
    /// One for every scan that started threads, in no order. Weak: what
    /// a scan holds is given back when its cursor lets go of it and its
    /// threads have ended, whatever is on this list. The entries of
    /// scans that are gone are taken off when the next one is added.
    open: Vec<Weak<Shared>>,
    /// Set by `stop`: the file is closed, and no scan of it starts a
    /// thread from here on.
    stopped: bool,
}

impl Scans {
    fn lock(&self) -> MutexGuard<'_, Roll> {
        // The list is a vector that is pushed to and taken whole, so a
        // poisoned lock still guards a list.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts a scan on the list. `false` if the file was closed already.
    fn enlist(&self, shared: &Arc<Shared>) -> bool {
        let mut roll = self.lock();
        if roll.stopped {
            return false;
        }
        roll.open.retain(|scan| scan.strong_count() > 0);
        roll.open.push(Arc::downgrade(shared));
        true
    }

    /// Stops every scan on the list, as freeing its cursor does: its
    /// threads stop at their next batch, and what they had ready is
    /// dropped. Returns the scans whose threads have yet to go, for
    /// `Stopped::leave` to wait for. Calls no Ruby, and waits for nothing.
    ///
    /// The caller has set `Opened::closed` by now. A scan that is under
    /// way, on another Ruby thread or around the block that is closing
    /// its reader, finds its threads stopped as it finds them when they
    /// have nothing left to decode, and must then find the reader closed
    /// as well: see `Cursor::run`.
    pub(crate) fn stop(&self) -> Stopped {
        let open = {
            let mut roll = self.lock();
            roll.stopped = true;
            mem::take(&mut roll.open)
        };
        let mut stopped = Vec::new();
        for scan in open {
            let Some(shared) = scan.upgrade() else {
                continue;
            };
            // Before its lock is touched: the threads of a scan that was
            // started by a process this one was forked from do not exist
            // here, and one of them may have held the lock.
            if shared.at_home() {
                shared.cancel();
                stopped.push(shared);
            }
        }
        Stopped(stopped)
    }
}

/// The scans that a close has stopped, for as long as it waits for their
/// threads.
#[derive(Default)]
pub(crate) struct Stopped(Vec<Arc<Shared>>);

impl Stopped {
    /// Whether there is no scan to wait for.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Waits for the threads of every scan to let go of the file and be
    /// gone, as the end of one scan waits for its own, and within the
    /// same limits; see `Shared::leave`. The limits are on the whole
    /// wait and not on that for each scan.
    ///
    /// No Ruby code runs here. A reader is closed from an `ensure`, from
    /// a handler of a signal and while the process exits, by a frame
    /// that may itself be inside a scan.
    pub(crate) fn leave(&self, ruby: &Ruby) {
        // As in `Shared::leave`: an interrupt that a scan was signalled
        // and never waited for is not to end this wait before it began.
        for shared in &self.0 {
            shared.lock().interrupted = false;
        }
        if self.gone(Instant::now() + hold(), false) {
            return;
        }
        let leaving = LeavingAll {
            stopped: self,
            until: Instant::now() + LEAVE_WAIT,
        };
        // A wait that Ruby does not make is not asked for again. It
        // makes none while it has something noted down for the thread,
        // and takes the note off only when it looks at the interrupts,
        // which runs Ruby code. The threads were told to stop, and each
        // takes itself off the books when it has: all that is lost is
        // that the close does not see it happen.
        gvl::without_gvl_or_interrupts(ruby, &leaving);
    }

    /// As `Shared::gone`, for all the scans, one after the other.
    fn gone(&self, until: Instant, interruptible: bool) -> bool {
        self.0
            .iter()
            .all(|shared| shared.gone(until, interruptible))
    }
}

/// The wait for the threads of all the scans a close has stopped.
struct LeavingAll<'a> {
    stopped: &'a Stopped,
    until: Instant,
}

impl Blocking for LeavingAll<'_> {
    fn block(&self) {
        self.stopped.gone(self.until, true);
    }

    fn unblock(&self) {
        // All of them: the wait is with one at a time, and moves on to
        // the next when the threads of that one are gone.
        for shared in &self.stopped.0 {
            shared.unblock();
        }
    }
}

/// A decode thread. It is never joined and never touches Ruby: all it
/// holds is Rust memory, which it gives back when the scan is cancelled
/// or runs out of tasks.
struct Worker {
    /// Declared, and so dropped, before `leave`: the worker lets go of the
    /// file first and only then reports itself gone.
    opened: Arc<Opened>,
    leave: Leave,
}

/// Takes a worker off the books when its thread ends, however it ends.
struct Leave {
    shared: Arc<Shared>,
    /// The task the worker is in the middle of.
    task: Cell<Option<usize>>,
    /// The worker's entry in the count of the process; `None` once it
    /// was taken out.
    counted: Option<LiveWorker>,
}

impl Worker {
    /// Starts one more worker for `shared`. `false` if the operating
    /// system has no thread to give.
    fn spawn(shared: &Arc<Shared>, opened: &Arc<Opened>, stack: usize) -> bool {
        // Counted before the thread exists, so that a `shutdown` right
        // after this cannot miss it.
        shared.lock().live += 1;
        let worker = Worker {
            opened: Arc::clone(opened),
            leave: Leave {
                shared: Arc::clone(shared),
                task: Cell::new(None),
                counted: Some(LiveWorker::new()),
            },
        };
        // If this fails, the closure is dropped right here, and `Leave`
        // takes the count back.
        let started = thread::Builder::new()
            .name("parket-decode".to_owned())
            .stack_size(stack)
            .spawn(move || worker.run())
            .is_ok();
        if started {
            // Only a thread that exists: one the operating system refused
            // decodes nothing.
            LiveWorker::started();
        }
        started
    }

    fn run(self) {
        block_signals();
        let shared = &*self.leave.shared;
        while let Some(index) = shared.claim() {
            self.leave.task.set(Some(index));
            // arrow-rs panics on some corrupt pages. Uncaught, that would
            // end this thread with its task forever unfinished.
            match guard(|| shared.decode(&self.opened, index)) {
                Ok(true) => shared.finish(index, None),
                // Cancelled: nobody is waiting for the rest.
                Ok(false) => break,
                Err(error) => {
                    // Here, on the thread that has the time for it: what
                    // the error is may take another read of the footer.
                    let error = match shared.tasks.get(index) {
                        Some(task) => self.opened.classify(&shared.plan, task.rg, error),
                        None => error,
                    };
                    shared.finish(index, Some(error));
                }
            }
            self.leave.task.set(None);
        }
    }
}

impl Drop for Leave {
    fn drop(&mut self) {
        // A task still claimed here was cut short: by a cancelled scan,
        // which this does nothing for, or by a panic that got past
        // `guard`. The consumer must then get an error, not wait for
        // batches that will never come.
        if let Some(index) = self.task.take() {
            let stopped = "a decode thread stopped in the middle of a row group";
            self.shared
                .finish(index, Some(ScanError::Format(stopped.to_owned())));
        }
        // Off the books of the process before those of the scan: whoever
        // waits for the scan's threads to be gone finds the count of the
        // process already down.
        drop(self.counted.take());
        let mut state = self.shared.lock();
        state.live = state.live.saturating_sub(1);
        drop(state);
        self.shared.ready.notify_all();
    }
}

/// The reader reports a Parquet failure as an `ArrowError` holding only the
/// failure's text, so the variant has to be read back out of its prefix to
/// tell an unsupported file, a failed read and a corrupt file apart.
fn scan_error(error: ArrowError) -> ScanError {
    let ArrowError::ParquetError(text) = error else {
        return ScanError::Format(error.to_string());
    };
    let (variant, message): (fn(String) -> ParquetError, &str) =
        if let Some(message) = text.strip_prefix("Parquet error: ") {
            (ParquetError::General, message)
        } else if let Some(message) = text.strip_prefix("NYI: ") {
            (ParquetError::NYI, message)
        } else if let Some(message) = text.strip_prefix("EOF: ") {
            (ParquetError::EOF, message)
        } else if let Some(message) = text.strip_prefix("Arrow: ") {
            (ParquetError::ArrowError, message)
        } else if let Some(message) = text.strip_prefix("External: ") {
            return external_error(message);
        } else {
            return ScanError::Format(text);
        };
    ScanError::from(variant(message.to_owned()))
}

/// What `read_exact_at` reports when the file ends before the bytes that
/// its metadata promised: the text of std's `UnexpectedEof` error.
const SHORT_READ: &str = "failed to fill whole buffer";

/// An error arrow-rs wrapped from elsewhere. The ones that matter are the
/// failed reads from `Source`, which should raise what the same failure
/// raises at open, and its reads of a file that was closed meanwhile.
/// `io::Error` prints an OS failure as
/// "<description> (os error <errno>)", which is enough to find the `Errno`
/// class again.
fn external_error(message: &str) -> ScanError {
    if message == SHORT_READ {
        return ScanError::Format(format!("truncated file: {message}"));
    }
    // A read of a file that `Reader#close` has closed; see
    // `source::ClosedRead`.
    if message == CLOSED_READ {
        return ScanError::Closed;
    }
    let errno = message
        .strip_suffix(')')
        .and_then(|rest| rest.rsplit_once(" (os error "))
        .and_then(|(_, code)| code.parse().ok());
    match errno {
        Some(errno) => ScanError::Os { errno, path: None },
        None => ScanError::Format(message.to_owned()),
    }
}
