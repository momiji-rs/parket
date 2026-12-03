//! `Parket::Writer`, the object behind `Parket.write`: its TypedData and
//! methods, its state (open, closed with the summary of the file, failed
//! with the text of the failure, aborted), the three kinds of destination
//! (a path, a File, an IO) and the writes to an IO, the check that the
//! process is still the one that opened it, and the free hook.

mod batch;
mod cell;
mod column;
mod engine;
mod props;
mod rows;
mod schema;
mod sink;

use std::{
    cell::{Cell, RefCell, RefMut},
    fs,
    mem::{self, ManuallyDrop},
    os::fd::RawFd,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        OnceLock,
    },
};

use magnus::{
    error::ErrorType, function, gc::Marker, method, prelude::*, rb_sys::AsRawValue,
    typed_data::Obj, DataTypeFunctions, Error, RArray, RModule, RString, Ruby, Symbol, TypedData,
    Value,
};
use parquet::{arrow::parquet_to_arrow_schema, file::metadata::ParquetMetaData};

use crate::{
    error::{
        self, check_stack, guard, to_rb, ScanError, CLOSED_ERROR, ERROR, STACK_HEADROOM,
        UNSUPPORTED_ERROR, WRITER_ABORTED, WRITER_CLOSED, WRITER_IN_USE,
    },
    ffi::{self, Slots, ID, VALUE},
    gvl::{self, Blocking},
    meta,
    source::SourcePath,
};

use self::{
    batch::Element,
    cell::{Bad, Reader, What},
    column::ColumnBuilder,
    engine::{Engine, Halt, Limits, Switch, Waited},
    props::{Dictionary, Level, Options},
    schema::{ColumnSpec, Kind},
    sink::{Refused, Sink, Stage},
};

/// The ID of `write`, the method an IO is given the bytes of its file
/// by: looked up once, when the extension is loaded.
static WRITE: OnceLock<ID> = OnceLock::new();

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    engine::init(ruby, module)?;
    // How a BigDecimal is read goes by the bigdecimal that is loaded,
    // until a test or a benchmark says otherwise.
    engine::set_decimal_route(cell::init(ruby)?);
    batch::init(ruby, module)?;
    // Set once: the extension is loaded once.
    let _ = WRITE.set(ffi::intern(ruby, "write"));
    let class = module.define_class("Writer", ruby.class_object())?;
    // Writers come from `Parket.write` only. Without this, `Writer.new`
    // and `dup` would produce an object with no Rust state behind it.
    class.undef_default_alloc_func();
    // The wrapper finds its class by name on first use, by a call of
    // `Object.const_get`, which is Ruby code, and magnus makes that call
    // from the frame that holds the writer it is about to wrap: the first
    // `Parket.write` of a process. A call into Ruby may return twice, and
    // that frame would then wrap the one writer in two objects, each of
    // which frees it; a continuation captured in a `const_get` that was
    // redefined, and called after the write, ended the process. Looked
    // up now, there is no such call later, and this frame owns nothing.
    // `reader::init` and `cursor::init` do the same.
    let _ = <Writer as TypedData>::class(ruby);

    class.define_singleton_method("_open_path", function!(Writer::open_path, 11))?;
    class.define_singleton_method("_open_file", function!(Writer::open_file, 11))?;
    class.define_singleton_method("_open_io", function!(Writer::open_io, 11))?;

    class.define_method("<<", method!(Writer::push, 1))?;
    class.define_method("append_rows", method!(Writer::append_rows, 1))?;
    class.define_method("append_batch", method!(Writer::append_batch, 1))?;
    class.define_method("abort", method!(Writer::abort, 0))?;
    class.define_method("num_rows", method!(Writer::num_rows, 0))?;
    class.define_method("closed?", method!(Writer::is_closed, 0))?;
    // Private from the start: `lib/parket/writer.rb` wraps them.
    class.define_private_method("_close", method!(Writer::close, 1))?;
    class.define_private_method("_state", method!(Writer::state, 0))?;
    class.define_private_method("_row_groups", method!(Writer::row_groups, 0))?;
    Ok(())
}

/// One column of the file being written: what it is, how its values are
/// read, and those that were read and not handed off yet.
struct Column {
    spec: ColumnSpec,
    reader: Reader,
    /// What the elements of a `Parket::Buffer` of the column are; `None`
    /// for a column that takes none.
    packed: Option<Element>,
    builder: ColumnBuilder,
}

/// What `close` reports of the file, and what the footer says of it.
struct Summary {
    rows: u64,
    row_groups: usize,
    bytes: u64,
    metadata: ParquetMetaData,
}

/// Where a writer stands.
enum End {
    Open,
    Closed(Summary),
    /// With the class and the message of what it failed with.
    Failed(String),
    Aborted,
}

/// `End` without what it carries, for the accessors that answer without
/// asking for the state itself: `closed?`, and `inspect` through `_state`.
const OPEN: u8 = 0;
const CLOSED: u8 = 1;
const FAILED: u8 = 2;
const ABORTED: u8 = 3;
/// Failed, and not by a call of the writer: by `Writer::breach`, while
/// another call had the state itself, which therefore still says open.
const BROKEN: u8 = 4;

/// Why a hand-off or a close did not go through.
enum Fault {
    /// The sink or the encoder failed. The file is lost, and the writer
    /// with it.
    Failed(ScanError),
    /// This process is not the one that opened the writer, whose number
    /// this is. The file is that process's, and is left alone.
    Forked(u32),
}

impl From<ScanError> for Fault {
    fn from(error: ScanError) -> Self {
        Self::Failed(error)
    }
}

const NO_ENGINE: &str = "an open writer has no file to write to";

/// Where a writer writes to.
enum Destination {
    /// A path: the file is written beside it and renamed.
    Path(SourcePath),
    /// The descriptor of a File of the caller's.
    File(RawFd),
    /// An object with a `write` method, and whether that method is done
    /// with what it is given when it returns; see `Writer::consumes`.
    Io(VALUE, bool),
}

/// What a frame fails with that a continuation (`callcc`) brought back
/// after the call into Ruby it was captured in had returned once
/// already: the writer has gone on without it.
pub(crate) const REENTERED: &str =
    "writer re-entered through a continuation after the call into Ruby it was captured in had \
     returned";

/// The fewest bytes an IO is offered that has taken fewer than it was
/// given; see `Call::drain`.
const LEAST_OFFER: usize = 1024;

/// What a writer says it failed with after `Writer::breach`.
const BREACHED: &str = "RuntimeError: a continuation left a call of the writer unfinished";

/// What a writer says it failed with when a write to its IO was left by
/// a continuation: how much of the bytes the IO has, nobody knows.
const LEFT: &str = "RuntimeError: a continuation left a write to the IO unfinished";

/// What a writer says it failed with when an append of buffers that was
/// made with the GVL released was left by a continuation in the middle
/// of its batch: the rows of the batch are neither in the file nor out
/// of it, and nothing is left that could take the append up again.
const LEFT_BATCH: &str = "RuntimeError: a continuation left an append of buffers unfinished";

/// Everything of a writer that an append, a close or an abort changes.
struct Core {
    columns: Vec<Column>,
    limits: Limits,
    /// The rows the builders hold: those since the last hand-off.
    pending: usize,
    /// Whether those rows are to be handed off before any more are
    /// converted: a hand-off that was due, and that an interrupt came
    /// before. The next call makes it first, so that the rows of a
    /// hand-off are the same whether or not a wait was cut short.
    owed: bool,
    /// The rows every builder has room for beyond those it holds.
    spare: usize,
    /// The rows of the open row group, those of the builders included.
    group_rows: usize,
    /// The raw bytes handed off to the open row group.
    group_bytes: usize,
    /// The rows of the file so far.
    rows: u64,
    /// How many conversions that call Ruby were begun, and how many
    /// calls into Ruby the writer has returned from: those of its
    /// conversions, its waits and its writes to an IO. By these a frame
    /// that a continuation brought back knows that it is one: they are
    /// here, and not on the stack that came back with it. See
    /// `Core::convert`, `cell::Calling::after` and `Call::returned`.
    conversions: u64,
    returns: u64,
    /// One count for every row of a chunk, for the rows that are Hashes:
    /// see `cell::Hashes`. As many as the largest chunk so far had rows.
    found: Vec<u32>,
    /// Whether a column is a time of day, a UUID or a fixed_binary
    /// column: the rows of such a file are converted by a function of
    /// their own; see `rows::convert_columns`.
    sized: bool,
    /// Whether a row of the append under way was a Hash: its rows are
    /// then converted inside a protect, whatever the columns are.
    keyed: bool,
    /// Whether the last row that was a Hash had its columns under their
    /// Symbols: the next is asked for them first.
    symbols: bool,
    /// `None` once the writer is closed, failed or aborted.
    engine: Option<Engine>,
    /// The file under its temporary name; `None` once it was renamed or
    /// removed, and for a destination that is no path.
    stage: Option<Stage>,
    /// The destination if it is a path, for the message of a system
    /// error.
    path: Option<SourcePath>,
    /// Whether the file is synced to its device before `close` returns.
    fsync: bool,
    /// The bytes on their way to an IO: taken out of the spill, and
    /// written from here. They are here, and not in the frame that
    /// writes them, so that a frame which a continuation brings back
    /// owns nothing that was freed since.
    outgoing: Vec<u8>,
    /// Whether a write of `outgoing` to the IO is under way. It still is
    /// when the frame that made it is gone, which is how the next call
    /// learns that nobody knows how much of them the IO was given.
    draining: bool,
    /// The key-value metadata that a close under way is to write, here
    /// for the same reason as `outgoing`.
    pairs: Vec<(String, String)>,
    /// What an append of a batch keeps while it lasts, here for the
    /// same reason again; see `batch::Scratch`.
    batch: batch::Scratch,
    /// What `close` reports, from when the footer is written until the
    /// file is where it goes.
    sealed: Option<Summary>,
    end: End,
}

impl Core {
    /// The raw bytes of the rows the builders hold: the size of their
    /// values before any encoding; see `ColumnBuilder::raw_bytes`. They
    /// depend on the values alone: a column that is declared nullable
    /// and holds no null counts what one that is not does.
    fn pending_bytes(&self) -> usize {
        self.columns.iter().fold(0usize, |bytes, column| {
            bytes.saturating_add(column.builder.raw_bytes(self.pending))
        })
    }

    /// Whether the rows the builders hold are long values: whether one
    /// column has half the bytes of a hand-off that is due by its bytes,
    /// or more. See `engine::LONG_QUEUE_BYTES`.
    fn long(&self) -> bool {
        let most = self
            .columns
            .iter()
            .map(|column| column.builder.raw_bytes(self.pending))
            .max();
        most.is_some_and(|bytes| bytes >= self.limits.handoff_bytes / 2)
    }

    fn heap_bytes(&self) -> usize {
        self.columns
            .iter()
            .map(|column| column.builder.heap_bytes())
            .sum::<usize>()
            + self.found.capacity() * size_of::<u32>()
            + self.outgoing.capacity()
            + self.batch.heap_bytes()
    }

    /// The engine of an open writer, in the process that opened it.
    fn engine(&mut self) -> Result<&mut Engine, Fault> {
        let Some(engine) = self.engine.as_mut() else {
            return Err(ScanError::Format(NO_ENGINE.to_owned()).into());
        };
        match engine.stranger() {
            Some(pid) => Err(Fault::Forked(pid)),
            None => Ok(engine),
        }
    }

    /// Hands the rows of the builders off to be encoded, and ends the row
    /// group with them if it now has the rows or the raw bytes of one, or
    /// if the file is `closing`. Row groups are cut here and nowhere
    /// else, by what was appended alone.
    ///
    /// Waits for nothing: the room for the hand-off was waited for
    /// before, see `Engine::make_room`.
    fn hand_off(&mut self, closing: bool) -> Result<(), Fault> {
        let bytes = self.pending_bytes();
        let rows = self.pending;
        self.engine()?;
        let parts = self
            .columns
            .iter_mut()
            .map(|column| column.builder.take(rows))
            .collect();
        self.pending = 0;
        self.spare = 0;
        self.owed = false;
        self.group_bytes = self.group_bytes.saturating_add(bytes);
        let last = closing
            || self.group_rows >= self.limits.row_group_rows
            || self.group_bytes >= self.limits.row_group_bytes;
        if last {
            self.group_rows = 0;
            self.group_bytes = 0;
        }
        self.engine()?.hand_off(Some(parts), last, closing)?;
        Ok(())
    }

    /// Completes the file whose row groups are all in it: writes the
    /// footer, with `pairs` as its key-value metadata, and syncs the file
    /// if that was asked for. What `close` reports is kept in `sealed`.
    /// Runs no Ruby code.
    fn seal(&mut self, ruby: &Ruby, pairs: Vec<(String, String)>) -> Result<(), Fault> {
        let rows = self.rows;
        let fsync = self.fsync;
        let engine = self.engine()?;
        let (metadata, bytes) = engine.finish(pairs)?;
        if fsync {
            if let Err(error) = engine.sync(ruby) {
                // A File of the caller's now holds a complete file that
                // this close does not stand behind.
                engine.unfooter();
                return Err(error.into());
            }
        }
        self.sealed = Some(Summary {
            rows,
            row_groups: metadata.num_row_groups(),
            bytes,
            metadata,
        });
        Ok(())
    }

    /// Gives the file of a path its name, and syncs its directory if the
    /// file was synced. With the GVL held, and with nothing in between
    /// that Ruby could interrupt.
    ///
    /// A sync of the directory that fails comes back as `Ok(Some(..))`:
    /// the file is in place by then, and the writer is closed.
    fn publish(&mut self) -> Result<Option<ScanError>, Fault> {
        let (Some(stage), Some(engine)) = (self.stage.as_mut(), self.engine.as_ref()) else {
            return Ok(None);
        };
        let Some(file) = engine.file() else {
            return Err(ScanError::Format(NO_ENGINE.to_owned()).into());
        };
        stage.publish(file).map_err(ScanError::from)?;
        if !self.fsync {
            return Ok(None);
        }
        let synced = match engine.directory_fault() {
            true => Err(std::io::Error::from_raw_os_error(libc::EIO)),
            false => stage.sync_directory(),
        };
        Ok(synced.err().map(|error| {
            let directory = self.path.as_ref().map(|path| SourcePath {
                bytes: stage.directory().to_vec(),
                encoding: path.encoding,
            });
            match directory {
                Some(directory) => ScanError::from(error).with_path(&directory),
                None => error.into(),
            }
        }))
    }

    /// Moves what the file has for its IO into `outgoing`, all of it if
    /// `whole`, and returns the most bytes the IO is given at once;
    /// `None` if there is nothing, as for every file that goes to no IO.
    fn take_spilled(&mut self, whole: bool) -> Result<Option<usize>, Fault> {
        let Some(engine) = self.engine.as_ref() else {
            return Err(ScanError::Format(NO_ENGINE.to_owned()).into());
        };
        if let Some(pid) = engine.stranger() {
            return Err(Fault::Forked(pid));
        }
        self.outgoing.clear();
        Ok(engine
            .take_spilled(&mut self.outgoing, whole)
            .then(|| engine.piece().max(1)))
    }

    /// Gives up everything the writer holds for writing, and leaves it at
    /// `end`: the encoder threads, which are told and waited for, the
    /// encoder and the file, the staged file if it was not renamed, and
    /// the rows that were not handed off.
    fn discard(&mut self, ruby: &Ruby, end: End) {
        if let Some(mut engine) = self.engine.take() {
            // First the threads: once they are gone, or given up on,
            // nothing writes to the file, and it can be removed.
            engine.leave(ruby);
            // Under `guard`: after a failure the encoder may be in any
            // state, and it is arrow-rs that takes it apart.
            let _ = guard(move || {
                drop(engine);
                Ok(())
            });
        }
        if let Some(mut stage) = self.stage.take() {
            stage.discard();
        }
        for column in &mut self.columns {
            drop(column.builder.take(0));
        }
        self.pending = 0;
        self.spare = 0;
        self.owed = false;
        // What was on its way to an IO stays where it is.
        self.outgoing = Vec::new();
        self.draining = false;
        self.pairs = Vec::new();
        self.batch = batch::Scratch::default();
        self.sealed = None;
        self.end = end;
    }
}

/// The name of a column as the two Ruby objects it goes by: a frozen
/// String, the very object the schema has for it, and a Symbol. They are
/// what a Hash of columns and a row that is a Hash are asked for, and the
/// String is what an error names its column by.
struct Key {
    string: Cell<VALUE>,
    symbol: Cell<VALUE>,
}

/// A file being written. The Ruby object holds the schema, the path and
/// the metadata Hash as instance variables; this is the rest.
///
/// Not `wb_protected` and without a `compact` hook: the keys are marked
/// on every GC and never move.
///
/// Freeing it is all the GC does to a writer nobody closed, and it is
/// done by dropping what is here: the engine tells its threads that the
/// file is over and waits for none, the sink is dead before arrow-rs
/// lets go of it, and the stage removes its file. Nothing of that calls
/// Ruby, and nothing renames.
#[derive(TypedData)]
#[magnus(class = "Parket::Writer", mark, size, free_immediately)]
pub(crate) struct Writer {
    /// The names of the columns as Ruby objects.
    ///
    /// These and `io` are the only VALUEs the writer keeps in Rust heap
    /// memory. The mark hook reports them to the GC, which keeps them
    /// alive and in place. They are outside `core`, so the hook never
    /// has to ask for a borrow, and in cells, so they can be set once
    /// the writer is wrapped: each is made after that, and put here
    /// before the next Ruby call.
    keys: Box<[Key]>,
    /// The IO the file is written to, for a destination that is one;
    /// `nil` otherwise. Its `write` is called by the thread that
    /// appends, and by nobody else.
    io: Cell<VALUE>,
    /// Whether the `write` of the IO is done with the String it is given
    /// when it returns, as `StringIO#write` is, which copies it: the
    /// String is then emptied after every call, instead of being left
    /// for the collector to find. A file of megabytes is megabytes of
    /// such Strings, which Ruby gets to slowly while it allocates
    /// little: beside a StringIO they were seen to add 90 MiB to a write
    /// of 220 MiB. `lib/parket/writer.rb` says which it is. (It is of
    /// no use to `IO#write`, which keeps the bytes in a String of its
    /// own until the next collection.)
    consumes: bool,
    /// What ends the file without `core`, and where its stage is, if it
    /// has one: for `breach`, which cannot ask for `core`.
    switch: Switch,
    staged: Option<PathBuf>,
    /// The rows accepted so far, for `num_rows`, and where the writer
    /// stands, for `closed?`: both answer from any thread at any time,
    /// also while another call has `core`.
    rows: AtomicU64,
    state: AtomicU8,
    /// Counts the calls that have ended; see `Call`.
    epoch: Cell<u64>,
    /// Whether the thread that appends may be at work on `core` with the
    /// GVL released; see `Call::unheld`, and `Drop` for what it is for.
    adrift: AtomicBool,
    /// Dropped by hand: see `Drop`.
    core: ManuallyDrop<RefCell<Core>>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        // A process that was forked while the thread that appends was at
        // work on `core` with the GVL released has `core` as it was at
        // that instant: a vector may be between two of the assignments
        // that move it, and what it says it owns may not be its own to
        // free. The thread does not exist here, and nothing will ever
        // put `core` right, so it is left as it is, and its memory with
        // it. The file is the parent's in any case: nothing of it is
        // removed or written here.
        if self.adrift.load(Ordering::Acquire) && !self.switch.ours() {
            return;
        }
        // SAFETY: dropped here and nowhere else, once.
        unsafe { ManuallyDrop::drop(&mut self.core) };
    }
}

/// A stretch of a call that the thread makes with the GVL released; see
/// `Call::unheld`. Plain data, all of it: the frame it is in may come
/// back by a continuation, and must have nothing to free.
struct Stretch<'a, T> {
    /// What Ruby's unblock function reaches the thread by.
    switch: &'a Switch,
    /// What `block` runs, and what it runs it on.
    work: fn(&mut Core, &AtomicU64) -> T,
    core: *mut Core,
    counted: &'a AtomicU64,
    /// What became of it.
    outcome: Cell<Stretched<T>>,
}

/// What became of a stretch that was to be made with the GVL released.
#[derive(Clone, Copy)]
pub(super) enum Stretched<T> {
    /// It was made, and came to this.
    Done(T),
    /// It was not begun: Ruby had an interrupt for the thread, and did
    /// not let go of the GVL.
    Skipped,
    /// It was begun and never said what it came to: it panicked.
    Lost,
}

// SAFETY: `block` is the only thing that touches `core` and `outcome`
// while Ruby has the stretch, and Ruby calls it once, on the thread that
// made the stretch; that thread reads `outcome` once the call has
// returned. `unblock`, which other threads call, touches the switch
// alone, which is made for that.
unsafe impl<T> Sync for Stretch<'_, T> {}

impl<T: Copy> Blocking for Stretch<'_, T> {
    fn block(&self) {
        self.outcome.set(Stretched::Lost);
        // SAFETY: `core` is the call's for as long as it lasts, and
        // nothing else touches it while this runs: the frame that made
        // the stretch waits for it. Ruby runs no code between that
        // frame's call and this one, so the frame is the one under way.
        let outcome = (self.work)(unsafe { &mut *self.core }, self.counted);
        self.outcome.set(Stretched::Done(outcome));
    }

    fn unblock(&self) {
        self.switch.interrupt();
    }
}

impl DataTypeFunctions for Writer {
    fn mark(&self, marker: &Marker) {
        for key in &self.keys {
            ffi::mark(marker, key.string.get());
            ffi::mark(marker, key.symbol.get());
        }
        ffi::mark(marker, self.io.get());
    }

    fn size(&self) -> usize {
        // `try_borrow`: this hook must neither block nor panic. A writer
        // that is in a call just reports its fixed part.
        size_of::<Self>()
            + self.keys.len() * size_of::<Key>()
            + self.core.try_borrow().map_or(0, |core| core.heap_bytes())
    }
}

/// One call that changes a writer, from `Writer::enter` until it returns:
/// the only holder of `core` for that long. A second call meanwhile, from
/// Ruby code that runs inside this one or from another thread that runs
/// while this one lets Ruby look at its interrupts, finds the writer in
/// use and raises.
///
/// Ruby code that runs inside the call may also capture a continuation,
/// and calling that later brings the frames of this call back after they
/// have returned. Such a frame must not go on: the writer has moved on
/// without it. It must not give the borrow back either, which it did when
/// it first returned. So each call remembers how many calls had ended
/// when it began, and one that finds another number is stale. A frame
/// that comes back while its call is still under way is told from the
/// count of the returns from Ruby instead; see `returned`.
///
/// # What a frame of the writer may do around a call into Ruby
///
/// "Ruby code" is more than the methods the writer calls. Ruby looks at
/// the interrupts of the thread whenever a call it makes returns, also
/// a call of a method that is written in C: the `initialize` of an
/// exception, the `to_s` of an Integer. A handler of a signal runs
/// there, and a handler can capture a continuation. So every one of
/// these may return twice: a method of a value, of a field or of an IO, a
/// Hash that compares keys, the making of an exception, a look at the
/// interrupts, and the look that follows a wait without the GVL. (That
/// wait itself has none before it or in it: see `gvl::without_gvl`.)
///
/// A continuation copies the machine stack and nothing else. What a
/// frame knows by its own variables, it knows again when it comes back;
/// what is in the writer has gone on. Two rules follow, and every frame
/// between a method of the writer and such a call keeps both:
///
/// - It owns nothing that has a destructor while the call is made. What
///   it would have freed the first time it returns, it would free again
///   the second. Vectors and strings that have to outlive a call into
///   Ruby are the writer's: `Core::outgoing`, `Core::pairs`,
///   `batch::Scratch`. What a message is made of is gone, and the
///   message handed over, before the exception is made of it
///   (`ffi::exception`, `ffi::row_exception`, `ffi::syserr`); an error
///   that is a class and a message is made into its exception by the
///   method of the writer itself, last of all, when its frames have
///   nothing left (`ffi::raisable`). `Call` is the one exception: its
///   destructor asks first.
/// - When the call returns, the frame asks whether it is still the one
///   under way, by `returned` (or by `cell::Trace::after`, inside a
///   conversion), before it reads or writes anything of the writer. What
///   says so is in the writer, where a continuation cannot put it back.
///   A frame that is not raises, and its callers return what it raised.
struct Call<'a> {
    writer: &'a Writer,
    epoch: u64,
    core: ManuallyDrop<RefMut<'a, Core>>,
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        if self.writer.epoch.get() == self.epoch {
            self.writer.epoch.set(self.epoch.wrapping_add(1));
            // SAFETY: dropped here and nowhere else, once.
            unsafe { ManuallyDrop::drop(&mut self.core) };
        }
    }
}

impl<'a> Call<'a> {
    /// The names of the columns as Ruby objects; see `Writer::keys`.
    /// They are the writer's and not this call's: good for as long as
    /// the writer is, which is longer than the call.
    fn keys(&self) -> &'a [Key] {
        &self.writer.keys
    }
}

impl Call<'_> {
    fn core(&mut self) -> &mut Core {
        &mut self.core
    }

    /// The name of column `index`.
    fn name(&self, index: usize) -> &str {
        self.core
            .columns
            .get(index)
            .map_or("", |column| column.spec.name.as_str())
    }

    /// Fails unless the writer is open: what an append asks first. A
    /// writer that was closed and one that was given up are the same to
    /// an append, closed; one that failed says what it failed with.
    fn open(&self, ruby: &Ruby) -> Result<(), Error> {
        let message = match &self.core.end {
            End::Open => return Ok(()),
            End::Closed(_) | End::Aborted => WRITER_CLOSED.to_owned(),
            End::Failed(text) => format!("writer failed: {text}"),
        };
        Err(Error::new(ruby.get_inner(&CLOSED_ERROR), message))
    }

    /// What a continuation did to the writer while no call could act on
    /// it is acted on by the first that can, here: a writer that was
    /// breached (`broken`), or left in the middle of a write to its IO or
    /// of a batch of buffers, has failed, if it was still open.
    #[cold]
    #[inline(never)]
    fn left(&mut self, ruby: &Ruby, broken: bool) {
        if !matches!(self.core.end, End::Open) {
            return;
        }
        let text = match (broken, self.core.draining) {
            (true, _) => BREACHED,
            (false, true) => LEFT,
            (false, false) => LEFT_BATCH,
        };
        self.core.discard(ruby, End::Failed(text.to_owned()));
        self.writer.state.store(FAILED, Ordering::Release);
    }

    /// Makes the rows accepted so far what `num_rows` answers.
    fn publish(&self) {
        self.writer.rows.store(self.core.rows, Ordering::Release);
    }

    /// The exception for a value that was refused in the chunk whose
    /// first row is row `first` of the file.
    ///
    /// An exception is made by a call into Ruby, like everything else of
    /// Ruby's, and a call may return twice; see `Call`. So what is asked
    /// of the value comes first, with nothing in hand, and what the
    /// message is made of is gone again, but for the message, by the
    /// time the exception is made of it.
    #[cold]
    #[inline(never)]
    fn refused(&mut self, ruby: &Ruby, bad: &Bad, first: u64) -> Error {
        if matches!(bad.what, What::Keys | What::Identity) {
            return rows::keys_error(ruby, self, bad, first);
        }
        if let Some(error) = bad.plain(ruby) {
            return error;
        }
        let reader = self
            .core
            .columns
            .get(bad.column)
            .map(|column| column.reader);
        let before = self.core.returns;
        let numeral = bad.numeral(ruby, reader);
        if let Err(stale) = self.returned(ruby, before) {
            return stale;
        }
        let columns = &self.core.columns;
        let column = columns
            .get(bad.column)
            .map(|column| (&column.spec, column.reader));
        let name = column
            .and_then(|_| self.writer.keys.get(bad.column))
            .map_or(ffi::NIL, |key| key.string.get());
        let (class, message, row) = bad.message(ruby, numeral, first, columns.len(), column);
        error::row_error(ruby, class, message, row, name)
    }

    /// To be called when a call that may have run Ruby code has returned,
    /// with what `Core::returns` was before it, and before anything else
    /// of the writer is touched.
    ///
    /// Ruby code may capture a continuation, and calling that later
    /// brings this frame back as it was, however long ago: after the
    /// call it belongs to has returned, or while a later part of the
    /// same call is under way. Every return is counted in the writer,
    /// which did not come back with the frame, so a second return finds
    /// another count than the first left, or another call under way.
    /// It must not go on: what the frame was doing is done or given up.
    fn returned(&mut self, ruby: &Ruby, before: u64) -> Result<(), Error> {
        // The call first: if it is over, `core` is not this frame's to
        // look at.
        if self.writer.epoch.get() != self.epoch || self.core.returns != before {
            return Err(self.stale(ruby));
        }
        self.core.returns = before.wrapping_add(1);
        Ok(())
    }

    /// What a frame of this call fails with that a continuation brought
    /// back; see `returned` and `Core::convert`.
    ///
    /// If the call itself is over, nothing of the writer is this frame's
    /// to touch; a call that was under way when the continuation was
    /// called is left behind for good, see `Writer::breach`. If this is
    /// still the call under way, the continuation was called from a
    /// later part of it, which was thereby left where it stood. That was
    /// a conversion, with some of its columns converted and some not,
    /// whose rows are taken out again as its protect would have done; or
    /// it was a write to the IO, and then the file is lost: nobody knows
    /// how much of it the IO was given; or it was an append of buffers
    /// with the GVL released, which was in the middle of its batch, and
    /// the file is lost as well.
    fn stale(&mut self, ruby: &Ruby) -> Error {
        let error = Error::new(ruby.exception_runtime_error(), REENTERED);
        if self.writer.epoch.get() != self.epoch {
            self.writer.breach();
            return error;
        }
        let left = match (self.core.draining, self.core.batch.under_way()) {
            (true, _) => Some(LEFT),
            (false, true) => Some(LEFT_BATCH),
            (false, false) => None,
        };
        if let Some(left) = left {
            self.core.discard(ruby, End::Failed(left.to_owned()));
            self.writer.state.store(FAILED, Ordering::Release);
            return error;
        }
        let held = self.core.pending;
        for column in &mut self.core.columns {
            column.builder.truncate(held);
        }
        error
    }

    /// Waits until the encoder threads have what `ask` waits for, and
    /// writes to the IO whenever there is something for it meanwhile:
    /// an encoder thread may be waiting for just that.
    ///
    /// A failure of the encoder or the sink fails the writer; an
    /// interrupt that ends a wait leaves it as it was.
    fn wait(
        &mut self,
        ruby: &Ruby,
        ask: fn(&mut Engine, &Ruby) -> Result<Waited, Halt>,
    ) -> Result<(), Error> {
        loop {
            let before = self.core.returns;
            let outcome = self.core.engine().map(|engine| ask(engine, ruby));
            // A wait lets Ruby look at its interrupts, and so may run a
            // handler of a signal.
            self.returned(ruby, before)?;
            match outcome {
                Ok(Ok(Waited::Met)) => return Ok(()),
                Ok(Ok(Waited::Again)) => {}
                Ok(Ok(Waited::Drain)) => self.drain(ruby, false)?,
                Ok(Err(Halt::Raised(error))) => return Err(error),
                Ok(Err(Halt::Failed(error))) => return Err(self.fail(ruby, error.into())),
                Err(fault) => return Err(self.fail(ruby, fault)),
            }
        }
    }

    /// Writes what the file has for its IO to the IO, if there is enough
    /// of it to be worth a call; see `sink::Spill::due`.
    fn drain_due(&mut self, ruby: &Ruby) -> Result<(), Error> {
        match self.core.engine().map(|engine| engine.spilled()) {
            Ok(true) => self.drain(ruby, false),
            Ok(false) => Ok(()),
            Err(fault) => Err(self.fail(ruby, fault)),
        }
    }

    /// Writes what the file has for its IO to the IO: all of it if
    /// `whole`, which the close asks for, and else all but an end that
    /// is not worth a call; see `sink::Spill::take`. Does nothing for a
    /// file that goes to no IO.
    ///
    /// `write` is called here, on the thread that appends, with a String
    /// of its own for every call, and for as long as it returns fewer
    /// bytes than it was given it is called again with what is left. A
    /// String is a copy, so an IO that takes little at a time is offered
    /// little more than it took: twice that, and again as much as there
    /// is once it takes all it is offered. Otherwise megabytes would be
    /// copied for every kilobyte it takes. It is
    /// Ruby code: the bytes are out of the spill and in `Core::outgoing`
    /// before it runs, no lock is held, and this frame keeps nothing but
    /// numbers. Whatever leaves it otherwise than by returning a count
    /// fails the writer, for how much of the bytes the IO then has
    /// nobody can tell: its own exception, which goes on to the caller
    /// as it is, an interrupt, a `throw`, a count that cannot be.
    fn drain(&mut self, ruby: &Ruby, whole: bool) -> Result<(), Error> {
        let piece = match self.core.take_spilled(whole) {
            Ok(Some(piece)) => piece,
            Ok(None) => return Ok(()),
            Err(fault) => return Err(self.fail(ruby, fault)),
        };
        let Some(write) = WRITE.get().copied() else {
            return Err(self.fail(ruby, ScanError::Format(NO_ENGINE.to_owned()).into()));
        };
        let io = self.writer.io.get();
        let total = self.core.outgoing.len();
        self.core.draining = true;
        let mut written = 0usize;
        let mut offer = piece;
        while written < total {
            let length = (total - written).min(offer);
            // Asked for anew each time round: nothing else touches the
            // bytes while this call has the writer, and what is given to
            // the IO is a copy made before any of its code runs.
            let first = self.core.outgoing.as_ptr().wrapping_add(written);
            let before = self.core.returns;
            let consumes = self.writer.consumes;
            // SAFETY: the mark hook keeps `io` alive and in place;
            // `first` points to `length` bytes of `outgoing`, which is
            // not touched before the String is made of them.
            let returned = unsafe { ffi::io_write(ruby, io, write, first, length, consumes) };
            self.returned(ruby, before)?;
            let count = match returned {
                Ok(count) => count,
                Err(error) => return Err(self.broke(ruby, error)),
            };
            match ffi::fixnum_value(count) {
                Some(count) if count > 0 && count as u64 <= length as u64 => {
                    let count = count as usize;
                    written += count;
                    offer = match count < length {
                        true => count.saturating_mul(2).max(LEAST_OFFER),
                        false => offer.saturating_mul(2).min(piece),
                    };
                }
                _ => {
                    let error = miscounted(ruby, io, count, length);
                    return Err(self.broke(ruby, error));
                }
            }
        }
        self.core.outgoing.clear();
        self.core.draining = false;
        if let Some(engine) = self.core.engine.as_ref() {
            engine.delivered();
        }
        Ok(())
    }

    /// Runs `work` on this thread with the GVL released, and returns
    /// what became of it, and what Ruby raised in the thread when it had
    /// the GVL back, if it raised: an interrupt that is to be acted on
    /// now. `work` is given the writer's state and the count behind
    /// `Writer#num_rows`.
    ///
    /// What is held, and why this is sound:
    ///
    /// - `work` has `core` to itself. This call holds the borrow of it
    ///   throughout, so whatever another Ruby thread asks of the writer
    ///   meanwhile finds it in use and raises, as it does while this
    ///   thread waits; the accessors and the hooks of the collector read
    ///   what is outside of `core`. `breach` ends the file through the
    ///   engine's own lock.
    /// - `work` calls nothing of Ruby, reads no Ruby object and
    ///   allocates none. Its own allocations are Rust's.
    /// - It cannot be left behind, and it is not made twice. It is not
    ///   Ruby code, and Ruby runs none from the moment it is asked to
    ///   let go until `work` has returned: it looks at the interrupts of
    ///   the thread after that, and not before. Ruby's unblock function
    ///   tells `work` through the engine that it is wanted back, and it
    ///   says where it stopped.
    /// - A panic in it is caught before it reaches Ruby's frames, and
    ///   shows as a stretch that is lost.
    /// - A process forked meanwhile gets `core` in whatever state the
    ///   fork found it: see `Drop for Writer`.
    ///
    /// When the GVL is back, Ruby may run a handler of a signal before
    /// this returns, and that may capture a continuation, which brings
    /// this frame back later. So the frame asks whether it is still the
    /// one under way before it looks at anything, as after every other
    /// return from Ruby; an `Err` is that it is not. And it has nothing
    /// to free either time: the stretch is plain data, which is why what
    /// it comes to has to be, and what it works on is the writer's.
    fn unheld<T: Copy>(
        &mut self,
        ruby: &Ruby,
        work: fn(&mut Core, &AtomicU64) -> T,
    ) -> Result<(Stretched<T>, Option<Error>), Error> {
        const { assert!(!mem::needs_drop::<Stretch<'static, T>>()) };
        let stretch = Stretch {
            switch: &self.writer.switch,
            work,
            core: &raw mut **self.core,
            counted: &self.writer.rows,
            outcome: Cell::new(Stretched::Skipped),
        };
        let before = self.core.returns;
        self.writer.adrift.store(true, Ordering::Release);
        let raised = gvl::without_gvl(ruby, &stretch).err();
        self.returned(ruby, before)?;
        self.writer.adrift.store(false, Ordering::Release);
        Ok((stretch.outcome.get(), raised))
    }

    /// What a thread does that was wanted where it holds the GVL, in
    /// the middle of an append it makes without: raises what an encoder
    /// thread failed with, writes to the IO what is due, and lets Ruby
    /// act on what it has for the thread. What `wait` and `hand_off` do
    /// between them for an append that holds the GVL.
    fn back(&mut self, ruby: &Ruby) -> Result<(), Error> {
        match self.core.engine().map(Engine::failure) {
            Ok(None) => {}
            Ok(Some(error)) => return Err(self.fail(ruby, error.into())),
            Err(fault) => return Err(self.fail(ruby, fault)),
        }
        self.drain_due(ruby)?;
        let before = self.core.returns;
        let looked = ruby.thread_check_ints();
        self.returned(ruby, before)?;
        if looked.is_err() {
            // The append ends with what Ruby raised.
            self.core.batch.over();
        }
        looked
    }

    /// Tells the engine what kind of rows the next hand-off has.
    fn expect(&mut self) {
        let long = self.core.long();
        if let Some(engine) = self.core.engine.as_mut() {
            engine.expect(long);
        }
    }

    /// Hands the converted rows off, and then lets Ruby act on what it
    /// has for this thread: a signal, a `Timeout`, a `Thread#kill`, or
    /// another thread's turn.
    ///
    /// The hand-off waits first, for the encoder threads to have room for
    /// it, and that wait and the look after it are the places in an
    /// append where Ruby code may run, together with the writes to an IO
    /// that are due before and after. All are outside every conversion.
    /// An interrupt that ends the wait leaves the rows where they are,
    /// accepted and not handed off, and the hand-off owed: the writer is
    /// as good as before, and the next call makes the hand-off first. The
    /// rows that were handed off are in the file whatever happens next.
    fn hand_off(&mut self, ruby: &Ruby) -> Result<(), Error> {
        self.core.owed = true;
        self.expect();
        self.wait(ruby, Engine::make_room)?;
        if let Err(fault) = self.core.hand_off(false) {
            return Err(self.fail(ruby, fault));
        }
        self.drain_due(ruby)?;
        let before = self.core.returns;
        let looked = ruby.thread_check_ints();
        self.returned(ruby, before)?;
        looked
    }

    /// Makes the hand-off that an earlier call left owed, if one did.
    fn settle(&mut self, ruby: &Ruby) -> Result<(), Error> {
        if self.core.owed {
            self.hand_off(ruby)?;
        }
        Ok(())
    }

    /// Completes the file: hands off the rows that are left, waits until
    /// every row group is in the file, and then writes the footer and
    /// gives the file its name. The key-value metadata is in
    /// `Core::pairs`.
    ///
    /// The two waits are where an interrupt lands, and it lands before
    /// the footer: the writer is then still open, with nothing at the
    /// destination, and whoever rescues the interrupt may close again or
    /// abort. From the footer on nothing waits and nothing looks, but
    /// for an IO, which is given the footer by its `write` like the rest:
    /// what leaves that call otherwise than by returning fails the
    /// writer, whatever the IO was given.
    fn finish(&mut self, ruby: &Ruby) -> Result<(), Error> {
        if self.core.pending > 0 {
            self.expect();
            self.wait(ruby, Engine::make_room)?;
            if let Err(fault) = self.core.hand_off(true) {
                return Err(self.fail(ruby, fault));
            }
        } else {
            // A row group that the last hand-off left open ends here.
            let ended = self
                .core
                .engine()
                .and_then(|engine| Ok(engine.end_group(true)?));
            if let Err(fault) = ended {
                return Err(self.fail(ruby, fault));
            }
            self.core.group_rows = 0;
            self.core.group_bytes = 0;
        }
        self.wait(ruby, Engine::await_groups)?;
        // An IO gets what is left of the row groups together with the
        // footer, in one call if they are few: a file of less than a
        // call's worth is one call. They go first only where they are a
        // call's worth by themselves, so that the footer, which no
        // encoder thread waits to write, comes on top of no more than
        // that. And the footer is given only once it was written whole:
        // a file that fails here has none.
        self.drain_due(ruby)?;
        let pairs = mem::take(&mut self.core.pairs);
        if let Err(fault) = self.core.seal(ruby, pairs) {
            return Err(self.fail(ruby, fault));
        }
        self.drain(ruby, true)?;
        let late = match self.core.publish() {
            Ok(late) => late,
            Err(fault) => return Err(self.fail(ruby, fault)),
        };
        let Some(summary) = self.core.sealed.take() else {
            return Err(self.fail(ruby, ScanError::Format(NO_ENGINE.to_owned()).into()));
        };
        self.core.discard(ruby, End::Closed(summary));
        self.writer.state.store(CLOSED, Ordering::Release);
        match late {
            None => Ok(()),
            // The file is in place, and what failed is said.
            Some(error) => Err(to_rb(ruby, error)),
        }
    }

    /// Fails the writer with `error`, which is not the writer's own: what
    /// a `write` of its IO raised, or what left it. The error goes on to
    /// the caller as it is, and every later call says what it was.
    fn broke(&mut self, ruby: &Ruby, error: Error) -> Error {
        let text = match error.error_type() {
            // SAFETY: the name is copied before any other call into Ruby.
            ErrorType::Error(class, message) => {
                format!("{}: {message}", unsafe { class.name() })
            }
            ErrorType::Exception(exception) => ffi::raised_text(ruby, exception.as_raw()),
            ErrorType::Jump(_) => "a write to its IO was left before it returned".to_owned(),
        };
        self.core.discard(ruby, End::Failed(text));
        self.writer.state.store(FAILED, Ordering::Release);
        error
    }

    /// The exception for `fault`. A failure of the sink or the encoder is
    /// raised once, as what it is, and leaves the writer failed: the
    /// staged file is removed, and every later call says what happened.
    fn fail(&mut self, ruby: &Ruby, fault: Fault) -> Error {
        let failure = match fault {
            Fault::Forked(pid) => {
                return Error::new(
                    ruby.get_inner(&ERROR),
                    format!(
                        "this writer was opened in process {pid}, and a process forked from it \
                         cannot write its file; open a writer in this process"
                    ),
                );
            }
            Fault::Failed(failure) => failure,
        };
        let failure = match &self.core.path {
            Some(path) => failure.with_path(path),
            None => failure,
        };
        let (error, what) = match failure {
            // The exception of a system error is made by a call into
            // Ruby, here and now, and a call may return twice: what the
            // failure holds is handed over, and nothing else is in hand
            // yet. And this frame asks whether it is still the one under
            // way before it does to the writer what follows.
            ScanError::Os { errno, path } => {
                let before = self.core.returns;
                let error = ffi::syserr(ruby, errno, path);
                if let Err(stale) = self.returned(ruby, before) {
                    return stale;
                }
                let what = std::io::Error::from_raw_os_error(errno).to_string();
                (error, what)
            }
            // Every other is a class and a message until it is raised.
            failure => {
                let what = match &failure {
                    ScanError::Format(message)
                    | ScanError::Unsupported(message)
                    | ScanError::Io(message) => message.clone(),
                    ScanError::Os { .. } | ScanError::Closed | ScanError::Forked { .. } => {
                        String::new()
                    }
                };
                (to_rb(ruby, failure), what)
            }
        };
        // SAFETY: the names are copied before any other call into Ruby.
        let class = match error.error_type() {
            ErrorType::Error(class, _) => unsafe { class.name() }.into_owned(),
            ErrorType::Exception(exception) => unsafe { exception.classname() }.into_owned(),
            ErrorType::Jump(_) => String::new(),
        };
        self.core
            .discard(ruby, End::Failed(format!("{class}: {what}")));
        self.writer.state.store(FAILED, Ordering::Release);
        error
    }
}

/// The exception for a `write` of `io` that returned `count` for the
/// `length` bytes it was given, which is no number of them.
fn miscounted(ruby: &Ruby, io: VALUE, count: VALUE, length: usize) -> Error {
    let class = ffi::describe(ruby, io).class;
    let returned = ffi::describe(ruby, count);
    let what = match (ffi::fixnum_value(count), &returned.number) {
        (Some(0), _) => format!("0 for {length} bytes: it wrote nothing"),
        (Some(_), Some(number)) => {
            format!("{number} for {length} bytes, which is not a number of them")
        }
        (_, Some(number)) => format!("{} {number}", returned.class),
        _ => returned.class,
    };
    Error::new(
        ruby.get_inner(&ERROR),
        format!("{class}#write returned {what}; it is to return how many bytes it has written"),
    )
}

/// Why a writer was not opened: an error that is a class and a message,
/// or a failure that the exception is yet to be made of. Ruby makes the
/// exception of a system error by a call, and a call may return twice,
/// so it is made by the method that was called, once the frames that
/// were opening the file have returned and have nothing left to free;
/// see `Call`.
enum Unopened {
    Raised(Error),
    Failed(ScanError),
}

impl From<Error> for Unopened {
    fn from(error: Error) -> Self {
        Self::Raised(error)
    }
}

impl Unopened {
    /// The exception, for the method that was called to raise. To be
    /// called with nothing else in hand.
    fn raise(self, ruby: &Ruby) -> Error {
        match self {
            Self::Raised(error) => ffi::raisable(ruby, error),
            Self::Failed(failure) => ffi::raisable(ruby, to_rb(ruby, failure)),
        }
    }
}

/// What a File is refused as a destination with.
fn refused(ruby: &Ruby, refused: Refused) -> Unopened {
    Unopened::Raised(match refused {
        Refused::ReadOnly => Error::new(ruby.exception_io_error(), "not opened for writing"),
        Refused::Holds(bytes) => Error::new(
            ruby.exception_arg_error(),
            format!(
                "the File is not empty: it holds {bytes} bytes; a Parquet file is the whole \
                 file: truncate it, or pass a path"
            ),
        ),
        Refused::At(offset) => Error::new(
            ruby.exception_arg_error(),
            format!(
                "the File is not empty: it is at offset {offset}; a Parquet file is the whole \
                 file: rewind and truncate it, or pass a path"
            ),
        ),
        Refused::Os(error) => return Unopened::Failed(error.into()),
    })
}

/// What the `dictionary:` option says of the `width` columns, as
/// `lib/parket/writer.rb` hands it over: `nil` for `:auto`, `true` or
/// `false` for all of them, or an Array with one of the three for each
/// column, in the order of the schema. It is read as what it is: no
/// method of anything is called, and nothing is converted.
fn dictionary_of(ruby: &Ruby, given: VALUE, width: usize) -> Result<Dictionary, Error> {
    let one = |value: VALUE| match value {
        ffi::NIL => Some(None),
        ffi::TRUE => Some(Some(true)),
        ffi::FALSE => Some(Some(false)),
        _ => None,
    };
    let each = || -> Option<Dictionary> {
        // SAFETY: an argument of the method that is running, and what is
        // read from it are immediates.
        let slots = unsafe {
            if !ffi::is_array(given) {
                return None;
            }
            Slots::of(given)
        };
        if slots.len() != width {
            return None;
        }
        let mut columns = Vec::with_capacity(width);
        for index in 0..width {
            // SAFETY: as above; nothing is called between two slots.
            columns.push(one(unsafe { slots.get(index) }?)?);
        }
        Some(Dictionary::Each(columns))
    };
    one(given)
        .map(Dictionary::All)
        .or_else(each)
        // Not reached from `Parket.write`, which has checked the option.
        .ok_or_else(|| {
            Error::new(
                ruby.exception_type_error(),
                format!(
                    "dictionary is nil, true, false or an Array of one of them for each of the \
                     {width} columns"
                ),
            )
        })
}

impl Writer {
    /// `Parket::Writer._open_path`: starts a file at `path`. Everything
    /// that can be wrong with the arguments is found before anything is
    /// created.
    #[allow(clippy::too_many_arguments)]
    fn open_path(
        ruby: &Ruby,
        path: RString,
        fsync: bool,
        schema: RArray,
        compression: String,
        level: Option<Value>,
        row_group_rows: usize,
        row_group_bytes: usize,
        statistics: bool,
        dictionary: Value,
        delta: bool,
        threads: usize,
    ) -> Result<Obj<Self>, Error> {
        let path = SourcePath {
            // SAFETY: the bytes are copied out before any other Ruby call
            // could move or free the string.
            bytes: unsafe { path.as_slice() }.to_vec(),
            encoding: ffi::encoding_index(path),
        };
        if path.bytes.contains(&0) {
            // The OS would silently create the part before the null byte.
            return Err(Error::new(
                ruby.exception_arg_error(),
                "path contains a null byte",
            ));
        }
        Self::open(
            ruby,
            Destination::Path(path),
            fsync,
            schema,
            compression,
            level,
            (row_group_rows, row_group_bytes),
            (statistics, dictionary, delta),
            threads,
        )
        .map_err(|unopened| unopened.raise(ruby))
    }

    /// `Parket::Writer._open_file`: starts a file in the File that the
    /// descriptor `fd` is open on, which `lib/parket/writer.rb` has
    /// flushed. It is written through a descriptor of the writer's own.
    #[allow(clippy::too_many_arguments)]
    fn open_file(
        ruby: &Ruby,
        fd: RawFd,
        fsync: bool,
        schema: RArray,
        compression: String,
        level: Option<Value>,
        row_group_rows: usize,
        row_group_bytes: usize,
        statistics: bool,
        dictionary: Value,
        delta: bool,
        threads: usize,
    ) -> Result<Obj<Self>, Error> {
        Self::open(
            ruby,
            Destination::File(fd),
            fsync,
            schema,
            compression,
            level,
            (row_group_rows, row_group_bytes),
            (statistics, dictionary, delta),
            threads,
        )
        .map_err(|unopened| unopened.raise(ruby))
    }

    /// `Parket::Writer._open_io`: starts a file that is written to `io`
    /// by its `write`, which `consumes` what it is given or may keep it;
    /// see `Writer::consumes`.
    #[allow(clippy::too_many_arguments)]
    fn open_io(
        ruby: &Ruby,
        io: Value,
        consumes: bool,
        schema: RArray,
        compression: String,
        level: Option<Value>,
        row_group_rows: usize,
        row_group_bytes: usize,
        statistics: bool,
        dictionary: Value,
        delta: bool,
        threads: usize,
    ) -> Result<Obj<Self>, Error> {
        let writer = Self::open(
            ruby,
            Destination::Io(io.as_raw(), consumes),
            false,
            schema,
            compression,
            level,
            (row_group_rows, row_group_bytes),
            (statistics, dictionary, delta),
            threads,
        )
        .map_err(|unopened| unopened.raise(ruby));
        // Until the writer holds it, this frame does.
        ffi::keep_alive(&io.as_raw());
        writer
    }

    /// Starts a file at `destination`: what the three above have in
    /// common. `rows` are the rows and the raw bytes of a row group, and
    /// `encoding` whether statistics are written, which columns are
    /// written with a dictionary (see `dictionary_of`), and whether
    /// integers are written as their differences.
    #[allow(clippy::too_many_arguments)]
    fn open(
        ruby: &Ruby,
        destination: Destination,
        fsync: bool,
        schema: RArray,
        compression: String,
        level: Option<Value>,
        (row_group_rows, row_group_bytes): (usize, usize),
        (statistics, dictionary, delta): (bool, Value, bool),
        threads: usize,
    ) -> Result<Obj<Self>, Unopened> {
        check_stack(ruby, STACK_HEADROOM)?;
        let specs = schema::columns(ruby, schema)?;
        let dictionary = dictionary_of(ruby, dictionary.as_raw(), specs.len())?;
        // An Integer, as `lib/parket/writer.rb` has checked: read as one,
        // however large, and never converted.
        let level = level.map(|level| ffi::describe(ruby, level.as_raw()));
        let level = level.as_ref().map(|level| {
            let digits = level.number.as_deref().unwrap_or("an Integer that long");
            Level {
                value: digits.parse().ok(),
                digits,
            }
        });
        let options = Options::new(&compression, level, statistics, dictionary, delta)
            .map_err(|message| Error::new(ruby.exception_arg_error(), message))?;
        let plan = guard(|| schema::plan(&specs)).map_err(Unopened::Failed)?;
        let mut limits = Limits::current(row_group_rows, row_group_bytes);
        // Every column gets its builder and its reader. The one kind of
        // column that has a place in a schema and that no value could
        // be appended to is refused here: a null of it would still take
        // the bytes of a value.
        let mut columns = Vec::with_capacity(specs.len());
        for spec in &specs {
            if matches!(spec.kind, Kind::FixedBinary(width) if width as usize > cell::MOST_VALUE_BYTES)
            {
                return Err(Unopened::Raised(Error::new(
                    ruby.get_inner(&UNSUPPORTED_ERROR),
                    format!(
                        "column {:?}: {:?}: parket cannot write values of more than {} bytes",
                        spec.name,
                        spec.type_text(),
                        cell::MOST_VALUE_BYTES
                    ),
                )));
            }
            columns.push(Column {
                spec: spec.clone(),
                reader: Reader::of(spec.kind, limits.decimal_route),
                packed: Element::of(spec.kind),
                builder: ColumnBuilder::new(spec.kind.storage(), spec.nullable),
            });
        }
        // A value that is read by calling Ruby may raise, or run code
        // that does: the rows of such a file are converted in a protect.
        limits.protect |= columns.iter().any(|column| column.reader.calls_ruby());
        let sized = columns.iter().any(|column| column.reader.is_sized());
        // Only now is anything created or looked at.
        let (sink, stage, path, io, consumes) = match destination {
            Destination::Path(path) => {
                let (stage, file) = Stage::create(&path.bytes)
                    .map_err(|error| Unopened::Failed(ScanError::from(error).with_path(&path)))?;
                (Sink::stage(file), Some(stage), Some(path), ffi::NIL, false)
            }
            Destination::File(fd) => {
                let file = sink::adopt(fd).map_err(|error| refused(ruby, error))?;
                (Sink::given(file), None, None, ffi::NIL, false)
            }
            Destination::Io(io, consumes) => {
                let (most, due) = engine::spill_bytes();
                (Sink::spill(most, due), None, None, io, consumes)
            }
        };
        let engine = Engine::open(
            sink,
            &plan,
            &specs,
            &options,
            threads,
            limits.row_group_bytes,
        )
        .map_err(Unopened::Failed)?;
        let writer = ruby.obj_wrap(Self {
            keys: specs
                .iter()
                .map(|_| Key {
                    string: Cell::new(ffi::NIL),
                    symbol: Cell::new(ffi::NIL),
                })
                .collect(),
            io: Cell::new(io),
            consumes,
            switch: engine.switch(),
            staged: stage.as_ref().map(|stage| stage.staged().to_path_buf()),
            rows: AtomicU64::new(0),
            state: AtomicU8::new(OPEN),
            epoch: Cell::new(0),
            adrift: AtomicBool::new(false),
            core: ManuallyDrop::new(RefCell::new(Core {
                columns,
                limits,
                pending: 0,
                owed: false,
                spare: 0,
                group_rows: 0,
                group_bytes: 0,
                rows: 0,
                conversions: 0,
                returns: 0,
                found: Vec::new(),
                sized,
                keyed: false,
                symbols: false,
                engine: Some(engine),
                stage,
                path,
                fsync,
                outgoing: Vec::new(),
                draining: false,
                pairs: Vec::new(),
                batch: batch::Scratch::default(),
                sealed: None,
                end: End::Open,
            })),
        });
        if let Err(error) = writer.keep_keys(ruby, &specs) {
            // A writer that cannot be handed out is over, and gives up
            // its file now rather than when the GC gets to it.
            if let Ok(mut core) = writer.core.try_borrow_mut() {
                core.discard(ruby, End::Aborted);
            }
            writer.state.store(ABORTED, Ordering::Release);
            ffi::keep_alive(&writer.as_raw());
            return Err(error.into());
        }
        Ok(writer)
    }

    /// Makes the Ruby objects of the column names, each kept in `keys`
    /// before the next is made. Called on a writer that is wrapped: the
    /// mark hook then already reports what is in the cells.
    fn keep_keys(&self, ruby: &Ruby, columns: &[ColumnSpec]) -> Result<(), Error> {
        for (column, key) in columns.iter().zip(&self.keys) {
            let name = ffi::name_value(ruby, &column.name)?;
            key.string.set(name);
            key.symbol.set(ffi::symbol_value(ruby, name)?);
        }
        Ok(())
    }

    /// The writer for the length of one call that changes it.
    ///
    /// Made where it is called, with what is rare out of line: `<<` goes
    /// through here once for every row, and a `Call` that is returned
    /// from a function of its own is copied on the way.
    #[inline(always)]
    fn enter(&self, ruby: &Ruby) -> Result<Call<'_>, Error> {
        let broken = self.state.load(Ordering::Acquire) == BROKEN;
        let Ok(core) = self.core.try_borrow_mut() else {
            return Err(Self::in_use(ruby, broken));
        };
        let mut call = Call {
            writer: self,
            epoch: self.epoch.get(),
            core: ManuallyDrop::new(core),
        };
        if broken || call.core.draining || call.core.batch.under_way() {
            call.left(ruby, broken);
        }
        Ok(call)
    }

    /// What a call fails with that finds another one under way.
    #[cold]
    #[inline(never)]
    fn in_use(ruby: &Ruby, broken: bool) -> Error {
        if broken {
            return Error::new(
                ruby.get_inner(&CLOSED_ERROR),
                format!("writer failed: {BREACHED}"),
            );
        }
        Error::new(ruby.get_inner(&ERROR), WRITER_IN_USE)
    }

    /// Gives the file up from a frame that has no right to the writer:
    /// one that a continuation brought back after its call was over.
    ///
    /// If no call is under way, nothing was done to the writer: it is as
    /// the calls since have left it, and stays so. But if one is, the
    /// continuation was called from inside it, and it will never go on:
    /// what it holds of the writer, it holds for good, and every later
    /// call would find the writer in use, `abort` included, until the GC
    /// frees it. So the file is ended here by what needs no hold on the
    /// writer, as the free hook would end it: the sink is dead, the
    /// encoder threads are told, the stage is removed. Later calls say
    /// that the writer failed, and `abort` has nothing left to do.
    ///
    /// A call that another thread is in the middle of looks the same
    /// from here, and loses its file the same way. A writer is for one
    /// thread at a time.
    fn breach(&self) {
        if self.core.try_borrow_mut().is_ok() {
            return;
        }
        let ended = self
            .state
            .compare_exchange(OPEN, BROKEN, Ordering::AcqRel, Ordering::Acquire);
        if ended.is_ok() {
            self.switch.off();
            if let Some(staged) = self.staged.as_ref().filter(|_| self.switch.ours()) {
                // Nothing can be done about a file that will not go away.
                let _ = fs::remove_file(staged);
            }
        }
    }

    /// The writer `rb_self` is. The appends take their receiver as the
    /// object it is, so that they can return it, and look for the writer
    /// in it themselves: what magnus does to hand a method a `&Self` is a
    /// protected call into Ruby, which `<<` would make once per row.
    ///
    /// Ruby lets a method of this class be called on an instance of it
    /// only, and an instance is only ever made around a writer. Whether
    /// that is what `rb_self` is is asked all the same, and anything else
    /// raises the TypeError it would raise from magnus.
    #[inline(always)]
    fn of<'a>(ruby: &Ruby, rb_self: &'a Value) -> Result<&'a Self, Error> {
        // SAFETY: the GVL is held, and the receiver of the method that is
        // running is alive for as long as the method runs; the reference
        // does not outlive the borrow of it.
        match unsafe { ffi::wrapped::<Self>(rb_self.as_raw()) } {
            Some(writer) => Ok(writer),
            None => Err(Error::new(
                ruby.exception_type_error(),
                format!(
                    "no implicit conversion of {} into Parket::Writer",
                    ffi::describe(ruby, rb_self.as_raw()).class
                ),
            )),
        }
    }

    /// One append to the writer `rb_self` is, if it is open: `append`,
    /// for the length of which the writer is in use.
    ///
    /// The call is over, and nothing of it left, when this returns: what
    /// it returns is all that the method that was called has in hand
    /// when it makes the exception of an error; see `Call`.
    #[inline(always)]
    fn appended(
        ruby: &Ruby,
        rb_self: &Value,
        append: impl FnOnce(&mut Call<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut call = Self::of(ruby, rb_self)?.enter(ruby)?;
        call.open(ruby)?;
        append(&mut call)
    }

    /// What an append raises for `error`, as the exception itself; see
    /// `ffi::raisable`. Out of line: an append that goes well, which
    /// `<<` is a million times over, has none of this in its way.
    #[cold]
    #[inline(never)]
    fn raised(ruby: &Ruby, error: Error) -> Error {
        ffi::raisable(ruby, error)
    }

    /// `writer << row`: one row, an Array of its values in the order of
    /// the schema or a Hash of them by the names of the columns. Either
    /// the row is appended or the writer is as it was.
    fn push(ruby: &Ruby, rb_self: Value, row: Value) -> Result<Value, Error> {
        match Self::appended(ruby, &rb_self, |call| rows::push(ruby, call, row.as_raw())) {
            Ok(()) => Ok(rb_self),
            Err(error) => Err(Self::raised(ruby, error)),
        }
    }

    /// `writer.append_rows(rows)`: an Array of such rows.
    fn append_rows(ruby: &Ruby, rb_self: Value, rows: Value) -> Result<Value, Error> {
        let appended = check_stack(ruby, STACK_HEADROOM).and_then(|()| {
            Self::appended(ruby, &rb_self, |call| {
                rows::append_rows(ruby, call, rows.as_raw())
            })
        });
        match appended {
            Ok(()) => Ok(rb_self),
            Err(error) => Err(Self::raised(ruby, error)),
        }
    }

    /// `writer.append_batch(columns)`: whole columns of one length.
    fn append_batch(ruby: &Ruby, rb_self: Value, columns: Value) -> Result<Value, Error> {
        let appended = check_stack(ruby, STACK_HEADROOM).and_then(|()| {
            Self::appended(ruby, &rb_self, |call| {
                batch::append_batch(ruby, call, columns.as_raw())
            })
        });
        match appended {
            Ok(()) => Ok(rb_self),
            Err(error) => Err(Self::raised(ruby, error)),
        }
    }

    /// `Writer#_close`: completes the file and returns its rows, its row
    /// groups and its size in bytes. `pairs` are the key-value metadata,
    /// as `lib/parket/writer.rb` has checked them. On a writer that was
    /// closed before, this is what that close returned.
    fn close(
        ruby: &Ruby,
        rb_self: &Self,
        pairs: Vec<(String, String)>,
    ) -> Result<(u64, usize, u64), Error> {
        // The pairs go with the call: this frame has nothing but the
        // error by the time it makes the exception of it.
        rb_self
            .closed(ruby, pairs)
            .map_err(|error| ffi::raisable(ruby, error))
    }

    fn closed(
        &self,
        ruby: &Ruby,
        pairs: Vec<(String, String)>,
    ) -> Result<(u64, usize, u64), Error> {
        let rb_self = self;
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = rb_self.enter(ruby)?;
        if matches!(call.core.end, End::Open) {
            // In the writer before any Ruby code can run: see
            // `Core::pairs`.
            call.core.pairs = pairs;
            call.finish(ruby)?;
        }
        match &call.core.end {
            End::Closed(summary) => Ok((summary.rows, summary.row_groups, summary.bytes)),
            // There is no file to return, and why not is worth saying.
            End::Aborted => Err(Error::new(ruby.get_inner(&CLOSED_ERROR), WRITER_ABORTED)),
            _ => Err(call
                .open(ruby)
                .err()
                .unwrap_or_else(|| Error::new(ruby.get_inner(&CLOSED_ERROR), WRITER_CLOSED))),
        }
    }

    /// `Writer#abort`: gives the file up. Nothing appears at the
    /// destination, and what was there stays. On a writer that is not
    /// open any more this does nothing.
    fn abort(ruby: &Ruby, rb_self: &Self) -> Result<(), Error> {
        rb_self
            .aborted(ruby)
            .map_err(|error| ffi::raisable(ruby, error))
    }

    fn aborted(&self, ruby: &Ruby) -> Result<(), Error> {
        let rb_self = self;
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = match rb_self.enter(ruby) {
            Ok(call) => call,
            // The file was given up already, by `breach`.
            Err(_) if rb_self.state.load(Ordering::Acquire) == BROKEN => return Ok(()),
            Err(error) => return Err(error),
        };
        if matches!(call.core.end, End::Open) {
            call.core().discard(ruby, End::Aborted);
            rb_self.state.store(ABORTED, Ordering::Release);
        }
        Ok(())
    }

    fn num_rows(&self) -> u64 {
        self.rows.load(Ordering::Acquire)
    }

    fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) != OPEN
    }

    /// `Writer#_state`: `:open`, `:closed`, `:failed` or `:aborted`.
    fn state(ruby: &Ruby, rb_self: &Self) -> Symbol {
        ruby.to_symbol(match rb_self.state.load(Ordering::Acquire) {
            OPEN => "open",
            CLOSED => "closed",
            FAILED | BROKEN => "failed",
            _ => "aborted",
        })
    }

    /// `Writer#_row_groups`: the row groups of the file that was written,
    /// as `Reader#_row_groups` returns those of a file it opened, made of
    /// what the footer was written from.
    fn row_groups(ruby: &Ruby, rb_self: &Self) -> Result<Value, Error> {
        rb_self
            .groups(ruby)
            .map_err(|error| ffi::raisable(ruby, error))
    }

    fn groups(&self, ruby: &Ruby) -> Result<Value, Error> {
        let rb_self = self;
        check_stack(ruby, STACK_HEADROOM)?;
        let Ok(core) = rb_self.core.try_borrow() else {
            return Err(Error::new(ruby.get_inner(&ERROR), WRITER_IN_USE));
        };
        let End::Closed(summary) = &core.end else {
            return Err(Error::new(
                ruby.get_inner(&CLOSED_ERROR),
                "the row groups of a file are known once its writer is closed",
            ));
        };
        // The Arrow fields a reader of the file would have for its
        // columns, by which it reads the statistics: derived from the
        // Parquet schema as a reader derives them, not taken from the
        // fields the columns were encoded with.
        let schema = guard(|| {
            let parquet = summary.metadata.file_metadata().schema_descr();
            Ok(parquet_to_arrow_schema(parquet, None)?)
        })
        .map_err(|error| to_rb(ruby, error))?;
        let node = guard(|| Ok(meta::row_groups_of(&summary.metadata, schema.fields())))
            .map_err(|error| to_rb(ruby, error))?;
        ffi::to_value(ruby, &node)
    }
}
