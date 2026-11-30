//! `Parket::Writer`, the object behind `Parket.write`: its TypedData and
//! methods, its state (open, closed with the summary of the file, failed
//! with the text of the failure, aborted), the check that the process is
//! still the one that opened it, and the free hook.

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
    mem::ManuallyDrop,
    sync::atomic::{AtomicU64, AtomicU8, Ordering},
};

use magnus::{
    error::ErrorType, function, gc::Marker, method, prelude::*, rb_sys::AsRawValue,
    typed_data::Obj, DataTypeFunctions, Error, RArray, RModule, RString, Ruby, Symbol, TypedData,
    Value,
};
use parquet::{arrow::parquet_to_arrow_schema, file::metadata::ParquetMetaData};

use crate::{
    error::{
        check_stack, guard, to_rb, ScanError, CLOSED_ERROR, ERROR, STACK_HEADROOM,
        UNSUPPORTED_ERROR, WRITER_ABORTED, WRITER_CLOSED, WRITER_IN_USE,
    },
    ffi::{self, VALUE},
    meta,
    source::SourcePath,
};

use self::{
    batch::Element,
    cell::{Bad, Reader, What},
    column::ColumnBuilder,
    engine::{Engine, Halt, Limits},
    props::{Level, Options},
    schema::ColumnSpec,
    sink::{Sink, Stage},
};

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    engine::init(ruby, module)?;
    // How a BigDecimal is read goes by the bigdecimal that is loaded,
    // until a test or a benchmark says otherwise.
    engine::set_decimal_route(cell::init(ruby)?);
    let class = module.define_class("Writer", ruby.class_object())?;
    // Writers come from `Parket.write` only. Without this, `Writer.new`
    // and `dup` would produce an object with no Rust state behind it.
    class.undef_default_alloc_func();

    class.define_singleton_method("_open_path", function!(Writer::open_path, 10))?;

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
    /// calls into Ruby they have returned from. By these a frame that a
    /// continuation brought back knows that it is one: they are here,
    /// and not on the stack that came back with it. See `Core::convert`
    /// and `cell::Calling::after`.
    conversions: u64,
    returns: u64,
    /// One count for every row of a chunk, for the rows that are Hashes:
    /// see `cell::Hashes`. As many as the largest chunk so far had rows.
    found: Vec<u32>,
    /// Whether a row of the append under way was a Hash: its rows are
    /// then converted inside a protect, whatever the columns are.
    keyed: bool,
    /// Whether the last row that was a Hash had its columns under their
    /// Symbols: the next is asked for them first.
    symbols: bool,
    /// `None` once the writer is closed, failed or aborted.
    engine: Option<Engine>,
    /// The file under its temporary name; `None` once it was renamed or
    /// removed.
    stage: Option<Stage>,
    /// The destination, for the message of a system error.
    path: SourcePath,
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

    fn heap_bytes(&self) -> usize {
        self.columns
            .iter()
            .map(|column| column.builder.heap_bytes())
            .sum::<usize>()
            + self.found.capacity() * size_of::<u32>()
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

    /// Completes the file whose row groups are all in it: the footer with
    /// `pairs` as its key-value metadata, and the rename to the
    /// destination. On the thread that closes, with the GVL held, and
    /// with nothing in between that Ruby could interrupt.
    fn complete(&mut self, pairs: Vec<(String, String)>) -> Result<Summary, Fault> {
        let rows = self.rows;
        let (metadata, bytes) = self.engine()?.finish(pairs)?;
        if let (Some(stage), Some(engine)) = (self.stage.as_mut(), self.engine.as_ref()) {
            let Some(file) = engine.file() else {
                return Err(ScanError::Format(NO_ENGINE.to_owned()).into());
            };
            stage.publish(file).map_err(ScanError::from)?;
        }
        Ok(Summary {
            rows,
            row_groups: metadata.num_row_groups(),
            bytes,
            metadata,
        })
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
#[derive(TypedData)]
#[magnus(class = "Parket::Writer", mark, size, free_immediately)]
pub(crate) struct Writer {
    /// The names of the columns as Ruby objects.
    ///
    /// These are the only VALUEs the writer keeps in Rust heap memory.
    /// The mark hook reports them to the GC, which keeps them alive and
    /// in place. They are outside `core`, so the hook never has to ask
    /// for a borrow, and in cells, so they can be set once the writer is
    /// wrapped: each is made after that, and put here before the next
    /// Ruby call.
    keys: Box<[Key]>,
    /// The rows accepted so far, for `num_rows`, and where the writer
    /// stands, for `closed?`: both answer from any thread at any time,
    /// also while another call has `core`.
    rows: AtomicU64,
    state: AtomicU8,
    /// Counts the calls that have ended; see `Call`.
    epoch: Cell<u64>,
    core: RefCell<Core>,
}

impl DataTypeFunctions for Writer {
    fn mark(&self, marker: &Marker) {
        for key in &self.keys {
            ffi::mark(marker, key.string.get());
            ffi::mark(marker, key.symbol.get());
        }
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
/// when it began, and one that finds another number is stale.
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

/// What a call fails with that a continuation re-entered.
const REENTERED: &str = "writer re-entered through a continuation after its call had returned";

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

    /// Makes the rows accepted so far what `num_rows` answers.
    fn publish(&self) {
        self.writer.rows.store(self.core.rows, Ordering::Release);
    }

    /// The exception for a value that was refused in the chunk whose
    /// first row is row `first` of the file.
    fn refused(&self, ruby: &Ruby, bad: &Bad, first: u64) -> Error {
        if matches!(bad.what, What::Keys | What::Identity) {
            return rows::keys_error(ruby, self, bad, first);
        }
        let columns = &self.core.columns;
        let column = columns
            .get(bad.column)
            .map(|column| (&column.spec, column.reader));
        let name = column
            .and_then(|_| self.writer.keys.get(bad.column))
            .map_or(ffi::NIL, |key| key.string.get());
        bad.error(ruby, first, columns.len(), column, name)
    }

    /// Fails if this call is one that a continuation brought back; see
    /// `Call`. Asked wherever Ruby code may have run.
    fn current(&self, ruby: &Ruby) -> Result<(), Error> {
        if self.writer.epoch.get() != self.epoch {
            return Err(Error::new(ruby.exception_runtime_error(), REENTERED));
        }
        Ok(())
    }

    /// What a frame of this call fails with that a continuation brought
    /// back into a conversion that is over; see `Core::convert`.
    ///
    /// If the call itself is over, nothing of the writer is this frame's
    /// to touch. If it is still the call under way, the continuation was
    /// called from a later conversion of it, which was thereby left
    /// where it stood, with some of its columns converted and some not:
    /// those rows are taken out again, as its protect would have done.
    fn resumed(&mut self, ruby: &Ruby) -> Error {
        if self.writer.epoch.get() == self.epoch {
            let held = self.core.pending;
            for column in &mut self.core.columns {
                column.builder.truncate(held);
            }
        }
        Error::new(ruby.exception_runtime_error(), cell::REENTERED)
    }

    /// What a wait of this call ended in. A failure of the encoder or
    /// the sink fails the writer; an interrupt leaves it as it was.
    fn waited(
        &mut self,
        ruby: &Ruby,
        outcome: Result<Result<(), Halt>, Fault>,
    ) -> Result<(), Error> {
        match outcome {
            Ok(Ok(())) => self.current(ruby),
            Ok(Err(Halt::Raised(error))) => Err(error),
            Ok(Err(Halt::Failed(error))) => Err(self.fail(ruby, error.into())),
            Err(fault) => Err(self.fail(ruby, fault)),
        }
    }

    /// Hands the converted rows off, and then lets Ruby act on what it
    /// has for this thread: a signal, a `Timeout`, a `Thread#kill`, or
    /// another thread's turn.
    ///
    /// The hand-off waits first, for the encoder threads to have room for
    /// it, and that wait and the look after it are the places in an
    /// append where Ruby code may run. Both are outside every conversion.
    /// An interrupt that ends the wait leaves the rows where they are,
    /// accepted and not handed off, and the hand-off owed: the writer is
    /// as good as before, and the next call makes the hand-off first. The
    /// rows that were handed off are in the file whatever happens next.
    fn hand_off(&mut self, ruby: &Ruby) -> Result<(), Error> {
        self.core.owed = true;
        let room = self.core.engine().map(|engine| engine.make_room(ruby));
        self.waited(ruby, room)?;
        if let Err(fault) = self.core.hand_off(false) {
            return Err(self.fail(ruby, fault));
        }
        ruby.thread_check_ints()?;
        self.current(ruby)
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
    /// gives the file its name.
    ///
    /// The two waits are where an interrupt lands, and it lands before
    /// the footer: the writer is then still open, with nothing at the
    /// destination, and whoever rescues the interrupt may close again or
    /// abort. From the footer on nothing waits and nothing looks.
    fn finish(&mut self, ruby: &Ruby, pairs: Vec<(String, String)>) -> Result<(), Error> {
        if self.core.pending > 0 {
            let room = self.core.engine().map(|engine| engine.make_room(ruby));
            self.waited(ruby, room)?;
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
        let drained = self.core.engine().map(|engine| engine.drain(ruby));
        self.waited(ruby, drained)?;
        match self.core.complete(pairs) {
            Ok(summary) => {
                self.core.discard(ruby, End::Closed(summary));
                Ok(())
            }
            Err(fault) => Err(self.fail(ruby, fault)),
        }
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
        let what = match &failure {
            ScanError::Os { errno, .. } => std::io::Error::from_raw_os_error(*errno).to_string(),
            ScanError::Format(message) | ScanError::Unsupported(message) => message.clone(),
            ScanError::Io(message) => message.clone(),
            ScanError::Closed | ScanError::Forked { .. } => String::new(),
        };
        let error = to_rb(ruby, failure.with_path(&self.core.path));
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

impl Writer {
    /// `Parket::Writer._open_path`: starts a file at `path`. Everything
    /// that can be wrong with the arguments is found before anything is
    /// created.
    #[allow(clippy::too_many_arguments)]
    fn open_path(
        ruby: &Ruby,
        path: RString,
        schema: RArray,
        compression: String,
        level: Option<Value>,
        row_group_rows: usize,
        row_group_bytes: usize,
        statistics: bool,
        dictionary: Option<bool>,
        delta: bool,
        threads: usize,
    ) -> Result<Obj<Self>, Error> {
        check_stack(ruby, STACK_HEADROOM)?;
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
        let specs = schema::columns(ruby, schema)?;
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
        let plan = guard(|| schema::plan(&specs)).map_err(|error| to_rb(ruby, error))?;
        let mut limits = Limits::current(row_group_rows, row_group_bytes);
        // Every column gets its builder, and then its reader. A column
        // without one is of a type that has a place in a file, and that
        // this writer has no way to take values for.
        let mut columns = Vec::with_capacity(specs.len());
        for spec in &specs {
            let builder = ColumnBuilder::new(spec.kind.storage(), spec.nullable);
            let packed = Element::of(spec.kind);
            let reader = match Reader::of(spec.kind, limits.decimal_route) {
                Some(reader) => reader,
                None if limits.buffers_only && packed.is_some() => Reader::Unread,
                None => {
                    return Err(Error::new(
                        ruby.get_inner(&UNSUPPORTED_ERROR),
                        format!(
                            "column {:?}: {:?}: parket cannot write {} columns",
                            spec.name,
                            spec.type_text(),
                            spec.kind.to_string().split('(').next().unwrap_or_default(),
                        ),
                    ));
                }
            };
            columns.push(Column {
                spec: spec.clone(),
                reader,
                packed,
                builder,
            });
        }
        // A value that is read by calling Ruby may raise, or run code
        // that does: the rows of such a file are converted in a protect.
        limits.protect |= columns.iter().any(|column| column.reader.calls_ruby());
        let (stage, file) = Stage::create(&path.bytes)
            .map_err(|error| to_rb(ruby, ScanError::from(error).with_path(&path)))?;
        let engine = Engine::open(Sink::new(file), &plan, &specs, &options, threads)
            .map_err(|error| to_rb(ruby, error))?;
        let writer = ruby.obj_wrap(Self {
            keys: specs
                .iter()
                .map(|_| Key {
                    string: Cell::new(ffi::NIL),
                    symbol: Cell::new(ffi::NIL),
                })
                .collect(),
            rows: AtomicU64::new(0),
            state: AtomicU8::new(OPEN),
            epoch: Cell::new(0),
            core: RefCell::new(Core {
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
                keyed: false,
                symbols: false,
                engine: Some(engine),
                stage: Some(stage),
                path,
                end: End::Open,
            }),
        });
        if let Err(error) = writer.keep_keys(ruby, &specs) {
            // A writer that cannot be handed out is over, and gives up
            // its file now rather than when the GC gets to it.
            if let Ok(mut core) = writer.core.try_borrow_mut() {
                core.discard(ruby, End::Aborted);
            }
            writer.state.store(ABORTED, Ordering::Release);
            ffi::keep_alive(&writer.as_raw());
            return Err(error);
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
    fn enter(&self, ruby: &Ruby) -> Result<Call<'_>, Error> {
        match self.core.try_borrow_mut() {
            Ok(core) => Ok(Call {
                writer: self,
                epoch: self.epoch.get(),
                core: ManuallyDrop::new(core),
            }),
            Err(_) => Err(Error::new(ruby.get_inner(&ERROR), WRITER_IN_USE)),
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

    /// `writer << row`: one row, an Array of its values in the order of
    /// the schema or a Hash of them by the names of the columns. Either
    /// the row is appended or the writer is as it was.
    fn push(ruby: &Ruby, rb_self: Value, row: Value) -> Result<Value, Error> {
        let mut call = Self::of(ruby, &rb_self)?.enter(ruby)?;
        call.open(ruby)?;
        rows::push(ruby, &mut call, row.as_raw())?;
        Ok(rb_self)
    }

    /// `writer.append_rows(rows)`: an Array of such rows.
    fn append_rows(ruby: &Ruby, rb_self: Value, rows: Value) -> Result<Value, Error> {
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = Self::of(ruby, &rb_self)?.enter(ruby)?;
        call.open(ruby)?;
        rows::append_rows(ruby, &mut call, rows.as_raw())?;
        Ok(rb_self)
    }

    /// `writer.append_batch(columns)`: whole columns of one length.
    fn append_batch(ruby: &Ruby, rb_self: Value, columns: Value) -> Result<Value, Error> {
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = Self::of(ruby, &rb_self)?.enter(ruby)?;
        call.open(ruby)?;
        batch::append_batch(ruby, &mut call, columns.as_raw())?;
        Ok(rb_self)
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
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = rb_self.enter(ruby)?;
        if matches!(call.core.end, End::Open) {
            call.finish(ruby, pairs)?;
            rb_self.state.store(CLOSED, Ordering::Release);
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
        check_stack(ruby, STACK_HEADROOM)?;
        let mut call = rb_self.enter(ruby)?;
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
            FAILED => "failed",
            _ => "aborted",
        })
    }

    /// `Writer#_row_groups`: the row groups of the file that was written,
    /// as `Reader#_row_groups` returns those of a file it opened, made of
    /// what the footer was written from.
    fn row_groups(ruby: &Ruby, rb_self: &Self) -> Result<Value, Error> {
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
