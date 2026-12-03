//! `Parket::Cursor`: the private object that owns all state of one scan, so
//! that an abandoned `Enumerator#next` is reclaimed by the GC.
//!
//! A scan suspended inside `Enumerator#next` lives on a fiber, and a fiber
//! that is dropped is never unwound: no destructor of its frames runs. The
//! frames of a scan therefore own nothing. The decoder, the current batch
//! and the converters all sit in the Cursor, which the frames only borrow,
//! and which the GC frees like any other object.
//!
//! # What a frame of a scan may do around a call into Ruby
//!
//! A continuation (`callcc`) is the other way a frame is not what it
//! seems: it copies the machine stack, and puts the frames of a scan back
//! whenever it is called, as they were, in the middle of work that is
//! long done. And it can be captured wherever Ruby runs code, which is
//! more than the block of the scan: Ruby looks at the interrupts of the
//! thread whenever a call it makes returns, and a handler of a signal
//! runs there. So each of these may return twice: the block, `Date.jd`
//! and `Kernel#BigDecimal`, the `hash` of a key of a map, the making of
//! an exception, a look at the interrupts, and the look that follows a
//! wait without the GVL. (That wait itself has none before it or in it:
//! see `gvl::without_gvl`.) The rule is the writer's, where it was first
//! put into words (`Call` in `write/mod.rs`), and every frame between a
//! native method of the reader and such a call keeps both halves of it:
//!
//! - It owns nothing that has a destructor while the call is made: what
//!   it would have freed or given back the first time it returns, it
//!   would again the second. What has to outlive the call is the
//!   cursor's. A borrow of a `RefCell` of the cursor counts: it is taken
//!   after the call and given back before the next. The one that cannot
//!   be, the borrow of the batch around the block, is forgotten instead
//!   of given back by a frame that finds itself stale (`Cursor::run`).
//!   And no frame of the reader makes an exception at all: a failure
//!   travels as plain data until the method has returned
//!   (`error::Fail`).
//! - When the call returns, the frame asks whether the scan is still
//!   where it left it, before it reads or writes anything of the cursor:
//!   by the cursor's `epoch`, which a continuation cannot put back
//!   (`Cursor::look` for a look at the interrupts, `Cx::stale` and
//!   `Cx::returned` for the block and the methods of a conversion). A
//!   frame that finds the scan elsewhere raises `REENTERED`. One that
//!   comes back while the scan is still where it was goes on, as Ruby
//!   says a continuation does: nothing it points to has been freed.

use std::{
    cell::{Cell, OnceCell, RefCell},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
    },
    time::Instant,
};

use arrow_array::RecordBatch;
use magnus::{
    gc::Marker,
    prelude::*,
    rb_sys::{protect, AsRawValue, FromRawValue},
    typed_data::Obj,
    value::Opaque,
    DataTypeFunctions, Error, RModule, Ruby, TypedData, Value,
};

use crate::{
    buffer::{Fault, Packer},
    convert::{Converter, Cx, Kept, REENTERED},
    emit::{self, Layout, Regroup, CHUNK},
    error::{guard, Fail, ScanError},
    ffi::{self, Node, VALUE},
    gvl::{self, Blocking},
    pipeline::{self, BatchSource, Interrupter, Poll},
    plan::ScanPlan,
    reader::Opened,
};

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    let class = module.define_class("Cursor", ruby.class_object())?;
    // A cursor only ever comes from a scan; `Cursor.new` would be an object
    // with no Rust state behind it.
    class.undef_default_alloc_func();
    // The wrapper finds its class by name on first use. Doing that now
    // keeps the lookup from depending on what Ruby code does to the
    // constant later.
    let _ = <Cursor as TypedData>::class(ruby);
    // No cursor is ever handed to Ruby code, and nothing there should
    // reach for the class either.
    module.funcall::<_, _, Value>("private_constant", ("Cursor",))?;
    Ok(())
}

/// The Ruby objects a scan holds on to for its whole life: the keys of
/// its row Hashes and of the Hashes its struct cells become, and the
/// Arrays in which the columns read through their dictionaries keep the
/// String of each dictionary value.
///
/// These are the only VALUEs the extension keeps in Rust heap memory. The
/// cursor's mark hook reports them to the GC, which both keeps them alive
/// and keeps compaction from moving them, so the copies the converters
/// hold stay valid.
#[derive(Default)]
struct Pins(RefCell<Vec<Opaque<Value>>>);

impl Pins {
    /// Pins `value`. It must be called on a cursor that is already wrapped,
    /// and before the next Ruby call after `value` was created: until then
    /// only the machine stack keeps the object alive and in place.
    fn push(&self, value: VALUE) {
        // SAFETY: `value` was just returned by the Ruby API.
        let value = Opaque::from(unsafe { Value::from_raw(value) });
        // No Ruby call, and so no GC, can happen while the list is
        // borrowed here: the mark hook always finds it free.
        self.0.borrow_mut().push(value);
    }

    fn mark(&self, marker: &Marker) {
        if let Ok(values) = self.0.try_borrow() {
            marker.mark_slice(&values);
        }
    }
}

/// What a scan yields: one converter per output column, and the Hash keys
/// if the output is keyed by column name.
struct Shape {
    /// A converter of structs holds the keys of their Hashes, and one of
    /// dictionary keys the Array of its Strings: copies of VALUEs that
    /// `Cursor::pins` pins.
    convs: Vec<Converter>,
    /// Copies of VALUEs that `Cursor::pins` pins.
    keys: Option<Vec<VALUE>>,
}

/// Not `wb_protected` and without a `compact` hook: the pins are marked on
/// every GC and never move.
#[derive(TypedData)]
#[magnus(class = "Parket::Cursor", mark, free_immediately)]
pub(crate) struct Cursor {
    /// The file this scan reads, and what says that its reader was
    /// closed. `finish` gives it up: a scan that is over must not hold a
    /// descriptor, or a whole file in memory, until the GC gets to the
    /// cursor, which nothing tells the GC to hurry for. A scan that is
    /// never over, an Enumerator that was dropped half-read, holds no
    /// descriptor through this once its reader is closed
    /// (`Reader::close`), and holds the rest for the GC.
    opened: RefCell<Option<Arc<Opened>>>,
    plan: Arc<ScanPlan>,
    pins: Pins,
    /// Set once, right after the cursor is wrapped; see `Cursor::open`.
    shape: OnceCell<Shape>,
    source: RefCell<Option<BatchSource>>,
    /// The batch being emitted. It lives here, not in a frame, so that the
    /// block leaving by longjmp or never returning cannot leak it.
    batch: RefCell<Option<RecordBatch>>,
    /// Counts up whenever `batch` is replaced or dropped. The frames that
    /// emit a batch remember the count they started under; see `Cx::stale`.
    epoch: Cell<u64>,
    /// The whole state of a `to_buffer` read, which builds no Ruby object
    /// before its last step and so uses none of the fields above but
    /// `plan`. `None` for a scan.
    drain: Option<Drain>,
}

impl DataTypeFunctions for Cursor {
    fn mark(&self, marker: &Marker) {
        self.pins.mark(marker);
    }
}

/// The converter of every selected column, in output order. Fails for the
/// first column whose type has none.
///
/// These converters only say whether the selection can be read. They are
/// built without a Ruby call and are not for use: a struct in them has no
/// keys. A scan builds its own; see `Cursor::shape`.
pub(crate) fn converters(plan: &ScanPlan) -> Result<Vec<Converter>, ScanError> {
    converters_keeping(plan, &mut |_| ffi::NIL)
}

/// As `converters`, with `keep` supplying the Ruby objects the converters
/// need; see `Converter::build`.
fn converters_keeping(
    plan: &ScanPlan,
    keep: &mut dyn FnMut(Kept<'_>) -> VALUE,
) -> Result<Vec<Converter>, ScanError> {
    plan.columns()
        .map(|(field, leaves)| Converter::build(field, leaves, &mut *keep))
        .collect()
}

/// What a scan does with each decoded batch.
#[derive(Clone, Copy)]
enum Unit {
    /// Yields the batch to the block.
    Batch,
    /// Yields the rows of the batch to the block, one by one.
    Row,
    /// Appends the cells of the only selected column to this Array. The
    /// caller keeps the Array on its stack for as long as the scan runs.
    Column(VALUE),
}

/// The most elements a column's Array is given room for up front. The row
/// count comes from metadata that no page has confirmed yet: a corrupt
/// file may declare any number of rows, and reserving them all would fail
/// with NoMemoryError before the decoder gets to report the real fault.
/// An Array that outgrows the reservation doubles, which costs a fraction
/// of a nanosecond per element.
const MAX_RESERVED: usize = 1 << 22;

const WRONG_WIDTH: &str = "a decoded batch does not have the one column of its plan";
const SHORT_BATCH: &str = "a scan ended with fewer rows than its plan has";

/// Runs an `each_batch` scan of `plan`, yielding to the block of the Ruby
/// method that is running.
pub(crate) fn each_batch(
    ruby: &Ruby,
    opened: Arc<Opened>,
    plan: ScanPlan,
    as_array: bool,
) -> Result<(), Fail> {
    scan(ruby, opened, plan, as_array, Unit::Batch)
}

/// Runs an `each_row` scan of `plan`, yielding to the block of the Ruby
/// method that is running.
pub(crate) fn each_row(
    ruby: &Ruby,
    opened: Arc<Opened>,
    plan: ScanPlan,
    as_array: bool,
) -> Result<(), Fail> {
    scan(ruby, opened, plan, as_array, Unit::Row)
}

/// Reads the one column `plan` selects into a new Array, the cells in row
/// order.
pub(crate) fn column_to_a(ruby: &Ruby, opened: Arc<Opened>, plan: ScanPlan) -> Result<Value, Fail> {
    let reserved = usize::try_from(plan.total_rows)
        .unwrap_or(usize::MAX)
        .min(MAX_RESERVED);
    let cursor = Cursor::open(ruby, opened, plan, false)?;
    let object = cursor.as_raw();
    // SAFETY: `ruby` proves the GVL is held, the call runs under protect,
    // and the closure captures only a number.
    let target = match protect(|| unsafe { ffi::ary_new(reserved) }) {
        Ok(target) => target,
        Err(error) => {
            // As in `Cursor::open`: the scan is over before it began, and
            // must not keep the file until the GC finds its cursor.
            cursor.finish(ruby);
            ffi::keep_alive(&object);
            return Err(Fail::from(error));
        }
    };
    let outcome = cursor.drive(ruby, Unit::Column(target));
    // As in `scan`, and the same for the Array: until it is returned, this
    // frame is the only thing that keeps it alive.
    ffi::keep_alive(&object);
    ffi::keep_alive(&target);
    outcome?;
    // SAFETY: `target` is the Array created above, kept alive since.
    Ok(unsafe { Value::from_raw(target) })
}

/// Reads the one column `plan` selects into a packed buffer and returns
/// `[storage, data, validity, null_count, size]`: the element type as a
/// Symbol, the values and the validity bitmap as frozen binary Strings
/// (`nil` for the bitmap of a column without nulls), and two Integers.
pub(crate) fn column_to_buffer(
    ruby: &Ruby,
    opened: Arc<Opened>,
    plan: ScanPlan,
) -> Result<Value, Fail> {
    // A failure here is returned as it is, like every other: this frame
    // still owns the file and the plan, and no exception is made by a
    // frame that owns anything; see `error::Fail`.
    let packer = match plan.fields().next() {
        Some(field) => Packer::for_column(field, plan.total_rows),
        None => Err(ScanError::Format(WRONG_WIDTH.to_owned())),
    }?;
    let cursor = Cursor::open_packing(ruby, opened, plan, packer);
    let object = cursor.as_raw();
    let outcome = cursor.pack(ruby).and_then(|()| cursor.packed(ruby));
    cursor.finish(ruby);
    // As in `scan`.
    ffi::keep_alive(&object);
    outcome
}

fn scan(
    ruby: &Ruby,
    opened: Arc<Opened>,
    plan: ScanPlan,
    as_array: bool,
    unit: Unit,
) -> Result<(), Fail> {
    let cursor = Cursor::open(ruby, opened, plan, !as_array)?;
    let object = cursor.as_raw();
    let outcome = cursor.drive(ruby, unit);
    // The loop above only uses the Rust struct inside the Ruby object. The
    // object itself has to stay visible to the GC until the loop is over,
    // or the GC frees the struct under it.
    ffi::keep_alive(&object);
    outcome
}

impl Cursor {
    /// Wraps the scan state in its Ruby object first, and only then
    /// creates the Ruby objects the scan keeps. Created the other way
    /// round, they would sit in Rust memory with no mark hook to pin them
    /// while the wrapper object is allocated, which can run the GC.
    fn open(
        ruby: &Ruby,
        opened: Arc<Opened>,
        plan: ScanPlan,
        hash_keys: bool,
    ) -> Result<Obj<Self>, Fail> {
        let cursor = ruby.obj_wrap(Cursor {
            opened: RefCell::new(Some(opened)),
            plan: Arc::new(plan),
            pins: Pins::default(),
            shape: OnceCell::new(),
            source: RefCell::new(None),
            batch: RefCell::new(None),
            epoch: Cell::new(0),
            drain: None,
        });
        let shape = match cursor.shape(ruby, hash_keys) {
            Ok(shape) => shape,
            Err(error) => {
                // A scan that cannot start is over, and gives up the file
                // like one that ran: the reader may be closed by the time
                // the caller has rescued this, and the cursor is the GC's
                // to free whenever it gets to it. A column that has no
                // converter fails here, which is what a caller who then
                // reads the other columns runs into file after file.
                cursor.finish(ruby);
                ffi::keep_alive(&cursor.as_raw());
                return Err(error);
            }
        };
        // The cell is empty: this cursor was created a few lines up.
        let _ = cursor.shape.set(shape);
        Ok(cursor)
    }

    /// The cursor of a `to_buffer` read. It pins nothing and has no
    /// shape: such a read builds its Ruby objects in its last step, from
    /// what `packer` has collected by then.
    fn open_packing(ruby: &Ruby, opened: Arc<Opened>, plan: ScanPlan, packer: Packer) -> Obj<Self> {
        // The one selected column is the only column of every batch,
        // which `perm` says in so many words.
        let column = plan.perm.first().copied().unwrap_or(0);
        ruby.obj_wrap(Cursor {
            opened: RefCell::new(None),
            plan: Arc::new(plan),
            pins: Pins::default(),
            shape: OnceCell::new(),
            source: RefCell::new(None),
            batch: RefCell::new(None),
            epoch: Cell::new(0),
            drain: Some(Drain::new(opened, packer, column)),
        })
    }

    fn shape(&self, ruby: &Ruby, hash_keys: bool) -> Result<Shape, Fail> {
        // The keys of struct cells and the Arrays of dictionary Strings
        // are created here, like the row keys below: after the cursor is
        // wrapped, and each one pinned before the next Ruby call. The
        // converters then hold copies of them.
        let mut failed = None;
        let convs = converters_keeping(&self.plan, &mut |kept| {
            let made = match kept {
                Kept::Key(name) => ffi::name_value(ruby, name),
                Kept::Strings => ffi::hidden_ary(ruby),
            };
            match made {
                Ok(value) => {
                    self.pins.push(value);
                    value
                }
                Err(error) => {
                    failed.get_or_insert(error);
                    ffi::NIL
                }
            }
        });
        // First: without its keys, whatever else was built is of no use.
        if let Some(error) = failed {
            return Err(Fail::from(error));
        }
        let convs = convs?;
        let keys = if hash_keys {
            let mut keys = Vec::with_capacity(convs.len());
            for field in self.plan.fields() {
                let key = ffi::name_value(ruby, field.name())?;
                self.pins.push(key);
                keys.push(key);
            }
            Some(keys)
        } else {
            None
        };
        Ok(Shape { convs, keys })
    }

    fn drive(&self, ruby: &Ruby, unit: Unit) -> Result<(), Fail> {
        let outcome = self.run(ruby, unit);
        self.finish(ruby);
        outcome
    }

    fn run(&self, ruby: &Ruby, unit: Unit) -> Result<(), Fail> {
        let Some(shape) = self.shape.get() else {
            return Err(Fail::from(Error::new(
                ruby.exception_runtime_error(),
                "scan started before its cursor was set up",
            )));
        };
        let layout = Layout {
            convs: &shape.convs,
            perm: &self.plan.perm,
            keys: shape.keys.as_deref(),
        };
        // Both borrows end with their statement, before any Ruby code runs.
        let source = self
            .opened
            .borrow()
            .as_ref()
            .map(|opened| BatchSource::start(ruby, opened, &self.plan));
        self.source.replace(source);
        let fault = Cell::new(None);
        // On this frame's stack, which is what keeps the batch it is
        // putting together alive from one decoded batch to the next.
        let regroup = match unit {
            Unit::Batch if self.plan.regrouped() => {
                Some(Regroup::new(&self.plan.tasks, self.plan.batch_size))
            }
            _ => None,
        };
        loop {
            if self.closed() {
                return Err(ScanError::Closed.into());
            }
            // Decoding and converting hold the GVL, so this is where a
            // signal, a `Timeout` or a `Thread#kill` gets its turn. It is
            // also where an interrupt that cut a wait short is acted on.
            // What runs for it is Ruby code: this frame owns nothing
            // that has a destructor here (the layout and the batch being
            // put together are references, numbers and VALUEs), and
            // `look` asks whether the scan is still where it was before
            // the source is touched.
            self.look(ruby)?;
            // The borrow ends with this statement, before any Ruby code
            // runs: the block is free to start another scan.
            let poll = match self.source.try_borrow_mut() {
                Ok(mut source) => source.as_mut().map_or(Poll::Done, BatchSource::try_next),
                Err(_) => return Err(reentered(ruby)),
            };
            let batch = match poll {
                Poll::Batch(batch) => batch,
                Poll::Empty => {
                    // The only place a scan gives up the GVL: when it has
                    // had nothing to convert for a while. Giving it up for
                    // every batch would cost a time slice each time
                    // another Ruby thread is busy.
                    self.wait(ruby)?;
                    continue;
                }
                // The reader was closed since the look at the top of the
                // loop: by a handler of a signal, or by another thread
                // that got its turn where this one looked at its
                // interrupts. Closing stops the decode threads and closes
                // the file, and a source whose threads were stopped has
                // nothing more to give, exactly as one that got to the
                // end of the file, while one that reads on this thread
                // fails at its next read. Neither is the end of this scan
                // nor a fault of the file.
                Poll::Done | Poll::Err(_) if self.cut_short() => {
                    return Err(ScanError::Closed.into());
                }
                // Every task yields the rows its plan has or fails, so a
                // batch is never left half full; if one is, its rows must
                // not go missing without a word.
                Poll::Done if regroup.as_ref().is_some_and(Regroup::pending) => {
                    return Err(ScanError::Format(SHORT_BATCH.to_owned()).into());
                }
                Poll::Done => return Ok(()),
                Poll::Err(error) => return Err(error.into()),
            };
            let epoch = self.epoch.get().wrapping_add(1);
            self.epoch.set(epoch);
            // The previous batch is freed here, outside any protect.
            match self.batch.try_borrow_mut() {
                Ok(mut slot) => *slot = Some(batch),
                Err(_) => return Err(reentered(ruby)),
            }
            let held = self.batch.borrow();
            let Some(batch) = held.as_ref() else {
                continue;
            };
            let cx = Cx::new(ruby, &fault, &self.epoch, epoch);
            // One protect around conversion and the block. Its closure
            // captures only references and Copy data, so a `break` or an
            // exception, which leave by longjmp, skip no destructor. They
            // come back as the `Err` below, which magnus re-raises once
            // these frames have returned.
            let jumped = protect(|| {
                // SAFETY: this method is called by Ruby, so the GVL is
                // held; the closure runs inside the protect; and the emit
                // functions receive nothing they could own.
                unsafe {
                    match (unit, &regroup) {
                        (Unit::Batch, Some(regroup)) => {
                            emit::yield_regrouped(batch, &layout, &cx, regroup);
                        }
                        (Unit::Batch, None) => emit::yield_batch(batch, &layout, &cx),
                        (Unit::Row, _) => emit::yield_rows(batch, &layout, &cx),
                        (Unit::Column(target), _) => {
                            append_column(batch, &layout, target, &cx);
                        }
                    }
                }
                ffi::NIL
            });
            // A continuation called after the scan moved on brings this
            // frame back as it was, `held` included. The borrow that stands
            // for is no longer this frame's to give back: it was given back
            // when the frame first got here, and doing so twice would
            // corrupt the count. Keeping one too many only delays freeing
            // the batch until the GC frees the cursor.
            let stale = self.epoch.get() != epoch;
            if stale {
                std::mem::forget(held);
            } else {
                drop(held);
            }
            // First, so that a `break` or an exception from the block
            // wins over the complaint about how the block was reached.
            jumped?;
            if stale {
                return Err(reentered(ruby));
            }
            if let Some(what) = fault.take() {
                return Err(ScanError::Format(what.to_owned()).into());
            }
        }
    }

    /// Has Ruby look at the interrupts of the thread, and fails unless
    /// the scan is still where this frame left it.
    ///
    /// What Ruby runs for an interrupt may be a handler of a signal,
    /// and a handler may capture a continuation that brings the caller
    /// back here after the scan has gone on to another batch, or ended.
    /// Nothing in the frame says so: its variables are as they were. The
    /// count in the cursor does, which goes up with every batch that is
    /// installed and when the scan ends. A frame that finds it changed
    /// must not go on to ask the source for a batch, or take the absence
    /// of one for the end of the file, or of a file for a reader that
    /// was closed: it raises `REENTERED`. One that comes back while the
    /// scan is still waiting for the same batch goes on with it; all
    /// there is to know about that is in the cursor.
    ///
    /// The caller owns nothing with a destructor across this call, a
    /// borrow of the cursor included.
    #[inline]
    fn look(&self, ruby: &Ruby) -> Result<(), Fail> {
        let epoch = self.epoch.get();
        ruby.thread_check_ints()?;
        if self.epoch.get() == epoch {
            Ok(())
        } else {
            Err(reentered(ruby))
        }
    }

    /// Waits until the decode threads have the next batch, or until this
    /// thread is interrupted, and lets other Ruby threads run if that
    /// takes more than a moment. An interrupt that is to be acted on now
    /// is the `Err`; any other return only means "ask the source again".
    fn wait(&self, ruby: &Ruby) -> Result<(), Fail> {
        // The borrow is held for the whole wait, also while the GVL is
        // released. Nothing can ask for the source meanwhile: only the
        // thread running this scan ever does, and it is here, running no
        // Ruby code. It is given back at the end of this statement,
        // before Ruby looks at the interrupts of the thread: a borrow
        // that was held across that look was given back a second time by
        // a frame that a continuation brought back, which left the count
        // saying that the source was borrowed for writing. The scan then
        // could not stop its threads when it ended, and a frame that
        // came back after the end raised that its reader was closed.
        let waited = match self.source.try_borrow() {
            Ok(source) => source.as_ref().is_some_and(|source| source.wait(ruby)),
            Err(_) => return Err(reentered(ruby)),
        };
        if waited {
            // With nothing in hand, and asking afterwards; see `look`.
            self.look(ruby)?;
        }
        Ok(())
    }

    /// Decodes and packs the whole column of a `to_buffer` read.
    ///
    /// The GVL is released once for all of it, not once per wait as in
    /// `run`: nothing here builds a Ruby object, so there is nothing to
    /// hold it for, whether decode threads do the decoding or this thread
    /// does. Other Ruby threads run meanwhile.
    ///
    /// Once, and not at once. Letting go of the GVL costs a time slice
    /// whenever another Ruby thread is busy, which is a thousand times
    /// what a small column takes to read. So the read starts with the GVL
    /// held, and lets go only if it is not over within `pipeline::hold`.
    fn pack(&self, ruby: &Ruby) -> Result<(), Fail> {
        let Some(drain) = &self.drain else {
            return Err(Fail::from(Error::new(
                ruby.exception_runtime_error(),
                "buffer read started on the cursor of a scan",
            )));
        };
        if !drain.start(ruby, &self.plan) {
            return Err(reentered(ruby));
        }
        let hold = pipeline::hold();
        let mut held = (!hold.is_zero()).then(|| Instant::now() + hold);
        loop {
            // An interrupt that cut the read short is acted on here, or
            // inside `without_gvl` as soon as the GVL is back. One that
            // Ruby was told to put off (`Thread.handle_interrupt`) is
            // not, and then the read goes on where it stopped: all it has
            // done so far is in the cursor. This frame owns nothing with
            // a destructor across the look (a moment in time, and a
            // reference to what is in the cursor), and `look` asks
            // whether the read is over before the flag is touched.
            self.look(ruby)?;
            drain.stop.store(false, Ordering::Release);
            match held.take() {
                Some(until) => drain.run(Some(until)),
                None => {
                    // Ruby makes no wait while it has something noted
                    // down for the thread: a signal that arrived since
                    // the look above, or its timer's note that another
                    // thread wants the GVL. Then nothing ran, and there
                    // is no end to take: taken all the same, the empty
                    // place read as a read that was over, and one read
                    // in ten thousand under a storm of signals raised
                    // that it had been re-entered. Asked again instead,
                    // after the look at the top.
                    if !gvl::without_gvl_or_interrupts(ruby, drain) {
                        continue;
                    }
                    self.look(ruby)?;
                }
            }
            // The two looks at the interrupts may run Ruby code: a
            // signal handler, say. If that code captured a continuation,
            // this frame may be back here after the read ended, which
            // `look` has told it, or while the read is still under way.
            // Nothing in the frame says how far that is; the answer is
            // in the cursor each time.
            match drain.take_end() {
                End::Done => return Ok(()),
                End::Paused => {}
                End::Failed(error) => return Err(error.into()),
                // A class and a message that is this frame's until it
                // returns: the exception is made of them after that;
                // see `error::Fail`.
                End::NoMemory(bytes) => {
                    return Err(Fail::from(Error::new(
                        ruby.exception_no_mem_error(),
                        format!("failed to allocate a buffer of {bytes} bytes"),
                    )));
                }
                End::Over => return Err(reentered(ruby)),
            }
        }
    }

    /// What `column_to_buffer` returns, built from the packed column.
    fn packed(&self, ruby: &Ruby) -> Result<Value, Fail> {
        let work = self.drain.as_ref().map(Drain::lock);
        let Some(work) = work.as_deref().and_then(Option::as_ref) else {
            return Err(reentered(ruby));
        };
        let packed = work.packer.packed();
        let result = ffi::to_value(ruby, &Node::Ary(vec![Node::Sym(packed.storage)]))?;
        let target = result.as_raw();
        // SAFETY: `ruby` proves the GVL is held and the calls run under
        // protect. The closure captures borrowed slices and Copy data: the
        // bytes stay in the cursor if an allocation raises. Each String
        // goes into the Array as it is made, and the Array is on this
        // frame's stack. Allocating runs no Ruby code, so nothing gets to
        // end the read while the lock is held.
        protect(|| unsafe {
            ffi::ary_push(target, ffi::binary_str(packed.data));
            let validity = match packed.validity {
                Some(bits) => ffi::binary_str(bits),
                None => ffi::NIL,
            };
            ffi::ary_push(target, validity);
            ffi::ary_push(target, ffi::uint(packed.nulls as u64));
            ffi::ary_push(target, ffi::uint(packed.rows as u64));
            ffi::NIL
        })?;
        ffi::keep_alive(&target);
        Ok(result)
    }

    /// Whether the reader was closed, or this scan is already over.
    fn closed(&self) -> bool {
        self.opened
            .borrow()
            .as_ref()
            .is_none_or(|opened| opened.closed.load(Ordering::Acquire))
    }

    /// Whether the reader of a scan that is not over was closed. Unlike
    /// `closed`, this says nothing of a scan that is over: a frame that a
    /// continuation brought back to a scan that has ended finds its
    /// source gone, and is not told that a reader was closed which may
    /// well be open.
    fn cut_short(&self) -> bool {
        self.opened
            .borrow()
            .as_ref()
            .is_some_and(|opened| opened.closed.load(Ordering::Acquire))
    }

    /// Drops the file, the decoder and the last batch now, rather than
    /// whenever the GC gets to the cursor. Runs no Ruby code: the scan
    /// may be on its way out with an exception or a `break`.
    fn finish(&self, ruby: &Ruby) {
        // Unconditional, and first: whatever of the state below cannot be
        // dropped right now, no frame may go on using it.
        self.epoch.set(self.epoch.get().wrapping_add(1));
        if let Ok(mut opened) = self.opened.try_borrow_mut() {
            *opened = None;
        }
        // Not merely dropped: decode threads hold the file too, and a
        // scan that has returned must not still be reading it. The wait
        // for them may let go of the GVL. The source stays where it is
        // meanwhile, borrowed as for any other wait (see `wait`), and is
        // dropped once that is over: this frame owns nothing while other
        // Ruby threads run.
        if let Ok(source) = self.source.try_borrow() {
            if let Some(source) = source.as_ref() {
                source.shutdown(ruby);
            }
        }
        if let Ok(mut source) = self.source.try_borrow_mut() {
            *source = None;
        }
        if let Ok(mut batch) = self.batch.try_borrow_mut() {
            *batch = None;
        }
        // The dictionaries of the last batch, which the converters hold
        // on to from one batch to the next.
        for conv in self.shape.get().map_or(&[][..], |shape| &shape.convs) {
            conv.release();
        }
        if let Some(drain) = &self.drain {
            drain.finish(ruby);
        }
    }
}

/// The error for a scan that a continuation re-entered too late; see
/// `REENTERED`. A converter raises the same from inside the protect.
fn reentered(ruby: &Ruby) -> Fail {
    Fail::from(Error::new(ruby.exception_runtime_error(), REENTERED))
}

/// Appends the cells of the one column of `batch` to the Array `target`.
///
/// SAFETY: the GVL is held; the call is inside a protect; `target` is an
/// unfrozen Array that the caller keeps alive; and the caller keeps nothing
/// with a destructor in the frames between here and that protect, because
/// an allocation here can raise.
unsafe fn append_column(batch: &RecordBatch, layout: &Layout<'_>, target: VALUE, cx: &Cx<'_>) {
    let ([conv], [source]) = (layout.convs, layout.perm) else {
        cx.fail(WRONG_WIDTH);
        return;
    };
    let Some(array) = batch.columns().get(*source) else {
        cx.fail(WRONG_WIDTH);
        return;
    };
    let rows = batch.num_rows();
    let mut chunk = [ffi::NIL; CHUNK];
    let mut done = 0;
    while done < rows {
        let count = (rows - done).min(CHUNK);
        let Some(cells) = chunk.get_mut(..count) else {
            break;
        };
        conv.fill(array.as_ref(), done, count, cells, 1, cx);
        ffi::ary_cat(target, cells);
        done += count;
    }
}

/// The state of a `to_buffer` read, in a form that the calling thread can
/// work on while it does not hold the GVL.
///
/// It lives in the cursor like the state of any scan, and for the same
/// reason: Ruby code runs wherever interrupts are checked, and it may
/// leave the frames of the read behind without unwinding them. So the
/// frames keep no reference into it across such a point either. They ask
/// the lock for the state each time, and find none once the read is over.
struct Drain {
    /// Locked by the calling thread only, and never while Ruby code can
    /// run. The lock is there to make that a checked fact rather than a
    /// promise. `None` once the read is over.
    work: Mutex<Option<Work>>,
    /// Set by Ruby, from whichever thread is interrupting this one, to
    /// make the read stop at its next batch.
    stop: AtomicBool,
    /// Cuts short the wait for the decode threads, if the read has any.
    /// Set when they are started.
    wake: OnceLock<Interrupter>,
}

/// What a `to_buffer` read owns.
struct Work {
    /// The file the read is of, as `Cursor::opened` is for a scan.
    opened: Arc<Opened>,
    /// `None` until the read starts.
    source: Option<BatchSource>,
    packer: Packer,
    /// Which column of a decoded batch is the one being packed.
    column: usize,
    /// How the last run of `drain` ended, until `take_end` collects it.
    end: Option<End>,
}

/// Why a `to_buffer` read stopped working.
enum End {
    /// The column is packed.
    Done,
    /// There is more to do, but first Ruby has an interrupt for the
    /// calling thread to look at, or it is time to let go of the GVL.
    Paused,
    Failed(ScanError),
    /// No memory for a buffer of this many bytes.
    NoMemory(usize),
    /// The read ended, or went on, without the frame that asks; see
    /// `Cursor::pack`.
    Over,
}

const NOT_STARTED: &str = "a buffer read was asked for batches before it started";

impl Drain {
    fn new(opened: Arc<Opened>, packer: Packer, column: usize) -> Self {
        Self {
            work: Mutex::new(Some(Work {
                opened,
                source: None,
                packer,
                column,
                end: None,
            })),
            stop: AtomicBool::new(false),
            wake: OnceLock::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Work>> {
        // A panic while the lock is held fails the read, and a read that
        // has failed uses its state for nothing but to drop it.
        self.work.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts decoding. `false` if the read is over already.
    fn start(&self, ruby: &Ruby, plan: &Arc<ScanPlan>) -> bool {
        let mut work = self.lock();
        let Some(work) = work.as_mut() else {
            return false;
        };
        if work.source.is_none() {
            let source = BatchSource::start(ruby, &work.opened, plan);
            // The cell is empty: a read starts its source once.
            let _ = self.wake.set(source.interrupter());
            work.source = Some(source);
        }
        true
    }

    /// How the run of `block` that just returned ended. Every run leaves
    /// an end behind, and the frame that started it takes it. A frame
    /// that finds none is not the one the read is with any more: a
    /// continuation brought it back.
    fn take_end(&self) -> End {
        self.lock()
            .as_mut()
            .and_then(|work| work.end.take())
            .unwrap_or(End::Over)
    }

    /// Ends the read: stops the decode threads, waits for them to let go
    /// of the file, and drops the file and whatever was packed.
    fn finish(&self, ruby: &Ruby) {
        // The wait may let go of the GVL, which the lock is never held
        // across. So the threads are reached through `wake`, which is in
        // the cursor like the rest, and what the read owns is only taken
        // out, and dropped, once the wait is over; see `Cursor::finish`.
        if let Some(wake) = self.wake.get() {
            wake.leave(ruby);
        }
        drop(self.lock().take());
    }
}

impl Drain {
    /// Works on the read, on the calling thread, until it ends, `unblock`
    /// is called, or `until` has come, and leaves how it went for
    /// `take_end`. Calls no Ruby, and is the same with the GVL as without.
    fn run(&self, until: Option<Instant>) {
        let mut work = self.lock();
        let Some(work) = work.as_mut() else {
            return;
        };
        // arrow-rs is guarded where the source calls it. This is for the
        // packing: a panic there must fail the read, not leave it without
        // an end for the caller to find.
        let end = guard(|| Ok(work.drain(&self.stop, until))).unwrap_or_else(End::Failed);
        work.end = Some(end);
    }
}

impl Blocking for Drain {
    fn block(&self) {
        self.run(None);
    }

    fn unblock(&self) {
        self.stop.store(true, Ordering::Release);
        if let Some(wake) = self.wake.get() {
            wake.interrupt();
        }
    }
}

impl Work {
    /// Packs batch after batch until the column is complete, the read
    /// fails, `stop` is set, or `until` has come. Calls no Ruby and needs
    /// no GVL. Called again after it paused, it goes on with the next
    /// batch.
    fn drain(&mut self, stop: &AtomicBool, until: Option<Instant>) -> End {
        let Some(source) = self.source.as_mut() else {
            return End::Failed(ScanError::Format(NOT_STARTED.to_owned()));
        };
        loop {
            // Between batches, never inside one: what is packed so far is
            // always a whole number of them.
            if !source.pause(stop, until)
                || stop.load(Ordering::Acquire)
                || until.is_some_and(|until| Instant::now() >= until)
            {
                return End::Paused;
            }
            // As for a scan: a reader closed by another thread ends the
            // read at the next batch.
            if self.opened.closed.load(Ordering::Acquire) {
                return End::Failed(ScanError::Closed);
            }
            match source.try_next() {
                Poll::Batch(batch) => {
                    let Some(column) = batch.columns().get(self.column) else {
                        return End::Failed(ScanError::Format(WRONG_WIDTH.to_owned()));
                    };
                    match self.packer.append(column.as_ref()) {
                        Ok(()) => {}
                        Err(Fault::Shape(what)) => {
                            return End::Failed(ScanError::Format(what.to_owned()));
                        }
                        Err(Fault::Memory(bytes)) => return End::NoMemory(bytes),
                    }
                }
                // Returns when there is a batch, when `unblock` has set
                // `stop`, and at `until`.
                Poll::Empty => source.block(until),
                // A reader that another thread closed since the look
                // above: its close stopped the decode threads, which
                // reads here as the end of the column, and closed the
                // file, which fails a read made on this thread. The
                // column is neither complete nor damaged. The flag is
                // set before either is done, so it is seen here.
                Poll::Done | Poll::Err(_) if self.opened.closed.load(Ordering::Acquire) => {
                    return End::Failed(ScanError::Closed);
                }
                Poll::Done => {
                    self.packer.seal();
                    return End::Done;
                }
                Poll::Err(error) => return End::Failed(error),
            }
        }
    }
}
