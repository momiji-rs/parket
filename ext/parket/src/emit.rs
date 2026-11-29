//! Row and batch assembly. Everything here runs inside one protect per
//! batch and owns no value with a destructor across a Ruby call.

use std::{
    cell::Cell,
    sync::atomic::{AtomicUsize, Ordering},
};

use arrow_array::RecordBatch;
use magnus::{function, prelude::*, Error, RModule, Ruby};

use crate::{
    convert::{Converter, Cx},
    ffi::{self, VALUE},
    plan::Task,
};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: shrinking the row
    // scratch lets a small file reach every shape of the row loop.
    module
        .singleton_class()?
        .define_private_method("_row_scratch", function!(set_row_scratch, 1))?;
    Ok(())
}

/// How many cells are converted before they are appended to their Array,
/// here and where a whole column is read into one (`cursor::append_column`).
/// The chunk lives on the machine stack, which is what keeps the fresh
/// objects in it alive and unmoved until the Array holds them.
pub(crate) const CHUNK: usize = 256;

/// The slots of the row scratch: the cells, and for Hash rows the keys, of
/// as many whole rows as fit. It lives on the machine stack for the same
/// reason as a column chunk does.
///
/// 8 KiB, and deliberately no more: it is part of the stack every native
/// call keeps free before it starts a scan (`error::STACK_HEADROOM`), and
/// rows were built just as fast with 1024 slots as with 4096.
///
/// The size alone does not make running out of stack safe. Ruby notices
/// a stack that is about to run out only while a margin of it is still
/// free, and both this frame and the arrow-rs frames of a scan can step
/// over that margin onto the guard page. That is what the headroom check
/// at the native entry points is for.
const SCRATCH: usize = 1024;

/// How many rows the wide fallback assembles at a time.
const WIDE_ROWS: usize = 64;

/// How many slots of the scratch a scan may use: all of them, unless a
/// test asked for fewer.
static ROW_SCRATCH: AtomicUsize = AtomicUsize::new(SCRATCH);

/// Sets how many scratch slots later scans use, at most `SCRATCH`, and
/// returns the previous setting.
fn set_row_scratch(slots: usize) -> usize {
    ROW_SCRATCH.swap(slots.min(SCRATCH), Ordering::Relaxed)
}

const WRONG_WIDTH: &str = "a decoded batch does not have the columns of its plan";

/// How the columns of a decoded batch map onto what is yielded.
pub(crate) struct Layout<'a> {
    /// One converter per output column.
    pub(crate) convs: &'a [Converter],
    /// Output position to column of the decoded batch.
    pub(crate) perm: &'a [usize],
    /// The Hash key of each output column, or `None` to yield Arrays.
    pub(crate) keys: Option<&'a [VALUE]>,
}

/// Builds one `each_batch` value from `batch` and yields it: a Hash of
/// column name to Array, or an Array of Arrays.
///
/// SAFETY: the GVL is held; the call is inside a protect; and the caller
/// keeps nothing with a destructor in the frames between here and that
/// protect, because the block may leave by longjmp.
pub(crate) unsafe fn yield_batch(batch: &RecordBatch, layout: &Layout<'_>, cx: &Cx<'_>) {
    let rows = batch.num_rows();
    let width = layout.convs.len();
    if layout.perm.len() != width || layout.keys.is_some_and(|keys| keys.len() != width) {
        cx.fail(WRONG_WIDTH);
        return;
    }
    let result = match layout.keys {
        Some(_) => ffi::hash_new(width),
        None => ffi::ary_new(width),
    };
    let mut chunk = [ffi::NIL; CHUNK];
    for (position, (conv, &source)) in layout.convs.iter().zip(layout.perm).enumerate() {
        let Some(array) = batch.columns().get(source) else {
            cx.fail(WRONG_WIDTH);
            return;
        };
        let column = ffi::ary_new(rows);
        // Attached before it is filled: from here on `result` keeps the
        // column alive, and `result` is passed to the block below.
        match layout.keys {
            Some(keys) => {
                let Some(&key) = keys.get(position) else {
                    cx.fail(WRONG_WIDTH);
                    return;
                };
                ffi::hash_aset(result, key, column);
            }
            None => ffi::ary_push(result, column),
        }
        let mut done = 0;
        while done < rows {
            let count = (rows - done).min(CHUNK);
            let Some(cells) = chunk.get_mut(..count) else {
                break;
            };
            conv.fill(array.as_ref(), done, count, cells, 1, cx);
            ffi::ary_cat(column, cells);
            done += count;
        }
    }
    // A batch that did not line up was filled with nil where it broke.
    // The driver raises for it; the block must not see it first.
    if cx.err.get().is_none() {
        ffi::yield_value(result);
    }
}

/// The batch that an `each_batch` scan is putting together when the
/// batches it decodes are not the batches it is to yield; see
/// `ScanPlan::regrouped`.
///
/// A scan yields the rows of each of its tasks in batches of `size` rows,
/// counted from the first row of the task, and whatever is left in a last
/// one. This counts the decoded rows off into such batches, however they
/// arrive.
///
/// It lives in the frame that drives the scan, on the machine stack:
/// `columns` is the only reference to the Arrays being filled.
pub(crate) struct Regroup<'a> {
    tasks: &'a [Task],
    size: usize,
    /// The task the next row belongs to, as an index into `tasks`.
    task: Cell<usize>,
    /// The rows of that task that are not in a batch yet.
    left: Cell<usize>,
    /// An Array of the column Arrays of the batch being filled, or `nil`
    /// between two batches.
    columns: Cell<VALUE>,
    /// The rows the batch being filled still takes.
    room: Cell<usize>,
}

const MORE_ROWS: &str = "a scan decoded more rows than its plan has";

impl<'a> Regroup<'a> {
    /// `tasks` are those of the scan's plan, and `size` is the batch size
    /// it was asked for.
    pub(crate) fn new(tasks: &'a [Task], size: usize) -> Self {
        Self {
            tasks,
            size: size.max(1),
            task: Cell::new(0),
            left: Cell::new(tasks.first().map_or(0, |task| task.limit)),
            columns: Cell::new(ffi::NIL),
            room: Cell::new(0),
        }
    }

    /// Whether a batch has rows in it that were not yielded yet.
    pub(crate) fn pending(&self) -> bool {
        self.columns.get() != ffi::NIL
    }

    /// How many rows the next batch holds: `None` if the plan has no rows
    /// left.
    fn next_size(&self) -> Option<usize> {
        while self.left.get() == 0 {
            let next = self.task.get() + 1;
            self.left.set(self.tasks.get(next)?.limit);
            self.task.set(next);
        }
        Some(self.left.get().min(self.size))
    }
}

/// `yield_batch` for a scan whose decoded batches do not line up with the
/// batches it yields: appends the rows of `batch` to the batch `regroup`
/// is filling, and yields that whenever it is full.
///
/// SAFETY: as for `yield_batch`; and `regroup` is on the machine stack of
/// a frame that outlives the call.
pub(crate) unsafe fn yield_regrouped(
    batch: &RecordBatch,
    layout: &Layout<'_>,
    cx: &Cx<'_>,
    regroup: &Regroup<'_>,
) {
    let rows = batch.num_rows();
    let width = layout.convs.len();
    if layout.perm.len() != width || layout.keys.is_some_and(|keys| keys.len() != width) {
        cx.fail(WRONG_WIDTH);
        return;
    }
    let mut chunk = [ffi::NIL; CHUNK];
    let mut at = 0;
    while at < rows {
        if regroup.columns.get() == ffi::NIL {
            let Some(size) = regroup.next_size() else {
                cx.fail(MORE_ROWS);
                return;
            };
            let columns = ffi::ary_new(width);
            // Rooted before the columns are made: from here on the frame
            // of the scan keeps them alive.
            regroup.columns.set(columns);
            for _ in 0..width {
                ffi::ary_push(columns, ffi::ary_new(size));
            }
            regroup.room.set(size);
        }
        let columns = regroup.columns.get();
        let take = regroup.room.get().min(rows - at);
        for (position, (conv, &source)) in layout.convs.iter().zip(layout.perm).enumerate() {
            let Some(array) = batch.columns().get(source) else {
                cx.fail(WRONG_WIDTH);
                return;
            };
            let mut done = 0;
            while done < take {
                let count = (take - done).min(CHUNK);
                let Some(cells) = chunk.get_mut(..count) else {
                    break;
                };
                conv.fill(array.as_ref(), at + done, count, cells, 1, cx);
                // Looked up after the cells were made: making them may
                // have run the GC, which moves the slots of an Array.
                let Some(column) = ffi::Slots::of(columns).get(position) else {
                    cx.fail(WRONG_WIDTH);
                    return;
                };
                ffi::ary_cat(column, cells);
                done += count;
            }
        }
        at += take;
        regroup.room.set(regroup.room.get() - take);
        regroup.left.set(regroup.left.get().saturating_sub(take));
        if regroup.room.get() > 0 {
            continue;
        }
        // Full. Let go of first: the block may never return, or return
        // twice, and neither is to find a batch that was handed out
        // still being filled.
        regroup.columns.set(ffi::NIL);
        // As in `yield_batch`: a batch that did not line up is not for
        // the block to see.
        if cx.err.get().is_some() {
            return;
        }
        let result = match layout.keys {
            Some(keys) => {
                let result = ffi::hash_new(width);
                for (position, &key) in keys.iter().enumerate() {
                    let Some(column) = ffi::Slots::of(columns).get(position) else {
                        cx.fail(WRONG_WIDTH);
                        return;
                    };
                    ffi::hash_aset(result, key, column);
                }
                result
            }
            None => columns,
        };
        ffi::yield_value(result);
        ffi::keep_alive(&columns);
        // Before `batch` is touched again; see `Cx::stale`.
        if cx.stale() {
            return;
        }
    }
}

/// Yields the rows of `batch` one by one: each a Hash of column name to
/// value, or an Array of the values in column order.
///
/// SAFETY: as for `yield_batch`.
pub(crate) unsafe fn yield_rows(batch: &RecordBatch, layout: &Layout<'_>, cx: &Cx<'_>) {
    let width = layout.convs.len();
    if layout.perm.len() != width || layout.keys.is_some_and(|keys| keys.len() != width) {
        cx.fail(WRONG_WIDTH);
        return;
    }
    let slots = match layout.keys {
        Some(_) => width.saturating_mul(2),
        None => width,
    };
    let scratch = ROW_SCRATCH.load(Ordering::Relaxed).min(SCRATCH);
    // A row with no columns has no slots to divide the scratch by.
    match scratch.checked_div(slots) {
        Some(per_chunk) if per_chunk > 0 => yield_packed_rows(batch, layout, cx, slots, per_chunk),
        _ => yield_wide_rows(batch, layout, cx),
    }
}

/// Rows of `slots` slots each, `per_chunk` of them at a time. A chunk is
/// converted column by column, so every column still costs one downcast
/// and one tight loop per chunk, and each cell lands where its row needs
/// it: a row is then built from a run of the scratch with a single call.
///
/// Never inlined: the scratch should take up stack only while rows are
/// being built, not in the frames of every kind of scan.
///
/// SAFETY: as for `yield_batch`. `slots` is at least 1, and `per_chunk`
/// rows of that many slots fit in the scratch.
#[inline(never)]
unsafe fn yield_packed_rows(
    batch: &RecordBatch,
    layout: &Layout<'_>,
    cx: &Cx<'_>,
    slots: usize,
    per_chunk: usize,
) {
    let rows = batch.num_rows();
    let mut scratch = [ffi::NIL; SCRATCH];
    // Keys sit in the even slots of each row and values in the odd ones.
    // Conversion only ever writes values, so the keys are laid down once.
    let (first, step) = match layout.keys {
        Some(keys) => {
            for row in scratch.chunks_exact_mut(slots).take(per_chunk.min(rows)) {
                for (slot, &key) in row.iter_mut().step_by(2).zip(keys) {
                    *slot = key;
                }
            }
            (1, 2)
        }
        None => (0, 1),
    };
    let mut done = 0;
    while done < rows {
        let count = (rows - done).min(per_chunk);
        for (position, (conv, &source)) in layout.convs.iter().zip(layout.perm).enumerate() {
            let cells = scratch.get_mut(first + position * step..);
            let (Some(array), Some(cells)) = (batch.columns().get(source), cells) else {
                cx.fail(WRONG_WIDTH);
                return;
            };
            conv.fill(array.as_ref(), done, count, cells, slots, cx);
        }
        // Rows that did not line up hold nil where they broke. The driver
        // raises for them; the block must not see them first.
        if cx.err.get().is_some() {
            return;
        }
        for row in scratch.chunks_exact(slots).take(count) {
            let value = match layout.keys {
                Some(_) => ffi::hash_from_pairs(row),
                None => ffi::ary_from_values(row),
            };
            ffi::yield_value(value);
            // Before `batch` is touched again; see `Cx::stale`.
            if cx.stale() {
                return;
            }
        }
        done += count;
    }
}

/// Rows too wide for even one to fit in the scratch. Their containers are
/// created first and kept in a stack array, then filled a column at a
/// time, so the cells go from one small stack chunk straight into
/// containers the GC already sees.
///
/// SAFETY: as for `yield_batch`.
unsafe fn yield_wide_rows(batch: &RecordBatch, layout: &Layout<'_>, cx: &Cx<'_>) {
    let rows = batch.num_rows();
    let width = layout.convs.len();
    let mut containers = [ffi::NIL; WIDE_ROWS];
    let mut cells = [ffi::NIL; WIDE_ROWS];
    let mut done = 0;
    while done < rows {
        let count = (rows - done).min(WIDE_ROWS);
        let (Some(containers), Some(cells)) = (containers.get_mut(..count), cells.get_mut(..count))
        else {
            break;
        };
        for container in containers.iter_mut() {
            *container = match layout.keys {
                Some(_) => ffi::hash_new(width),
                None => ffi::ary_new(width),
            };
        }
        for (position, (conv, &source)) in layout.convs.iter().zip(layout.perm).enumerate() {
            let Some(array) = batch.columns().get(source) else {
                cx.fail(WRONG_WIDTH);
                return;
            };
            conv.fill(array.as_ref(), done, count, cells, 1, cx);
            match layout.keys {
                Some(keys) => {
                    let Some(&key) = keys.get(position) else {
                        cx.fail(WRONG_WIDTH);
                        return;
                    };
                    for (&container, &cell) in containers.iter().zip(cells.iter()) {
                        ffi::hash_aset(container, key, cell);
                    }
                }
                None => {
                    for (&container, &cell) in containers.iter().zip(cells.iter()) {
                        ffi::ary_push(container, cell);
                    }
                }
            }
        }
        if cx.err.get().is_some() {
            return;
        }
        for &container in containers.iter() {
            ffi::yield_value(container);
            // Before `batch` is touched again; see `Cx::stale`.
            if cx.stale() {
                return;
            }
        }
        done += count;
    }
}
