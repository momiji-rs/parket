//! Lists, maps and structs.
//!
//! A container converts its children a run at a time into a small array on
//! the machine stack, with one `Converter::fill` call per child per run,
//! and builds its own cells from there: an Array or a Hash straight out of
//! a slice of that array. The fresh objects are thus on the stack, where
//! the GC finds and pins them, until a container holds them, and the
//! container goes straight into the caller's `out`, which is on the stack
//! as well.
//!
//! Containers nest, so these functions recurse through `Converter::fill`,
//! once per level of the column's type. Two things keep that safe on any
//! stack. The depth is bounded when the scan is planned (`MAX_NESTING`).
//! And a level is cheap: its stack array is `CHUNK` slots, half a
//! kilobyte, and with the rest of its frame and the frame of
//! `Converter::fill` a level comes to 1.3 KiB (measured on arm64). The
//! native entry points make sure of 2 KiB of stack per level of the
//! file's schema before a scan starts (`Opened::walk_stack`), on top of
//! what a scan of plain columns takes. A chunk of 256 slots is 2.8 KiB a
//! level, more than that allowance, and with 512 slots a scan of a column
//! nested 63 deep, started where the stack is about to run out, ends on
//! the guard page and takes the process with it.

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{cast::AsArray, Array};
use arrow_buffer::NullBuffer;
use magnus::{function, prelude::*, Error, RModule, Ruby};

use super::{is_valid, nulls, Converter, Cx};
use crate::ffi::{self, VALUE};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: with a chunk of a
    // few slots, the handful of values in a fixture reaches every path a
    // long list, a large map and a wide struct take.
    module
        .singleton_class()?
        .define_private_method("_nested_chunk", function!(set_chunk, 1))?;
    Ok(())
}

/// The slots of the stack array each level converts its children into.
/// See the module documentation for why it is this small.
const CHUNK: usize = 64;

/// How many slots of the chunk a level may use: all of them, unless a test
/// asked for fewer.
static CHUNK_IN_USE: AtomicUsize = AtomicUsize::new(CHUNK);

/// Sets how many chunk slots later scans use, between 1 and `CHUNK`, and
/// returns the previous setting.
fn set_chunk(slots: usize) -> usize {
    CHUNK_IN_USE.swap(slots.clamp(1, CHUNK), Ordering::Relaxed)
}

fn chunk_in_use() -> usize {
    CHUNK_IN_USE.load(Ordering::Relaxed).clamp(1, CHUNK)
}

const BAD_SPAN: &str = "a decoded list or map column has offsets outside its values";
const WRONG_MEMBERS: &str = "a decoded struct column does not have the fields of its schema";

/// What the cells at the head of a list or map array cover in the array
/// of their children.
enum Span {
    /// The first cell's offsets are negative, reversed or past the end.
    Broken,
    /// The first cell alone holds more children than fit in a chunk.
    Long { from: usize, to: usize },
    /// This many cells, at least one, hold children `from .. to` between
    /// them, and those fit in a chunk.
    Run {
        cells: usize,
        from: usize,
        to: usize,
    },
}

/// The children of one cell, whose offsets are `pair`, as a range of an
/// array of `bound` children. `None` if the offsets are not such a range.
fn ends(pair: &[i32], bound: usize) -> Option<(usize, usize)> {
    let &[from, to] = pair else { return None };
    let (from, to) = (usize::try_from(from).ok()?, usize::try_from(to).ok()?);
    (from <= to && to <= bound).then_some((from, to))
}

/// Measures the cells whose offsets start `offsets`: one more offset than
/// cells, as Arrow keeps them. `bound` is the length of the child array
/// and `room` how many children a chunk holds.
fn span(offsets: &[i32], bound: usize, room: usize) -> Span {
    let mut pairs = offsets.windows(2);
    let Some((from, to)) = pairs.next().and_then(|pair| ends(pair, bound)) else {
        return Span::Broken;
    };
    if to - from > room {
        return Span::Long { from, to };
    }
    let (mut cells, mut end) = (1, to);
    for pair in pairs {
        // Each pair starts where the one before it ended, so a run is one
        // unbroken range of children. A cell that does not check out ends
        // the run, and is reported when it comes first.
        match ends(pair, bound) {
            Some((_, to)) if to - from <= room => {
                cells += 1;
                end = to;
            }
            _ => break,
        }
    }
    Span::Run {
        cells,
        from,
        to: end,
    }
}

/// The part of `chunk` that holds the children of the cell whose offsets
/// are `pair`, when `chunk[0]` holds child `from`, each child taking
/// `width` slots.
fn part<'a>(chunk: &'a [VALUE], pair: &[i32], from: usize, width: usize) -> Option<&'a [VALUE]> {
    let &[first, last] = pair else { return None };
    let first = usize::try_from(first).ok()?.checked_sub(from)?;
    let last = usize::try_from(last).ok()?.checked_sub(from)?;
    chunk.get(first.checked_mul(width)?..last.checked_mul(width)?)
}

fn is_null(nulls: Option<&NullBuffer>, index: usize) -> bool {
    nulls.is_some_and(|nulls| !is_valid(nulls, index))
}

/// Lists to Arrays. `None` means `arr` is not a `ListArray` covering the
/// range, or `out` is too short for it; the same goes for the two below.
///
/// Never inlined, here and below: the chunk should take up stack only at
/// the levels of a column that are containers, not in the frame every
/// plain column is converted in.
///
/// SAFETY: as for `Converter::fill`.
#[inline(never)]
pub(super) unsafe fn fill_list(
    item: &Converter,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let arr = arr.as_list_opt::<i32>()?;
    // The offsets are the array's own, so they are right for a sliced
    // array too: they index the whole of `values`, wherever they start.
    let offsets = arr.value_offsets().get(start..=start.checked_add(len)?)?;
    let values = arr.values().as_ref();
    let nulls = nulls(arr);
    let room = chunk_in_use();
    let mut chunk = [ffi::NIL; CHUNK];
    let mut slots = out.iter_mut().step_by(stride);
    let mut at = 0;
    while at < len {
        let rest = offsets.get(at..)?;
        match span(rest, values.len(), room) {
            Span::Broken => {
                cx.fail(BAD_SPAN);
                *slots.next()? = ffi::NIL;
                at += 1;
            }
            Span::Long { from, to } => {
                let slot = slots.next()?;
                if is_null(nulls, start + at) {
                    *slot = ffi::NIL;
                } else {
                    let list = ffi::ary_new(to - from);
                    // In the caller's hands before it is filled: from
                    // here on the stack above keeps it alive.
                    *slot = list;
                    let mut next = from;
                    while next < to {
                        let count = (to - next).min(room);
                        let items = chunk.get_mut(..count)?;
                        item.fill(values, next, count, items, 1, cx);
                        ffi::ary_cat(list, items);
                        next += count;
                    }
                }
                at += 1;
            }
            Span::Run { cells, from, to } => {
                if to > from {
                    item.fill(values, from, to - from, chunk.get_mut(..to - from)?, 1, cx);
                }
                for (index, pair) in rest.windows(2).take(cells).enumerate() {
                    let slot = slots.next()?;
                    *slot = if is_null(nulls, start + at + index) {
                        ffi::NIL
                    } else {
                        ffi::ary_from_values(part(&chunk, pair, from, 1)?)
                    };
                }
                at += cells;
            }
        }
    }
    Some(())
}

/// Whether Ruby asks a key made by `key` for its `hash` by calling a
/// method, which Ruby code may have redefined: it does for everything but
/// the Strings, Integers, Floats, booleans and `nil` it has hash functions
/// of its own for.
///
/// Spelled out for every converter, so that a new one has to be placed.
fn hashed_by_method(key: &Converter) -> bool {
    match key {
        Converter::Null
        | Converter::Bool
        | Converter::Int8
        | Converter::Int16
        | Converter::Int32
        | Converter::Int64
        | Converter::UInt8
        | Converter::UInt16
        | Converter::UInt32
        | Converter::UInt64
        | Converter::Float16
        | Converter::Float32
        | Converter::Float64
        | Converter::Utf8
        | Converter::Utf8Checked
        | Converter::DictUtf8(_)
        | Converter::Binary
        | Converter::FixedBinary(_)
        | Converter::Uuid
        | Converter::Time32Ms
        | Converter::Time64Us
        | Converter::Time64Ns => false,
        Converter::Date32
        | Converter::Timestamp(_)
        | Converter::Int96
        | Converter::Decimal128(_)
        | Converter::Decimal256(_)
        | Converter::List(_)
        | Converter::Map(_, _)
        | Converter::Struct(_) => true,
    }
}

/// Puts `pairs`, laid out key, value, key, value, into `hash` one pair at
/// a time, for keys that `hashed_by_method`.
///
/// Inserting them all in one call is not safe for such keys. Ruby sizes
/// the table once for the whole call and then writes each entry without
/// looking at the size again, calling the key's `hash` before each. If
/// that method is Ruby code that returns a second time, through a
/// continuation called after the Hash was completed, the entries that
/// were still to come are written past the end of the table. Setting a
/// pair by itself looks at the table again after `hash` has returned, so
/// a second return sets a key once more and nothing else.
///
/// SAFETY: as for `Converter::fill`; `hash` is an unfrozen Hash that the
/// caller has put where the GC finds it.
unsafe fn insert_each(hash: VALUE, pairs: &[VALUE], cx: &Cx<'_>) {
    for &[key, value] in pairs.as_chunks::<2>().0 {
        ffi::hash_aset(hash, key, value);
        // Hashing the key has run Ruby code.
        cx.returned();
    }
}

/// Maps to Hashes, each key converted by its own type. A key that a map
/// holds twice keeps the value that comes last, as it would in a Hash
/// literal. So do two keys that the file tells apart and a Hash does not:
/// 0.0 and -0.0 are different keys of a Parquet map and `eql?` in Ruby,
/// and a map that holds both becomes a Hash of one entry, with the key
/// that came first and the value that came last. `None` means `arr` is
/// not a `MapArray` covering the range.
///
/// SAFETY: as for `Converter::fill`.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
pub(super) unsafe fn fill_map(
    key: &Converter,
    value: &Converter,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let arr = arr.as_map_opt()?;
    let offsets = arr.value_offsets().get(start..=start.checked_add(len)?)?;
    let [keys, values] = arr.entries().columns() else {
        return None;
    };
    let (keys, values) = (keys.as_ref(), values.as_ref());
    let bound = keys.len().min(values.len());
    let nulls = nulls(arr);
    let by_method = hashed_by_method(key);
    // A pair takes two slots, and a chunk has to hold one pair at least.
    let room = (chunk_in_use() / 2).max(1);
    let mut chunk = [ffi::NIL; CHUNK];
    let mut slots = out.iter_mut().step_by(stride);
    let mut at = 0;
    while at < len {
        let rest = offsets.get(at..)?;
        match span(rest, bound, room) {
            Span::Broken => {
                cx.fail(BAD_SPAN);
                *slots.next()? = ffi::NIL;
                at += 1;
            }
            Span::Long { from, to } => {
                let slot = slots.next()?;
                if is_null(nulls, start + at) {
                    *slot = ffi::NIL;
                } else {
                    let hash = ffi::hash_new(to - from);
                    // As for a long list: rooted before it is filled.
                    *slot = hash;
                    let mut next = from;
                    while next < to {
                        let count = (to - next).min(room);
                        let pairs = chunk.get_mut(..2 * count)?;
                        key.fill(keys, next, count, pairs, 2, cx);
                        value.fill(values, next, count, pairs.get_mut(1..)?, 2, cx);
                        if by_method {
                            insert_each(hash, pairs, cx);
                        } else {
                            ffi::hash_insert_pairs(hash, pairs);
                        }
                        next += count;
                    }
                }
                at += 1;
            }
            Span::Run { cells, from, to } => {
                if to > from {
                    let pairs = chunk.get_mut(..2 * (to - from))?;
                    key.fill(keys, from, to - from, pairs, 2, cx);
                    value.fill(values, from, to - from, pairs.get_mut(1..)?, 2, cx);
                }
                for (index, pair) in rest.windows(2).take(cells).enumerate() {
                    let slot = slots.next()?;
                    if is_null(nulls, start + at + index) {
                        *slot = ffi::NIL;
                        continue;
                    }
                    let pairs = part(&chunk, pair, from, 2)?;
                    if by_method {
                        let hash = ffi::hash_new(pairs.len() / 2);
                        // As for a long map: rooted before it is filled,
                        // and the offsets read next belong to the batch,
                        // which `insert_each` makes sure is still there.
                        *slot = hash;
                        insert_each(hash, pairs, cx);
                    } else {
                        *slot = ffi::hash_from_pairs(pairs);
                    }
                }
                at += cells;
            }
        }
    }
    Some(())
}

/// Structs to Hashes keyed by field name, in field order. `members` pairs
/// each field's key, a String the cursor pins, with its converter. `None`
/// means `arr` is not a `StructArray` covering the range.
///
/// SAFETY: as for `Converter::fill`.
#[inline(never)]
pub(super) unsafe fn fill_struct(
    members: &[(VALUE, Converter)],
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let arr = arr.as_struct_opt()?;
    // Arrow slices the fields of a struct array along with it, so cell
    // `i` of the struct is cell `i` of each of these.
    let columns = arr.columns();
    if columns.len() != members.len() {
        cx.fail(WRONG_MEMBERS);
        return None;
    }
    let nulls = nulls(arr);
    let room = chunk_in_use();
    let mut chunk = [ffi::NIL; CHUNK];
    let width = 2 * members.len();
    // A struct with no fields has no slots to divide the chunk by.
    let Some(per_run) = room.checked_div(width).filter(|&rows| rows > 0) else {
        return fill_wide_struct(
            members, columns, nulls, start, len, out, stride, cx, &mut chunk, room,
        );
    };
    // As for the rows of a scan: keys in the even slots of each struct,
    // laid down once, and values in the odd ones.
    for pairs in chunk.chunks_exact_mut(width).take(per_run.min(len)) {
        for (slot, (key, _)) in pairs.iter_mut().step_by(2).zip(members) {
            *slot = *key;
        }
    }
    let mut slots = out.iter_mut().step_by(stride);
    let mut done = 0;
    while done < len {
        let count = (len - done).min(per_run);
        for (position, ((_, conv), column)) in members.iter().zip(columns).enumerate() {
            let cells = chunk.get_mut(2 * position + 1..)?;
            conv.fill(column.as_ref(), start + done, count, cells, width, cx);
        }
        for (index, pairs) in chunk.chunks_exact(width).take(count).enumerate() {
            *slots.next()? = if is_null(nulls, start + done + index) {
                ffi::NIL
            } else {
                ffi::hash_from_pairs(pairs)
            };
        }
        done += count;
    }
    Some(())
}

/// Structs with more fields than a chunk has room for the pairs of. Their
/// Hashes are created first, straight into `out`, and then filled a field
/// at a time, so that a field still costs one `fill` per run of structs.
///
/// SAFETY: as for `Converter::fill`.
#[allow(clippy::too_many_arguments)]
unsafe fn fill_wide_struct(
    members: &[(VALUE, Converter)],
    columns: &[arrow_array::ArrayRef],
    nulls: Option<&NullBuffer>,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
    chunk: &mut [VALUE; CHUNK],
    room: usize,
) -> Option<()> {
    let mut done = 0;
    while done < len {
        let count = (len - done).min(room);
        let cells = chunk.get_mut(..count)?;
        let slots = out.iter_mut().step_by(stride).skip(done).take(count);
        for (index, slot) in slots.enumerate() {
            *slot = if is_null(nulls, start + done + index) {
                ffi::NIL
            } else {
                ffi::hash_new(members.len())
            };
        }
        for ((key, conv), column) in members.iter().zip(columns) {
            conv.fill(column.as_ref(), start + done, count, cells, 1, cx);
            let hashes = out.iter().step_by(stride).skip(done).take(count);
            for (&hash, &cell) in hashes.zip(cells.iter()) {
                // A null struct has no Hash to put the cell in.
                if hash != ffi::NIL {
                    ffi::hash_aset(hash, *key, cell);
                }
            }
        }
        done += count;
    }
    Some(())
}
