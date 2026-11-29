//! Strings, binary, fixed-size binary and UUID.

use std::{
    cell::RefCell,
    fmt,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use arrow_array::{
    cast::AsArray,
    types::{ByteArrayType, Int32Type},
    Array, ArrayRef, StringArray,
};
use magnus::{function, prelude::*, Error, RModule, Ruby};

use super::{is_valid, nulls, starts_inside_character, Cx, BAD_OFFSET, SPLIT_UTF8};
use crate::ffi::{self, VALUE};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: with a few slots,
    // the dictionaries of the fixtures reach past the end of the cache.
    module
        .singleton_class()?
        .define_private_method("_dictionary_cache", function!(set_cache_slots, 1))?;
    Ok(())
}

/// The most dictionary values a scan keeps the Strings of, per column.
///
/// A String that is kept is alive until the scan leaves its dictionary
/// behind, which a caller who reads row by row and keeps nothing does not
/// expect of one value in a million. This many is 512 KiB of slots and a
/// few megabytes of Strings at most. The values of a larger dictionary
/// that come after these are made anew for every cell, as all the values
/// of a column without a dictionary are.
const CACHE_SLOTS: usize = 1 << 16;

/// How many values a cache may hold: `CACHE_SLOTS`, unless a test asked
/// for fewer.
static CACHE_IN_USE: AtomicUsize = AtomicUsize::new(CACHE_SLOTS);

/// Sets how many dictionary values later scans keep the Strings of, at
/// most `CACHE_SLOTS`, and returns the previous setting.
fn set_cache_slots(slots: usize) -> usize {
    CACHE_IN_USE.swap(slots.min(CACHE_SLOTS), Ordering::Relaxed)
}

const BAD_KEY: &str = "a decoded dictionary column has keys outside its dictionary";

/// The Strings of the dictionary a column is being read from: one per
/// value, made when a cell first needs it. A column of five values in two
/// million rows then costs five Strings, and reading a cell is reading a
/// slot.
pub(crate) struct DictCache {
    /// The dictionary the Strings in `strings` were made from; `None`
    /// before the first batch and after the scan. Holding it is what
    /// makes "the same dictionary" a safe question: an address is used
    /// again once its array is freed, a held array's is not.
    values: RefCell<Option<ArrayRef>>,
    /// A Ruby Array with a slot for each of the first values of the
    /// dictionary: the String for that value, or `nil` until a cell asks
    /// for it. This is a copy of a VALUE that the scan's cursor pins,
    /// which keeps the Array alive and in place; the Strings live in the
    /// Array and nowhere in Rust memory. `nil` in a converter that was
    /// only built to see whether the column can be read.
    strings: VALUE,
}

impl fmt::Debug for DictCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the dictionary itself, which may run to megabytes.
        let held = self.values.try_borrow().map(|values| values.is_some());
        f.debug_struct("DictCache").field("held", &held).finish()
    }
}

impl DictCache {
    /// `strings` is an empty Array that the caller keeps alive and in
    /// place for as long as the cache is used, or `nil` for a cache that
    /// keeps nothing.
    pub(super) fn new(strings: VALUE) -> Self {
        Self {
            values: RefCell::new(None),
            strings,
        }
    }

    /// Lets go of the dictionary, which is Rust memory that the GC knows
    /// nothing about and so would not hurry to free.
    pub(super) fn release(&self) {
        if let Ok(mut values) = self.values.try_borrow_mut() {
            *values = None;
        }
    }

    /// Makes `strings` the cache of `dictionary`, whose values are
    /// `values`, unless it is already. `false` if there is nothing to
    /// keep Strings in; the slots are then not to be read.
    ///
    /// SAFETY: GVL held and inside a protect.
    unsafe fn adopt(&self, dictionary: &ArrayRef, values: &StringArray) -> bool {
        if self.strings == ffi::NIL {
            return false;
        }
        // Each borrow ends with its statement, so none is held across a
        // call into Ruby, and no frame that a continuation brings back
        // can find one taken.
        let held = match self.values.try_borrow() {
            Ok(held) => match held.as_ref() {
                Some(held) if Arc::ptr_eq(held, dictionary) => return true,
                Some(held) => held
                    .as_string_opt::<i32>()
                    .is_some_and(|held| same(held, values)),
                None => false,
            },
            Err(_) => return false,
        };
        if !held {
            // Before the dictionary is taken, and so in this order: the
            // call may raise, and what is left behind then must not pair
            // the Strings of one dictionary with another. An emptied
            // Array pairs with any.
            let slots = values.len().min(CACHE_IN_USE.load(Ordering::Relaxed));
            ffi::ary_reset(self.strings, slots);
        }
        match self.values.try_borrow_mut() {
            // The dictionary that was held is dropped here, between two
            // calls into Ruby and across neither.
            Ok(mut held) => *held = Some(Arc::clone(dictionary)),
            Err(_) => return false,
        }
        true
    }
}

/// Whether two dictionaries hold the same values in the same order, so
/// that the Strings made for one are the Strings of the other.
///
/// Every reader decodes the dictionary page of its column chunk for
/// itself. The pieces of one row group thus arrive with as many copies of
/// one dictionary, and the row groups of a file often repeat the same
/// few values in the same order. Telling takes one pass over bytes that
/// arrow-rs has just decompressed, checked and copied to get here.
fn same(one: &StringArray, other: &StringArray) -> bool {
    one.len() == other.len()
        && one.nulls().is_none()
        && other.nulls().is_none()
        && one.value_offsets() == other.value_offsets()
        && one.value_data() == other.value_data()
}

/// Converts `arr[start .. start + len]`, cells that are keys into a
/// dictionary of strings, to the String of each cell's value: the same
/// frozen String for every cell with the same value, for as long as the
/// batches come with the same dictionary. `None` means `arr` is not a
/// dictionary array of that kind covering the range.
///
/// arrow-rs hands out one dictionary for all the batches of a column
/// chunk, as long as every page of the chunk is dictionary-encoded, and
/// builds one per batch from the first page that is not. Either way the
/// keys are checked here: arrow-rs takes them as they are when the
/// dictionary is empty, and leaves any key at all in a null cell.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_dict(
    cache: &DictCache,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let arr = arr.as_dictionary_opt::<Int32Type>()?;
    let dictionary = arr.values();
    let values = dictionary.as_string_opt::<i32>()?;
    let keys = arr.keys();
    let picked = keys.values().get(start..start.checked_add(len)?)?;
    let offsets = values.value_offsets();
    let data = values.value_data();
    // No Parquet dictionary holds a null; one that arrow-rs built might.
    let absent = nulls(values);
    let nulls = nulls(keys);
    let kept = cache.adopt(dictionary, values);
    let mut slots = match kept {
        true => ffi::Slots::of(cache.strings),
        false => ffi::Slots::NONE,
    };
    for (index, (slot, &key)) in out.iter_mut().step_by(stride).zip(picked).enumerate() {
        if nulls.is_some_and(|nulls| !is_valid(nulls, start + index)) {
            *slot = ffi::NIL;
            continue;
        }
        // A negative key is past the end of any dictionary.
        let key = usize::try_from(key).unwrap_or(usize::MAX);
        let held = slots.get(key);
        *slot = match held {
            Some(string) if string != ffi::NIL => string,
            _ if key >= values.len() => {
                cx.fail(BAD_KEY);
                ffi::NIL
            }
            _ if absent.is_some_and(|absent| !is_valid(absent, key)) => ffi::NIL,
            _ => match value_of(offsets, data, key) {
                // Once per value of a dictionary; see `is_checked_string`.
                Some(bytes) if starts_inside_character(bytes) => {
                    cx.fail(SPLIT_UTF8);
                    ffi::NIL
                }
                Some(bytes) => {
                    let string = ffi::utf8_str(bytes);
                    if kept {
                        // Only into a slot the Array has: a value past
                        // the last slot is not kept.
                        if held.is_some() {
                            ffi::ary_store(cache.strings, key, string);
                        }
                        // The String was allocated since the slots were
                        // looked up, so they may have moved.
                        slots = ffi::Slots::of(cache.strings);
                    }
                    string
                }
                None => {
                    cx.fail(BAD_OFFSET);
                    ffi::NIL
                }
            },
        };
    }
    Some(())
}

/// The bytes of value `key` of a dictionary of strings with these offsets
/// and data, or `None` if the offsets of that value are not inside the
/// data.
fn value_of<'a>(offsets: &[i32], data: &'a [u8], key: usize) -> Option<&'a [u8]> {
    span_of(data, offsets.get(key..=key.checked_add(1)?)?)
}

/// Converts `arr[start .. start + len]`, one `cell` call per value with
/// that value's bytes. `None` means `arr` is not a `GenericByteArray<T>`
/// covering that range.
#[inline(always)]
pub(super) fn fill<T: ByteArrayType<Offset = i32>>(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
    cell: impl Fn(&[u8]) -> VALUE,
) -> Option<()> {
    let arr = arr.as_bytes_opt::<T>()?;
    // One more offset than cells: cell `i` spans `offsets[i] .. offsets[i + 1]`.
    let offsets = arr.value_offsets().get(start..=start.checked_add(len)?)?;
    let data = arr.value_data();
    let nulls = nulls(arr);
    let slots = out.iter_mut().step_by(stride);
    for (index, (slot, span)) in slots.zip(offsets.windows(2)).enumerate() {
        *slot = if nulls.is_some_and(|nulls| !is_valid(nulls, start + index)) {
            ffi::NIL
        } else if let Some(bytes) = span_of(data, span) {
            cell(bytes)
        } else {
            cx.fail(BAD_OFFSET);
            ffi::NIL
        };
    }
    Some(())
}

/// The bytes between a pair of offsets, or `None` if the pair is negative,
/// reversed, or past the end of `data`.
fn span_of<'a>(data: &'a [u8], span: &[i32]) -> Option<&'a [u8]> {
    let &[from, to] = span else { return None };
    data.get(usize::try_from(from).ok()?..usize::try_from(to).ok()?)
}

/// Converts `arr[start .. start + len]`, an array of values that are all
/// `width` bytes long, one `cell` call per value with that value's bytes.
/// `None` means `arr` is not a `FixedSizeBinaryArray` of that width
/// covering that range.
#[inline(always)]
pub(super) fn fill_fixed(
    width: usize,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cell: impl Fn(&[u8]) -> VALUE,
) -> Option<()> {
    let arr = arr.as_fixed_size_binary_opt()?;
    if arr.value_size() != width {
        return None;
    }
    // The values lie end to end, and those of a sliced array start at the
    // slice: value `i` is at `i * width`.
    let from = start.checked_mul(width)?;
    let to = start.checked_add(len)?.checked_mul(width)?;
    let data = arr.value_data().get(from..to)?;
    let nulls = nulls(arr);
    // `chunks_exact(0)` panics. Values of no bytes leave nothing to cut
    // up, and each of them is the empty slice the loop falls back on.
    let mut values = data.chunks_exact(width.max(1));
    for (index, slot) in out.iter_mut().step_by(stride).take(len).enumerate() {
        let bytes = values.next().unwrap_or(&[]);
        *slot = if nulls.is_some_and(|nulls| !is_valid(nulls, start + index)) {
            ffi::NIL
        } else {
            cell(bytes)
        };
    }
    Some(())
}

/// The 16 bytes of a UUID as a frozen UTF-8 String in the usual form:
/// lowercase hexadecimal digits in groups of 8, 4, 4, 4 and 12.
///
/// Never inlined: its buffer should take up stack only while a UUID is
/// being written, not in the frame every column is converted in.
///
/// SAFETY: GVL held and inside a protect.
#[inline(never)]
pub(super) unsafe fn uuid(bytes: &[u8]) -> VALUE {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    // The hyphens are in place from the start; the digits go around them.
    let mut text = [b'-'; 36];
    let mut slots = text.iter_mut();
    for (index, &byte) in bytes.iter().enumerate() {
        // A hyphen follows the fourth, sixth, eighth and tenth byte.
        if matches!(index, 4 | 6 | 8 | 10) {
            slots.next();
        }
        let pair = [byte >> 4, byte & 0x0f].map(|digit| DIGITS.get(usize::from(digit)).copied());
        if let ([Some(high), Some(low)], Some(first), Some(second)) =
            (pair, slots.next(), slots.next())
        {
            *first = high;
            *second = low;
        }
    }
    // ASCII, so valid UTF-8.
    ffi::utf8_str(&text)
}
