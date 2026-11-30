//! Strings and binary.

use magnus::Ruby;

use crate::ffi::{self, Bytes, VALUE};

use super::{Bad, Filled, Source, Trace, What, MOST_VALUE_BYTES, NO_COLUMN};

/// The loop of a string column (`text`) or of a binary one.
///
/// A string column takes a String whose bytes are UTF-8 text as they
/// stand, and a Symbol by its name; nothing is transcoded. A binary
/// column takes the bytes of any String, and nothing else.
///
/// The bytes of a value are copied the moment they are looked at: room
/// is asked for first, in a way that can be refused, and no call into
/// Ruby is made between reading where the bytes are and copying them.
///
/// The loop ends early, and says so, after the row that brings the bytes
/// of the column since the last hand-off to `column_bytes`.
///
/// SAFETY: as for `fill` in the parent module.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub(super) unsafe fn fill<S: Source>(
    offsets: &mut Vec<i32>,
    data: &mut Vec<u8>,
    validity: &mut Option<Vec<u8>>,
    nulls: &mut usize,
    source: &S,
    column: usize,
    rows: usize,
    trace: *mut Trace,
    column_bytes: usize,
    text: bool,
) -> Result<Filled, Bad> {
    // The offsets start with a zero, so there is one more of them than
    // there are rows.
    let start = offsets.len();
    let roomy = start >= 1
        && offsets.capacity() - start >= rows
        && validity
            .as_ref()
            .is_none_or(|marks| marks.len() + 1 == start && marks.capacity() - marks.len() >= rows);
    if !roomy {
        return Err(Bad {
            row: 0,
            column,
            what: What::Mismatch,
            value: ffi::NIL,
        });
    }
    let utf8 = ffi::utf8_index();
    let ends = offsets.as_mut_ptr().add(start);
    let marks = validity
        .as_mut()
        .map(|marks| marks.as_mut_ptr().add(start - 1));
    let mut refused = None;
    let mut full = false;
    let mut absent = 0;
    let mut done = 0;
    while done < rows {
        let cell = match source.cell(done, column, trace) {
            Ok(cell) => cell,
            Err((what, value)) => {
                refused = Some((NO_COLUMN, what, value));
                break;
            }
        };
        let before = data.len();
        let valid = if cell == ffi::NIL {
            if marks.is_none() {
                refused = Some((column, What::Nil, cell));
                break;
            }
            absent += 1;
            0
        } else {
            if let Err(what) = append(data, cell, utf8, text) {
                refused = Some((column, what, cell));
                break;
            }
            1
        };
        let Ok(end) = i32::try_from(data.len()) else {
            // Not reached: a hand-off comes long before a column holds
            // two gibibytes. If it ever is, the value is not kept.
            data.set_len(before);
            refused = Some((column, What::TooLong, cell));
            break;
        };
        ends.add(done).write(end);
        if let Some(marks) = marks {
            marks.add(done).write(valid);
        }
        done += 1;
        if data.len() >= column_bytes {
            full = true;
            break;
        }
    }
    offsets.set_len(start + done);
    if let Some(marks) = validity {
        marks.set_len(start - 1 + done);
    }
    *nulls += absent;
    match refused {
        None => Ok(Filled { rows: done, full }),
        Some((column, what, value)) => Err(Bad {
            row: done,
            column,
            what,
            value,
        }),
    }
}

/// Appends the bytes of `cell` to `data`, or says why not; `data` is
/// then as it was.
///
/// SAFETY: GVL held; `cell` is an immediate or an object that is alive.
#[inline(always)]
unsafe fn append(data: &mut Vec<u8>, cell: VALUE, utf8: i32, text: bool) -> Result<(), What> {
    let string = if ffi::is_string(cell) {
        cell
    } else if text && ffi::is_symbol(cell) {
        ffi::symbol_string(cell)
    } else {
        return Err(What::Class);
    };
    if text && !ffi::is_utf8_text(string, utf8) {
        return Err(What::Encoding);
    }
    let wanted = Bytes::of(string).len();
    if wanted > MOST_VALUE_BYTES {
        return Err(What::TooLong);
    }
    if data.try_reserve(wanted).is_err() {
        return Err(What::NoMemory(wanted));
    }
    // Where the bytes are is read once the room for them is there, and
    // they are copied at once.
    let bytes = Bytes::of(string);
    if bytes.len() != wanted {
        return Err(What::Changed);
    }
    let length = data.len();
    bytes.copy_to(data.as_mut_ptr().add(length));
    data.set_len(length + wanted);
    Ok(())
}

/// The String a string column would have read `value` as.
fn string_of(value: VALUE) -> Option<VALUE> {
    // SAFETY: the value is on the stack of the call that appends.
    unsafe {
        if ffi::is_string(value) {
            Some(value)
        } else if ffi::is_symbol(value) {
            Some(ffi::symbol_string(value))
        } else {
            None
        }
    }
}

/// How many bytes `value` has, for a message.
pub(super) fn length(value: VALUE) -> usize {
    // SAFETY: as in `string_of`; the bytes are counted, not read.
    string_of(value).map_or(0, |string| unsafe { Bytes::of(string).len() })
}

/// What is wrong with the text of `value`, for the message of an
/// EncodingError.
pub(super) fn not_text(ruby: &Ruby, value: VALUE) -> String {
    let encoding = string_of(value).map(|string| ffi::encoding_name(ruby, string));
    match encoding.as_deref() {
        Some("UTF-8") => "a String that is not valid UTF-8".to_owned(),
        Some(binary @ ("ASCII-8BIT" | "BINARY")) => format!(
            "a String in {binary} with bytes that are not ASCII; a string column takes UTF-8 \
             text: call force_encoding(\"UTF-8\") if that is what the bytes are"
        ),
        Some(other) => {
            format!("a String in {other}; a string column takes UTF-8 text: call encode(\"UTF-8\")")
        }
        None => "a value that is not UTF-8 text".to_owned(),
    }
}
