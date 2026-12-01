//! Strings and binary, and the values of a fixed number of bytes: those
//! of a fixed_binary column, and UUIDs.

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

/// How many characters a UUID is written in, and how many bytes it is.
const UUID_TEXT: usize = 36;
const UUID_BYTES: usize = 16;

/// The loop of a column whose values have `width` bytes each: a
/// fixed_binary column, which takes a String of exactly that many bytes,
/// as they are and whatever it says its encoding is, or a column of UUIDs
/// (`uuid`), which takes one as the reader gives it: a String of its 36
/// characters, and keeps the 16 bytes they stand for.
///
/// A null takes the place of a value, as zeros: a row is `width` bytes,
/// whatever it holds.
///
/// The room for a value is asked for in a way that can be refused, and
/// no call into Ruby is made between reading where a String has its bytes
/// and copying them. The loop ends early, and says so, after the row that
/// brings the bytes of the column since the last hand-off to
/// `column_bytes`, like a column of strings: values of megabytes each
/// are handed off a few at a time.
///
/// SAFETY: as for `fill` in the parent module.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub(super) unsafe fn fill_fixed<S: Source>(
    data: &mut Vec<u8>,
    width: usize,
    validity: &mut Option<Vec<u8>>,
    nulls: &mut usize,
    source: &S,
    column: usize,
    rows: usize,
    trace: *mut Trace,
    column_bytes: usize,
    uuid: bool,
) -> Result<Filled, Bad> {
    let whole = width > 0 && data.len().is_multiple_of(width) && (!uuid || width == UUID_BYTES);
    let start = if whole { data.len() / width } else { 0 };
    let roomy = whole
        && validity
            .as_ref()
            .is_none_or(|marks| marks.len() == start && marks.capacity() - start >= rows);
    if !roomy {
        return Err(Bad {
            row: 0,
            column,
            what: What::Mismatch,
            value: ffi::NIL,
        });
    }
    let marks = validity.as_mut().map(|marks| marks.as_mut_ptr().add(start));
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
        let held = data.len();
        // What is wrong with a value is found before room is asked for
        // it, and where a String has its bytes is read once the room is
        // there: nothing of Ruby is called in between.
        let read = if cell == ffi::NIL {
            if marks.is_none() {
                Err(What::Nil)
            } else if !room(data, width) {
                Err(What::NoMemory(width))
            } else {
                data.as_mut_ptr().add(held).write_bytes(0, width);
                absent += 1;
                Ok(0)
            }
        } else if uuid {
            match uuid_value(cell) {
                Ok(_) if !room(data, width) => Err(What::NoMemory(width)),
                Ok(value) => {
                    data.as_mut_ptr()
                        .add(held)
                        .cast::<[u8; UUID_BYTES]>()
                        .write_unaligned(value);
                    Ok(1)
                }
                Err(what) => Err(what),
            }
        } else if !ffi::is_string(cell) {
            Err(What::Class)
        } else if Bytes::of(cell).len() != width {
            Err(What::Range)
        } else if !room(data, width) {
            Err(What::NoMemory(width))
        } else {
            Bytes::of(cell).copy_to(data.as_mut_ptr().add(held));
            Ok(1)
        };
        let valid = match read {
            Ok(valid) => valid,
            Err(what) => {
                refused = Some((column, what, cell));
                break;
            }
        };
        data.set_len(held + width);
        if let Some(marks) = marks {
            marks.add(done).write(valid);
        }
        done += 1;
        if data.len() >= column_bytes {
            full = true;
            break;
        }
    }
    if let Some(marks) = validity {
        marks.set_len(start + done);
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

/// Whether `data` has room for `more` bytes, which is asked for here if
/// it is not there, in a way that can be refused. Mostly it is there:
/// `ColumnBuilder::reserve` has made room for the rows of a chunk, unless
/// their values are long.
#[inline(always)]
fn room(data: &mut Vec<u8>, more: usize) -> bool {
    data.capacity() - data.len() >= more || data.try_reserve(more).is_ok()
}

/// What a character of a UUID stands for: its four bits if it is a
/// hexadecimal digit of either case, and `NO_DIGIT` otherwise.
const NO_DIGIT: u8 = 0xff;

const DIGITS: [u8; 256] = {
    let mut digits = [NO_DIGIT; 256];
    let mut value = 0;
    while value < 16 {
        digits[b"0123456789abcdef"[value] as usize] = value as u8;
        digits[b"0123456789ABCDEF"[value] as usize] = value as u8;
        value += 1;
    }
    digits
};

/// Where the 16 bytes of a UUID begin in its 36 characters: two digits
/// each, in five groups with a hyphen between them.
const UUID_PLACES: [usize; UUID_BYTES] =
    [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
const UUID_HYPHENS: [usize; 4] = [8, 13, 18, 23];

/// The 16 bytes of the UUID that `cell` is the text of, or why it is
/// none: `cell` is a String of 36 characters, 32 hexadecimal digits of
/// either case in groups of 8, 4, 4, 4 and 12 with a hyphen between them,
/// which is how the reader gives a UUID, and no other way of writing one.
/// The characters are ASCII, in an encoding that ASCII is part of: the
/// same bytes in UTF-16 are eighteen other characters.
///
/// SAFETY: GVL held; `cell` is an immediate or an object that is alive.
#[inline(always)]
unsafe fn uuid_value(cell: VALUE) -> Result<[u8; UUID_BYTES], What> {
    if !ffi::is_string(cell) {
        return Err(What::Class);
    }
    let bytes = Bytes::of(cell);
    if bytes.len() != UUID_TEXT {
        return Err(What::Range);
    }
    // Read where they are, with no call into Ruby before the last of
    // them is: what Ruby is asked below it answers from the String.
    let text = bytes.as_ptr().cast::<[u8; UUID_TEXT]>().read_unaligned();
    // What the character at a place stands for; every place asked for is
    // one of the 36.
    let digit = |at: usize| {
        let character = text.get(at).copied().unwrap_or(0);
        DIGITS
            .get(usize::from(character))
            .copied()
            .unwrap_or(NO_DIGIT)
    };
    let mut wrong = 0u8;
    for at in UUID_HYPHENS {
        wrong |= text.get(at).copied().unwrap_or(0) ^ b'-';
    }
    let mut value = [0u8; UUID_BYTES];
    for (byte, at) in value.iter_mut().zip(UUID_PLACES) {
        let (high, low) = (digit(at), digit(at + 1));
        // `NO_DIGIT` has bits that no digit has.
        wrong |= (high | low) & 0xf0;
        *byte = (high << 4) | (low & 0x0f);
    }
    if wrong != 0 || !ffi::is_ascii_text(cell) {
        return Err(What::Range);
    }
    Ok(value)
}

/// What is wrong with `value`, a String that is not the text of a UUID,
/// for the message of a RangeError.
pub(super) fn not_uuid(ruby: &Ruby, value: VALUE) -> String {
    const FORM: &str = "the 36 characters of a UUID, 32 hexadecimal digits in groups of 8, 4, 4, \
                        4 and 12, as in \"550e8400-e29b-41d4-a716-446655440000\"";
    // SAFETY: the value is on the stack of the call that appends.
    let (string, ascii) = unsafe {
        if !ffi::is_string(value) {
            return format!("a value that is not {FORM}");
        }
        (value, ffi::is_ascii_text(value))
    };
    if ascii {
        format!("a String of {} bytes that is not {FORM}", length(string))
    } else {
        format!(
            "a String in {} that is not ASCII text; a uuid column takes {FORM}",
            ffi::encoding_name(ruby, string)
        )
    }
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
