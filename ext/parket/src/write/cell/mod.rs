//! One Ruby value into a column builder: a reader for each kind of column,
//! and `Bad`, a value that was refused, as plain data until the protect
//! around the conversion has returned.

mod bytes;
mod decimal;
mod num;
mod temporal;

use magnus::{Error, Ruby};

use crate::{
    error,
    ffi::{self, Slots, VALUE},
};

use super::{
    column::{ColumnBuilder, Values},
    schema::{ColumnSpec, Kind},
};

/// Why a value, or a row, was refused.
#[derive(Clone, Copy, Debug)]
pub(crate) enum What {
    /// `nil` for a column that is not nullable.
    Nil,
    /// A value of a class the column does not take.
    Class,
    /// A number the column's type cannot hold.
    Range,
    /// An Integer for a float column that no float of the column is.
    Inexact,
    /// A String that is not UTF-8 text.
    Encoding,
    /// A value of more bytes than a value may have.
    TooLong,
    /// No memory for a value of this many bytes.
    NoMemory(usize),
    /// A row that is no Array.
    NotARow,
    /// A row of this many values, which is not one per column.
    Arity(usize),
    /// An Array of rows, of values or of columns that was changed while
    /// it was being appended, and no longer has the slot being read.
    Changed,
    /// A column whose reader and builder do not go together. Nothing
    /// makes such a column; it is here so that nothing has to panic if
    /// something ever does.
    Mismatch,
    /// A byte of a buffer of booleans that is neither 0 nor 1.
    BooleanByte(u8),
    /// A buffer whose bytes are no longer those it had when the append
    /// began: fewer, or not a String's at all.
    Buffer,
}

/// The column a `Bad` names when the fault is that of the whole row.
pub(crate) const NO_COLUMN: usize = usize::MAX;

/// A value that was refused, as plain data: nothing is raised where the
/// values are converted, which may be inside a protect.
///
/// `value` is what was refused. It is a raw VALUE in a struct that lives
/// on the machine stack of the call that appends, which keeps it alive
/// and in place until the message is made.
#[derive(Clone, Copy)]
pub(crate) struct Bad {
    /// The row, counted from the first row of the chunk being converted.
    pub(crate) row: usize,
    pub(crate) column: usize,
    pub(crate) what: What,
    pub(crate) value: VALUE,
}

/// Where the cells of the rows being converted come from: an Array of
/// rows, one row, or an Array of columns.
pub(crate) trait Source {
    /// The cell of row `row`, counted from the first row of the chunk, in
    /// column `column`; or why there is none, and the value at fault.
    ///
    /// The Arrays are looked at anew for every cell: no pointer into one
    /// is kept across a call that could run Ruby code, and an Array that
    /// has shrunk meanwhile reads as a fault, not as memory.
    ///
    /// SAFETY: GVL held.
    unsafe fn cell(&self, row: usize, column: usize) -> Result<VALUE, (What, VALUE)>;

    /// The values of column `column` as packed bytes, if that is how the
    /// column was given: it then has no cells, and its rows are copied
    /// from here.
    ///
    /// SAFETY: GVL held.
    #[inline(always)]
    unsafe fn packed(&self, _column: usize) -> Option<Packed> {
        None
    }
}

/// A column that was given as a `Parket::Buffer`: its two Strings, and
/// the first of its rows that the chunk being converted starts with.
///
/// The Strings are raw VALUEs in a struct on the machine stack of the
/// call that appends, read from an Array that holds them for the length
/// of the call. Where their bytes are is looked up at each copy.
#[derive(Clone, Copy)]
pub(crate) struct Packed {
    /// The values: `Parket::Buffer#to_s`.
    pub(crate) data: VALUE,
    /// The validity bitmap, or `nil`: `Parket::Buffer#validity`.
    pub(crate) validity: VALUE,
    pub(crate) start: usize,
}

/// The cell of column `column` in `row`, which has to be an Array of
/// `width` values.
///
/// SAFETY: GVL held; `row` is an immediate or an object that is alive.
#[inline(always)]
pub(crate) unsafe fn cell_of_row(
    row: VALUE,
    width: usize,
    column: usize,
) -> Result<VALUE, (What, VALUE)> {
    if !ffi::is_array(row) {
        return Err((What::NotARow, row));
    }
    let slots = Slots::of(row);
    if slots.len() != width {
        return Err((What::Arity(slots.len()), row));
    }
    slots.get(column).ok_or((What::Changed, row))
}

/// How the values of a column are read: one per kind of column the
/// writer takes values for.
#[derive(Clone, Copy)]
pub(crate) enum Reader {
    Boolean,
    /// An Integer from `low` to `high`, kept in 32 bits. For uint32 these
    /// are the bits of the unsigned value, as Parquet stores it.
    Int32 {
        low: i64,
        high: i64,
    },
    Int64,
    /// An Integer from 0 to 2^64 - 1, kept as the bits of it.
    UInt64,
    Float32,
    Float64,
    String,
    Binary,
    /// No value is read for the column: its values come packed, in a
    /// `Parket::Buffer`, or not at all. Only a test or a benchmark opens
    /// such a column; see `engine::Limits::buffers_only`.
    Unread,
}

impl Reader {
    /// The reader of a column of `kind`; `None` for a kind this writer
    /// takes no values for.
    pub(crate) fn of(kind: Kind) -> Option<Self> {
        let within = |low: i64, high: i64| Some(Self::Int32 { low, high });
        match kind {
            Kind::Boolean => Some(Self::Boolean),
            Kind::Int8 => within(i64::from(i8::MIN), i64::from(i8::MAX)),
            Kind::Int16 => within(i64::from(i16::MIN), i64::from(i16::MAX)),
            Kind::Int32 => within(i64::from(i32::MIN), i64::from(i32::MAX)),
            Kind::UInt8 => within(0, i64::from(u8::MAX)),
            Kind::UInt16 => within(0, i64::from(u16::MAX)),
            Kind::UInt32 => within(0, i64::from(u32::MAX)),
            Kind::Int64 => Some(Self::Int64),
            Kind::UInt64 => Some(Self::UInt64),
            Kind::Float32 => Some(Self::Float32),
            Kind::Float64 => Some(Self::Float64),
            Kind::String => Some(Self::String),
            Kind::Binary => Some(Self::Binary),
            Kind::Date
            | Kind::Timestamp { .. }
            | Kind::Time(_)
            | Kind::Decimal { .. }
            | Kind::Uuid
            | Kind::FixedBinary(_) => None,
        }
    }

    /// What the column takes, for the message about a value of another
    /// class.
    fn expected(self) -> &'static str {
        match self {
            Self::Boolean => "true or false",
            Self::Int32 { .. } | Self::Int64 | Self::UInt64 => "an Integer",
            Self::Float32 | Self::Float64 => "a Float or an Integer",
            Self::String => "a String or a Symbol",
            Self::Binary => "a String",
            Self::Unread => "the column as a Parket::Buffer",
        }
    }
}

/// How far a column got with the rows it was asked to convert.
#[derive(Clone, Copy)]
pub(crate) struct Filled {
    /// The rows that were converted, from the first of the chunk.
    pub(crate) rows: usize,
    /// Whether the last of them brought the bytes of the column to the
    /// size at which a hand-off is due; the rows after it were left.
    pub(crate) full: bool,
}

/// Converts the cells of column `column` in the first `rows` rows of
/// `source` and appends them to `builder`: one loop for the kind of the
/// column. On a refused value the builder holds the rows before it.
///
/// It neither panics nor owns anything with a destructor, and so may run
/// inside a protect: the room for fixed-width values and for validity
/// was made by `ColumnBuilder::reserve`, and the bytes of strings are
/// asked for in a way that can be refused.
///
/// SAFETY: GVL held; `ColumnBuilder::reserve` was called for `rows` rows
/// since anything was appended.
pub(crate) unsafe fn fill<S: Source>(
    reader: Reader,
    builder: &mut ColumnBuilder,
    source: &S,
    column: usize,
    rows: usize,
    column_bytes: usize,
) -> Result<Filled, Bad> {
    let validity = &mut builder.validity;
    let nulls = &mut builder.nulls;
    match (reader, &mut builder.values) {
        (Reader::Boolean, Values::Bool(values)) => {
            fixed(values, validity, nulls, source, column, rows, 0, |value| {
                num::boolean(value)
            })
        }
        (Reader::Int32 { low, high }, Values::I32(values)) => {
            fixed(values, validity, nulls, source, column, rows, 0, |value| {
                num::int32(value, low, high)
            })
        }
        (Reader::Int64, Values::I64(values)) => {
            fixed(values, validity, nulls, source, column, rows, 0, |value| {
                num::int64(value)
            })
        }
        (Reader::UInt64, Values::I64(values)) => {
            fixed(values, validity, nulls, source, column, rows, 0, |value| {
                num::uint64(value)
            })
        }
        (Reader::Float32, Values::F32(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            0.0,
            |value| num::float32(value),
        ),
        (Reader::Float64, Values::F64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            0.0,
            |value| num::float64(value),
        ),
        (Reader::String, Values::Bytes { offsets, data }) => bytes::fill(
            offsets,
            data,
            validity,
            nulls,
            source,
            column,
            rows,
            column_bytes,
            true,
        ),
        (Reader::Binary, Values::Bytes { offsets, data }) => bytes::fill(
            offsets,
            data,
            validity,
            nulls,
            source,
            column,
            rows,
            column_bytes,
            false,
        ),
        // The first cell is refused, as a value of a class the column
        // does not take: there is none it does.
        (Reader::Unread, _) => Err(match source.cell(0, column) {
            Ok(cell) => Bad {
                row: 0,
                column,
                what: What::Class,
                value: cell,
            },
            Err((what, value)) => Bad {
                row: 0,
                column: NO_COLUMN,
                what,
                value,
            },
        }),
        _ => Err(Bad {
            row: 0,
            column,
            what: What::Mismatch,
            value: ffi::NIL,
        }),
    }
}

/// The loop of a column of fixed-width values: `read` is the reader of
/// one cell, and `null` what a null is stored as.
///
/// The values go where the vector has room and the vector is told its
/// new length afterwards, so that nothing in the loop can grow it.
///
/// A nil is found by a test of its own, before the reader, which the
/// processor guesses wrong for a column with nils scattered through it:
/// three numeric columns took 11.4 ns per row with a fifth of the cells
/// nil at random, against 7.8 ns without. A loop that reads every cell
/// as "a value held the common way, or nil" and chooses between the two
/// without a jump was tried, and was slower for both: 13.7 and 9.6 ns.
///
/// SAFETY: as for `fill`.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn fixed<T: Copy, S: Source>(
    values: &mut Vec<T>,
    validity: &mut Option<Vec<u8>>,
    nulls: &mut usize,
    source: &S,
    column: usize,
    rows: usize,
    null: T,
    read: impl Fn(VALUE) -> Result<T, What>,
) -> Result<Filled, Bad> {
    let start = values.len();
    let roomy = values.capacity() - start >= rows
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
    let target = values.as_mut_ptr().add(start);
    let marks = validity.as_mut().map(|marks| marks.as_mut_ptr().add(start));
    let mut refused = None;
    let mut absent = 0;
    let mut done = 0;
    while done < rows {
        let (value, valid) = match source.cell(done, column) {
            Ok(cell) if cell == ffi::NIL => {
                if marks.is_none() {
                    refused = Some((column, What::Nil, cell));
                    break;
                }
                absent += 1;
                (null, 0)
            }
            Ok(cell) => match read(cell) {
                Ok(value) => (value, 1),
                Err(what) => {
                    refused = Some((column, what, cell));
                    break;
                }
            },
            Err((what, value)) => {
                refused = Some((NO_COLUMN, what, value));
                break;
            }
        };
        target.add(done).write(value);
        if let Some(marks) = marks {
            marks.add(done).write(valid);
        }
        done += 1;
    }
    values.set_len(start + done);
    if let Some(marks) = validity {
        marks.set_len(start + done);
    }
    *nulls += absent;
    match refused {
        None => Ok(Filled {
            rows: done,
            full: false,
        }),
        Some((column, what, value)) => Err(Bad {
            row: done,
            column,
            what,
            value,
        }),
    }
}

/// The most characters of a number that a message quotes.
const QUOTED_DIGITS: usize = 40;

/// `number` as a message quotes it: all of it, or its first characters
/// and how many digits it has.
fn quoted(number: &str) -> String {
    if number.len() <= QUOTED_DIGITS {
        return number.to_owned();
    }
    let digits = number.bytes().filter(u8::is_ascii_digit).count();
    let shown: String = number.chars().take(QUOTED_DIGITS).collect();
    format!("{shown}… ({digits} digits)")
}

/// The most bytes a single value may have.
pub(crate) const MOST_VALUE_BYTES: usize = 1 << 30;

impl Bad {
    /// The exception for this value: a TypeError, RangeError,
    /// EncodingError or ArgumentError that is also a `Parket::RowError`.
    ///
    /// `first` is the row of the file that row 0 of the chunk is, `width`
    /// the number of columns, `column` what is known of the column at
    /// fault, and `name` its name as a String, or `nil` if the fault is
    /// that of the row.
    ///
    /// The message is made of what Rust knows of the value: the name of
    /// its class, and its digits if it is a number. No method of the
    /// value is called for it.
    pub(crate) fn error(
        &self,
        ruby: &Ruby,
        first: u64,
        width: usize,
        column: Option<(&ColumnSpec, Reader)>,
        name: VALUE,
    ) -> Error {
        let row = first.saturating_add(self.row as u64);
        let described = ffi::describe(ruby, self.value);
        // The value as what it is ("Integer 300", "String"), and as the
        // number it is ("300").
        let (got, number) = match (&described.number, described.digits) {
            (Some(number), _) => {
                let number = quoted(number);
                (format!("{} {number}", described.class), number)
            }
            (None, Some(digits)) => (
                format!("{} of about {digits} digits", described.class),
                format!("an Integer of about {digits} digits"),
            ),
            (None, None) => (described.class.clone(), described.class.clone()),
        };
        let Some((spec, reader)) = column else {
            let (class, what) = match self.what {
                What::Arity(values) => (
                    ruby.exception_arg_error(),
                    format!("{values} values for {width} columns"),
                ),
                // SAFETY: the value is on the caller's stack, and alive.
                What::NotARow if unsafe { ffi::is_hash(self.value) } => (
                    ruby.exception_type_error(),
                    format!(
                        "expected an Array of {width} values, got a Hash; this writer takes a \
                         row as an Array of its values in the order of the schema"
                    ),
                ),
                What::NotARow => (
                    ruby.exception_type_error(),
                    format!("expected an Array of {width} values, got {got}"),
                ),
                _ => (
                    ruby.exception_arg_error(),
                    "the Array it was read from was changed during the append".to_owned(),
                ),
            };
            let message = format!("row {row}: {what}");
            return error::row_error(ruby, class, &message, row, ffi::NIL);
        };
        let kind = spec.kind;
        let (class, what) = match self.what {
            What::Nil => (
                ruby.exception_type_error(),
                "nil in a column that is not nullable".to_owned(),
            ),
            What::Class => (
                ruby.exception_type_error(),
                format!("expected {}, got {got}", reader.expected()),
            ),
            What::Range => (
                ruby.exception_range_error(),
                format!("{number} is out of range for {kind}"),
            ),
            What::Inexact => (
                ruby.exception_range_error(),
                format!(
                    "{number} cannot be stored exactly: {kind} holds every Integer up to 2**{}",
                    if matches!(reader, Reader::Float32) {
                        num::FLOAT32_DIGITS
                    } else {
                        num::FLOAT64_DIGITS
                    }
                ),
            ),
            What::Encoding => (
                ruby.exception_encoding_error(),
                bytes::not_text(ruby, self.value),
            ),
            What::TooLong => (
                ruby.exception_range_error(),
                format!(
                    "a value of {} bytes, and the most a value can have is {MOST_VALUE_BYTES}",
                    bytes::length(self.value)
                ),
            ),
            What::NoMemory(bytes) => {
                // Not a fault of the value, and so no RowError.
                return Error::new(
                    ruby.exception_no_mem_error(),
                    format!("failed to allocate {bytes} bytes for a value"),
                );
            }
            What::BooleanByte(byte) => (
                ruby.exception_range_error(),
                format!("a byte of {byte} in a buffer of booleans, which holds 0 for false and 1 for true"),
            ),
            What::Buffer => (
                ruby.exception_arg_error(),
                "the buffer it was read from was changed during the append".to_owned(),
            ),
            What::NotARow | What::Arity(_) | What::Changed | What::Mismatch => (
                ruby.exception_arg_error(),
                "the Array it was read from was changed during the append".to_owned(),
            ),
        };
        let message = format!(
            "row {row}, column {:?} ({}): {what}",
            spec.name,
            spec.type_text()
        );
        error::row_error(ruby, class, &message, row, name)
    }
}
