//! Arrow arrays to Ruby values. A `Converter` is chosen once per scan from
//! the Arrow type, so the per-cell loops never re-inspect the type.
//!
//! Everything below `Converter::fill` runs inside the protect of the batch
//! being emitted, and `magnus` calls a protected closure from an
//! `extern "C"` frame. A panic there cannot unwind: it aborts the process.
//! The loops therefore never index: they zip slices they obtained with
//! `get`, and anything that does not line up becomes `nil` plus a note in
//! `Cx::err`, which the driver turns into a `FormatError` once the protect
//! has returned.

mod bytes;
mod decimal;
mod nested;
mod primitive;
mod temporal;

use std::{cell::Cell, collections::HashSet};

use arrow_array::{
    cast::AsArray,
    types::{
        BinaryType, Float16Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
        Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type, Utf8Type,
    },
    Array, ArrowPrimitiveType,
};
use arrow_buffer::{bit_iterator::BitIterator, NullBuffer};
use arrow_schema::{DataType, Field, TimeUnit};
use magnus::{Error, RModule, Ruby};
use parquet::{
    basic::ConvertedType,
    schema::types::{ColumnDescPtr, ColumnDescriptor},
};

use self::bytes::DictCache;
use crate::{
    error::ScanError,
    ffi::{self, ID, VALUE},
    int96::is_int96,
    meta::{is_uuid, Leaves},
};

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    primitive::init(ruby, module)?;
    bytes::init(ruby, module)?;
    temporal::init(ruby, module)?;
    decimal::init(ruby, module)?;
    nested::init(ruby, module)?;
    Ok(())
}

/// What a column's cells become, decided once from the column's Arrow type.
#[derive(Debug)]
pub(crate) enum Converter {
    /// A column that holds nothing but nulls.
    Null,
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    Utf8,
    /// A string column whose bytes arrow-rs has not validated.
    Utf8Checked,
    /// A string column that the plan asked arrow-rs to hand over as keys
    /// into each chunk's dictionary; see `ScanPlan::build`.
    DictUtf8(DictCache),
    Binary,
    /// With the number of bytes in every value.
    FixedBinary(usize),
    /// Sixteen bytes that the file says are a UUID.
    Uuid,
    Date32,
    Time32Ms,
    Time64Us,
    Time64Ns,
    /// UTC-adjusted or not: both read as a UTC `Time`.
    Timestamp(TimeUnit),
    /// An INT96 timestamp, which reaches the converter as nanoseconds
    /// since the epoch in 128 bits; see `int96`.
    Int96,
    /// With the scale: how many of the digits follow the decimal point.
    Decimal128(i8),
    Decimal256(i8),
    /// With the converter of the elements.
    List(Box<Converter>),
    /// With the converters of the keys and of the values.
    Map(Box<Converter>, Box<Converter>),
    /// One entry per field, in field order: its key in the Hash and its
    /// converter. The key is a copy of a VALUE that the scan's cursor
    /// pins, or `nil` in a converter that was only built to see whether
    /// the column can be read.
    Struct(Vec<(VALUE, Converter)>),
}

/// How many containers a value may sit in: a list of structs of lists is
/// three. A column that nests deeper is refused when the scan is planned.
///
/// Conversion recurses once per container, and so does freeing the
/// converters, which the GC may do on any stack. `convert::nested` says
/// what a level costs. No writer comes near the limit, and a file cannot
/// go far past it: `meta::MAX_SCHEMA_DEPTH` already bounds its schema.
pub(crate) const MAX_NESTING: usize = 64;

/// What `fill` needs besides the array: the Ruby handle, a place to
/// report a batch that is not shaped as its type promises, and the Ruby
/// methods that build the values Ruby has no C API for.
pub(crate) struct Cx<'a> {
    pub(crate) ruby: &'a Ruby,
    pub(crate) err: &'a Cell<Option<&'static str>>,
    /// The cursor's count of batches installed and dropped, as it is now.
    pub(crate) live: &'a Cell<u64>,
    /// The same count when the batch being emitted was installed.
    pub(crate) epoch: u64,
    /// `Date`, and the ID of its `jd`. Both are roots for the life of the
    /// process, so these copies need no pin of their own.
    date: VALUE,
    id_jd: ID,
    /// `Kernel`, and the ID of its `BigDecimal`.
    kernel: VALUE,
    id_bigdecimal: ID,
}

/// A Ruby object that a converter needs for as long as it is used, and
/// asks whoever builds it to create and to keep.
pub(crate) enum Kept<'a> {
    /// The Hash key for a struct field of this name.
    Key(&'a str),
    /// An empty Array that no Ruby code can reach, for the Strings of a
    /// dictionary.
    Strings,
}

/// What a scan fails with when a continuation (`callcc`) re-enters it
/// after it moved on to another batch or finished. The frames the
/// continuation restores point into a batch that is gone.
pub(crate) const REENTERED: &str = "scan re-entered through a continuation after it moved on";

impl<'a> Cx<'a> {
    /// The context for emitting the batch that was installed when the
    /// cursor's count, `live`, was `epoch`. Called outside the protect:
    /// the lookups here are then out of the per-cell loops.
    pub(crate) fn new(
        ruby: &'a Ruby,
        err: &'a Cell<Option<&'static str>>,
        live: &'a Cell<u64>,
        epoch: u64,
    ) -> Self {
        let (date, id_jd) = temporal::date_jd(ruby);
        let (kernel, id_bigdecimal) = decimal::kernel_big_decimal(ruby);
        Self {
            ruby,
            err,
            live,
            epoch,
            date,
            id_jd,
            kernel,
            id_bigdecimal,
        }
    }

    /// To be called whenever a Ruby method that `fill` called has
    /// returned, before the array is touched again.
    ///
    /// A method can return twice, just as a block can: `Date.jd` and
    /// `Kernel#BigDecimal` are open to redefinition, and Ruby code that
    /// wraps one may capture a continuation. If the batch is gone by the
    /// time that is called, the loop that would go on reading the batch
    /// is left at once, for the protect of the scan.
    ///
    /// SAFETY: as for `Converter::fill`.
    unsafe fn returned(&self) {
        if self.stale() {
            ffi::raise_runtime_error(REENTERED);
        }
    }

    /// Whether the batch being emitted is no longer the cursor's batch.
    ///
    /// Asked whenever the block returns. Ruby code can return to a frame
    /// twice: a continuation captured in the block restores the machine
    /// stack, and may be called after the scan went on to its next batch
    /// or finished, when the batch these frames borrow has been freed.
    /// `epoch` is a copy on that stack and comes back with it; `live` is
    /// in the cursor and does not.
    pub(crate) fn stale(&self) -> bool {
        self.live.get() != self.epoch
    }

    /// Records the first inconsistency of a batch. `fill` cannot raise:
    /// the caller's frames own values that a longjmp would leak.
    pub(crate) fn fail(&self, what: &'static str) {
        if self.err.get().is_none() {
            self.err.set(Some(what));
        }
    }
}

const WRONG_ARRAY: &str = "a decoded column does not have the Arrow type of its schema";
const OUT_OF_RANGE: &str = "a decoded column is shorter than its batch";
pub(super) const BAD_OFFSET: &str = "a decoded string column has offsets outside its data";
const BAD_UTF8: &str = "a JSON column holds bytes that are not valid UTF-8";
pub(super) const SPLIT_UTF8: &str =
    "a string column holds a value that starts in the middle of a UTF-8 character";

impl Converter {
    /// The converter for the top-level column `field`, which is read from
    /// the Parquet leaf columns `leaves`. A type without a converter is an
    /// error that names the column, so that the caller can leave the
    /// column out and still read the rest of the file.
    ///
    /// `keep` is called for every Ruby object the converter needs: the
    /// Hash key of each struct field in the column, and an Array for a
    /// column read through its dictionaries. The VALUE it returns is
    /// copied into the converter, so it has to be one that stays alive
    /// and in place for as long as the converter is used; see
    /// `Cursor::shape`.
    pub(crate) fn build(
        field: &Field,
        leaves: &[ColumnDescPtr],
        keep: &mut dyn FnMut(Kept<'_>) -> VALUE,
    ) -> Result<Self, ScanError> {
        let mut leaves = Leaves::new([field], leaves);
        Self::build_within(field, field, &mut leaves, 0, keep)
    }

    /// Lets go of what the converter holds on to between batches, once
    /// the scan is over. Calls no Ruby.
    pub(crate) fn release(&self) {
        // Only a top-level column is read through its dictionaries, so
        // there is nothing to look for inside a container.
        if let Self::DictUtf8(cache) = self {
            cache.release();
        }
    }

    /// The converter for `field`, which is the top-level column `column`
    /// or sits inside it, in `depth` containers. `leaves` is at the first
    /// Parquet leaf of `field`, and is left past the last one.
    fn build_within(
        column: &Field,
        field: &Field,
        leaves: &mut Leaves<'_>,
        depth: usize,
        keep: &mut dyn FnMut(Kept<'_>) -> VALUE,
    ) -> Result<Self, ScanError> {
        let inside =
            |field: &Field, leaves: &mut Leaves<'_>, keep: &mut dyn FnMut(Kept<'_>) -> VALUE| {
                if depth >= MAX_NESTING {
                    return Err(ScanError::Unsupported(format!(
                        "column {:?} nests deeper than {MAX_NESTING} levels, which parket cannot \
                         read; use columns: to read the other columns",
                        column.name()
                    )));
                }
                Self::build_within(column, field, leaves, depth + 1, keep)
            };
        Ok(match field.data_type() {
            // The only list type arrow-rs derives from a Parquet schema,
            // for the standard LIST layout and the legacy ones alike.
            DataType::List(item) => Self::List(Box::new(inside(item, leaves, keep)?)),
            DataType::Map(entries, _) => {
                // Arrow wraps the two in a struct of its own, which has no
                // counterpart in the Hash a map becomes.
                let DataType::Struct(pair) = entries.data_type() else {
                    return Err(unreadable(column, field, depth));
                };
                let [keys, values] = pair.as_ref() else {
                    return Err(unreadable(column, field, depth));
                };
                // In this order: the leaves of the keys come first.
                let keys = inside(keys, leaves, keep)?;
                Self::Map(Box::new(keys), Box::new(inside(values, leaves, keep)?))
            }
            DataType::Struct(members) => {
                let mut names = HashSet::with_capacity(members.len());
                let mut built = Vec::with_capacity(members.len());
                for member in members {
                    if !names.insert(member.name().as_str()) {
                        // A Hash would keep only the last of them, and
                        // say nothing about the rest.
                        return Err(ScanError::Unsupported(format!(
                            "column {:?} has a struct with more than one field named {:?}, which \
                             a Hash cannot hold; use columns: to read the other columns",
                            column.name(),
                            member.name()
                        )));
                    }
                    // In this order: a field that cannot be read asks for
                    // no key.
                    let conv = inside(member, leaves, keep)?;
                    built.push((keep(Kept::Key(member.name())), conv));
                }
                Self::Struct(built)
            }
            // Anything else is a leaf, with a Parquet column of its own.
            _ => {
                let leaf = leaves.next();
                match field.data_type() {
                    // What the plan asks for in place of `Utf8`, and only
                    // for a top-level column whose strings arrow-rs
                    // checks. Nothing in a file can ask for it: the Arrow
                    // schema a file embeds is ignored.
                    DataType::Dictionary(key, value)
                        if depth == 0
                            && **key == DataType::Int32
                            && **value == DataType::Utf8
                            && leaf.is_some_and(is_checked_string) =>
                    {
                        Self::DictUtf8(DictCache::new(keep(Kept::Strings)))
                    }
                    _ => Self::of_leaf(field, leaf)
                        .ok_or_else(|| unreadable(column, field, depth))?,
                }
            }
        })
    }

    /// The converter for `field`, whose values are those of the Parquet
    /// column `leaf`; `None` if its type has none. Without a leaf to go
    /// by, the field is read as its Arrow type alone says.
    fn of_leaf(field: &Field, leaf: Option<&ColumnDescriptor>) -> Option<Self> {
        Some(match field.data_type() {
            // A column annotated UNKNOWN, whatever its physical type.
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Bool,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float16 => Self::Float16,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            // arrow-rs maps a JSON column to `Utf8` as well, but checks the
            // bytes only of a column whose converted type is UTF8, and in
            // a release build it assembles the array without looking. Any
            // other column is checked here, cell by cell, so that broken
            // bytes are a FormatError at the scan and not a String with a
            // broken encoding somewhere downstream.
            DataType::Utf8 if leaf.is_some_and(is_checked_string) => Self::Utf8,
            DataType::Utf8 => Self::Utf8Checked,
            DataType::Binary => Self::Binary,
            // Arrow has no UUID type of its own here: the 16 bytes of one
            // look like any others, and only the Parquet column says what
            // they are.
            DataType::FixedSizeBinary(UUID_BYTES) if leaf.is_some_and(is_uuid) => Self::Uuid,
            DataType::FixedSizeBinary(width) => Self::FixedBinary(usize::try_from(*width).ok()?),
            DataType::Date32 => Self::Date32,
            // The only units Parquet has for a time of day; arrow-rs maps
            // each to the narrowest Arrow type that holds it.
            DataType::Time32(TimeUnit::Millisecond) => Self::Time32Ms,
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us,
            DataType::Time64(TimeUnit::Nanosecond) => Self::Time64Ns,
            // Decoded twice and put together, whenever the plan finds such
            // a leaf in a selected column; see `int96`. Without a leaf to
            // go by the column is refused there, so no INT96 value is
            // read by the arm below.
            DataType::Timestamp(TimeUnit::Nanosecond, None) if leaf.is_some_and(is_int96) => {
                Self::Int96
            }
            // The zone is "UTC" or absent, since the embedded Arrow schema
            // is ignored. Either way the value counts from the epoch.
            DataType::Timestamp(unit, _) => Self::Timestamp(*unit),
            DataType::Decimal128(_, scale) => Self::Decimal128(*scale),
            DataType::Decimal256(_, scale) => Self::Decimal256(*scale),
            // An INTERVAL column, which has no Ruby value yet, and whatever
            // else arrow-rs may one day map a column to.
            _ => return None,
        })
    }

    /// Writes the cells `arr[start .. start + len]` to `out[0]`,
    /// `out[stride]`, `out[2 * stride]` and so on.
    ///
    /// SAFETY: the GVL is held; the call is inside a protect; `out` is on
    /// the machine stack, where the GC finds the fresh objects written to
    /// it; and no value with a destructor is live across the call, because
    /// an allocation here can raise, and so can the Ruby methods that
    /// build dates and decimals.
    pub(crate) unsafe fn fill(
        &self,
        arr: &dyn Array,
        start: usize,
        len: usize,
        out: &mut [VALUE],
        stride: usize,
        cx: &Cx<'_>,
    ) {
        // `step_by(0)` panics.
        let stride = stride.max(1);
        if start.checked_add(len).is_none_or(|end| end > arr.len()) {
            cx.fail(OUT_OF_RANGE);
            blank(out, len, stride);
            return;
        }
        let filled = match self {
            Self::Null => primitive::fill_null(arr, len, out, stride),
            Self::Bool => primitive::fill_bool(arr, start, len, out, stride),
            // Every value of the narrow integer types is a fixnum, so
            // their second closure is never called on a 64-bit target.
            Self::Int8 => primitive::fill_quick::<Int8Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::Int16 => primitive::fill_quick::<Int16Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::Int32 => primitive::fill_quick::<Int32Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::Int64 => {
                primitive::fill_quick::<Int64Type>(arr, start, len, out, stride, ffi::fixnum, |v| {
                    ffi::int(v)
                })
            }
            Self::UInt8 => primitive::fill_quick::<UInt8Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::UInt16 => primitive::fill_quick::<UInt16Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::UInt32 => primitive::fill_quick::<UInt32Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::fixnum(i64::from(v)),
                |v| ffi::int(i64::from(v)),
            ),
            Self::UInt64 => primitive::fill_quick::<UInt64Type>(
                arr,
                start,
                len,
                out,
                stride,
                ffi::fixnum_unsigned,
                |v| ffi::uint(v),
            ),
            // Every half-precision value is a double as it stands.
            Self::Float16 => primitive::fill_quick::<Float16Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::flonum(v.to_f64()),
                |v| ffi::float(cx.ruby, v.to_f64()),
            ),
            // Widening an f32 is exact, so 0.1f32 reads as the double
            // 0.10000000149011612 and not as a re-rounded 0.1.
            Self::Float32 => primitive::fill_quick::<Float32Type>(
                arr,
                start,
                len,
                out,
                stride,
                |v| ffi::flonum(f64::from(v)),
                |v| ffi::float(cx.ruby, f64::from(v)),
            ),
            Self::Float64 => primitive::fill_quick::<Float64Type>(
                arr,
                start,
                len,
                out,
                stride,
                ffi::flonum,
                |v| ffi::float(cx.ruby, v),
            ),
            Self::Utf8 => bytes::fill::<Utf8Type>(arr, start, len, out, stride, cx, |bytes| {
                if starts_inside_character(bytes) {
                    cx.fail(SPLIT_UTF8);
                    ffi::NIL
                } else {
                    ffi::utf8_str(bytes)
                }
            }),
            Self::Utf8Checked => {
                bytes::fill::<Utf8Type>(arr, start, len, out, stride, cx, |bytes| {
                    if std::str::from_utf8(bytes).is_ok() {
                        ffi::utf8_str(bytes)
                    } else {
                        cx.fail(BAD_UTF8);
                        ffi::NIL
                    }
                })
            }
            Self::DictUtf8(cache) => bytes::fill_dict(cache, arr, start, len, out, stride, cx),
            Self::Binary => bytes::fill::<BinaryType>(arr, start, len, out, stride, cx, |bytes| {
                ffi::binary_str(bytes)
            }),
            Self::FixedBinary(width) => {
                bytes::fill_fixed(*width, arr, start, len, out, stride, |bytes| {
                    ffi::binary_str(bytes)
                })
            }
            Self::Uuid => bytes::fill_fixed(UUID_WIDTH, arr, start, len, out, stride, |bytes| {
                bytes::uuid(bytes)
            }),
            Self::Date32 => temporal::fill_date(arr, start, len, out, stride, cx),
            Self::Time32Ms => temporal::fill_time_ms(arr, start, len, out, stride),
            Self::Time64Us => temporal::fill_time_us(arr, start, len, out, stride, cx),
            Self::Time64Ns => temporal::fill_time_ns(arr, start, len, out, stride),
            Self::Timestamp(unit) => {
                temporal::fill_timestamp(*unit, arr, start, len, out, stride, cx)
            }
            Self::Int96 => temporal::fill_int96(arr, start, len, out, stride, cx),
            Self::Decimal128(scale) => decimal::fill_128(*scale, arr, start, len, out, stride, cx),
            Self::Decimal256(scale) => decimal::fill_256(*scale, arr, start, len, out, stride, cx),
            Self::List(item) => nested::fill_list(item, arr, start, len, out, stride, cx),
            Self::Map(key, value) => nested::fill_map(key, value, arr, start, len, out, stride, cx),
            Self::Struct(members) => nested::fill_struct(members, arr, start, len, out, stride, cx),
        };
        if filled.is_none() {
            cx.fail(WRONG_ARRAY);
            blank(out, len, stride);
        }
    }
}

/// Whether arrow-rs checks that the values of the Parquet column `leaf`
/// are valid UTF-8 as it decodes them, which it does for a column whose
/// converted type is UTF8, and for no other.
///
/// What it checks is the bytes of the values it decodes in one go, laid
/// end to end. For most encodings it also checks that each value starts
/// on a character; for DELTA_LENGTH_BYTE_ARRAY pages it does not (as of
/// parquet 60.2.0), so two values that share a character between them,
/// the first bytes at the end of one and the rest at the start of the
/// next, get through. `starts_inside_character` is the half that is
/// missing, and the converter of such a column makes it for every value.
pub(crate) fn is_checked_string(leaf: &ColumnDescriptor) -> bool {
    leaf.converted_type() == ConvertedType::UTF8
}

/// Whether the first byte of `bytes` is one that only occurs after the
/// first byte of a UTF-8 character.
///
/// For values that are valid UTF-8 when laid end to end, this is all it
/// takes to know that each is valid by itself: if every value starts on
/// a character, every value also ends where the next one starts, or where
/// the bytes end, which is on a character too.
#[inline(always)]
pub(super) fn starts_inside_character(bytes: &[u8]) -> bool {
    // The continuation bytes are 0x80 to 0xBF.
    bytes.first().is_some_and(|&first| first & 0xC0 == 0x80)
}

/// How many bytes a UUID is, as Arrow counts the width of a fixed-size
/// binary type, and as a slice is measured.
const UUID_BYTES: i32 = 16;
const UUID_WIDTH: usize = 16;

/// The error for `field`, whose type has no converter: the top-level
/// column `column` itself, or something `depth` containers inside it.
fn unreadable(column: &Field, field: &Field, depth: usize) -> ScanError {
    let verb = if depth == 0 { "has" } else { "contains" };
    ScanError::Unsupported(format!(
        "column {:?} {verb} the Arrow type {}, which parket cannot read; \
         use columns: to read the other columns",
        column.name(),
        field.data_type()
    ))
}

/// Fills the slots of a range that could not be converted, so the caller
/// never reads a slot left over from an earlier chunk.
fn blank(out: &mut [VALUE], len: usize, stride: usize) {
    for slot in out.iter_mut().step_by(stride).take(len) {
        *slot = ffi::NIL;
    }
}

/// The validity bitmap of `arr`, or `None` if no cell is null, which lets
/// the caller pick a loop with no per-cell test.
fn nulls(arr: &dyn Array) -> Option<&NullBuffer> {
    arr.nulls().filter(|nulls| nulls.null_count() > 0)
}

/// Whether cell `index` holds a value. A cell past the bitmap reads as
/// null: `NullBuffer::is_valid` would panic there.
fn is_valid(nulls: &NullBuffer, index: usize) -> bool {
    index < nulls.len() && nulls.is_valid(index)
}

/// The validity bits of the cells `first .. first + len`, one after the
/// other. `None` if the bitmap does not cover them all; the caller then
/// asks cell by cell, see `is_valid`.
///
/// Asking per cell costs two bounds checks each time, and walking the
/// bits costs none: batches of three numeric columns of two million rows,
/// with a null in every fifth cell, took 22.3 ms asked per cell and
/// 16.3 ms this way.
fn validity(nulls: &NullBuffer, first: usize, len: usize) -> Option<BitIterator<'_>> {
    let end = first.checked_add(len)?;
    if end > nulls.len() {
        return None;
    }
    // `BitIterator::new` panics on a range that the bytes do not hold.
    // That the buffer holds its own bits is its invariant; it is checked
    // here all the same, because a panic in these frames cannot unwind.
    let bytes = nulls.validity();
    let from = nulls.offset().checked_add(first)?;
    let to = from.checked_add(len)?;
    (to.div_ceil(8) <= bytes.len()).then(|| BitIterator::new(bytes, from, len))
}

/// Writes one cell per element of `values`, and `nil` where `nulls` says
/// the cell is null. `first` is the array index of `values[0]`: Arrow keeps
/// a stale value in a null slot, so the bitmap alone decides.
#[inline(always)]
fn write<T: Copy>(
    values: &[T],
    nulls: Option<&NullBuffer>,
    first: usize,
    out: &mut [VALUE],
    stride: usize,
    cell: impl Fn(T) -> VALUE,
) {
    let Some(nulls) = nulls else {
        // The cells of a batch column go to consecutive slots. Stepping
        // over them by a stride of one costs a few cycles a cell, which
        // was most of what a number took to convert: an int32 took
        // 0.8 ns with it and takes 0.15 ns without.
        if stride == 1 {
            for (slot, &value) in out.iter_mut().zip(values) {
                *slot = cell(value);
            }
        } else {
            for (slot, &value) in out.iter_mut().step_by(stride).zip(values) {
                *slot = cell(value);
            }
        }
        return;
    };
    let pick = |value: T, valid: bool| if valid { cell(value) } else { ffi::NIL };
    match validity(nulls, first, values.len()) {
        Some(bits) if stride == 1 => {
            for ((slot, &value), valid) in out.iter_mut().zip(values).zip(bits) {
                *slot = pick(value, valid);
            }
        }
        Some(bits) => {
            for ((slot, &value), valid) in out.iter_mut().step_by(stride).zip(values).zip(bits) {
                *slot = pick(value, valid);
            }
        }
        None => {
            let slots = out.iter_mut().step_by(stride);
            for (index, (slot, &value)) in slots.zip(values).enumerate() {
                *slot = pick(value, is_valid(nulls, first + index));
            }
        }
    }
}

/// As `write`, for values that mostly convert without a call into Ruby:
/// `quick` is `None` for one that does not, and `cell` converts any.
///
/// With a call in it, however rarely taken, a loop is compiled one value
/// at a time. So the cells of a batch column are first converted by
/// `quick` alone, and only a chunk that holds a value `quick` has no
/// answer for is converted again, by `cell`.
#[inline(always)]
fn write_quick<T: Copy>(
    values: &[T],
    nulls: Option<&NullBuffer>,
    first: usize,
    out: &mut [VALUE],
    stride: usize,
    quick: impl Fn(T) -> Option<VALUE>,
    cell: impl Fn(T) -> VALUE,
) {
    if stride == 1 {
        // Every cell, null or not: what Arrow leaves in a null slot is a
        // stale value of the column, which converts like any other, and
        // not having to ask first keeps the loop free of branches.
        let mut all = true;
        for (slot, &value) in out.iter_mut().zip(values) {
            let made = quick(value);
            all &= made.is_some();
            // An immediate or `nil`: nothing here for the GC to find.
            *slot = made.unwrap_or(ffi::NIL);
        }
        // Then `nil` over the null cells, again without a branch: a cell
        // in five that is null at random is one the processor cannot
        // predict. The batches that `validity` describes took 16.3 ms
        // with a jump per cell and 12.3 ms without.
        let bits = nulls.map(|nulls| validity(nulls, first, values.len()));
        match (all, bits) {
            (true, None) => return,
            (true, Some(Some(bits))) => {
                for (slot, valid) in out.iter_mut().zip(bits) {
                    // All ones for a valid cell and all zeros for a null
                    // one. Written as a choice between the two, this is
                    // compiled to a jump.
                    let keep = VALUE::from(valid).wrapping_neg();
                    *slot = (*slot & keep) | (ffi::NIL & !keep);
                }
                return;
            }
            // A value that takes a call, or a bitmap that is too short:
            // the chunk is converted again, cell by cell.
            _ => {}
        }
    }
    write(values, nulls, first, out, stride, cell);
}

/// `primitive::fill` for a cell that is built by calling a Ruby method.
/// `None` means `arr` is not a `PrimitiveArray<T>` covering the range.
///
/// SAFETY: as for `Converter::fill`.
#[inline(always)]
unsafe fn called<T: ArrowPrimitiveType>(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
    cell: impl Fn(T::Native) -> VALUE,
) -> Option<()> {
    let arr = arr.as_primitive_opt::<T>()?;
    let values = arr.values().get(start..start.checked_add(len)?)?;
    let nulls = nulls(arr);
    let slots = out.iter_mut().step_by(stride);
    for (index, (slot, &value)) in slots.zip(values).enumerate() {
        *slot = if nulls.is_some_and(|nulls| !is_valid(nulls, start + index)) {
            ffi::NIL
        } else {
            let made = cell(value);
            // `values` and `nulls` belong to the batch: not to be read
            // again if the method came back after the batch was dropped.
            cx.returned();
            made
        };
    }
    Some(())
}
