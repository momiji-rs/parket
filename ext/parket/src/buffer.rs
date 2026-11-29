//! Packing for `Column#to_buffer`: fixed-width little-endian values with
//! null slots zeroed, plus the validity bitmap.
//!
//! Nothing here calls Ruby or holds a Ruby object. A column is packed with
//! the GVL released, into memory that Rust owns, and only when all of it
//! is there does the caller copy it into a Ruby String.

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{
    cast::AsArray,
    types::{
        Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
        Time32MillisecondType, Time64MicrosecondType, Time64NanosecondType,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, UInt16Type,
        UInt32Type, UInt64Type, UInt8Type,
    },
    Array, ArrowPrimitiveType,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer};
use arrow_schema::{DataType, Field, TimeUnit};
use magnus::{function, prelude::*, Error, RModule, Ruby};

use crate::error::ScanError;

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: no fixture has a
    // row group of more than a batch, so without it no test would pack a
    // row group in pieces, or a validity bitmap in pieces that do not end
    // on a byte.
    module
        .singleton_class()?
        .define_private_method("_buffer_rows", function!(set_batch_rows, 1))?;
    Ok(())
}

/// How many rows of a column are decoded before they are packed. Nobody
/// sees these batches, so the size only trades memory against decode
/// overhead: both copies of 64K values fit a second-level cache.
const BATCH_ROWS: usize = 65_536;

/// The batch size in use: `BATCH_ROWS`, unless a test asked for fewer.
static BATCH_ROWS_NOW: AtomicUsize = AtomicUsize::new(BATCH_ROWS);

/// Sets how many rows later `to_buffer` reads decode at a time, between 1
/// and `BATCH_ROWS`, and returns the previous setting.
fn set_batch_rows(rows: usize) -> usize {
    BATCH_ROWS_NOW.swap(rows.clamp(1, BATCH_ROWS), Ordering::Relaxed)
}

/// The batch size to plan a `to_buffer` read with.
pub(crate) fn batch_rows() -> usize {
    BATCH_ROWS_NOW.load(Ordering::Relaxed)
}

/// The most bytes a buffer is given room for up front. The row count comes
/// from metadata that no page has confirmed yet, so a corrupt file may
/// declare any number of rows. Room that is never written to costs only
/// address space, but there is no point in asking for terabytes of it. A
/// buffer that outgrows this doubles as it goes.
const MAX_RESERVED: usize = 1 << 30;

/// What a column is packed as, decided once from the column's Arrow type.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// One byte per value, 0 or 1. Arrow keeps one bit per value, which no
    /// consumer of a packed buffer takes as it is.
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    /// Days since 1970-01-01.
    Date32,
    /// The time of day, as a count of the column's own unit.
    Time32Ms,
    Time64Us,
    Time64Ns,
    /// The time since the epoch, as a count of the column's own unit.
    TimestampMs,
    TimestampUs,
    TimestampNs,
}

impl Kind {
    /// `None` for a type whose values are not all of one width, or have no
    /// counterpart among the element types every consumer knows: strings,
    /// decimals, 16-bit floats and everything nested.
    fn of(data_type: &DataType) -> Option<Self> {
        Some(match data_type {
            DataType::Boolean => Kind::Bool,
            DataType::Int8 => Kind::Int8,
            DataType::Int16 => Kind::Int16,
            DataType::Int32 => Kind::Int32,
            DataType::Int64 => Kind::Int64,
            DataType::UInt8 => Kind::UInt8,
            DataType::UInt16 => Kind::UInt16,
            DataType::UInt32 => Kind::UInt32,
            DataType::UInt64 => Kind::UInt64,
            DataType::Float32 => Kind::Float32,
            DataType::Float64 => Kind::Float64,
            DataType::Date32 => Kind::Date32,
            // The units a Parquet file can state, which are also the ones
            // `Field#unit` has a name for: a raw count means nothing
            // without it.
            DataType::Time32(TimeUnit::Millisecond) => Kind::Time32Ms,
            DataType::Time64(TimeUnit::Microsecond) => Kind::Time64Us,
            DataType::Time64(TimeUnit::Nanosecond) => Kind::Time64Ns,
            DataType::Timestamp(TimeUnit::Millisecond, _) => Kind::TimestampMs,
            DataType::Timestamp(TimeUnit::Microsecond, _) => Kind::TimestampUs,
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Kind::TimestampNs,
            _ => return None,
        })
    }

    /// The name of the element type, which `Parket::Buffer#type` returns
    /// as a Symbol.
    fn storage(self) -> &'static str {
        match self {
            Kind::Int8 => "int8",
            Kind::Int16 => "int16",
            Kind::Int32 | Kind::Date32 | Kind::Time32Ms => "int32",
            Kind::Int64
            | Kind::Time64Us
            | Kind::Time64Ns
            | Kind::TimestampMs
            | Kind::TimestampUs
            | Kind::TimestampNs => "int64",
            Kind::Bool | Kind::UInt8 => "uint8",
            Kind::UInt16 => "uint16",
            Kind::UInt32 => "uint32",
            Kind::UInt64 => "uint64",
            Kind::Float32 => "float32",
            Kind::Float64 => "float64",
        }
    }

    /// The bytes of one element.
    fn width(self) -> usize {
        match self {
            Kind::Bool | Kind::Int8 | Kind::UInt8 => 1,
            Kind::Int16 | Kind::UInt16 => 2,
            Kind::Int32 | Kind::UInt32 | Kind::Float32 | Kind::Date32 | Kind::Time32Ms => 4,
            Kind::Int64
            | Kind::UInt64
            | Kind::Float64
            | Kind::Time64Us
            | Kind::Time64Ns
            | Kind::TimestampMs
            | Kind::TimestampUs
            | Kind::TimestampNs => 8,
        }
    }
}

/// Why a batch could not be added to a buffer.
#[derive(Debug)]
pub(crate) enum Fault {
    /// The batch is not shaped as the column's type promises.
    Shape(&'static str),
    /// There is no memory for a buffer of this many bytes.
    Memory(usize),
}

const WRONG_ARRAY: &str = "a decoded column does not have the Arrow type of its schema";
const WRONG_LENGTH: &str = "a decoded column does not have a value for each of its rows";

/// One column on its way to a packed buffer: the values of the batches
/// added so far, end to end.
pub(crate) struct Packer {
    kind: Kind,
    /// `kind.width()` bytes per row, little-endian, zero where the row is
    /// null.
    data: Vec<u8>,
    /// One bit per row, set where the row has a value. `None` as long as
    /// no row was null: most columns never need one.
    validity: Option<BooleanBufferBuilder>,
    rows: usize,
    nulls: usize,
}

/// A packed column, as `Packer::packed` lends it out.
pub(crate) struct Packed<'a> {
    /// The name of the element type.
    pub(crate) storage: &'static str,
    pub(crate) data: &'a [u8],
    /// LSB-first, 1 for a row with a value, with zero bits after the last
    /// row up to a multiple of 8 bytes. `None` if no row is null.
    pub(crate) validity: Option<&'a [u8]>,
    pub(crate) nulls: usize,
    pub(crate) rows: usize,
}

impl Packer {
    /// The packer for the top-level column `field`, which is expected to
    /// hold `rows` rows. A type with no packed form is an error that names
    /// the column and says how to read it instead.
    pub(crate) fn for_column(field: &Field, rows: u64) -> Result<Self, ScanError> {
        let Some(kind) = Kind::of(field.data_type()) else {
            return Err(ScanError::Unsupported(format!(
                "column {:?} has the Arrow type {}, which has no packed form: to_buffer reads \
                 boolean, integer, float32, float64, date, time and timestamp columns; read this \
                 one with to_a",
                field.name(),
                field.data_type()
            )));
        };
        let mut data = Vec::new();
        let expected = usize::try_from(rows)
            .unwrap_or(usize::MAX)
            .saturating_mul(kind.width())
            .min(MAX_RESERVED);
        // Room for the whole column, so that nothing is copied twice. A
        // refusal is no failure yet: the buffer then grows as it is filled.
        let _ = data.try_reserve_exact(expected);
        Ok(Self {
            kind,
            data,
            validity: None,
            rows: 0,
            nulls: 0,
        })
    }

    /// Adds the rows of `column`, a decoded batch of the packer's column.
    /// After an `Err` the packer holds part of a batch and is of no use.
    pub(crate) fn append(&mut self, column: &dyn Array) -> Result<(), Fault> {
        match self.kind {
            Kind::Bool => self.append_bits(column),
            Kind::Int8 => self.append_fixed::<Int8Type>(column),
            Kind::Int16 => self.append_fixed::<Int16Type>(column),
            Kind::Int32 => self.append_fixed::<Int32Type>(column),
            Kind::Int64 => self.append_fixed::<Int64Type>(column),
            Kind::UInt8 => self.append_fixed::<UInt8Type>(column),
            Kind::UInt16 => self.append_fixed::<UInt16Type>(column),
            Kind::UInt32 => self.append_fixed::<UInt32Type>(column),
            Kind::UInt64 => self.append_fixed::<UInt64Type>(column),
            Kind::Float32 => self.append_fixed::<Float32Type>(column),
            Kind::Float64 => self.append_fixed::<Float64Type>(column),
            Kind::Date32 => self.append_fixed::<Date32Type>(column),
            Kind::Time32Ms => self.append_fixed::<Time32MillisecondType>(column),
            Kind::Time64Us => self.append_fixed::<Time64MicrosecondType>(column),
            Kind::Time64Ns => self.append_fixed::<Time64NanosecondType>(column),
            Kind::TimestampMs => self.append_fixed::<TimestampMillisecondType>(column),
            Kind::TimestampUs => self.append_fixed::<TimestampMicrosecondType>(column),
            Kind::TimestampNs => self.append_fixed::<TimestampNanosecondType>(column),
        }
    }

    /// Adds a batch whose values Arrow already holds as the buffer does:
    /// one after the other, in the byte order of this machine, which is
    /// little-endian or the crate does not compile.
    fn append_fixed<T: ArrowPrimitiveType>(&mut self, column: &dyn Array) -> Result<(), Fault> {
        let array = column
            .as_primitive_opt::<T>()
            .ok_or(Fault::Shape(WRONG_ARRAY))?;
        // Exactly the values of this array: a sliced array's buffer is
        // sliced with it.
        let bytes = array.values().inner().as_slice();
        if bytes.len() != array.len().saturating_mul(self.kind.width()) {
            return Err(Fault::Shape(WRONG_LENGTH));
        }
        let first = self.reserve(bytes.len())?;
        self.data.extend_from_slice(bytes);
        self.added(array.len(), array.nulls(), first)
    }

    /// Adds a batch of booleans, a byte for each bit.
    fn append_bits(&mut self, column: &dyn Array) -> Result<(), Fault> {
        let array = column.as_boolean_opt().ok_or(Fault::Shape(WRONG_ARRAY))?;
        let values = array.values();
        if values.len() != array.len() {
            return Err(Fault::Shape(WRONG_LENGTH));
        }
        let first = self.reserve(values.len())?;
        self.data.extend(values.iter().map(u8::from));
        self.added(array.len(), array.nulls(), first)
    }

    /// Makes room for `bytes` more bytes of values and returns where they
    /// will start. Asked for, where `Vec` would simply take it, because
    /// `Vec` ends the process when there is no memory to take.
    fn reserve(&mut self, bytes: usize) -> Result<usize, Fault> {
        let first = self.data.len();
        self.data
            .try_reserve(bytes)
            .map_err(|_| Fault::Memory(first.saturating_add(bytes)))?;
        Ok(first)
    }

    /// Accounts for a batch of `count` rows whose values were just added
    /// to `data`, from byte `first` on, and of which `nulls` says which
    /// are null.
    fn added(
        &mut self,
        count: usize,
        nulls: Option<&NullBuffer>,
        first: usize,
    ) -> Result<(), Fault> {
        match nulls.filter(|nulls| nulls.null_count() > 0) {
            Some(nulls) => {
                if nulls.len() != count {
                    return Err(Fault::Shape(WRONG_LENGTH));
                }
                // The decoder leaves whatever it had in the slot of a null
                // row. A buffer must not depend on that: the same column
                // is the same bytes however it was decoded.
                let width = self.kind.width();
                let values = self.data.get_mut(first..).unwrap_or_default();
                let mut next = 0;
                for (start, end) in nulls.valid_slices() {
                    clear(values, next, start, width);
                    next = end;
                }
                clear(values, next, count, width);
                let before = self.rows;
                let validity = self.validity.get_or_insert_with(|| {
                    // The first null of the column: every row before this
                    // batch had a value.
                    let mut bits = BooleanBufferBuilder::new(before.saturating_add(count));
                    bits.append_n(before, true);
                    bits
                });
                validity.append_buffer(nulls.inner());
                self.nulls = self.nulls.saturating_add(nulls.null_count());
            }
            None => {
                if let Some(validity) = &mut self.validity {
                    validity.append_n(count, true);
                }
            }
        }
        self.rows = self.rows.saturating_add(count);
        Ok(())
    }

    /// Ends the column: no batch is added after this. The validity bitmap
    /// is filled up with zero bits to a whole number of 64-bit words, so
    /// that a consumer may read it a word at a time. Doing it twice
    /// changes nothing.
    pub(crate) fn seal(&mut self) {
        if let Some(validity) = &mut self.validity {
            let padding = validity.len().next_multiple_of(64) - validity.len();
            validity.append_n(padding, false);
        }
    }

    /// The column as packed so far; the whole column once it is sealed.
    pub(crate) fn packed(&self) -> Packed<'_> {
        Packed {
            storage: self.kind.storage(),
            data: &self.data,
            validity: self.validity.as_ref().map(BooleanBufferBuilder::as_slice),
            nulls: self.nulls,
            rows: self.rows,
        }
    }
}

/// Zeroes the values of rows `from..to` in `values`, which holds `width`
/// bytes per row. Rows that `values` does not hold are left alone.
fn clear(values: &mut [u8], from: usize, to: usize, width: usize) {
    let bytes = from.saturating_mul(width)..to.saturating_mul(width);
    if let Some(slots) = values.get_mut(bytes) {
        slots.fill(0);
    }
}
