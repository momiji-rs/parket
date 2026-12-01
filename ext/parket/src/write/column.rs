//! `ColumnBuilder`: the values of one column since the last hand-off, as
//! plain vectors, with a mark per row that says whether the row is null
//! and a count of those that are. It counts its raw bytes, truncates to a
//! row count to undo a failed append, and gives its contents up as `Parts`,
//! which hold no Ruby value and which become an Arrow array where the
//! column is encoded.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int32Array, Int64Array, StringArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::ArrowError;

use crate::error::ScanError;

use super::schema::{Kind, Storage};

/// The values of a column, in the vector of its storage. A null has a
/// value here like any other row, a zero or no bytes, so that a row is an
/// index in every vector.
pub(crate) enum Values {
    I32(Vec<i32>),
    I64(Vec<i64>),
    I128(Vec<i128>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    /// One byte per value, 0 or 1. The bits are packed where the array is
    /// assembled, which is not where the values are converted.
    Bool(Vec<u8>),
    /// `offsets` holds where each value ends in `data`, after a leading
    /// zero: one more entry than there are rows, as Arrow has them. It is
    /// empty until room for the first row is made.
    Bytes {
        offsets: Vec<i32>,
        data: Vec<u8>,
    },
    /// Values of `width` bytes each, one after the other.
    Fixed {
        width: usize,
        data: Vec<u8>,
    },
}

impl Values {
    fn new(storage: Storage) -> Self {
        match storage {
            Storage::I32 => Self::I32(Vec::new()),
            Storage::I64 => Self::I64(Vec::new()),
            Storage::I128 => Self::I128(Vec::new()),
            Storage::F32 => Self::F32(Vec::new()),
            Storage::F64 => Self::F64(Vec::new()),
            Storage::Bool => Self::Bool(Vec::new()),
            Storage::Bytes => Self::Bytes {
                offsets: Vec::new(),
                data: Vec::new(),
            },
            Storage::Fixed(width) => Self::Fixed {
                width,
                data: Vec::new(),
            },
        }
    }

    /// The bytes a row of this storage takes, whatever its value: the
    /// width of a number, the offset of a string, and the byte a boolean
    /// is held in until it is encoded.
    fn row_bytes(&self) -> usize {
        match self {
            Self::I32(_) | Self::F32(_) | Self::Bytes { .. } => 4,
            Self::I64(_) | Self::F64(_) => 8,
            Self::I128(_) => 16,
            Self::Bool(_) => 1,
            Self::Fixed { width, .. } => *width,
        }
    }

    /// The bytes of the values that are of no fixed size: those of the
    /// strings since the last hand-off.
    fn data_bytes(&self) -> usize {
        match self {
            Self::Bytes { data, .. } => data.len(),
            _ => 0,
        }
    }

    /// The capacity of the vectors, in bytes.
    fn heap_bytes(&self) -> usize {
        match self {
            Self::I32(values) => values.capacity() * size_of::<i32>(),
            Self::I64(values) => values.capacity() * size_of::<i64>(),
            Self::I128(values) => values.capacity() * size_of::<i128>(),
            Self::F32(values) => values.capacity() * size_of::<f32>(),
            Self::F64(values) => values.capacity() * size_of::<f64>(),
            Self::Bool(values) => values.capacity(),
            Self::Bytes { offsets, data } => {
                offsets.capacity() * size_of::<i32>() + data.capacity()
            }
            Self::Fixed { data, .. } => data.capacity(),
        }
    }
}

/// The most bytes that room is made for at once in a column of values of
/// a fixed number of bytes: that of 1,024 rows of up to four kilobytes
/// each, and of a whole hand-off of UUIDs.
const MOST_FIXED_ROOM: usize = 4 << 20;

/// How many bytes could not be had: what a failed reservation reports.
pub(crate) struct NoMemory(pub(crate) usize);

/// Makes room for `more` elements in `vector`, and for `hint` if it is
/// empty: after a hand-off a vector starts over, and is given at once what
/// the one before it had grown to.
fn make_room<T>(vector: &mut Vec<T>, more: usize, hint: usize) -> Result<(), NoMemory> {
    if vector.capacity() - vector.len() >= more {
        return Ok(());
    }
    let wanted = if vector.is_empty() {
        more.max(hint)
    } else {
        more
    };
    vector
        .try_reserve(wanted)
        .map_err(|_| NoMemory(wanted.saturating_mul(size_of::<T>())))
}

/// The values of one column that were converted and not handed off yet.
pub(crate) struct ColumnBuilder {
    pub(crate) values: Values,
    /// One byte per row, 1 for a value and 0 for a null, or `None` for a
    /// column that takes no null. A byte each, and not a bit: a row is
    /// then marked with one store, and taken back by a shorter length.
    /// The marks become the validity bitmap of a hand-off only if one of
    /// them is a null; see `nulls`.
    pub(crate) validity: Option<Vec<u8>>,
    /// How many of the rows held are null. A column that holds none is
    /// handed off without validity, and counts no raw bytes for any,
    /// whether it is declared nullable or not: what is written, and where
    /// a row group ends, then depends on the values alone.
    pub(crate) nulls: usize,
    /// The rows and the string bytes of the last hand-off.
    last_rows: usize,
    last_data: usize,
}

impl ColumnBuilder {
    pub(crate) fn new(storage: Storage, nullable: bool) -> Self {
        Self {
            values: Values::new(storage),
            validity: nullable.then(Vec::new),
            nulls: 0,
            last_rows: 0,
            last_data: 0,
        }
    }

    /// Whether the rows held count a bit each for their validity: they
    /// do from the first row since the last hand-off, once one of them is
    /// null.
    pub(crate) fn has_nulls(&self) -> bool {
        self.nulls > 0
    }

    /// The raw bytes of the `rows` rows held: the size of their values
    /// before any encoding. A value of a fixed width counts its width, a
    /// string its bytes and four for its offset, a boolean a byte, and
    /// the validity of the rows a bit each, if one of them is null.
    pub(crate) fn raw_bytes(&self, rows: usize) -> usize {
        rows.saturating_mul(self.values.row_bytes())
            .saturating_add(self.values.data_bytes())
            .saturating_add(if self.has_nulls() {
                rows.div_ceil(8)
            } else {
                0
            })
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        self.values.heap_bytes() + self.validity.as_ref().map_or(0, Vec::capacity)
    }

    /// Makes room for `rows` more rows, so that converting them allocates
    /// nothing but the bytes of strings.
    pub(crate) fn reserve(&mut self, rows: usize) -> Result<(), NoMemory> {
        let hint = self.last_rows;
        match &mut self.values {
            Values::I32(values) => make_room(values, rows, hint)?,
            Values::I64(values) => make_room(values, rows, hint)?,
            Values::I128(values) => make_room(values, rows, hint)?,
            Values::F32(values) => make_room(values, rows, hint)?,
            Values::F64(values) => make_room(values, rows, hint)?,
            Values::Bool(values) => make_room(values, rows, hint)?,
            Values::Bytes { offsets, data } => {
                if offsets.is_empty() {
                    make_room(offsets, rows.saturating_add(1), hint.saturating_add(1))?;
                    offsets.push(0);
                    // Only a start: the bytes of each value are asked for
                    // as it is copied.
                    if data.capacity() < self.last_data {
                        data.try_reserve(self.last_data)
                            .map_err(|_| NoMemory(self.last_data))?;
                    }
                } else {
                    make_room(offsets, rows, 0)?;
                }
            }
            // Only so much at once: values of many bytes each are asked
            // for one at a time, like those of a string, where they are
            // copied.
            Values::Fixed { width, data } => make_room(
                data,
                rows.saturating_mul(*width).min(MOST_FIXED_ROOM),
                hint.saturating_mul(*width).min(MOST_FIXED_ROOM),
            )?,
        }
        if let Some(validity) = &mut self.validity {
            make_room(validity, rows, hint)?;
        }
        Ok(())
    }

    /// Drops every row from row `rows` on: what a refused value leaves
    /// behind in the columns that were converted before it, and what an
    /// exception leaves behind anywhere.
    pub(crate) fn truncate(&mut self, rows: usize) {
        match &mut self.values {
            Values::I32(values) => values.truncate(rows),
            Values::I64(values) => values.truncate(rows),
            Values::I128(values) => values.truncate(rows),
            Values::F32(values) => values.truncate(rows),
            Values::F64(values) => values.truncate(rows),
            Values::Bool(values) => values.truncate(rows),
            Values::Bytes { offsets, data } => {
                offsets.truncate(rows.saturating_add(1));
                let end = offsets.last().copied().unwrap_or(0);
                data.truncate(usize::try_from(end).unwrap_or(0));
            }
            Values::Fixed { width, data } => data.truncate(rows.saturating_mul(*width)),
        }
        if let Some(validity) = &mut self.validity {
            validity.truncate(rows);
            if self.nulls > 0 {
                // Only what is left can say how many of the nulls went.
                self.nulls = validity.iter().filter(|mark| **mark == 0).count();
            }
        }
    }

    /// Gives up the `rows` rows the builder holds, and leaves it empty.
    pub(crate) fn take(&mut self, rows: usize) -> Parts {
        self.last_rows = rows;
        self.last_data = self.values.data_bytes();
        // The marks leave with the rows only if one of them is a null.
        // Otherwise they say nothing, and the vector stays for the next
        // rows to be marked in.
        let validity = match (&mut self.validity, std::mem::take(&mut self.nulls)) {
            (Some(marks), 0) => {
                marks.clear();
                None
            }
            (marks, _) => marks.as_mut().map(std::mem::take),
        };
        let storage = match &self.values {
            Values::I32(_) => Storage::I32,
            Values::I64(_) => Storage::I64,
            Values::I128(_) => Storage::I128,
            Values::F32(_) => Storage::F32,
            Values::F64(_) => Storage::F64,
            Values::Bool(_) => Storage::Bool,
            Values::Bytes { .. } => Storage::Bytes,
            Values::Fixed { width, .. } => Storage::Fixed(*width),
        };
        Parts {
            values: std::mem::replace(&mut self.values, Values::new(storage)),
            validity,
            rows,
        }
    }
}

/// The rows of one column in one hand-off. It holds no Ruby value and is
/// `Send`: what becomes of it needs neither Ruby nor the GVL.
pub(crate) struct Parts {
    pub(crate) values: Values,
    /// A byte per row, 0 for a null: there only if one of the rows is.
    pub(crate) validity: Option<Vec<u8>>,
    pub(crate) rows: usize,
}

fn refused(error: ArrowError) -> ScanError {
    ScanError::Format(error.to_string())
}

const WRONG_STORAGE: &str = "a column was handed off in a storage its type does not have";

impl Parts {
    /// The raw bytes of these rows: what `ColumnBuilder::raw_bytes` said
    /// of them before they were taken.
    pub(crate) fn raw_bytes(&self) -> usize {
        self.rows
            .saturating_mul(self.values.row_bytes())
            .saturating_add(self.values.data_bytes())
            .saturating_add(match self.validity {
                Some(_) => self.rows.div_ceil(8),
                None => 0,
            })
    }

    /// Whether row `row` holds a value.
    pub(crate) fn is_valid(&self, row: usize) -> bool {
        self.validity
            .as_ref()
            .is_none_or(|validity| validity.get(row).is_some_and(|byte| *byte != 0))
    }

    /// The Arrow array of these rows, of the type `Kind::held` names for
    /// `kind`. The vectors become the buffers of the array as they are;
    /// only bits are packed. Calls arrow-rs, so under `guard`.
    pub(crate) fn into_array(self, kind: Kind) -> Result<ArrayRef, ScanError> {
        let Self {
            values,
            validity,
            rows,
        } = self;
        let packed = |bytes: &[u8]| {
            BooleanBuffer::collect_bool(rows, |row| bytes.get(row).is_some_and(|byte| *byte != 0))
        };
        // The bits are packed here, where the column is encoded, and only
        // for rows of which one is null: a column that may hold nulls and
        // holds none is written like one that may not, and arrow-rs then
        // has no level to look at per value.
        let nulls = validity
            .map(|bytes| NullBuffer::new(packed(&bytes)))
            .filter(|nulls| nulls.null_count() > 0);
        Ok(match values {
            Values::I32(values) => {
                Arc::new(Int32Array::try_new(ScalarBuffer::from(values), nulls).map_err(refused)?)
            }
            Values::I64(values) => {
                Arc::new(Int64Array::try_new(ScalarBuffer::from(values), nulls).map_err(refused)?)
            }
            Values::I128(values) => {
                let Kind::Decimal { precision, scale } = kind else {
                    return Err(ScanError::Format(WRONG_STORAGE.to_owned()));
                };
                let array = Decimal128Array::try_new(ScalarBuffer::from(values), nulls)
                    .and_then(|array| array.with_precision_and_scale(precision, scale))
                    .map_err(refused)?;
                Arc::new(array)
            }
            Values::F32(values) => {
                Arc::new(Float32Array::try_new(ScalarBuffer::from(values), nulls).map_err(refused)?)
            }
            Values::F64(values) => {
                Arc::new(Float64Array::try_new(ScalarBuffer::from(values), nulls).map_err(refused)?)
            }
            Values::Bool(values) => Arc::new(BooleanArray::new(packed(&values), nulls)),
            Values::Bytes { mut offsets, data } => {
                if offsets.is_empty() {
                    offsets.push(0);
                }
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                let data = Buffer::from_vec(data);
                if matches!(kind, Kind::String) {
                    // Checks all the bytes as UTF-8 once more, in one
                    // pass. Each value was let in by what Ruby says of
                    // its String; this is what arrow-rs says of the lot.
                    Arc::new(StringArray::try_new(offsets, data, nulls).map_err(refused)?)
                } else {
                    Arc::new(BinaryArray::try_new(offsets, data, nulls).map_err(refused)?)
                }
            }
            Values::Fixed { width, data } => {
                let width = i32::try_from(width)
                    .map_err(|_| ScanError::Format(WRONG_STORAGE.to_owned()))?;
                let array = FixedSizeBinaryArray::try_new(width, Buffer::from_vec(data), nulls)
                    .map_err(refused)?;
                Arc::new(array)
            }
        })
    }
}
