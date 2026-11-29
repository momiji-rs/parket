//! INT96 timestamps, read without loss.
//!
//! An INT96 value is a day and the nanoseconds of that day. arrow-rs hands
//! it out as one 64-bit count since the epoch, of nanoseconds unless it is
//! asked for a coarser unit, and computes that count with wrapping
//! arithmetic. Nanoseconds in 64 bits reach from 1677 to 2262, so a
//! timestamp outside those years comes back as another moment inside
//! them, with nothing to tell it by: 0001-01-01 and 9999-12-31, which
//! writers use to mean "none" and "for ever", read as 1754 and 1816.
//!
//! No single count of 64 bits holds such a value to the nanosecond. Two
//! do: the INT96 values of a scan are decoded twice, once to nanoseconds,
//! which wrap, and once to seconds, which never do, since a day is 32
//! bits. The seconds say which multiple of 2^64 the nanoseconds lost, and
//! the two are put together here into one count of nanoseconds in 128
//! bits, exact for every value the 96 bits can hold.
//!
//! One range of those counts is not taken as it stands, because of the
//! writer most INT96 values come from. Spark keeps a timestamp as 64-bit
//! microseconds and converts with wrapping arithmetic of its own, so that
//! its last 6,700 years, from about 287,600 on, come out as a day and
//! nanoseconds some 300,000 years before the epoch. Spark reads them back
//! with the same arithmetic, and `moment` does the same for what falls in
//! exactly that range. A file that means a moment of those years before
//! the epoch has no way to say so that Spark's own files do not use.
//!
//! The second decode reads the INT96 leaves only. Whatever else sits with
//! them in a struct, a list or a map is decoded once.
//!
//! Nothing here calls Ruby: the arrays are put together by the thread that
//! decoded them.

use std::{ops::Range, sync::Arc};

use arrow_array::{
    cast::AsArray,
    types::{Decimal128Type, TimestampNanosecondType, TimestampSecondType},
    Array, ArrayRef, ListArray, MapArray, PrimitiveArray, RecordBatch, StructArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, FieldRef, Fields, Schema, TimeUnit};
use parquet::{
    arrow::{
        arrow_reader::ArrowReaderMetadata, parquet_to_arrow_field_levels, FieldLevels,
        ProjectionMask,
    },
    basic::Type as PhysicalType,
    schema::types::{ColumnDescPtr, ColumnDescriptor},
};

use crate::{error::ScanError, meta::count_leaves};

/// Whether the values of the Parquet column `leaf` are INT96 timestamps.
pub(crate) fn is_int96(leaf: &ColumnDescriptor) -> bool {
    leaf.physical_type() == PhysicalType::INT96
}

/// Whether `data_type` is what arrow-rs reads the values of the Parquet
/// column `leaf` as when they are INT96 timestamps. It reads an INT96
/// column that is annotated as always null as nulls, like any other.
fn is_timestamp(data_type: &DataType, leaf: Option<&ColumnDescPtr>) -> bool {
    matches!(data_type, DataType::Timestamp(TimeUnit::Nanosecond, None))
        && leaf.is_some_and(|leaf| is_int96(leaf))
}

/// The second decode of the INT96 values of a scan.
pub(crate) struct Twin {
    /// How arrow-rs is to read them: as seconds.
    pub(crate) levels: FieldLevels,
    /// For each column of that decode, the column of the scan's own
    /// batches that it is the twin of.
    columns: Vec<usize>,
    /// For each column of that decode, its first Parquet leaf.
    starts: Vec<usize>,
    /// The Parquet leaves that decode reads, in ascending order.
    kept: Vec<usize>,
}

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// The microseconds from day 0 of the Julian calendar to the epoch, which
/// Spark adds to a timestamp, modulo 2^64, before it splits it into a day
/// and the rest.
const JULIAN_EPOCH_MICROS: i128 = 2_440_588 * 86_400_000_000;

/// The nanoseconds since the epoch that the timestamps of Spark come out
/// as when that sum wrapped: what the last `JULIAN_EPOCH_MICROS` of its
/// 64-bit microseconds turn into, 2^64 microseconds too early.
const SPARK_WRAPPED: Range<i128> =
    (i64::MIN as i128 - JULIAN_EPOCH_MICROS) * 1_000..i64::MIN as i128 * 1_000;

/// 2^64 microseconds, in nanoseconds.
const SPARK_WRAP: i128 = 1_000 << 64;

const NOT_ALIGNED: &str = "the two decodes of an INT96 column do not line up";

impl Twin {
    /// The second decode for a scan of the top-level columns `roots`,
    /// which are read from the Parquet leaves `leaves`, one run per root.
    /// `None` if none of them holds an INT96 value.
    ///
    /// Calls no Ruby and reads nothing from the file.
    pub(crate) fn plan(
        meta: &ArrowReaderMetadata,
        roots: &[usize],
        leaves: &[Range<usize>],
    ) -> Result<Option<Self>, ScanError> {
        let columns = meta.parquet_schema().columns();
        // arrow-rs wants a field for every top-level column, selected or
        // not, and inside a struct for every member; so each field is the
        // file's own but for the type of its INT96 values.
        let fields = meta.schema().fields();
        let mut asked: Vec<FieldRef> = fields.iter().cloned().collect();
        // The roots with a value to decode again, each with its first leaf.
        let mut picked = Vec::new();
        let mut kept = Vec::new();
        for (&root, run) in roots.iter().zip(leaves) {
            let below = columns.get(run.clone()).unwrap_or(&[]);
            if !below.iter().any(|leaf| is_int96(leaf)) {
                continue;
            }
            let (Some(field), Some(slot)) = (fields.get(root), asked.get_mut(root)) else {
                continue;
            };
            if below.len() != count_leaves([field.as_ref()]) {
                // Which values are INT96 is told by position, and position
                // means nothing if the two schemas do not have the same
                // leaves. Wrapped values are not an answer.
                return Err(ScanError::Unsupported(format!(
                    "column {:?} holds INT96 timestamps that cannot be told apart from its other \
                     values; use columns: to read the other columns",
                    field.name()
                )));
            }
            let before = kept.len();
            keep(field, below, run.start, &mut 0, &mut kept);
            // An INT96 leaf that arrow-rs does not read as a timestamp
            // (one annotated as always null) has no value to mend: a
            // column with no other is decoded once, like any column.
            if kept.len() == before {
                continue;
            }
            *slot = in_seconds(field, &mut below.iter());
            picked.push((root, run.start));
        }
        if picked.is_empty() {
            return Ok(None);
        }
        picked.sort_unstable();
        kept.sort_unstable();
        // By leaf, not by column: a struct comes back with only the
        // members that have one of these leaves below them.
        let mask = ProjectionMask::leaves(meta.parquet_schema(), kept.iter().copied());
        let hint = Fields::from(asked);
        let levels = parquet_to_arrow_field_levels(meta.parquet_schema(), mask, Some(&hint))?;
        // arrow-rs hands the selected columns out in file order, here and
        // in the scan's own batches alike.
        let mut in_file_order = roots.to_vec();
        in_file_order.sort_unstable();
        let columns = picked
            .iter()
            .map(|(root, _)| in_file_order.partition_point(|other| other < root))
            .collect();
        let starts = picked.iter().map(|&(_, first)| first).collect();
        Ok(Some(Self {
            levels,
            columns,
            starts,
            kept,
        }))
    }

    /// The Parquet leaves that are decoded a second time, in ascending
    /// order.
    pub(crate) fn leaves(&self) -> &[usize] {
        &self.kept
    }

    /// `batch` with the INT96 values of its columns exact: `twin` is the
    /// batch of the second decode that holds the same rows.
    ///
    /// With `packed`, for a read that packs 64-bit nanoseconds, the values
    /// stay as they are, and one that 64 bits cannot hold is an error.
    /// Otherwise each INT96 leaf becomes a `Decimal128` array of
    /// nanoseconds since the epoch, which is what `Converter::Int96`
    /// reads.
    pub(crate) fn join(
        &self,
        batch: RecordBatch,
        twin: &RecordBatch,
        packed: bool,
    ) -> Result<RecordBatch, ScanError> {
        if batch.num_rows() != twin.num_rows() || twin.num_columns() != self.columns.len() {
            return Err(ScanError::Format(NOT_ALIGNED.to_owned()));
        }
        let schema = batch.schema();
        let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
        let mut columns = batch.columns().to_vec();
        let placed = self.columns.iter().zip(&self.starts);
        for (twin, (&at, &first)) in twin.columns().iter().zip(placed) {
            let (Some(field), Some(column)) = (fields.get_mut(at), columns.get_mut(at)) else {
                return Err(ScanError::Format(NOT_ALIGNED.to_owned()));
            };
            // A column is decoded twice because it holds INT96 values, and
            // the two decodes differ in the type of those. If they do not,
            // arrow-rs did not take the request, and what it decoded is
            // the wrapped values and nothing to mend them with.
            if column.data_type() == twin.data_type() {
                return Err(ScanError::Format(NOT_ALIGNED.to_owned()));
            }
            let within = Below {
                kept: &self.kept,
                column: field.name(),
                packed,
            };
            let exact = within.exact(column, twin, first)?;
            *field = retyped(field, exact.data_type());
            *column = exact;
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(misbuilt)
    }
}

/// `field` with the type `data_type`.
fn retyped(field: &FieldRef, data_type: &DataType) -> FieldRef {
    if field.data_type() == data_type {
        return Arc::clone(field);
    }
    Arc::new(field.as_ref().clone().with_data_type(data_type.clone()))
}

fn misbuilt(error: ArrowError) -> ScanError {
    ScanError::Format(format!("{NOT_ALIGNED}: {error}"))
}

/// `field` with every INT96 timestamp in it typed as a count of seconds.
/// `leaves` is at the first Parquet leaf of `field`, and is left past the
/// last one; the caller made sure there is one for every leaf field.
///
/// Recurses once per level of the type, which `meta::MAX_SCHEMA_DEPTH`
/// bounds, in frames of a few words.
fn in_seconds(field: &FieldRef, leaves: &mut std::slice::Iter<'_, ColumnDescPtr>) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::List(item) => DataType::List(in_seconds(item, leaves)),
        DataType::Map(entries, sorted) => DataType::Map(in_seconds(entries, leaves), *sorted),
        DataType::Struct(members) => DataType::Struct(
            members
                .iter()
                .map(|member| in_seconds(member, leaves))
                .collect(),
        ),
        // Anything else is a leaf, with a Parquet column of its own.
        other => {
            if !is_timestamp(other, leaves.next()) {
                return Arc::clone(field);
            }
            DataType::Timestamp(TimeUnit::Second, None)
        }
    };
    retyped(field, &data_type)
}

/// Adds to `kept` the Parquet leaves under `field` that the second decode
/// has to read: the INT96 timestamps, and for a map with one of those on
/// one side only, the first leaf of the other side, because arrow-rs reads
/// a map with both its sides or not at all. `below` are the leaves of the
/// top-level column, the first of which is leaf `base` of the file; `at`
/// is where `field` starts among them, and is left where it ends.
///
/// Recurses once per level of the type, like `in_seconds`.
fn keep(
    field: &FieldRef,
    below: &[ColumnDescPtr],
    base: usize,
    at: &mut usize,
    kept: &mut Vec<usize>,
) {
    match field.data_type() {
        DataType::List(item) => keep(item, below, base, at, kept),
        DataType::Struct(members) => {
            for member in members {
                keep(member, below, base, at, kept);
            }
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(sides) = entries.data_type() else {
                return keep(entries, below, base, at, kept);
            };
            let before = kept.len();
            // For each side: its first leaf, and whether it has a leaf
            // among the kept.
            let mut seen = Vec::with_capacity(sides.len());
            for side in sides {
                let (first, had) = (*at, kept.len());
                keep(side, below, base, at, kept);
                seen.push((first, kept.len() > had));
            }
            if kept.len() > before {
                kept.extend(
                    seen.into_iter()
                        .filter(|(_, has)| !has)
                        .map(|(first, _)| base + first),
                );
            }
        }
        // Anything else is a leaf, with a Parquet column of its own.
        other => {
            if is_timestamp(other, below.get(*at)) {
                kept.push(base + *at);
            }
            *at += 1;
        }
    }
}

/// What `exact` needs to know of the column it is working below.
struct Below<'a> {
    /// The Parquet leaves the second decode read, in ascending order.
    kept: &'a [usize],
    /// The name of the top-level column, for an error.
    column: &'a str,
    /// See `Twin::join`.
    packed: bool,
}

impl Below<'_> {
    /// `nanos`, a column or something inside one, with its INT96 values
    /// exact; `twin` is the same cells from the second decode, as far as
    /// that read them, and `first` the first Parquet leaf below them.
    ///
    /// Recurses once per level of the type, like `in_seconds`.
    fn exact(
        &self,
        nanos: &ArrayRef,
        twin: &ArrayRef,
        first: usize,
    ) -> Result<ArrayRef, ScanError> {
        // The two decodes differ in the type of the INT96 values and in
        // the members a struct has, so where the types are the same there
        // is no such value below.
        if nanos.data_type() == twin.data_type() {
            return Ok(Arc::clone(nanos));
        }
        let unaligned = || ScanError::Format(NOT_ALIGNED.to_owned());
        if nanos.len() != twin.len() {
            return Err(unaligned());
        }
        match nanos.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, None) => {
                let wrapped = nanos.as_primitive_opt::<TimestampNanosecondType>();
                let whole = twin.as_primitive_opt::<TimestampSecondType>();
                let (Some(wrapped), Some(whole)) = (wrapped, whole) else {
                    return Err(unaligned());
                };
                if self.packed {
                    fits(wrapped, whole, self.column)?;
                    return Ok(Arc::clone(nanos));
                }
                let moments: Vec<i128> = wrapped
                    .values()
                    .iter()
                    .zip(whole.values())
                    .map(|(&nanos, &seconds)| moment(nanos, seconds))
                    .collect();
                let wide = PrimitiveArray::<Decimal128Type>::new(
                    ScalarBuffer::from(moments),
                    wrapped.nulls().cloned(),
                );
                // The type says a number of 38 digits and no fraction. It
                // is only a container here: nothing reads it but
                // `Converter::Int96`, which takes the 128 bits as they are.
                let wide = wide.with_precision_and_scale(38, 0).map_err(misbuilt)?;
                Ok(Arc::new(wide))
            }
            DataType::Struct(members) => {
                let (Some(one), Some(other)) = (nanos.as_struct_opt(), twin.as_struct_opt()) else {
                    return Err(unaligned());
                };
                if one.num_columns() != members.len() {
                    return Err(unaligned());
                }
                // The second decode has the members with one of its leaves
                // below them, in the order of the file, and no others.
                // They are matched by where their leaves are, not by name:
                // two members of a struct may have one name.
                let mut twins = other.columns().iter();
                let mut at = first;
                let mut columns = Vec::with_capacity(members.len());
                for (member, one) in members.iter().zip(one.columns()) {
                    let end = at.saturating_add(count_leaves([member.as_ref()]));
                    let next = self.kept.partition_point(|&leaf| leaf < at);
                    let twinned = self.kept.get(next).is_some_and(|&leaf| leaf < end);
                    columns.push(match twinned {
                        true => self.exact(one, twins.next().ok_or_else(unaligned)?, at)?,
                        false => Arc::clone(one),
                    });
                    at = end;
                }
                if twins.next().is_some() {
                    return Err(unaligned());
                }
                let members: Fields = members
                    .iter()
                    .zip(&columns)
                    .map(|(member, column)| retyped(member, column.data_type()))
                    .collect();
                let rebuilt = StructArray::try_new(members, columns, one.nulls().cloned());
                Ok(Arc::new(rebuilt.map_err(misbuilt)?))
            }
            DataType::List(item) => {
                let (Some(one), Some(other)) =
                    (nanos.as_list_opt::<i32>(), twin.as_list_opt::<i32>())
                else {
                    return Err(unaligned());
                };
                let values = self.exact(one.values(), other.values(), first)?;
                let item = retyped(item, values.data_type());
                let rebuilt =
                    ListArray::try_new(item, one.offsets().clone(), values, one.nulls().cloned());
                Ok(Arc::new(rebuilt.map_err(misbuilt)?))
            }
            DataType::Map(entries, sorted) => {
                let (Some(one), Some(other)) = (nanos.as_map_opt(), twin.as_map_opt()) else {
                    return Err(unaligned());
                };
                let pairs: ArrayRef = Arc::new(one.entries().clone());
                let twins: ArrayRef = Arc::new(other.entries().clone());
                let pairs = self.exact(&pairs, &twins, first)?;
                let Some(pairs) = pairs.as_struct_opt() else {
                    return Err(unaligned());
                };
                let entries = retyped(entries, pairs.data_type());
                let rebuilt = MapArray::try_new(
                    entries,
                    one.offsets().clone(),
                    pairs.clone(),
                    one.nulls().cloned(),
                    *sorted,
                );
                Ok(Arc::new(rebuilt.map_err(misbuilt)?))
            }
            _ => Err(unaligned()),
        }
    }
}

/// What an INT96 value that arrow-rs decoded as `nanos` nanoseconds,
/// wrapped to 64 bits, and as `seconds` seconds comes to in nanoseconds
/// since the epoch, as its day and its nanoseconds stand.
///
/// The value is a day and the nanoseconds of that day, and arrow-rs
/// computes both counts from the two: the seconds as the days in seconds
/// plus the whole seconds of the day's nanoseconds, which 64 bits hold
/// for any day of 32 bits, and the nanoseconds as the days in nanoseconds
/// plus the day's nanoseconds, modulo 2^64. So the nanoseconds less the
/// seconds in nanoseconds, again modulo 2^64, are what the division left
/// over, which is less than a second either way and so not affected by
/// the wrapping.
fn as_written(nanos: i64, seconds: i64) -> i128 {
    let rest = nanos.wrapping_sub(seconds.wrapping_mul(NANOS_PER_SECOND));
    i128::from(seconds) * i128::from(NANOS_PER_SECOND) + i128::from(rest)
}

/// The nanoseconds since the epoch of such a value: what it comes to as
/// written, unless that is what Spark's arithmetic gives to a moment near
/// the end of its range, which it then is; see the top of the file.
fn moment(nanos: i64, seconds: i64) -> i128 {
    let written = as_written(nanos, seconds);
    if SPARK_WRAPPED.contains(&written) {
        written + SPARK_WRAP
    } else {
        written
    }
}

/// Fails unless every value of an INT96 column, decoded as `wrapped`
/// nanoseconds and `whole` seconds, is a count of nanoseconds that 64 bits
/// hold.
fn fits(
    wrapped: &PrimitiveArray<TimestampNanosecondType>,
    whole: &PrimitiveArray<TimestampSecondType>,
    column: &str,
) -> Result<(), ScanError> {
    let pairs = wrapped.values().iter().zip(whole.values());
    for (index, (&nanos, &seconds)) in pairs.enumerate() {
        // A null slot holds whatever was there before.
        if wrapped.is_null(index) {
            continue;
        }
        // What Spark's arithmetic wrapped is far outside 64 bits either
        // way it is read, so the count as written decides.
        if as_written(nanos, seconds) != i128::from(nanos) {
            return Err(ScanError::Unsupported(format!(
                "column {column:?} holds an INT96 timestamp outside the years 1677 to 2262, \
                 which a buffer of 64-bit nanoseconds cannot hold; read the column with to_a"
            )));
        }
    }
    Ok(())
}
