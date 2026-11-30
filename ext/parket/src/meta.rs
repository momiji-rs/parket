//! Schema, file info, row groups and statistics, returned as plain Arrays
//! that the Ruby side turns into frozen `Data` objects.
//!
//! Nothing here calls Ruby: each function describes its result as an
//! `ffi::Node`, and the caller builds the objects in one protected step.

use std::iter;

use arrow_schema::{DataType, Field, Fields, TimeUnit};
use half::f16;
use magnus::{Error, RModule, Ruby};
use parquet::{
    arrow::arrow_reader::ArrowReaderMetadata,
    basic::{
        ColumnOrder, CompressionCodec, Encoding, LogicalType, SortOrder, Type as PhysicalType,
    },
    file::{
        metadata::{ColumnChunkMetaData, ParquetMetaData},
        statistics::{Statistics, ValueStatistics},
    },
    schema::types::{ColumnDescPtr, ColumnDescriptor, Type as ParquetType},
};

use crate::{error::ScanError, ffi::Node};

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}

/// The rows the row groups of a file hold between them, as they declare.
/// Rejects the counts that arrow-rs loads without complaint but that no
/// later step can work with: a negative one, and a sum that overflows.
///
/// The footer states a total of its own, and this is not it. Nothing here
/// reads that total: plans, the sizes of Enumerators and `limit:` all go
/// by the row groups, and the readers of a scan are built one row group
/// at a time (arrow-rs's own builder would cut every batch down to the
/// file's total, and yield nothing from a file that says 0). A file whose
/// total disagrees with its row groups is therefore read by its row
/// groups, as other readers do; such files exist, written by early
/// versions of parquet-rs. A row group that does not hold the rows it
/// declares is another matter, and fails when it is read.
pub(crate) fn held_rows(meta: &ArrowReaderMetadata) -> Result<i64, ScanError> {
    let metadata = meta.metadata();
    let mut held: i64 = 0;
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let rows = group.num_rows();
        if rows < 0 {
            return Err(ScanError::Format(format!(
                "row group {index} declares a negative row count ({rows})"
            )));
        }
        held = held.checked_add(rows).ok_or_else(|| {
            ScanError::Format("the row counts of the row groups overflow".to_owned())
        })?;
    }
    Ok(held)
}

/// How many levels of nesting a schema may have: a top-level column is
/// level 1, and every group around a column adds one. A file that nests
/// deeper is refused at open.
///
/// Much of what happens to a schema after that recurses once per level
/// on the stack of whoever calls: describing it here, building the Ruby
/// objects, printing its type in an error, and freeing it, which the GC
/// may do on any stack. The limit is what keeps all of that small. No
/// writer comes near it: a list takes two levels, so 64 is thirty lists
/// inside each other.
pub(crate) const MAX_SCHEMA_DEPTH: usize = 64;

/// The deepest the Arrow schema of an accepted file can nest. A repeated
/// group is two Arrow levels, a list and the struct in it, and a repeated
/// leaf is a list and its item.
const MAX_ARROW_DEPTH: usize = 2 * MAX_SCHEMA_DEPTH;

/// How many levels the Parquet schema under `root` nests: 0 for a schema
/// with no columns, 1 for plain columns. Walks with an explicit stack,
/// because this is the check that decides whether recursion is safe.
pub(crate) fn schema_levels(root: &ParquetType) -> usize {
    let mut pending = vec![(root, 0)];
    let mut deepest = 0;
    while let Some((node, level)) = pending.pop() {
        deepest = deepest.max(level);
        if node.is_group() {
            pending.extend(
                node.get_fields()
                    .iter()
                    .map(|child| (child.as_ref(), level + 1)),
            );
        }
    }
    deepest
}

/// How many containers the most deeply nested Arrow field sits in: 0 for
/// a file of plain columns. Walks with an explicit stack, like
/// `schema_levels`.
pub(crate) fn nesting(fields: &Fields) -> usize {
    let mut pending: Vec<(&Field, usize)> =
        fields.iter().map(|field| (field.as_ref(), 0)).collect();
    let mut deepest = 0;
    while let Some((field, depth)) = pending.pop() {
        deepest = deepest.max(depth);
        match field.data_type() {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _)
            | DataType::Map(item, _) => pending.push((item, depth + 1)),
            DataType::Struct(members) => {
                pending.extend(members.iter().map(|member| (member.as_ref(), depth + 1)));
            }
            _ => {}
        }
    }
    deepest
}

/// The file's schema as one Array per top-level field, each in the member
/// order of `Parket::Field`: name, type, nullable, physical_type, precision,
/// scale, unit, utc, length, children.
pub(crate) fn schema(meta: &ArrowReaderMetadata) -> Result<Node<'_>, ScanError> {
    let fields = meta.schema().fields();
    let mut leaves = Leaves::new(
        fields.iter().map(|field| field.as_ref()),
        meta.parquet_schema().columns(),
    );
    fields
        .iter()
        .map(|field| field_node(field, &mut leaves, 0))
        .collect::<Result<Vec<_>, _>>()
        .map(Node::Ary)
}

/// `[created_by, format_version, [[key, value], ...]]`.
pub(crate) fn file_info(meta: &ArrowReaderMetadata) -> Node<'_> {
    let file = meta.metadata().file_metadata();
    let pairs = file
        .key_value_metadata()
        .into_iter()
        .flatten()
        .map(|pair| {
            let value = pair.value.as_deref().map_or(Node::Nil, Node::Str);
            Node::Ary(vec![Node::Str(&pair.key), value])
        })
        .collect();
    Node::Ary(vec![
        file.created_by().map_or(Node::Nil, Node::Str),
        Node::Int(i64::from(file.version())),
        Node::Ary(pairs),
    ])
}

/// The file's row groups as `[leaves, groups]`.
///
/// `leaves` has one entry per Parquet leaf column: `[path, physical_type]`,
/// with `path` as the names that lead to the leaf. A row group holds one
/// column chunk per leaf, in this order, so what is true of a leaf in
/// every row group is said once.
///
/// `groups` has one entry per row group: `[num_rows, byte_size,
/// compressed_size, chunks]`. A chunk is `[compression, encodings,
/// num_values, compressed_size, uncompressed_size, statistics]`, where
/// `statistics` is nil if the file keeps none for the chunk and otherwise
/// `[min, max, null_count, distinct_count, min_exact, max_exact]`; see
/// `bound` for `min` and `max`.
///
/// Sizes and counts are passed on as the file states them, and nothing
/// here is sized by one: what is built is in proportion to the metadata
/// arrow-rs already holds in memory.
pub(crate) fn row_groups(meta: &ArrowReaderMetadata) -> Node<'_> {
    row_groups_of(meta.metadata(), meta.schema().fields())
}

/// `row_groups` for the metadata of a file however it was come by: read
/// from the file, or returned by the writer that just wrote it. `fields`
/// are the Arrow fields a reader gives the columns of that file.
pub(crate) fn row_groups_of<'a>(metadata: &'a ParquetMetaData, fields: &Fields) -> Node<'a> {
    let columns = metadata.file_metadata().schema_descr().columns();
    let plain = plain_columns(fields, columns.len());
    let orders = metadata.file_metadata().column_orders();
    let leaves = columns
        .iter()
        .map(|column| {
            let path = column
                .path()
                .parts()
                .iter()
                .map(|part| Node::Name(part))
                .collect();
            Node::Ary(vec![
                Node::Ary(path),
                Node::Sym(physical_type_name(column.physical_type())),
            ])
        })
        .collect();
    let groups = metadata
        .row_groups()
        .iter()
        .map(|group| {
            let chunks = group.columns();
            // Added up here rather than by arrow-rs, whose sum is not
            // checked: the sizes are whatever the file states.
            let compressed = chunks.iter().fold(0i64, |sum, chunk| {
                sum.saturating_add(chunk.compressed_size())
            });
            let chunks = chunks
                .iter()
                .enumerate()
                .map(|(leaf, chunk)| {
                    let field = plain.get(leaf).copied().flatten();
                    let order = orders
                        .and_then(|orders| orders.get(leaf))
                        .copied()
                        .unwrap_or(ColumnOrder::UNDEFINED);
                    chunk_node(chunk, field, order)
                })
                .collect();
            Node::Ary(vec![
                Node::Int(group.num_rows()),
                Node::Int(group.total_byte_size()),
                Node::Int(compressed),
                Node::Ary(chunks),
            ])
        })
        .collect();
    Node::Ary(vec![Node::Ary(leaves), Node::Ary(groups)])
}

/// For each Parquet leaf, the Arrow field of the top-level column that is
/// this leaf and nothing more, or `None` for a leaf inside a list, a map
/// or a struct. Only the former have a `min` and a `max`: the smallest
/// leaf value of a nested column is not the smallest of its cells.
///
/// The two schemas list their leaves in the same order, so the leaves are
/// counted off field by field, as `Leaves` hands them out. If the two
/// ever disagree on how many there are, position means nothing, and no
/// leaf gets a field rather than the wrong one.
fn plain_columns(fields: &Fields, leaves: usize) -> Vec<Option<&Field>> {
    let mut plain = Vec::new();
    for field in fields {
        if is_container(field) {
            let below = count_leaves([field.as_ref()]);
            plain.extend(iter::repeat_n(None, below));
        } else {
            plain.push(Some(field.as_ref()));
        }
    }
    if plain.len() != leaves {
        plain.clear();
    }
    plain
}

fn is_container(field: &Field) -> bool {
    matches!(
        field.data_type(),
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _)
            | DataType::Struct(_)
    )
}

fn chunk_node<'a>(
    chunk: &'a ColumnChunkMetaData,
    field: Option<&Field>,
    order: ColumnOrder,
) -> Node<'a> {
    let statistics = chunk.statistics().map_or(Node::Nil, |stats| {
        statistics_node(stats, chunk.column_descr(), field, order)
    });
    Node::Ary(vec![
        Node::Sym(compression_name(chunk.compression_codec())),
        Node::Ary(
            chunk
                .encodings()
                .map(|encoding| Node::Sym(encoding_name(encoding)))
                .collect(),
        ),
        Node::Int(chunk.num_values()),
        Node::Int(chunk.compressed_size()),
        Node::Int(chunk.uncompressed_size()),
        statistics,
    ])
}

/// `field` is the column's Arrow field if the column is a top-level one
/// that holds plain values; see `plain_columns`.
fn statistics_node<'a>(
    stats: &'a Statistics,
    column: &ColumnDescriptor,
    field: Option<&Field>,
    order: ColumnOrder,
) -> Node<'a> {
    let field = field.filter(|_| is_ordered(stats, column, order));
    let end = |side| {
        field
            .and_then(|field| bound(field, column, stats, side))
            .unwrap_or(Node::Nil)
    };
    let (min, max) = (end(Side::Min), end(Side::Max));
    // "Exact" is a statement about the value handed out, so there is
    // nothing to be exact without one.
    let min_exact = !matches!(min, Node::Nil) && stats.min_is_exact();
    let max_exact = !matches!(max, Node::Nil) && stats.max_is_exact();
    Node::Ary(vec![
        min,
        max,
        stats.null_count_opt().map_or(Node::Nil, Node::UInt),
        stats.distinct_count_opt().map_or(Node::Nil, Node::UInt),
        Node::Bool(min_exact),
        Node::Bool(max_exact),
    ])
}

/// Whether the smallest and largest value in `stats` were picked by the
/// order the column's values have once they are read.
///
/// A caller skips row groups by these two values, so one picked by another
/// order silently loses rows. Writers from before the format said how each
/// type is ordered compared everything as signed, bytes included, and put
/// the result in fields of their own. That is the order of the values for
/// signed numbers and for nothing else: not for an unsigned integer past
/// the sign bit, and not for a string outside ASCII.
fn is_ordered(stats: &Statistics, column: &ColumnDescriptor, order: ColumnOrder) -> bool {
    if order == ColumnOrder::UNKNOWN {
        // The file names an order this version of the format does not have.
        return false;
    }
    if !stats.is_min_max_deprecated() {
        return true;
    }
    match column.physical_type() {
        // false sorts before true either way.
        PhysicalType::BOOLEAN => true,
        PhysicalType::INT32 | PhysicalType::INT64 | PhysicalType::FLOAT | PhysicalType::DOUBLE => {
            matches!(
                column.sort_order(),
                SortOrder::SIGNED | SortOrder::TOTAL_ORDER
            )
        }
        PhysicalType::INT96 | PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            false
        }
    }
}

#[derive(Clone, Copy)]
enum Side {
    Min,
    Max,
}

impl Side {
    fn of<T>(self, stats: &ValueStatistics<T>) -> Option<&T> {
        match self {
            Self::Min => stats.min_opt(),
            Self::Max => stats.max_opt(),
        }
    }

    /// For the two physical types that are bytes.
    fn bytes(self, stats: &Statistics) -> Option<&[u8]> {
        match self {
            Self::Min => stats.min_bytes_opt(),
            Self::Max => stats.max_bytes_opt(),
        }
    }
}

/// The smallest or the largest value of a column chunk, as what a cell of
/// the column `field` holding that value reads as; `Converter::of_leaf`
/// and the converters it picks are the rules followed here. `None` if the
/// file does not have the value, or has one that is no value of the type.
///
/// A value that Ruby builds by a method call is handed over in parts,
/// since nothing here calls Ruby, and `lib/parket/metadata.rb` puts it
/// together:
///
/// - `[:date, days]`, in days since the epoch;
/// - `[:timestamp, seconds, nanoseconds]` since the epoch, of which only
///   the seconds are ever negative;
/// - `[:decimal, unscaled, scale]`, the unscaled value as an Integer or as
///   the bytes of one, big-endian and two's complement;
/// - `[:uuid, bytes]`.
fn bound<'a>(
    field: &Field,
    column: &ColumnDescriptor,
    stats: &'a Statistics,
    side: Side,
) -> Option<Node<'a>> {
    use Statistics as S;
    Some(match (field.data_type(), stats) {
        (DataType::Boolean, S::Boolean(typed)) => Node::Bool(*side.of(typed)?),
        // The narrow integers are stored as INT32. A value outside the
        // range of its type is not one a cell could hold.
        (DataType::Int8, S::Int32(typed)) => {
            Node::Int(i64::from(i8::try_from(*side.of(typed)?).ok()?))
        }
        (DataType::Int16, S::Int32(typed)) => {
            Node::Int(i64::from(i16::try_from(*side.of(typed)?).ok()?))
        }
        (DataType::Int32, S::Int32(typed)) => Node::Int(i64::from(*side.of(typed)?)),
        (DataType::Int64, S::Int64(typed)) => Node::Int(*side.of(typed)?),
        (DataType::UInt8, S::Int32(typed)) => {
            Node::Int(i64::from(u8::try_from(*side.of(typed)?).ok()?))
        }
        (DataType::UInt16, S::Int32(typed)) => {
            Node::Int(i64::from(u16::try_from(*side.of(typed)?).ok()?))
        }
        // The two wide unsigned types use every bit of the signed type
        // they are stored as.
        (DataType::UInt32, S::Int32(typed)) => Node::Int(i64::from(*side.of(typed)? as u32)),
        (DataType::UInt64, S::Int64(typed)) => Node::UInt(*side.of(typed)? as u64),
        (DataType::Float16, S::FixedLenByteArray(_)) => {
            let &[low, high] = side.bytes(stats)? else {
                return None;
            };
            float(f16::from_le_bytes([low, high]).to_f64())?
        }
        (DataType::Float32, S::Float(typed)) => float(f64::from(*side.of(typed)?))?,
        (DataType::Float64, S::Double(typed)) => float(*side.of(typed)?)?,
        // A long string may be cut short in the statistics, and a cut may
        // fall inside a character. What is left is still a bound, but not
        // a String anyone should be handed.
        (DataType::Utf8, S::ByteArray(_)) => {
            Node::Str(std::str::from_utf8(side.bytes(stats)?).ok()?)
        }
        (DataType::Binary, S::ByteArray(_)) => Node::Bytes(side.bytes(stats)?),
        (DataType::FixedSizeBinary(width), S::FixedLenByteArray(_)) => {
            let bytes = side.bytes(stats)?;
            if usize::try_from(*width).ok()? != bytes.len() {
                return None;
            }
            if bytes.len() == UUID_WIDTH && is_uuid(column) {
                tagged("uuid", [Node::Bytes(bytes)])
            } else {
                Node::Bytes(bytes)
            }
        }
        (DataType::Date32, S::Int32(typed)) => {
            tagged("date", [Node::Int(i64::from(*side.of(typed)?))])
        }
        // A time of day reads as nanoseconds, whatever its unit.
        (DataType::Time32(TimeUnit::Millisecond), S::Int32(typed)) => {
            Node::Int(i64::from(*side.of(typed)?) * 1_000_000)
        }
        (DataType::Time64(TimeUnit::Microsecond), S::Int64(typed)) => {
            Node::Int(side.of(typed)?.checked_mul(1_000)?)
        }
        (DataType::Time64(TimeUnit::Nanosecond), S::Int64(typed)) => Node::Int(*side.of(typed)?),
        // An INT96 timestamp gets no bounds: writers compared those in
        // ways that differ, and almost no file says which it used.
        (DataType::Timestamp(unit, _), S::Int64(typed)) => {
            let per_second = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => NANOS_PER_SECOND,
            };
            let value = *side.of(typed)?;
            // Euclidean, as for a cell: one millisecond before the epoch
            // is second -1 plus 999 ms.
            let nanos = value.rem_euclid(per_second) * (NANOS_PER_SECOND / per_second);
            tagged(
                "timestamp",
                [Node::Int(value.div_euclid(per_second)), Node::Int(nanos)],
            )
        }
        (DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale), S::Int32(typed)) => {
            decimal(Node::Int(i64::from(*side.of(typed)?)), *scale)
        }
        (DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale), S::Int64(typed)) => {
            decimal(Node::Int(*side.of(typed)?), *scale)
        }
        (DataType::Decimal128(_, scale), S::ByteArray(_) | S::FixedLenByteArray(_)) => {
            decimal(Node::Bytes(unscaled(side.bytes(stats)?, 16)?), *scale)
        }
        (DataType::Decimal256(_, scale), S::ByteArray(_) | S::FixedLenByteArray(_)) => {
            decimal(Node::Bytes(unscaled(side.bytes(stats)?, 32)?), *scale)
        }
        // A type with no order (an interval, a column of nothing but
        // nulls), or statistics of a physical type the column cannot have.
        _ => return None,
    })
}

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// How many bytes a UUID is.
const UUID_WIDTH: usize = 16;

fn tagged<'a, const N: usize>(kind: &'static str, parts: [Node<'a>; N]) -> Node<'a> {
    Node::Ary(iter::once(Node::Sym(kind)).chain(parts).collect())
}

fn decimal(unscaled: Node<'_>, scale: i8) -> Node<'_> {
    tagged("decimal", [unscaled, Node::Int(i64::from(scale))])
}

/// The bytes of an unscaled decimal, if they are the bytes of an integer
/// that the column's type can hold: `most` is the width of that type.
fn unscaled(bytes: &[u8], most: usize) -> Option<&[u8]> {
    (1..=most).contains(&bytes.len()).then_some(bytes)
}

/// NaN is neither the smallest nor the largest of anything: a writer that
/// states one has compared values that do not compare, and a caller who
/// compares with it skips row groups it should have read.
fn float<'a>(value: f64) -> Option<Node<'a>> {
    (!value.is_nan()).then_some(Node::Float(value))
}

/// The compression codec as the symbol name used on the Ruby side.
fn compression_name(codec: CompressionCodec) -> &'static str {
    match codec {
        CompressionCodec::UNCOMPRESSED => "uncompressed",
        CompressionCodec::SNAPPY => "snappy",
        CompressionCodec::GZIP => "gzip",
        CompressionCodec::LZO => "lzo",
        CompressionCodec::BROTLI => "brotli",
        CompressionCodec::LZ4 => "lz4",
        CompressionCodec::ZSTD => "zstd",
        CompressionCodec::LZ4_RAW => "lz4_raw",
    }
}

/// The encoding as the symbol name used on the Ruby side.
#[expect(deprecated, reason = "old files still name the bit-packed encoding")]
fn encoding_name(encoding: Encoding) -> &'static str {
    match encoding {
        Encoding::PLAIN => "plain",
        Encoding::PLAIN_DICTIONARY => "plain_dictionary",
        Encoding::RLE => "rle",
        Encoding::BIT_PACKED => "bit_packed",
        Encoding::DELTA_BINARY_PACKED => "delta_binary_packed",
        Encoding::DELTA_LENGTH_BYTE_ARRAY => "delta_length_byte_array",
        Encoding::DELTA_BYTE_ARRAY => "delta_byte_array",
        Encoding::RLE_DICTIONARY => "rle_dictionary",
        Encoding::BYTE_STREAM_SPLIT => "byte_stream_split",
        Encoding::ALP => "alp",
    }
}

/// Parquet leaf columns, handed out one per Arrow leaf field during a
/// depth-first walk of the Arrow fields they belong to: all the leaves of a
/// file for its root fields, or the leaves below one top-level column for
/// that column.
///
/// arrow-rs keeps its own map from Arrow fields to Parquet leaves private,
/// and the Arrow type alone cannot tell a UUID from any other 16-byte fixed
/// binary. Both trees list their leaves in the same depth-first order, in
/// the standard LIST and MAP layouts and in the legacy ones alike, so
/// position is the map, as long as the walk takes a leaf for every leaf
/// field.
pub(crate) struct Leaves<'a> {
    columns: &'a [ColumnDescPtr],
    next: usize,
}

impl<'a> Leaves<'a> {
    /// `columns` are the Parquet leaves of `fields`, in file order.
    pub(crate) fn new<'f>(
        fields: impl IntoIterator<Item = &'f Field>,
        columns: &'a [ColumnDescPtr],
    ) -> Self {
        // If the two trees ever disagree on the number of leaves, position
        // means nothing: attach no leaf at all rather than the wrong one.
        // A column is then read as its Arrow type alone says, which is the
        // careful reading: strings are checked, 16 bytes stay 16 bytes.
        let aligned = count_leaves(fields) == columns.len();
        Self {
            columns: if aligned { columns } else { &[] },
            next: 0,
        }
    }

    pub(crate) fn next(&mut self) -> Option<&'a ColumnDescriptor> {
        let column = self.columns.get(self.next);
        self.next += 1;
        column.map(|column| column.as_ref())
    }
}

/// How many leaf fields there are among `fields` and below them. Counts
/// with an explicit stack, like `schema_levels`: this runs before anything
/// has bounded how deep a type nests.
pub(crate) fn count_leaves<'a>(fields: impl IntoIterator<Item = &'a Field>) -> usize {
    let mut pending: Vec<&Field> = fields.into_iter().collect();
    let mut leaves = 0;
    while let Some(field) = pending.pop() {
        match field.data_type() {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _)
            | DataType::Map(item, _) => pending.push(item),
            DataType::Struct(members) => {
                pending.extend(members.iter().map(|member| member.as_ref()));
            }
            _ => leaves += 1,
        }
    }
    leaves
}

pub(crate) fn is_uuid(column: &ColumnDescriptor) -> bool {
    matches!(column.logical_type_ref(), Some(LogicalType::Uuid))
}

/// The Parquet physical type as the symbol name used on the Ruby side.
pub(crate) fn physical_type_name(physical: PhysicalType) -> &'static str {
    match physical {
        PhysicalType::BOOLEAN => "boolean",
        PhysicalType::INT32 => "int32",
        PhysicalType::INT64 => "int64",
        PhysicalType::INT96 => "int96",
        PhysicalType::FLOAT => "float",
        PhysicalType::DOUBLE => "double",
        PhysicalType::BYTE_ARRAY => "byte_array",
        PhysicalType::FIXED_LEN_BYTE_ARRAY => "fixed_len_byte_array",
    }
}

/// Everything about a field except its name and nullability.
#[derive(Default)]
struct Shape<'a> {
    kind: &'static str,
    physical: Option<&'static str>,
    precision: Option<i64>,
    scale: Option<i64>,
    unit: Option<&'static str>,
    utc: Option<bool>,
    length: Option<i64>,
    children: Vec<Node<'a>>,
}

fn field_node<'a>(
    field: &'a Field,
    leaves: &mut Leaves<'_>,
    depth: usize,
) -> Result<Node<'a>, ScanError> {
    if depth >= MAX_ARROW_DEPTH {
        // `Opened::load` refuses such a file, so this is not reached. It
        // stays as the bound this recursion can be seen to have.
        return Err(ScanError::Unsupported(format!(
            "schema nests deeper than {MAX_SCHEMA_DEPTH} levels"
        )));
    }
    let mut shape = Shape::default();
    match field.data_type() {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _) => {
            shape.kind = "list";
            shape.children = vec![field_node(item, leaves, depth + 1)?];
        }
        DataType::Map(entries, _) => {
            // Arrow wraps key and value in an "entries" struct that has no
            // counterpart in the Ruby Hash; the children are the pair itself.
            let DataType::Struct(pair) = entries.data_type() else {
                return Err(unexpected(field));
            };
            shape.kind = "map";
            shape.children = field_nodes(pair, leaves, depth + 1)?;
        }
        DataType::Struct(members) => {
            shape.kind = "struct";
            shape.children = field_nodes(members, leaves, depth + 1)?;
        }
        _ => leaf_shape(field, leaves.next(), &mut shape)?,
    }
    Ok(Node::Ary(vec![
        Node::Name(field.name()),
        Node::Sym(shape.kind),
        Node::Bool(field.is_nullable()),
        shape.physical.map_or(Node::Nil, Node::Sym),
        shape.precision.map_or(Node::Nil, Node::Int),
        shape.scale.map_or(Node::Nil, Node::Int),
        shape.unit.map_or(Node::Nil, Node::Sym),
        shape.utc.map_or(Node::Nil, Node::Bool),
        shape.length.map_or(Node::Nil, Node::Int),
        Node::Ary(shape.children),
    ]))
}

fn field_nodes<'a>(
    fields: &'a Fields,
    leaves: &mut Leaves<'_>,
    depth: usize,
) -> Result<Vec<Node<'a>>, ScanError> {
    fields
        .iter()
        .map(|field| field_node(field, leaves, depth))
        .collect()
}

fn leaf_shape(
    field: &Field,
    column: Option<&ColumnDescriptor>,
    shape: &mut Shape<'_>,
) -> Result<(), ScanError> {
    shape.physical = column.map(|column| physical_type_name(column.physical_type()));
    shape.kind = match field.data_type() {
        DataType::Null => "null",
        DataType::Boolean => "boolean",
        DataType::Int8 => "int8",
        DataType::Int16 => "int16",
        DataType::Int32 => "int32",
        DataType::Int64 => "int64",
        DataType::UInt8 => "uint8",
        DataType::UInt16 => "uint16",
        DataType::UInt32 => "uint32",
        DataType::UInt64 => "uint64",
        DataType::Float16 => "float16",
        DataType::Float32 => "float32",
        DataType::Float64 => "float64",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
        DataType::FixedSizeBinary(width) => {
            shape.length = Some(i64::from(*width));
            if *width == 16 && column.is_some_and(is_uuid) {
                "uuid"
            } else {
                "fixed_binary"
            }
        }
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Time32(unit) | DataType::Time64(unit) => {
            shape.unit = Some(unit_name(*unit).ok_or_else(|| unexpected(field))?);
            "time"
        }
        DataType::Timestamp(unit, zone) => {
            shape.unit = Some(unit_name(*unit).ok_or_else(|| unexpected(field))?);
            // Without the embedded Arrow schema the only zone arrow-rs
            // produces is "UTC", for a column adjusted to UTC.
            shape.utc = Some(zone.is_some());
            "timestamp"
        }
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            shape.precision = Some(i64::from(*precision));
            shape.scale = Some(i64::from(*scale));
            "decimal"
        }
        DataType::Interval(_) => "interval",
        _ => return Err(unexpected(field)),
    };
    Ok(())
}

fn unit_name(unit: TimeUnit) -> Option<&'static str> {
    match unit {
        // Parquet has no seconds unit, so arrow-rs cannot derive one.
        TimeUnit::Second => None,
        TimeUnit::Millisecond => Some("ms"),
        TimeUnit::Microsecond => Some("us"),
        TimeUnit::Nanosecond => Some("ns"),
    }
}

/// For Arrow types that a Parquet schema cannot map to once the embedded
/// Arrow schema is ignored. Reaching this means arrow-rs changed its mapping.
fn unexpected(field: &Field) -> ScanError {
    ScanError::Unsupported(format!(
        "column {:?} has the Arrow type {}, which parket does not expect from a Parquet schema",
        field.name(),
        field.data_type()
    ))
}
