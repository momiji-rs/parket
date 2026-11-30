//! The schema of a file being written: the field rows Ruby hands over as
//! one `ColumnSpec` (name, kind, nullable) per column, the Arrow `Schema`
//! of those, and the Parquet root that `ArrowSchemaConverter` makes of it,
//! with the leaf of a uuid column replaced by one that says UUID.

use std::{fmt, sync::Arc};

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use magnus::{Error, RArray, Ruby, Symbol, Value};
use parquet::{
    arrow::ArrowSchemaConverter,
    basic::{LogicalType, Type as PhysicalType},
    schema::types::{Type, TypePtr},
};

use crate::error::ScanError;

/// The unit of a timestamp or of a time of day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unit {
    Milli,
    Micro,
    Nano,
}

impl Unit {
    fn named(name: &str) -> Option<Self> {
        match name {
            "ms" => Some(Self::Milli),
            "us" => Some(Self::Micro),
            "ns" => Some(Self::Nano),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Milli => "ms",
            Self::Micro => "us",
            Self::Nano => "ns",
        }
    }

    fn arrow(self) -> TimeUnit {
        match self {
            Self::Milli => TimeUnit::Millisecond,
            Self::Micro => TimeUnit::Microsecond,
            Self::Nano => TimeUnit::Nanosecond,
        }
    }
}

/// What a column holds: the types `Parket::Field.parse` knows.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    Boolean,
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
    String,
    Binary,
    Date,
    Timestamp { unit: Unit, utc: bool },
    Time(Unit),
    Decimal { precision: u8, scale: i8 },
    Uuid,
    FixedBinary(i32),
}

/// The most digits a decimal has that is stored as an INT32, and as an
/// INT64; `lib/parket/schema.rb` says the same of `physical_type`.
const INT32_DIGITS: u8 = 9;
const INT64_DIGITS: u8 = 18;

/// How many bytes a UUID is.
const UUID_WIDTH: i32 = 16;

/// How the values of a column are kept from the moment they are converted
/// until they are encoded: the vector a `ColumnBuilder` fills.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Storage {
    I32,
    I64,
    I128,
    F32,
    F64,
    /// One byte per value, 0 or 1.
    Bool,
    /// Offsets and bytes.
    Bytes,
    /// Values of this many bytes each, one after the other.
    Fixed(usize),
}

impl Kind {
    pub(crate) fn storage(self) -> Storage {
        match self {
            Self::Boolean => Storage::Bool,
            Self::Int8
            | Self::Int16
            | Self::Int32
            | Self::UInt8
            | Self::UInt16
            | Self::UInt32
            | Self::Date
            | Self::Time(Unit::Milli) => Storage::I32,
            Self::Int64
            | Self::UInt64
            | Self::Timestamp { .. }
            | Self::Time(Unit::Micro | Unit::Nano) => Storage::I64,
            Self::Decimal { precision, .. } if precision <= INT32_DIGITS => Storage::I32,
            Self::Decimal { precision, .. } if precision <= INT64_DIGITS => Storage::I64,
            Self::Decimal { .. } => Storage::I128,
            Self::Float32 => Storage::F32,
            Self::Float64 => Storage::F64,
            Self::String | Self::Binary => Storage::Bytes,
            Self::Uuid => Storage::Fixed(UUID_WIDTH as usize),
            Self::FixedBinary(width) => Storage::Fixed(usize::try_from(width).unwrap_or(0)),
        }
    }

    /// The Arrow type that says what the column is. arrow-rs derives the
    /// Parquet type of the column from it: the physical type and the
    /// annotation a reader goes by.
    fn declared(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::String => DataType::Utf8,
            Self::Binary => DataType::Binary,
            Self::Date => DataType::Date32,
            Self::Timestamp { unit, utc } => {
                // Any zone makes the column one of instants; a reader
                // that ignores the Arrow schema, as parket's does, sees
                // "adjusted to UTC" and nothing of the name.
                DataType::Timestamp(unit.arrow(), utc.then(|| "UTC".into()))
            }
            Self::Time(Unit::Milli) => DataType::Time32(TimeUnit::Millisecond),
            Self::Time(unit) => DataType::Time64(unit.arrow()),
            Self::Decimal { precision, scale } => DataType::Decimal128(precision, scale),
            Self::Uuid => DataType::FixedSizeBinary(UUID_WIDTH),
            Self::FixedBinary(width) => DataType::FixedSizeBinary(width),
        }
    }

    /// The Arrow type of the arrays the column is encoded from: that of
    /// its storage. arrow-rs writes an array by the physical type of its
    /// Parquet column, and takes an Int32 or Int64 array for an INT32 or
    /// INT64 column as it is, where an Int8 array would be widened value
    /// by value into a vector made for the purpose.
    pub(crate) fn held(self) -> DataType {
        match (self.storage(), self) {
            (Storage::I32, _) => DataType::Int32,
            (Storage::I64, _) => DataType::Int64,
            (Storage::F32, _) => DataType::Float32,
            (Storage::F64, _) => DataType::Float64,
            (Storage::Bool, _) => DataType::Boolean,
            (Storage::Bytes, Self::String) => DataType::Utf8,
            (Storage::Bytes, _) => DataType::Binary,
            // A decimal that takes more than an INT64 is the one array
            // whose values arrow-rs has to turn into bytes itself.
            (Storage::I128, _) | (Storage::Fixed(_), _) => self.declared(),
        }
    }
}

/// The type as `Parket::Field#to_s` prints it.
impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let plain = match self {
            Self::Boolean => "boolean",
            Self::Int8 => "int8",
            Self::Int16 => "int16",
            Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::UInt8 => "uint8",
            Self::UInt16 => "uint16",
            Self::UInt32 => "uint32",
            Self::UInt64 => "uint64",
            Self::Float32 => "float32",
            Self::Float64 => "float64",
            Self::String => "string",
            Self::Binary => "binary",
            Self::Date => "date",
            Self::Uuid => "uuid",
            Self::Timestamp { unit, utc: true } => {
                return write!(f, "timestamp({}, UTC)", unit.name())
            }
            Self::Timestamp { unit, utc: false } => return write!(f, "timestamp({})", unit.name()),
            Self::Time(unit) => return write!(f, "time({})", unit.name()),
            Self::Decimal { precision, scale } => {
                return write!(f, "decimal({precision}, {scale})")
            }
            Self::FixedBinary(width) => return write!(f, "fixed_binary({width})"),
        };
        f.write_str(plain)
    }
}

/// One column of the file.
#[derive(Clone, Debug)]
pub(crate) struct ColumnSpec {
    pub(crate) name: String,
    pub(crate) kind: Kind,
    pub(crate) nullable: bool,
}

impl ColumnSpec {
    /// The type as the schema of the writer states it, for a message.
    pub(crate) fn type_text(&self) -> String {
        if self.nullable {
            self.kind.to_string()
        } else {
            format!("{} not null", self.kind)
        }
    }
}

/// A row of `Parket::Schema#to_native`: name, type, nullable,
/// physical_type, precision, scale, unit, utc, length, children. The
/// writer derives the physical type itself, and a column to write has no
/// children.
type FieldRow = (
    String,
    Symbol,
    bool,
    Option<Symbol>,
    Option<i64>,
    Option<i64>,
    Option<Symbol>,
    Option<bool>,
    Option<i64>,
    Value,
);

/// The columns of the schema `rows` describes: what
/// `Parket::Schema#to_native` returns, one Array per column.
///
/// Each row is taken apart on this stack, and what is kept of it is Rust
/// data: no Ruby object of the schema is held on to.
pub(crate) fn columns(ruby: &Ruby, rows: RArray) -> Result<Vec<ColumnSpec>, Error> {
    let mut columns = Vec::with_capacity(rows.len());
    for index in 0..rows.len() {
        let (name, kind, nullable, _physical, precision, scale, unit, utc, length, _children): FieldRow =
            rows.entry(index as isize)?;
        let kind = kind.name()?;
        let unit = unit.map(Symbol::name).transpose()?;
        let found = kind_of(&kind, precision, scale, unit.as_deref(), utc, length);
        let Some(kind) = found else {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!("column {name:?}: the writer has no type {kind}"),
            ));
        };
        columns.push(ColumnSpec {
            name,
            kind,
            nullable,
        });
    }
    if columns.is_empty() {
        return Err(Error::new(
            ruby.exception_arg_error(),
            "a schema needs at least one column",
        ));
    }
    Ok(columns)
}

fn kind_of(
    kind: &str,
    precision: Option<i64>,
    scale: Option<i64>,
    unit: Option<&str>,
    utc: Option<bool>,
    length: Option<i64>,
) -> Option<Kind> {
    Some(match kind {
        "boolean" => Kind::Boolean,
        "int8" => Kind::Int8,
        "int16" => Kind::Int16,
        "int32" => Kind::Int32,
        "int64" => Kind::Int64,
        "uint8" => Kind::UInt8,
        "uint16" => Kind::UInt16,
        "uint32" => Kind::UInt32,
        "uint64" => Kind::UInt64,
        "float32" => Kind::Float32,
        "float64" => Kind::Float64,
        "string" => Kind::String,
        "binary" => Kind::Binary,
        "date" => Kind::Date,
        "uuid" => Kind::Uuid,
        "timestamp" => Kind::Timestamp {
            unit: Unit::named(unit?)?,
            utc: utc?,
        },
        "time" => Kind::Time(Unit::named(unit?)?),
        "decimal" => {
            let precision = u8::try_from(precision?).ok()?;
            let scale = i8::try_from(scale?).ok()?;
            // What a DECIMAL128 holds, and what arrow-rs would otherwise
            // refuse with a panic.
            if !(1..=38).contains(&precision) || scale < 0 || scale as u8 > precision {
                return None;
            }
            Kind::Decimal { precision, scale }
        }
        "fixed_binary" => {
            Kind::FixedBinary(i32::try_from(length?).ok().filter(|width| *width > 0)?)
        }
        _ => return None,
    })
}

/// The two schemas a file is written with.
pub(crate) struct Plan {
    /// The Arrow schema of the arrays the columns are encoded from.
    pub(crate) held: SchemaRef,
    /// The Parquet schema of the file.
    pub(crate) root: TypePtr,
}

/// The name of the root of the Parquet schema, as most writers have it.
const ROOT: &str = "schema";

/// Plans the file of `columns`. Calls arrow-rs, so under `guard`.
pub(crate) fn plan(columns: &[ColumnSpec]) -> Result<Plan, ScanError> {
    let fields = |arrow: fn(Kind) -> DataType| -> Vec<Field> {
        columns
            .iter()
            .map(|column| Field::new(&column.name, arrow(column.kind), column.nullable))
            .collect()
    };
    let declared = Schema::new(fields(Kind::declared));
    let converted = ArrowSchemaConverter::new()
        .schema_root(ROOT)
        .convert(&declared)?;
    let root = converted.root_schema_ptr();
    let root = if columns
        .iter()
        .any(|column| matches!(column.kind, Kind::Uuid))
    {
        with_uuid_leaves(&root, columns)?
    } else {
        root
    };
    Ok(Plan {
        held: Arc::new(Schema::new(fields(Kind::held))),
        root,
    })
}

/// `root` with the leaf of every uuid column replaced by one that says
/// what it is. Arrow has no UUID type that arrow-rs converts without a
/// feature this build leaves out, so such a column is declared as sixteen
/// bytes, and its leaf is put right here.
fn with_uuid_leaves(root: &Type, columns: &[ColumnSpec]) -> Result<TypePtr, ScanError> {
    let leaves = root.get_fields();
    if leaves.len() != columns.len() {
        return Err(ScanError::Format(
            "the Parquet schema does not have one leaf per column".to_owned(),
        ));
    }
    let mut fields = Vec::with_capacity(leaves.len());
    for (leaf, column) in leaves.iter().zip(columns) {
        let field = if matches!(column.kind, Kind::Uuid) {
            let uuid =
                Type::primitive_type_builder(&column.name, PhysicalType::FIXED_LEN_BYTE_ARRAY)
                    .with_repetition(leaf.get_basic_info().repetition())
                    .with_length(UUID_WIDTH)
                    .with_logical_type(Some(LogicalType::Uuid))
                    .build()?;
            Arc::new(uuid)
        } else {
            Arc::clone(leaf)
        };
        fields.push(field);
    }
    let group = Type::group_type_builder(ROOT).with_fields(fields).build()?;
    Ok(Arc::new(group))
}
