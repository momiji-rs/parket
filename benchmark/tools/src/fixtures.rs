//! Test fixtures: small files checked in under `test/fixtures/gen`.

use crate::shapes::{self, Shape};
use crate::{Res, CATS, GENERATOR};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float16Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, IntervalDayTimeArray, ListArray, MapArray, NullArray, RecordBatch,
    StringArray, StructArray, Time32MillisecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_buffer::{i256, IntervalDayTime, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use half::f16;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{
    EnabledStatistics, WriterProperties, WriterPropertiesBuilder, WriterVersion,
};
use parquet::schema::parser::parse_message_type;
use parquet::schema::printer::print_schema;
use parquet::schema::types::{ColumnPath, SchemaDescriptor};
use std::sync::Arc;

/// Where the Parquet schema of a fixture comes from.
pub enum ParquetSchema {
    /// What arrow-rs derives from the Arrow schema.
    Derived,
    /// Derived, printed, then edited. arrow-rs cannot attach UUID, JSON,
    /// ENUM, BSON or a BYTE_ARRAY decimal without features this crate
    /// does not enable. Each `(from, to)` must match exactly once.
    Patched(&'static [(&'static str, &'static str)]),
    /// Written out in full, for layouts arrow-rs never derives.
    Literal(&'static str),
}

/// How the README lists the values.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Listing {
    /// Every value of every column, as a Ruby literal.
    Columns,
    /// The first and last rows; the closed forms are in the notes.
    Rows,
}

/// A property the tests rely on that reading the values back cannot show.
pub enum Check {
    /// Per column, whether every row group's chunk passes the gate parket
    /// uses to read a string column as a dictionary.
    DictionaryOnly(&'static [(&'static str, bool)]),
    /// Every data page is a v2 page, and each chunk has at least this many.
    DataPagesV2(usize),
}

pub struct Fixture {
    /// File stem under `test/fixtures/gen`.
    pub name: &'static str,
    pub about: &'static str,
    /// Markdown bullets for the README: closed forms and what to test.
    pub notes: &'static [&'static str],
    /// What is handed to the writer.
    pub batch: RecordBatch,
    /// What a reader gets back, where that differs from `batch`.
    pub expect: Option<RecordBatch>,
    pub parquet_schema: ParquetSchema,
    pub properties: WriterProperties,
    /// Rows per row group.
    pub row_groups: Vec<usize>,
    pub key_values: &'static [(&'static str, Option<&'static str>)],
    pub listing: Listing,
    /// Top-level columns parket refuses to read; listed without values.
    pub unsupported: &'static [&'static str],
    pub checks: Vec<Check>,
}

impl Fixture {
    pub fn file_name(&self) -> String {
        format!("{}.parquet", self.name)
    }

    pub fn expected(&self) -> &RecordBatch {
        self.expect.as_ref().unwrap_or(&self.batch)
    }

    fn schema_descriptor(&self) -> Res<Option<SchemaDescriptor>> {
        let message = match &self.parquet_schema {
            ParquetSchema::Derived => return Ok(None),
            ParquetSchema::Literal(message) => message.to_string(),
            ParquetSchema::Patched(patches) => {
                let derived = ArrowSchemaConverter::new().convert(&self.batch.schema())?;
                let mut printed = Vec::new();
                print_schema(&mut printed, derived.root_schema());
                let mut message = String::from_utf8(printed)?;
                for (from, to) in *patches {
                    if message.matches(from).count() != 1 {
                        return Err(format!(
                            "{}: patch {from:?} does not match exactly once in\n{message}",
                            self.name
                        )
                        .into());
                    }
                    message = message.replacen(from, to, 1);
                }
                message
            }
        };
        Ok(Some(SchemaDescriptor::new(Arc::new(parse_message_type(
            &message,
        )?))))
    }

    /// The file's bytes. Encoding is deterministic: the same build always
    /// produces the same bytes.
    pub fn encode(&self) -> Res<Vec<u8>> {
        let mut options = ArrowWriterOptions::new()
            .with_properties(self.properties.clone())
            .with_skip_arrow_metadata(true);
        if let Some(descriptor) = self.schema_descriptor()? {
            options = options.with_parquet_schema(descriptor);
        }
        let mut writer =
            ArrowWriter::try_new_with_options(Vec::new(), self.batch.schema(), options)?;
        writer.write(&self.batch)?;
        Ok(writer.into_inner()?)
    }
}

fn properties() -> WriterPropertiesBuilder {
    WriterProperties::builder().set_created_by(GENERATOR.to_string())
}

fn key_values(pairs: &[(&str, Option<&str>)]) -> Option<Vec<KeyValue>> {
    Some(
        pairs
            .iter()
            .map(|(key, value)| KeyValue::new(key.to_string(), value.map(str::to_string)))
            .collect(),
    )
}

type Column = (String, bool, ArrayRef);

fn col(name: &str, nullable: bool, array: impl Array + 'static) -> Column {
    (name.to_string(), nullable, Arc::new(array))
}

fn batch(columns: Vec<Column>) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, nullable, array)| Field::new(name, array.data_type().clone(), *nullable))
        .collect();
    let arrays = columns.into_iter().map(|c| c.2).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("columns match their schema")
}

fn validity(lengths: &[Option<usize>]) -> Option<NullBuffer> {
    lengths
        .iter()
        .any(Option::is_none)
        .then(|| NullBuffer::from(lengths.iter().map(Option::is_some).collect::<Vec<bool>>()))
}

fn offsets(lengths: &[Option<usize>]) -> OffsetBuffer<i32> {
    OffsetBuffer::from_lengths(lengths.iter().map(|l| l.unwrap_or(0)))
}

/// A list column from its flattened values and per-row lengths; `None` is
/// a null list. `element` names the child and says whether it is nullable.
fn list(element: (&str, bool), values: ArrayRef, lengths: &[Option<usize>]) -> ListArray {
    let field = Arc::new(Field::new(element.0, values.data_type().clone(), element.1));
    ListArray::new(field, offsets(lengths), values, validity(lengths))
}

/// A map column with the canonical `key_value` / `key` / `value` names.
fn map(keys: ArrayRef, values: ArrayRef, lengths: &[Option<usize>]) -> MapArray {
    let fields = Fields::from(vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", values.data_type().clone(), true),
    ]);
    let entries = StructArray::new(fields.clone(), vec![keys, values], None);
    let field = Arc::new(Field::new("key_value", DataType::Struct(fields), false));
    MapArray::new(field, offsets(lengths), entries, validity(lengths), false)
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// The 16 bytes of a UUID written in the usual 8-4-4-4-12 form.
pub fn uuid(text: &str) -> [u8; 16] {
    let hex: Vec<u8> = text.bytes().filter(|b| *b != b'-').collect();
    assert_eq!(hex.len(), 32, "malformed UUID literal {text}");
    let mut bytes = [0u8; 16];
    for (byte, pair) in bytes.iter_mut().zip(hex.as_chunks::<2>().0) {
        let pair = std::str::from_utf8(pair).expect("ASCII hex");
        *byte = u8::from_str_radix(pair, 16).expect("hex digits");
    }
    bytes
}

const UUID_A: &str = "00010203-0405-0607-0809-0a0b0c0d0e0f";
const UUID_B: &str = "550e8400-e29b-41d4-a716-446655440000";
const UUID_C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
const UUID_D: &str = "123e4567-e89b-12d3-a456-426614174000";

fn fixed<const N: usize>(values: &[Option<[u8; N]>]) -> FixedSizeBinaryArray {
    FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.iter().copied(), N as i32)
        .expect("every value has the declared width")
}

fn uuids(values: &[Option<&str>]) -> FixedSizeBinaryArray {
    fixed(&values.iter().map(|v| v.map(uuid)).collect::<Vec<_>>())
}

fn decimal128(values: Vec<Option<i128>>, precision: u8, scale: i8) -> Decimal128Array {
    Decimal128Array::from(values)
        .with_precision_and_scale(precision, scale)
        .expect("values fit the precision")
}

/// Every fixture, in README order.
pub fn all() -> Vec<Fixture> {
    vec![
        primitives(),
        decimals(),
        temporal(),
        nested(),
        legacy_list(),
        uuid_fixture(),
        misc(),
        dict(),
        v2_zstd(),
        codecs(),
        rg8(),
        nested_rg(),
        readme(),
        names(),
        dup_names(),
        wide1000(),
        empty(),
    ]
}

#[rustfmt::skip] // one column per line reads as a table
    fn primitives() -> Fixture {
        let batch = batch(vec![
            col("bool", true, BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(false), Some(false), Some(true), None])),
            col("i8", true, Int8Array::from(vec![Some(i8::MIN), Some(i8::MAX), None, Some(0), Some(-1), Some(1), Some(42), Some(-42)])),
            col("i16", true, Int16Array::from(vec![Some(i16::MIN), Some(i16::MAX), None, Some(0), Some(-1), Some(1), Some(1000), Some(-1000)])),
            col("i32", true, Int32Array::from(vec![Some(i32::MIN), Some(i32::MAX), None, Some(0), Some(-1), Some(1), Some(100_000), Some(-100_000)])),
            // 2^62 - 1 and -2^62 are the last values Ruby stores as a Fixnum.
            col("i64", true, Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX), None, Some(0), Some((1 << 62) - 1), Some(1 << 62), Some(-(1 << 62)), Some(-(1 << 62) - 1)])),
            col("u8", true, UInt8Array::from(vec![Some(0), Some(u8::MAX), None, Some(1), Some(127), Some(128), Some(200), Some(7)])),
            col("u16", true, UInt16Array::from(vec![Some(0), Some(u16::MAX), None, Some(1), Some(32_767), Some(32_768), Some(50_000), Some(7)])),
            col("u32", true, UInt32Array::from(vec![Some(0), Some(u32::MAX), None, Some(1), Some(2_147_483_647), Some(2_147_483_648), Some(3_000_000_000), Some(7)])),
            col("u64", true, UInt64Array::from(vec![Some(0), Some(u64::MAX), None, Some(1), Some((1 << 62) - 1), Some(1 << 62), Some(1 << 63), Some(7)])),
            col("f16", true, Float16Array::from(vec![Some(f16::from_f32(1.5)), Some(f16::MAX), None, Some(f16::NAN), Some(f16::NEG_ZERO), Some(f16::INFINITY), Some(f16::NEG_INFINITY), Some(f16::from_f32(0.1))])),
            col("f32", true, Float32Array::from(vec![Some(0.1), Some(f32::MAX), None, Some(f32::NAN), Some(-0.0), Some(f32::INFINITY), Some(f32::NEG_INFINITY), Some(f32::from_bits(1))])),
            col("f64", true, Float64Array::from(vec![Some(0.1), Some(f64::MAX), None, Some(f64::NAN), Some(-0.0), Some(f64::INFINITY), Some(f64::NEG_INFINITY), Some(f64::from_bits(1))])),
            col("str", true, StringArray::from(vec![Some(""), Some("h\u{e9}llo \u{1F980}"), None, Some("a\0b"), Some("\u{65e5}\u{672c}\u{8a9e}"), Some("plain ascii"), Some("  padded  "), Some("line\nbreak")])),
            col("bin", true, BinaryArray::from(vec![Some(&b""[..]), Some(&b"\xff\x00\xfe"[..]), None, Some(&b"x"[..]), Some(&b"\xc3\x28"[..]), Some(&b"\x00\x01\x02\x03"[..]), Some(&b"plain ascii"[..]), Some(&b"\xe6\x97\xa5"[..])])),
            col("fsb4", true, fixed(&[Some(*b"abcd"), Some([0, 255, 1, 2]), None, Some(*b"wxyz"), Some([0; 4]), Some([255; 4]), Some(*b"1234"), Some([0xde, 0xad, 0xbe, 0xef])])),
            col("req_i32", false, Int32Array::from(vec![1, -2, 3, -4, 5, -6, 7, -8])),
            col("req_str", false, StringArray::from(vec!["a", "b", "c", "d", "e", "f", "g", "h"])),
        ]);
        Fixture {
            name: "primitives",
            about: "Every primitive type at its limits, with a null in row 2 of each OPTIONAL column.",
            notes: &[
                "`i64` and `u64` rows 4 to 7 straddle the Fixnum range (`2**62 - 1` is the last Fixnum).",
                "`f32` row 0 is `0.1f32`, which widens exactly to `0.10000000149011612`; row 7 is the smallest subnormal.",
                "`f16` row 7 is the half-precision float nearest to 0.1.",
                "`bin` row 4 is not valid UTF-8 and row 7 is the UTF-8 encoding of \"日\"; both stay ASCII-8BIT.",
                "`req_i32` and `req_str` are REQUIRED, so their `Field#nullable` is false.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties().build(),
            row_groups: vec![8],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
    }

#[rustfmt::skip] // one column per line reads as a table
    fn decimals() -> Fixture {
        const NINES_38: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
        let nines_76 = i256::from_string(&"9".repeat(76)).expect("76 digits fit 256 bits");
        let ten_pow_38 = i256::from_string(&format!("1{}", "0".repeat(38))).expect("fits");
        let d256 = Decimal256Array::from(vec![
            Some(nines_76),
            Some(i256::ZERO.wrapping_sub(nines_76)),
            None,
            Some(i256::ZERO),
            Some(i256::ONE),
            Some(ten_pow_38),
        ])
        .with_precision_and_scale(76, 38)
        .expect("values fit the precision");
        let columns = |d_bytes: ArrayRef| {
            vec![
                col("d_i32", true, decimal128(vec![Some(12_345), Some(-999_999_999), None, Some(0), Some(1), Some(-1)], 9, 2)),
                col("d_i64", true, decimal128(vec![Some(999_999_999_999_999_999), Some(-999_999_999_999_999_999), None, Some(0), Some(10_000), Some(-1)], 18, 4)),
                col("d_flba", true, decimal128(vec![Some(NINES_38), Some(-NINES_38), None, Some(0), Some(1), Some(-12_345_678_901_234_567_890)], 38, 10)),
                ("d_bytes".to_string(), true, d_bytes),
                col("d_scale0", true, decimal128(vec![Some(42), Some(-7), None, Some(0), Some(99_999), Some(-99_999)], 5, 0)),
                col("d256", true, d256.clone()),
            ]
        };
        // Big-endian two's complement of the unscaled value, in as few bytes
        // as it needs: 12345, -9999999999, null, 0, 1, -1.
        let raw = BinaryArray::from(vec![
            Some(&[0x30u8, 0x39][..]),
            Some(&[0xfd, 0xab, 0xf4, 0x1c, 0x01][..]),
            None,
            Some(&[0x00][..]),
            Some(&[0x01][..]),
            Some(&[0xff][..]),
        ]);
        let read = decimal128(vec![Some(12_345), Some(-9_999_999_999), None, Some(0), Some(1), Some(-1)], 10, 2);
        Fixture {
            name: "decimals",
            about: "DECIMAL on each physical type: INT32, INT64, FIXED_LEN_BYTE_ARRAY and BYTE_ARRAY, plus a 256-bit column.",
            notes: &[
                "`d_bytes` stores each value in a different number of bytes (2, 5, 1, 1, 1).",
                "`d_scale0` has scale 0 and still reads as `BigDecimal`.",
                "`d256` is decimal(76, 38) on FIXED_LEN_BYTE_ARRAY(32): row 0 is 76 nines, row 4 is `1e-38`, row 5 is exactly 1.",
            ],
            batch: batch(columns(Arc::new(raw))),
            expect: Some(batch(columns(Arc::new(read)))),
            parquet_schema: ParquetSchema::Patched(&[(
                "OPTIONAL BYTE_ARRAY d_bytes;",
                "OPTIONAL BYTE_ARRAY d_bytes (DECIMAL(10,2));",
            )]),
            properties: properties().build(),
            row_groups: vec![6],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
    }

#[rustfmt::skip] // one column per line reads as a table
    fn temporal() -> Fixture {
        // Rows: epoch, 2023-11-14 22:13:20.123456789, null, one unit before
        // the epoch, 1900-01-01, the latest and the earliest value in range.
        let ms = vec![Some(0), Some(1_700_000_000_123), None, Some(-1), Some(-2_208_988_800_000), Some(253_402_300_799_999), Some(-62_135_596_800_000)];
        let us = vec![Some(0), Some(1_700_000_000_123_456), None, Some(-1), Some(-2_208_988_800_000_000), Some(253_402_300_799_999_999), Some(-62_135_596_800_000_000)];
        let ns = vec![Some(0), Some(1_700_000_000_123_456_789), None, Some(-1), Some(-2_208_988_800_000_000_000), Some(i64::MAX), Some(i64::MIN)];
        let batch = batch(vec![
            col("date", true, Date32Array::from(vec![Some(0), Some(19_782), None, Some(-1), Some(-25_567), Some(2_932_896), Some(-719_162)])),
            col("time_ms", true, Time32MillisecondArray::from(vec![Some(0), Some(45_296_789), None, Some(1), Some(3_600_000), Some(86_399_999), Some(1_000)])),
            col("time_us", true, Time64MicrosecondArray::from(vec![Some(0), Some(45_296_789_012), None, Some(1), Some(3_600_000_000), Some(86_399_999_999), Some(1_000_000)])),
            col("time_ns", true, Time64NanosecondArray::from(vec![Some(0), Some(45_296_789_012_345), None, Some(1), Some(3_600_000_000_000), Some(86_399_999_999_999), Some(1_000_000_000)])),
            col("ts_ms", true, TimestampMillisecondArray::from(ms.clone())),
            col("ts_us", true, TimestampMicrosecondArray::from(us.clone())),
            col("ts_ns", true, TimestampNanosecondArray::from(ns.clone())),
            col("ts_ms_utc", true, TimestampMillisecondArray::from(ms).with_timezone("UTC")),
            col("ts_us_utc", true, TimestampMicrosecondArray::from(us).with_timezone("UTC")),
            col("ts_ns_utc", true, TimestampNanosecondArray::from(ns).with_timezone("UTC")),
        ]);
        Fixture {
            name: "temporal",
            about: "DATE, TIME and TIMESTAMP in every unit, both UTC-adjusted and naive.",
            notes: &[
                "The naive columns (`ts_ms`, `ts_us`, `ts_ns`) hold the same raw integers as the `_utc` ones; only `Field#utc?` differs.",
                "Rows: epoch, 2023-11-14 22:13:20.123456789, null, one unit before the epoch, 1900-01-01, the latest value, the earliest value.",
                "The latest and earliest `ts_ns` values are the int64 extremes, 2262-04-11 and 1677-09-21.",
                "`time_*` values read as Integer nanoseconds since midnight, whatever the stored unit.",
                "`date` rows 5 and 6 are 9999-12-31 and 0001-01-01 in the proleptic Gregorian calendar. `Date.jd` builds a Date that prints 0001-01-03 (Julian) for row 6 but compares equal to the literal below.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties().build(),
            row_groups: vec![7],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
    }

#[rustfmt::skip] // one column per line reads as a table
    fn nested() -> Fixture {
        let inner_lists = list(
            ("element", true),
            strings(&[Some("a"), None, Some("b"), Some("c"), Some("d")]),
            &[Some(2), None, Some(0), Some(1), Some(0), Some(2), None],
        );
        let pair_fields = Fields::from(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let pair = StructArray::new(
            pair_fields,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, None, Some(3), None, Some(6)])),
                strings(&[Some("a"), None, Some("b"), None, None, Some("f")]),
            ],
            Some(NullBuffer::from(vec![true, false, true, true, true, true])),
        );
        let inner_fields = Fields::from(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("tags", DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))), true),
        ]);
        let inner = StructArray::new(
            inner_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None, None, None, Some(5), Some(6)])),
                Arc::new(list(
                    ("element", true),
                    strings(&[Some("x"), Some("y"), None, Some("z")]),
                    &[Some(2), None, None, None, Some(0), Some(2)],
                )),
            ],
            Some(NullBuffer::from(vec![true, false, false, true, true, true])),
        );
        let deep = StructArray::new(
            Fields::from(vec![
                Field::new("inner", DataType::Struct(inner_fields), true),
                Field::new("flag", DataType::Boolean, true),
            ]),
            vec![
                Arc::new(inner),
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), None, Some(true), Some(false)])),
            ],
            Some(NullBuffer::from(vec![true, false, true, true, true, true])),
        );
        let item_fields = Fields::from(vec![
            Field::new("id", DataType::FixedSizeBinary(16), true),
            Field::new("n", DataType::Int32, true),
        ]);
        let items = StructArray::new(
            item_fields,
            vec![
                Arc::new(uuids(&[Some(UUID_A), Some(UUID_B), Some(UUID_C), None, None])),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3), None, Some(5)])),
            ],
            Some(NullBuffer::from(vec![true, true, true, false, true])),
        );
        let batch = batch(vec![
            col("id", false, Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
            col("list", true, list(
                ("element", true),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4), Some(5), Some(6), None])),
                &[Some(3), None, Some(0), Some(1), Some(2), Some(1)],
            )),
            col("list_str", true, list(
                ("element", true),
                strings(&[Some("a"), None, Some("bc"), Some(""), Some("d"), Some("e"), Some("f"), Some("g")]),
                &[Some(2), None, Some(0), Some(2), Some(1), Some(3)],
            )),
            col("list_list", true, list(
                ("element", true),
                Arc::new(inner_lists),
                &[Some(3), None, Some(0), Some(1), Some(2), Some(1)],
            )),
            col("map", true, map(
                strings(&[Some("a"), Some("b"), Some("c"), Some("k"), Some("k"), Some("x"), Some("y"), Some("z")]),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(1), Some(2), Some(10), Some(20), Some(30)])),
                &[Some(2), None, Some(0), Some(1), Some(2), Some(3)],
            )),
            col("map_int", true, map(
                Arc::new(Int64Array::from(vec![1, 2, -5, i64::MAX, 0, 1])),
                strings(&[Some("one"), None, Some("neg"), Some("max"), Some("zero"), Some("uno")]),
                &[Some(2), None, Some(0), Some(1), Some(1), Some(2)],
            )),
            col("struct", true, pair),
            col("deep", true, deep),
            col("list_struct", true, list(
                ("element", true),
                Arc::new(items),
                &[Some(2), None, Some(0), Some(1), Some(2), Some(0)],
            )),
            col("after", false, Int32Array::from(vec![10, 11, 12, 13, 14, 15])),
        ]);
        Fixture {
            name: "nested",
            about: "LIST, MAP and STRUCT with a null at every level, empty containers, and a UUID leaf inside list<struct>.",
            notes: &[
                "Row 1 is null in every nested column and row 2 is empty where the type allows it.",
                "`map` row 4 stores the key \"k\" twice (values 1 then 2); the last value wins.",
                "`map_int` has Integer keys, which stay Integer.",
                "`list_struct` row 4 holds a null struct followed by a struct whose `id` is null.",
                "`id` and `after` are REQUIRED scalars on either side of the nested columns, to catch a leaf walk that drifts.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Patched(&[(
                "OPTIONAL FIXED_LEN_BYTE_ARRAY (16) id;",
                "OPTIONAL FIXED_LEN_BYTE_ARRAY (16) id (UUID);",
            )]),
            properties: properties().build(),
            row_groups: vec![6],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
    }

fn legacy_list() -> Fixture {
    let tuple_fields = Fields::from(vec![
        Field::new("id", DataType::FixedSizeBinary(16), false),
        Field::new("n", DataType::Int32, true),
    ]);
    let tuples = StructArray::new(
        tuple_fields,
        vec![
            Arc::new(uuids(&[Some(UUID_A), Some(UUID_B), Some(UUID_C)])),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
        ],
        None,
    );
    let singles = StructArray::new(
        Fields::from(vec![Field::new("s", DataType::Utf8, true)]),
        vec![strings(&[Some("p"), None, Some("q")])],
        None,
    );
    let batch = batch(vec![
        col("id", false, Int32Array::from(vec![0, 1, 2, 3])),
        col(
            "two_level",
            true,
            list(
                ("element", false),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                &[Some(2), None, Some(0), Some(1)],
            ),
        ),
        col(
            "tuples",
            true,
            list(
                ("array", false),
                Arc::new(tuples),
                &[Some(2), None, Some(0), Some(1)],
            ),
        ),
        col(
            "singles",
            true,
            list(
                ("singles_tuple", false),
                Arc::new(singles),
                &[Some(1), None, Some(0), Some(2)],
            ),
        ),
        col(
            "bare",
            false,
            list(
                ("bare", false),
                Arc::new(Int32Array::from(vec![7, 8, 9])),
                &[Some(2), Some(0), Some(1), Some(0)],
            ),
        ),
        col(
            "after",
            false,
            uuids(&[Some(UUID_D), Some(UUID_A), Some(UUID_B), Some(UUID_C)]),
        ),
    ]);
    Fixture {
            name: "legacy_list",
            about: "The pre-standard LIST encodings: a two-level list, a repeated group that is itself the element, and a bare repeated field.",
            notes: &[
                "arrow-rs never derives these layouts. The writer is handed this schema together with Arrow lists that have the same definition and repetition levels.",
                "`tuples` and `after` carry UUID leaves on either side of the legacy groups: UUID detection walks Parquet leaves beside the Arrow fields and must stay in step here.",
                "`bare` is a REQUIRED list (a repeated field cannot be null), so its rows are empty rather than nil.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Literal(
                "message schema {
  required int32 id;
  optional group two_level (LIST) {
    repeated int32 element;
  }
  optional group tuples (LIST) {
    repeated group array {
      required fixed_len_byte_array(16) id (UUID);
      optional int32 n;
    }
  }
  optional group singles (LIST) {
    repeated group singles_tuple {
      optional binary s (STRING);
    }
  }
  repeated int32 bare;
  required fixed_len_byte_array(16) after (UUID);
}",
            ),
            properties: properties().build(),
            row_groups: vec![4],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
}

#[rustfmt::skip] // one column per line reads as a table
    fn uuid_fixture() -> Fixture {
        let batch = batch(vec![
            col("id", false, uuids(&[Some(UUID_A), Some(UUID_B), Some(UUID_C), Some("00000000-0000-0000-0000-000000000000")])),
            col("maybe", true, uuids(&[Some(UUID_D), None, Some(UUID_A), None])),
            col("raw16", false, uuids(&[Some(UUID_A), Some(UUID_B), Some(UUID_C), Some("00000000-0000-0000-0000-000000000000")])),
        ]);
        Fixture {
            name: "uuid",
            about: "FIXED_LEN_BYTE_ARRAY(16) with and without the UUID logical type.",
            notes: &[
                "`raw16` holds the same bytes as `id` but is not annotated, so it stays a 16-byte ASCII-8BIT String.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Patched(&[
                ("REQUIRED FIXED_LEN_BYTE_ARRAY (16) id;", "REQUIRED FIXED_LEN_BYTE_ARRAY (16) id (UUID);"),
                ("OPTIONAL FIXED_LEN_BYTE_ARRAY (16) maybe;", "OPTIONAL FIXED_LEN_BYTE_ARRAY (16) maybe (UUID);"),
            ]),
            properties: properties().build(),
            row_groups: vec![4],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &[],
            checks: vec![],
        }
    }

#[rustfmt::skip] // one column per line reads as a table
    fn misc() -> Fixture {
        let batch = batch(vec![
            col("id", false, Int32Array::from(vec![1, 2, 3])),
            col("nothing", true, NullArray::new(3)),
            col("json", true, StringArray::from(vec![Some("{\"a\":1}"), None, Some("[]")])),
            col("enum", true, BinaryArray::from(vec![Some(&b"RED"[..]), Some(&b"GREEN"[..]), None])),
            col("bson", true, BinaryArray::from(vec![Some(&b"\x05\x00\x00\x00\x00"[..]), None, Some(&b"\x05\x00\x00\x00\x00"[..])])),
            col("interval", true, IntervalDayTimeArray::from(vec![Some(IntervalDayTime::new(1, 500)), None, Some(IntervalDayTime::new(0, 0))])),
        ]);
        Fixture {
            name: "misc",
            about: "The rarely seen annotations: the Null type, JSON, ENUM, BSON and INTERVAL.",
            notes: &[
                "`nothing` is INT32 annotated UNKNOWN: every value is nil.",
                "`json` reads as a UTF-8 String; `enum` and `bson` follow Arrow and read as ASCII-8BIT.",
                "`interval` is unsupported: a scan that selects it raises `Parket::UnsupportedError`, and a scan of the other columns works.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Patched(&[
                ("OPTIONAL BYTE_ARRAY json (STRING);", "OPTIONAL BYTE_ARRAY json (JSON);"),
                ("OPTIONAL BYTE_ARRAY enum;", "OPTIONAL BYTE_ARRAY enum (ENUM);"),
                ("OPTIONAL BYTE_ARRAY bson;", "OPTIONAL BYTE_ARRAY bson (BSON);"),
            ]),
            properties: properties().build(),
            row_groups: vec![3],
            key_values: &[],
            listing: Listing::Columns,
            unsupported: &["interval"],
            checks: vec![],
        }
    }

#[rustfmt::skip] // one column per line reads as a table
    fn dict() -> Fixture {
        let rows = 0..600u64;
        let batch = batch(vec![
            col("cat", true, rows.clone().map(|i| (i % 10 != 9).then_some(CATS[(i % 5) as usize])).collect::<StringArray>()),
            col("code", false, rows.clone().map(|i| Some(format!("code-{:02}", i % 50))).collect::<StringArray>()),
            col("fallback", true, rows.clone().map(|i| Some(format!("value-{i:04}"))).collect::<StringArray>()),
            col("plain", true, rows.map(|i| Some(format!("p{i}"))).collect::<StringArray>()),
        ]);
        Fixture {
            name: "dict",
            about: "String columns that are fully dictionary-encoded, partly dictionary-encoded, and plain.",
            notes: &[
                "Row `i` of 600: `cat` is nil when `i % 10 == 9`, else `%w[alpha beta gamma delta epsilon][i % 5]`; `code` is `format(\"code-%02d\", i % 50)`; `fallback` is `format(\"value-%04d\", i)`; `plain` is `\"p#{i}\"`.",
                "`cat` and `code` pass the dictionary gate in every row group (a dictionary page, and every data page RLE_DICTIONARY).",
                "`fallback` starts each chunk dictionary-encoded and falls back to PLAIN once its 300-byte dictionary limit is hit, so it has a dictionary page but fails the gate.",
                "`plain` has dictionary encoding switched off.",
                "Data pages hold 50 rows, so each 200-row chunk spans four pages that share one dictionary.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(200))
                .set_data_page_row_count_limit(50)
                .set_write_batch_size(50)
                .set_column_dictionary_page_size_limit(ColumnPath::from("fallback"), 300)
                .set_column_dictionary_enabled(ColumnPath::from("plain"), false)
                .build(),
            row_groups: vec![200, 200, 200],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![Check::DictionaryOnly(&[
                ("cat", true),
                ("code", true),
                ("fallback", false),
                ("plain", false),
            ])],
        }
    }

fn v2_zstd() -> Fixture {
    let rows = 0..23u64;
    let mut tag_values = Vec::new();
    let mut tag_lengths = Vec::new();
    for i in rows.clone() {
        if i % 4 == 3 {
            tag_lengths.push(None);
        } else {
            tag_lengths.push(Some((i % 4) as usize));
            tag_values.extend((0..i % 4).map(|k| Some(format!("t{i}-{k}"))));
        }
    }
    let batch = batch(vec![
        col(
            "id",
            false,
            Int64Array::from_iter_values(rows.clone().map(|i| i as i64)),
        ),
        col(
            "s",
            true,
            rows.clone()
                .map(|i| (i % 3 != 0).then(|| format!("s{i}")))
                .collect::<StringArray>(),
        ),
        col(
            "cat",
            false,
            rows.clone()
                .map(|i| Some(CATS[(i % 5) as usize]))
                .collect::<StringArray>(),
        ),
        col(
            "flag",
            true,
            rows.map(|i| (i % 7 != 6).then_some(i % 2 == 0))
                .collect::<BooleanArray>(),
        ),
        col(
            "tags",
            true,
            list(
                ("element", true),
                Arc::new(StringArray::from(tag_values)),
                &tag_lengths,
            ),
        ),
    ]);
    Fixture {
            name: "v2_zstd",
            about: "Data page v2 with zstd, five rows per page, and the v2-only encodings.",
            notes: &[
                "Row `i` of 23: `id` is `i`; `s` is nil when `i % 3 == 0`, else `\"s#{i}\"`; `cat` is `%w[alpha beta gamma delta epsilon][i % 5]`; `flag` is nil when `i % 7 == 6`, else `i.even?`; `tags` is nil when `i % 4 == 3`, else `Array.new(i % 4) { |k| \"t#{i}-#{k}\" }`.",
                "`id` and `s` have dictionary encoding off, so they use DELTA_BINARY_PACKED and DELTA_BYTE_ARRAY; `flag` uses RLE.",
                "The scalar chunks have five data pages each and `tags` has three, so `offset:` and `limit:` land inside and across pages.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_data_page_row_count_limit(5)
                .set_write_batch_size(5)
                .set_column_dictionary_enabled(ColumnPath::from("id"), false)
                .set_column_dictionary_enabled(ColumnPath::from("s"), false)
                .build(),
            row_groups: vec![23],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![Check::DataPagesV2(3)],
        }
}

fn codecs() -> Fixture {
    const NAMES: [&str; 7] = [
        "uncompressed",
        "snappy",
        "gzip",
        "brotli",
        "lz4",
        "lz4_raw",
        "zstd",
    ];
    let codec = |name: &str| match name {
        "uncompressed" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "gzip" => Compression::GZIP(GzipLevel::default()),
        "brotli" => Compression::BROTLI(BrotliLevel::default()),
        "lz4" => Compression::LZ4,
        "lz4_raw" => Compression::LZ4_RAW,
        _ => Compression::ZSTD(ZstdLevel::default()),
    };
    let mut builder = properties();
    let mut columns = Vec::new();
    for name in NAMES {
        builder = builder.set_column_compression(ColumnPath::from(name), codec(name));
        let values: StringArray = (0..100).map(|i| Some(format!("{name}-{i:03}"))).collect();
        columns.push(col(name, false, values));
    }
    Fixture {
            name: "codecs",
            about: "One REQUIRED string column per compression codec the extension is built with.",
            notes: &[
                "Row `i` of 100 in column `c` is `format(\"%s-%03d\", c, i)`, for example `\"gzip-042\"`.",
                "`lz4` is the Hadoop-framed LZ4 codec; `lz4_raw` is the block format.",
            ],
            batch: batch(columns),
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: builder.build(),
            row_groups: vec![100],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
}

const RG8_KEY_VALUES: &[(&str, Option<&str>)] = &[
    ("purpose", Some("row-group pushdown tests")),
    ("empty", Some("")),
    ("no_value", None),
    (
        "unicode \u{3ba}\u{3bb}\u{3b5}\u{3b9}\u{3b4}\u{3af}",
        Some("\u{5024} \u{2713}"),
    ),
];

#[rustfmt::skip] // one column per line reads as a table
    fn rg8() -> Fixture {
        let rows = 0..1000u64;
        let batch = batch(vec![
            col("id", false, Int64Array::from_iter_values(rows.clone().map(|i| i as i64))),
            col("n", true, rows.clone().map(|i| (i % 7 != 3).then_some(i as i32 * 3 - 1000)).collect::<Int32Array>()),
            col("x", true, rows.clone().map(|i| (i % 11 != 5).then_some(i as f64 * 0.25)).collect::<Float64Array>()),
            col("s", true, rows.clone().map(|i| (i % 5 != 4).then(|| format!("row-{i}"))).collect::<StringArray>()),
            col("g", false, rows.clone().map(|i| Some(format!("g{}", i / 125))).collect::<StringArray>()),
            col("d", true, rows.clone().map(|i| (i % 13 != 0).then_some(i as i32)).collect::<Date32Array>()),
            col("sparse", true, rows.clone().map(|i| ((i / 125) % 2 == 1).then_some(i as i32)).collect::<Int32Array>()),
            col("flag", false, rows.map(|i| Some(i % 2 == 0)).collect::<BooleanArray>()),
        ]);
        Fixture {
            name: "rg8",
            about: "1000 rows in eight row groups of 125, every column a closed form of the row index.",
            notes: &[
                "Row group `g` holds rows `125 * g ... 125 * (g + 1)`.",
                "Row `i`: `id` is `i`; `n` is nil when `i % 7 == 3`, else `i * 3 - 1000`; `x` is nil when `i % 11 == 5`, else `i * 0.25`; `s` is nil when `i % 5 == 4`, else `\"row-#{i}\"`; `g` is `\"g#{i / 125}\"`; `d` is nil when `i % 13 == 0`, else `Date.new(1970, 1, 1) + i`; `sparse` is `i` in the odd row groups and nil in the even ones; `flag` is `i.even?`.",
                "`sparse` is entirely null in row groups 0, 2, 4 and 6, so their statistics have no min or max.",
                "`g` is constant within a row group, so its statistics have `min == max`.",
                "The file key-value metadata is `{\"purpose\" => \"row-group pushdown tests\", \"empty\" => \"\", \"no_value\" => nil, \"unicode κλειδί\" => \"値 ✓\"}`.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(125))
                .set_key_value_metadata(key_values(RG8_KEY_VALUES))
                .build(),
            row_groups: vec![125; 8],
            key_values: RG8_KEY_VALUES,
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
    }

fn nested_rg() -> Fixture {
    let nested = shapes::catalog()
        .into_iter()
        .find(|s| s.name == "nested")
        .expect("nested shape");
    let shape = Shape { rows: 60, ..nested };
    Fixture {
            name: "nested_rg",
            about: "The benchmark nested shape cut to 60 rows in four row groups of 15: lists, a struct and a map across row-group boundaries.",
            notes: &[
                "Row `i`, with `h` and `CATS` as defined under \"Reading a section\": `id` is `i`; `tags` is `Array.new(i % 4) { |k| CATS[(i + k) % 5] }`; `nums` is `Array.new(h(20, i) % 6) { |k| i * 10 + k }`; `point` is `{\"x\" => i * 0.5, \"y\" => -(i.to_f), \"label\" => CATS[i % 5]}` (so `y` is `-0.0` in row 0); `attrs` is `(0...i % 3).to_h { |k| [\"k#{k}\", i % 1000 + k] }`.",
                "A nested cell is nil when `h(col, i) % 100 < 10`, with `col` 1 for `tags`, 2 for `nums`, 3 for `point` and 4 for `attrs`.",
                "Every column is OPTIONAL; `id` has no nulls.",
            ],
            batch: shape.chunk(0, 60),
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(15))
                .build(),
            row_groups: vec![15; 4],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
}

const README_KEY_VALUES: &[(&str, Option<&str>)] = &[("dataset", Some("readme"))];

fn readme() -> Fixture {
    let base = shapes::catalog()
        .into_iter()
        .find(|s| s.name == "base")
        .expect("base shape");
    let shape = Shape { rows: 1000, ..base };
    Fixture {
            name: "readme",
            about: "The benchmark base shape cut to 1000 rows in four row groups of 250. `readme_test` runs the README examples against it as `t.parquet`.",
            notes: &[
                "Row `i`: `id` is `i`; `age` is `i % 100`; `score` is `i * 0.5`; `name` is `\"user-#{i}\"`; `cat` is `%w[alpha beta gamma delta epsilon][i % 5]`.",
                "Every column is OPTIONAL and none has a null, like the 2M-row `benchmark/data/base.parquet`.",
                "The file key-value metadata is `{\"dataset\" => \"readme\"}`.",
            ],
            batch: shape.chunk(0, 1000),
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_compression(Compression::SNAPPY)
                .set_max_row_group_row_count(Some(250))
                .set_key_value_metadata(key_values(README_KEY_VALUES))
                .build(),
            row_groups: vec![250; 4],
            key_values: README_KEY_VALUES,
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
}

fn names() -> Fixture {
    const NAMES: [&str; 12] = [
        "plain",
        "with space",
        "dot.ted",
        "a.b.c",
        "\u{4e2d}\u{6587}\u{6b04}\u{4f4d}",
        "\u{e9}t\u{e9}",
        "\u{1F980} crab",
        "CamelCase",
        "1digit",
        "kebab-case",
        "it's",
        "semi;colon",
    ];
    let columns = NAMES
        .iter()
        .enumerate()
        .map(|(k, name)| {
            col(
                name,
                false,
                Int32Array::from_iter_values((0..3).map(|row| k as i32 * 10 + row)),
            )
        })
        .collect();
    Fixture {
        name: "names",
        about: "Column names with spaces, dots, non-ASCII text and punctuation.",
        notes: &[
            "Column `k` (0-based) holds `[10 * k, 10 * k + 1, 10 * k + 2]`.",
            "`dot.ted` and `a.b.c` are single top-level columns, not paths.",
        ],
        batch: batch(columns),
        expect: None,
        parquet_schema: ParquetSchema::Derived,
        properties: properties().build(),
        row_groups: vec![3],
        key_values: &[],
        listing: Listing::Columns,
        unsupported: &[],
        checks: vec![],
    }
}

fn dup_names() -> Fixture {
    let batch = batch(vec![
        col("a", false, Int32Array::from(vec![1, 2, 3])),
        col("b", false, StringArray::from(vec!["x", "y", "z"])),
        col("a", false, Int32Array::from(vec![10, 20, 30])),
        col("a", false, StringArray::from(vec!["p", "q", "r"])),
    ]);
    Fixture {
            name: "dup_names",
            about: "A file whose top-level column name `a` occurs three times.",
            notes: &[
                "`columns: [\"a\"]` resolves to the first `a` (the Integers 1, 2, 3).",
                "A hash-shaped scan of all columns raises `Parket::Error`; `as: :array` yields all four values per row.",
            ],
            batch,
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties().build(),
            row_groups: vec![3],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
}

fn wide1000() -> Fixture {
    let columns = (0..1000i32)
        .map(|k| {
            col(
                &format!("c{k}"),
                false,
                Int32Array::from(vec![k * 10, k * 10 + 1]),
            )
        })
        .collect();
    Fixture {
            name: "wide1000",
            about: "1000 REQUIRED int32 columns `c0` to `c999` and two rows.",
            notes: &[
                "Column `c#{k}` holds `[10 * k, 10 * k + 1]`.",
                "Statistics, dictionaries and the offset index are switched off to keep the file small.",
            ],
            batch: batch(columns),
            expect: None,
            parquet_schema: ParquetSchema::Derived,
            properties: properties()
                .set_statistics_enabled(EnabledStatistics::None)
                .set_dictionary_enabled(false)
                .set_offset_index_disabled(true)
                .build(),
            row_groups: vec![2],
            key_values: &[],
            listing: Listing::Rows,
            unsupported: &[],
            checks: vec![],
        }
}

fn empty() -> Fixture {
    let batch = batch(vec![
        col("id", false, Int64Array::from(Vec::<i64>::new())),
        col("s", true, StringArray::from(Vec::<Option<&str>>::new())),
    ]);
    Fixture {
        name: "empty",
        about: "A schema and no row groups.",
        notes: &[
            "`each_row` and `each_batch` yield nothing; `num_rows` and `num_row_groups` are 0.",
        ],
        batch,
        expect: None,
        parquet_schema: ParquetSchema::Derived,
        properties: properties().build(),
        row_groups: vec![],
        key_values: &[],
        listing: Listing::Columns,
        unsupported: &[],
        checks: vec![],
    }
}
