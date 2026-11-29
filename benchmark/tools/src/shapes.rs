//! Benchmark shapes: large files generated at run time into `benchmark/data`.

use crate::{h, open_canonical, Res, CATS, GENERATOR};
use arrow_array::builder::{
    Int32Builder, Int64Builder, ListBuilder, MapBuilder, MapFieldNames, StringBuilder,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray, UInt64Array,
    UInt8Array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// Rows generated and handed to the writer at a time. It bounds memory
/// only; row-group and page boundaries come from the writer properties.
const CHUNK_ROWS: u64 = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suite {
    Quick,
    Full,
}

impl Suite {
    pub fn name(self) -> &'static str {
        match self {
            Suite::Quick => "quick",
            Suite::Full => "full",
        }
    }

    pub fn parse(name: &str) -> Option<Suite> {
        match name {
            "quick" => Some(Suite::Quick),
            "full" => Some(Suite::Full),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Base,
    Numeric,
    Dict,
    TemporalDecimal,
    Nested,
    Wide,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Base => "base",
            Kind::Numeric => "numeric",
            Kind::Dict => "dict",
            Kind::TemporalDecimal => "temporal_decimal",
            Kind::Nested => "nested",
            Kind::Wide => "wide",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Snappy,
    Zstd,
}

impl Codec {
    fn name(self) -> &'static str {
        match self {
            Codec::Snappy => "snappy",
            Codec::Zstd => "zstd",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Shape {
    /// File stem under `benchmark/data`.
    pub name: &'static str,
    /// The smallest suite that includes the shape; `full` includes `quick`.
    pub suite: Suite,
    pub kind: Kind,
    pub rows: u64,
    /// `None` writes one row group, like the file parquet-ruby produced.
    pub row_group_rows: Option<usize>,
    pub codec: Codec,
    /// Share of null cells per nullable column, chosen by `h(col, row) % 100`.
    pub null_pct: u64,
}

pub struct Written {
    pub rows: u64,
    pub row_groups: usize,
}

/// Every shape, in generation order.
    #[rustfmt::skip] // one column per line reads as a table
    pub fn catalog() -> Vec<Shape> {
        let shape = |name, suite, kind, rows, row_group_rows, codec, null_pct| Shape {
            name,
            suite,
            kind,
            rows,
            row_group_rows,
            codec,
            null_pct,
        };
        use Codec::{Snappy, Zstd};
        use Suite::{Full, Quick};
        vec![
            shape("base", Quick, Kind::Base, 2_000_000, None, Snappy, 0),
            shape("base_rg16", Quick, Kind::Base, 2_000_000, Some(125_000), Snappy, 0),
            shape("base_null20_rg16", Quick, Kind::Base, 2_000_000, Some(125_000), Snappy, 20),
            shape("base_zstd", Quick, Kind::Base, 2_000_000, None, Zstd, 0),
            shape("numeric", Full, Kind::Numeric, 2_000_000, Some(125_000), Snappy, 0),
            shape("dict", Full, Kind::Dict, 2_000_000, Some(125_000), Snappy, 0),
            shape("temporal_decimal", Full, Kind::TemporalDecimal, 1_000_000, Some(125_000), Snappy, 10),
            shape("nested", Full, Kind::Nested, 500_000, Some(125_000), Snappy, 10),
            shape("wide", Full, Kind::Wide, 100_000, Some(25_000), Snappy, 0),
        ]
    }

/// The shapes a suite needs.
pub fn for_suite(suite: Suite) -> Vec<Shape> {
    catalog()
        .into_iter()
        .filter(|s| suite == Suite::Full || s.suite == Suite::Quick)
        .collect()
}

/// One column of a chunk: name, nullability, values.
type Column = (String, bool, ArrayRef);

fn column(name: &str, nullable: bool, array: impl Array + 'static) -> Column {
    (name.to_string(), nullable, Arc::new(array))
}

impl Shape {
    pub fn file_name(&self) -> String {
        format!("{}.parquet", self.name)
    }

    /// The parameters that determine the file's bytes, as a JSON object.
    pub fn params_json(&self) -> String {
        let row_group_rows = match self.row_group_rows {
            Some(n) => n.to_string(),
            None => "null".to_string(),
        };
        format!(
                "{{\"kind\": \"{}\", \"rows\": {}, \"row_group_rows\": {}, \"codec\": \"{}\", \"null_pct\": {}}}",
                self.kind.name(),
                self.rows,
                row_group_rows,
                self.codec.name(),
                self.null_pct
            )
    }

    pub fn expected_row_groups(&self) -> usize {
        match self.row_group_rows {
            Some(n) => (self.rows as usize).div_ceil(n),
            None => 1,
        }
    }

    /// False for a null cell. Column numbers are per shape and start at 0.
    pub fn keep(&self, col: u64, i: u64) -> bool {
        self.null_pct == 0 || h(col, i) % 100 >= self.null_pct
    }

    pub fn schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns(0, 0)
            .iter()
            .map(|(name, nullable, array)| Field::new(name, array.data_type().clone(), *nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Rows `start..end` as one batch. A pure function of the range, so a
    /// reader can rebuild exactly the rows it just decoded and compare.
    pub fn chunk(&self, start: u64, end: u64) -> RecordBatch {
        let arrays = self.columns(start, end).into_iter().map(|c| c.2).collect();
        RecordBatch::try_new(self.schema(), arrays).expect("columns match their own schema")
    }

    fn columns(&self, start: u64, end: u64) -> Vec<Column> {
        match self.kind {
            Kind::Base => self.base(start, end),
            Kind::Numeric => self.numeric(start, end),
            Kind::Dict => self.dict(start, end),
            Kind::TemporalDecimal => self.temporal_decimal(start, end),
            Kind::Nested => self.nested(start, end),
            Kind::Wide => self.wide(start, end),
        }
    }

    /// `id, age, score, name, cat` = `i, i % 100, i * 0.5, "user-#{i}", CATS[i % 5]`.
    /// All five are OPTIONAL even without nulls, mirroring parquet-ruby's file.
    fn base(&self, start: u64, end: u64) -> Vec<Column> {
        let rows = start..end;
        let id: Int64Array = rows
            .clone()
            .map(|i| self.keep(0, i).then_some(i as i64))
            .collect();
        let age: Int32Array = rows
            .clone()
            .map(|i| self.keep(1, i).then_some((i % 100) as i32))
            .collect();
        let score: Float64Array = rows
            .clone()
            .map(|i| self.keep(2, i).then_some(i as f64 * 0.5))
            .collect();
        let name: StringArray = rows
            .clone()
            .map(|i| self.keep(3, i).then(|| format!("user-{i}")))
            .collect();
        let cat: StringArray = rows
            .map(|i| self.keep(4, i).then_some(CATS[(i % 5) as usize]))
            .collect();
        vec![
            column("id", true, id),
            column("age", true, age),
            column("score", true, score),
            column("name", true, name),
            column("cat", true, cat),
        ]
    }

    /// Eight REQUIRED fixed-width columns. `u64` sits above 2^62, so every
    /// value takes Ruby's Bignum path, and the second half of its rows is
    /// at or above 2^63: a reader that takes the column for int64 turns
    /// those negative, which the checksums of the two gems would show.
    /// Below 2^63 throughout, such a reader agreed with a correct one.
    fn numeric(&self, start: u64, end: u64) -> Vec<Column> {
        let rows = start..end;
        vec![
            column(
                "i64",
                false,
                Int64Array::from_iter_values(rows.clone().map(|i| i as i64)),
            ),
            column(
                "i32",
                false,
                Int32Array::from_iter_values(
                    rows.clone()
                        .map(|i| (h(1, i) % 2_000_001) as i32 - 1_000_000),
                ),
            ),
            column(
                "i16",
                false,
                Int16Array::from_iter_values(
                    rows.clone().map(|i| ((i % 65_536) as i32 - 32_768) as i16),
                ),
            ),
            column(
                "u8",
                false,
                UInt8Array::from_iter_values(rows.clone().map(|i| (i % 256) as u8)),
            ),
            column(
                "u64",
                false,
                UInt64Array::from_iter_values(rows.clone().map(|i| (1u64 << 63) - 1_000_000 + i)),
            ),
            column(
                "f64",
                false,
                Float64Array::from_iter_values(rows.clone().map(|i| i as f64 * 0.25)),
            ),
            column(
                "f32",
                false,
                Float32Array::from_iter_values(rows.clone().map(|i| (i % 1000) as f32 * 0.5)),
            ),
            column(
                "bool",
                false,
                BooleanArray::from(rows.map(|i| i % 3 == 0).collect::<Vec<bool>>()),
            ),
        ]
    }

    /// Four string columns of cardinality 5, 100, 10,000 and 100,000, with
    /// the value picked by `h(col, i) % cardinality`.
    fn dict(&self, start: u64, end: u64) -> Vec<Column> {
        let rows = start..end;
        let c5: StringArray = rows
            .clone()
            .map(|i| Some(CATS[(h(0, i) % 5) as usize]))
            .collect();
        let c100: StringArray = rows
            .clone()
            .map(|i| Some(format!("code-{:03}", h(1, i) % 100)))
            .collect();
        let c10k: StringArray = rows
            .clone()
            .map(|i| Some(format!("item-{:05}", h(2, i) % 10_000)))
            .collect();
        let c100k: StringArray = rows
            .map(|i| Some(format!("user-{:06}", h(3, i) % 100_000)))
            .collect();
        vec![
            column("c5", true, c5),
            column("c100", true, c100),
            column("c10k", true, c10k),
            column("c100k", true, c100k),
        ]
    }

    fn temporal_decimal(&self, start: u64, end: u64) -> Vec<Column> {
        let rows = start..end;
        let ts_utc: TimestampMicrosecondArray = rows
            .clone()
            .map(|i| {
                self.keep(0, i)
                    .then_some(1_600_000_000_000_000 + i as i64 * 1_000_003)
            })
            .collect();
        let ts_naive_ns: TimestampNanosecondArray = rows
            .clone()
            .map(|i| {
                self.keep(1, i)
                    .then_some(1_600_000_000_000_000_000 + i as i64 * 1_000_000_007)
            })
            .collect();
        let date: Date32Array = rows
            .clone()
            .map(|i| self.keep(2, i).then_some(10_000 + (i % 15_000) as i32))
            .collect();
        let time_us: Time64MicrosecondArray = rows
            .clone()
            .map(|i| {
                self.keep(3, i)
                    .then_some((i as i64 * 86_413) % 86_400_000_000)
            })
            .collect();
        let dec_i32: Decimal128Array = rows
            .clone()
            .map(|i| {
                self.keep(4, i)
                    .then_some((i % 1_000_000_000) as i128 - 500_000_000)
            })
            .collect();
        let dec_i64: Decimal128Array = rows
            .clone()
            .map(|i| {
                self.keep(5, i)
                    .then_some(i as i128 * 1_234_567 - 600_000_000_000)
            })
            .collect();
        let dec_flba: Decimal128Array = rows
            .map(|i| {
                self.keep(6, i).then_some(
                    i as i128 * 123_456_789_012_345_678 - 1_000_000_000_000_000_000_000_000_000,
                )
            })
            .collect();
        let decimal = |array: Decimal128Array, precision, scale| {
            array
                .with_precision_and_scale(precision, scale)
                .expect("values fit the precision")
        };
        vec![
            column("ts_utc", true, ts_utc.with_timezone("UTC")),
            column("ts_naive_ns", true, ts_naive_ns),
            column("date", true, date),
            column("time_us", true, time_us),
            column("dec_i32", true, decimal(dec_i32, 9, 2)),
            column("dec_i64", true, decimal(dec_i64, 18, 4)),
            column("dec_flba", true, decimal(dec_flba, 38, 10)),
        ]
    }

    fn nested(&self, start: u64, end: u64) -> Vec<Column> {
        let rows = start..end;
        let id: Int64Array = rows.clone().map(|i| Some(i as i64)).collect();
        let mut tags = ListBuilder::new(StringBuilder::new()).with_field(Field::new(
            "element",
            DataType::Utf8,
            true,
        ));
        let mut nums = ListBuilder::new(Int64Builder::new()).with_field(Field::new(
            "element",
            DataType::Int64,
            true,
        ));
        let names = MapFieldNames {
            entry: "key_value".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        };
        let mut attrs = MapBuilder::new(Some(names), StringBuilder::new(), Int32Builder::new());
        let (mut x, mut y, mut label, mut valid) = (vec![], vec![], vec![], vec![]);
        for i in rows {
            if self.keep(1, i) {
                for k in 0..i % 4 {
                    tags.values().append_value(CATS[((i + k) % 5) as usize]);
                }
            }
            tags.append(self.keep(1, i));

            if self.keep(2, i) {
                for k in 0..h(20, i) % 6 {
                    nums.values().append_value((i * 10 + k) as i64);
                }
            }
            nums.append(self.keep(2, i));

            // Children of a null struct are null too: Parquet cannot
            // store anything else, so this is what a reader returns.
            let present = self.keep(3, i);
            valid.push(present);
            x.push(present.then_some(i as f64 * 0.5));
            y.push(present.then_some(-(i as f64)));
            label.push(present.then_some(CATS[(i % 5) as usize]));

            if self.keep(4, i) {
                for k in 0..i % 3 {
                    attrs.keys().append_value(format!("k{k}"));
                    attrs.values().append_value((i % 1000 + k) as i32);
                }
            }
            attrs
                .append(self.keep(4, i))
                .expect("keys and values stay in step");
        }
        let point_fields = Fields::from(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("y", DataType::Float64, true),
            Field::new("label", DataType::Utf8, true),
        ]);
        let point = StructArray::new(
            point_fields,
            vec![
                Arc::new(Float64Array::from(x)),
                Arc::new(Float64Array::from(y)),
                Arc::new(StringArray::from(label)),
            ],
            Some(NullBuffer::from(valid)),
        );
        vec![
            column("id", true, id),
            column("tags", true, tags.finish()),
            column("nums", true, nums.finish()),
            column("point", true, point),
            column("attrs", true, attrs.finish()),
        ]
    }

    /// 200 columns `c000`..`c199`, cycling int64, float64, int32, string.
    fn wide(&self, start: u64, end: u64) -> Vec<Column> {
        (0..200u64)
            .map(|k| {
                let rows = start..end;
                let name = format!("c{k:03}");
                match k % 4 {
                    0 => column(
                        &name,
                        true,
                        Int64Array::from_iter_values(rows.map(|i| (i * (k + 1)) as i64)),
                    ),
                    1 => column(
                        &name,
                        true,
                        Float64Array::from_iter_values(rows.map(|i| i as f64 * 0.5 + k as f64)),
                    ),
                    2 => column(
                        &name,
                        true,
                        Int32Array::from_iter_values(rows.map(|i| ((i + k) % 1000) as i32)),
                    ),
                    _ => column(
                        &name,
                        true,
                        rows.map(|i| Some(CATS[((i + k) % 5) as usize]))
                            .collect::<StringArray>(),
                    ),
                }
            })
            .collect()
    }

    pub fn writer_properties(&self) -> WriterProperties {
        let codec = match self.codec {
            Codec::Snappy => Compression::SNAPPY,
            Codec::Zstd => Compression::ZSTD(ZstdLevel::default()),
        };
        WriterProperties::builder()
            .set_created_by(GENERATOR.to_string())
            .set_compression(codec)
            .set_max_row_group_row_count(self.row_group_rows)
            // Plain pages keep the numeric shape a pure fixed-width decode.
            .set_dictionary_enabled(self.kind != Kind::Numeric)
            .build()
    }

    pub fn write_to(&self, path: &Path) -> Res<Written> {
        // parquet-ruby 0.9.0 raises on some embedded Arrow schemas, and
        // parket ignores them, so no file carries one.
        let options = ArrowWriterOptions::new()
            .with_properties(self.writer_properties())
            .with_skip_arrow_metadata(true);
        let mut writer =
            ArrowWriter::try_new_with_options(File::create(path)?, self.schema(), options)?;
        let mut start = 0;
        while start < self.rows {
            let end = (start + CHUNK_ROWS).min(self.rows);
            writer.write(&self.chunk(start, end))?;
            start = end;
        }
        let metadata = writer.close()?;
        Ok(Written {
            rows: metadata.file_metadata().num_rows() as u64,
            row_groups: metadata.num_row_groups(),
        })
    }

    /// Decodes the whole file and compares every batch with the closed
    /// form for the same row range.
    pub fn check_file(&self, path: &Path) -> Res<()> {
        let builder = open_canonical(path)?;
        let metadata = builder.metadata().clone();
        if metadata.num_row_groups() != self.expected_row_groups() {
            return Err(format!(
                "{}: {} row groups, expected {}",
                self.name,
                metadata.num_row_groups(),
                self.expected_row_groups()
            )
            .into());
        }
        let mut offset = 0u64;
        for batch in builder.with_batch_size(CHUNK_ROWS as usize).build()? {
            let batch = batch?;
            let end = offset + batch.num_rows() as u64;
            let expected = self.chunk(offset, end);
            for (index, field) in expected.schema().fields().iter().enumerate() {
                if batch.schema().field(index) != field.as_ref() {
                    return Err(format!(
                        "{}: column {} reads back as {:?}",
                        self.name,
                        field.name(),
                        batch.schema().field(index)
                    )
                    .into());
                }
                if batch.column(index) != expected.column(index) {
                    return Err(format!(
                        "{}: column {} differs from its closed form in rows {offset}..{end}",
                        self.name,
                        field.name()
                    )
                    .into());
                }
            }
            offset = end;
        }
        if offset != self.rows {
            return Err(format!("{}: {offset} rows, expected {}", self.name, self.rows).into());
        }
        Ok(())
    }
}
