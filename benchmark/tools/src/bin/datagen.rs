//! Generates parket's benchmark data and test fixtures.
//!
//! Every file is checked by decoding it again before the command succeeds.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float16Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, Time32MillisecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use parket_bench::fixtures::{self, Check, Fixture, Listing};
use parket_bench::shapes::{self, Shape, Suite};
use parket_bench::{open_canonical, sha256, Res, BENCH_DATA, GENERATOR};
use parquet::basic::{Encoding, LogicalType, PageType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::printer::print_schema;
use parquet::schema::types::ColumnDescPtr;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

const USAGE: &str = "usage:
  datagen bench <dir> [--suite quick|full] [--force]   write missing or stale benchmark shapes and manifest.json
  datagen bench-verify <dir> [--suite quick|full]      check sha256 and decoded content of the shapes
  datagen fixtures <dir>                               write the test fixtures and their README.md
  datagen verify <dir>                                 check the fixtures and README.md already in <dir>
  datagen show <file.parquet>...                       print any small Parquet file the way the fixture README does";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("datagen: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Res<()> {
    let (command, rest) = args.split_first().ok_or(USAGE)?;
    let mut paths = Vec::new();
    let mut suite = Suite::Quick;
    let mut force = false;
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--suite" => {
                suite = rest
                    .next()
                    .and_then(|name| Suite::parse(name))
                    .ok_or("--suite takes quick or full")?;
            }
            "--force" => force = true,
            option if option.starts_with("--") => {
                return Err(format!("unknown option {option}\n{USAGE}").into());
            }
            path => paths.push(PathBuf::from(path)),
        }
    }
    match (command.as_str(), paths.as_slice()) {
        ("bench", [dir]) => bench(dir, suite, force),
        ("bench-verify", [dir]) => bench_verify(dir, suite),
        ("fixtures", [dir]) => write_fixtures(dir),
        ("verify", [dir]) => verify_fixtures(dir),
        ("show", [_, ..]) => paths.iter().try_for_each(|path| show(path)),
        _ => Err(USAGE.into()),
    }
}

// ---------------------------------------------------------------------------
// Benchmark shapes and their manifest
// ---------------------------------------------------------------------------

const MANIFEST: &str = "manifest.json";

/// The start of a shape's manifest entry: everything that determines its
/// bytes. An entry that still begins with this text describes a current file.
///
/// The manifest is JSON for its readers, but datagen only ever reads back its
/// own output, one entry per line, so it matches text instead of parsing JSON
/// (the crate has no JSON dependency and must not grow one).
fn entry_prefix(shape: &Shape) -> String {
    format!(
        "{{\"file\": \"{}\", \"suite\": \"{}\", \"params\": {}, ",
        shape.file_name(),
        shape.suite.name(),
        shape.params_json()
    )
}

/// The value of a scalar field in one manifest entry line.
fn entry_field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let start = line.find(&format!("\"{key}\": "))? + key.len() + 4;
    let value = &line[start..];
    let end = value.find([',', '}'])?;
    Some(value[..end].trim_matches('"'))
}

/// The first lines of the manifest: who wrote the files, and which version
/// of the benchmark shapes they are.
fn manifest_head() -> String {
    format!("{{\n  \"generator\": \"{GENERATOR}\",\n  \"bench_data\": {BENCH_DATA},\n")
}

/// Entry lines of the manifest in `dir`, or none if it is missing or was
/// written by another generator version or for another version of the
/// benchmark shapes (a manifest from before the shapes had one included).
fn manifest_entries(dir: &Path) -> Vec<String> {
    let Ok(text) = fs::read_to_string(dir.join(MANIFEST)) else {
        return Vec::new();
    };
    if !text.starts_with(&manifest_head()) {
        return Vec::new();
    }
    text.lines()
        .map(|line| line.trim().trim_end_matches(','))
        .filter(|line| line.starts_with("{\"file\": "))
        .map(str::to_string)
        .collect()
}

fn write_manifest(dir: &Path, entries: &[String]) -> Res<()> {
    let mut text = format!("{}  \"files\": [\n", manifest_head());
    text.push_str(
        &entries
            .iter()
            .map(|entry| format!("    {entry}"))
            .collect::<Vec<_>>()
            .join(",\n"),
    );
    text.push_str("\n  ]\n}\n");
    fs::write(dir.join(MANIFEST), text)?;
    Ok(())
}

/// Whether the file at `path` is still the one a manifest entry describes.
///
/// The size alone does not say so: a shape written with dictionaries off has
/// the same length whatever its values are, and the harness copies the
/// digest into its results as the identity of what it measured. The length
/// is compared first only because it is free and settles most stale files.
fn is_current(line: &str, path: &Path) -> bool {
    let same_length = fs::metadata(path)
        .is_ok_and(|file| entry_field(line, "bytes") == Some(file.len().to_string().as_str()));
    same_length
        && sha256::file_hex(path).is_ok_and(|digest| entry_field(line, "sha256") == Some(&digest))
}

fn bench(dir: &Path, suite: Suite, force: bool) -> Res<()> {
    fs::create_dir_all(dir)?;
    let previous = if force {
        Vec::new()
    } else {
        manifest_entries(dir)
    };
    let wanted = shapes::for_suite(suite);
    let mut entries = Vec::new();
    // Walk the whole catalog so that a quick run keeps the entries of
    // full-suite files that are still current.
    for shape in shapes::catalog() {
        let path = dir.join(shape.file_name());
        let prefix = entry_prefix(&shape);
        let current = previous
            .iter()
            .find(|line| line.starts_with(&prefix) && is_current(line, &path));
        let in_suite = wanted.iter().any(|w| w.name == shape.name);
        match current {
            Some(line) => {
                if in_suite {
                    println!("{}: up to date", shape.file_name());
                }
                entries.push(line.clone());
            }
            None if in_suite => entries.push(generate(&shape, dir, &prefix)?),
            None => {}
        }
    }
    write_manifest(dir, &entries)
}

fn generate(shape: &Shape, dir: &Path, prefix: &str) -> Res<String> {
    let started = Instant::now();
    let path = dir.join(shape.file_name());
    // Written under another name first, so an interrupted run never leaves a
    // truncated file that the manifest of an earlier run still vouches for.
    let partial = dir.join(format!(".{}.partial", shape.file_name()));
    let written = shape.write_to(&partial)?;
    if written.rows != shape.rows || written.row_groups != shape.expected_row_groups() {
        return Err(format!(
            "{}: wrote {} rows in {} row groups, expected {} in {}",
            shape.name,
            written.rows,
            written.row_groups,
            shape.rows,
            shape.expected_row_groups()
        )
        .into());
    }
    fs::rename(&partial, &path)?;
    let bytes = fs::metadata(&path)?.len();
    let digest = sha256::file_hex(&path)?;
    println!(
        "{}: {} rows, {} row group(s), {bytes} bytes, {:.2} s",
        shape.file_name(),
        written.rows,
        written.row_groups,
        started.elapsed().as_secs_f64()
    );
    Ok(format!(
        "{prefix}\"row_groups\": {}, \"bytes\": {bytes}, \"sha256\": \"{digest}\"}}",
        written.row_groups
    ))
}

fn bench_verify(dir: &Path, suite: Suite) -> Res<()> {
    let entries = manifest_entries(dir);
    for shape in shapes::for_suite(suite) {
        let path = dir.join(shape.file_name());
        let prefix = entry_prefix(&shape);
        let entry = entries
            .iter()
            .find(|line| line.starts_with(&prefix))
            .ok_or_else(|| format!("{}: no current entry in {MANIFEST}", shape.file_name()))?;
        let digest = sha256::file_hex(&path)?;
        if entry_field(entry, "sha256") != Some(digest.as_str()) {
            return Err(format!(
                "{}: sha256 {digest} is not the one in {MANIFEST}",
                shape.file_name()
            )
            .into());
        }
        shape.check_file(&path)?;
        println!("{}: ok, sha256 {digest}", shape.file_name());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Test fixtures
// ---------------------------------------------------------------------------

const README: &str = "README.md";

fn write_fixtures(dir: &Path) -> Res<()> {
    fs::create_dir_all(dir)?;
    let mut sections = Vec::new();
    for fixture in fixtures::all() {
        // Checked under a temporary name: a fixture that does not read back
        // as intended must never replace a good one.
        let partial = dir.join(format!(".{}.partial", fixture.file_name()));
        fs::write(&partial, fixture.encode()?)?;
        match inspect(&fixture, &partial) {
            Ok(section) => {
                fs::rename(&partial, dir.join(fixture.file_name()))?;
                println!(
                    "{}: {} bytes, sha256 {}",
                    fixture.file_name(),
                    section.bytes,
                    section.sha256
                );
                sections.push(section);
            }
            Err(error) => {
                let _ = fs::remove_file(&partial);
                return Err(error);
            }
        }
    }
    fs::write(dir.join(README), readme(&sections))?;
    println!("{README}: {} fixtures", sections.len());
    Ok(())
}

fn verify_fixtures(dir: &Path) -> Res<()> {
    let mut sections = Vec::new();
    for fixture in fixtures::all() {
        let section = inspect(&fixture, &dir.join(fixture.file_name()))?;
        println!("{}: ok, sha256 {}", fixture.file_name(), section.sha256);
        sections.push(section);
    }
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.ends_with(".parquet") && !sections.iter().any(|s| s.file_name == name) {
            return Err(format!(
                "{name} is not a generated fixture; delete it or add it to the generator"
            )
            .into());
        }
    }
    let on_disk = fs::read_to_string(dir.join(README))?;
    if on_disk != readme(&sections) {
        return Err(format!(
            "{README} does not describe the fixtures in {}; run `rake fixtures`",
            dir.display()
        )
        .into());
    }
    println!("{README}: ok");
    Ok(())
}

struct Section {
    file_name: String,
    about: &'static str,
    rows: usize,
    row_groups: usize,
    bytes: u64,
    sha256: String,
    body: String,
}

/// A fixture file as parket will see it.
struct Loaded {
    metadata: Arc<ParquetMetaData>,
    /// Every row. The fixtures are small enough for one batch.
    batch: RecordBatch,
    /// Per leaf column: the data pages of its chunk in the first row group.
    pages: Vec<Pages>,
}

#[derive(Default, Clone, Copy)]
struct Pages {
    dictionary: usize,
    v1: usize,
    v2: usize,
}

fn load(path: &Path) -> Res<Loaded> {
    let builder = open_canonical(path)?;
    let metadata = builder.metadata().clone();
    let schema = builder.schema().clone();
    let mut batches = builder
        .with_batch_size(1 << 16)
        .build()?
        .collect::<Result<Vec<_>, _>>()?;
    let batch = match batches.len() {
        0 => RecordBatch::new_empty(schema),
        1 => batches.remove(0),
        n => return Err(format!("{}: {n} batches, expected one", path.display()).into()),
    };
    let mut pages = Vec::new();
    if metadata.num_row_groups() > 0 {
        let reader = SerializedFileReader::new(File::open(path)?)?;
        let row_group = reader.get_row_group(0)?;
        for column in 0..row_group.num_columns() {
            let mut count = Pages::default();
            let mut page_reader = row_group.get_column_page_reader(column)?;
            while let Some(page) = page_reader.get_next_page()? {
                match page.page_type() {
                    PageType::DICTIONARY_PAGE => count.dictionary += 1,
                    PageType::DATA_PAGE => count.v1 += 1,
                    PageType::DATA_PAGE_V2 => count.v2 += 1,
                    other => return Err(format!("unexpected page type {other}").into()),
                }
            }
            pages.push(count);
        }
    }
    Ok(Loaded {
        metadata,
        batch,
        pages,
    })
}

/// The gate parket applies before asking arrow-rs for a dictionary array.
fn dictionary_only(chunk: &ColumnChunkMetaData) -> bool {
    chunk.dictionary_page_offset().is_some()
        && chunk.page_encoding_stats_mask().is_some_and(|mask| {
            mask.is_only(Encoding::RLE_DICTIONARY) || mask.is_only(Encoding::PLAIN_DICTIONARY)
        })
}

fn file_key_values(metadata: &ParquetMetaData) -> Vec<(String, Option<String>)> {
    metadata
        .file_metadata()
        .key_value_metadata()
        .map(|pairs| {
            pairs
                .iter()
                .map(|kv| (kv.key.clone(), kv.value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// Decodes a fixture file, compares it with what the generator meant to
/// write, and renders its README section from the decoded file.
fn inspect(fixture: &Fixture, path: &Path) -> Res<Section> {
    let file = load(path).map_err(|error| format!("{}: {error}", fixture.file_name()))?;
    check(fixture, &file).map_err(|error| format!("{}: {error}", fixture.file_name()))?;
    let bytes = fs::metadata(path)?.len();
    let digest = sha256::file_hex(path)?;
    Ok(Section {
        file_name: fixture.file_name(),
        about: fixture.about,
        rows: file.batch.num_rows(),
        row_groups: file.metadata.num_row_groups(),
        bytes,
        body: section_body(
            &Heading {
                file_name: &fixture.file_name(),
                about: fixture.about,
                notes: fixture.notes,
                listing: fixture.listing,
            },
            &file,
            bytes,
            &digest,
        ),
        sha256: digest,
    })
}

/// Prints a file that is not one of the generated fixtures, so a test author
/// can read off the values parket should return for it.
fn show(path: &Path) -> Res<()> {
    let file = load(path)?;
    let file_name = path
        .file_name()
        .ok_or("show takes file paths")?
        .to_string_lossy();
    let names: Vec<&String> = file
        .batch
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name())
        .collect();
    let unique = names
        .iter()
        .all(|name| names.iter().filter(|n| n == &name).count() == 1);
    // A Hash literal cannot repeat a key, and long columns are unreadable.
    let listing = if unique && file.batch.num_rows() <= 12 {
        Listing::Columns
    } else {
        Listing::Rows
    };
    let created_by = file
        .metadata
        .file_metadata()
        .created_by()
        .unwrap_or("unknown");
    let about = format!(
        "Written by `{created_by}`; file key-value metadata keys: {:?}.",
        file_key_values(&file.metadata)
            .iter()
            .map(|(key, _)| key.as_str())
            .collect::<Vec<_>>()
    );
    let heading = Heading {
        file_name: &file_name,
        about: &about,
        notes: &[],
        listing,
    };
    let bytes = fs::metadata(path)?.len();
    println!(
        "{}",
        section_body(&heading, &file, bytes, &sha256::file_hex(path)?)
    );
    Ok(())
}

fn check(fixture: &Fixture, file: &Loaded) -> Res<()> {
    let metadata = &file.metadata;
    if metadata.file_metadata().created_by() != Some(GENERATOR) {
        return Err(format!("created_by is {:?}", metadata.file_metadata().created_by()).into());
    }
    let expected_key_values: Vec<(String, Option<String>)> = fixture
        .key_values
        .iter()
        .map(|(key, value)| (key.to_string(), value.map(str::to_string)))
        .collect();
    if file_key_values(metadata) != expected_key_values {
        return Err(format!("key-value metadata is {:?}", file_key_values(metadata)).into());
    }
    let row_groups: Vec<usize> = metadata
        .row_groups()
        .iter()
        .map(|g| g.num_rows() as usize)
        .collect();
    if row_groups != fixture.row_groups {
        return Err(format!(
            "row groups hold {row_groups:?} rows, expected {:?}",
            fixture.row_groups
        )
        .into());
    }

    let expected = fixture.expected();
    if file.batch.num_rows() != expected.num_rows()
        || file.batch.num_columns() != expected.num_columns()
    {
        return Err(format!(
            "{} rows x {} columns, expected {} x {}",
            file.batch.num_rows(),
            file.batch.num_columns(),
            expected.num_rows(),
            expected.num_columns()
        )
        .into());
    }
    for (index, field) in expected.schema().fields().iter().enumerate() {
        let read = file.batch.schema();
        if read.field(index) != field.as_ref() {
            return Err(format!(
                "column {index} reads back as {:?}, expected {field:?}",
                read.field(index)
            )
            .into());
        }
        if file.batch.column(index) != expected.column(index) {
            return Err(format!(
                "column {} reads back as {:?}, expected {:?}",
                field.name(),
                file.batch.column(index),
                expected.column(index)
            )
            .into());
        }
    }

    let leaves = metadata.file_metadata().schema_descr().columns();
    let unsupported: Vec<String> = file
        .batch
        .schema()
        .fields()
        .iter()
        .zip(kinds(file))
        .filter(|(_, kind)| !supported(kind))
        .map(|(field, _)| field.name().clone())
        .collect();
    if unsupported != fixture.unsupported {
        return Err(format!(
            "unsupported columns are {unsupported:?}, expected {:?}",
            fixture.unsupported
        )
        .into());
    }
    for requirement in &fixture.checks {
        match requirement {
            Check::DictionaryOnly(columns) => {
                for (name, expected) in *columns {
                    let leaf = leaves
                        .iter()
                        .position(|leaf| leaf.path().string() == *name)
                        .ok_or_else(|| format!("no leaf column {name}"))?;
                    for (index, group) in metadata.row_groups().iter().enumerate() {
                        if dictionary_only(group.column(leaf)) != *expected {
                            return Err(format!(
                                "column {name}, row group {index}: dictionary-only is {}, expected {expected}",
                                !expected
                            )
                            .into());
                        }
                    }
                }
            }
            Check::DataPagesV2(at_least) => {
                for (leaf, pages) in leaves.iter().zip(&file.pages) {
                    if pages.v1 != 0 || pages.v2 < *at_least {
                        return Err(format!(
                            "column {}: {} v1 and {} v2 data pages, expected only v2 and at least {at_least}",
                            leaf.path().string(),
                            pages.v1,
                            pages.v2
                        )
                        .into());
                    }
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// README rendering
// ---------------------------------------------------------------------------

/// A column's type as parket classifies it: the Arrow type, with UUID taken
/// from the Parquet leaf because arrow-rs reports it as a plain fixed binary.
enum Kind {
    Leaf(DataType),
    /// A type parket refuses at plan time, such as INTERVAL.
    Unsupported(DataType),
    Uuid,
    List(Box<Kind>),
    Map(Box<Kind>, Box<Kind>),
    Struct(Vec<(String, Kind)>),
}

/// Walks an Arrow type depth first, taking one Parquet leaf per primitive.
fn kind_of(data_type: &DataType, leaves: &mut std::slice::Iter<'_, ColumnDescPtr>) -> Kind {
    match data_type {
        DataType::List(element) => Kind::List(Box::new(kind_of(element.data_type(), leaves))),
        DataType::Map(entries, _) => {
            let DataType::Struct(pair) = entries.data_type() else {
                panic!("map entries are always a struct");
            };
            let key = kind_of(pair[0].data_type(), leaves);
            let value = kind_of(pair[1].data_type(), leaves);
            Kind::Map(Box::new(key), Box::new(value))
        }
        DataType::Struct(fields) => Kind::Struct(
            fields
                .iter()
                .map(|field| (field.name().clone(), kind_of(field.data_type(), leaves)))
                .collect(),
        ),
        // Without the embedded Arrow schema arrow-rs derives no other nested
        // type, so whatever remains is one Parquet leaf.
        primitive => {
            let leaf = leaves.next().expect("one Parquet leaf per Arrow primitive");
            if matches!(leaf.logical_type_ref(), Some(LogicalType::Uuid)) {
                Kind::Uuid
            } else if readable(primitive) {
                Kind::Leaf(primitive.clone())
            } else {
                Kind::Unsupported(primitive.clone())
            }
        }
    }
}

/// The primitive Arrow types of parket's type mapping.
fn readable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Time32(TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
            | DataType::Timestamp(
                TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                _
            )
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn supported(kind: &Kind) -> bool {
    match kind {
        Kind::Leaf(_) | Kind::Uuid => true,
        Kind::Unsupported(_) => false,
        Kind::List(element) => supported(element),
        Kind::Map(key, value) => supported(key) && supported(value),
        Kind::Struct(fields) => fields.iter().all(|(_, kind)| supported(kind)),
    }
}

/// The top-level columns of a file, each classified with the Parquet leaves
/// under it.
fn kinds(file: &Loaded) -> Vec<Kind> {
    let mut leaves = file
        .metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter();
    let kinds = file
        .batch
        .schema()
        .fields()
        .iter()
        .map(|field| kind_of(field.data_type(), &mut leaves))
        .collect();
    assert!(
        leaves.next().is_none(),
        "every Parquet leaf belongs to an Arrow field"
    );
    kinds
}

fn unit_name(unit: &TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

fn type_name(kind: &Kind) -> String {
    match kind {
        Kind::Uuid => "uuid".to_string(),
        Kind::List(element) => format!("list<{}>", type_name(element)),
        Kind::Map(key, value) => format!("map<{}, {}>", type_name(key), type_name(value)),
        Kind::Struct(fields) => {
            let fields: Vec<String> = fields
                .iter()
                .map(|(name, kind)| format!("{name}: {}", type_name(kind)))
                .collect();
            format!("struct<{}>", fields.join(", "))
        }
        Kind::Leaf(data_type) => match data_type {
            DataType::Null => "null".to_string(),
            DataType::Boolean => "boolean".to_string(),
            DataType::Int8 => "int8".to_string(),
            DataType::Int16 => "int16".to_string(),
            DataType::Int32 => "int32".to_string(),
            DataType::Int64 => "int64".to_string(),
            DataType::UInt8 => "uint8".to_string(),
            DataType::UInt16 => "uint16".to_string(),
            DataType::UInt32 => "uint32".to_string(),
            DataType::UInt64 => "uint64".to_string(),
            DataType::Float16 => "float16".to_string(),
            DataType::Float32 => "float32".to_string(),
            DataType::Float64 => "float64".to_string(),
            DataType::Utf8 => "string".to_string(),
            DataType::Binary => "binary".to_string(),
            DataType::FixedSizeBinary(length) => format!("fixed_binary({length})"),
            DataType::Date32 => "date".to_string(),
            DataType::Time32(unit) | DataType::Time64(unit) => format!("time({})", unit_name(unit)),
            DataType::Timestamp(unit, Some(_)) => format!("timestamp({}, utc)", unit_name(unit)),
            DataType::Timestamp(unit, None) => format!("timestamp({})", unit_name(unit)),
            DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                format!("decimal({precision}, {scale})")
            }
            other => unreachable!("{other} is not readable"),
        },
        Kind::Unsupported(DataType::Interval(_)) => "interval".to_string(),
        Kind::Unsupported(other) => format!("unsupported: {other}"),
    }
}

/// `Float#inspect`: the shortest digits that round-trip, positional when the
/// decimal point falls within 16 digits, scientific otherwise.
fn ruby_float(value: f64) -> String {
    if value.is_nan() {
        return "Float::NAN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 {
            "Float::INFINITY"
        } else {
            "-Float::INFINITY"
        }
        .to_string();
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    if value == 0.0 {
        return format!("{sign}0.0");
    }
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("LowerExp always prints an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let exponent: i32 = exponent.parse().expect("decimal exponent");
    let point = exponent + 1;
    let body = if (-3..=16).contains(&point) {
        if point <= 0 {
            format!("0.{}{digits}", "0".repeat(-point as usize))
        } else if point as usize >= digits.len() {
            format!("{digits}{}.0", "0".repeat(point as usize - digits.len()))
        } else {
            format!(
                "{}.{}",
                &digits[..point as usize],
                &digits[point as usize..]
            )
        }
    } else {
        let fraction = if digits.len() > 1 { &digits[1..] } else { "0" };
        format!("{}.{fraction}e{exponent:+03}", &digits[..1])
    };
    format!("{sign}{body}")
}

fn push_escaped(out: &mut String, c: char, next: Option<char>) {
    match c {
        '"' => out.push_str("\\\""),
        '\\' => out.push_str("\\\\"),
        '\n' => out.push_str("\\n"),
        '\t' => out.push_str("\\t"),
        '\r' => out.push_str("\\r"),
        // An unescaped `#{`, `#$` or `#@` would interpolate.
        '#' if matches!(next, Some('{' | '$' | '@')) => out.push_str("\\#"),
        other => out.push(other),
    }
}

/// A double-quoted Ruby literal for a UTF-8 String.
fn ruby_string(value: &str) -> String {
    let mut out = String::from("\"");
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_control() {
            match c {
                '\n' | '\t' | '\r' => push_escaped(&mut out, c, None),
                other => out.push_str(&format!("\\u{:04X}", other as u32)),
            }
        } else {
            push_escaped(&mut out, c, chars.peek().copied());
        }
    }
    out.push('"');
    out
}

/// A Ruby literal for an ASCII-8BIT String: `"...".b`.
fn ruby_binary(value: &[u8]) -> String {
    let mut out = String::from("\"");
    let mut bytes = value.iter().peekable();
    while let Some(&byte) = bytes.next() {
        if (0x20..0x7f).contains(&byte) {
            push_escaped(&mut out, byte as char, bytes.peek().map(|b| **b as char));
        } else {
            out.push_str(&format!("\\x{byte:02X}"));
        }
    }
    out.push_str("\".b");
    out
}

/// Days since 1970-01-01 to a proleptic Gregorian (year, month, day).
fn civil(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// The first day of Ruby's default Gregorian calendar, 1582-10-15.
const REFORM_DAY: i64 = -141_427;

fn ruby_date(days: i64) -> String {
    let (year, month, day) = civil(days);
    if days >= REFORM_DAY {
        format!("Date.new({year}, {month}, {day})")
    } else {
        // Before the reform `Date.new(y, m, d)` means a Julian date.
        format!("Date.new({year}, {month}, {day}, Date::GREGORIAN)")
    }
}

fn ruby_time(raw: i64, unit: &TimeUnit) -> String {
    let per_second: i128 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let nanos = i128::from(raw) * (1_000_000_000 / per_second);
    let seconds = nanos.div_euclid(1_000_000_000) as i64;
    let subsecond = nanos.rem_euclid(1_000_000_000) as i64;
    let (year, month, day) = civil(seconds.div_euclid(86_400));
    let second_of_day = seconds.rem_euclid(86_400);
    let (hour, minute, second) = (
        second_of_day / 3_600,
        second_of_day / 60 % 60,
        second_of_day % 60,
    );
    // The seventh argument of Time.utc is microseconds; a Rational literal
    // carries the nanoseconds exactly.
    let fraction = match (subsecond / 1_000, subsecond % 1_000) {
        (0, 0) => String::new(),
        (micros, 0) => format!(", {micros}"),
        (micros, nanos) => format!(", {micros}.{nanos:03}r"),
    };
    format!("Time.utc({year}, {month}, {day}, {hour}, {minute}, {second}{fraction})")
}

fn ruby_decimal(unscaled: &str, scale: i8) -> String {
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", unscaled),
    };
    let scale = scale as usize;
    let text = if scale == 0 {
        digits.to_string()
    } else {
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (integer, fraction) = padded.split_at(padded.len() - scale);
        format!("{integer}.{fraction}")
    };
    format!("BigDecimal(\"{sign}{text}\")")
}

/// The Ruby value parket is specified to return for one cell.
fn ruby(kind: &Kind, array: &dyn Array, row: usize) -> String {
    if array.is_null(row) || matches!(kind, Kind::Leaf(DataType::Null)) {
        return "nil".to_string();
    }
    match kind {
        Kind::Uuid => {
            let hex: String = array
                .as_fixed_size_binary()
                .value(row)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            format!(
                "\"{}-{}-{}-{}-{}\"",
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..]
            )
        }
        Kind::List(element) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let cells: Vec<String> = (offsets[row] as usize..offsets[row + 1] as usize)
                .map(|child| ruby(element, list.values().as_ref(), child))
                .collect();
            format!("[{}]", cells.join(", "))
        }
        Kind::Map(key, value) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            // Like Hash#[]=: a repeated key keeps its first position and
            // takes the last value.
            let mut pairs: Vec<(String, String)> = Vec::new();
            for child in offsets[row] as usize..offsets[row + 1] as usize {
                let k = ruby(key, map.keys().as_ref(), child);
                let v = ruby(value, map.values().as_ref(), child);
                match pairs.iter_mut().find(|pair| pair.0 == k) {
                    Some(pair) => pair.1 = v,
                    None => pairs.push((k, v)),
                }
            }
            let pairs: Vec<String> = pairs.iter().map(|(k, v)| format!("{k} => {v}")).collect();
            format!("{{{}}}", pairs.join(", "))
        }
        Kind::Struct(fields) => {
            let columns = array.as_struct().columns();
            let pairs: Vec<String> = fields
                .iter()
                .zip(columns)
                .map(|((name, kind), column)| {
                    format!(
                        "{} => {}",
                        ruby_string(name),
                        ruby(kind, column.as_ref(), row)
                    )
                })
                .collect();
            format!("{{{}}}", pairs.join(", "))
        }
        Kind::Leaf(data_type) => ruby_leaf(data_type, array, row),
        Kind::Unsupported(data_type) => unreachable!("{data_type} columns are never listed"),
    }
}

fn ruby_leaf(data_type: &DataType, array: &dyn Array, row: usize) -> String {
    match data_type {
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::UInt8 => array.as_primitive::<UInt8Type>().value(row).to_string(),
        DataType::UInt16 => array.as_primitive::<UInt16Type>().value(row).to_string(),
        DataType::UInt32 => array.as_primitive::<UInt32Type>().value(row).to_string(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
        DataType::Float16 => ruby_float(array.as_primitive::<Float16Type>().value(row).to_f64()),
        DataType::Float32 => ruby_float(f64::from(array.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => ruby_float(array.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => ruby_string(array.as_string::<i32>().value(row)),
        DataType::Binary => ruby_binary(array.as_binary::<i32>().value(row)),
        DataType::FixedSizeBinary(_) => ruby_binary(array.as_fixed_size_binary().value(row)),
        DataType::Date32 => ruby_date(i64::from(array.as_primitive::<Date32Type>().value(row))),
        // Time of day is Integer nanoseconds since midnight in every unit.
        DataType::Time32(TimeUnit::Millisecond) => {
            (i64::from(array.as_primitive::<Time32MillisecondType>().value(row)) * 1_000_000)
                .to_string()
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            (array.as_primitive::<Time64MicrosecondType>().value(row) * 1_000).to_string()
        }
        DataType::Time64(TimeUnit::Nanosecond) => array
            .as_primitive::<Time64NanosecondType>()
            .value(row)
            .to_string(),
        DataType::Timestamp(unit, _) => {
            let raw = match unit {
                TimeUnit::Millisecond => {
                    array.as_primitive::<TimestampMillisecondType>().value(row)
                }
                TimeUnit::Microsecond => {
                    array.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
                TimeUnit::Second => panic!("Parquet has no second-resolution timestamp"),
            };
            ruby_time(raw, unit)
        }
        DataType::Decimal128(_, scale) => ruby_decimal(
            &array
                .as_primitive::<Decimal128Type>()
                .value(row)
                .to_string(),
            *scale,
        ),
        DataType::Decimal256(_, scale) => ruby_decimal(
            &array
                .as_primitive::<Decimal256Type>()
                .value(row)
                .to_string(),
            *scale,
        ),
        other => unreachable!("{other} is not readable"),
    }
}

/// A list too long to print in full keeps its first `head` and last `tail` items.
fn elide<T>(items: Vec<T>, head: usize, tail: usize) -> (Vec<T>, Option<usize>, Vec<T>) {
    if items.len() <= head + tail + 1 {
        return (items, None, Vec::new());
    }
    let hidden = items.len() - head - tail;
    let mut items = items;
    let end = items.split_off(items.len() - tail);
    items.truncate(head);
    (items, Some(hidden), end)
}

/// Above this many columns a section lists only the first and last few.
const MAX_COLUMNS_LISTED: usize = 24;

/// What a README section says before it describes the decoded file.
struct Heading<'a> {
    file_name: &'a str,
    about: &'a str,
    notes: &'a [&'a str],
    listing: Listing,
}

fn section_body(heading: &Heading, file: &Loaded, bytes: u64, digest: &str) -> String {
    let metadata = &file.metadata;
    let descriptor = metadata.file_metadata().schema_descr();
    let leaves = descriptor.columns();
    let batch = &file.batch;
    let schema = batch.schema();
    let wide = batch.num_columns() > MAX_COLUMNS_LISTED;
    let mut out = String::new();

    out.push_str(&format!(
        "## `{}`\n\n{}\n\n",
        heading.file_name, heading.about
    ));

    let groups: Vec<usize> = metadata
        .row_groups()
        .iter()
        .map(|g| g.num_rows() as usize)
        .collect();
    let layout = match groups.as_slice() {
        [] => "no row groups".to_string(),
        [_] => "1 row group".to_string(),
        [first, rest @ ..] if rest.iter().all(|n| n == first) => {
            format!("{} row groups of {first} rows", groups.len())
        }
        _ => format!("{} row groups of {groups:?} rows", groups.len()),
    };
    let rows = match batch.num_rows() {
        1 => "1 row".to_string(),
        n => format!("{n} rows"),
    };
    out.push_str(&format!("- {rows}, {layout}\n"));
    out.push_str(&format!("- {bytes} bytes, sha256 `{digest}`\n"));
    for note in heading.notes {
        out.push_str(&format!("- {note}\n"));
    }

    let mut printed = Vec::new();
    print_schema(&mut printed, descriptor.root_schema());
    let printed = String::from_utf8_lossy(&printed);
    let lines: Vec<&str> = printed.lines().filter(|line| !line.is_empty()).collect();
    out.push_str("\n```text\n");
    if wide {
        let (head, hidden, tail) = elide(lines, 4, 3);
        out.push_str(&head.join("\n"));
        if let Some(hidden) = hidden {
            out.push_str(&format!(
                "\n  ... {hidden} more columns of the same form ...\n"
            ));
        }
        out.push_str(&tail.join("\n"));
    } else {
        out.push_str(&lines.join("\n"));
    }
    out.push_str("\n```\n\n");

    let kinds = kinds(file);

    out.push_str("| column | logical type | nullable |\n|---|---|---|\n");
    let rows: Vec<String> = schema
        .fields()
        .iter()
        .zip(&kinds)
        .map(|(field, kind)| {
            format!(
                "| `{}` | `{}` | {} |\n",
                field.name(),
                type_name(kind),
                field.is_nullable()
            )
        })
        .collect();
    let (head, hidden, tail) = if wide {
        elide(rows, 3, 2)
    } else {
        (rows, None, Vec::new())
    };
    out.push_str(&head.concat());
    if let Some(hidden) = hidden {
        out.push_str(&format!("| ... {hidden} more ... | | |\n"));
    }
    out.push_str(&tail.concat());

    if let Some(first_group) = metadata.row_groups().first() {
        out.push_str("\n| leaf | max def / rep level | codec | encodings | pages in row group 0 | dictionary-only |\n|---|---|---|---|---|---|\n");
        let rows: Vec<String> = leaves
            .iter()
            .enumerate()
            .map(|(index, leaf)| {
                let chunk = first_group.column(index);
                let encodings: Vec<String> = chunk.encodings().map(|e| e.to_string()).collect();
                let pages = file.pages[index];
                let mut page_text = Vec::new();
                if pages.dictionary > 0 {
                    page_text.push(format!("{} dictionary", pages.dictionary));
                }
                if pages.v1 > 0 {
                    page_text.push(format!("{} data v1", pages.v1));
                }
                if pages.v2 > 0 {
                    page_text.push(format!("{} data v2", pages.v2));
                }
                let gate = metadata
                    .row_groups()
                    .iter()
                    .all(|group| dictionary_only(group.column(index)));
                format!(
                    "| `{}` | {} / {} | {} | {} | {} | {} |\n",
                    leaf.path().string(),
                    leaf.max_def_level(),
                    leaf.max_rep_level(),
                    chunk.compression(),
                    encodings.join(", "),
                    page_text.join(", "),
                    if gate { "yes" } else { "no" }
                )
            })
            .collect();
        let (head, hidden, tail) = if wide {
            elide(rows, 3, 2)
        } else {
            (rows, None, Vec::new())
        };
        out.push_str(&head.concat());
        if let Some(hidden) = hidden {
            out.push_str(&format!("| ... {hidden} more ... | | | | | |\n"));
        }
        out.push_str(&tail.concat());
    }

    out.push_str("\n```ruby\n");
    match heading.listing {
        Listing::Columns => {
            out.push_str("# column => every value, in row order\n{\n");
            for ((field, kind), column) in schema.fields().iter().zip(&kinds).zip(batch.columns()) {
                if !supported(kind) {
                    out.push_str(&format!(
                        "  # {} raises Parket::UnsupportedError when selected\n",
                        ruby_string(field.name())
                    ));
                    continue;
                }
                let cells: Vec<String> = (0..batch.num_rows())
                    .map(|row| ruby(kind, column.as_ref(), row))
                    .collect();
                out.push_str(&format!(
                    "  {} => [{}],\n",
                    ruby_string(field.name()),
                    cells.join(", ")
                ));
            }
            out.push_str("}\n");
        }
        Listing::Rows => {
            let last = batch.num_rows().saturating_sub(1);
            let mut shown = vec![0, 1, 2, last];
            shown.retain(|row| *row < batch.num_rows());
            shown.dedup();
            out.push_str("# rows as `each_row(as: :array)` yields them\n");
            for (field, kind) in schema.fields().iter().zip(&kinds) {
                if !supported(kind) {
                    out.push_str(&format!(
                        "# left out: {} raises Parket::UnsupportedError when selected\n",
                        ruby_string(field.name())
                    ));
                }
            }
            for row in shown {
                let cells: Vec<String> = kinds
                    .iter()
                    .zip(batch.columns())
                    .filter(|(kind, _)| supported(kind))
                    .map(|(kind, column)| ruby(kind, column.as_ref(), row))
                    .collect();
                let (head, hidden, tail) = if wide {
                    elide(cells, 3, 2)
                } else {
                    (cells, None, Vec::new())
                };
                match hidden {
                    // Not Ruby once elided, so it stays inside the comment.
                    Some(hidden) => out.push_str(&format!(
                        "# row {row}: [{}, ... {hidden} more ..., {}]\n",
                        head.join(", "),
                        tail.join(", ")
                    )),
                    None => out.push_str(&format!("[{}], # row {row}\n", head.join(", "))),
                }
            }
            let nulls: Vec<String> = schema
                .fields()
                .iter()
                .zip(batch.columns())
                .filter(|(_, column)| column.null_count() > 0)
                .map(|(field, column)| format!("{} {}", field.name(), column.null_count()))
                .collect();
            if !nulls.is_empty() {
                out.push_str(&format!("# nil cells per column: {}\n", nulls.join(", ")));
            }
        }
    }
    out.push_str("```\n");
    out
}

const PREAMBLE: &str = "# Generated Parquet fixtures

Do not edit anything in this directory by hand. `bundle exec rake fixtures`
rewrites every `.parquet` file and this README from the `fixtures` module of
`benchmark/tools/src/lib.rs`. `bundle exec rake fixtures:verify` decodes the
checked-in files and fails if they, or this README, no longer match the
generator.

Every file is written by arrow-rs with `created_by` set to
`parket-bench datagen v1` and without an embedded `ARROW:schema`. Generation is
byte-deterministic, so regenerating with the same arrow-rs changes nothing.

## Reading a section

Each section is rendered from the file after decoding it, not from the values
the generator meant to write:

- the Parquet schema, as arrow-rs prints it;
- one row per top-level column, with its type in parket's vocabulary.
  `Field#type` is the leading word as a Symbol (`timestamp(us, utc)` is
  `:timestamp` with `unit: :us` and `utc: true`; `decimal(9, 2)` has
  `precision: 9, scale: 2`; `fixed_binary(4)` has `length: 4`), and the text
  inside `<...>` describes `children`;
- one row per Parquet leaf column. \"dictionary-only\" is yes when every row
  group's chunk has a dictionary page and only dictionary-encoded data pages;
- the values, as Ruby literals of what parket is specified to return.

Small fixtures list every value per column. The closed-form fixtures list the
first three rows and the last one, and give the formula in the notes.

`cargo run --release -p parket-bench --bin datagen -- show FILE...` prints any
other small Parquet file in the same form, for example one of the files under
`../parquet-ruby`.

Conventions in the Ruby literals:

- `\"...\".b` is an ASCII-8BIT String; every other String is UTF-8.
- `Float::NAN` stands for a NaN, which is not `==` to itself: assert `nan?`.
- A `-0.0` is negative zero: `0.0 == -0.0`, so assert `1 / value` or `to_s`.
- Timestamps are `Time.utc(year, month, day, hour, minute, second, microseconds)`.
  A Rational such as `123456.789r` carries nanoseconds: `nsec` is 123456789.
  Naive and UTC-adjusted columns produce the same `Time`.
- Dates are proleptic Gregorian. Before 1582-10-15 the literal passes
  `Date::GREGORIAN`, because `Date.new(1, 1, 1)` alone means a Julian date.
  `Date#==` compares the day, not the calendar, so the literal equals the
  `Date.jd` value parket builds.
- Time of day is an Integer count of nanoseconds since midnight.
- Decimals are `BigDecimal`, at any scale.
- A map prints as the Hash it becomes: a repeated key keeps the last value.

Two definitions the closed forms refer to:

```ruby
CATS = %w[alpha beta gamma delta epsilon].freeze

# Stateless splitmix64 of (column, row); decides the nulls of `nested_rg` and
# of the benchmark shapes.
def h(col, i)
  mask = 0xFFFF_FFFF_FFFF_FFFF
  z = (i + col * 0x9E3779B97F4A7C15 + 0x9E3779B97F4A7C15) & mask
  z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & mask
  z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & mask
  z ^ (z >> 31)
end
```
";

fn readme(sections: &[Section]) -> String {
    let mut out = String::from(PREAMBLE);
    out.push_str(
        "\n## Files\n\n| file | rows | row groups | bytes | contents |\n|---|---|---|---|---|\n",
    );
    for section in sections {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} |\n",
            section.file_name, section.rows, section.row_groups, section.bytes, section.about
        ));
    }
    let total: u64 = sections.iter().map(|section| section.bytes).sum();
    out.push_str(&format!("\n{} files, {total} bytes.\n", sections.len()));
    for section in sections {
        out.push('\n');
        out.push_str(&section.body);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh directory under the system temp directory, removed on drop.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("parket-datagen-{}-{name}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("temp directory");
            Scratch(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn files(dir: &Path) -> Vec<(String, String)> {
        let mut files: Vec<(String, String)> = fs::read_dir(dir)
            .expect("directory")
            .map(|entry| {
                let path = entry.expect("entry").path();
                let name = path
                    .file_name()
                    .expect("name")
                    .to_string_lossy()
                    .into_owned();
                (name, sha256::file_hex(&path).expect("readable"))
            })
            .collect();
        files.sort();
        files
    }

    #[test]
    fn fixtures_verify_and_are_byte_deterministic() {
        let (first, second) = (Scratch::new("first"), Scratch::new("second"));
        write_fixtures(&first.0).expect("first generation");
        write_fixtures(&second.0).expect("second generation");
        verify_fixtures(&first.0).expect("the generated fixtures verify");
        let listing = files(&first.0);
        assert_eq!(
            listing.len(),
            fixtures::all().len() + 1,
            "one file per fixture and the README"
        );
        assert_eq!(listing, files(&second.0));
    }

    #[test]
    fn verify_rejects_a_changed_fixture() {
        let dir = Scratch::new("changed");
        write_fixtures(&dir.0).expect("generation");
        // Another valid fixture under the wrong name: decodes, but is not
        // what the generator describes.
        fs::copy(dir.0.join("uuid.parquet"), dir.0.join("misc.parquet")).expect("copy");
        let error = verify_fixtures(&dir.0).expect_err("a swapped file must not verify");
        assert!(error.to_string().starts_with("misc.parquet: "), "{error}");
    }

    #[test]
    fn verify_rejects_a_stale_readme() {
        let dir = Scratch::new("stale");
        write_fixtures(&dir.0).expect("generation");
        let path = dir.0.join(README);
        let text = fs::read_to_string(&path)
            .expect("README")
            .replace("-32768", "-32767");
        fs::write(&path, text).expect("write");
        let error = verify_fixtures(&dir.0).expect_err("an edited README must not verify");
        assert!(
            error.to_string().contains("README.md does not describe"),
            "{error}"
        );
    }

    #[test]
    fn floats_print_like_ruby_inspect() {
        assert_eq!(ruby_float(0.0), "0.0");
        assert_eq!(ruby_float(-0.0), "-0.0");
        assert_eq!(ruby_float(1.5), "1.5");
        assert_eq!(ruby_float(100.0), "100.0");
        assert_eq!(ruby_float(0.1), "0.1");
        assert_eq!(ruby_float(f64::from(0.1f32)), "0.10000000149011612");
        assert_eq!(ruby_float(0.0001), "0.0001");
        assert_eq!(ruby_float(0.00001), "1.0e-05");
        assert_eq!(ruby_float(1e15), "1000000000000000.0");
        assert_eq!(ruby_float(1e16), "1.0e+16");
        assert_eq!(ruby_float(123456789012345680.0), "1.2345678901234568e+17");
        assert_eq!(ruby_float(f64::MAX), "1.7976931348623157e+308");
        assert_eq!(ruby_float(f64::from_bits(1)), "5.0e-324");
        assert_eq!(ruby_float(f64::from(f32::MAX)), "3.4028234663852886e+38");
        assert_eq!(ruby_float(-65504.0), "-65504.0");
        assert_eq!(ruby_float(f64::NAN), "Float::NAN");
        assert_eq!(ruby_float(f64::NEG_INFINITY), "-Float::INFINITY");
    }

    #[test]
    fn strings_print_as_ruby_literals() {
        assert_eq!(ruby_string("a\0b"), "\"a\\u0000b\"");
        assert_eq!(ruby_string("say \"hi\"\n"), "\"say \\\"hi\\\"\\n\"");
        assert_eq!(ruby_string("#{x} # y"), "\"\\#{x} # y\"");
        assert_eq!(ruby_string("h\u{e9}llo"), "\"h\u{e9}llo\"");
        assert_eq!(ruby_binary(b"\xff\x00a\"\\"), "\"\\xFF\\x00a\\\"\\\\\".b");
    }

    #[test]
    fn dates_are_proleptic_gregorian() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(19_782), (2024, 2, 29));
        assert_eq!(civil(-1), (1969, 12, 31));
        assert_eq!(civil(-719_162), (1, 1, 1));
        assert_eq!(civil(2_932_896), (9999, 12, 31));
        assert_eq!(ruby_date(REFORM_DAY), "Date.new(1582, 10, 15)");
        assert_eq!(
            ruby_date(REFORM_DAY - 1),
            "Date.new(1582, 10, 14, Date::GREGORIAN)"
        );
    }

    #[test]
    fn times_keep_nanoseconds_and_floor_negative_epochs() {
        assert_eq!(
            ruby_time(0, &TimeUnit::Millisecond),
            "Time.utc(1970, 1, 1, 0, 0, 0)"
        );
        assert_eq!(
            ruby_time(-1, &TimeUnit::Millisecond),
            "Time.utc(1969, 12, 31, 23, 59, 59, 999000)"
        );
        assert_eq!(
            ruby_time(1_700_000_000_123_456_789, &TimeUnit::Nanosecond),
            "Time.utc(2023, 11, 14, 22, 13, 20, 123456.789r)"
        );
        assert_eq!(
            ruby_time(i64::MIN, &TimeUnit::Nanosecond),
            "Time.utc(1677, 9, 21, 0, 12, 43, 145224.192r)"
        );
        assert_eq!(
            ruby_time(-1, &TimeUnit::Nanosecond),
            "Time.utc(1969, 12, 31, 23, 59, 59, 999999.999r)"
        );
    }

    #[test]
    fn decimals_place_the_point_by_scale() {
        assert_eq!(ruby_decimal("12345", 2), "BigDecimal(\"123.45\")");
        assert_eq!(ruby_decimal("-1", 2), "BigDecimal(\"-0.01\")");
        assert_eq!(ruby_decimal("0", 4), "BigDecimal(\"0.0000\")");
        assert_eq!(ruby_decimal("42", 0), "BigDecimal(\"42\")");
        assert_eq!(
            ruby_decimal("1", 38),
            format!("BigDecimal(\"0.{}1\")", "0".repeat(37))
        );
    }

    #[test]
    fn a_file_is_current_only_with_the_bytes_its_entry_names() {
        let dir = Scratch::new("current");
        let path = dir.0.join("shape.parquet");
        fs::write(&path, b"abc").expect("write");
        // The SHA-256 of "abc", from FIPS 180-2.
        let entry = "{\"file\": \"shape.parquet\", \"row_groups\": 1, \"bytes\": 3, \"sha256\": \
                     \"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}";
        assert!(is_current(entry, &path));

        // The same length with one byte changed: only the digest can tell.
        fs::write(&path, b"abd").expect("write");
        assert!(!is_current(entry, &path));
        fs::write(&path, b"abcd").expect("write");
        assert!(!is_current(entry, &path));
        fs::write(&path, b"abc").expect("write");
        assert!(is_current(entry, &path));
        assert!(!is_current(entry, &dir.0.join("missing.parquet")));
        // An entry without a digest vouches for nothing.
        assert!(!is_current(
            "{\"file\": \"shape.parquet\", \"bytes\": 3}",
            &path
        ));
    }

    #[test]
    fn manifest_entries_round_trip() {
        let dir = Scratch::new("manifest");
        let shape = shapes::catalog().remove(0);
        let entry = format!(
            "{}\"row_groups\": 1, \"bytes\": 26703605, \"sha256\": \"ab12\"}}",
            entry_prefix(&shape)
        );
        write_manifest(&dir.0, std::slice::from_ref(&entry)).expect("manifest");
        assert_eq!(manifest_entries(&dir.0), vec![entry.clone()]);
        assert_eq!(entry_field(&entry, "bytes"), Some("26703605"));
        assert_eq!(entry_field(&entry, "sha256"), Some("ab12"));
        assert_eq!(entry_field(&entry, "file"), Some("base.parquet"));

        let text = fs::read_to_string(dir.0.join(MANIFEST)).expect("manifest");
        fs::write(
            dir.0.join(MANIFEST),
            text.replace(GENERATOR, "parket-bench datagen v0"),
        )
        .expect("write");
        assert!(
            manifest_entries(&dir.0).is_empty(),
            "another generator version makes every entry stale"
        );

        // The manifest of the shapes before their `u64` column crossed 2^63
        // named no version of them; one of another version names another.
        assert!(text.starts_with(
            "{\n  \"generator\": \"parket-bench datagen v1\",\n  \"bench_data\": 2,\n  \"files\": [\n"
        ));
        for stale in [
            text.replace("  \"bench_data\": 2,\n", ""),
            text.replace("\"bench_data\": 2,", "\"bench_data\": 1,"),
            text.replace("\"bench_data\": 2,", "\"bench_data\": 20,"),
        ] {
            assert_ne!(stale, text);
            fs::write(dir.0.join(MANIFEST), stale).expect("write");
            assert!(
                manifest_entries(&dir.0).is_empty(),
                "another version of the benchmark shapes makes every entry stale"
            );
        }
        fs::write(dir.0.join(MANIFEST), &text).expect("write");
        assert_eq!(manifest_entries(&dir.0), vec![entry]);
    }
}
