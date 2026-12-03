//! The options of `Parket.write` as the two `WriterProperties` a file is
//! written with (dictionary on, with the direct encoding to fall back to,
//! and dictionary off), and the sample of a column's first values by which
//! an actor picks one of the two for its column chunk.

use std::{
    collections::HashSet,
    hash::{BuildHasherDefault, Hash, Hasher},
};

use parquet::{
    basic::{BrotliLevel, Compression, Encoding, GzipLevel, ZstdLevel},
    file::properties::{
        EnabledStatistics, WriterProperties, WriterPropertiesBuilder,
        DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    },
    schema::types::ColumnPath,
};

use super::{
    column::{Parts, Values},
    schema::{ColumnSpec, Kind, Storage},
};

/// What the `dictionary:` option says of the columns: whether a column
/// is written with a dictionary, or without one, or `None` to let every
/// chunk of it choose by its first values.
pub(crate) enum Dictionary {
    /// The same for every column.
    All(Option<bool>),
    /// One for each column, in the order of the schema: the option was a
    /// Hash, and a column it does not name chooses by its values.
    Each(Vec<Option<bool>>),
}

impl Dictionary {
    /// What was said of column `column`.
    pub(crate) fn of(&self, column: usize) -> Option<bool> {
        match self {
            Self::All(all) => *all,
            Self::Each(each) => each.get(column).copied().flatten(),
        }
    }
}

/// What `Parket.write` was told about how to encode the file.
pub(crate) struct Options {
    compression: Compression,
    statistics: bool,
    pub(crate) dictionary: Dictionary,
    delta: bool,
}

/// The levels a codec takes, for the message about one it does not.
const LEVELS: [(&str, i64, i64); 3] = [("zstd", -131_072, 22), ("gzip", 0, 9), ("brotli", 0, 11)];

impl Options {
    /// `codec` is the name of the `compression:` option, which
    /// `lib/parket/writer.rb` has checked to be one of the six. The `Err`
    /// is the message of an ArgumentError.
    pub(crate) fn new(
        codec: &str,
        level: Option<Level<'_>>,
        statistics: bool,
        dictionary: Dictionary,
        delta: bool,
    ) -> Result<Self, String> {
        Ok(Self {
            compression: compression(codec, level)?,
            statistics,
            dictionary,
            delta,
        })
    }

    /// The properties of the two factories column writers come from:
    /// first those with a dictionary for every column, which falls back to
    /// the direct encoding of the column once it has grown past a page,
    /// and then those with the direct encoding alone. They differ in
    /// nothing else, and depend on nothing but the options and the
    /// schema.
    pub(crate) fn properties(
        &self,
        columns: &[ColumnSpec],
    ) -> (WriterProperties, WriterProperties) {
        let common = || {
            let statistics = if self.statistics {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::None
            };
            let mut builder = WriterProperties::builder()
                .set_created_by(created_by())
                .set_compression(self.compression)
                .set_statistics_enabled(statistics);
            for column in columns {
                let path = || ColumnPath::new(vec![column.name.clone()]);
                if let Some(encoding) = self.direct(column) {
                    // With a dictionary this is what the column falls
                    // back to; without, what it is written in.
                    builder = builder.set_column_encoding(path(), encoding);
                }
                if !bounded(column) {
                    builder =
                        builder.set_column_statistics_enabled(path(), EnabledStatistics::None);
                }
            }
            builder
        };
        let build = |dictionary: bool| -> WriterProperties {
            let builder: WriterPropertiesBuilder = common();
            builder.set_dictionary_enabled(dictionary).build()
        };
        (build(true), build(false))
    }

    /// The encoding of a column that is not PLAIN, the default.
    fn direct(&self, column: &ColumnSpec) -> Option<Encoding> {
        let integers = matches!(column.kind.storage(), Storage::I32 | Storage::I64);
        (integers && self.delta).then_some(Encoding::DELTA_BINARY_PACKED)
    }
}

/// The most bytes of a smallest or a largest value that arrow-rs writes
/// as they are: it cuts a longer one to this many
/// (`DEFAULT_STATISTICS_TRUNCATE_LENGTH`, and the same again for the
/// index of the pages), for every column of bytes, of a fixed length or
/// not, and takes no other length for one column than for the rest.
const MOST_BOUND_BYTES: i32 = 64;

// An arrow-rs that cuts at another length, or at none, is one to look at
// `bounded` again for: the build stops here rather than write bounds that
// were cut for a column this lets through.
const _: () = assert!(
    matches!(DEFAULT_STATISTICS_TRUNCATE_LENGTH, Some(64))
        && matches!(DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, Some(64))
);

/// Whether the smallest and the largest value of `column` can be written
/// as what they are: whether statistics can be written for it at all.
///
/// A long string that is cut short is still a bound of its column. A
/// value of a fixed_binary column that is cut short is no value of the
/// column: a reader that takes the bounds of such a column for values of
/// its length reads past their end. With pyarrow 26.0.1 the process ends
/// when the statistics of such a chunk are asked for, and a read with a
/// filter on the column never returns (apache/arrow-rs#12541, which asks
/// arrow-rs not to cut them; this goes when it does not). So a
/// fixed_binary column of more bytes than arrow-rs leaves whole gets no
/// statistics, whatever was asked for: neither bounds nor a count of its
/// nulls, which arrow-rs writes together or not at all.
fn bounded(column: &ColumnSpec) -> bool {
    !matches!(column.kind, Kind::FixedBinary(width) if width > MOST_BOUND_BYTES)
}

/// What the footer of a file names as its writer.
fn created_by() -> String {
    // arrow-rs names itself in the properties it builds by default.
    let arrow_rs = WriterProperties::builder().build();
    format!(
        "parket version {} ({})",
        env!("CARGO_PKG_VERSION"),
        arrow_rs.created_by()
    )
}

/// The `compression_level:` option, if one was given: the Integer, or
/// `None` for one too large to be the level of anything, and its digits
/// for the message.
pub(crate) struct Level<'a> {
    pub(crate) value: Option<i64>,
    pub(crate) digits: &'a str,
}

fn compression(codec: &str, level: Option<Level<'_>>) -> Result<Compression, String> {
    let Some(level) = level else {
        return Ok(match codec {
            "zstd" => Compression::ZSTD(ZstdLevel::default()),
            "gzip" => Compression::GZIP(GzipLevel::default()),
            "brotli" => Compression::BROTLI(BrotliLevel::default()),
            "snappy" => Compression::SNAPPY,
            "lz4_raw" => Compression::LZ4_RAW,
            "uncompressed" => Compression::UNCOMPRESSED,
            other => return Err(format!("unknown compression {other:?}")),
        });
    };
    // arrow-rs is what says whether a codec takes a level.
    let taken = match codec {
        "zstd" => level
            .value
            .and_then(|level| i32::try_from(level).ok())
            .and_then(|level| ZstdLevel::try_new(level).ok())
            .map(Compression::ZSTD),
        "gzip" => level
            .value
            .and_then(|level| u32::try_from(level).ok())
            .and_then(|level| GzipLevel::try_new(level).ok())
            .map(Compression::GZIP),
        "brotli" => level
            .value
            .and_then(|level| u32::try_from(level).ok())
            .and_then(|level| BrotliLevel::try_new(level).ok())
            .map(Compression::BROTLI),
        _ => None,
    };
    taken.ok_or_else(|| {
        let digits = level.digits;
        match LEVELS.iter().find(|(name, _, _)| *name == codec) {
            Some((_, low, high)) => {
                format!("compression_level must be from {low} to {high} for {codec}, got {digits}")
            }
            None => format!("compression_level: {codec} has no levels, got {digits}"),
        }
    })
}

/// The most rows of a hand-off the sample looks at.
const SAMPLE_ROWS: usize = 8192;

/// The fewest rows that say anything about how often a byte value
/// repeats: below this a string column gets its dictionary unasked.
const TELLING_ROWS: usize = 4096;

/// Of the values of a fixed size, every one in this many is looked at.
const STRIDE: usize = 4;

/// Whether the column chunk that starts with `parts` is to be written
/// with a dictionary, going by its first rows.
///
/// A column of strings or bytes gets one unless nearly all of its values
/// differ: unless there are enough rows to tell, and at most one value in
/// ten repeats an earlier one. A dictionary of values that do not repeat
/// is the values again, and then the indices on top.
///
/// A column of numbers gets one if at most half of the values looked at
/// are distinct. Its direct encoding is good at what a dictionary is bad
/// at, numbers that go up or do not repeat, so the bar is higher.
///
/// Nulls are no values and are passed over. The answer depends on the
/// rows alone: the same rows give the same file.
pub(crate) fn wants_dictionary(parts: &Parts) -> bool {
    let rows = parts.rows.min(SAMPLE_ROWS);
    match &parts.values {
        // A boolean has no dictionary to be written with.
        Values::Bool(_) => false,
        Values::Bytes { offsets, data } => {
            if parts.rows < TELLING_ROWS {
                return true;
            }
            let values = (0..rows)
                .filter(|row| parts.is_valid(*row))
                .filter_map(|row| {
                    let from = usize::try_from(*offsets.get(row)?).ok()?;
                    let to = usize::try_from(*offsets.get(row + 1)?).ok()?;
                    data.get(from..to)
                });
            repeats_often(values)
        }
        Values::Fixed { width, data } => {
            let width = (*width).max(1);
            few_distinct(parts, rows, |row| data.get(row * width..(row + 1) * width))
        }
        Values::I32(values) => few_distinct(parts, rows, |row| values.get(row).copied()),
        Values::I64(values) => few_distinct(parts, rows, |row| values.get(row).copied()),
        Values::I128(values) => few_distinct(parts, rows, |row| values.get(row).copied()),
        // By their bits: 0.0 and -0.0 are two values to the encoder too.
        Values::F32(values) => few_distinct(parts, rows, |row| {
            values.get(row).map(|value| value.to_bits())
        }),
        Values::F64(values) => few_distinct(parts, rows, |row| {
            values.get(row).map(|value| value.to_bits())
        }),
    }
}

/// The hash of the sets the sample keeps its values in: a multiplication
/// per eight bytes. The default hash of a set is made to withstand keys
/// chosen to collide, at four times the price, and cost a twentieth of
/// the time a file of strings took to write. Here a collision costs a
/// comparison, in a set of a few thousand values that lives for one look.
#[derive(Default)]
struct Mixer(u64);

impl Mixer {
    const FACTOR: u64 = 0x517c_c1b7_2722_0a95;

    fn mix(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(Self::FACTOR);
    }
}

impl Hasher for Mixer {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.mix(u64::from_le_bytes(*word));
        }
        let mut last = [0; 8];
        for (to, from) in last.iter_mut().zip(rest) {
            *to = *from;
        }
        self.mix(u64::from_le_bytes(last));
    }

    fn write_u32(&mut self, value: u32) {
        self.mix(u64::from(value));
    }

    fn write_u64(&mut self, value: u64) {
        self.mix(value);
    }

    fn write_usize(&mut self, value: usize) {
        self.mix(value as u64);
    }

    fn finish(&self) -> u64 {
        // A multiplication carries nothing downwards, and a table looks
        // at the low bits first.
        self.0 ^ (self.0 >> 32)
    }
}

type Seen<T> = HashSet<T, BuildHasherDefault<Mixer>>;

/// Whether more than one in ten of `values` repeats an earlier one. Stops
/// looking as soon as that many have.
///
/// `values` are the values of the rows looked at, without the nulls among
/// them, and the tenth is a tenth of those: "at most 10% of the rows
/// examined repeat an earlier value" is read as 10% of the values
/// examined. A null repeats nothing and is no value to encode, so a
/// column that is nine tenths null is judged by the tenth that is not;
/// counted against all the rows, its few values could repeat each other
/// throughout and still pass for unique. The floor of the benchmark
/// (`benchmark/tools/src/bin/wfloor.rs`) reads the rule the same way.
fn repeats_often<'a>(values: impl Iterator<Item = &'a [u8]> + Clone) -> bool {
    let count = values.clone().count();
    let allowed = count / 10;
    let mut seen = Seen::with_capacity_and_hasher(count, BuildHasherDefault::default());
    let mut repeats = 0;
    for value in values {
        if !seen.insert(value) {
            repeats += 1;
            if repeats > allowed {
                return true;
            }
        }
    }
    // A column of nothing but nulls has nothing to repeat, and nothing to
    // encode either way.
    false
}

/// Whether at most half of the values looked at, every `STRIDE`th of the
/// first `rows`, are distinct.
fn few_distinct<T: Eq + Hash>(
    parts: &Parts,
    rows: usize,
    value: impl Fn(usize) -> Option<T>,
) -> bool {
    let mut seen = Seen::default();
    let mut looked = 0usize;
    for row in (0..rows).step_by(STRIDE) {
        if !parts.is_valid(row) {
            continue;
        }
        if let Some(value) = value(row) {
            looked += 1;
            seen.insert(value);
        }
    }
    seen.len() <= looked / 2
}
