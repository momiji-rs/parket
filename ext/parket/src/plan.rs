//! `ScanPlan`: resolves and validates columns, row groups, offset and limit
//! before arrow-rs sees them, because arrow-rs panics on bad indices.

use std::{
    collections::HashSet,
    ops::Range,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use magnus::{function, prelude::*, Error, RModule, Ruby};
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        parquet_to_arrow_field_levels, FieldLevels, ProjectionMask,
    },
    basic::{Encoding, Type as PhysicalType},
    file::metadata::ColumnChunkMetaData,
    schema::types::ColumnDescPtr,
};

use crate::{
    convert::is_checked_string,
    error::{self, ScanError},
    int96::Twin,
};

pub(crate) fn init(_ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // For the tests only, and private for that reason: a scan with the
    // hint off is what a scan with it on has to agree with.
    module
        .singleton_class()?
        .define_private_method("_dictionary_hint", function!(set_dictionary_hint, 1))?;
    Ok(())
}

/// Whether plans ask arrow-rs for dictionaries; see `hinted`.
static DICTIONARY_HINT: AtomicBool = AtomicBool::new(true);

/// Turns the dictionary hint of later scans on or off, and returns the
/// previous setting.
fn set_dictionary_hint(on: bool) -> bool {
    DICTIONARY_HINT.swap(on, Ordering::Relaxed)
}

/// What a scan was asked to read, as it arrives from Ruby.
pub(crate) struct Selection {
    /// Top-level column names in output order; `None` is every column.
    pub(crate) columns: Option<Vec<String>>,
    /// Row group indices in read order; `None` is every row group.
    pub(crate) row_groups: Option<Vec<usize>>,
    /// Rows to skip, counted after the row groups are selected.
    pub(crate) offset: usize,
    /// Rows to read after the offset; `None` is all of them.
    pub(crate) limit: Option<usize>,
}

/// Rows `offset .. offset + limit` of row group `rg`: one unit of decode
/// work, and the unit a batch never crosses.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Task {
    pub(crate) rg: usize,
    pub(crate) offset: usize,
    pub(crate) limit: usize,
    pub(crate) cut: Cut,
}

/// Where the rows of a task come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    /// They are what the selection asks of the row group: all of it, or
    /// the part that `offset:` and `limit:` leave.
    Asked,
    /// They are one of the pieces such a task was cut into, so that
    /// several threads can decode one row group; see `ScanPlan::pieces`.
    Piece {
        /// The piece is the last of a row group that is read whole. A
        /// reader of the whole row group finds out if its pages hold more
        /// rows than the metadata declares, because it reads until they
        /// end. The reader of this piece has to look past its last row
        /// for the scan to fail the same way.
        to_the_end: bool,
    },
}

/// What a look at the first data pages of one column chunk found; see
/// `ScanPlan::pieces`.
pub(crate) struct Sample {
    /// How many pages were looked at.
    pub(crate) pages: usize,
    /// The rows in them.
    pub(crate) rows: usize,
    /// The rows in the longest of them.
    pub(crate) longest: usize,
    /// Whether they are all the data pages the chunk has.
    pub(crate) whole: bool,
}

/// The fewest rows of a piece. Measured on two million rows of three
/// numeric columns in one row group, read in batches by four threads:
/// 8.3 ms with pieces of 131,072 rows, 9.2 ms with pieces twice as long
/// and 9.9 ms with pieces half as long, against 20.9 ms for the row group
/// whole. Shorter pieces keep more threads busy and cost more: each one
/// adds what `ScanPlan::longest_page` describes.
const PIECE_ROWS: usize = 131_072;

/// The most leaf columns of a row group that the plan looks at the pages
/// of before it cuts the row group; see `ScanPlan::longest_page`. A look
/// at one column is some twenty small reads of a few microseconds each,
/// so this many come to about ten milliseconds, on the calling thread.
/// That is for headers as writers make them; what the looks of a scan
/// may cost whatever the headers hold is bounded apart from this, by
/// `pages::LOOK_WORK`.
const SAMPLED_LEAVES: usize = 256;

/// The fewest batches of a piece, which is what decides for the 65,536
/// rows a `to_buffer` read asks for at a time. Measured on two million
/// float64 values in one row group: 4.0 ms on four threads and 3.0 ms on
/// eight with pieces of four batches, 4.4 and 3.1 ms with two, and 4.4 ms
/// on either with eight, which leaves only four pieces to share out.
const PIECE_BATCHES: usize = 4;

/// The most pieces one task is cut into. The reader of a piece gets to
/// its first row by reading the header of every page before it, so
/// sixteen pieces read the headers of the task about eight times over
/// between them, and twice as many pieces would read them twice as
/// often. With a fixed length instead, the pieces of a row group ten
/// times as long would read its headers ten times as often.
const MAX_TASK_PIECES: usize = 16;

/// What the data pages of the selected columns have to hold on average,
/// in uncompressed bytes, for their row group to be cut. Reading a page
/// header costs a microsecond or two, the same for any page, and a piece
/// reads the headers of all the pages before it: with pages much smaller
/// than this, that outweighs decoding them. Measured on the same three
/// numeric columns, four threads against one: with pages of 20,000 rows
/// (110 KiB on average) the scan took 0.4 times as long for 1.3 times
/// the CPU time; with pages of 2,000 rows (12 KiB), 0.84 times as long
/// for 2.7 times the CPU time; with pages of 200 rows, 3.1 times as long.
const MIN_PAGE_BYTES: u128 = 64 * 1024;

pub(crate) struct ScanPlan {
    /// The selected top-level columns as schema indices, in output order.
    roots: Vec<usize>,
    /// For each of `roots`, the Parquet leaf columns it is read from, as a
    /// range of the file's leaves: one for a plain column, and one for
    /// every value at the bottom of a nested one.
    leaves: Vec<Range<usize>>,
    /// Output position to column of a decoded batch. arrow-rs returns the
    /// projected columns in file order, whatever order was asked for.
    pub(crate) perm: Vec<usize>,
    /// One per selected row group that has rows to give, in read order.
    pub(crate) tasks: Vec<Task>,
    /// Whether no selected column is repeated, at any level. arrow-rs
    /// can then skip a page by its header alone, which is what makes
    /// starting to read in the middle of a row group cheap. With a
    /// repeated column no reader skips at all; see `ScanPlan::decoded`.
    flat: bool,
    pub(crate) batch_size: usize,
    pub(crate) total_rows: u64,
    /// The compressed bytes the scan is expected to decode; decides
    /// whether it is worth decoding on threads.
    pub(crate) est_bytes: u64,
    /// The Arrow schema of the file, which is what the columns are to
    /// anyone who asks about them.
    schema: SchemaRef,
    /// The footer of the file, and the Arrow schema the columns are
    /// decoded to. That is `schema`, except for the columns `hinted`
    /// picked.
    pub(crate) meta: ArrowReaderMetadata,
    /// What the readers of the scan are built from: the selected columns
    /// of `meta`, in the form arrow-rs builds a reader of.
    pub(crate) levels: FieldLevels,
    /// The second decode of the selected columns that hold INT96
    /// timestamps, if any does; see `int96`.
    pub(crate) int96: Option<Twin>,
    /// Whether the scan packs its one column into a buffer of the
    /// column's own storage type, where every other scan converts cell by
    /// cell. Set by `packing`.
    pub(crate) packed: bool,
}

/// Why a scan cannot start. Kept apart from `ScanError` because most of
/// these are caller mistakes, which raise Ruby's own exception classes.
#[derive(Debug)]
pub(crate) enum PlanError {
    Scan(ScanError),
    /// `ArgumentError`.
    Argument(String),
    /// `IndexError`.
    Index(String),
    /// `Parket::ColumnNotFoundError`.
    ColumnNotFound(String),
    /// `Parket::Error`: the request is valid but has no answer in the
    /// shape that was asked for.
    Shape(String),
}

impl From<ScanError> for PlanError {
    fn from(error: ScanError) -> Self {
        PlanError::Scan(error)
    }
}

impl PlanError {
    /// Converts into the Ruby exception to raise. Needs the GVL.
    pub(crate) fn into_rb(self, ruby: &Ruby) -> Error {
        match self {
            PlanError::Scan(error) => error::to_rb(ruby, error),
            PlanError::Argument(message) => Error::new(ruby.exception_arg_error(), message),
            PlanError::Index(message) => Error::new(ruby.exception_index_error(), message),
            PlanError::ColumnNotFound(message) => {
                Error::new(ruby.get_inner(&error::COLUMN_NOT_FOUND_ERROR), message)
            }
            PlanError::Shape(message) => Error::new(ruby.get_inner(&error::ERROR), message),
        }
    }
}

/// How many column names a `ColumnNotFoundError` message lists; the same
/// number as `Parket::Schema` uses.
const NAMES_IN_ERROR: usize = 20;

impl ScanPlan {
    /// Plans a scan of `selection` that decodes `batch_size` rows at a
    /// time. `hash_keys` says the output is keyed by column name, which a
    /// selection that repeats a name cannot be.
    ///
    /// Calls no Ruby, so it may run under `guard`.
    pub(crate) fn build(
        meta: &ArrowReaderMetadata,
        selection: &Selection,
        batch_size: usize,
        hash_keys: bool,
    ) -> Result<Self, PlanError> {
        if batch_size == 0 {
            return Err(PlanError::Argument(
                "size must be a positive Integer, got 0".to_owned(),
            ));
        }
        let roots = resolve_columns(meta, selection.columns.as_deref())?;
        if hash_keys {
            reject_repeated_names(meta, &roots)?;
        }
        let mask = match selection.columns {
            None => ProjectionMask::all(),
            Some(_) => ProjectionMask::roots(meta.parquet_schema(), roots.iter().copied()),
        };
        let groups = resolve_row_groups(meta, selection.row_groups.as_deref())?;
        let tasks = split_rows(meta, &groups, selection.offset, selection.limit)?;
        let total_rows = tasks.iter().map(|task| task.limit as u64).sum();
        let all = leaves_of_roots(meta);
        let leaves: Vec<Range<usize>> = roots
            .iter()
            .map(|&root| all.get(root).cloned().unwrap_or(0..0))
            .collect();
        let flat = is_flat(meta, &leaves);
        let int96 = Twin::plan(meta, &roots, &leaves)?;
        let twice = int96.as_ref().map_or(&[][..], Twin::leaves);
        let est_bytes = estimate_bytes(meta, &mask, twice, flat, &tasks);
        let asked = hinted(meta, &roots, &leaves, &tasks, total_rows);
        // The schema that arrow-rs derives from the file by itself needs
        // no saying; one that asks for dictionaries does.
        let hint = asked.as_ref().map(|asked| asked.schema().fields());
        let levels = parquet_to_arrow_field_levels(meta.parquet_schema(), mask.clone(), hint)
            .map_err(ScanError::from)?;
        Ok(Self {
            perm: batch_positions(&roots),
            flat,
            leaves,
            roots,
            tasks,
            batch_size,
            total_rows,
            est_bytes,
            schema: Arc::clone(meta.schema()),
            meta: asked.unwrap_or_else(|| meta.clone()),
            levels,
            int96,
            packed: false,
        })
    }

    /// The plan for a read that packs its column into a buffer.
    pub(crate) fn packing(mut self) -> Self {
        self.packed = true;
        self
    }

    /// Whether the rows of `task` are reached by decoding the rows before
    /// them, which are then dropped, where any other task skips them.
    ///
    /// A column that is repeated cannot be skipped by its page headers,
    /// and what arrow-rs does instead, going through the repetition levels
    /// of the rows to skip, never ends on a page that has fewer levels
    /// than its header states: it asks for more of them for ever, where
    /// decoding the same page fails. A file can thus be made to hold a
    /// thread, and with it the process, for good. So such rows are
    /// decoded, which costs their values on top of their levels.
    pub(crate) fn decoded(&self, task: &Task) -> bool {
        !self.flat && task.offset > 0
    }

    /// Whether the batches the scan decodes may differ from the batches
    /// it is to yield, so that `each_batch` has to put its own together.
    ///
    /// A task that decodes the rows before its first counts its batches
    /// from the start of the row group, where the batches of a scan are
    /// counted from its first row.
    pub(crate) fn regrouped(&self) -> bool {
        self.tasks.iter().any(|task| self.decoded(task))
    }

    /// The name of the selected column that has a chunk of row group
    /// `rg` among `chunks`: the first in the file, if several do.
    /// `chunks` are (row group, leaf) pairs in ascending order.
    ///
    /// Searched from the side of the plan, by halving: what it costs
    /// grows with the selected columns, not with the chunks listed.
    pub(crate) fn column_among(&self, chunks: &[(usize, usize)], rg: usize) -> Option<&str> {
        let from = chunks.partition_point(|&(group, _)| group < rg);
        let to = chunks.partition_point(|&(group, _)| group <= rg);
        let listed = chunks.get(from..to)?;
        let hit = self
            .leaves
            .iter()
            .zip(&self.roots)
            .filter_map(|(run, &root)| {
                let at = listed.partition_point(|&(_, leaf)| leaf < run.start);
                let &(_, leaf) = listed.get(at)?;
                (leaf < run.end).then_some((leaf, root))
            })
            .min()?;
        let field = self.schema.fields().get(hit.1)?;
        Some(field.name().as_str())
    }

    /// The selected top-level fields as the file has them, in output
    /// order.
    pub(crate) fn fields(&self) -> impl Iterator<Item = &Field> {
        selected(self.schema.fields(), &self.roots)
    }

    /// The selected top-level fields as the scan decodes them, in output
    /// order, each with the descriptors of the Parquet leaf columns below
    /// it, in file order. The Arrow type alone does not say how a column
    /// is annotated in the file: whether its strings were checked, or its
    /// 16 bytes are a UUID.
    pub(crate) fn columns(&self) -> impl Iterator<Item = (&Field, &[ColumnDescPtr])> {
        let columns = self.meta.parquet_schema().columns();
        let fields = selected(self.meta.schema().fields(), &self.roots);
        fields.zip(&self.leaves).map(move |(field, leaves)| {
            // Empty rather than wrong: a column with no leaf to go by is
            // read as its Arrow type alone says.
            (field, columns.get(leaves.clone()).unwrap_or(&[]))
        })
    }

    /// How many batches the scan yields. A batch never crosses a task, and
    /// within a task only the last batch may be short.
    pub(crate) fn batches(&self) -> u64 {
        let size = self.batch_size as u64;
        self.tasks
            .iter()
            .map(|task| (task.limit as u64).div_ceil(size))
            .sum()
    }

    /// The tasks of the plan, with every task that is long enough cut into
    /// consecutive pieces, for several threads to decode one row group.
    /// `None` if no task is cut.
    ///
    /// A piece is a whole number of batches, counted from the first row of
    /// its task, so the batches of the pieces are the batches of the task:
    /// cutting changes which thread decodes a row, and nothing else. That
    /// rests on every reader counting the rows of a page the same way,
    /// whether it decodes the page or skips it to get to its piece, which
    /// `pages::Pages` sees to.
    ///
    /// `sample` looks at the first pages of a leaf column of a row group,
    /// given as (row group, leaf); `None` if it cannot. It is asked only
    /// about the first row group that has the rows to be cut, and about
    /// no more than `SAMPLED_LEAVES` of its columns.
    ///
    /// `task_rows` is the length of a piece that a test asks for, rounded
    /// up to whole batches and taken whatever the pages are like; 0 leaves
    /// the choice to the plan.
    pub(crate) fn pieces(
        &self,
        task_rows: usize,
        sample: &mut dyn FnMut(usize, usize) -> Option<Sample>,
    ) -> Option<Vec<Task>> {
        // With a repeated column arrow-rs decodes every page before the
        // first row of a piece to count the rows in it, so each piece
        // would cost what the pieces before it hold.
        if !self.flat {
            return None;
        }
        let asked = match task_rows {
            0 => PIECE_ROWS.max(self.batch_size.saturating_mul(PIECE_BATCHES)),
            rows => rows,
        };
        let shortest = asked.checked_next_multiple_of(self.batch_size)?;
        let mut pieces = Vec::new();
        let mut cut = false;
        // The pages of the first row group that is long enough stand for
        // those of all the others: a file is written with one set of page
        // limits, and a look at every row group of a file with thousands
        // of them would hold the scan up for longer than it can gain.
        let mut longest_page = None;
        for task in &self.tasks {
            let rows = match task_rows {
                // Before any page is looked at: most row groups are too
                // short to be cut whatever their pages are like.
                0 if task.limit / 2 < shortest => None,
                0 => longest_page
                    .get_or_insert_with(|| self.longest_page(task.rg, sample))
                    .and_then(|longest| piece_rows(task.limit, shortest, longest)),
                _ => Some(shortest),
            };
            // A task with less than two pieces' worth of rows stays whole.
            let Some(rows) = rows.filter(|rows| task.limit / 2 >= *rows) else {
                pieces.push(*task);
                continue;
            };
            cut = true;
            let whole = task.offset == 0
                && group_rows(&self.meta, task.rg).is_ok_and(|all| all == task.limit);
            let mut done = 0;
            while done < task.limit {
                let limit = rows.min(task.limit - done);
                let last = done + limit == task.limit;
                pieces.push(Task {
                    rg: task.rg,
                    // Within the row group, as `split_rows` made sure of.
                    offset: task.offset + done,
                    limit,
                    cut: Cut::Piece {
                        to_the_end: whole && last,
                    },
                });
                done += limit;
            }
        }
        cut.then_some(pieces)
    }

    /// The rows of the longest data page of row group `rg`, over the
    /// selected columns, each weighted by its bytes. `None` if the pages
    /// are too short for the row group to be cut, or cannot be told.
    ///
    /// A piece costs more than its rows in two ways, and both depend on
    /// the pages, which the footer says nothing about. Its reader reads
    /// the header of every page before its first row, and it decompresses
    /// the page that row is in, the start of which belongs to the piece
    /// before. Measured on two million rows of three numeric columns,
    /// cut into sixteen pieces for four threads: with each column chunk
    /// in one or two pages the scan took 3.1 times as long as whole, and
    /// 10 times the CPU time; with pages of 200 rows, the same.
    fn longest_page(
        &self,
        rg: usize,
        sample: &mut dyn FnMut(usize, usize) -> Option<Sample>,
    ) -> Option<usize> {
        let group = self.meta.metadata().row_groups().get(rg)?;
        let group_rows = u128::try_from(group.num_rows()).ok()?;
        // Over the selected leaves: their uncompressed bytes, their data
        // pages, and the rows of the longest page of each, weighted by
        // the bytes of its column.
        let (mut bytes, mut pages, mut weighted) = (0u128, 0u128, 0u128);
        // Every so-many-th of the selected leaves, so that a scan of
        // thousands of columns looks at no more of them than a scan of a
        // few hundred: the look is on the calling thread, with the GVL
        // held, and a footer may list a quarter of a million columns.
        // The columns left out are taken to be like the ones looked at.
        let selected = self.leaves.iter().map(Range::len).sum::<usize>();
        let step = selected.div_ceil(SAMPLED_LEAVES).max(1);
        for leaf in self.leaves.iter().flat_map(Range::clone).step_by(step) {
            let chunk = group.columns().get(leaf)?;
            let found = sample(rg, leaf)?;
            if found.pages == 0 || found.rows == 0 {
                return None;
            }
            // The pages after the ones looked at are taken to be like them.
            let count = match found.whole {
                true => found.pages as u128,
                false => (found.pages as u128)
                    .saturating_mul(group_rows)
                    .div_ceil(found.rows as u128),
            };
            let size = u128::try_from(chunk.uncompressed_size()).unwrap_or(0);
            bytes = bytes.saturating_add(size);
            pages = pages.saturating_add(count);
            weighted = weighted.saturating_add(size.saturating_mul(found.longest as u128));
        }
        if bytes == 0 || bytes < pages.saturating_mul(MIN_PAGE_BYTES) {
            return None;
        }
        usize::try_from(weighted / bytes).ok()
    }
}

/// The fields at the indices `roots`, in that order.
fn selected<'a>(fields: &'a Fields, roots: &'a [usize]) -> impl Iterator<Item = &'a Field> + 'a {
    // `roots` was validated against the fields of the file by `build`,
    // and a hinted schema has a field for each of those.
    roots
        .iter()
        .filter_map(move |&root| fields.get(root).map(|field| field.as_ref()))
}

/// `meta` with a schema that asks arrow-rs to hand over some of the
/// selected string columns as keys into each chunk's dictionary, in place
/// of a copy of the bytes of every cell. `None` if no column is picked.
///
/// The converter of such a column makes one String per dictionary value
/// where it would make one per cell, and arrow-rs copies four bytes per
/// cell where it would copy the value.
///
/// A column is picked only if every chunk the scan reads says of itself
/// that it has a dictionary page and no data page with another encoding.
/// arrow-rs answers the request for any chunk, but for a page of plain
/// values it builds a dictionary of the batch by hashing every value,
/// which costs more than the copies it saves: measured on a column of
/// two million distinct names with pages of both kinds, 37 ms against
/// 22 ms.
///
/// Only top-level string columns are asked for, and of those only the
/// ones whose strings arrow-rs checks as it decodes, dictionary or not.
/// The values of a JSON column are checked cell by cell in the converter
/// (`Converter::Utf8Checked`), and a column with one bad value in it has
/// to fail at the cell that holds it, not at the first batch of the chunk
/// whose dictionary lists it.
///
/// `rows` is how many rows the scan reads. Asking has a price, which a
/// scan of a few rows does not earn back: arrow-rs goes through the
/// whole schema again to take the request.
///
/// Calls no Ruby and reads nothing from the file.
fn hinted(
    meta: &ArrowReaderMetadata,
    roots: &[usize],
    leaves: &[Range<usize>],
    tasks: &[Task],
    rows: u64,
) -> Option<ArrowReaderMetadata> {
    if !DICTIONARY_HINT.load(Ordering::Relaxed) {
        return None;
    }
    let fields = meta.schema().fields();
    if rows / MIN_ROWS_PER_FIELD < fields.len() as u64 {
        return None;
    }
    let columns = meta.parquet_schema().columns();
    let groups = meta.metadata().row_groups();
    let mut picked = vec![false; fields.len()];
    for (&root, run) in roots.iter().zip(leaves) {
        // A plain column is one leaf; anything else is nested.
        let (true, Some(DataType::Utf8)) = (
            run.len() == 1,
            fields.get(root).map(|field| field.data_type()),
        ) else {
            continue;
        };
        let leaf = run.start;
        let annotated = columns.get(leaf).is_some_and(|column| {
            column.physical_type() == PhysicalType::BYTE_ARRAY && is_checked_string(column)
        });
        let chunks = || {
            tasks.iter().map(move |task| {
                groups
                    .get(task.rg)
                    .and_then(|group| group.columns().get(leaf))
            })
        };
        let worth = annotated
            && chunks().all(|chunk| chunk.is_some_and(dictionary_only))
            && repeats(chunks().flatten());
        if let (true, Some(slot)) = (worth, picked.get_mut(root)) {
            *slot = true;
        }
    }
    if !picked.contains(&true) {
        return None;
    }
    // arrow-rs wants a field for every top-level column, selected or not,
    // each with the name, the nullability and the metadata it derives
    // itself; so every field is the file's own but for its type.
    let asked: Vec<FieldRef> = fields
        .iter()
        .zip(&picked)
        .map(|(field, &picked)| match picked {
            true => Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Utf8),
            ))),
            false => Arc::clone(field),
        })
        .collect();
    let schema = Schema::new_with_metadata(asked, meta.schema().metadata().clone());
    // As the file was opened: its embedded Arrow schema is ignored.
    let options = ArrowReaderOptions::new()
        .with_skip_arrow_metadata(true)
        .with_schema(Arc::new(schema));
    // A schema that arrow-rs will not take leaves the scan as it would
    // be without the hint: slower, and otherwise the same.
    ArrowReaderMetadata::try_new(Arc::clone(meta.metadata()), options).ok()
}

/// The fewest rows a scan reads, for every top-level column of the file,
/// if it is to ask for dictionaries. Measured on a file of 200 columns:
/// asking added 12 microseconds to a scan of one column, 60 nanoseconds
/// per column of the file, and a cell that repeats a value saves about
/// 30 nanoseconds.
const MIN_ROWS_PER_FIELD: u64 = 64;

/// Whether a column chunk says that all its values are keys into its
/// dictionary. A chunk without the statistics that say so is taken not to
/// be: the encodings it lists do not tell a chunk that fell back to plain
/// pages half-way from one that did not.
fn dictionary_only(chunk: &ColumnChunkMetaData) -> bool {
    chunk.dictionary_page_offset().is_some()
        && chunk.page_encoding_stats_mask().is_some_and(|pages| {
            pages.is_only(Encoding::RLE_DICTIONARY) || pages.is_only(Encoding::PLAIN_DICTIONARY)
        })
}

/// Whether the values of these column chunks, which are all keys into
/// dictionaries, repeat often enough for reading them as keys to pay.
///
/// A cell whose value was seen before costs a look at a slot. One whose
/// value is new costs more than a cell of a plain read. The thread that
/// builds the Strings then also fetches the bytes of each from the
/// dictionary, which the decode thread would otherwise have laid out in
/// a row for it. And the String stays alive for as long as its
/// dictionary is read from, which is long enough for the GC to take it
/// for an object that will stay. Once the next row group brings another
/// dictionary, it then takes a full collection to be rid of thousands of
/// them, and a row scan, which allocates all the time, gets one per row
/// group: about a millisecond each on the heap of a process that has
/// just started.
///
/// So the values have to occur `OCCURRENCES` times each on average, and
/// either a dictionary holds no more than `FEW_VALUES` of them, or a
/// chunk has `MANY_REPEATS` cells to make up for that collection.
///
/// Measured on files of two million rows of one string column, each row
/// group with a dictionary of its own, on four threads, with the column
/// read as keys whatever its values: how long rows of it as one-element
/// Arrays took, as a multiple of the plain read. Row groups of 60,000
/// rows of 100-byte strings: 1.23 with 28,000 values in each, 1.07 with
/// 15,000, 0.87 with 10,000 and 0.89 with 5,000. Of 125,000 rows of
/// eight-byte strings: 0.85 with 60,000 values. Of 1,000 rows: 0.90 with
/// 499 values. Batches of the column gain more than rows wherever rows
/// gain, and still gain where rows begin to lose; but where no value
/// repeats at all, they took 1.24 times as long.
///
/// The footer does not say how many values a dictionary holds, so this
/// goes by sizes, taken over all the chunks together: one short row
/// group at the end of a file is not to decide for the others.
fn repeats<'a>(chunks: impl Iterator<Item = &'a ColumnChunkMetaData>) -> bool {
    // Over the chunks: their bytes before compression, what their values
    // would take written out one after the other, the compressed bytes
    // of their data pages, the cells that are not null, and the chunks.
    let (mut encoded, mut plain, mut pages) = (0u128, 0u128, 0u128);
    let (mut present, mut count) = (0u128, 0u128);
    let mut sized = true;
    for chunk in chunks {
        let cells = u128::try_from(chunk.num_values()).unwrap_or(0);
        let nulls = chunk
            .statistics()
            .and_then(|statistics| statistics.null_count_opt())
            .map_or(0, u128::from);
        let valid = cells.saturating_sub(nulls);
        present += valid;
        count += 1;
        encoded += u128::try_from(chunk.uncompressed_size()).unwrap_or(0);
        match chunk.unencoded_byte_array_data_bytes() {
            // A plain value is its bytes after four bytes of length.
            Some(bytes) => plain += u128::try_from(bytes).unwrap_or(0) + 4 * valid,
            None => sized = false,
        }
        // The dictionary page comes first, and the data pages after it
        // are the rest of the chunk.
        let dictionary = chunk
            .dictionary_page_offset()
            .map_or(0, |at| chunk.data_page_offset().saturating_sub(at));
        let all = u128::try_from(chunk.compressed_size()).unwrap_or(0);
        pages += all.saturating_sub(u128::try_from(dictionary).unwrap_or(0));
    }
    if present == 0 {
        return false;
    }
    // Per chunk: the cells with a value, and an estimate of the values
    // its dictionary holds that errs on the side of more.
    let cells = present as f64 / count as f64;
    let values = if sized {
        // A writer that records the plain size of the values all but
        // says it. A dictionary page is plain values, each of them once,
        // so the cells are to the values of the dictionaries as their
        // plain size is to the size of the dictionary pages. Those are
        // no larger than the chunks less their data pages, which in turn
        // are no smaller than they are compressed.
        cells * encoded.saturating_sub(pages) as f64 / plain as f64
    } else {
        // Otherwise the data pages have to tell. They hold one key per
        // cell, each as wide as the largest key of its dictionary unless
        // the keys come in runs, so a dictionary has about two to the
        // power of the bits per cell values, or fewer. Compression does
        // little for keys that do not repeat, and `KEY_SLACK` allows for
        // what it does: keys of 125,000 different values in the order of
        // their first use, 17 bits each, were still 15.6 bits each under
        // zstd at level 19.
        (8.0 * pages as f64 / present as f64).exp2() * KEY_SLACK
    };
    // A NaN, from sizes that make no sense, compares false and so reads
    // as "does not repeat".
    values * OCCURRENCES <= cells && (values <= FEW_VALUES || cells - values >= MANY_REPEATS)
}

/// How often each value of a dictionary has to occur, on average, for
/// its column to be read as keys.
const OCCURRENCES: f64 = 2.0;

/// The most values of a dictionary that the GC is rid of without a full
/// collection: 997 values per 4,000 rows cost none, 1,999 per 60,000
/// rows one for every fourth row group, and 4,999 one for every row
/// group or two.
const FEW_VALUES: f64 = 1024.0;

/// How many cells of a chunk have to repeat a value seen before, for
/// their saving to outweigh a full collection. The 60,000-row chunks
/// above broke even at 45,000 to 50,000 such cells. With 65,000 of them
/// in 125,000 rows, rows as Hashes of two columns still took from 0.99
/// to 1.08 times as long as plain, and with 76,000 of them 0.95 times.
const MANY_REPEATS: f64 = 75_000.0;

/// How much larger a dictionary is taken to be than the width of its
/// compressed keys says.
const KEY_SLACK: f64 = 4.0;

/// How long the pieces of a task of `limit` rows are to be: at least
/// `shortest`, no more than `MAX_TASK_PIECES` of them, and twice as long
/// as the longest page, see `ScanPlan::longest_page`.
///
/// A piece decompresses one page per column that it only reads the end
/// of. With pieces twice as long as a page that is at most half as much
/// again as the piece decompresses for itself; with a row group in one
/// page, it would be the whole row group once per piece.
fn piece_rows(limit: usize, shortest: usize, longest_page: usize) -> Option<usize> {
    // In multiples of the shortest piece, which are whole batches. A
    // writer that fills its pages to a size in bytes gives a column of
    // eight-byte values pages of 131,072 rows, and pieces that start
    // where such pages do decompress nothing twice.
    shortest
        .max(limit.div_ceil(MAX_TASK_PIECES))
        .max(longest_page.checked_mul(2)?)
        .checked_next_multiple_of(shortest)
}

/// Names to schema indices. A name that occurs more than once in the file
/// resolves to its first occurrence.
fn resolve_columns(
    meta: &ArrowReaderMetadata,
    names: Option<&[String]>,
) -> Result<Vec<usize>, PlanError> {
    let fields = meta.schema().fields();
    let parquet_roots = meta.parquet_schema().root_schema().get_fields().len();
    if fields.len() != parquet_roots {
        // The projection mask is indexed by Parquet root, the output by
        // Arrow field; the two only agree if arrow-rs mapped every root.
        return Err(ScanError::Unsupported(format!(
            "the file has {parquet_roots} top-level columns but arrow-rs maps {} of them",
            fields.len()
        ))
        .into());
    }
    let Some(names) = names else {
        return Ok((0..fields.len()).collect());
    };
    if names.is_empty() {
        return Err(PlanError::Argument("columns must not be empty".to_owned()));
    }
    let mut roots = Vec::with_capacity(names.len());
    let mut seen = HashSet::with_capacity(names.len());
    for name in names {
        let Some(root) = fields.iter().position(|field| field.name() == name) else {
            return Err(PlanError::ColumnNotFound(not_found_message(meta, name)));
        };
        if !seen.insert(root) {
            return Err(PlanError::Argument(format!(
                "column {name:?} is selected more than once"
            )));
        }
        roots.push(root);
    }
    Ok(roots)
}

/// For each top-level column of the file, the Parquet leaves below it.
///
/// A Parquet schema lists its leaves depth-first, so the leaves of one
/// top-level column are a run of them, and the runs follow each other in
/// the order of the columns. Counting the leaves of every column is thus
/// enough to say where each run starts.
fn leaves_of_roots(meta: &ArrowReaderMetadata) -> Vec<Range<usize>> {
    let schema = meta.parquet_schema();
    let mut held = vec![0usize; schema.root_schema().get_fields().len()];
    for leaf in 0..schema.num_columns() {
        // `get_column_root_idx` panics past the last leaf, which this
        // loop stops short of.
        if let Some(count) = held.get_mut(schema.get_column_root_idx(leaf)) {
            *count += 1;
        }
    }
    let mut first = 0;
    held.iter()
        .map(|count| {
            let run = first..first + count;
            first = run.end;
            run
        })
        .collect()
}

/// Whether none of the Parquet leaves in `leaves` is repeated.
fn is_flat(meta: &ArrowReaderMetadata, leaves: &[Range<usize>]) -> bool {
    let columns = meta.parquet_schema().columns();
    // A run that names no leaves counts as repeated: the answer decides
    // whether a row group is cut, and whole is always right.
    leaves.iter().all(|run| {
        columns
            .get(run.clone())
            .is_some_and(|leaves| leaves.iter().all(|leaf| leaf.max_rep_level() == 0))
    })
}

fn not_found_message(meta: &ArrowReaderMetadata, name: &str) -> String {
    let fields = meta.schema().fields();
    let mut listed = fields
        .iter()
        .take(NAMES_IN_ERROR)
        .map(|field| format!("{:?}", field.name()))
        .collect::<Vec<_>>()
        .join(", ");
    if fields.len() > NAMES_IN_ERROR {
        listed.push_str(&format!(", ... ({} more)", fields.len() - NAMES_IN_ERROR));
    }
    format!("column {name:?} not found; available columns: {listed}")
}

fn reject_repeated_names(meta: &ArrowReaderMetadata, roots: &[usize]) -> Result<(), PlanError> {
    let fields = meta.schema().fields();
    let mut seen = HashSet::with_capacity(roots.len());
    for field in roots.iter().filter_map(|&root| fields.get(root)) {
        if !seen.insert(field.name().as_str()) {
            return Err(PlanError::Shape(format!(
                "column name {:?} occurs more than once in this file, so its columns cannot be \
                 keys of one Hash; read them with as: :array",
                field.name()
            )));
        }
    }
    Ok(())
}

/// For each output position, the column of a decoded batch that holds it:
/// the rank of its root among the selected roots.
fn batch_positions(roots: &[usize]) -> Vec<usize> {
    let mut in_file_order = roots.to_vec();
    in_file_order.sort_unstable();
    roots
        .iter()
        .map(|root| in_file_order.partition_point(|other| other < root))
        .collect()
}

fn resolve_row_groups(
    meta: &ArrowReaderMetadata,
    requested: Option<&[usize]>,
) -> Result<Vec<usize>, PlanError> {
    let count = meta.metadata().num_row_groups();
    let Some(requested) = requested else {
        return Ok((0..count).collect());
    };
    let mut seen = HashSet::with_capacity(requested.len());
    for &index in requested {
        if index >= count {
            return Err(PlanError::Index(format!(
                "row group {index} is out of range for a file with {count} row groups"
            )));
        }
        if !seen.insert(index) {
            return Err(PlanError::Argument(format!(
                "row group {index} is selected more than once"
            )));
        }
    }
    Ok(requested.to_vec())
}

/// One task per selected row group, in the given order, with the global
/// offset and limit cut into per-group ranges from the metadata row counts.
/// Groups left with no rows are dropped.
fn split_rows(
    meta: &ArrowReaderMetadata,
    groups: &[usize],
    offset: usize,
    limit: Option<usize>,
) -> Result<Vec<Task>, PlanError> {
    let mut to_skip = offset;
    let mut to_take = limit.unwrap_or(usize::MAX);
    let mut tasks = Vec::with_capacity(groups.len());
    for &rg in groups {
        if to_take == 0 {
            break;
        }
        let rows = group_rows(meta, rg)?;
        let skipped = to_skip.min(rows);
        to_skip -= skipped;
        let taken = (rows - skipped).min(to_take);
        to_take -= taken;
        if taken > 0 {
            tasks.push(Task {
                rg,
                offset: skipped,
                limit: taken,
                cut: Cut::Asked,
            });
        }
    }
    Ok(tasks)
}

/// The row count of a row group, which `Opened::load` already checked to
/// be non-negative.
pub(crate) fn group_rows(meta: &ArrowReaderMetadata, rg: usize) -> Result<usize, ScanError> {
    let rows = meta
        .metadata()
        .row_groups()
        .get(rg)
        .map(|group| group.num_rows())
        .ok_or_else(|| ScanError::Format(format!("the file has no row group {rg}")))?;
    usize::try_from(rows).map_err(|_| {
        ScanError::Unsupported(format!(
            "row group {rg} has {rows} rows, more than this platform can address"
        ))
    })
}

/// The compressed size of the projected column chunks of every task,
/// scaled by the fraction of the row group the task decodes: its own
/// rows, and for a task that cannot skip the rows before them, those too
/// (`ScanPlan::decoded`). A scan of ten rows at the end of a long row
/// group of lists decodes all of it, and is not to do that on the calling
/// thread because it yields little.
///
/// The leaves `twice`, in ascending order, count double: they are decoded
/// a second time; see `int96`. `flat` is whether no projected column is
/// repeated.
fn estimate_bytes(
    meta: &ArrowReaderMetadata,
    mask: &ProjectionMask,
    twice: &[usize],
    flat: bool,
    tasks: &[Task],
) -> u64 {
    let leaves = meta.parquet_schema().num_columns();
    let groups = meta.metadata().row_groups();
    let mut total: u128 = 0;
    for task in tasks {
        let Some(group) = groups.get(task.rg) else {
            continue;
        };
        let rows = u128::try_from(group.num_rows()).unwrap_or(0);
        if rows == 0 {
            continue;
        }
        // `take`: a corrupt row group may list more chunks than the schema
        // has leaves, and the mask is indexed by leaf.
        let bytes: u128 = group
            .columns()
            .iter()
            .enumerate()
            .take(leaves)
            .filter(|(leaf, _)| mask.leaf_included(*leaf))
            .map(|(leaf, chunk)| {
                let times = if twice.binary_search(&leaf).is_ok() {
                    2
                } else {
                    1
                };
                u128::try_from(chunk.compressed_size()).unwrap_or(0) * times
            })
            .sum();
        // As `ScanPlan::decoded` has it.
        let decoded = match !flat && task.offset > 0 {
            true => task.offset.saturating_add(task.limit),
            false => task.limit,
        };
        total = total.saturating_add(bytes.saturating_mul(decoded as u128) / rows);
    }
    u64::try_from(total).unwrap_or(u64::MAX)
}
