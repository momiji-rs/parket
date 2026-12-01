//! `Writer#<<` and `Writer#append_rows`: rows as Arrays or as Hashes, cut
//! into chunks that are converted column by column, and rolled back to
//! the row before the one that a value error names. The chunks, and what
//! follows each of them, are the same for whole columns; see `batch`.

use magnus::{
    error::ErrorType,
    prelude::*,
    rb_sys::{protect, AsRawValue},
    Error, Ruby,
};

use crate::{
    error::{self, check_stack, STACK_HEADROOM},
    ffi::{self, Slots, VALUE},
};

use super::{
    batch,
    cell::{self, Bad, Hashes, Source, Trace, What, NO_COLUMN},
    column::NoMemory,
    Call, Column, Core, Key,
};

/// The rows of an Array of rows, from row `start` on.
///
/// `KEYED` says what the rows are taken to be: Hashes, or else Arrays.
/// Each is read the same either way, and what it changes is which of
/// the two is read in the loop of a column and which by a call out of
/// it: the loops of rows that are Arrays ran a sixth slower with the
/// lookups of a Hash in them (34.1 ns per row against 29.4), and rows
/// that are Hashes a third slower by a call for every cell (94 against
/// 69). So there are two of every loop, and the first row of an append
/// says which its rows go through.
struct Rows<'a, const KEYED: bool> {
    rows: VALUE,
    start: usize,
    /// The names of the columns. A row that is an Array has a value for
    /// each, and one that is a Hash is asked for its values by them.
    keys: &'a [Key],
}

impl<const KEYED: bool> Rows<'_, KEYED> {
    /// Row `row` of the chunk, as it is now.
    ///
    /// SAFETY: GVL held.
    #[inline(always)]
    unsafe fn given(&self, row: usize) -> Option<VALUE> {
        // SAFETY: `rows` was seen to be an Array when the append began,
        // and an object does not become anything else.
        Slots::of(self.rows).get(self.start.wrapping_add(row))
    }
}

impl<const KEYED: bool> Source for Rows<'_, KEYED> {
    #[inline(always)]
    unsafe fn cell(
        &self,
        row: usize,
        column: usize,
        trace: *mut Trace,
    ) -> Result<VALUE, (What, VALUE)> {
        match self.given(row) {
            Some(given) => cell_of_row::<KEYED>(given, row, column, self.keys, trace),
            None => Err((What::Changed, self.rows)),
        }
    }

    #[inline(always)]
    unsafe fn misshapen(
        &self,
        rows: usize,
        refused: Option<usize>,
        trace: *mut Trace,
    ) -> Option<(usize, What, VALUE)> {
        misshapen(self.keys, rows, refused, trace, |row| self.given(row))
    }
}

/// One row, whichever row of the chunk is asked for: a chunk of it is
/// one row long. `KEYED` is as for `Rows`.
struct OneRow<'a, const KEYED: bool> {
    row: VALUE,
    keys: &'a [Key],
}

impl<const KEYED: bool> Source for OneRow<'_, KEYED> {
    #[inline(always)]
    unsafe fn cell(
        &self,
        row: usize,
        column: usize,
        trace: *mut Trace,
    ) -> Result<VALUE, (What, VALUE)> {
        cell_of_row::<KEYED>(self.row, row, column, self.keys, trace)
    }

    #[inline(always)]
    unsafe fn misshapen(
        &self,
        rows: usize,
        refused: Option<usize>,
        trace: *mut Trace,
    ) -> Option<(usize, What, VALUE)> {
        misshapen(self.keys, rows, refused, trace, |_| Some(self.row))
    }
}

/// The cell of column `column` in `row`, row `at` of its chunk: the
/// value in the place of the column if the row is an Array, which has to
/// have one value for each of `keys`, and the value under the name of
/// the column if it is a Hash.
///
/// `KEYED` is which of the two is read here, and which by a call; see
/// `Rows`.
///
/// SAFETY: as for `Source::cell`; `row` is an immediate or an object
/// that is alive.
#[inline(always)]
unsafe fn cell_of_row<const KEYED: bool>(
    row: VALUE,
    at: usize,
    column: usize,
    keys: &[Key],
    trace: *mut Trace,
) -> Result<VALUE, (What, VALUE)> {
    if KEYED {
        if ffi::is_hash(row) {
            cell_of_hash(row, at, column, keys, trace)
        } else {
            cell_elsewhere::<true>(row, at, column, keys, trace)
        }
    } else if ffi::is_array(row) {
        cell_of_array(row, column, keys)
    } else {
        cell_elsewhere::<false>(row, at, column, keys, trace)
    }
}

/// The cell of a row that is not what the rows were taken to be, which
/// is what `KEYED` says: by a call, so that the loop of a column holds
/// the code of the one kind of row and not of both.
///
/// SAFETY: as for `cell_of_row`.
#[inline(never)]
unsafe fn cell_elsewhere<const KEYED: bool>(
    row: VALUE,
    at: usize,
    column: usize,
    keys: &[Key],
    trace: *mut Trace,
) -> Result<VALUE, (What, VALUE)> {
    if ffi::is_array(row) {
        cell_of_array(row, column, keys)
    } else if ffi::is_hash(row) {
        cell_of_hash(row, at, column, keys, trace)
    } else {
        Err((What::NotARow, row))
    }
}

/// The cell of column `column` in `row`, an Array, which has to have one
/// value for each of `keys`.
///
/// SAFETY: GVL held; `row` is an Array that is alive.
#[inline(always)]
unsafe fn cell_of_array(row: VALUE, column: usize, keys: &[Key]) -> Result<VALUE, (What, VALUE)> {
    let slots = Slots::of(row);
    if slots.len() != keys.len() {
        return Err((What::Arity(slots.len()), row));
    }
    slots.get(column).ok_or((What::Changed, row))
}

/// The cell of column `column` in `row`, a Hash: what it holds under the
/// name of the column, and `nil` if it holds nothing under it, whatever
/// the Hash would make up for a key it has not got.
///
/// A name is a String or a Symbol, and a Hash is asked for one first:
/// the one the row before it had, for the rows of an append are mostly
/// keyed alike. Only a row that has not got that is asked for the
/// other, so a column that a row has no value for costs it two lookups.
/// Whether the second can be spared is not for the count of the row to
/// say, although a row whose keys were all found has none left: the
/// count is of what was found, in a Hash that a method of a value may
/// have changed since, and a row was then written with a `nil` for a
/// key it has.
///
/// That a row has a key that is no column cannot be seen here. Each
/// value that is found is counted, in the count of the row, and
/// `misshapen` holds the count against the size of the Hash once every
/// column was asked for. Going through the keys of every row instead
/// would cost as much again as all the lookups together.
///
/// SAFETY: as for `cell_of_row`; `row` is a Hash.
#[inline(always)]
unsafe fn cell_of_hash(
    row: VALUE,
    at: usize,
    column: usize,
    keys: &[Key],
    trace: *mut Trace,
) -> Result<VALUE, (What, VALUE)> {
    if trace.is_null() {
        // A Hash compares the key it is asked for with its own, which
        // may be Ruby code: not outside of a protect.
        return Err((What::Keyed, row));
    }
    let hashes = &raw mut (*trace).hashes;
    let Some(key) = keys.get(column).filter(|_| at < (*hashes).span) else {
        // Not reached: there is a key for every column, and a count for
        // every row of the chunk.
        return Err((What::Mismatch, row));
    };
    (*hashes).met = true;
    let symbols = (*hashes).symbols;
    let (first, second) = if symbols {
        (key.symbol.get(), key.string.get())
    } else {
        (key.string.get(), key.symbol.get())
    };
    let count = (*hashes).found.add(at);
    // `row` is read again for every cell, from the Array that holds it,
    // and what a lookup returns is used at once: nothing of the Hash is
    // held across a call, so whatever a call does to the Hash, the next
    // lookup finds it as it then is.
    let value = match Trace::lookup(trace, row, first) {
        Some(value) => value,
        None => match Trace::lookup(trace, row, second) {
            Some(value) => {
                (*hashes).symbols = !symbols;
                value
            }
            None => return Ok(ffi::NIL),
        },
    };
    count.write(count.read().wrapping_add(1));
    Ok(value)
}

/// `Source::misshapen` for rows that may be Hashes: `given` is the row
/// of the chunk at a place, as it is now.
///
/// A Hash is refused if it compares its keys by identity, for it would
/// find a column by its Symbol and by no String but the very one the
/// writer keeps, and if it has a key it was not asked for: more keys
/// than values were found in it. Which key that is is not looked for
/// here; `keys_error` does that, for the one row an error is about.
///
/// The row of a value that was refused was not asked for every column,
/// so its count says nothing: it is asked again, for all of them.
///
/// SAFETY: as for `Source::misshapen`.
#[inline(always)]
unsafe fn misshapen(
    keys: &[Key],
    rows: usize,
    refused: Option<usize>,
    trace: *mut Trace,
    given: impl Fn(usize) -> Option<VALUE>,
) -> Option<(usize, What, VALUE)> {
    if trace.is_null() || !(*trace).hashes.met {
        // No Hash was asked for anything, so none is among the rows
        // that were read, and those are the rows this is about.
        return None;
    }
    hashes_misshapen(keys, rows, refused, trace, given)
}

/// `misshapen` for a chunk that has a Hash among its rows.
///
/// SAFETY: as for `Source::misshapen`, with a `trace`.
#[inline(never)]
unsafe fn hashes_misshapen(
    keys: &[Key],
    rows: usize,
    refused: Option<usize>,
    trace: *mut Trace,
    given: impl Fn(usize) -> Option<VALUE>,
) -> Option<(usize, What, VALUE)> {
    let found = (*trace).hashes.found;
    for at in 0..rows.min((*trace).hashes.span) {
        let Some(row) = given(at).filter(|row| ffi::is_hash(*row)) else {
            continue;
        };
        if Trace::by_identity(trace, row) {
            return Some((at, What::Identity, row));
        }
        if ffi::hash_size(row) != found.add(at).read() as usize {
            return Some((at, What::Keys, row));
        }
    }
    let at = refused?;
    let row = given(at).filter(|row| ffi::is_hash(*row))?;
    if Trace::by_identity(trace, row) {
        return Some((at, What::Identity, row));
    }
    let mut held = 0usize;
    for key in keys {
        // A column that is there under both its names is one value and
        // two keys, and so found out as well.
        if Trace::lookup(trace, row, key.string.get()).is_some()
            || Trace::lookup(trace, row, key.symbol.get()).is_some()
        {
            held += 1;
        }
    }
    (held != ffi::hash_size(row)).then_some((at, What::Keys, row))
}

/// What a row that is a Hash is refused for when it compares its keys by
/// identity.
const BY_IDENTITY: &str = "a Hash that compares its keys by identity (compare_by_identity) cannot \
                           be looked up by the names of the columns";

/// The exception for a row that is a Hash and was refused as one: an
/// ArgumentError that is also a `Parket::RowError`, of no column. It
/// names a key that is no column and lists those there are, or names
/// the column that is there twice.
///
/// `first` is the row of the file that row 0 of the chunk is.
pub(super) fn keys_error(ruby: &Ruby, call: &mut Call<'_>, bad: &Bad, first: u64) -> Error {
    let row = first.saturating_add(bad.row as u64);
    let what = match bad.what {
        What::Identity => Ok(BY_IDENTITY.to_owned()),
        _ => keys_fault(ruby, call, bad.value),
    };
    let message = match what {
        Ok(what) => format!("row {row}: {what}"),
        // What going through the Hash raised.
        Err(error) => return error,
    };
    // The message is all this frame has by now, and it is handed over:
    // the exception is made by a call into Ruby.
    error::row_error(ruby, ruby.exception_arg_error(), message, row, ffi::NIL)
}

/// What is wrong with the keys of `hash`, a row that was found to have
/// more keys than columns it has values for.
///
/// It is looked through only now, after the conversion, and may have
/// been changed since by what a value of a later column called: a Hash
/// that nothing is wrong with any more says that instead.
fn keys_fault(ruby: &Ruby, call: &mut Call<'_>, hash: VALUE) -> Result<String, Error> {
    const CHANGED: &str = "the Hash it was read from was changed during the append";
    // SAFETY: the value of a `Bad`, alive on the stack of the caller.
    if !unsafe { ffi::is_hash(hash) } {
        return Ok(CHANGED.to_owned());
    }
    // Nothing is allocated here before the last call into Ruby has
    // returned: what it runs may return twice.
    if let Some(key) = batch::stray_key(call, hash)? {
        return Ok(batch::unknown_key(ruby, call, key));
    }
    let keys = call.keys();
    let mut twice = None;
    let seen = &raw mut twice;
    // Lookups, which compare keys: calls into Ruby, which may return
    // twice. Nothing is owned here yet, and the frame asks whether it is
    // still the one under way before it looks at the writer again.
    let before = call.core.returns;
    // SAFETY: `ruby` proves the GVL is held and the lookups run under
    // protect, in a closure that captures a slice, a pointer to this
    // frame and a VALUE.
    let looked = protect(|| unsafe {
        for (index, key) in keys.iter().enumerate() {
            if ffi::hash_lookup(hash, key.string.get()).is_some()
                && ffi::hash_lookup(hash, key.symbol.get()).is_some()
            {
                seen.write(Some(index));
                break;
            }
        }
        ffi::NIL
    });
    call.returned(ruby, before)?;
    looked?;
    Ok(match twice {
        Some(index) => format!(
            "column {:?} twice, as a String and as a Symbol",
            call.name(index)
        ),
        None => CHANGED.to_owned(),
    })
}

/// How the conversion of a chunk went.
#[derive(Clone, Copy)]
pub(super) struct Converted {
    /// The rows every column now holds more than before.
    pub(super) rows: usize,
    /// The value that was refused in the row after those, if one was.
    pub(super) bad: Option<Bad>,
    /// Whether the last of the rows filled a column of strings: they are
    /// to be handed off at once.
    pub(super) full: bool,
}

/// Converts the first `rows` rows of `source` into the builders of
/// `columns`, column by column, and leaves every builder with the same
/// rows: all that were asked for, or those before the first row that a
/// column could not take, or those up to the first row that filled a
/// column of strings.
///
/// Of the columns that refuse a value, the one that does so in the
/// earliest row is the one reported, and among several in that row the
/// leftmost: a column after one that stopped converts no further than it
/// did. A row that is refused as a whole is reported before any value
/// of it. That is also what converting the rows one at a time would
/// find.
///
/// `SIZED` says whether a column of the file is a time of day, a UUID or
/// a fixed_binary column, whose values `cell::sized` reads and not
/// `cell::fill`: the writer knows when it is opened. So there are two of
/// this function for every source, as there are two of every loop for
/// rows that are Arrays and rows that are Hashes, and what the two of
/// them call (`cell::fill`, `batch::fill`) has the parameter as well, so
/// that each copy of those has one caller and is made part of it.
///
/// The reason is how the loops of this function come out. The compiler
/// makes `cell::fill` part of it, readers and all, and the loops of one
/// kind of column are then compiled by what the whole function holds.
/// With the three new kinds added in any other way that was tried, the
/// loops of the columns that were there before came out slower for one
/// kind of file or another. Measured on x86_64-linux, in instructions and
/// cycles of the conversion alone (`_write_tuning(encode: false)`), for
/// `append_rows` of two million rows of five columns (two integers, a
/// float, two strings) and of half a million payments (with a decimal
/// and a timestamp), against the writer without the three kinds:
///
/// - their loops as arms of `cell::fill`: the five columns 7 to 9%
///   longer by the clock;
/// - an arm of `cell::fill` that calls `cell::sized`: 10% more
///   instructions and 6 to 8% more cycles for the five columns, with the
///   same branches: values moved to the stack and back in loops that
///   had kept them in registers;
/// - the choice here, in one function for every file: 3% more
///   instructions for the five columns, and the readers of a decimal and
///   of a timestamp called for each cell where they had been part of
///   their loops: the payments 6% longer by the clock, 10% by `<<`;
/// - the same with the call marked `#[cold]`: the readers part of
///   their loops again (2% more instructions for the payments, 4% by
///   `<<`), and the five columns 12% more instructions, 10% more cycles;
/// - two functions as here, with variants of their own for the three
///   kinds in `cell::Reader` and `cell::What`: 2% more instructions for
///   the five columns, 4% for `<<` of the payments; and with the arm of
///   `Reader::Unread` put back as well, 10% for the five columns.
///
/// As it is, a file without such a column is converted by functions of
/// the size they had, to the byte, which make the same calls and run the
/// same instructions (1,010 million for the five columns, 1,568 million
/// for the payments, both to four digits); `<<` runs three to seven more
/// for a row, the test of which of the two it is. A file with such a
/// column goes through the other function; what that costs the loops of
/// its other columns was not measured apart.
///
/// Whoever changes this function, `cell::fill`, or the two enums they
/// handle measures again: `perf stat -e instructions:u,cycles:u` of an
/// append tells in a minute, and the clock, by turns with the build
/// before, in ten.
///
/// SAFETY: as for `cell::fill`, for every column, `trace` included.
unsafe fn convert_columns<S: Source, const SIZED: bool>(
    columns: &mut [Column],
    source: &S,
    rows: usize,
    held: usize,
    column_bytes: usize,
    trace: *mut Trace,
) -> Converted {
    let mut limit = rows;
    let mut bad: Option<Bad> = None;
    // The row count at which a column last said it was full.
    let mut filled = None;
    for (index, column) in columns.iter_mut().enumerate() {
        let outcome = match source.packed(index) {
            // A column that was given packed is copied, not read.
            Some(packed) => {
                batch::fill::<SIZED>(column.packed, &mut column.builder, &packed, index, limit)
            }
            None if SIZED && column.reader.is_sized() => cell::sized(
                column.spec.kind,
                &mut column.builder,
                source,
                index,
                limit,
                column_bytes,
                trace,
            ),
            None => cell::fill::<S, SIZED>(
                column.reader,
                &mut column.builder,
                source,
                index,
                limit,
                column_bytes,
                trace,
            ),
        };
        match outcome {
            Ok(done) => {
                if done.rows < limit {
                    // The row that was refused is not among these.
                    limit = done.rows;
                    bad = None;
                }
                if done.full {
                    filled = Some(limit);
                }
            }
            Err(refused) => {
                limit = refused.row;
                bad = Some(refused);
            }
        }
    }
    // What is wrong with a row comes before what is wrong with a value
    // of it, and so the row of a value that was refused is looked at
    // as well as those before it.
    let refused = bad.filter(|bad| bad.column != NO_COLUMN).map(|bad| bad.row);
    if let Some((row, what, value)) = source.misshapen(limit, refused, trace) {
        limit = row;
        bad = Some(Bad {
            row,
            column: NO_COLUMN,
            what,
            value,
        });
    }
    if limit < rows {
        // The columns before the one that stopped hold more.
        for column in columns.iter_mut() {
            column.builder.truncate(held.saturating_add(limit));
        }
    }
    Converted {
        rows: limit,
        bad,
        full: filled == Some(limit),
    }
}

impl Core {
    /// How many columns the file has.
    pub(super) fn width(&self) -> usize {
        self.columns.len()
    }

    /// How many rows the next chunk has, of `wanted` that are left: up to
    /// the next row on the grid, counted from the last hand-off, and no
    /// further than the next hand-off or the end of the row group. What
    /// is written is then the same whether rows arrive one by one, in
    /// thousands or all at once.
    pub(super) fn room(&self, wanted: usize) -> usize {
        let limits = &self.limits;
        let grid = limits.grid_rows - self.pending % limits.grid_rows;
        wanted
            .min(grid)
            .min(limits.handoff_rows.saturating_sub(self.pending))
            .min(limits.row_group_rows.saturating_sub(self.group_rows))
            .max(1)
    }

    /// Makes room in every builder for `rows` more rows, unless there is
    /// room already: a row that follows another finds it made.
    pub(super) fn reserve(&mut self, rows: usize) -> Result<(), NoMemory> {
        // And a count for every row of the chunk, for the rows that are
        // Hashes: there before the conversion, which may not allocate.
        if self.found.len() < rows {
            let more = rows - self.found.len();
            self.found
                .try_reserve(more)
                .map_err(|_| NoMemory(more.saturating_mul(size_of::<u32>())))?;
            self.found.resize(rows, 0);
        }
        if self.spare >= rows {
            return Ok(());
        }
        self.columns
            .iter_mut()
            .try_for_each(|column| column.builder.reserve(rows))?;
        self.spare = rows;
        Ok(())
    }

    /// Converts the first `rows` rows of `source`, for which `reserve`
    /// has made room.
    ///
    /// A file with a column whose values are read by calling Ruby is
    /// converted inside a protect, a chunk at a time, and so are the rows
    /// of any file from the first row of an append on that is a Hash: a
    /// Hash is asked for its values, and what it compares its keys by
    /// may be Ruby code. A conversion outside of a protect that meets a
    /// Hash has called nothing yet; it is made again inside one, from
    /// its first row. What is called may then leave the conversion in
    /// three ways, and each is dealt with here:
    ///
    /// - An exception or a jump of its own (`Halted::Raised`): the
    ///   builders hold what they held before the chunk, and it goes on
    ///   to the caller as it is.
    /// - The raise of the call that reads a Time, for a Time that is out
    ///   of the range of that call. It says nothing of the value, but
    ///   the cell it was made for was noted in the `Trace`, so it comes
    ///   out as a value that was refused, like any other: with its row
    ///   and its column, and with the rows before it converted. Those
    ///   are converted again for that, since the raise has left them
    ///   half done, and what that finds counts: a value refused in an
    ///   earlier row, a column that fills before the row. A row that is a
    ///   Hash is asked for its values again then, which changes nothing:
    ///   asking is all that was done to it.
    /// - Through a continuation, into a conversion that is over
    ///   (`Halted::Stale`); see `Calling::after`. Nothing is touched: the
    ///   builders are another conversion's by now, or nobody's.
    fn convert<S: Source>(
        &mut self,
        ruby: &Ruby,
        source: &S,
        rows: usize,
    ) -> Result<Converted, Halted> {
        let held = self.pending;
        let column_bytes = self.limits.column_bytes;
        let sized = self.sized;
        if !self.limits.protect && !self.keyed {
            // SAFETY: the caller holds the GVL and has reserved the room.
            // None of the readers of this file's columns calls Ruby, so
            // none looks at the trace, and a row that would have to be
            // asked for its values is not asked without one.
            let converted = unsafe {
                let columns = &mut self.columns;
                let none = std::ptr::null_mut();
                if sized {
                    convert_columns::<S, true>(columns, source, rows, held, column_bytes, none)
                } else {
                    convert_columns::<S, false>(columns, source, rows, held, column_bytes, none)
                }
            };
            if !matches!(
                converted.bad,
                Some(Bad {
                    what: What::Keyed,
                    ..
                })
            ) {
                return Ok(converted);
            }
            // A Hash, and no row before it that anything is wrong with.
            // The rows before it were read and nothing else, so they are
            // read again, with the Hash and what follows it.
            for column in &mut self.columns {
                column.builder.truncate(held);
            }
            self.keyed = true;
        }
        self.conversions = self.conversions.wrapping_add(1);
        let mine = self.conversions;
        let mut trace = Trace::new(
            &raw mut self.returns,
            Hashes {
                // `reserve` has made a count for every row of the chunk.
                found: self.found.as_mut_ptr(),
                span: self.found.len(),
                symbols: self.symbols,
                met: false,
            },
        );
        let mut rows = rows;
        // The value that a Time's own raise was about, in the row after
        // those that are being converted again.
        let mut ranged: Option<Bad> = None;
        loop {
            let mut converted = Converted {
                rows: 0,
                bad: None,
                full: false,
            };
            let outcome = &raw mut converted;
            let columns = &raw mut self.columns;
            // SAFETY: the counts are the writer's, and as many as it says.
            unsafe { trace.clear(rows) };
            let traced = &raw mut trace;
            // SAFETY: as above, and the trace is this conversion's. The
            // closure captures three pointers, a reference and numbers,
            // and what it calls owns nothing and does not panic: a jump
            // out of it skips no destructor.
            let jumped = protect(|| unsafe {
                let columns = (*columns).as_mut_slice();
                outcome.write(if sized {
                    convert_columns::<S, true>(columns, source, rows, held, column_bytes, traced)
                } else {
                    convert_columns::<S, false>(columns, source, rows, held, column_bytes, traced)
                });
                ffi::NIL
            });
            // Asked before anything else: a frame that a continuation
            // brought back finds the count of another conversion here,
            // which is in the writer and did not come back with it.
            if self.conversions != mine {
                return Err(Halted::Stale);
            }
            self.symbols = trace.hashes.symbols;
            let error = match jumped {
                // The rows before a Time that was refused, if this was
                // for them: all converted, so the Time is what is wrong
                // with the chunk, unless the last of them filled a
                // column. The chunk then ends there, as it would have
                // without the Time, which the next chunk meets again.
                Ok(_) => {
                    return Ok(match ranged {
                        Some(bad)
                            if converted.rows == rows
                                && converted.bad.is_none()
                                && !converted.full =>
                        {
                            Converted {
                                bad: Some(bad),
                                ..converted
                            }
                        }
                        _ => converted,
                    });
                }
                Err(error) => error,
            };
            for column in &mut self.columns {
                column.builder.truncate(held);
            }
            match trace.refused() {
                Some(bad) if out_of_time_range(ruby, &error) => {
                    // What is wrong with the row of the Time comes
                    // before the Time, as before any other value: a Hash
                    // with a key that is no column.
                    let mut misshapen = None;
                    let shape = &raw mut misshapen;
                    // SAFETY: as above; the closure captures a pointer
                    // to this frame, the trace, a reference and a number.
                    let looked = protect(|| unsafe {
                        shape.write(source.misshapen(0, Some(bad.row), traced));
                        ffi::NIL
                    });
                    if self.conversions != mine {
                        return Err(Halted::Stale);
                    }
                    if let Err(error) = looked {
                        return Err(Halted::Raised(error));
                    }
                    let bad = match misshapen {
                        Some((row, what, value)) => Bad {
                            row,
                            column: NO_COLUMN,
                            what,
                            value,
                        },
                        None => bad,
                    };
                    if bad.row == 0 {
                        return Ok(Converted {
                            rows: 0,
                            bad: Some(bad),
                            full: false,
                        });
                    }
                    // Fewer rows every time round, so this ends.
                    rows = bad.row.min(rows.saturating_sub(1));
                    ranged = Some(bad);
                }
                _ => return Err(Halted::Raised(error)),
            }
        }
    }

    /// Counts `rows` rows that the builders now hold as rows of the file.
    pub(super) fn accept(&mut self, rows: usize) {
        self.spare = self.spare.saturating_sub(rows);
        self.pending += rows;
        self.group_rows += rows;
        self.rows += rows as u64;
    }

    /// Takes the last `rows` rows back.
    fn retract(&mut self, rows: usize) {
        self.pending = self.pending.saturating_sub(rows);
        self.group_rows = self.group_rows.saturating_sub(rows);
        self.rows = self.rows.saturating_sub(rows as u64);
        let held = self.pending;
        for column in &mut self.columns {
            column.builder.truncate(held);
        }
    }

    /// Whether the rows the builders hold are to be handed off now: there
    /// are as many as a hand-off has, the row group is complete, a column
    /// of strings is `full`, or, looked at on the grid only, their raw
    /// bytes are those of a hand-off.
    pub(super) fn due(&self, full: bool) -> bool {
        let limits = &self.limits;
        full || self.pending >= limits.handoff_rows
            || self.group_rows >= limits.row_group_rows
            || (self.pending.is_multiple_of(limits.grid_rows)
                && self.pending_bytes() >= limits.handoff_bytes)
    }
}

/// How a conversion ended that did not get to say how it went.
pub(super) enum Halted {
    /// With an exception or a jump of something it called.
    Raised(Error),
    /// In a frame that a continuation brought back after the conversion
    /// was over.
    Stale,
}

/// Whether `error` is what Ruby raises for a Time that its own reading
/// of a Time has no number for: an ArgumentError, and no subclass of
/// one. That is what the calls that were under way raise by themselves;
/// anything else that came out of them was raised by Ruby code they ran,
/// and is not about the range of anything.
fn out_of_time_range(ruby: &Ruby, error: &Error) -> bool {
    match error.error_type() {
        ErrorType::Exception(exception) => {
            exception.class().as_raw() == ruby.exception_arg_error().as_raw()
        }
        _ => false,
    }
}

impl Call<'_> {
    /// Converts the first `rows` rows of `source`; see `Core::convert`.
    fn convert<S: Source>(
        &mut self,
        ruby: &Ruby,
        source: &S,
        rows: usize,
    ) -> Result<Converted, Error> {
        match self.core().convert(ruby, source, rows) {
            Ok(converted) => Ok(converted),
            Err(Halted::Raised(error)) => Err(error),
            Err(Halted::Stale) => Err(self.stale(ruby)),
        }
    }
}

pub(super) fn no_memory(ruby: &Ruby, missing: NoMemory) -> Error {
    Error::new(
        ruby.exception_no_mem_error(),
        format!(
            "failed to allocate {} bytes for the rows to write",
            missing.0
        ),
    )
}

/// The most cells of rows that are Hashes that are converted in one
/// piece, and the fewest rows of them.
///
/// A column is read from all the rows of a piece before the next column
/// is, and a Hash of two hundred keys is some six kilobytes that every
/// column goes back into: the thousand rows of a chunk are then more
/// than the processor keeps near, and fewer rows at a time are read
/// faster. Two hundred columns took 16.2 ns per cell in pieces of 1,024
/// rows and 10.8 in pieces of 256, with Symbols for keys, and 22.3 and
/// 17.8 with Strings; pieces of 16 and of 64 rows did as well as those
/// of 256, and single rows worse than all (20.6 and 27.6). Rows of up
/// to 32 columns are converted a whole chunk at a time, as before.
const HASH_PIECE_CELLS: usize = 1 << 15;
const HASH_PIECE_ROWS: usize = 16;

/// How many rows that are Hashes of `width` columns are converted in
/// one piece, at most.
fn hash_piece(width: usize) -> usize {
    (HASH_PIECE_CELLS / width.max(1)).max(HASH_PIECE_ROWS)
}

/// Appends `total` rows, of which `source(start)` are those from row
/// `start` on: converts them a chunk at a time, and hands off whenever
/// that is due. If a value is refused, the rows before its row are
/// appended, and the error names the row.
///
/// A chunk is converted in pieces of at most `piece` rows. Where a
/// piece ends changes nothing but what is read together: a hand-off is
/// due by the rows that were appended, and its bytes are looked at at
/// the end of a chunk and nowhere else.
pub(super) fn append<S: Source>(
    ruby: &Ruby,
    call: &mut Call<'_>,
    total: usize,
    piece: usize,
    source: impl Fn(usize) -> S,
) -> Result<(), Error> {
    call.settle(ruby)?;
    // Until a row of this append is a Hash, its rows are read as rows of
    // an earlier one were: outside of a protect, if the columns allow.
    call.core().keyed = false;
    let mut done = 0;
    while done < total {
        let core = call.core();
        // Room is made for the whole of the chunk, once, and not anew
        // for every piece of it.
        let chunk = core.room(total - done);
        core.reserve(chunk)
            .map_err(|missing| no_memory(ruby, missing))?;
        let rows = chunk.min(piece.max(1));
        let first = core.rows;
        let converted = call.convert(ruby, &source(done), rows)?;
        let core = call.core();
        core.accept(converted.rows);
        let due = core.due(converted.full);
        call.publish();
        done += converted.rows;
        if let Some(bad) = converted.bad {
            // The rows before the refused one are appended, and where
            // they made a hand-off due it is owed: the next call makes
            // it first, as after an interrupt. Left unmarked, they went
            // with the rows of the next append, one hand-off of nine
            // rows where an undisturbed write makes one of eight, and a
            // row group of long values ended a row later: the same rows
            // in another file. Not made here, because the refusal is
            // what this call has to raise, and a hand-off can wait and
            // can raise something of its own.
            if due {
                call.core().owed = true;
            }
            return Err(call.refused(ruby, &bad, first));
        }
        if due {
            call.hand_off(ruby)?;
        }
    }
    Ok(())
}

/// `writer << row`.
pub(super) fn push(ruby: &Ruby, call: &mut Call<'_>, row: VALUE) -> Result<(), Error> {
    call.settle(ruby)?;
    let core = call.core();
    // Room for all the rows up to the next row at which something may be
    // due, so that it is made once for them and not once for each.
    core.reserve(core.room(usize::MAX))
        .map_err(|missing| no_memory(ruby, missing))?;
    let first = core.rows;
    // SAFETY: an argument of the method that is running.
    let keyed = unsafe { ffi::is_hash(row) };
    core.keyed = keyed;
    let keys = call.keys();
    let converted = if keyed {
        call.convert(ruby, &OneRow::<true> { row, keys }, 1)?
    } else {
        call.convert(ruby, &OneRow::<false> { row, keys }, 1)?
    };
    if let Some(bad) = converted.bad {
        return Err(call.refused(ruby, &bad, first));
    }
    let core = call.core();
    core.accept(1);
    if !core.due(converted.full) {
        call.publish();
        return Ok(());
    }
    // arrow-rs is about to run, and wants stack. The check costs as much
    // as a row, so it is made for the rows that hand off, and a row that
    // has no stack for that is not appended at all.
    if let Err(error) = check_stack(ruby, STACK_HEADROOM) {
        core.retract(1);
        return Err(error);
    }
    call.publish();
    call.hand_off(ruby)
}

/// `writer.append_rows(rows)`.
pub(super) fn append_rows(ruby: &Ruby, call: &mut Call<'_>, rows: VALUE) -> Result<(), Error> {
    // SAFETY: an argument of the method that is running.
    if !unsafe { ffi::is_array(rows) } {
        let got = ffi::describe(ruby, rows).class;
        return Err(Error::new(
            ruby.exception_type_error(),
            format!("append_rows takes an Array of rows, got {got}"),
        ));
    }
    // SAFETY: `rows` is an Array, and the GVL is held.
    let slots = unsafe { Slots::of(rows) };
    let total = slots.len();
    let keys = call.keys();
    // The rows of an append are mostly of one kind, and the first says
    // which; see `Rows`.
    // SAFETY: a slot of `rows`, read before any call into Ruby.
    if unsafe { slots.get(0).is_some_and(|first| ffi::is_hash(first)) } {
        let piece = hash_piece(keys.len());
        let from = |start| Rows::<true> { rows, start, keys };
        append(ruby, call, total, piece, from)
    } else {
        let from = |start| Rows::<false> { rows, start, keys };
        append(ruby, call, total, usize::MAX, from)
    }
}
