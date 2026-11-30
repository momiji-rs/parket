//! `Writer#<<` and `Writer#append_rows`: rows as Arrays, cut into chunks
//! that are converted column by column, and rolled back to the row before
//! the one that a value error names. The chunks, and what follows each of
//! them, are the same for whole columns; see `batch`.

use magnus::{
    error::ErrorType,
    prelude::*,
    rb_sys::{protect, AsRawValue},
    Error, Ruby,
};

use crate::{
    error::{check_stack, STACK_HEADROOM},
    ffi::{self, Slots, VALUE},
};

use super::{
    batch,
    cell::{self, cell_of_row, Bad, Source, Trace, What},
    column::NoMemory,
    Call, Column, Core,
};

/// The rows of an Array of rows, from row `start` on.
struct Rows {
    rows: VALUE,
    start: usize,
    /// How many values a row has to have: one per column.
    width: usize,
}

impl Source for Rows {
    #[inline(always)]
    unsafe fn cell(&self, row: usize, column: usize) -> Result<VALUE, (What, VALUE)> {
        // SAFETY: `rows` was seen to be an Array when the append began,
        // and an object does not become anything else.
        match Slots::of(self.rows).get(self.start.wrapping_add(row)) {
            Some(row) => cell_of_row(row, self.width, column),
            None => Err((What::Changed, self.rows)),
        }
    }
}

/// One row, whichever row of the chunk is asked for: a chunk of it is
/// one row long.
struct OneRow {
    row: VALUE,
    width: usize,
}

impl Source for OneRow {
    #[inline(always)]
    unsafe fn cell(&self, _row: usize, column: usize) -> Result<VALUE, (What, VALUE)> {
        cell_of_row(self.row, self.width, column)
    }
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
/// did. That is also what converting the rows one at a time would find.
///
/// SAFETY: as for `cell::fill`, for every column, `trace` included.
unsafe fn convert_columns<S: Source>(
    columns: &mut [Column],
    source: &S,
    rows: usize,
    held: usize,
    column_bytes: usize,
    trace: *mut Trace,
) -> Converted {
    let mut limit = rows;
    let mut bad = None;
    // The row count at which a column last said it was full.
    let mut filled = None;
    for (index, column) in columns.iter_mut().enumerate() {
        let outcome = match source.packed(index) {
            // A column that was given packed is copied, not read.
            Some(packed) => batch::fill(column.packed, &mut column.builder, &packed, index, limit),
            None => cell::fill(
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
    fn room(&self, wanted: usize) -> usize {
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
    fn reserve(&mut self, rows: usize) -> Result<(), NoMemory> {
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
    /// converted inside a protect, a chunk at a time. What is called may
    /// then leave the conversion in three ways, and each is dealt with
    /// here:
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
    ///   earlier row, a column that fills before the row.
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
        if !self.limits.protect {
            // SAFETY: the caller holds the GVL and has reserved the room.
            // None of the readers of this file's columns calls Ruby, so
            // none looks at the trace.
            return Ok(unsafe {
                convert_columns(
                    &mut self.columns,
                    source,
                    rows,
                    held,
                    column_bytes,
                    std::ptr::null_mut(),
                )
            });
        }
        self.conversions = self.conversions.wrapping_add(1);
        let mine = self.conversions;
        let mut trace = Trace::new(&raw mut self.returns);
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
            trace.clear();
            let traced = &raw mut trace;
            // SAFETY: as above, and the trace is this conversion's. The
            // closure captures three pointers, a reference and numbers,
            // and what it calls owns nothing and does not panic: a jump
            // out of it skips no destructor.
            let jumped = protect(|| unsafe {
                outcome.write(convert_columns(
                    (*columns).as_mut_slice(),
                    source,
                    rows,
                    held,
                    column_bytes,
                    traced,
                ));
                ffi::NIL
            });
            // Asked before anything else: a frame that a continuation
            // brought back finds the count of another conversion here,
            // which is in the writer and did not come back with it.
            if self.conversions != mine {
                return Err(Halted::Stale);
            }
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
    fn accept(&mut self, rows: usize) {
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
    fn due(&self, full: bool) -> bool {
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
            Err(Halted::Stale) => Err(self.resumed(ruby)),
        }
    }
}

fn no_memory(ruby: &Ruby, missing: NoMemory) -> Error {
    Error::new(
        ruby.exception_no_mem_error(),
        format!(
            "failed to allocate {} bytes for the rows to write",
            missing.0
        ),
    )
}

/// Appends `total` rows, of which `source(start)` are those from row
/// `start` on: converts them a chunk at a time, and hands off whenever
/// that is due. If a value is refused, the rows before its row are
/// appended, and the error names the row.
pub(super) fn append<S: Source>(
    ruby: &Ruby,
    call: &mut Call<'_>,
    total: usize,
    source: impl Fn(usize) -> S,
) -> Result<(), Error> {
    call.settle(ruby)?;
    let mut done = 0;
    while done < total {
        let core = call.core();
        let rows = core.room(total - done);
        core.reserve(rows)
            .map_err(|missing| no_memory(ruby, missing))?;
        let first = core.rows;
        let converted = call.convert(ruby, &source(done), rows)?;
        let core = call.core();
        core.accept(converted.rows);
        let due = core.due(converted.full);
        call.publish();
        done += converted.rows;
        if let Some(bad) = converted.bad {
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
    let source = OneRow {
        row,
        width: core.width(),
    };
    let converted = call.convert(ruby, &source, 1)?;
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
    let total = unsafe { Slots::of(rows) }.len();
    let width = call.core().width();
    append(ruby, call, total, |start| Rows { rows, start, width })
}
