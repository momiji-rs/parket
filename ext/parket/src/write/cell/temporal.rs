//! Dates, timestamps and times of day.
//!
//! The reader makes a `Date` of a count of days by `Date.jd`, a UTC
//! `Time` of a count since the epoch, and an Integer of nanoseconds of a
//! time of day; what is here is the other way round, and takes back what
//! the reader gives out. A value is never taken for something it is not:
//! a Time is no day and no time of day, a `Date` no instant, and a number
//! neither of the two.

use crate::ffi::{self, VALUE};

use super::{super::schema::Unit, Calling, What};

/// The Julian day number of 1970-01-01, the day dates are counted from.
const EPOCH_JD: i64 = 2_440_588;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

pub(super) const NANOS_PER_MICRO: i64 = 1_000;
pub(super) const NANOS_PER_MILLI: i64 = 1_000_000;

/// The nanoseconds of a day: a time of day is less.
pub(super) const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SECOND;

/// The count of units of `nanos_per_unit` nanoseconds that `value` is in
/// a column of times of day: `value` is an Integer of nanoseconds since
/// midnight, which is what the reader gives for such a column whatever
/// its unit, from 0 to the last nanosecond of a day.
///
/// Nothing is rounded: nanoseconds that the unit has no place for are
/// refused, where a timestamp drops them. A timestamp is made of a Time,
/// which has them whether they were meant or not; this is a number that
/// someone wrote.
///
/// A Time is refused: what its clock reads depends on the zone it is
/// looked at in.
///
/// Both refusals of an Integer are `What::Range`; `not_a_time` tells them
/// apart again, for the message.
///
/// SAFETY: `value` is an immediate or an object that is alive.
#[inline(always)]
pub(super) unsafe fn time(value: VALUE, nanos_per_unit: i64) -> Result<i64, What> {
    match ffi::fixnum_value(value) {
        Some(nanos) if (0..NANOS_PER_DAY).contains(&nanos) => {
            if nanos % nanos_per_unit == 0 {
                Ok(nanos / nanos_per_unit)
            } else {
                Err(What::Range)
            }
        }
        Some(_) => Err(What::Range),
        // No Integer that is not a fixnum is within a day.
        None if ffi::is_bignum(value) => Err(What::Range),
        None => Err(What::Class),
    }
}

/// The days from 1970-01-01 to the `Date` or `DateTime` `value`, by its
/// Julian day number: the day of its own calendar, whatever the zone of
/// the process, and whatever the reform of the calendar it counts by.
///
/// A Time is refused: which day an instant falls on depends on the zone
/// it is looked at in, and `Time#to_date` is the caller's way of saying
/// which.
///
/// SAFETY: GVL held and inside the protect of the conversion `calling`
/// is of; `value` is an immediate or an object that is alive.
#[inline(always)]
pub(super) unsafe fn date(calling: &Calling, value: VALUE) -> Result<i32, What> {
    // By the class, which no object can pretend to: only then is `jd`
    // the method that is meant.
    if !ffi::is_kind_of(value, calling.hooks.date) {
        return Err(What::Class);
    }
    let before = calling.before();
    let day = ffi::call0_by(value, calling.hooks.jd);
    calling.after(before);
    match ffi::fixnum_value(day) {
        Some(day) => day
            .checked_sub(EPOCH_JD)
            .and_then(|days| i32::try_from(days).ok())
            .ok_or(What::Range),
        // A `Date` goes on for longer than the Integers Ruby keeps
        // inline, let alone the days of a column.
        None if ffi::is_bignum(day) => Err(What::Range),
        None => Err(What::Unreadable),
    }
}

/// The count of `unit`s that `value` is in a timestamp column: for one
/// of instants (`utc`), from the epoch to the instant of the value; for
/// one without a zone, to what the clock of the value reads, taken as
/// UTC, which is its instant plus its own offset. What the value holds
/// below the unit is dropped, towards the past: one nanosecond before
/// the epoch is -1 of any unit.
///
/// A Time is read where it is, in whatever zone, and never changed. An
/// object that is no Time is taken if its `utc` returns one, which is
/// how an `ActiveSupport::TimeWithZone` gives its instant; its offset is
/// then the object's own `utc_offset`, for that of the Time it returned
/// is zero. A `Date` and a `DateTime` are refused before they are asked
/// anything: ActiveSupport gives a `DateTime` a `utc` as well, and what
/// time of day a day is meant to be is for the caller to say.
///
/// SAFETY: as for `date`; `row` is the row of the cell in the chunk.
#[inline(always)]
pub(super) unsafe fn timestamp(
    calling: &Calling,
    value: VALUE,
    row: usize,
    unit: Unit,
    utc: bool,
) -> Result<i64, What> {
    let hooks = calling.hooks;
    let (time, stands_in) = if ffi::is_time(value) {
        (value, false)
    } else {
        // Nothing Ruby lays out itself is asked for a Time: not a
        // number, not a String, whatever methods someone gave them.
        if !ffi::is_plain_object(value) || ffi::is_kind_of(value, hooks.date) {
            return Err(What::Class);
        }
        let before = calling.before();
        let instant = ffi::call0_if_any(value, hooks.utc);
        calling.after(before);
        match instant {
            Some(instant) if ffi::is_time(instant) => (instant, true),
            _ => return Err(What::Class),
        }
    };
    // The call below raises, with no word of the value, for a Time whose
    // seconds the operating system has no number for: the cell is noted,
    // so that the raise can be told to be about it.
    calling.mark(row, value);
    let before = calling.before();
    // `time` is this frame's until here: the Time itself, or what `utc`
    // has just returned, with no call into Ruby since.
    let (seconds, nanos) = ffi::time_instant(time);
    calling.after(before);
    calling.unmark();
    let offset = if utc {
        0
    } else if stands_in {
        let before = calling.before();
        let offset = ffi::call0_if_any(value, hooks.utc_offset);
        calling.after(before);
        match offset.and_then(ffi::fixnum_value) {
            Some(offset) => offset,
            None => return Err(What::NoOffset),
        }
    } else {
        // What the Time holds, whatever a subclass made of the method.
        // A Time in the zone of an object may ask that object here: what
        // that raises is its own, and nothing about a range.
        let before = calling.before();
        let offset = ffi::time_offset(value);
        calling.after(before);
        match ffi::fixnum_value(offset) {
            Some(offset) => offset,
            None => return Err(What::Offset),
        }
    };
    let (per_second, nanos_per_unit) = match unit {
        Unit::Milli => (1_000, 1_000_000),
        Unit::Micro => (1_000_000, 1_000),
        Unit::Nano => (NANOS_PER_SECOND, 1),
    };
    // The seconds are rounded down and the nanoseconds are what is past
    // them, from 0 up, so dividing those rounds the whole towards the
    // past. In 128 bits none of this can overflow: two numbers of 64
    // bits, their sum times a billion at most, and less than a billion.
    let count = (i128::from(seconds) + i128::from(offset)) * i128::from(per_second)
        + i128::from(nanos.div_euclid(nanos_per_unit));
    i64::try_from(count).map_err(|_| What::Range)
}

/// What is wrong with the Integer `value`, which a column of times of day
/// in `unit`s refused, for the message of a RangeError: it is within a
/// day and no whole number of the unit, or it is no time of day at all.
/// `kind` is the type of the column as it is printed, and `number` the
/// Integer as a message quotes it.
pub(super) fn not_a_time(
    value: VALUE,
    unit: Unit,
    kind: impl std::fmt::Display,
    number: &str,
) -> String {
    let (name, nanos) = match unit {
        Unit::Milli => ("milliseconds", NANOS_PER_MILLI),
        Unit::Micro => ("microseconds", NANOS_PER_MICRO),
        Unit::Nano => ("nanoseconds", 1),
    };
    match ffi::fixnum_value(value) {
        // What `time` took for a time of day, and could not keep.
        Some(within) if (0..NANOS_PER_DAY).contains(&within) => format!(
            "{number} ns is not a whole number of {name}: {kind} keeps multiples of {nanos} \
             nanoseconds"
        ),
        _ => format!(
            "{number} is out of range for {kind}, which holds the nanoseconds since midnight, 0 \
             to {}",
            NANOS_PER_DAY - 1
        ),
    }
}
