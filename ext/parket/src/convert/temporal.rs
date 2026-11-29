//! Dates, timestamps and time of day.

use arrow_array::{
    types::{
        Date32Type, Decimal128Type, Time32MillisecondType, Time64MicrosecondType,
        Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    },
    Array,
};
use arrow_schema::TimeUnit;
use magnus::{
    prelude::*,
    rb_sys::{AsRawId, AsRawValue},
    value::{Lazy, LazyId},
    Error, RClass, RModule, Ruby,
};

use super::{called, primitive, Cx};
use crate::ffi::{self, ID, VALUE};

/// Ruby has no C API for `Date`, so a date is built by calling `Date.jd`.
/// The class is looked up once: forcing the static makes it a GC root, so
/// that neither a `remove_const` nor a compaction can take it from under
/// the copy every scan holds.
static DATE: Lazy<RClass> = Lazy::new(|ruby| {
    date_class(ruby).expect("temporal::init finds Date and forces this before any scan runs")
});
static JD: LazyId = LazyId::new("jd");

fn date_class(ruby: &Ruby) -> Result<RClass, Error> {
    ruby.class_object().const_get("Date")
}

pub(crate) fn init(ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    // `lib/parket.rb` has loaded it already. An extension that was
    // required on its own would otherwise fail at its first date.
    ruby.require("date")?;
    date_class(ruby)?;
    Lazy::force(&DATE, ruby);
    LazyId::force(&JD, ruby);
    Ok(())
}

/// `Date` and the ID of `jd`, for `Cx`: looked up here, outside the
/// protect, so that the loops inside it only read two words.
pub(super) fn date_jd(ruby: &Ruby) -> (VALUE, ID) {
    (
        ruby.get_inner(&DATE).as_raw(),
        LazyId::get_inner_with(&JD, ruby).as_raw(),
    )
}

/// The Julian day number of 1970-01-01, the day Arrow counts dates from.
const EPOCH_JD: i64 = 2_440_588;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

const TIME_RANGE: &str = "a timestamp is outside the range of this platform's time_t";
const TIME_OF_DAY_RANGE: &str =
    "a time of day in microseconds is too large to be counted in nanoseconds";

/// Days since 1970-01-01 to `Date`. A Julian day number names a day
/// whatever the calendar, so the Gregorian reform that `Date.new` applies
/// cannot shift an early date, and `Date.jd` takes the one Integer where
/// `Date.new` would need the day split into a year, a month and a day.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_date(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    called::<Date32Type>(arr, start, len, out, stride, cx, |days| {
        // An i32 plus the offset is always a fixnum: nothing is allocated
        // for the argument.
        ffi::call(cx.date, cx.id_jd, ffi::int(i64::from(days) + EPOCH_JD))
    })
}

/// A count of `unit`s since the epoch to a UTC `Time`. A column that is
/// not adjusted to UTC reads the same way: its wall-clock fields come out
/// as the fields of the Time, and `Field#utc?` says which it is.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_timestamp(
    unit: TimeUnit,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    // One loop per unit, each with its divisor as a constant.
    match unit {
        TimeUnit::Second => {
            primitive::fill::<TimestampSecondType>(arr, start, len, out, stride, |value| {
                time(cx, value, 1)
            })
        }
        TimeUnit::Millisecond => {
            primitive::fill::<TimestampMillisecondType>(arr, start, len, out, stride, |value| {
                time(cx, value, 1_000)
            })
        }
        TimeUnit::Microsecond => {
            primitive::fill::<TimestampMicrosecondType>(arr, start, len, out, stride, |value| {
                time(cx, value, 1_000_000)
            })
        }
        TimeUnit::Nanosecond => {
            primitive::fill::<TimestampNanosecondType>(arr, start, len, out, stride, |value| {
                time(cx, value, NANOS_PER_SECOND)
            })
        }
    }
}

/// The Time `value` units after the epoch, at `per_second` units a second.
///
/// SAFETY: as for `Converter::fill`. `per_second` is a positive divisor
/// of a billion.
#[inline(always)]
unsafe fn time(cx: &Cx<'_>, value: i64, per_second: i64) -> VALUE {
    // Euclidean, so that the remainder is the non-negative part a
    // `timespec` wants: -1 ms is second -1 plus 999 ms. Truncating
    // division would say second 0 minus 1 ms.
    let seconds = value.div_euclid(per_second);
    let nanos = value.rem_euclid(per_second) * (NANOS_PER_SECOND / per_second);
    match ffi::time_utc(seconds, nanos) {
        Some(time) => time,
        None => {
            cx.fail(TIME_RANGE);
            ffi::NIL
        }
    }
}

/// INT96 timestamps to UTC `Time`s. `arr` holds each as nanoseconds since
/// the epoch in 128 bits, which is where `int96` puts the two decodes of
/// such a column together; a `Time` holds any of them to the nanosecond.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_int96(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let per_second = i128::from(NANOS_PER_SECOND);
    primitive::fill::<Decimal128Type>(arr, start, len, out, stride, |moment| {
        // Euclidean, as in `time`. A day of 32 bits is no more than
        // 2 * 10^14 seconds from the epoch, and what Spark's wrapped
        // values come to is less, so the seconds fit an i64 with room to
        // spare, and the remainder is under a billion.
        let seconds = i64::try_from(moment.div_euclid(per_second)).ok();
        let nanos = i64::try_from(moment.rem_euclid(per_second)).ok();
        match seconds
            .zip(nanos)
            .and_then(|(seconds, nanos)| ffi::time_utc(seconds, nanos))
        {
            Some(time) => time,
            None => {
                cx.fail(TIME_RANGE);
                ffi::NIL
            }
        }
    })
}

/// Milliseconds since midnight to nanoseconds since midnight.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_time_ms(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
) -> Option<()> {
    primitive::fill::<Time32MillisecondType>(arr, start, len, out, stride, |millis| {
        // Any i32 times a million fits an i64.
        ffi::int(i64::from(millis) * 1_000_000)
    })
}

/// Microseconds since midnight to nanoseconds since midnight.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_time_us(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    primitive::fill::<Time64MicrosecondType>(arr, start, len, out, stride, |micros| {
        // Only a count of some 292 years overflows, which no time of day
        // is. Wrapping it would hand out a wrong number without a word.
        match micros.checked_mul(1_000) {
            Some(nanos) => ffi::int(nanos),
            None => {
                cx.fail(TIME_OF_DAY_RANGE);
                ffi::NIL
            }
        }
    })
}

/// Nanoseconds since midnight, as they are.
///
/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_time_ns(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
) -> Option<()> {
    primitive::fill::<Time64NanosecondType>(arr, start, len, out, stride, |nanos| ffi::int(nanos))
}
