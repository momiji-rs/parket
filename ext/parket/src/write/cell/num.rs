//! Booleans, integers and floats.
//!
//! A value is taken for what it is and never converted through a method
//! of its own: no `to_int`, no `to_f`, no truthiness. An Integer is read
//! from its bits, a Float from its double, and anything else is refused.

use crate::ffi::{self, VALUE};

use super::What;

/// `true` or `false`, as the byte a boolean column keeps.
#[inline(always)]
pub(super) fn boolean(value: VALUE) -> Result<u8, What> {
    if value == ffi::TRUE {
        Ok(1)
    } else if value == ffi::FALSE {
        Ok(0)
    } else {
        Err(What::Class)
    }
}

/// An Integer from `low` to `high`, in 32 bits. The bounds are those of
/// a type no wider than that, signed or not: the bits of a uint32 past
/// 2^31 are those of a negative int32, which is how Parquet stores them.
///
/// SAFETY, for this and the readers below: `value` is an immediate or an
/// object that is alive.
#[inline(always)]
pub(super) unsafe fn int32(value: VALUE, low: i64, high: i64) -> Result<i32, What> {
    match ffi::fixnum_value(value) {
        Some(integer) if low <= integer && integer <= high => Ok(integer as i32),
        Some(_) => Err(What::Range),
        // No Integer that is not a fixnum fits in 32 bits.
        None if ffi::is_bignum(value) => Err(What::Range),
        None => Err(What::Class),
    }
}

#[inline(always)]
pub(super) unsafe fn int64(value: VALUE) -> Result<i64, What> {
    match ffi::fixnum_value(value) {
        Some(integer) => Ok(integer),
        None if ffi::is_bignum(value) => ffi::bignum_i64(value).ok_or(What::Range),
        None => Err(What::Class),
    }
}

/// An Integer from 0 to 2^64 - 1, as the `i64` that has its bits.
#[inline(always)]
pub(super) unsafe fn uint64(value: VALUE) -> Result<i64, What> {
    match ffi::fixnum_value(value) {
        Some(integer) if integer >= 0 => Ok(integer),
        Some(_) => Err(What::Range),
        None if ffi::is_bignum(value) => ffi::bignum_u64(value)
            .map(|bits| bits as i64)
            .ok_or(What::Range),
        None => Err(What::Class),
    }
}

/// A double holds every Integer up to 2^53, and a float every one up to
/// 2^24: beyond that, some Integers have no float, and one that is given
/// may be one of them.
pub(super) const FLOAT64_DIGITS: u32 = 53;
pub(super) const FLOAT32_DIGITS: u32 = 24;

/// A Float, or an Integer that a double holds exactly.
#[inline(always)]
pub(super) unsafe fn float64(value: VALUE) -> Result<f64, What> {
    if let Some(float) = ffi::float_value(value) {
        return Ok(float);
    }
    match ffi::fixnum_value(value) {
        Some(integer) if integer.unsigned_abs() <= 1 << FLOAT64_DIGITS => Ok(integer as f64),
        Some(_) => Err(What::Inexact),
        None if ffi::is_bignum(value) => Err(What::Inexact),
        None => Err(What::Class),
    }
}

/// A Float, rounded to the nearest float, or an Integer that a float
/// holds exactly. A finite Float too large for a float is refused: it
/// would be stored as infinity.
#[inline(always)]
pub(super) unsafe fn float32(value: VALUE) -> Result<f32, What> {
    if let Some(float) = ffi::float_value(value) {
        let narrow = float as f32;
        return if narrow.is_infinite() && float.is_finite() {
            Err(What::Range)
        } else {
            Ok(narrow)
        };
    }
    match ffi::fixnum_value(value) {
        Some(integer) if integer.unsigned_abs() <= 1 << FLOAT32_DIGITS => Ok(integer as f32),
        Some(_) => Err(What::Inexact),
        None if ffi::is_bignum(value) => Err(What::Inexact),
        None => Err(What::Class),
    }
}
