//! Booleans, integers, floats and the column of nothing but nulls.

use arrow_array::{cast::AsArray, Array, ArrowPrimitiveType};
use arrow_schema::DataType;
use magnus::{Error, RModule, Ruby};

use super::{blank, is_valid, nulls, write, write_quick};
use crate::ffi::{self, VALUE};

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}

/// Converts `arr[start .. start + len]`, one `cell` call per value.
/// `None` means `arr` is not a `PrimitiveArray<T>` covering that range.
#[inline(always)]
pub(super) fn fill<T: ArrowPrimitiveType>(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cell: impl Fn(T::Native) -> VALUE,
) -> Option<()> {
    let arr = arr.as_primitive_opt::<T>()?;
    let values = arr.values().get(start..start.checked_add(len)?)?;
    write(values, nulls(arr), start, out, stride, cell);
    Some(())
}

/// As `fill`, with `quick` for the values that need no call into Ruby;
/// see `write_quick`.
#[inline(always)]
pub(super) fn fill_quick<T: ArrowPrimitiveType>(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    quick: impl Fn(T::Native) -> Option<VALUE>,
    cell: impl Fn(T::Native) -> VALUE,
) -> Option<()> {
    let arr = arr.as_primitive_opt::<T>()?;
    let values = arr.values().get(start..start.checked_add(len)?)?;
    write_quick(values, nulls(arr), start, out, stride, quick, cell);
    Some(())
}

/// Booleans are bit-packed, so there is no value slice to zip with.
pub(super) fn fill_bool(
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
) -> Option<()> {
    let arr = arr.as_boolean_opt()?;
    let values = arr.values();
    // `BooleanBuffer::value` panics past the end.
    if start.checked_add(len)? > values.len() {
        return None;
    }
    let nulls = nulls(arr);
    for (index, slot) in out.iter_mut().step_by(stride).take(len).enumerate() {
        let at = start + index;
        *slot = if nulls.is_none_or(|nulls| is_valid(nulls, at)) {
            ffi::bool(values.value(at))
        } else {
            ffi::NIL
        };
    }
    Some(())
}

/// A column of the Null type holds no values: every cell is `nil`.
/// `None` means `arr` is not such a column.
pub(super) fn fill_null(
    arr: &dyn Array,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
) -> Option<()> {
    if !matches!(arr.data_type(), DataType::Null) {
        return None;
    }
    blank(out, len, stride);
    Some(())
}
