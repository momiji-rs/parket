//! Decimal128 and Decimal256 to `BigDecimal`.
//!
//! arrow-rs reads a DECIMAL column into one of these two types whichever
//! of INT32, INT64, FIXED_LEN_BYTE_ARRAY and BYTE_ARRAY stores it, so the
//! four encodings share the code below.

use std::fmt::{self, Write};

use arrow_array::{
    types::{Decimal128Type, Decimal256Type},
    Array,
};
use arrow_buffer::i256;
use magnus::{
    rb_sys::{AsRawId, AsRawValue},
    value::LazyId,
    Error, RModule, Ruby,
};

use super::{called, Cx};
use crate::ffi::{self, ID, VALUE};

/// Ruby has no C API for `BigDecimal` either: a decimal is built by
/// calling `Kernel#BigDecimal` with its digits as a String.
static BIG_DECIMAL: LazyId = LazyId::new("BigDecimal");

pub(crate) fn init(ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    // `lib/parket.rb` has loaded it already. An extension that was
    // required on its own would otherwise fail at its first decimal.
    ruby.require("bigdecimal")?;
    LazyId::force(&BIG_DECIMAL, ruby);
    Ok(())
}

/// `Kernel` and the ID of `BigDecimal`, for `Cx`: looked up here, outside
/// the protect, so that the loops inside it only read two words.
pub(super) fn kernel_big_decimal(ruby: &Ruby) -> (VALUE, ID) {
    (
        ruby.module_kernel().as_raw(),
        LazyId::get_inner_with(&BIG_DECIMAL, ruby).as_raw(),
    )
}

const OVERLONG: &str = "a decimal is longer than any 256-bit number can be";

/// Room for the longest literal: a sign, the 77 digits a 256-bit number
/// can have, `e`, and an exponent of up to four characters.
const TEXT: usize = 96;

/// The literal handed to `BigDecimal`, written on the machine stack: a
/// heap buffer would be a value with a destructor, live across a Ruby
/// call that can raise.
struct Text {
    bytes: [u8; TEXT],
    len: usize,
}

impl Text {
    fn new() -> Self {
        Self {
            bytes: [0; TEXT],
            len: 0,
        }
    }

    fn as_bytes(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or_default()
    }
}

impl Write for Text {
    /// Fails, rather than panics, on text that does not fit.
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.len.checked_add(text.len()).ok_or(fmt::Error)?;
        let room = self.bytes.get_mut(self.len..end).ok_or(fmt::Error)?;
        // Same length by construction, which is all `copy_from_slice` asks.
        room.copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// The exponent that puts the decimal point `scale` digits from the right
/// of the unscaled integer. `BigDecimal("12345e-2")` is 123.45, so the
/// digits never have to be split around a point.
fn exponent(scale: i8) -> i32 {
    -i32::from(scale)
}

/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_128(
    scale: i8,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let exponent = exponent(scale);
    called::<Decimal128Type>(arr, start, len, out, stride, cx, |unscaled| {
        let mut text = Text::new();
        match write!(text, "{unscaled}e{exponent}") {
            Ok(()) => big_decimal(cx, &text),
            Err(_) => overlong(cx),
        }
    })
}

/// SAFETY: as for `Converter::fill`.
pub(super) unsafe fn fill_256(
    scale: i8,
    arr: &dyn Array,
    start: usize,
    len: usize,
    out: &mut [VALUE],
    stride: usize,
    cx: &Cx<'_>,
) -> Option<()> {
    let exponent = exponent(scale);
    called::<Decimal256Type>(arr, start, len, out, stride, cx, |unscaled| {
        let mut text = Text::new();
        let written = write_i256(&mut text, unscaled).and_then(|()| write!(text, "e{exponent}"));
        match written {
            Ok(()) => big_decimal(cx, &text),
            Err(_) => overlong(cx),
        }
    })
}

/// SAFETY: as for `Converter::fill`.
unsafe fn big_decimal(cx: &Cx<'_>, text: &Text) -> VALUE {
    ffi::call(
        cx.kernel,
        cx.id_bigdecimal,
        ffi::binary_str(text.as_bytes()),
    )
}

fn overlong(cx: &Cx<'_>) -> VALUE {
    cx.fail(OVERLONG);
    ffi::NIL
}

/// The largest power of ten a `u64` holds: 19 decimal digits at a time.
const GROUP: u128 = 10_000_000_000_000_000_000;

/// Writes `value` in decimal.
///
/// Not through the type's own `Display`: that is a general long division
/// with indexed limbs, and this runs where a panic would abort the
/// process. Dividing by a single word needs no index and cannot fail.
fn write_i256(text: &mut Text, value: i256) -> fmt::Result {
    // What a DECIMAL of up to 38 digits holds, and most wider ones too.
    if let Some(small) = value.to_i128() {
        return write!(text, "{small}");
    }
    // The magnitude as four words, the most significant first. The
    // wrapped magnitude of the lowest value is that value, whose bits
    // read as an unsigned number are exactly 2^255.
    let (low, high) = value.wrapping_abs().to_parts();
    let high = high as u128;
    let mut words = [
        (high >> 64) as u64,
        high as u64,
        (low >> 64) as u64,
        low as u64,
    ];
    // Groups of 19 digits, the least significant first. The magnitude
    // has at most 77, so five groups always take the words down to zero.
    let mut groups = [0u64; 5];
    let mut used = 0;
    for group in groups.iter_mut() {
        let mut rest = 0u64;
        for word in words.iter_mut() {
            let part = (u128::from(rest) << 64) | u128::from(*word);
            // `rest` is below GROUP, so the quotient fits the word.
            *word = (part / GROUP) as u64;
            rest = (part % GROUP) as u64;
        }
        *group = rest;
        used += 1;
        if words == [0; 4] {
            break;
        }
    }
    if value.is_negative() {
        text.write_char('-')?;
    }
    let mut groups = groups.iter().take(used).rev();
    if let Some(first) = groups.next() {
        write!(text, "{first}")?;
    }
    for group in groups {
        write!(text, "{group:019}")?;
    }
    Ok(())
}
