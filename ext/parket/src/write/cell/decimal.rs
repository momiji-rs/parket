//! `BigDecimal` and Integer to the unscaled integer of a decimal column,
//! and the parser of the text a `BigDecimal` prints.
//!
//! A decimal column of precision `p` and scale `s` holds the integers
//! below 10^p in magnitude, each standing for itself divided by 10^s. A
//! value is written if it is one of those numbers exactly, and refused
//! otherwise: nothing is rounded, and nothing passes through a Float on
//! the way. An Integer is multiplied by 10^s. A `BigDecimal` is asked for
//! its digits as text, which is the one thing it gives out through a
//! method that is not private, and the integer is put together from the
//! digits.

use magnus::Ruby;

use crate::ffi::{self, Bytes, VALUE};

use super::{Calling, What, HOOKS, QUOTED_DIGITS};

/// How a `BigDecimal` is asked for its digits. Both ways end in the same
/// parser, and give the same integer or the same refusal for every
/// value; what differs is what they cost, which depends on the version
/// of bigdecimal that is loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Route {
    /// `to_s`: `"0.1234e2"`, whose length does not depend on the
    /// exponent. One call. bigdecimal 4 prints this in about 100 ns, and
    /// bigdecimal 3 in about 450.
    Scientific,
    /// `exponent`, and then `to_s("F")`: `"12.34"`. Two calls, 141 ns in
    /// bigdecimal 4 and 168 ns in bigdecimal 3, which prints the plain
    /// form much faster than the other. The exponent is looked at first
    /// because the plain form of 1e1000000000 is a gigabyte of zeros:
    /// a value whose exponent says that it does not fit the column is
    /// refused before any text is made of it.
    Plain,
}

impl Route {
    /// The route for the bigdecimal whose `VERSION` is `version`: the
    /// one call from version 4 on, and the two before.
    pub(crate) fn of_version(version: &str) -> Self {
        let major = version
            .split('.')
            .next()
            .and_then(|major| major.parse::<u32>().ok());
        match major {
            Some(major) if major >= 4 => Self::Scientific,
            _ => Self::Plain,
        }
    }

    /// The name `Parket._write_tuning(decimal_route:)` knows the route
    /// by: the method it calls first.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Scientific => "to_s",
            Self::Plain => "exponent",
        }
    }

    pub(crate) fn named(name: &str) -> Option<Self> {
        match name {
            "to_s" => Some(Self::Scientific),
            "exponent" => Some(Self::Plain),
            _ => None,
        }
    }
}

/// The most digits a decimal column has.
const MOST_DIGITS: usize = 38;

/// The powers of ten up to 10^38, the largest an `i128` holds.
const POWERS: [i128; MOST_DIGITS + 1] = {
    let mut powers = [1i128; MOST_DIGITS + 1];
    let mut exponent = 1;
    while exponent <= MOST_DIGITS {
        powers[exponent] = powers[exponent - 1] * 10;
        exponent += 1;
    }
    powers
};

/// 10^`exponent`, if that is one of `POWERS`.
#[inline(always)]
fn power(exponent: i64) -> Option<i128> {
    usize::try_from(exponent)
        .ok()
        .and_then(|exponent| POWERS.get(exponent))
        .copied()
}

/// `unscaled` if it has no more than `precision` digits. arrow-rs writes
/// what it is given and looks at no digit, so this is the only check
/// there is.
#[inline(always)]
fn within(unscaled: i128, precision: u8) -> Result<i128, What> {
    match POWERS.get(usize::from(precision)) {
        Some(limit) if unscaled.unsigned_abs() < limit.unsigned_abs() => Ok(unscaled),
        _ => Err(What::Range),
    }
}

/// The unscaled integer of `value` in a column of `precision` digits,
/// `scale` of them after the point: `value` times 10^`scale`, if that is
/// an integer of no more digits than the column has.
///
/// An Integer and a `BigDecimal` are taken, and nothing else: a Float is
/// not the number it prints as, and what a String or a Rational is meant
/// to be is for the caller to say.
///
/// SAFETY: GVL held and inside the protect of the conversion `calling`
/// is of; `value` is an immediate or an object that is alive.
#[inline(always)]
pub(super) unsafe fn read(
    calling: &Calling,
    value: VALUE,
    precision: u8,
    scale: i8,
    route: Route,
) -> Result<i128, What> {
    if let Some(integer) = ffi::fixnum_value(value) {
        return scaled(i128::from(integer), precision, scale);
    }
    if ffi::is_kind_of(value, calling.hooks.big_decimal) {
        return big_decimal(calling, value, precision, scale, route);
    }
    if ffi::is_bignum(value) {
        return match ffi::bignum_i128(value) {
            Some(integer) => scaled(integer, precision, scale),
            None => Err(What::Range),
        };
    }
    Err(What::Class)
}

/// `integer` times 10^`scale`.
#[inline(always)]
fn scaled(integer: i128, precision: u8, scale: i8) -> Result<i128, What> {
    power(i64::from(scale))
        .and_then(|power| integer.checked_mul(power))
        .ok_or(What::Range)
        .and_then(|unscaled| within(unscaled, precision))
}

/// SAFETY: as for `read`; `value` is a `BigDecimal`.
#[inline(always)]
unsafe fn big_decimal(
    calling: &Calling,
    value: VALUE,
    precision: u8,
    scale: i8,
    route: Route,
) -> Result<i128, What> {
    let hooks = calling.hooks;
    let text = match route {
        Route::Scientific => {
            let before = calling.before();
            let text = ffi::call0_by(value, hooks.to_s);
            calling.after(before);
            text
        }
        Route::Plain => {
            let before = calling.before();
            let exponent = ffi::call0_by(value, hooks.exponent);
            calling.after(before);
            // The value is 0.d1d2... times ten to this, with d1 not a
            // zero; zero, NaN and the infinities say 0.
            let Some(exponent) = ffi::fixnum_value(exponent) else {
                return Err(What::Unreadable);
            };
            // These two are what `parse` would say of the text, in the
            // order it would say them, without the text: the first digit
            // is left of every place the column has, or right of them.
            if exponent > i64::from(precision).saturating_sub(i64::from(scale)) {
                return Err(What::Range);
            }
            if exponent < i64::from(scale).saturating_neg() {
                return Err(What::Scale);
            }
            let before = calling.before();
            let text = ffi::call(value, hooks.to_s, hooks.plain);
            calling.after(before);
            text
        }
    };
    if !ffi::is_string(text) {
        return Err(What::Unreadable);
    }
    // The bytes are read where they are, at once: there is no call into
    // Ruby between here and the end of the parse, and the String is in
    // a local of this frame until then.
    let parsed = parse(Bytes::of(text).as_slice(), precision, scale);
    ffi::keep_alive(&text);
    parsed
}

/// What the text of a number says, before any of it is put together.
struct Scanned<'a> {
    negative: bool,
    /// The digits, with at most one point among them.
    mantissa: &'a [u8],
    /// How many of the digits are before the point.
    whole: i64,
    /// Which of the digits is the first that is not a zero, counted from
    /// 0; `None` if all are zeros.
    first: Option<i64>,
    /// Which is the last that is not a zero.
    last: i64,
    /// The power of ten the mantissa is multiplied by.
    exponent: i64,
}

enum Scan<'a> {
    /// `NaN`, `Infinity` or `-Infinity`.
    NotFinite,
    Number(Scanned<'a>),
}

/// Reads `text` as `[+-] digits [. digits] [e [+-] digits]`, which is
/// what `BigDecimal#to_s` prints (`"0.1234e2"`, `"-0.5e-3"`, `"0.0"`) and
/// what `to_s("F")` prints (`"12.34"`, `"-0.0"`), or as one of the three
/// that are no numbers. `None` for any other text.
///
/// The text may be a million digits long: it is gone through once, and
/// only counted.
#[inline(always)]
fn scan(text: &[u8]) -> Option<Scan<'_>> {
    let (negative, rest) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    };
    if rest == b"NaN" || rest == b"Infinity" {
        return Some(Scan::NotFinite);
    }
    let split = rest
        .iter()
        .position(|byte| matches!(byte, b'e' | b'E'))
        .unwrap_or(rest.len());
    let (mantissa, tail) = rest.split_at_checked(split)?;
    // The counts are of bytes of a String, and far from the end of an
    // i64; the exponent is whatever the text says, and is cut off where
    // no column could tell it from a larger one.
    let mut digits = 0i64;
    let mut whole = None;
    let mut first = None;
    let mut last = 0i64;
    for byte in mantissa {
        match byte {
            b'0' => digits = digits.saturating_add(1),
            b'1'..=b'9' => {
                first = first.or(Some(digits));
                last = digits;
                digits = digits.saturating_add(1);
            }
            b'.' if whole.is_none() => whole = Some(digits),
            _ => return None,
        }
    }
    if digits == 0 {
        return None;
    }
    let mut exponent = 0i64;
    if let Some((_, power)) = tail.split_first() {
        let (down, power) = match power.split_first() {
            Some((b'-', power)) => (true, power),
            Some((b'+', power)) => (false, power),
            _ => (false, power),
        };
        if power.is_empty() {
            return None;
        }
        for byte in power {
            if !byte.is_ascii_digit() {
                return None;
            }
            exponent = exponent
                .saturating_mul(10)
                .saturating_add(i64::from(byte.wrapping_sub(b'0')))
                .min(MOST_EXPONENT);
        }
        if down {
            exponent = exponent.saturating_neg();
        }
    }
    Some(Scan::Number(Scanned {
        negative,
        mantissa,
        whole: whole.unwrap_or(digits),
        first,
        last,
        exponent,
    }))
}

/// Where an exponent is cut off: far past anything a column of 38
/// digits can tell apart, and far from where an `i64` ends, so that the
/// sums below need no care.
const MOST_EXPONENT: i64 = 1 << 60;

impl Scanned<'_> {
    /// The power of ten the number is below, if it is not zero: it is
    /// 0.d1d2... times ten to this, with d1 the first digit that is not
    /// a zero. 12.345 says 2, and 0.00123 says -2.
    #[inline(always)]
    fn magnitude(&self, first: i64) -> i64 {
        self.whole
            .saturating_sub(first)
            .saturating_add(self.exponent)
    }

    /// How many digits the number has after the point, down to the last
    /// that is not a zero: 12.345 says 3, 1.50 says 1, and 1200 says -2.
    #[inline(always)]
    fn fraction(&self) -> i64 {
        self.last
            .saturating_add(1)
            .saturating_sub(self.whole)
            .saturating_sub(self.exponent)
    }

    /// The digits from the first to the last that is not a zero.
    #[inline(always)]
    fn significant(&self, first: i64) -> impl Iterator<Item = u8> + '_ {
        let skipped = usize::try_from(first).unwrap_or(usize::MAX);
        let taken = usize::try_from(self.last.saturating_sub(first).saturating_add(1)).unwrap_or(0);
        self.mantissa
            .iter()
            .filter(|byte| byte.is_ascii_digit())
            .skip(skipped)
            .take(taken)
            .map(|byte| byte.wrapping_sub(b'0'))
    }
}

/// The unscaled integer that the number `text` prints is in a column of
/// `precision` digits, `scale` of them after the point; or why it is
/// none. No Float anywhere: the result is the number, or a refusal.
///
/// A number is refused for its size before it is refused for its digits
/// after the point: one that is 10^(`precision` - `scale`) or more has
/// no place in the column however it ends.
///
/// It neither panics nor allocates: it runs inside a protect, on bytes
/// that are a String's.
#[inline(always)]
pub(super) fn parse(text: &[u8], precision: u8, scale: i8) -> Result<i128, What> {
    let scanned = match scan(text) {
        Some(Scan::Number(scanned)) => scanned,
        Some(Scan::NotFinite) => return Err(What::NotFinite),
        None => return Err(What::Unreadable),
    };
    let Some(first) = scanned.first else {
        // Zero, whatever its sign: a decimal has one zero.
        return Ok(0);
    };
    let (precision_digits, scale_digits) = (i64::from(precision), i64::from(scale));
    if scanned.magnitude(first) > precision_digits.saturating_sub(scale_digits) {
        return Err(What::Range);
    }
    let fraction = scanned.fraction();
    if fraction > scale_digits {
        return Err(What::Scale);
    }
    // What is left has at most `precision` digits from its first to the
    // place the scale ends at: the digits that are there, and a zero for
    // every place after the last of them.
    let mut unscaled = 0i128;
    for digit in scanned.significant(first) {
        unscaled = unscaled
            .checked_mul(10)
            .and_then(|unscaled| unscaled.checked_add(i128::from(digit)))
            .ok_or(What::Range)?;
    }
    let unscaled = power(scale_digits.saturating_sub(fraction))
        .and_then(|power| unscaled.checked_mul(power))
        .ok_or(What::Range)
        .and_then(|unscaled| within(unscaled, precision))?;
    Ok(if scanned.negative {
        unscaled.wrapping_neg()
    } else {
        unscaled
    })
}

/// A `BigDecimal` as a message quotes it.
pub(super) struct Numeral {
    /// The number in plain notation, `12.345`: all of it, or its first
    /// characters and how many digits it has.
    pub(super) text: String,
    /// How many digits it has after the point.
    pub(super) fraction: i64,
}

/// What a message quotes of `value` if it is a `BigDecimal`: its digits,
/// by its `to_s`, which is how a decimal column reads one. `None` for
/// any other value, and for a `to_s` that raises or prints no number.
///
/// Not for inside a protect: it allocates.
pub(super) fn numeral(ruby: &Ruby, value: VALUE) -> Option<Numeral> {
    let hooks = HOOKS.get()?;
    // SAFETY: the value is on the stack of the call that appends.
    if !unsafe { ffi::is_kind_of(value, hooks.big_decimal) } {
        return None;
    }
    let printed = ffi::printed(ruby, value, hooks.to_s)?;
    let scanned = match scan(printed.as_bytes())? {
        Scan::NotFinite => {
            return Some(Numeral {
                text: printed,
                fraction: 0,
            })
        }
        Scan::Number(scanned) => scanned,
    };
    let Some(first) = scanned.first else {
        return Some(Numeral {
            text: "0".to_owned(),
            fraction: 0,
        });
    };
    // The number is 0.D times ten to `magnitude`, D being `count` digits.
    let count = i128::from(scanned.last) - i128::from(first) + 1;
    let magnitude = i128::from(scanned.magnitude(first));
    let zeros = |many: i128| std::iter::repeat_n('0', usize::try_from(many).unwrap_or(usize::MAX));
    let digits = || {
        scanned
            .significant(first)
            .map(|digit| char::from(b'0' + digit))
    };
    let sign = scanned.negative.then_some('-');
    // The characters of the plain form, made as they are asked for: the
    // zeros of 1e1000000000 are never written out.
    let (characters, total): (Box<dyn Iterator<Item = char>>, i128) = if magnitude >= count {
        (
            Box::new(digits().chain(zeros(magnitude - count))),
            magnitude,
        )
    } else if magnitude > 0 {
        let before = usize::try_from(magnitude).unwrap_or(usize::MAX);
        (
            Box::new(
                digits()
                    .take(before)
                    .chain(['.'])
                    .chain(digits().skip(before)),
            ),
            count,
        )
    } else {
        (
            Box::new(
                ['0', '.']
                    .into_iter()
                    .chain(zeros(-magnitude))
                    .chain(digits()),
            ),
            count - magnitude + 1,
        )
    };
    let mut characters = sign.into_iter().chain(characters);
    let mut text: String = characters.by_ref().take(QUOTED_DIGITS).collect();
    if characters.next().is_some() {
        text.push_str(&format!("… ({total} digits)"));
    }
    Some(Numeral {
        text,
        fraction: scanned.fraction().max(0),
    })
}
