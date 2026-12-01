//! One Ruby value into a column builder: a reader for each kind of column,
//! and `Bad`, a value that was refused, as plain data until the protect
//! around the conversion has returned.

mod bytes;
mod decimal;
mod num;
mod temporal;

use std::sync::OnceLock;

use magnus::{prelude::*, rb_sys::AsRawValue, Error, ExceptionClass, RClass, RString, Ruby};

use crate::ffi::{self, ID, VALUE};

use super::{
    column::{ColumnBuilder, Values},
    schema::{ColumnSpec, Kind, Unit},
};

pub(crate) use decimal::Route;

/// What the readers that call Ruby call it with: the classes they know a
/// value by, and the methods they ask of it.
///
/// The classes and the String are raw VALUEs outside of anything the GC
/// looks through. They are objects it was told never to free or move,
/// when they were looked up, and so they are good for as long as the
/// process.
pub(crate) struct Hooks {
    /// `Date`, which `DateTime` is a subclass of.
    date: VALUE,
    big_decimal: VALUE,
    /// `"F"`, frozen: what `BigDecimal#to_s` takes for "no exponent".
    plain: VALUE,
    jd: ID,
    to_s: ID,
    exponent: ID,
    utc: ID,
    utc_offset: ID,
    /// `compare_by_identity?`, which a row that is a Hash is asked.
    by_identity: ID,
}

static HOOKS: OnceLock<Hooks> = OnceLock::new();

/// Looks up what `Hooks` holds, and chooses how a `BigDecimal` is read
/// by the version of bigdecimal that is loaded; see `Route`.
pub(crate) fn init(ruby: &Ruby) -> Result<Route, Error> {
    // `lib/parket.rb` has loaded both already. An extension that was
    // required on its own would otherwise not find the classes.
    ruby.require("date")?;
    ruby.require("bigdecimal")?;
    let date: RClass = ruby.class_object().const_get("Date")?;
    let big_decimal: RClass = ruby.class_object().const_get("BigDecimal")?;
    let version: String = big_decimal.const_get("VERSION")?;
    let plain: RString = ruby.str_new("F");
    plain.freeze();
    ruby.gc_register_mark_object(date);
    ruby.gc_register_mark_object(big_decimal);
    ruby.gc_register_mark_object(plain);
    // Set once: the extension is loaded once.
    let _ = HOOKS.set(Hooks {
        date: date.as_raw(),
        big_decimal: big_decimal.as_raw(),
        plain: plain.as_raw(),
        jd: ffi::intern(ruby, "jd"),
        to_s: ffi::intern(ruby, "to_s"),
        exponent: ffi::intern(ruby, "exponent"),
        utc: ffi::intern(ruby, "utc"),
        utc_offset: ffi::intern(ruby, "utc_offset"),
        by_identity: ffi::intern(ruby, "compare_by_identity?"),
    });
    Ok(Route::of_version(&version))
}

/// What a conversion that calls Ruby keeps beside the builders, where
/// the code that runs after its protect finds it: on the machine stack
/// of the call that appends. A conversion calls Ruby for the values of
/// some kinds of column, and for every value of a row that is a Hash.
pub(crate) struct Trace {
    /// How many calls into Ruby the conversions of this writer have
    /// returned from; see `Calling::after`. The count is the writer's,
    /// and not this frame's: a continuation puts the frame back as it
    /// was, and must not put the count back with it.
    returns: *mut u64,
    /// The cell a call is being made for that raises of its own accord
    /// when the value is out of range, with nothing to say which value
    /// that was. `NO_COLUMN` outside of such a call.
    column: usize,
    row: usize,
    value: VALUE,
    /// What the conversion keeps of the rows that are Hashes.
    pub(crate) hashes: Hashes,
}

/// What a conversion keeps of the rows of its chunk that are Hashes: a
/// row is asked for the value of every column by the name of the column,
/// and that it has no other key is known by how many it was found to
/// have. See `rows::cell_of_hash`.
pub(crate) struct Hashes {
    /// One count for every row of the chunk: of how many columns the row
    /// was found to hold a value. They are in the writer, which made room
    /// for them before the conversion began.
    pub(crate) found: *mut u32,
    /// How many counts there are.
    pub(crate) span: usize,
    /// Whether a column is asked for by its Symbol first, and then by its
    /// String: what the last row that had one of the two had.
    pub(crate) symbols: bool,
    /// Whether a row of the chunk was a Hash.
    pub(crate) met: bool,
}

impl Trace {
    pub(crate) fn new(returns: *mut u64, hashes: Hashes) -> Self {
        Self {
            returns,
            column: NO_COLUMN,
            row: 0,
            value: ffi::NIL,
            hashes,
        }
    }

    /// Makes the trace that of a conversion of `rows` rows that is about
    /// to begin: no call is under way, no row was found to be a Hash,
    /// and nothing was found in any.
    ///
    /// SAFETY: `hashes.found` has `hashes.span` counts to write to.
    pub(crate) unsafe fn clear(&mut self, rows: usize) {
        self.column = NO_COLUMN;
        self.hashes.met = false;
        self.hashes.found.write_bytes(0, rows.min(self.hashes.span));
    }

    /// To be asked before a call into Ruby, for `after`.
    ///
    /// SAFETY, for this and the three below: GVL held and inside the
    /// protect of the conversion `this` is of, whose closure owns nothing
    /// with a destructor, or in a frame of it that a continuation brought
    /// back; the writer is alive either way, for the frame holds it.
    #[inline(always)]
    pub(crate) unsafe fn before(this: *mut Self) -> u64 {
        (*this).returns.read()
    }

    /// To be called when a call into Ruby has returned, with what
    /// `before` said, and before anything of the builders or of the
    /// writer is touched.
    ///
    /// A method can return twice: Ruby code that it runs may capture a
    /// continuation, and calling that puts this frame back on the stack
    /// as it was, however long ago. The vectors the frame was writing to
    /// may have been handed off since, or freed. So every return is
    /// counted, in the writer, and a return that finds another count
    /// than the call left is a second one: it raises, for the protect of
    /// the conversion, and `Core::convert` then tells whether the
    /// conversion is still the one under way.
    #[inline(always)]
    pub(crate) unsafe fn after(this: *mut Self, before: u64) {
        let returns = (*this).returns;
        if returns.read() != before {
            ffi::raise_runtime_error(super::REENTERED);
        }
        returns.write(before.wrapping_add(1));
    }

    /// What the Hash `hash` holds for `key`, which is a String or a
    /// Symbol that the writer keeps; `None` if it has no such key, with
    /// or without a default.
    ///
    /// The Hash compares the key with those it has, which is Ruby code
    /// where someone has redefined what a String is equal to, and so a
    /// call into Ruby like any other: it may raise, and it may return
    /// twice.
    #[inline(always)]
    pub(crate) unsafe fn lookup(this: *mut Self, hash: VALUE, key: VALUE) -> Option<VALUE> {
        let before = Self::before(this);
        let held = ffi::hash_lookup(hash, key);
        Self::after(this, before);
        held
    }

    /// Whether the Hash `hash` compares its keys by what object they
    /// are, and not by what they say: `Hash#compare_by_identity?`, asked
    /// of the Hash, for nothing that an extension may look at tells. It
    /// is a method like any other, and a subclass may have made anything
    /// of it.
    pub(crate) unsafe fn by_identity(this: *mut Self, hash: VALUE) -> bool {
        let Some(hooks) = HOOKS.get() else {
            return false;
        };
        let before = Self::before(this);
        let answer = ffi::call0_by(hash, hooks.by_identity);
        Self::after(this, before);
        answer != ffi::NIL && answer != ffi::FALSE
    }

    /// The value that the call which was under way when the protect was
    /// left raised about, as a value that is out of range; `None` if no
    /// such call was under way.
    pub(crate) fn refused(&self) -> Option<Bad> {
        (self.column != NO_COLUMN).then_some(Bad {
            row: self.row,
            column: self.column,
            what: What::Range,
            value: self.value,
        })
    }
}

/// What a reader that calls Ruby has at hand for one column.
#[derive(Clone, Copy)]
pub(super) struct Calling {
    hooks: &'static Hooks,
    trace: *mut Trace,
    column: usize,
}

impl Calling {
    /// `None` if there is nothing to call with: a conversion that was
    /// started as one that calls nothing.
    fn new(trace: *mut Trace, column: usize) -> Option<Self> {
        if trace.is_null() {
            return None;
        }
        Some(Self {
            hooks: HOOKS.get()?,
            trace,
            column,
        })
    }

    /// To be asked before a call into Ruby, for `after`; see
    /// `Trace::before`.
    ///
    /// SAFETY, for this and the three below: inside the protect of the
    /// conversion `trace` is of, or in a frame of it that a continuation
    /// brought back; the writer is alive either way, for the frame holds
    /// it.
    #[inline(always)]
    unsafe fn before(&self) -> u64 {
        Trace::before(self.trace)
    }

    /// To be called when a call into Ruby has returned, with what
    /// `before` said, and before anything of the builders is touched;
    /// see `Trace::after`.
    #[inline(always)]
    unsafe fn after(&self, before: u64) {
        Trace::after(self.trace, before);
    }

    /// Says that what is called next, for the cell of row `row` that
    /// holds `value`, raises if that value is out of range.
    #[inline(always)]
    unsafe fn mark(&self, row: usize, value: VALUE) {
        (*self.trace).row = row;
        (*self.trace).value = value;
        (*self.trace).column = self.column;
    }

    #[inline(always)]
    unsafe fn unmark(&self) {
        (*self.trace).column = NO_COLUMN;
    }
}

/// Why a value, or a row, was refused.
#[derive(Clone, Copy, Debug)]
pub(crate) enum What {
    /// `nil` for a column that is not nullable.
    Nil,
    /// A value of a class the column does not take.
    Class,
    /// A number the column's type cannot hold. Also what a time of day,
    /// a UUID and a fixed_binary column refuse a value of the right class
    /// with: an Integer that is no time of day of the column, a String
    /// that is no UUID or of another length than the column has. Which
    /// of these it was is told from the value where the message is made;
    /// see `Bad::message`, and `Reader::Unread` for why there is no
    /// variant of this enum for each.
    Range,
    /// An Integer for a float column that no float of the column is.
    Inexact,
    /// A String that is not UTF-8 text.
    Encoding,
    /// A value of more bytes than a value may have.
    TooLong,
    /// No memory for a value of this many bytes.
    NoMemory(usize),
    /// A row that is neither an Array nor a Hash.
    NotARow,
    /// A row that is a Hash, met by a conversion that runs outside of a
    /// protect and so cannot ask a Hash for anything. Never reported:
    /// the rows are converted again inside one.
    Keyed,
    /// A row that is a Hash with a key that it was not asked for: one
    /// that is no column, or a column under its String and its Symbol
    /// both.
    Keys,
    /// A row that is a Hash that compares its keys by identity.
    Identity,
    /// A row of this many values, which is not one per column.
    Arity(usize),
    /// An Array of rows, of values or of columns that was changed while
    /// it was being appended, and no longer has the slot being read.
    Changed,
    /// A column whose reader and builder do not go together. Nothing
    /// makes such a column; it is here so that nothing has to panic if
    /// something ever does.
    Mismatch,
    /// A byte of a buffer of booleans that is neither 0 nor 1.
    BooleanByte(u8),
    /// A buffer whose bytes are no longer those it had when the append
    /// began: fewer, or not a String's at all.
    Buffer,
    /// A `BigDecimal` with digits after the point that the scale of the
    /// column has no place for.
    Scale,
    /// A `BigDecimal` that is NaN or an infinity.
    NotFinite,
    /// A Time whose offset from UTC is not a whole number of seconds,
    /// for a column that stores the reading of the clock.
    Offset,
    /// An object that stands for a Time and has no `utc_offset` that is
    /// an Integer, for such a column.
    NoOffset,
    /// A value of the class the column takes whose own method did not
    /// answer as that class does: a `jd` that is no Integer, a `to_s`
    /// that is not the text of a number.
    Unreadable,
}

/// The column a `Bad` names when the fault is that of the whole row.
pub(crate) const NO_COLUMN: usize = usize::MAX;

/// A value that was refused, as plain data: nothing is raised where the
/// values are converted, which may be inside a protect.
///
/// `value` is what was refused. It is a raw VALUE in a struct that lives
/// on the machine stack of the call that appends, which keeps it alive
/// and in place until the message is made.
#[derive(Clone, Copy)]
pub(crate) struct Bad {
    /// The row, counted from the first row of the chunk being converted.
    pub(crate) row: usize,
    pub(crate) column: usize,
    pub(crate) what: What,
    pub(crate) value: VALUE,
}

/// Where the cells of the rows being converted come from: an Array of
/// rows, one row, or an Array of columns.
pub(crate) trait Source {
    /// The cell of row `row`, counted from the first row of the chunk, in
    /// column `column`; or why there is none, and the value at fault.
    ///
    /// The Arrays are looked at anew for every cell: no pointer into one
    /// is kept across a call that could run Ruby code, and an Array that
    /// has shrunk meanwhile reads as a fault, not as memory.
    ///
    /// `trace` is that of the conversion, or null for one that runs
    /// outside of a protect: a source that has to call Ruby for a cell
    /// has none to give then, and says so.
    ///
    /// SAFETY: GVL held; with a `trace`, inside the protect of the
    /// conversion it is of.
    unsafe fn cell(
        &self,
        row: usize,
        column: usize,
        trace: *mut Trace,
    ) -> Result<VALUE, (What, VALUE)>;

    /// What is wrong with a row as a whole that reading its cells one at
    /// a time does not tell: asked once every column has converted the
    /// first `rows` rows, about those, and about row `refused` after
    /// them if a value of it was refused, for what is wrong with a row
    /// comes before what is wrong with one of its values. The first such
    /// row, why, and the value at fault.
    ///
    /// SAFETY: as for `cell`.
    #[inline(always)]
    unsafe fn misshapen(
        &self,
        _rows: usize,
        _refused: Option<usize>,
        _trace: *mut Trace,
    ) -> Option<(usize, What, VALUE)> {
        None
    }

    /// The values of column `column` as packed bytes, if that is how the
    /// column was given: it then has no cells, and its rows are copied
    /// from here.
    ///
    /// SAFETY: GVL held.
    #[inline(always)]
    unsafe fn packed(&self, _column: usize) -> Option<Packed> {
        None
    }
}

/// A column that was given as a `Parket::Buffer`: its two Strings, and
/// the first of its rows that the chunk being converted starts with.
///
/// The Strings are raw VALUEs in a struct on the machine stack of the
/// call that appends, read from an Array that holds them for the length
/// of the call. Where their bytes are is looked up at each copy.
#[derive(Clone, Copy)]
pub(crate) struct Packed {
    /// The values: `Parket::Buffer#to_s`.
    pub(crate) data: VALUE,
    /// The validity bitmap, or `nil`: `Parket::Buffer#validity`.
    pub(crate) validity: VALUE,
    pub(crate) start: usize,
}

/// How the values of a column are read: one per kind of column the
/// writer takes values for.
#[derive(Clone, Copy)]
pub(crate) enum Reader {
    Boolean,
    /// An Integer from `low` to `high`, kept in 32 bits. For uint32 these
    /// are the bits of the unsigned value, as Parquet stores it.
    Int32 {
        low: i64,
        high: i64,
    },
    Int64,
    /// An Integer from 0 to 2^64 - 1, kept as the bits of it.
    UInt64,
    Float32,
    Float64,
    String,
    Binary,
    /// A `Date`, by its day number.
    Date,
    /// A Time, or an object whose `utc` returns one: the instant in
    /// `unit`s since the epoch if the column is one of instants (`utc`),
    /// and else what the clock of the value reads, counted as if that
    /// were UTC.
    Timestamp {
        unit: Unit,
        utc: bool,
    },
    /// A `BigDecimal` or an Integer, as the integer it is at `scale`
    /// digits after the point, of at most `precision` digits.
    Decimal {
        precision: u8,
        scale: i8,
        route: Route,
    },
    /// No value is read for the column by `fill`: it is a time of day,
    /// a UUID or a fixed_binary column, whose values `sized` reads, by
    /// the kind of the column.
    ///
    /// These three have no variants of their own, and `What` none for
    /// what they refuse, and `fill` still has the arm for this variant
    /// that it had when the writer took no value for such a column. That
    /// is on purpose. `fill` is made part of the function that converts a
    /// chunk, and how the loops of that function come out depends on all
    /// that is in it and on the types it handles: a variant more here, or
    /// that arm gone, and the loops of the other columns were compiled
    /// another way, 2 to 12% slower for one kind of file or another; see
    /// `rows::convert_columns`, which has the measurements. As it is, the
    /// function that converts a file without such a column is the one
    /// that converted it before there were any: the same code, by its
    /// size and by the instructions it runs.
    Unread,
}

impl Reader {
    /// The reader of a column of `kind`. `route` is how a `BigDecimal`
    /// is read.
    pub(crate) fn of(kind: Kind, route: Route) -> Self {
        let within = |low: i64, high: i64| Self::Int32 { low, high };
        match kind {
            Kind::Boolean => Self::Boolean,
            Kind::Int8 => within(i64::from(i8::MIN), i64::from(i8::MAX)),
            Kind::Int16 => within(i64::from(i16::MIN), i64::from(i16::MAX)),
            Kind::Int32 => within(i64::from(i32::MIN), i64::from(i32::MAX)),
            Kind::UInt8 => within(0, i64::from(u8::MAX)),
            Kind::UInt16 => within(0, i64::from(u16::MAX)),
            Kind::UInt32 => within(0, i64::from(u32::MAX)),
            Kind::Int64 => Self::Int64,
            Kind::UInt64 => Self::UInt64,
            Kind::Float32 => Self::Float32,
            Kind::Float64 => Self::Float64,
            Kind::String => Self::String,
            Kind::Binary => Self::Binary,
            Kind::Date => Self::Date,
            Kind::Timestamp { unit, utc } => Self::Timestamp { unit, utc },
            Kind::Decimal { precision, scale } => Self::Decimal {
                precision,
                scale,
                route,
            },
            Kind::Time(_) | Kind::Uuid | Kind::FixedBinary(_) => Self::Unread,
        }
    }

    /// Whether reading a value may call Ruby: a method of the value, or
    /// a function of Ruby's that raises. The rows of a file with such a
    /// column are converted inside a protect.
    pub(crate) fn calls_ruby(self) -> bool {
        matches!(
            self,
            Self::Date | Self::Timestamp { .. } | Self::Decimal { .. }
        )
    }

    /// What the column takes, for the message about a value of another
    /// class. `kind` is the kind of the column, which says it for a
    /// column that `sized` reads.
    fn expected(self, kind: Kind) -> &'static str {
        match self {
            Self::Boolean => "true or false",
            Self::Int32 { .. } | Self::Int64 | Self::UInt64 => "an Integer",
            Self::Float32 | Self::Float64 => "a Float or an Integer",
            Self::String => "a String or a Symbol",
            Self::Binary => "a String",
            Self::Date => "a Date",
            Self::Timestamp { .. } => "a Time",
            Self::Decimal { .. } => "a BigDecimal or an Integer",
            Self::Unread => match kind {
                Kind::Time(_) => "an Integer, the nanoseconds since midnight",
                Kind::Uuid => "a String, the 36 characters of a UUID",
                _ => "a String",
            },
        }
    }

    /// What to do about a value of another class than the column takes,
    /// where that is known: text to follow "expected ..., got ...".
    /// `class` is the name of the class of `value`.
    ///
    /// SAFETY: `value` is an immediate or an object that is alive.
    unsafe fn advice(self, kind: Kind, value: VALUE, class: &str) -> &'static str {
        // An ActiveSupport::TimeWithZone is no Time to the extension,
        // and is one to whoever reads the message.
        let time = ffi::is_time(value) || class == "ActiveSupport::TimeWithZone";
        let date = HOOKS
            .get()
            .is_some_and(|hooks| ffi::is_kind_of(value, hooks.date));
        let number = ffi::fixnum_value(value).is_some()
            || ffi::is_bignum(value)
            || ffi::float_value(value).is_some();
        match self {
            Self::Date if time => "; which zone's day? call to_date",
            Self::Date if ffi::is_string(value) => "; parse it first, as in Date.iso8601(text)",
            Self::Timestamp { .. } if date && class == "DateTime" => {
                "; a DateTime is not a Time: call to_time"
            }
            Self::Timestamp { .. } if date => "; a Date has no time of day: call to_time",
            Self::Timestamp { .. } if number => {
                "; a number has no unit: make a Time of it, as in Time.at(seconds)"
            }
            Self::Timestamp { .. } if ffi::is_string(value) => {
                "; parse it first, as in Time.iso8601(text)"
            }
            Self::Decimal { .. } if ffi::float_value(value).is_some() => {
                "; a Float is not exact: use BigDecimal"
            }
            Self::Decimal { .. } if ffi::is_string(value) => {
                "; make a number of it first, as in BigDecimal(text)"
            }
            Self::Unread if time && matches!(kind, Kind::Time(_)) => {
                "; a Time is an instant, and a time of day is what its clock reads: the \
                 nanoseconds since its midnight"
            }
            _ => "",
        }
    }

    /// What the column holds, for the message about a value that is out
    /// of its range; `None` for a column whose type says it all.
    fn holds(self) -> Option<&'static str> {
        match self {
            Self::Date => Some("the days within 2**31 of 1970-01-01"),
            Self::Timestamp {
                unit: Unit::Nano, ..
            } => Some("1677-09-21 to 2262-04-11"),
            Self::Timestamp {
                unit: Unit::Micro, ..
            } => Some("the 292,277 years either side of 1970"),
            Self::Timestamp {
                unit: Unit::Milli, ..
            } => Some("the 292 million years either side of 1970"),
            _ => None,
        }
    }
}

/// How far a column got with the rows it was asked to convert.
#[derive(Clone, Copy)]
pub(crate) struct Filled {
    /// The rows that were converted, from the first of the chunk.
    pub(crate) rows: usize,
    /// Whether the last of them brought the bytes of the column to the
    /// size at which a hand-off is due; the rows after it were left.
    pub(crate) full: bool,
}

/// Converts the cells of column `column` in the first `rows` rows of
/// `source` and appends them to `builder`: one loop for the kind of the
/// column. On a refused value the builder holds the rows before it.
///
/// It neither panics nor owns anything with a destructor, and so may run
/// inside a protect: the room for fixed-width values and for validity
/// was made by `ColumnBuilder::reserve`, and the bytes of strings are
/// asked for in a way that can be refused.
///
/// A reader that calls Ruby (`Reader::calls_ruby`) has to run inside a
/// protect, with `trace` the one of the conversion: what it calls may
/// raise, and what it calls is told to `trace`. For the other readers
/// `trace` may be null.
///
/// `SIZED` says which of the two functions that convert a chunk this one
/// is made part of, and nothing else: it is not looked at here. Each of
/// the two has a copy of its own, and so each copy has the one caller
/// that the compiler makes it part of; see `rows::convert_columns`.
///
/// SAFETY: GVL held; `ColumnBuilder::reserve` was called for `rows` rows
/// since anything was appended.
pub(crate) unsafe fn fill<S: Source, const SIZED: bool>(
    reader: Reader,
    builder: &mut ColumnBuilder,
    source: &S,
    column: usize,
    rows: usize,
    column_bytes: usize,
    trace: *mut Trace,
) -> Result<Filled, Bad> {
    let validity = &mut builder.validity;
    let nulls = &mut builder.nulls;
    let mismatch = Bad {
        row: 0,
        column,
        what: What::Mismatch,
        value: ffi::NIL,
    };
    match (reader, &mut builder.values) {
        (Reader::Boolean, Values::Bool(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| num::boolean(value),
        ),
        (Reader::Int32 { low, high }, Values::I32(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| num::int32(value, low, high),
        ),
        (Reader::Int64, Values::I64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| num::int64(value),
        ),
        (Reader::UInt64, Values::I64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| num::uint64(value),
        ),
        (Reader::Float32, Values::F32(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0.0,
            |value, _| num::float32(value),
        ),
        (Reader::Float64, Values::F64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0.0,
            |value, _| num::float64(value),
        ),
        (Reader::String, Values::Bytes { offsets, data }) => bytes::fill(
            offsets,
            data,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            column_bytes,
            true,
        ),
        (Reader::Binary, Values::Bytes { offsets, data }) => bytes::fill(
            offsets,
            data,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            column_bytes,
            false,
        ),
        (Reader::Date, Values::I32(values)) => {
            let Some(calling) = Calling::new(trace, column) else {
                return Err(mismatch);
            };
            fixed(
                values,
                validity,
                nulls,
                source,
                column,
                rows,
                trace,
                0,
                |value, _| temporal::date(&calling, value),
            )
        }
        (Reader::Timestamp { unit, utc }, Values::I64(values)) => {
            let Some(calling) = Calling::new(trace, column) else {
                return Err(mismatch);
            };
            // One loop per unit, each with its factors as constants.
            match unit {
                Unit::Milli => fixed(
                    values,
                    validity,
                    nulls,
                    source,
                    column,
                    rows,
                    trace,
                    0,
                    |value, row| temporal::timestamp(&calling, value, row, Unit::Milli, utc),
                ),
                Unit::Micro => fixed(
                    values,
                    validity,
                    nulls,
                    source,
                    column,
                    rows,
                    trace,
                    0,
                    |value, row| temporal::timestamp(&calling, value, row, Unit::Micro, utc),
                ),
                Unit::Nano => fixed(
                    values,
                    validity,
                    nulls,
                    source,
                    column,
                    rows,
                    trace,
                    0,
                    |value, row| temporal::timestamp(&calling, value, row, Unit::Nano, utc),
                ),
            }
        }
        // A decimal of up to nine digits is below 2^31, and one of up to
        // eighteen below 2^63: what `decimal::read` returns for such a
        // column fits its vector, and is looked at all the same.
        (
            Reader::Decimal {
                precision,
                scale,
                route,
            },
            Values::I32(values),
        ) => {
            let Some(calling) = Calling::new(trace, column) else {
                return Err(mismatch);
            };
            fixed(
                values,
                validity,
                nulls,
                source,
                column,
                rows,
                trace,
                0,
                |value, _| {
                    decimal::read(&calling, value, precision, scale, route)
                        .and_then(|unscaled| i32::try_from(unscaled).map_err(|_| What::Range))
                },
            )
        }
        (
            Reader::Decimal {
                precision,
                scale,
                route,
            },
            Values::I64(values),
        ) => {
            let Some(calling) = Calling::new(trace, column) else {
                return Err(mismatch);
            };
            fixed(
                values,
                validity,
                nulls,
                source,
                column,
                rows,
                trace,
                0,
                |value, _| {
                    decimal::read(&calling, value, precision, scale, route)
                        .and_then(|unscaled| i64::try_from(unscaled).map_err(|_| What::Range))
                },
            )
        }
        (
            Reader::Decimal {
                precision,
                scale,
                route,
            },
            Values::I128(values),
        ) => {
            let Some(calling) = Calling::new(trace, column) else {
                return Err(mismatch);
            };
            fixed(
                values,
                validity,
                nulls,
                source,
                column,
                rows,
                trace,
                0,
                |value, _| decimal::read(&calling, value, precision, scale, route),
            )
        }
        // Not reached: a column that `sized` reads is given to `sized`.
        // The arm is what it was when no value was taken for such a
        // column, and refused the first cell as one of a class the column
        // does not take. It stays as it is: see `Reader::Unread`.
        (Reader::Unread, _) => Err(match source.cell(0, column, trace) {
            Ok(cell) => Bad {
                row: 0,
                column,
                what: What::Class,
                value: cell,
            },
            Err((what, value)) => Bad {
                row: 0,
                column: NO_COLUMN,
                what,
                value,
            },
        }),
        _ => Err(mismatch),
    }
}

impl Reader {
    /// Whether the values of the column are read by `sized`, and not by
    /// `fill`.
    #[inline(always)]
    pub(crate) fn is_sized(self) -> bool {
        matches!(self, Self::Unread)
    }
}

/// `fill` for a column of times of day, of UUIDs or of fixed_binary
/// values, by the `kind` of the column: the columns whose reader
/// `is_sized`.
///
/// Not a part of `fill`, and not called from it: only the function that
/// converts a chunk of a file with such a column calls it; see
/// `rows::convert_columns`. What it refuses is `What::Range` for every
/// value of the right class, whatever is wrong with it; see there.
///
/// SAFETY: as for `fill`.
#[inline(never)]
pub(crate) unsafe fn sized<S: Source>(
    kind: Kind,
    builder: &mut ColumnBuilder,
    source: &S,
    column: usize,
    rows: usize,
    column_bytes: usize,
    trace: *mut Trace,
) -> Result<Filled, Bad> {
    let validity = &mut builder.validity;
    let nulls = &mut builder.nulls;
    match (kind, &mut builder.values) {
        // One loop per unit, as for a timestamp. A time of day in
        // milliseconds is below 2^31, and is looked at all the same.
        (Kind::Time(Unit::Milli), Values::I32(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| {
                temporal::time(value, temporal::NANOS_PER_MILLI)
                    .and_then(|count| i32::try_from(count).map_err(|_| What::Range))
            },
        ),
        (Kind::Time(Unit::Micro), Values::I64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| temporal::time(value, temporal::NANOS_PER_MICRO),
        ),
        (Kind::Time(Unit::Nano), Values::I64(values)) => fixed(
            values,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            0,
            |value, _| temporal::time(value, 1),
        ),
        (Kind::Uuid, Values::Fixed { width, data }) => bytes::fill_fixed(
            data,
            *width,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            column_bytes,
            true,
        ),
        (Kind::FixedBinary(_), Values::Fixed { width, data }) => bytes::fill_fixed(
            data,
            *width,
            validity,
            nulls,
            source,
            column,
            rows,
            trace,
            column_bytes,
            false,
        ),
        _ => Err(Bad {
            row: 0,
            column,
            what: What::Mismatch,
            value: ffi::NIL,
        }),
    }
}

/// The loop of a column of fixed-width values: `read` is the reader of
/// one cell, which is also told its row, and `null` what a null is
/// stored as.
///
/// A reader that calls Ruby may not come back: what it called raised,
/// and the loop is left for the protect it runs in. The vector then has
/// the length it had, and holds none of the rows of this call.
///
/// The values go where the vector has room and the vector is told its
/// new length afterwards, so that nothing in the loop can grow it.
///
/// A nil is found by a test of its own, before the reader, which the
/// processor guesses wrong for a column with nils scattered through it:
/// three numeric columns took 11.4 ns per row with a fifth of the cells
/// nil at random, against 7.8 ns without. A loop that reads every cell
/// as "a value held the common way, or nil" and chooses between the two
/// without a jump was tried, and was slower for both: 13.7 and 9.6 ns.
///
/// SAFETY: as for `fill`.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn fixed<T: Copy, S: Source>(
    values: &mut Vec<T>,
    validity: &mut Option<Vec<u8>>,
    nulls: &mut usize,
    source: &S,
    column: usize,
    rows: usize,
    trace: *mut Trace,
    null: T,
    read: impl Fn(VALUE, usize) -> Result<T, What>,
) -> Result<Filled, Bad> {
    let start = values.len();
    let roomy = values.capacity() - start >= rows
        && validity
            .as_ref()
            .is_none_or(|marks| marks.len() == start && marks.capacity() - start >= rows);
    if !roomy {
        return Err(Bad {
            row: 0,
            column,
            what: What::Mismatch,
            value: ffi::NIL,
        });
    }
    let target = values.as_mut_ptr().add(start);
    let marks = validity.as_mut().map(|marks| marks.as_mut_ptr().add(start));
    let mut refused = None;
    let mut absent = 0;
    let mut done = 0;
    while done < rows {
        let (value, valid) = match source.cell(done, column, trace) {
            Ok(cell) if cell == ffi::NIL => {
                if marks.is_none() {
                    refused = Some((column, What::Nil, cell));
                    break;
                }
                absent += 1;
                (null, 0)
            }
            Ok(cell) => match read(cell, done) {
                Ok(value) => (value, 1),
                Err(what) => {
                    refused = Some((column, what, cell));
                    break;
                }
            },
            Err((what, value)) => {
                refused = Some((NO_COLUMN, what, value));
                break;
            }
        };
        target.add(done).write(value);
        if let Some(marks) = marks {
            marks.add(done).write(valid);
        }
        done += 1;
    }
    values.set_len(start + done);
    if let Some(marks) = validity {
        marks.set_len(start + done);
    }
    *nulls += absent;
    match refused {
        None => Ok(Filled {
            rows: done,
            full: false,
        }),
        Some((column, what, value)) => Err(Bad {
            row: done,
            column,
            what,
            value,
        }),
    }
}

/// The most characters of a number that a message quotes.
pub(super) const QUOTED_DIGITS: usize = 40;

/// `number` as a message quotes it: all of it, or its first characters
/// and how many digits it has.
fn quoted(number: &str) -> String {
    if number.len() <= QUOTED_DIGITS {
        return number.to_owned();
    }
    let digits = number.bytes().filter(u8::is_ascii_digit).count();
    let shown: String = number.chars().take(QUOTED_DIGITS).collect();
    format!("{shown}… ({digits} digits)")
}

/// The most bytes a single value may have.
pub(crate) const MOST_VALUE_BYTES: usize = 1 << 30;

/// What the message of a value that was refused quotes of it where it
/// is a `BigDecimal`; see `Bad::numeral`.
pub(crate) struct Quoted(Option<decimal::Numeral>);

impl Bad {
    /// The error of what is not a fault of the value, and so no
    /// `Parket::RowError`: no memory for it. `None` for every other.
    pub(crate) fn plain(&self, ruby: &Ruby) -> Option<Error> {
        match self.what {
            What::NoMemory(bytes) => Some(Error::new(
                ruby.exception_no_mem_error(),
                format!("failed to allocate {bytes} bytes for a value"),
            )),
            _ => None,
        }
    }

    /// What the message of this value quotes of it if a decimal column,
    /// which `reader` is then the reader of, refused it: the `to_s` of a
    /// `BigDecimal`, which is how such a column reads one.
    ///
    /// This is the one call for a message that runs Ruby code, and it is
    /// made first, by itself, with nothing in hand that would have to be
    /// freed: a call into Ruby may return twice. The caller asks whether
    /// it is still the frame under way when this returns.
    pub(crate) fn numeral(&self, ruby: &Ruby, reader: Option<Reader>) -> Quoted {
        Quoted(match reader {
            Some(Reader::Decimal { .. }) => decimal::numeral(ruby, self.value),
            _ => None,
        })
    }

    /// What the exception for this value is to be: its class, a
    /// TypeError, RangeError, EncodingError or ArgumentError, its
    /// message, and the row of the file the value is in.
    ///
    /// `first` is the row of the file that row 0 of the chunk is, `width`
    /// the number of columns, `column` what is known of the column at
    /// fault, and `numeral` what `numeral` said.
    ///
    /// The message is made of what Rust knows of the value: the name of
    /// its class, and its digits if it is a number. No method of the
    /// value is called here, and nothing that is made here is left when
    /// this returns but the message: the exception is made of it by
    /// `error::row_error`, by a call into Ruby.
    pub(crate) fn message(
        &self,
        ruby: &Ruby,
        numeral: Quoted,
        first: u64,
        width: usize,
        column: Option<(&ColumnSpec, Reader)>,
    ) -> (ExceptionClass, String, u64) {
        let row = first.saturating_add(self.row as u64);
        let numeral = numeral.0;
        let described = ffi::describe(ruby, self.value);
        // The value as what it is ("Integer 300", "String"), and as the
        // number it is ("300").
        let (got, number) = match (&numeral, &described.number, described.digits) {
            (Some(numeral), _, _) => (
                format!("{} {}", described.class, numeral.text),
                numeral.text.clone(),
            ),
            (None, Some(number), _) => {
                let number = quoted(number);
                (format!("{} {number}", described.class), number)
            }
            (None, None, Some(digits)) => (
                format!("{} of about {digits} digits", described.class),
                format!("an Integer of about {digits} digits"),
            ),
            (None, None, None) => (described.class.clone(), described.class.clone()),
        };
        let Some((spec, reader)) = column else {
            let (class, what) = match self.what {
                What::Arity(values) => (
                    ruby.exception_arg_error(),
                    format!("{values} values for {width} columns"),
                ),
                What::NotARow => (
                    ruby.exception_type_error(),
                    format!(
                        "expected an Array of {width} values or a Hash keyed by column name, got \
                         {got}"
                    ),
                ),
                // What `rows::keys_error` says more of, for the caller
                // that has the names of the columns.
                What::Keys | What::Identity | What::Keyed => (
                    ruby.exception_arg_error(),
                    "the Hash it was read from has keys that are not its columns".to_owned(),
                ),
                _ => (
                    ruby.exception_arg_error(),
                    "the Array it was read from was changed during the append".to_owned(),
                ),
            };
            return (class, format!("row {row}: {what}"), row);
        };
        let kind = spec.kind;
        let (class, what) = match self.what {
            What::Nil => (
                ruby.exception_type_error(),
                "nil in a column that is not nullable".to_owned(),
            ),
            What::Class => (
                ruby.exception_type_error(),
                format!(
                    "expected {}, got {got}{}",
                    reader.expected(kind),
                    // SAFETY: the value is on the caller's stack, and alive.
                    unsafe { reader.advice(kind, self.value, &described.class) }
                ),
            ),
            What::Range => (
                ruby.exception_range_error(),
                match (reader.holds(), kind) {
                    (Some(holds), _) => format!(
                        "this {} is out of range for {kind}, which holds {holds}",
                        described.class
                    ),
                    (None, Kind::Time(unit)) => temporal::not_a_time(self.value, unit, kind, &number),
                    (None, Kind::Uuid) => bytes::not_uuid(ruby, self.value),
                    (None, Kind::FixedBinary(width)) => format!(
                        "a String of {} bytes, and every value of {kind} has {width}",
                        bytes::length(self.value)
                    ),
                    (None, _) => format!("{number} is out of range for {kind}"),
                },
            ),
            What::Scale => {
                let scale = match reader {
                    Reader::Decimal { scale, .. } => scale,
                    _ => 0,
                };
                (
                    ruby.exception_range_error(),
                    match &numeral {
                        Some(numeral) => format!(
                            "{number} has {} fractional digits and the column keeps {scale}",
                            numeral.fraction
                        ),
                        None => format!(
                            "{number} has more fractional digits than the column keeps, {scale}"
                        ),
                    },
                )
            }
            What::NotFinite => (
                ruby.exception_range_error(),
                format!("{number} is not a finite number"),
            ),
            What::Offset => (
                ruby.exception_range_error(),
                format!(
                    "this {} has an offset from UTC that is not a whole number of seconds; \
                     {kind} stores the wall-clock reading of a value, its instant plus its offset",
                    described.class
                ),
            ),
            What::NoOffset => (
                ruby.exception_type_error(),
                format!(
                    "expected a Time, got {got} without a utc_offset that is an Integer; {kind} \
                     stores the wall-clock reading of a value, its instant plus its offset"
                ),
            ),
            What::Unreadable => (
                ruby.exception_type_error(),
                match reader {
                    Reader::Date => format!("a {} whose jd is not an Integer", described.class),
                    _ => format!(
                        "a {} whose to_s or exponent does not answer as a BigDecimal's does",
                        described.class
                    ),
                },
            ),
            What::Inexact => (
                ruby.exception_range_error(),
                format!(
                    "{number} cannot be stored exactly: {kind} holds every Integer up to 2**{}",
                    if matches!(reader, Reader::Float32) {
                        num::FLOAT32_DIGITS
                    } else {
                        num::FLOAT64_DIGITS
                    }
                ),
            ),
            What::Encoding => (
                ruby.exception_encoding_error(),
                bytes::not_text(ruby, self.value),
            ),
            What::TooLong => (
                ruby.exception_range_error(),
                format!(
                    "a value of {} bytes, and the most a value can have is {MOST_VALUE_BYTES}",
                    bytes::length(self.value)
                ),
            ),
            // Not reached: `plain` has made the error of it.
            What::NoMemory(bytes) => (
                ruby.exception_no_mem_error(),
                format!("failed to allocate {bytes} bytes for a value"),
            ),
            What::BooleanByte(byte) => (
                ruby.exception_range_error(),
                format!("a byte of {byte} in a buffer of booleans, which holds 0 for false and 1 for true"),
            ),
            What::Buffer => (
                ruby.exception_arg_error(),
                "the buffer it was read from was changed during the append".to_owned(),
            ),
            What::NotARow
            | What::Arity(_)
            | What::Changed
            | What::Mismatch
            | What::Keyed
            | What::Keys
            | What::Identity => (
                ruby.exception_arg_error(),
                "the Array it was read from was changed during the append".to_owned(),
            ),
        };
        let message = format!(
            "row {row}, column {:?} ({}): {what}",
            spec.name,
            spec.type_text()
        );
        (class, message, row)
    }
}
