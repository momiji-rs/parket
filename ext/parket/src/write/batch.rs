//! `Writer#append_batch`: whole columns, each an Array of values or a
//! `Parket::Buffer` of them packed.

use std::{
    ptr,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use magnus::{
    function,
    prelude::*,
    rb_sys::{protect, AsRawValue},
    Error, RClass, RHash, RModule, RString, Ruby, TryConvert, Value,
};

use crate::ffi::{self, Bytes, Slots, VALUE};

use crate::error::ScanError;

use super::{
    cell::{Bad, Filled, Packed, Source, Trace, What},
    column::{ColumnBuilder, NoMemory, Values},
    rows::{append, no_memory, Converted},
    schema::{Kind, Unit},
    Call, Column, Core, Fault, Stretched,
};

/// What the elements of a `Parket::Buffer` are: `Parket::Buffer#type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Element {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
}

const ELEMENTS: [Element; 10] = [
    Element::Int8,
    Element::Int16,
    Element::Int32,
    Element::Int64,
    Element::UInt8,
    Element::UInt16,
    Element::UInt32,
    Element::UInt64,
    Element::Float32,
    Element::Float64,
];

impl Element {
    /// What a column of `kind` is packed as: what `Column#to_buffer`
    /// gives for such a column of a file, and what the writer takes for
    /// it. `None` for a kind that has no packed form.
    pub(crate) fn of(kind: Kind) -> Option<Self> {
        Some(match kind {
            // A byte each, 0 or 1.
            Kind::Boolean | Kind::UInt8 => Self::UInt8,
            Kind::Int8 => Self::Int8,
            Kind::Int16 => Self::Int16,
            // Days since 1970-01-01, and milliseconds since midnight.
            Kind::Int32 | Kind::Date | Kind::Time(Unit::Milli) => Self::Int32,
            // In the unit of the column, since midnight or since
            // 1970-01-01 00:00:00.
            Kind::Int64 | Kind::Time(Unit::Micro | Unit::Nano) | Kind::Timestamp { .. } => {
                Self::Int64
            }
            Kind::UInt16 => Self::UInt16,
            Kind::UInt32 => Self::UInt32,
            Kind::UInt64 => Self::UInt64,
            Kind::Float32 => Self::Float32,
            Kind::Float64 => Self::Float64,
            Kind::String
            | Kind::Binary
            | Kind::Decimal { .. }
            | Kind::Uuid
            | Kind::FixedBinary(_) => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Int8 => "int8",
            Self::Int16 => "int16",
            Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::UInt8 => "uint8",
            Self::UInt16 => "uint16",
            Self::UInt32 => "uint32",
            Self::UInt64 => "uint64",
            Self::Float32 => "float32",
            Self::Float64 => "float64",
        }
    }

    /// The bytes of one element.
    fn width(self) -> usize {
        match self {
            Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 => 8,
        }
    }

    /// The element type that the Symbol `name` names, if it names one.
    ///
    /// SAFETY: GVL held; `name` is an immediate or an object that is alive.
    unsafe fn named(name: VALUE) -> Option<Self> {
        if !ffi::is_symbol(name) {
            return None;
        }
        let text = Bytes::of(ffi::symbol_string(name));
        ELEMENTS
            .into_iter()
            .find(|element| text.equals(element.name()))
    }
}

/// The rows of an Array of columns, from row `start` on.
struct Columns {
    /// The Array: one slot per column, or `stride` of them.
    columns: VALUE,
    /// 1 for the Array the caller gave, whose columns are all Arrays, and
    /// `SLOTS` for the one `gather` made, where a column may be packed.
    stride: usize,
    start: usize,
}

impl Source for Columns {
    #[inline(always)]
    unsafe fn cell(
        &self,
        row: usize,
        column: usize,
        _trace: *mut Trace,
    ) -> Result<VALUE, (What, VALUE)> {
        // SAFETY: `columns` was seen to be an Array when the append
        // began, and an object does not become anything else. What it
        // holds may have been replaced since, and is looked at again.
        let Some(values) = Slots::of(self.columns).get(column.wrapping_mul(self.stride)) else {
            return Err((What::Changed, self.columns));
        };
        if !ffi::is_array(values) {
            return Err((What::Changed, values));
        }
        Slots::of(values)
            .get(self.start.wrapping_add(row))
            .ok_or((What::Changed, values))
    }

    #[inline(always)]
    unsafe fn packed(&self, column: usize) -> Option<Packed> {
        if self.stride == 1 {
            return None;
        }
        // SAFETY: as in `cell`. This Array is `gather`'s own: nothing but
        // this module puts anything in it, and a String in the first
        // slot of a column is the bytes of a buffer.
        let slots = Slots::of(self.columns);
        let data = slots.get(column.wrapping_mul(self.stride))?;
        if !ffi::is_string(data) {
            return None;
        }
        Some(Packed {
            data,
            validity: slots
                .get(column.wrapping_mul(self.stride).wrapping_add(1))
                .unwrap_or(ffi::NIL),
            start: self.start,
        })
    }
}

/// How many column names a message lists.
const NAMES_IN_ERROR: usize = 20;

/// `Parket::Buffer`, looked up when the first column that is no Array is
/// appended: the class is defined by `lib/parket/buffer.rb`, which is
/// loaded after the extension. Once found it is kept for good, as a raw
/// VALUE that the GC was told never to free or move.
static BUFFER_CLASS: AtomicUsize = AtomicUsize::new(0);

fn buffer_class(ruby: &Ruby) -> Result<VALUE, Error> {
    let known = BUFFER_CLASS.load(Ordering::Relaxed);
    if known != 0 {
        return Ok(known as VALUE);
    }
    let class: RClass = ruby
        .class_object()
        .const_get::<_, RModule>("Parket")?
        .const_get("Buffer")?;
    ruby.gc_register_mark_object(class);
    BUFFER_CLASS.store(class.as_raw() as usize, Ordering::Relaxed);
    Ok(class.as_raw())
}

/// What a column of a batch was given as, in plain data.
#[derive(Clone, Copy)]
enum Given {
    /// An Array of this many values.
    Cells(usize),
    /// A `Parket::Buffer`, and what it holds; a `None` is something that
    /// is not what a buffer has there.
    Packed {
        element: Option<Element>,
        /// How many elements it says it has.
        size: Option<usize>,
        /// The bytes of its values.
        bytes: Option<usize>,
        /// The bytes of its validity; `Some(None)` if it has none.
        marks: Option<Option<usize>>,
        /// Whether it says which column of a file it is of.
        field: bool,
    },
    /// Neither.
    Other,
}

/// What an append of a batch keeps for as long as it lasts: what its
/// columns were given as, and, of a batch that is appended with the GVL
/// released, where their bytes are and how far the append has got.
///
/// It is in the writer, and not in the frames of the append. Those
/// frames call Ruby, and Ruby may return from a call twice: a
/// continuation puts the frames it was captured in back on the stack as
/// they were, and a frame that came back finds that the writer has gone
/// on without it, raises, and is unwound. Had it owned a vector, the
/// vector would be freed once for each time the frame returns. What is
/// here is freed with the writer, and read by the frame that is under
/// way and by no other; see `Call`.
#[derive(Default)]
pub(super) struct Scratch {
    /// One for every column, by `gather`.
    givens: Vec<Given>,
    /// One for every column, by `pin`.
    spans: Vec<Span>,
    /// The rows of the batch, and how many of them are appended.
    total: usize,
    done: usize,
    /// What the sink or the encoder failed with while the batch was
    /// appended with the GVL released, until the thread that appends
    /// has the GVL again and takes it to raise it.
    fault: Option<Fault>,
    /// Whether an append with the GVL released is under way: from when
    /// it begins until it is over, by its last row, by an error or by an
    /// interrupt. It still is when the frame that made it is gone, which
    /// is how a frame that a continuation brought back, or the next
    /// call, learns that it was left in the middle of its batch.
    under_way: bool,
}

impl Scratch {
    pub(super) fn under_way(&self) -> bool {
        self.under_way
    }

    /// Says that the append with the GVL released is over; see
    /// `under_way`.
    pub(super) fn over(&mut self) {
        self.under_way = false;
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.givens.capacity() * size_of::<Given>() + self.spans.capacity() * size_of::<Span>()
    }
}

/// The slots a column takes in the Array `gather` makes: an Array of
/// values or the String of packed ones, then the validity of a buffer,
/// then its field.
const SLOTS: usize = 3;

/// `writer.append_batch(columns)`: what `Reader#each_batch` yields, a
/// Hash of column name to column or an Array of columns in the order of
/// the schema. A column is an Array of values, or the `Parket::Buffer`
/// that `Column#to_buffer` returns.
pub(super) fn append_batch(ruby: &Ruby, call: &mut Call<'_>, columns: VALUE) -> Result<(), Error> {
    let width = call.core().width();
    // SAFETY, here and below: `columns` is an argument of the method that
    // is running, and what is read from it is used before the next call
    // into Ruby.
    let table = if unsafe { ffi::is_hash(columns) } {
        by_name(ruby, call, columns)?
    } else if unsafe { ffi::is_array(columns) } {
        columns
    } else {
        let got = ffi::describe(ruby, columns).class;
        return Err(Error::new(
            ruby.exception_type_error(),
            format!(
                "append_batch takes a Hash of column name to column or an Array of columns, \
                 got {got}"
            ),
        ));
    };
    let given = unsafe { Slots::of(table) }.len();
    if given != width {
        return Err(Error::new(
            ruby.exception_arg_error(),
            format!("{given} columns for a schema of {width}"),
        ));
    }
    let arrays = (0..width).all(|index| {
        let values = unsafe { Slots::of(table).get(index) }.unwrap_or(ffi::NIL);
        unsafe { ffi::is_array(values) }
    });
    // Columns that are all Arrays are read from where they are. One
    // that is not is a buffer, or nothing the writer takes: what the
    // columns hold is then gathered in an Array of the writer's own.
    //
    // What is found out about the columns on the way is kept in the
    // writer (`Scratch`), and not here: this frame, like every frame of
    // an append, owns nothing that would have to be freed.
    let (source, stride, total, released) = if arrays {
        (table, 1, lengths(ruby, call, table, false)?, false)
    } else {
        let gathered = gather(ruby, call, table)?;
        let total = lengths(ruby, call, table, true)?;
        // SAFETY: `gathered` is the Array `gather` made of these columns.
        let released = unsafe { pin(call.core(), gathered) };
        (gathered, SLOTS, total, released)
    };
    let outcome = if released {
        append_pinned(ruby, call, total)
    } else {
        append(ruby, call, total, usize::MAX, |start| Columns {
            columns: source,
            stride,
            start,
        })
    };
    // Of a Hash, and of a batch with a buffer, this frame is all that
    // holds the Array the columns are read from.
    ffi::keep_alive(&table);
    ffi::keep_alive(&source);
    outcome
}

/// How many rows the columns of `table` have: the same number each, or
/// ArgumentError. `gathered` says that `gather` has found out what each
/// column was given as; otherwise every column is an Array.
fn lengths(ruby: &Ruby, call: &Call<'_>, table: VALUE, gathered: bool) -> Result<usize, Error> {
    let width = call.core.width();
    let givens = gathered.then_some(&call.core.batch.givens);
    let mut total = 0;
    for index in 0..width {
        let length = match givens.map(|givens| givens.get(index)) {
            Some(Some(Given::Cells(length))) => *length,
            Some(Some(Given::Packed { size, .. })) => size.unwrap_or(0),
            Some(_) => 0,
            // SAFETY: an Array, as the caller has seen; a column changed
            // after this is found out where its cells are read.
            None => unsafe {
                let values = Slots::of(table).get(index).unwrap_or(ffi::NIL);
                if ffi::is_array(values) {
                    Slots::of(values).len()
                } else {
                    0
                }
            },
        };
        if index == 0 {
            total = length;
        } else if length != total {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {:?} has {length} values and column {:?} has {total}",
                    call.name(index),
                    call.name(0)
                ),
            ));
        }
    }
    Ok(total)
}

/// Gathers what the columns of `table` hold in an Array of the writer's
/// own, `SLOTS` slots per column, and says what each column was given as.
/// Every column is an Array or a `Parket::Buffer` that goes with its
/// column, or this raises: TypeError for a column that is neither, or
/// that takes no buffer, and ArgumentError for a buffer of another type
/// or of another length than it says.
///
/// The Array is one that Ruby code cannot get at, and what is in it is
/// what is appended: the bytes of a buffer are looked at where they are
/// copied, a chunk at a time, and found there whatever is done meanwhile
/// to the buffer, or to the Array or the Hash it came in.
fn gather(ruby: &Ruby, call: &mut Call<'_>, table: VALUE) -> Result<VALUE, Error> {
    let width = call.core.width();
    let class = buffer_class(ruby)?;
    let gathered = ffi::hidden_ary(ruby)?;
    // In the writer: see `Scratch`.
    let givens = &mut call.core().batch.givens;
    givens.clear();
    givens.resize(width, Given::Other);
    let seen = givens.as_mut_ptr();
    // SAFETY: `ruby` proves the GVL is held and the calls run under
    // protect, in a closure that captures VALUEs, a number and a pointer
    // to a vector that has a slot for every column. Nothing in it runs
    // Ruby code: an instance variable is read, and no method called.
    protect(|| unsafe {
        for index in 0..width {
            // Read again for each column: what was pushed may have moved
            // the slots.
            let column = Slots::of(table).get(index).unwrap_or(ffi::NIL);
            let (first, second, third, given) = if ffi::is_array(column) {
                let length = Slots::of(column).len();
                (column, ffi::NIL, ffi::NIL, Given::Cells(length))
            } else if ffi::is_kind_of(column, class) {
                let data = ffi::ivar(column, "@data");
                let validity = ffi::ivar(column, "@validity");
                let field = ffi::ivar(column, "@field");
                let size = ffi::fixnum_value(ffi::ivar(column, "@size"));
                let given = Given::Packed {
                    element: Element::named(ffi::ivar(column, "@type")),
                    size: size.and_then(|size| usize::try_from(size).ok()),
                    bytes: ffi::is_string(data).then(|| Bytes::of(data).len()),
                    marks: if validity == ffi::NIL {
                        Some(None)
                    } else if ffi::is_string(validity) {
                        Some(Some(Bytes::of(validity).len()))
                    } else {
                        None
                    },
                    field: field != ffi::NIL,
                };
                (data, validity, field, given)
            } else {
                (ffi::NIL, ffi::NIL, ffi::NIL, Given::Other)
            };
            ffi::ary_push(gathered, first);
            ffi::ary_push(gathered, second);
            ffi::ary_push(gathered, third);
            seen.add(index).write(given);
        }
        ffi::NIL
    })?;
    for (index, given) in call.core.batch.givens.iter().enumerate() {
        let Some(column) = call.core.columns.get(index) else {
            continue;
        };
        let name = &column.spec.name;
        let kind = column.spec.kind;
        let (element, size, bytes, marks) = match *given {
            Given::Cells(_) => continue,
            Given::Other => {
                // SAFETY: `table` is an Array, alive on the caller's stack.
                let value = unsafe { Slots::of(table).get(index) }.unwrap_or(ffi::NIL);
                let got = ffi::describe(ruby, value).class;
                return Err(Error::new(
                    ruby.exception_type_error(),
                    format!("column {name:?}: expected an Array or a Parket::Buffer, got {got}"),
                ));
            }
            Given::Packed {
                element,
                size,
                bytes,
                marks,
                ..
            } => (element, size, bytes, marks),
        };
        let Some(wanted) = column.packed else {
            let plain = kind.to_string();
            let plain = plain.split('(').next().unwrap_or_default();
            return Err(Error::new(
                ruby.exception_type_error(),
                format!(
                    "column {name:?} ({kind}): a {plain} column takes no Parket::Buffer; give \
                     its values as an Array"
                ),
            ));
        };
        let (Some(element), Some(size), Some(bytes), Some(marks)) = (element, size, bytes, marks)
        else {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {name:?}: a Parket::Buffer whose type, size, bytes or validity are \
                     not what a buffer has"
                ),
            ));
        };
        if element != wanted {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {name:?} ({kind}): a Parket::Buffer of {} elements, and the column \
                     is packed as {}",
                    element.name(),
                    wanted.name()
                ),
            ));
        }
        if size.checked_mul(element.width()) != Some(bytes) {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {name:?} ({kind}): a Parket::Buffer of {size} {} elements holds \
                     {bytes} bytes, and they take {}",
                    element.name(),
                    size.saturating_mul(element.width())
                ),
            ));
        }
        if marks.is_some_and(|marks| marks < size.div_ceil(8)) {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {name:?} ({kind}): a Parket::Buffer of {size} elements with a \
                     validity of {} bytes, and they take {}",
                    marks.unwrap_or(0),
                    size.div_ceil(8)
                ),
            ));
        }
    }
    // Last, what may run Ruby code: a buffer that says which column of a
    // file it is of has to be of one of this column's type, by the text
    // its field prints. The buffers are those that were gathered, which
    // nothing done here can replace.
    for index in 0..width {
        let given = call.core.batch.givens.get(index);
        if !matches!(given, Some(Given::Packed { field: true, .. })) {
            continue;
        }
        let slot = index.saturating_mul(SLOTS).saturating_add(2);
        // A call into Ruby, which may return twice: this frame owns
        // nothing while it is made, and asks whether it is still the one
        // under way before it looks at the writer again.
        let before = call.core.returns;
        // SAFETY: GVL held, under protect, and the closure captures a
        // VALUE and a number.
        let printed = protect(|| unsafe {
            let field = Slots::of(gathered).get(slot).unwrap_or(ffi::NIL);
            ffi::call0(field, "to_s")
        });
        call.returned(ruby, before)?;
        let printed = ffi::name_text(printed?);
        let Some(column) = call.core.columns.get(index) else {
            continue;
        };
        let wanted = column.spec.kind.to_string();
        if printed.as_deref() != Some(wanted.as_str()) {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {:?} ({wanted}): a Parket::Buffer of a {} column; a buffer goes \
                     into a column of the type it was read from",
                    column.spec.name,
                    printed.as_deref().unwrap_or("nameless")
                ),
            ));
        }
    }
    ffi::keep_alive(&gathered);
    Ok(gathered)
}

/// Where the bytes of a column that was given packed are at one moment:
/// those of its values, and those of its validity if it has one.
#[derive(Clone, Copy)]
pub(super) struct Span {
    data: *const u8,
    /// How many bytes of values there are.
    bytes: usize,
    /// Null for a column that has no validity.
    bits: *const u8,
    bit_bytes: usize,
}

// SAFETY: two addresses and two lengths, which the writer keeps for the
// thread that appends, between the moment it has pinned what is there
// and the end of that append; nothing else reads them.
unsafe impl Send for Span {}

impl Span {
    /// Where the bytes of `data` and of `validity` are now; `None` if
    /// they are not what a buffer has: a String of values, and a String
    /// that is not empty or `nil` for the validity.
    ///
    /// SAFETY: GVL held; both are immediates or objects that are alive.
    /// The span is as good as `ffi::Bytes`, until the next call into
    /// Ruby, unless the Strings are such as `pinned` takes.
    unsafe fn of(data: VALUE, validity: VALUE) -> Option<Self> {
        if !ffi::is_string(data) {
            return None;
        }
        let values = Bytes::of(data);
        let (bits, bit_bytes) = if validity == ffi::NIL {
            (ptr::null(), 0)
        } else if ffi::is_string(validity) {
            let marks = Bytes::of(validity);
            if marks.as_ptr().is_null() {
                return None;
            }
            (marks.as_ptr(), marks.len())
        } else {
            return None;
        };
        Some(Self {
            data: values.as_ptr(),
            bytes: values.len(),
            bits,
            bit_bytes,
        })
    }
}

/// Copies rows `packed.start` to `packed.start + rows` of a column that
/// was given packed, as `element`s, into `builder`: one copy of the
/// bytes, or one widening of them where the column keeps its values in
/// more bytes than a buffer packs them in. Nothing of the buffer is kept:
/// its bytes may be anywhere, aligned for nothing, and a String's to
/// change.
///
/// The rows before the first that the column cannot take are copied, and
/// that row is what the `Err` names: a null for a column that is not
/// nullable, or a byte that is no boolean.
///
/// `SIZED` is that of the function this one is called by, and is not
/// looked at: each of the two has a copy, as of `cell::fill`; see
/// `rows::convert_columns`.
///
/// SAFETY: GVL held; `ColumnBuilder::reserve` was called for `rows` rows
/// since anything was appended.
pub(super) unsafe fn fill<const SIZED: bool>(
    element: Option<Element>,
    builder: &mut ColumnBuilder,
    packed: &Packed,
    column: usize,
    rows: usize,
) -> Result<Filled, Bad> {
    let refuse = |what: What| Bad {
        row: 0,
        column,
        what,
        value: ffi::NIL,
    };
    let Some(element) = element else {
        return Err(refuse(What::Mismatch));
    };
    if rows == 0 {
        return Ok(Filled {
            rows: 0,
            full: false,
        });
    }
    // Where the bytes are is read here, and they are copied before the
    // next call into Ruby: there is none in `copy_span`.
    let Some(span) = Span::of(packed.data, packed.validity) else {
        return Err(refuse(What::Buffer));
    };
    copy_span(element, builder, &span, packed.start, column, rows)
}

/// What `fill` does, of the bytes at `span`: rows `start` to `start +
/// rows` of them. It reads no Ruby object and calls nothing of Ruby, and
/// so needs no GVL.
///
/// SAFETY: `span` is where the bytes are, and they stay there, alive and
/// unchanged, for the length of the call; `ColumnBuilder::reserve` was
/// called for `rows` rows since anything was appended.
unsafe fn copy_span(
    element: Element,
    builder: &mut ColumnBuilder,
    span: &Span,
    start: usize,
    column: usize,
    rows: usize,
) -> Result<Filled, Bad> {
    let refuse = |row: usize, what: What| Bad {
        row,
        column,
        what,
        value: ffi::NIL,
    };
    let Some(end) = start.checked_add(rows) else {
        return Err(refuse(0, What::Buffer));
    };
    let width = element.width();
    if span.bytes / width < end || span.data.is_null() {
        return Err(refuse(0, What::Buffer));
    }
    let from = span.data.add(start * width);
    let bits = if span.bits.is_null() {
        None
    } else if span.bit_bytes < end.div_ceil(8) {
        return Err(refuse(0, What::Buffer));
    } else {
        Some(span.bits)
    };
    // Whether row `row` of the chunk has a value: the bits are in the
    // order of the rows, the first row in the lowest bit of a byte.
    let valid = |bits: *const u8, row: usize| {
        let at = start + row;
        (bits.add(at >> 3).read() >> (at & 7)) & 1
    };
    let held = match &builder.values {
        Values::I32(values) => values.len(),
        Values::I64(values) => values.len(),
        Values::F32(values) => values.len(),
        Values::F64(values) => values.len(),
        Values::Bool(values) => values.len(),
        _ => return Err(refuse(0, What::Mismatch)),
    };
    // The marks of the rows, and the first row the column cannot take
    // because it is null.
    let mut limit = rows;
    let mut refused = None;
    let marks = match &mut builder.validity {
        Some(marks) if marks.len() == held && marks.capacity() - held >= rows => {
            Some(marks.as_mut_ptr().add(held))
        }
        Some(_) => return Err(refuse(0, What::Mismatch)),
        None => None,
    };
    match (bits, marks) {
        (None, None) => {}
        (None, Some(marks)) => marks.write_bytes(1, rows),
        (Some(bits), Some(marks)) => {
            for row in 0..rows {
                marks.add(row).write(valid(bits, row));
            }
        }
        (Some(bits), None) => {
            if let Some(null) = (0..rows).find(|row| valid(bits, *row) == 0) {
                limit = null;
                refused = Some(What::Nil);
            }
        }
    }
    match (element, &mut builder.values) {
        (Element::Int32 | Element::UInt32, Values::I32(values)) => copy(values, from, limit)?,
        (Element::Int64 | Element::UInt64, Values::I64(values)) => copy(values, from, limit)?,
        (Element::Float32, Values::F32(values)) => copy(values, from, limit)?,
        (Element::Float64, Values::F64(values)) => copy(values, from, limit)?,
        (Element::UInt8, Values::Bool(values)) => {
            // A boolean is a byte of 0 or 1, a null included: what else
            // a byte holds has no meaning that could be written.
            if let Some(odd) = (0..limit).find(|row| from.add(*row).read() > 1) {
                limit = odd;
                refused = Some(What::BooleanByte(from.add(odd).read()));
            }
            copy(values, from, limit)?;
        }
        (Element::Int8, Values::I32(values)) => {
            widen(values, from, limit, |byte: [u8; 1]| {
                i32::from(i8::from_le_bytes(byte))
            })?;
        }
        (Element::UInt8, Values::I32(values)) => {
            widen(values, from, limit, |byte: [u8; 1]| i32::from(byte[0]))?;
        }
        (Element::Int16, Values::I32(values)) => {
            widen(values, from, limit, |bytes: [u8; 2]| {
                i32::from(i16::from_le_bytes(bytes))
            })?;
        }
        (Element::UInt16, Values::I32(values)) => {
            widen(values, from, limit, |bytes: [u8; 2]| {
                i32::from(u16::from_le_bytes(bytes))
            })?;
        }
        _ => return Err(refuse(0, What::Mismatch)),
    }
    if let Some(validity) = &mut builder.validity {
        let marks = validity.as_mut_ptr().add(held);
        if bits.is_some() {
            builder.nulls += (0..limit).filter(|row| marks.add(*row).read() == 0).count();
        }
        validity.set_len(held + limit);
    }
    match refused {
        None => Ok(Filled {
            rows: limit,
            full: false,
        }),
        Some(what) => Err(refuse(limit, what)),
    }
}

/// What a copy fails with that the vector has no room for. Not reached:
/// the room was made before.
const NO_ROOM: Bad = Bad {
    row: 0,
    column: super::cell::NO_COLUMN,
    what: What::Mismatch,
    value: ffi::NIL,
};

/// Appends `rows` values to `values` from the bytes at `from`, which
/// hold them packed, in the byte order of this machine: the crate does
/// not compile for one that is not little-endian.
///
/// SAFETY: `from` has `rows` values to read.
unsafe fn copy<T: Copy>(values: &mut Vec<T>, from: *const u8, rows: usize) -> Result<(), Bad> {
    let held = values.len();
    if values.capacity() - held < rows {
        return Err(NO_ROOM);
    }
    std::ptr::copy_nonoverlapping(
        from,
        values.as_mut_ptr().add(held).cast::<u8>(),
        rows * size_of::<T>(),
    );
    values.set_len(held + rows);
    Ok(())
}

/// Appends `rows` values to `values`, each made by `wide` of the `N`
/// bytes one is packed in.
///
/// SAFETY: `from` has `rows` values of `N` bytes to read.
unsafe fn widen<const N: usize>(
    values: &mut Vec<i32>,
    from: *const u8,
    rows: usize,
    wide: impl Fn([u8; N]) -> i32,
) -> Result<(), Bad> {
    let held = values.len();
    if values.capacity() - held < rows {
        return Err(NO_ROOM);
    }
    let target = values.as_mut_ptr().add(held);
    for row in 0..rows {
        let packed = from.add(row * N).cast::<[u8; N]>().read_unaligned();
        target.add(row).write(wide(packed));
    }
    values.set_len(held + rows);
    Ok(())
}

/// The fewest bytes of a String whose bytes stay where they are for as
/// long as the String is alive and unchanged.
///
/// The bytes of a short String are in its object, and move with it when
/// the heap is compacted; those of a longer one are memory of their own,
/// which no collection moves. A String can be in its object while it is
/// no longer than the largest object Ruby makes room for (640 bytes in
/// Ruby 3.4, its header included), and a collection that compacts may
/// put the bytes of one that short back into its object. One that is
/// longer cannot be.
///
/// Set when the extension is loaded, to four times that size as Ruby
/// tells it, and to 4,096 at least. Until then, and where Ruby does not
/// tell, it is the size of the page of the heap that an object is in:
/// no object is larger than that.
static PINNED_BYTES: AtomicUsize = AtomicUsize::new(HEAP_PAGE_BYTES);

const HEAP_PAGE_BYTES: usize = 64 << 10;

/// The least `PINNED_BYTES` is set to.
const LEAST_PINNED_BYTES: usize = 4096;

/// `Parket._valid_count(validity, size)`: how many of the first `size`
/// bits of `validity` are set, the first of them the lowest bit of its
/// first byte: how many of the elements of a buffer have a value. For
/// `Parket::Buffer.for`, which has checked that `validity` is a String of
/// enough bytes, and that `size` is a count of elements.
///
/// It reads the bytes where they are and calls nothing of Ruby.
fn valid_count(ruby: &Ruby, validity: RString, size: usize) -> Result<usize, Error> {
    // SAFETY: the String is an argument of the method that is running,
    // and nothing of Ruby is called while its bytes are read.
    let bytes = unsafe { validity.as_slice() };
    let whole = size / 8;
    let (Some(full), rest) = (bytes.get(..whole), bytes.get(whole).copied()) else {
        return Err(short_validity(ruby));
    };
    let (words, tail) = full.as_chunks::<8>();
    let mut count = words
        .iter()
        .map(|word| u64::from_le_bytes(*word).count_ones() as usize)
        .sum::<usize>()
        + tail
            .iter()
            .map(|byte| byte.count_ones() as usize)
            .sum::<usize>();
    let bits = size % 8;
    if bits > 0 {
        let Some(last) = rest else {
            return Err(short_validity(ruby));
        };
        count += (last & ((1u8 << bits) - 1)).count_ones() as usize;
    }
    Ok(count)
}

/// Not reached from `Parket::Buffer.for`. The message is a constant: the
/// error owns nothing by the time its exception is made.
fn short_validity(ruby: &Ruby) -> Error {
    Error::new(
        ruby.exception_arg_error(),
        "a validity of fewer bytes than its elements take",
    )
}

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    // Private: `lib/parket/buffer.rb` is what calls it.
    module
        .singleton_class()?
        .define_private_method("_valid_count", function!(valid_count, 2))?;
    // `GC::INTERNAL_CONSTANTS[:RVARGC_MAX_ALLOCATE_SIZE]`: the slot of
    // the largest object, in bytes. A Ruby that has no such constant, or
    // another thing under it, leaves the page.
    let largest = || -> Option<usize> {
        let gc: RModule = ruby.class_object().const_get("GC").ok()?;
        let constants: RHash = gc.const_get("INTERNAL_CONSTANTS").ok()?;
        let slot: Value = constants.get(ruby.to_symbol("RVARGC_MAX_ALLOCATE_SIZE"))?;
        usize::try_convert(slot).ok().filter(|bytes| *bytes > 0)
    };
    if let Some(slot) = largest() {
        let pinned = slot.saturating_mul(4).max(LEAST_PINNED_BYTES);
        PINNED_BYTES.store(pinned, Ordering::Relaxed);
    }
    Ok(())
}

/// Whether the columns of a batch can be copied with the GVL released:
/// whether every column was given as a buffer, they hold as many bytes
/// of values together as such an append is worth (`UNHELD_BYTES`), and
/// the bytes of each stay where they are, alive and unchanged, until
/// `gathered` is let go of, whatever any thread does meanwhile. If so,
/// where they are is noted in the writer (`Scratch::spans`), for
/// `Core::copy_apart`. `gathered` is what `gather` made of the batch.
///
/// What keeps the bytes of a String there, with no GVL to keep other
/// Ruby threads from running:
///
/// - It is alive: it is in `gathered`, an Array that the frame of the
///   append holds on its stack, and the collector scans the stack of a
///   thread that has released the GVL like any other. Ruby code cannot
///   get at the Array to take the String out of it, and it is the
///   String itself that was gathered: a `Parket::Buffer` that is given
///   other Strings meanwhile is not looked at again.
/// - It is unchanged: it is frozen. Ruby refuses every method that
///   would change a frozen String, on whatever thread, and nothing
///   unfreezes one. `Column#to_buffer` freezes the Strings of its
///   buffer.
/// - It is not moved: it has `PINNED_BYTES` or more, and so is not one
///   whose bytes are in its object.
///
/// A batch with a column that is an Array, or with a String that is
/// none of this (one that is not frozen, or short), is appended with the
/// GVL held, as before: the bytes of its buffers are looked up at each
/// copy. An extension that writes into the memory of a frozen String
/// behind Ruby's back changes what is written, as it would between two
/// chunks with the GVL held; the copy reads the bytes that are there,
/// and never past the length the String had.
///
/// SAFETY: GVL held; `gathered` is the Array `gather` made, and
/// `Scratch::givens` what it found.
unsafe fn pin(core: &mut Core, gathered: VALUE) -> bool {
    let pinned = PINNED_BYTES.load(Ordering::Relaxed);
    let still = |string: VALUE| {
        ffi::is_string(string) && ffi::is_frozen(string) && Bytes::of(string).len() >= pinned
    };
    let least = core.limits.unheld_bytes;
    let slots = Slots::of(gathered);
    let Scratch { givens, spans, .. } = &mut core.batch;
    spans.clear();
    let mut bytes = 0usize;
    for (index, given) in givens.iter().enumerate() {
        if !matches!(given, Given::Packed { .. }) {
            return false;
        }
        let data = slots.get(index.wrapping_mul(SLOTS)).unwrap_or(ffi::NIL);
        let validity = slots
            .get(index.wrapping_mul(SLOTS).wrapping_add(1))
            .unwrap_or(ffi::NIL);
        if !still(data) || !(validity == ffi::NIL || still(validity)) {
            return false;
        }
        let Some(span) = Span::of(data, validity) else {
            return false;
        };
        bytes = bytes.saturating_add(span.bytes);
        spans.push(span);
    }
    bytes >= least
}

/// Copies rows `start` to `start + rows` of every column from `spans`,
/// and leaves every builder with the same rows: all of them, or those
/// before the first row that a column could not take. What
/// `rows::convert_columns` does for columns that are all buffers.
///
/// SAFETY: as for `copy_span`, for every column.
unsafe fn copy_columns(
    columns: &mut [Column],
    spans: &[Span],
    start: usize,
    rows: usize,
    held: usize,
) -> Converted {
    let mut limit = rows;
    let mut bad: Option<Bad> = None;
    for (index, (column, span)) in columns.iter_mut().zip(spans).enumerate() {
        let outcome = match column.packed {
            Some(element) if limit > 0 => {
                copy_span(element, &mut column.builder, span, start, index, limit)
            }
            Some(_) => Ok(Filled {
                rows: 0,
                full: false,
            }),
            None => Err(Bad {
                row: 0,
                column: index,
                what: What::Mismatch,
                value: ffi::NIL,
            }),
        };
        match outcome {
            Ok(done) => {
                if done.rows < limit {
                    limit = done.rows;
                    bad = None;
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
        full: false,
    }
}

/// How a stretch of an append ended that was made with the GVL released.
/// Plain data: it is handed from the stretch to the frame that made it,
/// which owns nothing that would have to be freed; see `Scratch`.
#[derive(Clone, Copy)]
pub(super) enum Apart {
    /// Every row is appended.
    Done,
    /// The thread is wanted where it holds the GVL: Ruby has an
    /// interrupt for it, the file has failed, or there are bytes to
    /// write to an IO. The rows so far are appended.
    Wanted,
    /// A value was refused, in the chunk whose first row is this row of
    /// the file. The rows before it are appended.
    Refused(Bad, u64),
    /// There was no memory for the rows: this many bytes.
    NoMemory(usize),
    /// The sink or the encoder failed, with what `Scratch::fault` holds.
    Failed,
}

impl Core {
    /// Appends the rows of the batch that `pin` took, from the first
    /// that is not appended yet, as `rows::append` does: a chunk at a
    /// time, with a hand-off wherever one is due, which is waited for.
    /// It counts the rows it appends in `Scratch::done`, and in `counted`
    /// for `Writer#num_rows`.
    ///
    /// It calls nothing of Ruby and reads no Ruby object, and runs with
    /// the GVL released. Where the thread would look at Ruby, after a
    /// hand-off and in a wait, it looks at what the engine says instead,
    /// and returns to be given the GVL if it is wanted there; the
    /// hand-off it was waiting to make is then owed, as after a wait
    /// that an interrupt has ended. Called again, it goes on from there.
    ///
    /// SAFETY: `Scratch::spans` is what `pin` has noted in the append
    /// under way, whose frame keeps the Array of the buffers alive, and
    /// `Scratch::total` the rows each has; no other thread touches the
    /// writer, which is so while the call that appends has it.
    pub(super) unsafe fn copy_apart(&mut self, counted: &AtomicU64) -> Apart {
        loop {
            if self.owed {
                let long = self.long();
                let engine = match self.engine() {
                    Ok(engine) => engine,
                    Err(fault) => return self.faulted(fault),
                };
                engine.expect(long);
                if !engine.make_room_unheld() {
                    return Apart::Wanted;
                }
                if let Err(fault) = self.hand_off(false) {
                    return self.faulted(fault);
                }
                match self.engine() {
                    Ok(engine) if engine.wanted() => return Apart::Wanted,
                    Ok(_) => {}
                    Err(fault) => return self.faulted(fault),
                }
            }
            let (done, total) = (self.batch.done, self.batch.total);
            if done >= total {
                return Apart::Done;
            }
            let chunk = self.room(total - done);
            if let Err(missing) = self.reserve(chunk) {
                return Apart::NoMemory(missing.0);
            }
            let first = self.rows;
            let held = self.pending;
            let converted = copy_columns(&mut self.columns, &self.batch.spans, done, chunk, held);
            self.accept(converted.rows);
            self.owed = self.due(converted.full);
            counted.store(self.rows, Ordering::Release);
            self.batch.done = done + converted.rows;
            if let Some(bad) = converted.bad {
                return Apart::Refused(bad, first);
            }
        }
    }

    /// Keeps `fault` for the thread that appends to raise once it has
    /// the GVL.
    fn faulted(&mut self, fault: Fault) -> Apart {
        self.batch.fault = Some(fault);
        Apart::Failed
    }
}

/// What the file is said to have failed with when a stretch of an append
/// that was made with the GVL released ended without a word.
const LOST: &str = "an append stopped in the middle of its rows";

/// The stretch `append_pinned` makes with the GVL released.
fn stretch(core: &mut Core, counted: &AtomicU64) -> Apart {
    // SAFETY: `append_pinned` is called for a batch that `pin` took, by
    // the frame that keeps its buffers alive.
    unsafe { core.copy_apart(counted) }
}

/// Appends the `total` rows of a batch of buffers that `pin` took, with
/// the GVL released for all of it: the copies, the hand-offs and the
/// waits for the encoder threads.
///
/// An append of buffers waits for its encoder threads again and again,
/// for it copies faster than they encode. A wait lets go of the GVL, and
/// to go on the thread has to take it back, which beside a busy Ruby
/// thread costs a time slice each time. Here it lets go once. It comes
/// back for what only a thread with the GVL can do, and lets go again
/// after: to write to an IO, to raise what an encoder thread failed
/// with, and to let Ruby act on an interrupt, which ends the append with
/// the rows so far appended, as it ends one that waits.
///
/// Every time it comes back, Ruby may run code, and that code may call a
/// continuation that brings this frame back at some later time. So the
/// frame has nothing of its own: where the bytes are, how far the append
/// has got and what it failed with are the writer's (`Scratch`), and
/// `Call::unheld` asks whether the frame is still the one under way
/// before it hands anything of that back.
fn append_pinned(ruby: &Ruby, call: &mut Call<'_>, total: usize) -> Result<(), Error> {
    let batch = &mut call.core().batch;
    batch.total = total;
    batch.done = 0;
    batch.fault = None;
    batch.under_way = true;
    loop {
        // An `Err` is a frame that came back: nothing is touched.
        let (outcome, raised) = call.unheld(ruby, stretch)?;
        let wanted = matches!(outcome, Stretched::Done(Apart::Wanted) | Stretched::Skipped);
        if !wanted || raised.is_some() {
            // The append ends here, one way or the other, and says so
            // before it calls anything of Ruby again.
            call.core().batch.over();
        }
        match (outcome, raised) {
            // The file is lost whatever else there is to say.
            (Stretched::Done(Apart::Failed), raised) => {
                let fault = call.core().batch.fault.take();
                let fault = fault.unwrap_or_else(|| ScanError::Format(LOST.to_owned()).into());
                let failure = call.fail(ruby, fault);
                return Err(raised.unwrap_or(failure));
            }
            (Stretched::Lost, raised) => {
                let failure = call.fail(ruby, ScanError::Format(LOST.to_owned()).into());
                return Err(raised.unwrap_or(failure));
            }
            // What Ruby has for the thread comes first: the rows so far
            // are appended, and a hand-off that was due is owed.
            (_, Some(raised)) => return Err(raised),
            (Stretched::Done(Apart::Done), None) => return Ok(()),
            (Stretched::Done(Apart::Refused(bad, first)), None) => {
                return Err(call.refused(ruby, &bad, first))
            }
            (Stretched::Done(Apart::NoMemory(bytes)), None) => {
                return Err(no_memory(ruby, NoMemory(bytes)))
            }
            // `back` says that the append is over if it ends there.
            (Stretched::Done(Apart::Wanted), None) => call.back(ruby)?,
            // Ruby had an interrupt for the thread when it was asked to
            // let go, and looked at that instead: nothing was appended,
            // and nothing raised. Once more.
            (Stretched::Skipped, None) => {}
        }
    }
}

/// The columns of the Hash `batch` as an Array in the order of the
/// schema. A column is found by its name as a String or as a Symbol; one
/// that is missing or there under both, and a key that is no column,
/// raise ArgumentError.
///
/// The Array is one that Ruby code cannot get at: the columns of the
/// append are then read from where nothing can take them away, which
/// the Hash is not.
fn by_name(ruby: &Ruby, call: &mut Call<'_>, batch: VALUE) -> Result<VALUE, Error> {
    let table = ffi::hidden_ary(ruby)?;
    let keys = call.keys();
    let mut found = 0usize;
    // The first column that is not there, or that is there twice.
    let mut odd = None;
    let (seen, wrong) = (&raw mut found, &raw mut odd);
    // A lookup compares keys, which is Ruby code if someone has
    // redefined it for Strings, or made a key that answers as one: a
    // call into Ruby, which may return twice. This frame owns nothing
    // while it is made, and asks whether it is still the one under way
    // before it looks at the writer again.
    let before = call.core.returns;
    // SAFETY: `ruby` proves the GVL is held and the calls run under
    // protect, in a closure that captures a slice, two pointers to this
    // frame and VALUEs.
    let looked = protect(|| unsafe {
        for (index, key) in keys.iter().enumerate() {
            let by_string = ffi::hash_lookup(batch, key.string.get());
            let by_symbol = ffi::hash_lookup(batch, key.symbol.get());
            match (by_string, by_symbol) {
                (Some(values), None) | (None, Some(values)) => {
                    seen.write(seen.read().wrapping_add(1));
                    ffi::ary_push(table, values);
                }
                (both, _) => {
                    wrong.write(Some((index, both.is_some())));
                    break;
                }
            }
        }
        ffi::NIL
    });
    call.returned(ruby, before)?;
    looked?;
    if let Some((index, twice)) = odd {
        let name = call.name(index);
        let message = if twice {
            format!("the batch has column {name:?} twice, as a String and as a Symbol")
        } else {
            format!("the batch has no column {name:?}")
        };
        return Err(Error::new(ruby.exception_arg_error(), message));
    }
    // SAFETY: `batch` is a Hash, an argument of the method that is running.
    if found != unsafe { ffi::hash_size(batch) } {
        let message = match stray_key(call, batch)? {
            Some(key) => unknown_key(ruby, call, key),
            // Not reached: the Hash has more keys than columns were
            // found by.
            None => "the batch has a key that is no column".to_owned(),
        };
        return Err(Error::new(ruby.exception_arg_error(), message));
    }
    Ok(table)
}

/// A key of `hash` that no column answers to, if it has one: the first
/// as the Hash has them. For a Hash of columns and for a Hash that is a
/// row alike.
///
/// A key is a column if it is one of the two objects the writer keeps
/// for one, or a String with the bytes of its name that is text as the
/// name is: what a Hash finds by, with a String for a key. A String of
/// the same bytes that says it is in another encoding is found by them
/// only where the bytes are ASCII.
pub(super) fn stray_key(call: &Call<'_>, hash: VALUE) -> Result<Option<VALUE>, Error> {
    let keys = call.keys();
    let width = keys.len();
    let utf8 = ffi::utf8_index();
    let mut stray = None;
    let mut look = |key: VALUE| {
        // Called by Ruby for each key: it compares, and does nothing that
        // could panic or call Ruby.
        // SAFETY: a key of a Hash that is alive, read at once.
        let known = keys
            .iter()
            .any(|kept| kept.string.get() == key || kept.symbol.get() == key)
            || unsafe { ffi::is_string(key) && ffi::is_utf8_text(key, utf8) }
                && (0..width).any(|index| unsafe { Bytes::of(key).equals(call.name(index)) });
        if !known {
            stray = Some(key);
        }
        known
    };
    // SAFETY: GVL held, under protect, and the closure captures one
    // reference; `look` is as the callee wants it.
    protect(|| unsafe {
        ffi::hash_each_key(hash, &mut look);
        ffi::NIL
    })?;
    Ok(stray)
}

/// What is said of a key that no column answers to, and of the columns
/// there are.
pub(super) fn unknown_key(ruby: &Ruby, call: &Call<'_>, key: VALUE) -> String {
    let width = call.keys().len();
    let named = (0..width.min(NAMES_IN_ERROR))
        .map(|index| format!("{:?}", call.name(index)))
        .collect::<Vec<_>>()
        .join(", ");
    let more = width.saturating_sub(NAMES_IN_ERROR);
    let schema = if more > 0 {
        format!("{named}, ... ({more} more)")
    } else {
        named
    };
    // A String or a Symbol that is not text as a name is: one of other
    // bytes, or of the bytes of a name in an encoding that makes
    // something else of them. Its bytes may print as a name does, so it
    // says what it is.
    // SAFETY: `key` is alive, as the caller says, and a Symbol keeps the
    // String of its name.
    let odd = unsafe {
        let (text, kind) = if ffi::is_string(key) {
            (Some(key), "String")
        } else if ffi::is_symbol(key) {
            (Some(ffi::symbol_string(key)), "Symbol")
        } else {
            (None, "")
        };
        text.filter(|text| !ffi::is_utf8_text(*text, ffi::utf8_index()))
            .map(|text| (text, kind))
    };
    match ffi::name_text(key) {
        Some(name) => match odd {
            Some((text, kind)) => format!(
                "unknown column {name:?}, a {kind} in {}; the schema has {schema}",
                ffi::encoding_name(ruby, text)
            ),
            None => format!("unknown column {name:?}; the schema has {schema}"),
        },
        None => format!(
            "a key of class {}; the schema has {schema}",
            ffi::describe(ruby, key).class
        ),
    }
}
