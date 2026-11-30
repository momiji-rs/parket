//! `Writer#append_batch`: whole columns, each an Array of values or a
//! `Parket::Buffer` of them packed.

use std::sync::atomic::{AtomicUsize, Ordering};

use magnus::{
    prelude::*,
    rb_sys::{protect, AsRawValue},
    Error, RClass, RModule, Ruby,
};

use crate::ffi::{self, Bytes, Slots, VALUE};

use super::{
    cell::{Bad, Filled, Packed, Source, Trace, What},
    column::{ColumnBuilder, Values},
    rows::append,
    schema::{Kind, Unit},
    Call,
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
    let (source, stride, total) = if arrays {
        (table, 1, lengths(ruby, call, table, None)?)
    } else {
        let (gathered, givens) = gather(ruby, call, table)?;
        (gathered, SLOTS, lengths(ruby, call, table, Some(&givens))?)
    };
    let outcome = append(ruby, call, total, usize::MAX, |start| Columns {
        columns: source,
        stride,
        start,
    });
    // Of a Hash, and of a batch with a buffer, this frame is all that
    // holds the Array the columns are read from.
    ffi::keep_alive(&table);
    ffi::keep_alive(&source);
    outcome
}

/// How many rows the columns of `table` have: the same number each, or
/// ArgumentError. `givens` says what each column was found to be, where
/// that was looked at; without it every column is an Array.
fn lengths(
    ruby: &Ruby,
    call: &Call<'_>,
    table: VALUE,
    givens: Option<&[Given]>,
) -> Result<usize, Error> {
    let width = call.core.width();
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
fn gather(ruby: &Ruby, call: &Call<'_>, table: VALUE) -> Result<(VALUE, Vec<Given>), Error> {
    let width = call.core.width();
    let class = buffer_class(ruby)?;
    let gathered = ffi::hidden_ary(ruby)?;
    let mut givens = vec![Given::Other; width];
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
    for (index, given) in givens.iter().enumerate() {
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
    for (index, given) in givens.iter().enumerate() {
        if !matches!(given, Given::Packed { field: true, .. }) {
            continue;
        }
        let Some(column) = call.core.columns.get(index) else {
            continue;
        };
        let slot = index.saturating_mul(SLOTS).saturating_add(2);
        // SAFETY: GVL held, under protect, and the closure captures a
        // VALUE and a number.
        let printed = protect(|| unsafe {
            let field = Slots::of(gathered).get(slot).unwrap_or(ffi::NIL);
            ffi::call0(field, "to_s")
        })?;
        let wanted = column.spec.kind.to_string();
        let printed = ffi::name_text(printed);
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
    Ok((gathered, givens))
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
/// SAFETY: GVL held; `ColumnBuilder::reserve` was called for `rows` rows
/// since anything was appended.
pub(super) unsafe fn fill(
    element: Option<Element>,
    builder: &mut ColumnBuilder,
    packed: &Packed,
    column: usize,
    rows: usize,
) -> Result<Filled, Bad> {
    let refuse = |row: usize, what: What| Bad {
        row,
        column,
        what,
        value: ffi::NIL,
    };
    let Some(element) = element else {
        return Err(refuse(0, What::Mismatch));
    };
    if rows == 0 {
        return Ok(Filled {
            rows: 0,
            full: false,
        });
    }
    let Some(end) = packed.start.checked_add(rows) else {
        return Err(refuse(0, What::Buffer));
    };
    // Where the bytes are is read here, and they are copied before the
    // next call into Ruby: there is none in this function.
    if !ffi::is_string(packed.data) {
        return Err(refuse(0, What::Buffer));
    }
    let data = Bytes::of(packed.data);
    let width = element.width();
    if data.len() / width < end || data.as_ptr().is_null() {
        return Err(refuse(0, What::Buffer));
    }
    let from = data.as_ptr().add(packed.start * width);
    let bits = if packed.validity == ffi::NIL {
        None
    } else if ffi::is_string(packed.validity) {
        let validity = Bytes::of(packed.validity);
        if validity.len() < end.div_ceil(8) || validity.as_ptr().is_null() {
            return Err(refuse(0, What::Buffer));
        }
        Some(validity.as_ptr())
    } else {
        return Err(refuse(0, What::Buffer));
    };
    // Whether row `row` of the chunk has a value: the bits are in the
    // order of the rows, the first row in the lowest bit of a byte.
    let valid = |bits: *const u8, row: usize| {
        let at = packed.start + row;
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

/// The columns of the Hash `batch` as an Array in the order of the
/// schema. A column is found by its name as a String or as a Symbol; one
/// that is missing or there under both, and a key that is no column,
/// raise ArgumentError.
///
/// The Array is one that Ruby code cannot get at: the columns of the
/// append are then read from where nothing can take them away, which
/// the Hash is not.
fn by_name(ruby: &Ruby, call: &Call<'_>, batch: VALUE) -> Result<VALUE, Error> {
    let table = ffi::hidden_ary(ruby)?;
    let keys = call.keys();
    let mut found = 0usize;
    // The first column that is not there, or that is there twice.
    let mut odd = None;
    let (seen, wrong) = (&raw mut found, &raw mut odd);
    // SAFETY: `ruby` proves the GVL is held and the calls run under
    // protect, in a closure that captures a slice, two pointers to this
    // frame and VALUEs. A lookup compares keys, which is Ruby code only
    // if someone has redefined it for Strings.
    protect(|| unsafe {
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
    })?;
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
