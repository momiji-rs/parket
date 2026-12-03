//! The only module allowed to call raw `rb_*` functions: fixnums, strings,
//! arrays, hashes, time, system errors, and the protect + yield helpers,
//! and for the write path the other direction: what a Ruby value holds, as
//! plain Rust data. Keeping them in one file keeps the unsafe surface
//! reviewable.
//!
//! Every raw call that can raise runs inside `protect`, and the closure
//! handed to `protect` borrows its inputs instead of owning them. A Ruby
//! exception is a longjmp, which skips destructors, so anything with a
//! `Drop` has to live in the caller's frame.

use std::{
    ffi::CStr,
    hint::black_box,
    mem::MaybeUninit,
    os::raw::{c_char, c_int, c_long, c_void},
    sync::atomic::{AtomicI32, Ordering},
};

use magnus::{
    error::ErrorType,
    gc::Marker,
    rb_sys::{protect, AsRawValue, FromRawValue},
    Error, Exception, ExceptionClass, RModule, RString, Ruby, TypedData, Value,
};
use rb_sys::{
    rb_absint_size, rb_ary_cat, rb_ary_hidden_new, rb_ary_new_capa, rb_ary_new_from_values,
    rb_ary_push, rb_ary_resize, rb_ary_store, rb_ascii8bit_encoding, rb_attr_get, rb_big2str,
    rb_cTime, rb_check_funcall, rb_class_name, rb_data_type_t, rb_eRuntimeError, rb_enc_from_index,
    rb_enc_get, rb_enc_get_index, rb_enc_interned_str, rb_enc_str_coderange, rb_enc_str_new,
    rb_exc_new, rb_exc_new_str, rb_exc_raise, rb_extend_object, rb_float_value, rb_funcallv,
    rb_gc_mark, rb_hash_aset, rb_hash_bulk_insert, rb_hash_foreach, rb_hash_lookup2,
    rb_hash_new_capa, rb_id2sym, rb_integer_pack, rb_intern2, rb_ivar_get, rb_ivar_set, rb_ll2inum,
    rb_obj_class, rb_obj_freeze, rb_obj_freeze_inline, rb_obj_frozen_p, rb_obj_is_kind_of,
    rb_str_intern, rb_str_new, rb_str_resize, rb_sym2str, rb_syserr_new_str, rb_time_timespec,
    rb_time_timespec_new, rb_time_utc_offset, rb_typeddata_is_kind_of, rb_ull2inum,
    rb_utf8_encindex, rb_utf8_encoding, rb_utf8_str_new, rb_yield, ruby_coderange_type,
    ruby_stack_check, ruby_value_type, special_consts::FIXNUM_MAX, st_retval, timespec, Qfalse,
    Qnil, Qtrue, Qundef, ENCODING_GET, FIXABLE, FIXNUM_P, FLONUM_P, INTEGER_PACK_2COMP,
    INTEGER_PACK_LITTLE_ENDIAN, LONG2FIX, RARRAY_CONST_PTR, RARRAY_LEN, RB_FLOAT_TYPE_P,
    RB_SYMBOL_P, RB_TYPE_P, RHASH_SIZE, RSTRING_LEN, RSTRING_PTR, RTYPEDDATA_GET_DATA,
};

pub(crate) use rb_sys::{ID, VALUE};

use crate::source::SourcePath;

/// `nil`, as the raw immediate.
pub(crate) const NIL: VALUE = Qnil as VALUE;

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    // SAFETY: `_ruby` proves the GVL is held; the call returns a constant
    // of the interpreter.
    UTF8.store(unsafe { rb_utf8_encindex() }, Ordering::Relaxed);
    Ok(())
}

/// The index Ruby has for UTF-8, looked up once: the readers of string
/// cells compare with it for every value.
static UTF8: AtomicI32 = AtomicI32::new(0);

/// A Ruby value described as plain Rust data.
///
/// Metadata is first collected into a `Node` with no Ruby call at all, and
/// only then turned into objects by one protected `to_value`. The Rust side
/// therefore never holds a fresh VALUE on the heap and never has a
/// half-built `Vec` live across a call that can raise.
#[derive(Debug)]
pub(crate) enum Node<'a> {
    Nil,
    Bool(bool),
    Int(i64),
    /// A count that an `i64` may not hold.
    UInt(u64),
    Float(f64),
    /// Only for the fixed vocabulary of type and unit names: these become
    /// immortal symbols, which would be a leak for file-controlled text.
    Sym(&'static str),
    /// A frozen, interned UTF-8 String. Column names use this so that a
    /// name is one object across the schema and every row's keys.
    Name(&'a str),
    /// A frozen UTF-8 String.
    Str(&'a str),
    /// A frozen ASCII-8BIT String.
    Bytes(&'a [u8]),
    Ary(Vec<Node<'a>>),
}

/// Builds the Ruby object tree for `node`.
pub(crate) fn to_value(ruby: &Ruby, node: &Node<'_>) -> Result<Value, Error> {
    // SAFETY: `ruby` proves the GVL is held, `build` runs under protect,
    // and the closure captures only references.
    let raw = protect(|| unsafe { build(ruby, node) })?;
    Ok(unsafe { Value::from_raw(raw) })
}

/// SAFETY: GVL held and inside a protect. Each fresh VALUE goes straight
/// into its parent Array, which stays reachable from this frame until it is
/// returned, so nothing here is visible only from the Rust heap.
unsafe fn build(ruby: &Ruby, node: &Node<'_>) -> VALUE {
    match node {
        Node::Nil => Qnil.into(),
        Node::Bool(true) => Qtrue.into(),
        Node::Bool(false) => Qfalse.into(),
        Node::Int(value) => int(*value),
        Node::UInt(value) => uint(*value),
        Node::Float(value) => float(ruby, *value),
        Node::Sym(name) => rb_id2sym(rb_intern2(char_ptr(name.as_bytes()), c_len(name.len()))),
        Node::Name(name) => interned_name(name),
        Node::Str(text) => rb_obj_freeze(rb_utf8_str_new(
            char_ptr(text.as_bytes()),
            c_len(text.len()),
        )),
        Node::Bytes(bytes) => binary_str(bytes),
        Node::Ary(items) => {
            let ary = rb_ary_new_capa(c_len(items.len()));
            for item in items {
                rb_ary_push(ary, build(ruby, item));
            }
            ary
        }
    }
}

/// SAFETY: GVL held; `rb_ll2inum` allocates for a bignum, so inside a
/// protect.
pub(crate) unsafe fn int(value: i64) -> VALUE {
    match c_long::try_from(value) {
        // A fixnum is a tagged immediate: no call into Ruby, no allocation.
        Ok(small) if FIXABLE(small) => LONG2FIX(small),
        _ => rb_ll2inum(value),
    }
}

/// The fixnum for `value`, or `None` if it takes a bignum. No call into
/// Ruby and no allocation, so a loop of these is straight-line code.
#[inline(always)]
pub(crate) fn fixnum(value: i64) -> Option<VALUE> {
    match c_long::try_from(value) {
        // SAFETY: `FIXABLE` just said that the value is in range.
        Ok(small) if FIXABLE(small) => Some(unsafe { LONG2FIX(small) }),
        _ => None,
    }
}

/// `fixnum` for an unsigned value.
#[inline(always)]
pub(crate) fn fixnum_unsigned(value: u64) -> Option<VALUE> {
    i64::try_from(value).ok().and_then(fixnum)
}

/// The flonum for `value`, or `None` if Ruby keeps this double in an
/// object. No call into Ruby and no allocation, as for `fixnum`.
///
/// A flonum is the bits of the double rotated left by three, with the tag
/// 0b10 over the lowest two. Those two are then the top bits of the
/// exponent, which the tag wipes out, so only a double whose next bit
/// says what they were can be read back: one whose exponent starts 0b011
/// or 0b100, which are the magnitudes from 2^-255 to just under 2^257.
/// Positive zero has a flonum of its own, and the smallest of those
/// magnitudes has none, because the rotation would give it the bits that
/// zero has. This is how Ruby has held a Float since 2.0 wherever
/// `USE_FLONUM` is set, and what `Ruby::float_from_f64` tries before it
/// calls `rb_float_new_in_heap`; `float` is that call.
#[inline(always)]
pub(crate) fn flonum(value: f64) -> Option<VALUE> {
    #[cfg(ruby_use_flonum)]
    {
        const ZERO: u64 = 0x8000_0000_0000_0002;
        const TAKEN_BY_ZERO: u64 = 0x3000_0000_0000_0000;
        let bits = value.to_bits();
        let top_of_exponent = (bits >> 60) & 0b111;
        if bits == 0 {
            Some(ZERO as VALUE)
        } else if bits != TAKEN_BY_ZERO && (top_of_exponent == 0b011 || top_of_exponent == 0b100) {
            Some(((bits.rotate_left(3) & !0b01) | 0b10) as VALUE)
        } else {
            None
        }
    }
    #[cfg(not(ruby_use_flonum))]
    {
        let _ = value;
        None
    }
}

/// SAFETY: GVL held; `rb_ull2inum` allocates for a bignum, so inside a
/// protect.
pub(crate) unsafe fn uint(value: u64) -> VALUE {
    match c_long::try_from(value) {
        Ok(small) if small <= FIXNUM_MAX => LONG2FIX(small),
        _ => rb_ull2inum(value),
    }
}

pub(crate) fn bool(value: bool) -> VALUE {
    if value {
        Qtrue as VALUE
    } else {
        Qfalse as VALUE
    }
}

/// A Float. Most doubles are flonum immediates; the rest are allocated.
///
/// SAFETY: GVL held; the heap case allocates, so inside a protect.
pub(crate) unsafe fn float(ruby: &Ruby, value: f64) -> VALUE {
    ruby.float_from_f64(value).as_raw()
}

/// A frozen UTF-8 String. Ruby does not validate the bytes here, so the
/// caller vouches for them. arrow-rs has validated a `Utf8` array only if
/// its Parquet column is annotated as a string; see `Converter::build`.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn utf8_str(bytes: &[u8]) -> VALUE {
    frozen(rb_utf8_str_new(char_ptr(bytes), c_len(bytes.len())))
}

/// A frozen ASCII-8BIT String.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn binary_str(bytes: &[u8]) -> VALUE {
    frozen(rb_str_new(char_ptr(bytes), c_len(bytes.len())))
}

/// Freezes the String `fresh`, which this module has just created, and
/// returns it.
///
/// `rb_obj_freeze` first asks whether the object is frozen already and
/// whether it is an object at all, and then calls this function. A String
/// that was created a line earlier is neither, and a column of strings
/// freezes one per cell: two million names in batches took 64.6 to
/// 65.4 ms through `rb_obj_freeze` and 62.8 to 64.0 ms this way.
///
/// SAFETY: GVL held; `fresh` is a String on the heap, not a special
/// constant.
#[inline(always)]
unsafe fn frozen(fresh: VALUE) -> VALUE {
    rb_obj_freeze_inline(fresh);
    fresh
}

/// A `Time` in UTC, `seconds` and `nanos` after the epoch. `nanos` is the
/// non-negative part: one nanosecond before the epoch is -1 second plus
/// 999,999,999. `None` if this platform's `timespec` cannot hold them.
///
/// Built through the C API, which takes the two integers as they are: a
/// call to `Time.at` would cost twice as much per cell.
///
/// SAFETY: GVL held; the Time is allocated, so inside a protect.
pub(crate) unsafe fn time_utc(seconds: i64, nanos: i64) -> Option<VALUE> {
    // Both fields are as wide as the arguments on a 64-bit unix. They are
    // narrower on a 32-bit one, where a value that does not fit is refused.
    let moment = timespec {
        tv_sec: libc::time_t::try_from(seconds).ok()?,
        tv_nsec: c_long::try_from(nanos).ok()?,
    };
    Some(rb_time_timespec_new(&moment, UTC))
}

/// What `rb_time_timespec_new` takes for "UTC", where an offset in seconds
/// would make a Time with a fixed zone, and `INT_MAX` a local one.
const UTC: c_int = c_int::MAX - 1;

/// Calls the method `method` of `receiver` with one argument, whatever
/// the method's visibility.
///
/// The method is Ruby code as far as the caller can tell. It may raise,
/// and it may capture a continuation that returns from this call a second
/// time, long after the first; see `Cx::returned`.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with a
/// destructor.
pub(crate) unsafe fn call(receiver: VALUE, method: ID, argument: VALUE) -> VALUE {
    // `argument` is read through a pointer to this frame, which keeps it
    // on the machine stack, and so alive and in place, for the whole call.
    rb_funcallv(receiver, method, 1, &argument)
}

/// Raises a RuntimeError. It does not return: the exception leaves by
/// longjmp, for the protect the caller runs under.
///
/// SAFETY: GVL held and inside a protect; no frame between here and that
/// protect owns anything with a destructor.
pub(crate) unsafe fn raise_runtime_error(message: &'static str) -> ! {
    rb_exc_raise(rb_exc_new(
        rb_eRuntimeError,
        char_ptr(message.as_bytes()),
        c_len(message.len()),
    ))
}

/// The frozen, interned UTF-8 String for `name`: the object `Node::Name`
/// produces, so a row key is the very String the schema reports.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn interned_name(name: &str) -> VALUE {
    rb_enc_interned_str(
        char_ptr(name.as_bytes()),
        c_len(name.len()),
        rb_utf8_encoding(),
    )
}

/// `interned_name` for a caller that is not inside a protect. The result
/// is a raw VALUE: the caller has to root it before its next Ruby call.
pub(crate) fn name_value(_ruby: &Ruby, name: &str) -> Result<VALUE, Error> {
    // SAFETY: `_ruby` proves the GVL is held, the call runs under protect,
    // and the closure captures only a reference.
    protect(|| unsafe { interned_name(name) })
}

/// An empty Array with room for `capacity` elements.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn ary_new(capacity: usize) -> VALUE {
    rb_ary_new_capa(c_len(capacity))
}

/// SAFETY: GVL held and inside a protect; `ary` is an unfrozen Array.
pub(crate) unsafe fn ary_push(ary: VALUE, value: VALUE) {
    rb_ary_push(ary, value);
}

/// Appends all of `values` in one call, which is what makes a column cost
/// well under a nanosecond per element.
///
/// SAFETY: GVL held and inside a protect; `ary` is an unfrozen Array.
pub(crate) unsafe fn ary_cat(ary: VALUE, values: &[VALUE]) {
    rb_ary_cat(ary, values.as_ptr(), c_len(values.len()));
}

/// A new, empty Array for the extension's own use. It has no class, so
/// no Ruby code gets to see it: not through `ObjectSpace`, and so not to
/// freeze it or to put anything of its own in it.
///
/// The result is a raw VALUE: the caller has to root it before its next
/// Ruby call.
pub(crate) fn hidden_ary(_ruby: &Ruby) -> Result<VALUE, Error> {
    // SAFETY: `_ruby` proves the GVL is held, the call runs under protect,
    // and the closure captures nothing.
    protect(|| unsafe { rb_ary_hidden_new(0) })
}

/// Empties `ary` and then gives it `len` slots, all `nil`. In two steps:
/// growing or shrinking in one would keep what the leading slots hold.
///
/// SAFETY: GVL held and inside a protect; `ary` is an unfrozen Array.
pub(crate) unsafe fn ary_reset(ary: VALUE, len: usize) {
    rb_ary_resize(ary, 0);
    rb_ary_resize(ary, c_len(len));
}

/// Puts `value` in slot `index` of `ary`, which tells the GC about the
/// new reference as a plain write to the slot would not.
///
/// SAFETY: GVL held and inside a protect; `ary` is an unfrozen Array.
pub(crate) unsafe fn ary_store(ary: VALUE, index: usize, value: VALUE) {
    rb_ary_store(ary, c_len(index), value);
}

/// The slots of an Array as they are at one moment, for reading many of
/// them without a call into Ruby for each.
///
/// The view is only good until the next call into Ruby. Any such call may
/// allocate, an allocation may run the GC, and a compacting GC moves the
/// slots of a short Array into the Array object itself; a call that
/// resizes the Array moves them as well. So the view is taken again after
/// every call, and it holds a raw pointer rather than a slice, which would
/// promise the compiler that the memory stays as it is.
#[derive(Clone, Copy)]
pub(crate) struct Slots {
    first: *const VALUE,
    len: usize,
}

impl Slots {
    /// A view of no slots at all.
    pub(crate) const NONE: Self = Self {
        first: std::ptr::null(),
        len: 0,
    };

    /// The slots of `ary`, or none if `ary` is `nil`.
    ///
    /// SAFETY: GVL held; `ary` is an Array, kept alive by the caller, or
    /// `nil`.
    pub(crate) unsafe fn of(ary: VALUE) -> Self {
        if ary == NIL {
            return Self::NONE;
        }
        let first = RARRAY_CONST_PTR(ary);
        match usize::try_from(RARRAY_LEN(ary)) {
            Ok(len) if !first.is_null() => Self { first, len },
            _ => Self::NONE,
        }
    }

    /// How many slots there are.
    #[inline(always)]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// What slot `index` holds; `None` past the last slot.
    ///
    /// SAFETY: GVL held, and no call into Ruby was made since `of`.
    #[inline(always)]
    pub(crate) unsafe fn get(&self, index: usize) -> Option<VALUE> {
        // The slot is inside the Array's storage: `index` is below the
        // length that was read together with the pointer.
        (index < self.len).then(|| self.first.add(index).read())
    }
}

/// A new Array holding a copy of `values`: one allocation and one copy,
/// where a push per element would also check the capacity each time.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn ary_from_values(values: &[VALUE]) -> VALUE {
    rb_ary_new_from_values(c_len(values.len()), values.as_ptr())
}

/// An empty Hash with room for `capacity` pairs.
///
/// SAFETY: GVL held and inside a protect.
pub(crate) unsafe fn hash_new(capacity: usize) -> VALUE {
    rb_hash_new_capa(c_len(capacity))
}

/// SAFETY: GVL held and inside a protect; `hash` is an unfrozen Hash. A
/// String `key` should be frozen, or Ruby stores a frozen copy instead.
pub(crate) unsafe fn hash_aset(hash: VALUE, key: VALUE, value: VALUE) {
    rb_hash_aset(hash, key, value);
}

/// A new Hash of `pairs`, laid out key, value, key, value. Inserting them
/// in one call skips the per-pair checks of `rb_hash_aset`.
///
/// Not for keys that Ruby hashes by calling a method; see
/// `hash_insert_pairs`.
///
/// SAFETY: GVL held and inside a protect. A String key should be frozen,
/// as for `hash_aset`. Every key is a String, an Integer, a Float, a
/// Symbol, `true`, `false` or `nil`.
pub(crate) unsafe fn hash_from_pairs(pairs: &[VALUE]) -> VALUE {
    let hash = rb_hash_new_capa(c_len(pairs.len() / 2));
    // Ruby reads the pairs two slots at a time and trusts the count to be
    // even; an odd one would have it read past the slice.
    rb_hash_bulk_insert(c_len(pairs.len() & !1), pairs.as_ptr(), hash);
    hash
}

/// Inserts `pairs`, laid out key, value, key, value, into `hash`, which
/// may already hold entries. A key that is already present, or that occurs
/// twice in `pairs`, ends up with the value given last: this is the call
/// Ruby builds its own Hash literals with. So does a key that is `eql?`
/// to one already there without being the same value to the file, as
/// -0.0 is to 0.0: the entry keeps the key it had and takes the new
/// value.
///
/// Not for keys that Ruby hashes by calling a method. This call makes
/// room for all the pairs once and then writes each entry without
/// looking again, calling `hash` on its key first. A `hash` that is Ruby
/// code can return twice, through a continuation, and the second time
/// the entries are written past the room that was made. Ruby has hash
/// functions of its own, which call nothing, for Strings, Integers,
/// Floats, Symbols, `true`, `false` and `nil`; a key of any other kind
/// goes in with `hash_aset`, pair by pair.
///
/// SAFETY: GVL held and inside a protect; `hash` is an unfrozen Hash. A
/// String key should be frozen, as for `hash_aset`. Every key is of one
/// of the kinds just named.
pub(crate) unsafe fn hash_insert_pairs(hash: VALUE, pairs: &[VALUE]) {
    // An even count, for the reason given in `hash_from_pairs`.
    rb_hash_bulk_insert(c_len(pairs.len() & !1), pairs.as_ptr(), hash);
}

/// Yields `value` to the block of the Ruby method that is running.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with a
/// destructor: `break`, `throw` and an exception all leave by longjmp.
pub(crate) unsafe fn yield_value(value: VALUE) {
    rb_yield(value);
}

/// Keeps `value` on the machine stack up to this point, where Ruby's
/// conservative stack scan finds it. Without it the compiler may drop a
/// VALUE that is only used through a pointer into its object.
pub(crate) fn keep_alive(value: &VALUE) {
    let _ = rb_sys::rb_gc_guard!(*value);
}

/// How much stack one step of `stack_headroom` walks down. It has to stay
/// well under the margin Ruby keeps free below the point where its own
/// check starts to fail (about 16 KiB), so that a step taken right after a
/// passing check still lands on mapped stack.
const HEADROOM_STEP: usize = 4096;

/// Whether at least `bytes` of machine stack are free below the caller.
///
/// Ruby looks for a stack that is about to run out only where Ruby code
/// is called or yielded to, and leaves a fixed margin below that point.
/// arrow-rs needs more than the margin and is never checked, so a native
/// call that would start it too close to the end of the stack ends on the
/// guard page. Ruby then raises SystemStackError from a signal handler by
/// jumping over the Rust frames, which works once per thread at best and
/// aborts the process on a fiber.
///
/// Ruby does not tell an extension where the stack of the running fiber
/// ends. It does answer whether a given frame is inside the margin, so
/// this walks down in steps smaller than the margin and asks at each.
pub(crate) fn stack_headroom(_ruby: &Ruby, bytes: usize) -> bool {
    probe(bytes.div_ceil(HEADROOM_STEP))
}

/// Never inlined, and the padding is used on both sides of the recursive
/// call: every level has to be a frame of its own, `HEADROOM_STEP` deep.
/// The padding is not initialized, because only its address matters and
/// writing to it would cost more than the scan of a small file.
#[inline(never)]
fn probe(steps: usize) -> bool {
    let pad = MaybeUninit::<[u8; HEADROOM_STEP]>::uninit();
    black_box(&pad);
    // SAFETY: the caller of `stack_headroom` holds the GVL. The call only
    // compares the address of one of its locals with the bounds of the
    // running stack; it neither raises nor allocates.
    let free = unsafe { ruby_stack_check() } == 0 && (steps == 0 || probe(steps - 1));
    black_box(&pad);
    free
}

fn char_ptr(bytes: &[u8]) -> *const c_char {
    bytes.as_ptr().cast()
}

/// A Rust allocation never exceeds `isize::MAX` bytes, which is `c_long::MAX`
/// on every unix target this crate compiles for.
fn c_len(len: usize) -> c_long {
    len as c_long
}

/// The index of `string`'s encoding, valid for the life of the process.
pub(crate) fn encoding_index(string: RString) -> c_int {
    // SAFETY: reads the object's flags; cannot raise or allocate.
    unsafe { rb_enc_get_index(string.as_raw()) }
}

/// A frozen String of `bytes` in the encoding with index `encoding`, as
/// returned by `encoding_index`.
pub(crate) fn encoded_str(_ruby: &Ruby, bytes: &[u8], encoding: c_int) -> Result<Value, Error> {
    // SAFETY: GVL held, under protect, and the closure captures only Copy
    // data and a borrowed slice.
    let raw = protect(|| unsafe { rb_obj_freeze(new_encoded_str(bytes, encoding)) })?;
    Ok(unsafe { Value::from_raw(raw) })
}

/// SAFETY: GVL held and inside a protect.
unsafe fn new_encoded_str(bytes: &[u8], encoding: c_int) -> VALUE {
    let mut enc = rb_enc_from_index(encoding);
    if enc.is_null() {
        enc = rb_ascii8bit_encoding();
    }
    rb_enc_str_new(char_ptr(bytes), c_len(bytes.len()), enc)
}

/// The `Errno::*` exception for `errno`, with `subject` (the path, as bytes
/// and an encoding index) appended to the message the way `File.open` does.
///
/// Ruby makes the exception by a call of its `initialize`, and looks at
/// the interrupts of the thread when a call returns: a handler of a signal
/// may run here, and capture a continuation that returns from here a
/// second time. So the path is taken by value, and is a Ruby String and
/// no longer this frame's by the time the call is made: there is nothing
/// here for a second return to free again.
pub(crate) fn syserr(ruby: &Ruby, errno: i32, subject: Option<SourcePath>) -> Error {
    // SAFETY: GVL held, under protect, and the closure captures only Copy
    // data and a borrowed path; it allocates, and calls nothing.
    let detail = protect(|| unsafe {
        match &subject {
            Some(path) => new_encoded_str(&path.bytes, path.encoding),
            None => Qnil.into(),
        }
    });
    drop(subject);
    let detail = match detail {
        Ok(detail) => detail,
        Err(error) => return error,
    };
    // SAFETY: as above; the closure captures a number and a VALUE that is
    // an argument of the call it makes.
    let raised = protect(|| unsafe { rb_syserr_new_str(errno, detail) });
    match raised {
        Ok(raw) => match Exception::from_value(unsafe { Value::from_raw(raw) }) {
            Some(exception) => exception.into(),
            None => Error::new(ruby.exception_runtime_error(), "a system error"),
        },
        // Building the exception itself failed (NoMemoryError); report that.
        Err(error) => error,
    }
}

/// The exception of `class` that says `message`, made here and not by
/// magnus when it is raised.
///
/// An exception is made by a call of `initialize`, and Ruby looks at the
/// interrupts of the thread when a call returns: a handler of a signal
/// may run there, and capture a continuation that returns from the call
/// a second time, long after. Whatever the frames of that call own is
/// then freed twice. magnus makes the call with the message in its
/// hands; here the message is a Ruby String, and freed, before the call
/// is made.
pub(crate) fn exception(ruby: &Ruby, class: ExceptionClass, message: String) -> Error {
    // SAFETY: `ruby` proves the GVL is held; under protect, in a closure
    // that captures a borrowed string. It allocates, and calls nothing.
    let text =
        protect(|| unsafe { rb_utf8_str_new(char_ptr(message.as_bytes()), c_len(message.len())) });
    drop(message);
    let text = match text {
        Ok(text) => text,
        Err(error) => return error,
    };
    let class = class.as_raw();
    // SAFETY: as above; the closure captures two VALUEs, the class, which
    // is never freed, and the String, an argument of the call it makes.
    match protect(|| unsafe { rb_exc_new_str(class, text) }) {
        Ok(raw) => match Exception::from_value(unsafe { Value::from_raw(raw) }) {
            Some(exception) => exception.into(),
            // Not reached: an instance of an exception class is one.
            None => Error::new(ruby.exception_runtime_error(), "an exception that is none"),
        },
        // What came of making it: no memory, or what an interrupt raised.
        Err(error) => error,
    }
}

/// `error` as what can be raised without anything being freed after a
/// call into Ruby: an error that is a class and a message becomes the
/// exception itself, by `exception`; one that is an exception already,
/// or a jump, is as it was.
///
/// For the last thing a method of the writer does with an error, when
/// nothing but the error is left in its frames, and for what magnus
/// does with the error of a method of the reader once that has returned
/// (`error::Fail`).
pub(crate) fn raisable(ruby: &Ruby, error: Error) -> Error {
    let class = match error.error_type() {
        ErrorType::Error(class, _) => *class,
        ErrorType::Exception(_) | ErrorType::Jump(_) => return error,
    };
    let message = match error.error_type() {
        ErrorType::Error(_, message) => String::from(message.as_ref()),
        ErrorType::Exception(_) | ErrorType::Jump(_) => String::new(),
    };
    drop(error);
    exception(ruby, class, message)
}

// What a Ruby value holds, for the write path. None of the readers below
// raises, allocates or runs Ruby code, unless it says so: a column of
// plain values is converted without a protect.

/// `true`, `false` and the value that stands for "no value at all", as the
/// raw immediates.
pub(crate) const TRUE: VALUE = Qtrue as VALUE;
pub(crate) const FALSE: VALUE = Qfalse as VALUE;
const UNDEF: VALUE = Qundef as VALUE;

/// SAFETY, for this and the tests of a type below: `value` is an immediate
/// or an object that is alive.
#[inline(always)]
pub(crate) unsafe fn is_array(value: VALUE) -> bool {
    RB_TYPE_P(value, ruby_value_type::RUBY_T_ARRAY)
}

#[inline(always)]
pub(crate) unsafe fn is_hash(value: VALUE) -> bool {
    RB_TYPE_P(value, ruby_value_type::RUBY_T_HASH)
}

#[inline(always)]
pub(crate) unsafe fn is_string(value: VALUE) -> bool {
    RB_TYPE_P(value, ruby_value_type::RUBY_T_STRING)
}

/// Whether `value` is frozen: an object that Ruby code cannot change
/// any more, and never can again.
#[inline(always)]
pub(crate) unsafe fn is_frozen(value: VALUE) -> bool {
    rb_obj_frozen_p(value) == TRUE
}

#[inline(always)]
pub(crate) unsafe fn is_symbol(value: VALUE) -> bool {
    RB_SYMBOL_P(value)
}

/// Whether `value` is an Integer that is no fixnum.
#[inline(always)]
pub(crate) unsafe fn is_bignum(value: VALUE) -> bool {
    RB_TYPE_P(value, ruby_value_type::RUBY_T_BIGNUM)
}

/// The Integer that the fixnum `value` holds; `None` if it is no fixnum.
#[inline(always)]
pub(crate) fn fixnum_value(value: VALUE) -> Option<i64> {
    // A fixnum is its integer shifted left by one, with the lowest bit
    // set: the arithmetic shift gives the integer back.
    FIXNUM_P(value).then_some(((value as isize) >> 1) as i64)
}

/// What `rb_integer_pack` is asked for: the two's complement of the
/// Integer, least significant byte first.
const PACK: c_int = (INTEGER_PACK_LITTLE_ENDIAN | INTEGER_PACK_2COMP) as c_int;

/// The Integer `value` in 64 bits of two's complement, and what
/// `rb_integer_pack` says of its sign: 0 for zero, 1 for a positive
/// Integer below 2^64 and -1 for a negative one from -2^64 up, in which
/// case the bits are the low 64 of it; 2 and -2 for one outside of that.
///
/// Unlike `rb_num2ll`, this never raises, and it calls no `to_int`.
///
/// SAFETY: `value` is an Integer that is alive.
unsafe fn packed(value: VALUE) -> (c_int, u64) {
    let mut word = 0u64;
    let sign = rb_integer_pack(
        value,
        (&raw mut word).cast::<c_void>(),
        1,
        // `size_t`, which is not `usize` in every binding.
        size_of::<u64>() as _,
        0,
        PACK,
    );
    (sign, word)
}

/// The Integer `value` as an `i64`; `None` if it does not fit.
///
/// The sign has to be looked at as well as the bits: the call reports an
/// overflow of 64 unsigned bits only, so 2^63 comes back as the bits of
/// -2^63 with a positive sign.
///
/// SAFETY: `value` is an Integer that is alive.
pub(crate) unsafe fn bignum_i64(value: VALUE) -> Option<i64> {
    let (sign, word) = packed(value);
    let signed = word as i64;
    match sign {
        0 => Some(0),
        1 if signed >= 0 => Some(signed),
        -1 if signed < 0 => Some(signed),
        _ => None,
    }
}

/// The Integer `value` as a `u64`; `None` if it does not fit.
///
/// SAFETY: `value` is an Integer that is alive.
pub(crate) unsafe fn bignum_u64(value: VALUE) -> Option<u64> {
    match packed(value) {
        (0 | 1, word) => Some(word),
        _ => None,
    }
}

/// The Integer `value` as an `i128`; `None` if it does not fit.
///
/// As for `bignum_i64`, with two words: the call says whether 128
/// unsigned bits hold the Integer, and the sign has to agree with the
/// top bit of what it wrote.
///
/// SAFETY: `value` is an Integer that is alive.
pub(crate) unsafe fn bignum_i128(value: VALUE) -> Option<i128> {
    let mut words = [0u64; 2];
    let sign = rb_integer_pack(
        value,
        words.as_mut_ptr().cast::<c_void>(),
        2,
        // `size_t`, which is not `usize` in every binding.
        size_of::<u64>() as _,
        0,
        PACK,
    );
    // The least significant word first, as `PACK` asks for.
    let [low, high] = words;
    let signed = ((u128::from(high) << 64) | u128::from(low)) as i128;
    match sign {
        0 => Some(0),
        1 if signed >= 0 => Some(signed),
        -1 if signed < 0 => Some(signed),
        _ => None,
    }
}

/// The double a flonum holds: `flonum` the other way round. The tag took
/// the place of the two highest bits of the exponent, and the bit that
/// follows them says which two they were.
#[inline(always)]
#[allow(
    clippy::unnecessary_cast,
    reason = "a VALUE is not a u64 on every target"
)]
fn flonum_value(value: VALUE) -> f64 {
    const ZERO: u64 = 0x8000_0000_0000_0002;
    let bits = value as u64;
    if bits == ZERO {
        return 0.0;
    }
    let follows = bits >> 63;
    f64::from_bits(((2 - follows) | (bits & !0b11)).rotate_right(3))
}

/// The double of the Float `value`; `None` if it is no Float.
///
/// SAFETY: `value` is an immediate or an object that is alive.
#[inline(always)]
pub(crate) unsafe fn float_value(value: VALUE) -> Option<f64> {
    if FLONUM_P(value) {
        Some(flonum_value(value))
    } else if RB_FLOAT_TYPE_P(value) {
        Some(rb_float_value(value))
    } else {
        None
    }
}

/// The String of the name of `symbol`, which the Symbol itself keeps: no
/// allocation.
///
/// SAFETY: `symbol` is a Symbol that is alive.
#[inline(always)]
pub(crate) unsafe fn symbol_string(symbol: VALUE) -> VALUE {
    rb_sym2str(symbol)
}

/// The bytes of a String as they are at one moment. Like `Slots`, the
/// view is only good until the next call into Ruby.
#[derive(Clone, Copy)]
pub(crate) struct Bytes {
    first: *const u8,
    len: usize,
}

impl Bytes {
    /// SAFETY: GVL held; `string` is a String, kept alive by the caller.
    #[inline(always)]
    pub(crate) unsafe fn of(string: VALUE) -> Self {
        Self {
            first: RSTRING_PTR(string).cast::<u8>(),
            len: usize::try_from(RSTRING_LEN(string)).unwrap_or(0),
        }
    }

    #[inline(always)]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Where the bytes are; null if there are none.
    ///
    /// The pointer is as good as the view: until the next call into Ruby.
    #[inline(always)]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        if self.len == 0 {
            std::ptr::null()
        } else {
            self.first
        }
    }

    /// Copies the bytes to `target`.
    ///
    /// SAFETY: GVL held, and no call into Ruby was made since `of`;
    /// `target` has room for `len` bytes.
    #[inline(always)]
    pub(crate) unsafe fn copy_to(&self, target: *mut u8) {
        if self.len > 0 && !self.first.is_null() {
            std::ptr::copy_nonoverlapping(self.first, target, self.len);
        }
    }

    /// Whether these are the bytes of `text`.
    ///
    /// SAFETY: GVL held, and no call into Ruby was made since `of`.
    pub(crate) unsafe fn equals(&self, text: &str) -> bool {
        if self.len == 0 || self.first.is_null() {
            return text.is_empty();
        }
        std::slice::from_raw_parts(self.first, self.len) == text.as_bytes()
    }

    /// The bytes as a slice, for reading them where they are.
    ///
    /// SAFETY: GVL held, and no call into Ruby was made since `of`, nor
    /// is one made for as long as the slice is used: it promises the
    /// compiler bytes that stay where they are and as they are, which is
    /// more than a String does once Ruby code runs.
    #[inline(always)]
    pub(crate) unsafe fn as_slice<'a>(&self) -> &'a [u8] {
        if self.len == 0 || self.first.is_null() {
            return &[];
        }
        std::slice::from_raw_parts(self.first, self.len)
    }

    /// The bytes as text, for a message.
    ///
    /// SAFETY: GVL held, and no call into Ruby was made since `of`.
    unsafe fn text(&self) -> String {
        if self.len == 0 || self.first.is_null() {
            return String::new();
        }
        String::from_utf8_lossy(std::slice::from_raw_parts(self.first, self.len)).into_owned()
    }
}

const ASCII_ONLY: c_int = ruby_coderange_type::RUBY_ENC_CODERANGE_7BIT as c_int;
const VALID: c_int = ruby_coderange_type::RUBY_ENC_CODERANGE_VALID as c_int;

/// The index Ruby has for UTF-8, for `is_utf8_text`.
#[inline(always)]
pub(crate) fn utf8_index() -> c_int {
    UTF8.load(Ordering::Relaxed)
}

/// Whether the bytes of `string` are UTF-8 text as they stand: nothing
/// but ASCII in an encoding that ASCII is part of, or valid UTF-8 in a
/// String that says it is UTF-8.
///
/// Ruby keeps what it found out about the bytes of a String in the
/// String, so this scans them only for one that was never asked. It calls
/// nothing ASCII-only that is not: UTF-16 text of ASCII letters has a zero
/// byte in every character, and is "valid" here, in an encoding that is
/// not UTF-8.
///
/// SAFETY: GVL held; `string` is a String that is alive.
#[inline(always)]
pub(crate) unsafe fn is_utf8_text(string: VALUE, utf8: c_int) -> bool {
    let range = rb_enc_str_coderange(string);
    range == ASCII_ONLY || (range == VALID && ENCODING_GET(string) == utf8)
}

/// Whether `string` is nothing but ASCII characters: bytes below 128 in
/// an encoding that ASCII is part of. See `is_utf8_text`.
///
/// SAFETY: GVL held; `string` is a String that is alive.
#[inline(always)]
pub(crate) unsafe fn is_ascii_text(string: VALUE) -> bool {
    rb_enc_str_coderange(string) == ASCII_ONLY
}

/// The name of the encoding of `string`, for a message.
pub(crate) fn encoding_name(_ruby: &Ruby, string: VALUE) -> String {
    // SAFETY: `_ruby` proves the GVL is held, and the caller keeps the
    // String alive. An encoding and its name live as long as the process.
    unsafe {
        let encoding = rb_enc_get(string);
        if encoding.is_null() || (*encoding).name.is_null() {
            return "an unknown encoding".to_owned();
        }
        CStr::from_ptr((*encoding).name)
            .to_string_lossy()
            .into_owned()
    }
}

/// What `hash` holds for `key`; `None` if it has no such key. A default
/// of the Hash is not asked.
///
/// SAFETY: GVL held and inside a protect: a key is compared by `eql?`,
/// which is Ruby code if someone redefined it for Strings.
#[inline(always)]
pub(crate) unsafe fn hash_lookup(hash: VALUE, key: VALUE) -> Option<VALUE> {
    let found = rb_hash_lookup2(hash, key, UNDEF);
    (found != UNDEF).then_some(found)
}

/// How many pairs `hash` holds.
///
/// SAFETY: GVL held; `hash` is a Hash that is alive.
#[inline(always)]
pub(crate) unsafe fn hash_size(hash: VALUE) -> usize {
    RHASH_SIZE(hash)
}

/// Calls `visit` with every key of `hash`, until it returns `false`.
///
/// SAFETY: GVL held and inside a protect, for the Hash raises if it is
/// changed while it is gone through. `visit` runs in a frame that Ruby
/// calls: it must neither panic nor call Ruby.
pub(crate) unsafe fn hash_each_key(hash: VALUE, visit: &mut dyn FnMut(VALUE) -> bool) {
    unsafe extern "C" fn each(key: VALUE, _value: VALUE, visit: VALUE) -> c_int {
        // SAFETY: `visit` is the pointer passed below, to a reference that
        // outlives the iteration.
        let visit = &mut *(visit as *mut &mut dyn FnMut(VALUE) -> bool);
        if visit(key) {
            st_retval::ST_CONTINUE as c_int
        } else {
            st_retval::ST_STOP as c_int
        }
    }
    let mut visit = visit;
    rb_hash_foreach(hash, Some(each), (&raw mut visit) as VALUE);
}

/// The Symbol with the name the String `name` holds. It is one that the
/// GC may free, unlike a Symbol made from an ID: the caller has to root
/// it before its next Ruby call.
pub(crate) fn symbol_value(_ruby: &Ruby, name: VALUE) -> Result<VALUE, Error> {
    // SAFETY: `_ruby` proves the GVL is held, the call runs under protect,
    // and the closure captures only a VALUE.
    protect(|| unsafe { rb_str_intern(name) })
}

/// Tells the GC, from the mark hook of a wrapped struct, that the struct
/// holds `value`: the object then stays alive, and stays where it is.
pub(crate) fn mark(_marker: &Marker, value: VALUE) {
    // SAFETY: `_marker` proves that the GC is marking, which is when this
    // may be called; an immediate is ignored.
    unsafe { rb_gc_mark(value) }
}

/// What a value is, for the message of a value that was refused: the name
/// of its class, and its digits if it is a number.
pub(crate) struct Described {
    pub(crate) class: String,
    pub(crate) number: Option<String>,
    /// About how many digits an Integer has that is too long to print:
    /// it then has no `number`.
    pub(crate) digits: Option<usize>,
}

/// The most bytes of an Integer whose digits are worked out for a
/// message: ten thousand digits, give or take. Ruby takes seconds to
/// print an Integer of a million, and a message shows forty.
const MOST_PRINTED_BYTES: usize = 4096;

/// About how many decimal digits the Integer `value` has, if it has more
/// bytes than `MOST_PRINTED_BYTES`: its bits times the decimal digits in
/// a bit, which is right or one too many.
///
/// SAFETY: `value` is an Integer that is alive.
unsafe fn long_digits(value: VALUE) -> Option<usize> {
    let mut unused: c_int = 0;
    let bytes = rb_absint_size(value, &raw mut unused) as usize;
    let unused = usize::try_from(unused).unwrap_or(0);
    (bytes > MOST_PRINTED_BYTES).then(|| {
        let bits = bytes.saturating_mul(8).saturating_sub(unused);
        (bits as f64 * std::f64::consts::LOG10_2) as usize + 1
    })
}

/// Describes `value` without calling a method of it: neither `inspect`
/// nor `to_s` nor `class`, each of which may be anything.
pub(crate) fn describe(_ruby: &Ruby, value: VALUE) -> Described {
    let named = |class: &str, number| Described {
        class: class.to_owned(),
        number,
        digits: None,
    };
    if value == NIL {
        return named("nil", None);
    }
    if value == TRUE {
        return named("true", None);
    }
    if value == FALSE {
        return named("false", None);
    }
    if let Some(integer) = fixnum_value(value) {
        return named("Integer", Some(integer.to_string()));
    }
    // SAFETY: `_ruby` proves the GVL is held, and the caller keeps `value`
    // alive. The two calls that allocate run under protect, in closures
    // that capture only a VALUE.
    unsafe {
        if let Some(float) = float_value(value) {
            return named("Float", Some(float_text(float)));
        }
        if is_bignum(value) {
            let digits = long_digits(value);
            let number = match digits {
                Some(_) => None,
                None => text_of(protect(|| rb_big2str(value, 10))),
            };
            return Described {
                digits,
                ..named("Integer", number)
            };
        }
        let class = text_of(protect(|| rb_class_name(rb_obj_class(value))));
        named(class.as_deref().unwrap_or("an object"), None)
    }
}

/// A double as Ruby prints one, as far as that takes no call into Ruby.
fn float_text(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value.is_infinite() {
        (if value > 0.0 { "Infinity" } else { "-Infinity" }).to_owned()
    } else {
        format!("{value:?}")
    }
}

/// The text of the String a call returned; `None` if the call raised, or
/// returned something else.
///
/// SAFETY: GVL held; no call into Ruby was made since `made` was.
unsafe fn text_of(made: Result<VALUE, Error>) -> Option<String> {
    let string = made.ok()?;
    if !is_string(string) {
        return None;
    }
    let text = Bytes::of(string).text();
    keep_alive(&string);
    Some(text)
}

/// A new exception of `class` with `message`, extended with `module` and
/// with `@row` and `@column` set: what `Parket::RowError` reads.
///
/// The exception is built here rather than by magnus so that it can be
/// given the module and the two values before anyone sees it. Extending
/// an object calls no hook of the module. But making it calls its
/// `initialize`, and a call may return twice; see `exception`. So the
/// message is taken by value, and is Ruby's before the call is made.
pub(crate) fn row_exception(
    ruby: &Ruby,
    class: VALUE,
    module: VALUE,
    message: String,
    row: u64,
    column: VALUE,
) -> Error {
    // SAFETY: GVL held, under protect, and the closure captures a
    // borrowed string. It allocates, and calls nothing.
    let text =
        protect(|| unsafe { rb_utf8_str_new(char_ptr(message.as_bytes()), c_len(message.len())) });
    drop(message);
    let text = match text {
        Ok(text) => text,
        Err(error) => return error,
    };
    // SAFETY: GVL held, under protect, and the closure captures only Copy
    // data. The exception is on this stack from the moment it exists.
    let made = protect(|| unsafe {
        let exception = rb_exc_new_str(class, text);
        rb_extend_object(exception, module);
        rb_ivar_set(exception, rb_intern2(char_ptr(b"@row"), 4), uint(row));
        rb_ivar_set(exception, rb_intern2(char_ptr(b"@column"), 7), column);
        exception
    });
    match made {
        Ok(raw) => match Exception::from_value(unsafe { Value::from_raw(raw) }) {
            Some(exception) => exception.into(),
            None => Error::new(ruby.exception_runtime_error(), "a row error that is none"),
        },
        // Building the exception itself failed (NoMemoryError); report that.
        Err(error) => error,
    }
}

/// The text of `value` if it is a String or a Symbol: what a column would
/// be named by it. For a message.
pub(crate) fn name_text(value: VALUE) -> Option<String> {
    // SAFETY: the caller holds the GVL and keeps `value` alive; the bytes
    // are read before any call into Ruby.
    unsafe {
        if is_string(value) {
            Some(Bytes::of(value).text())
        } else if is_symbol(value) {
            Some(Bytes::of(symbol_string(value)).text())
        } else {
            None
        }
    }
}

/// The Rust value that the Ruby object `value` wraps, if it is one that
/// wraps a `T`; `None` for every other value, whatever it is.
///
/// This is what magnus does to hand a method its receiver as `&T`, minus
/// the protect it does it under: magnus asks Ruby for the value through a
/// call that raises for an object of another type, and has to catch that.
/// The question here is one that is answered and never raised about, and
/// the answer is the same. For `Writer#<<`, which asks it once per row,
/// the protect was a quarter of the row: 17 ns of 73.
///
/// SAFETY: GVL held; `value` is an immediate or an object that is alive.
/// The reference is good for as long as the object is: the caller keeps
/// `value` where the GC finds it for as long as it uses the reference.
#[inline]
pub(crate) unsafe fn wrapped<'a, T: TypedData>(value: VALUE) -> Option<&'a T> {
    // `DataType` is `repr(transparent)` over the struct Ruby is given for
    // the type, so a reference to the one is a pointer to the other.
    let data_type = std::ptr::from_ref(T::data_type()).cast::<rb_data_type_t>();
    if rb_typeddata_is_kind_of(value, data_type) == 0 {
        return None;
    }
    // The object was made by magnus for a `T`: its data is the box of
    // one. An object whose data was never set has none.
    RTYPEDDATA_GET_DATA(value).cast::<T>().as_ref()
}

/// Whether `value` is an instance of `class` or of a class that has it
/// among its ancestors. Asks no method of `value`.
///
/// SAFETY: GVL held; `value` is an immediate or an object that is alive,
/// and `class` a class.
pub(crate) unsafe fn is_kind_of(value: VALUE, class: VALUE) -> bool {
    rb_obj_is_kind_of(value, class) == TRUE
}

/// What the instance variable `name` ("@data") of `object` holds; `nil`
/// if it was never set. No method of the object is called for it.
///
/// SAFETY: GVL held and inside a protect, for the name is interned;
/// `object` is alive.
pub(crate) unsafe fn ivar(object: VALUE, name: &'static str) -> VALUE {
    rb_ivar_get(
        object,
        rb_intern2(char_ptr(name.as_bytes()), c_len(name.len())),
    )
}

/// Calls the method `method` of `receiver` without arguments, whatever
/// the method's visibility.
///
/// The method is Ruby code as far as the caller can tell: it may raise,
/// and it may do anything to any object it can reach.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with a
/// destructor.
pub(crate) unsafe fn call0(receiver: VALUE, method: &'static str) -> VALUE {
    let method = rb_intern2(char_ptr(method.as_bytes()), c_len(method.len()));
    rb_funcallv(receiver, method, 0, std::ptr::null())
}

/// Whether `value` is a Time, or of a class that has Time among its
/// ancestors. Asks no method of `value`: an object that only says it is
/// a Time, as an `ActiveSupport::TimeWithZone` does, is none.
///
/// SAFETY: GVL held; `value` is an immediate or an object that is alive.
#[inline(always)]
pub(crate) unsafe fn is_time(value: VALUE) -> bool {
    rb_obj_is_kind_of(value, rb_cTime) == TRUE
}

/// Whether `value` is an object of the kind that a class written in Ruby
/// or in an extension makes: not an immediate, and not a String, a
/// number, an Array or any other object that Ruby itself lays out.
///
/// SAFETY: `value` is an immediate or an object that is alive.
#[inline(always)]
pub(crate) unsafe fn is_plain_object(value: VALUE) -> bool {
    RB_TYPE_P(value, ruby_value_type::RUBY_T_OBJECT)
        || RB_TYPE_P(value, ruby_value_type::RUBY_T_DATA)
        || RB_TYPE_P(value, ruby_value_type::RUBY_T_STRUCT)
}

/// The instant of the Time `time`, in whatever zone it is: the seconds
/// since the epoch, rounded down, and the nanoseconds past them, from 0
/// to 999,999,999. One nanosecond before the epoch is -1 second and
/// 999,999,999; what a Time holds below a nanosecond is dropped. The
/// Time is not changed.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with
/// a destructor; `time` is a Time, by `is_time`, for the call takes an
/// Integer or a Float as well and reads it as seconds. It raises
/// ArgumentError for a Time whose seconds this platform's `time_t` cannot
/// hold and TypeError for one that was allocated and never initialized,
/// and for a Time far from the epoch it divides Integers that Ruby keeps
/// on the heap, by a call of `Integer#divmod` that can be redefined.
#[inline(always)]
#[allow(
    clippy::unnecessary_cast,
    reason = "the fields of a timespec are not i64 on every target"
)]
pub(crate) unsafe fn time_instant(time: VALUE) -> (i64, i64) {
    let moment = rb_time_timespec(time);
    (moment.tv_sec as i64, moment.tv_nsec as i64)
}

/// The offset of the Time `time` from UTC, in seconds: an Integer for a
/// Time in UTC, in the local zone or at an offset of whole seconds, and
/// a Rational for one made with a fraction of a second in its offset.
/// What `Time#utc_offset` returns, without the call, and so whatever a
/// subclass has made of that method. The Time is not changed for anyone
/// who looks at it: it works out its fields if it never had to before.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with
/// a destructor; `time` is a Time, by `is_time`. It raises as
/// `time_instant` does, and ArgumentError where the operating system
/// cannot say what the local time of the instant is, and for a Time in
/// the zone of an object it may ask that object.
#[inline(always)]
pub(crate) unsafe fn time_offset(time: VALUE) -> VALUE {
    rb_time_utc_offset(time)
}

/// The ID of the method `name`, good for as long as the process.
pub(crate) fn intern(_ruby: &Ruby, name: &'static str) -> ID {
    // SAFETY: `_ruby` proves the GVL is held; the name is entered in the
    // table of Symbols that are never collected.
    unsafe { rb_intern2(char_ptr(name.as_bytes()), c_len(name.len())) }
}

/// Calls the method `method` of `receiver` without arguments, whatever
/// the method's visibility. `call0` with an ID that was looked up before.
///
/// The method is Ruby code as far as the caller can tell: it may raise,
/// it may do anything to any object it can reach, and it may capture a
/// continuation that returns from this call a second time.
///
/// SAFETY: GVL held and inside a protect whose closure owns nothing with a
/// destructor.
#[inline(always)]
pub(crate) unsafe fn call0_by(receiver: VALUE, method: ID) -> VALUE {
    rb_funcallv(receiver, method, 0, std::ptr::null())
}

/// `call0_by` for a receiver that may have no such method: `None` then,
/// and nothing is raised. Whether it has one is asked the way Ruby asks,
/// which runs the `respond_to?` and the `respond_to_missing?` of the
/// receiver if it defines them.
///
/// SAFETY: as for `call0_by`.
#[inline(always)]
pub(crate) unsafe fn call0_if_any(receiver: VALUE, method: ID) -> Option<VALUE> {
    let returned = rb_check_funcall(receiver, method, 0, std::ptr::null());
    (returned != UNDEF).then_some(returned)
}

/// The text that the method `method` of `value` returns, for a message;
/// `None` if the call raises, or returns something that is no String.
/// For a method the caller knows to be the value's own way of printing
/// itself, and never `inspect`.
pub(crate) fn printed(_ruby: &Ruby, value: VALUE, method: ID) -> Option<String> {
    // SAFETY: `_ruby` proves the GVL is held and the caller keeps `value`
    // alive; the call runs under protect, in a closure that captures a
    // VALUE and a number, and what it returns is read at once.
    unsafe { text_of(protect(|| call0_by(value, method))) }
}

/// Calls the method `write` (its ID) of `io` with a new binary String
/// that holds a copy of the `len` bytes at `bytes`, and returns what the
/// method returns. A copy, because whoever is given the String may keep
/// it: it must not be memory that the writer goes on to reuse.
///
/// With `consumes`, the method is one that is known to be done with the
/// String when it returns, and the String is emptied then: its bytes are
/// freed at once, where they would wait for the collector otherwise.
/// Emptying a String is safe whatever became of it, also if the method
/// kept it after all; one that it froze is left as it is.
///
/// The method is Ruby code as far as the caller can tell. It may raise,
/// be interrupted, call the writer, and capture a continuation that
/// returns from this call a second time: the caller looks at its own
/// state before it looks at anything else when this returns.
///
/// SAFETY: `io` is alive, and stays where it is: the writer's mark hook
/// reports it. `bytes` points to `len` bytes that nothing frees, moves or
/// writes to before the String is made, which is before any Ruby code
/// runs. The call runs under protect, in a closure that captures a
/// VALUE, an ID, a pointer and a length: a jump out of it skips no
/// destructor.
pub(crate) unsafe fn io_write(
    _ruby: &Ruby,
    io: VALUE,
    write: ID,
    bytes: *const u8,
    len: usize,
    consumes: bool,
) -> Result<VALUE, Error> {
    protect(|| {
        let string = rb_str_new(bytes.cast::<c_char>(), c_len(len));
        // The String is an argument of the call, read through a pointer
        // to this frame: on the machine stack for as long as the call.
        let returned = call(io, write, string);
        if consumes && rb_obj_frozen_p(string) != TRUE {
            rb_str_resize(string, 0);
        }
        returned
    })
}

/// The most characters of an exception's message that `raised_text`
/// repeats.
const MOST_MESSAGE_CHARS: usize = 200;

/// What the exception `exception` says, for the text of a later error
/// that names it: the name of its class, and its message if it was
/// raised with a String for one. No method of the exception is called:
/// `message` and `to_s` may be anything.
pub(crate) fn raised_text(_ruby: &Ruby, exception: VALUE) -> String {
    // SAFETY: `_ruby` proves the GVL is held and the caller keeps
    // `exception` alive. The calls that allocate or intern run under
    // protect, in closures that capture only a VALUE; what they return
    // is read at once.
    unsafe {
        let class = text_of(protect(|| rb_class_name(rb_obj_class(exception))));
        // Where `Exception#initialize` keeps the message it is given.
        let message = text_of(protect(|| {
            rb_attr_get(exception, rb_intern2(char_ptr(b"mesg"), 4))
        }));
        let class = class.unwrap_or_else(|| "an exception".to_owned());
        match message {
            Some(message) if !message.is_empty() => {
                let mut short: String = message.chars().take(MOST_MESSAGE_CHARS).collect();
                if short.len() < message.len() {
                    short.push('…');
                }
                format!("{class}: {short}")
            }
            _ => class,
        }
    }
}
