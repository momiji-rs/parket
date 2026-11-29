//! The only module allowed to call raw `rb_*` functions: fixnums, strings,
//! arrays, hashes, time, system errors, and the protect + yield helpers.
//! Keeping them in one file keeps the unsafe surface reviewable.
//!
//! Every raw call that can raise runs inside `protect`, and the closure
//! handed to `protect` borrows its inputs instead of owning them. A Ruby
//! exception is a longjmp, which skips destructors, so anything with a
//! `Drop` has to live in the caller's frame.

use std::{
    hint::black_box,
    mem::MaybeUninit,
    os::raw::{c_char, c_int, c_long},
};

use magnus::{
    rb_sys::{protect, AsRawValue, FromRawValue},
    Error, Exception, RModule, RString, Ruby, Value,
};
use rb_sys::{
    rb_ary_cat, rb_ary_hidden_new, rb_ary_new_capa, rb_ary_new_from_values, rb_ary_push,
    rb_ary_resize, rb_ary_store, rb_ascii8bit_encoding, rb_eRuntimeError, rb_enc_from_index,
    rb_enc_get_index, rb_enc_interned_str, rb_enc_str_new, rb_exc_new, rb_exc_raise, rb_funcallv,
    rb_hash_aset, rb_hash_bulk_insert, rb_hash_new_capa, rb_id2sym, rb_intern2, rb_ll2inum,
    rb_obj_freeze, rb_obj_freeze_inline, rb_str_new, rb_syserr_new_str, rb_time_timespec_new,
    rb_ull2inum, rb_utf8_encoding, rb_utf8_str_new, rb_yield, ruby_stack_check,
    special_consts::FIXNUM_MAX, timespec, Qfalse, Qnil, Qtrue, FIXABLE, LONG2FIX, RARRAY_CONST_PTR,
    RARRAY_LEN,
};

pub(crate) use rb_sys::{ID, VALUE};

/// `nil`, as the raw immediate.
pub(crate) const NIL: VALUE = Qnil as VALUE;

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}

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
pub(crate) fn syserr(ruby: &Ruby, errno: i32, subject: Option<(&[u8], c_int)>) -> Error {
    // SAFETY: GVL held, under protect, and the closure captures only Copy
    // data and borrowed slices.
    let raised = protect(|| unsafe {
        let detail = match subject {
            Some((bytes, encoding)) => new_encoded_str(bytes, encoding),
            None => Qnil.into(),
        };
        rb_syserr_new_str(errno, detail)
    });
    match raised {
        Ok(raw) => match Exception::from_value(unsafe { Value::from_raw(raw) }) {
            Some(exception) => exception.into(),
            None => Error::new(
                ruby.exception_runtime_error(),
                format!("system error {errno}"),
            ),
        },
        // Building the exception itself failed (NoMemoryError); report that.
        Err(error) => error,
    }
}
