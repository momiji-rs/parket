//! Runs a wait with the GVL released. Where Ruby is to act on interrupts
//! when the wait is over, it is asked to once the GVL is back, under a
//! protect, so that an interrupt unwinds Rust frames normally. It is never
//! asked before the wait or during it: what Ruby runs for an interrupt may
//! be a handler of a signal, and a handler may capture a continuation,
//! which puts the frames it was captured in back on the stack whenever it
//! is called. A frame that came back from before the wait would make the
//! wait again, and do again whatever is done there.
//!
//! These are the raw `rb_*` calls that live outside `ffi.rs`: the two
//! callbacks they take run where no other Ruby API may be used, and that
//! rule is easier to keep, and to review, in a file that holds nothing
//! else.

use std::{
    os::raw::c_void,
    panic::{self, AssertUnwindSafe},
    ptr,
};

use magnus::{Error, RModule, Ruby};
use rb_sys::rb_thread_call_without_gvl2;

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}

/// Something the calling Ruby thread can block on while other Ruby threads
/// run.
///
/// Neither method may call Ruby, allocate a Ruby object or raise: `block`
/// runs without the GVL, and `unblock` on whichever thread is interrupting
/// this one.
pub(crate) trait Blocking: Sync {
    /// Waits. Returns when there is something for the caller to do, or
    /// soon after `unblock` was called, whichever comes first.
    fn block(&self);

    /// Makes a `block` that is running, or the next one to start, return.
    /// Ruby calls it when the waiting thread has an interrupt to look at:
    /// `Thread#kill`, `Thread#raise`, `Timeout`, a signal, or the VM
    /// shutting down.
    fn unblock(&self);
}

/// What Ruby calls without the GVL.
///
/// SAFETY: `data` is the `&B` that the caller was given, which outlives
/// the call.
unsafe extern "C" fn block<B: Blocking>(data: *mut c_void) -> *mut c_void {
    let blocking = &*data.cast_const().cast::<B>();
    // A panic must not unwind into Ruby's C frames. There is nothing
    // to report it to either: the caller looks again and waits again.
    let _ = panic::catch_unwind(AssertUnwindSafe(|| blocking.block()));
    // Anything but null, which is what Ruby returns for a wait it did
    // not make: see `without_gvl_or_interrupts`.
    data
}

/// What Ruby calls to cut `block` short.
///
/// SAFETY: as for `block`. Ruby calls this from another thread while
/// `block` may be running, which is why `B` has to be `Sync`.
unsafe extern "C" fn unblock<B: Blocking>(data: *mut c_void) {
    let blocking = &*data.cast_const().cast::<B>();
    let _ = panic::catch_unwind(AssertUnwindSafe(|| blocking.unblock()));
}

/// Releases the GVL, runs `blocking.block()`, takes the GVL back, and
/// then has Ruby look at the interrupts of the thread.
///
/// An interrupt that arrives during the wait calls `blocking.unblock()`,
/// and Ruby acts on it when the wait is over: an exception or a kill
/// comes back as the `Err`, raised from inside a protect, so the
/// caller's frames unwind as for any other error. An interrupt that Ruby
/// is told to defer (`Thread.handle_interrupt`) comes back as `Ok` with
/// the wait cut short, so the caller has to look at what it waited for
/// again, and wait again if it is not there.
///
/// With an interrupt already waiting, `block` is not called at all: Ruby
/// looks at the interrupt, and the caller, as after a wait that was cut
/// short, finds nothing changed and asks again. A caller that does
/// something with the GVL held before it gets here, and would do it again
/// before it asks again, uses `without_gvl_or_interrupts` and what that
/// returns: see there.
///
/// Ruby runs code of its own choosing when it looks: a handler of a
/// signal, the other threads. That happens after `block` has returned
/// and nowhere else, which is why this is not `rb_thread_call_without_gvl`:
/// that looks on its way in as well, before `block` has run. A
/// continuation captured there holds a frame that has the whole wait
/// still to make; one captured here holds a frame that only has to
/// return, to a caller that asks whether it is still the one under way
/// before it looks at anything else.
pub(crate) fn without_gvl<B: Blocking>(ruby: &Ruby, blocking: &B) -> Result<(), Error> {
    let _ = without_gvl_or_interrupts(ruby, blocking);
    ruby.thread_check_ints()
}

/// As `without_gvl`, for a wait that must run no Ruby code: Ruby does
/// not act on an interrupt here. One that arrives calls
/// `blocking.unblock()` and stays for Ruby to act on at its next
/// opportunity, and with one already waiting, `block` is not called at
/// all.
///
/// Returns whether `block` was called: whether the GVL was let go of.
/// What keeps Ruby from making the wait is anything it has noted down
/// for the thread, and the note it has most often is its timer's, that
/// another thread wants the GVL: the moment the wait is there for. Ruby
/// takes the note off when it next looks at the interrupts, without
/// necessarily letting the other thread run. So a caller that waits with
/// the GVL held for a while before each wait without it has to come
/// straight back after a `false`. One that held it for that while again
/// found the note there again when the clock of the machine was coarse,
/// and never let go at all: on a runner of CI another thread got 7 turns
/// in 730 ms beside a writer that was waiting all the time.
///
/// For a wait that is made while an error or a `break` is on its way out
/// of a scan. Ruby code that ran in between, a signal handler say, could
/// replace what Ruby has noted down to resume that jump with, which an
/// extension has no means to put back.
pub(crate) fn without_gvl_or_interrupts<B: Blocking>(_ruby: &Ruby, blocking: &B) -> bool {
    let data = ptr::from_ref(blocking).cast_mut().cast::<c_void>();
    // SAFETY: `_ruby` proves the GVL is held, which this call requires on
    // entry. It checks for no interrupt and so raises nothing.
    let returned =
        unsafe { rb_thread_call_without_gvl2(Some(block::<B>), data, Some(unblock::<B>), data) };
    // What `block` returns, or null for a wait that was not made.
    !returned.is_null()
}
