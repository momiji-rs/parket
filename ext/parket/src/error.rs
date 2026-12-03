//! Exception classes, `ScanError` (the failure type that crosses threads),
//! its mapping from arrow-rs errors and onto Ruby exceptions, and `guard`,
//! which turns an arrow-rs panic into an ordinary error.

use std::{
    any::Any,
    cell::Cell,
    io,
    mem::MaybeUninit,
    panic::{self, AssertUnwindSafe, PanicHookInfo},
    sync::Once,
    thread,
};

use magnus::{rb_sys::AsRawValue, value::Lazy, Error, ExceptionClass, Module, RModule, Ruby};
use parquet::errors::ParquetError;

use crate::{
    ffi::{self, VALUE},
    source::{ClosedRead, SourcePath},
};

pub(crate) static ERROR: Lazy<ExceptionClass> = Lazy::new(|ruby| lookup(ruby, "Error"));
pub(crate) static FORMAT_ERROR: Lazy<ExceptionClass> =
    Lazy::new(|ruby| lookup(ruby, "FormatError"));
pub(crate) static UNSUPPORTED_ERROR: Lazy<ExceptionClass> =
    Lazy::new(|ruby| lookup(ruby, "UnsupportedError"));
pub(crate) static COLUMN_NOT_FOUND_ERROR: Lazy<ExceptionClass> =
    Lazy::new(|ruby| lookup(ruby, "ColumnNotFoundError"));
pub(crate) static CLOSED_ERROR: Lazy<ExceptionClass> =
    Lazy::new(|ruby| lookup(ruby, "ClosedError"));

/// `Parket::RowError`, the module a value error of the writer is extended
/// with. `lib/parket/writer.rb` gives it its two readers.
static ROW_ERROR: Lazy<RModule> = Lazy::new(|ruby| {
    ruby.class_object()
        .const_get::<_, RModule>("Parket")
        .and_then(|module| module.const_get("RowError"))
        .expect("error::init defines and forces the module before any other code can ask for it")
});

const SUBCLASSES: [(&str, &Lazy<ExceptionClass>); 4] = [
    ("FormatError", &FORMAT_ERROR),
    ("UnsupportedError", &UNSUPPORTED_ERROR),
    ("ColumnNotFoundError", &COLUMN_NOT_FOUND_ERROR),
    ("ClosedError", &CLOSED_ERROR),
];

fn lookup(ruby: &Ruby, name: &str) -> ExceptionClass {
    ruby.class_object()
        .const_get::<_, RModule>("Parket")
        .and_then(|module| module.const_get(name))
        .expect("error::init defines and forces every class before any other code can ask for one")
}

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    let base = module.define_error("Error", ruby.exception_standard_error())?;
    for (name, _) in SUBCLASSES {
        module.define_error(name, base)?;
    }
    // Resolve the statics now rather than at first raise. Forcing registers
    // each class as a GC root, so a later `remove_const` in Ruby can neither
    // free a class the extension still raises nor make the lookup fail.
    Lazy::force(&ERROR, ruby);
    for (_, class) in SUBCLASSES {
        Lazy::force(class, ruby);
    }
    module.define_module("RowError")?;
    Lazy::force(&ROW_ERROR, ruby);
    install_panic_hook();
    Ok(())
}

/// The message of every `ClosedError`; `lib/parket/reader.rb` raises the
/// same text for the accessors it memoizes.
pub(crate) const CLOSED_MESSAGE: &str = "reader is closed";

/// The messages of the `ClosedError` of a writer, and of the `Error` for
/// one that is in the middle of another call. A writer that failed says
/// what it failed with instead.
pub(crate) const WRITER_CLOSED: &str = "writer is closed";
pub(crate) const WRITER_ABORTED: &str = "writer was aborted";
pub(crate) const WRITER_IN_USE: &str = "writer is in use";

/// The exception for a value the writer refused: one of `class`, which is
/// a class of Ruby's own, that is also a `Parket::RowError` and says which
/// row of the file the value was for, and which column. `column` is the
/// name of the column as a String, or `nil` for a fault of the whole row.
pub(crate) fn row_error(
    ruby: &Ruby,
    class: ExceptionClass,
    message: String,
    row: u64,
    column: VALUE,
) -> Error {
    let module = ruby.get_inner(&ROW_ERROR);
    ffi::row_exception(ruby, class.as_raw(), module.as_raw(), message, row, column)
}

/// A failure described without any Ruby object, so that a decode worker
/// (which never holds the GVL) can produce one and hand it to the consumer.
#[derive(Debug)]
pub(crate) enum ScanError {
    /// Not Parquet, truncated, corrupt, or a caught arrow-rs panic.
    Format(String),
    /// Valid Parquet that this build cannot read.
    Unsupported(String),
    /// The reader was closed.
    Closed,
    /// An OS error; raised as the matching `Errno::*` class.
    Os {
        errno: i32,
        path: Option<SourcePath>,
    },
    /// An I/O failure that carries no errno; raised as `IOError`.
    Io(String),
    /// The scan was started by process `pid` and is being continued in a
    /// child that process forked; raised as `Parket::Error`.
    Forked { pid: u32 },
}

impl ScanError {
    /// Names the file in an OS error that does not name one yet.
    pub(crate) fn with_path(self, path: &SourcePath) -> Self {
        match self {
            ScanError::Os { errno, path: None } => ScanError::Os {
                errno,
                path: Some(path.clone()),
            },
            other => other,
        }
    }
}

impl From<io::Error> for ScanError {
    fn from(error: io::Error) -> Self {
        // A read that came after `Reader#close` closed the file: the scan
        // it was made for is one of a closed reader, and says that.
        if ClosedRead::is(&error) {
            return ScanError::Closed;
        }
        if let Some(errno) = error.raw_os_error() {
            return ScanError::Os { errno, path: None };
        }
        match error.kind() {
            // The file shrank after its length was read: that is a broken
            // file, not a failing device.
            io::ErrorKind::UnexpectedEof => ScanError::Format(format!("truncated file: {error}")),
            _ => ScanError::Io(error.to_string()),
        }
    }
}

impl From<ParquetError> for ScanError {
    fn from(error: ParquetError) -> Self {
        match error {
            ParquetError::NYI(message) => ScanError::Unsupported(message),
            ParquetError::General(message) if is_missing_feature(&message) => {
                ScanError::Unsupported(message)
            }
            // The variant's Display adds a "Parquet error: " or "Arrow: "
            // prefix that says nothing to a Ruby caller.
            ParquetError::General(message) | ParquetError::ArrowError(message) => {
                ScanError::Format(message)
            }
            ParquetError::EOF(message) => ScanError::Format(format!("truncated file: {message}")),
            // `Source` reports its read failures through this variant, so
            // the errno survives the trip through arrow-rs.
            ParquetError::External(inner) => match inner.downcast::<io::Error>() {
                Ok(io_error) => ScanError::from(*io_error),
                Err(other) => ScanError::Format(other.to_string()),
            },
            other => ScanError::Format(other.to_string()),
        }
    }
}

/// arrow-rs reports a codec that was compiled out, and an encrypted file
/// read without the encryption feature, as a general error.
///
/// Both are matched by how the message starts, never by a phrase anywhere
/// in it: many arrow-rs messages quote a column name from the file, and a
/// corrupt file must not become an unsupported one by naming a column
/// "encrypted footer".
fn is_missing_feature(message: &str) -> bool {
    message.starts_with("Disabled feature at compile time")
        || message.starts_with("Parquet file has an encrypted footer")
}

/// Converts a `ScanError` into the Ruby exception to raise. Needs the GVL.
pub(crate) fn to_rb(ruby: &Ruby, error: ScanError) -> Error {
    match error {
        ScanError::Format(message) => Error::new(ruby.get_inner(&FORMAT_ERROR), message),
        ScanError::Unsupported(message) => Error::new(ruby.get_inner(&UNSUPPORTED_ERROR), message),
        ScanError::Closed => Error::new(ruby.get_inner(&CLOSED_ERROR), CLOSED_MESSAGE),
        // By value: the exception is made by a call into Ruby, which
        // may return twice, and the path is not to be freed twice.
        ScanError::Os { errno, path } => ffi::syserr(ruby, errno, path),
        ScanError::Io(message) => Error::new(ruby.exception_io_error(), message),
        ScanError::Forked { pid } => Error::new(
            ruby.get_inner(&ERROR),
            format!(
                "this scan was started in process {pid}, and its decode threads do not exist in \
                 a process forked from it; start the scan again in this process"
            ),
        ),
    }
}

thread_local! {
    /// How many `guard` calls are active on this thread.
    static GUARD_DEPTH: Cell<u32> = const { Cell::new(0) };
    /// What the panic hook saw for the panic `guard` is about to catch.
    static LAST_PANIC: Cell<Option<String>> = const { Cell::new(None) };
}

/// Runs arrow-rs code and turns a panic in it into `ScanError::Format`.
///
/// arrow-rs panics on some corrupt inputs instead of returning `Err`. A
/// panic that reached magnus would become a Ruby `fatal`, and one on a
/// decode worker would kill the worker silently.
///
/// `f` must not call Ruby: a Ruby exception is a longjmp, which would leave
/// this thread's guard depth raised and so keep its panics silenced.
pub(crate) fn guard<T>(f: impl FnOnce() -> Result<T, ScanError>) -> Result<T, ScanError> {
    GUARD_DEPTH.with(|depth| depth.set(depth.get() + 1));
    let outcome = panic::catch_unwind(AssertUnwindSafe(f));
    GUARD_DEPTH.with(|depth| depth.set(depth.get() - 1));
    match outcome {
        Ok(result) => result,
        Err(payload) => {
            let seen = LAST_PANIC.with(Cell::take);
            let detail = seen.unwrap_or_else(|| payload_message(payload.as_ref()).to_owned());
            // A payload is arbitrary user data whose destructor may panic
            // in turn, and nothing above this frame would catch that.
            let _ = panic::catch_unwind(AssertUnwindSafe(move || drop(payload)));
            Err(ScanError::Format(format!("arrow-rs panicked: {detail}")))
        }
    }
}

/// `guard`, on a thread of its own with `stack` bytes of stack.
///
/// arrow-rs recurses once per nesting level of a schema, in frames of up
/// to several kilobytes, and running out of stack is not a panic that
/// `guard` could catch. Where the depth is not known to fit the caller's
/// stack, which may be a fiber's half megabyte, the work runs here on a
/// stack sized for it. The caller waits, holding the GVL as it would have
/// while doing the work itself; `f` must not call Ruby.
pub(crate) fn guard_on_stack<T: Send>(
    stack: usize,
    f: impl FnOnce() -> Result<T, ScanError> + Send,
) -> Result<T, ScanError> {
    thread::scope(|scope| {
        let worker = thread::Builder::new()
            .name("parket-stack".to_owned())
            .stack_size(stack)
            .spawn_scoped(scope, || {
                block_signals();
                guard(f)
            })
            .map_err(|error| {
                ScanError::Io(format!("cannot start a thread to read the file: {error}"))
            })?;
        // `guard` lets no panic out; a failed join would be one from the
        // destructor of a panic payload.
        worker
            .join()
            .unwrap_or_else(|_| Err(ScanError::Format("arrow-rs panicked".to_owned())))
    })
}

/// Keeps the signals meant for the process away from the calling thread,
/// which is not one of Ruby's: a handler that Ruby or a profiler
/// installed may assume it runs on a thread the VM knows. The signals a
/// fault in this very thread raises stay deliverable; blocking those
/// would only hide where it happened.
pub(crate) fn block_signals() {
    let mut signals = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: `sigfillset` initializes the set the other calls read, all
    // of them act on this thread's own storage and mask, and a null third
    // argument asks for no previous mask back.
    unsafe {
        libc::sigfillset(signals.as_mut_ptr());
        for fault in [
            libc::SIGSEGV,
            libc::SIGBUS,
            libc::SIGILL,
            libc::SIGFPE,
            libc::SIGABRT,
        ] {
            libc::sigdelset(signals.as_mut_ptr(), fault);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, signals.as_ptr(), std::ptr::null_mut());
    }
}

/// The stack every native call that runs arrow-rs wants free below it:
/// room for the footer parse, the reader build and the decode of a file of
/// plain columns, the row scratch, and a wide margin. Building the readers
/// of a zstd string column was seen to go more than 24 KiB deep, and its
/// frames change with every arrow-rs release.
pub(crate) const STACK_HEADROOM: usize = 96 * 1024;

/// Fails with SystemStackError unless `bytes` of stack are free below the
/// caller. It is an ordinary `Err`, returned while no arrow-rs frame is
/// on the stack; see `ffi::stack_headroom` for what it prevents.
pub(crate) fn check_stack(ruby: &Ruby, bytes: usize) -> Result<(), Error> {
    if ffi::stack_headroom(ruby, bytes) {
        Ok(())
    } else {
        Err(Error::new(
            ruby.exception_sys_stack_error(),
            "stack level too deep",
        ))
    }
}

/// Keeps a guarded panic off stderr, where the default hook would print a
/// message and backtrace for an error that Ruby is about to rescue. Panics
/// outside `guard` are bugs and still go to the previous hook.
fn install_panic_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            // `try_with`: a panic can arrive while this thread's locals are
            // being torn down, and the hook must not panic in turn.
            let guarded = GUARD_DEPTH
                .try_with(|depth| depth.get() > 0)
                .unwrap_or(false);
            if guarded {
                let _ = LAST_PANIC.try_with(|slot| slot.set(Some(describe_panic(info))));
            } else {
                previous(info);
            }
        }));
    });
}

fn describe_panic(info: &PanicHookInfo<'_>) -> String {
    let message = payload_message(info.payload());
    match info.location() {
        Some(location) => format!(
            "{message} (at {}:{})",
            crate_relative(location.file()),
            location.line()
        ),
        None => message.to_owned(),
    }
}

fn payload_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        message
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message
    } else {
        "panic with a non-string payload"
    }
}

/// Drops the build machine's cargo registry prefix from a source path,
/// leaving `parquet-60.2.0/src/...`.
fn crate_relative(file: &str) -> &str {
    const REGISTRY: &str = "/registry/src/";
    file.find(REGISTRY)
        .map(|at| &file[at + REGISTRY.len()..])
        .and_then(|rest| rest.split_once('/'))
        .map_or(file, |(_index, path)| path)
}
