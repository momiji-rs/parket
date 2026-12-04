//! `Source`, the `ChunkReader` behind every scan: a `pread` file or bytes
//! held in memory. Never a shared file offset and never mmap.
//!
//! arrow-rs's own `ChunkReader for File` clones the descriptor and seeks,
//! and clones share one offset, so concurrent readers corrupt each other.
//! mmap would turn a file truncated under us into SIGBUS.

use std::{
    error::Error as StdError,
    fmt,
    fs::{File, OpenOptions},
    io::{self, BufReader, Read},
    os::{
        fd::{BorrowedFd, RawFd},
        raw::c_int,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, RwLock, TryLockError,
    },
};

use bytes::{Buf, Bytes};
use magnus::{Error, RModule, Ruby};
use parquet::{
    errors::{ParquetError, Result as ParquetResult},
    file::reader::{ChunkReader, Length},
};

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}

/// The path a reader was opened from: its bytes exactly as given, plus the
/// index of the Ruby encoding they came in, so that error messages and
/// `Reader#path` can hand the caller's own string back.
#[derive(Clone, Debug)]
pub(crate) struct SourcePath {
    pub(crate) bytes: Vec<u8>,
    pub(crate) encoding: c_int,
}

#[derive(Clone)]
pub(crate) enum Source {
    File(Arc<PreadFile>),
    Mem(Bytes),
}

/// One open file, and the one descriptor it is read through: every copy
/// of a `Source` shares it, those inside the readers of arrow-rs and
/// those of the decode threads included.
///
/// `Reader#close` closes the descriptor where it is, whoever still holds
/// a copy: a scan that was abandoned half-read holds one until the GC
/// frees it, and nothing tells the GC to hurry for a descriptor. What the
/// copies are left with is a file that reads nothing.
pub(crate) struct PreadFile {
    /// `None` once it was closed. Looked at by the reads that `state`
    /// has counted in, and emptied by `shut`, which runs when there are
    /// none: the lock is never contended, is only ever tried, and is
    /// here so that the file can be taken out from under the copies.
    file: RwLock<Option<File>>,
    /// The reads that are under way, and `CLOSING` once `close` was
    /// called, in one number, so that one step decides who closes the
    /// file: the `close` that finds no read under way, or else the read
    /// that finds itself the last. So no read is ever made through a
    /// number that the operating system has given to another file since,
    /// and nobody waits: a read may take as long as the device likes,
    /// and the thread that closes holds the GVL.
    ///
    /// Two flags would not do, one for the close and one, in the lock,
    /// for the reads. A close that sets its own and then looks at the
    /// other, beside a read that clears its own and then looks at the
    /// first, may each see what the other had before, and then neither
    /// closes the file. That is how it was first written, and on Linux
    /// one close in ten thousand of a file that was being read left its
    /// descriptor open.
    state: AtomicUsize,
    /// Read once at open. arrow-rs asks for the length on every footer and
    /// page read, and the stock implementation stats the file each time.
    len: u64,
}

/// In `PreadFile::state`: `close` was called. Never taken back, and no
/// read is counted in from then on.
const CLOSING: usize = 1 << (usize::BITS - 1);

/// A read that `PreadFile::state` has counted in, for as long as it is
/// under way: it is counted out when this is dropped, however the read
/// ends.
struct Reading<'a>(&'a PreadFile);

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        // The last read under way of a file that was closed meanwhile:
        // the close found it there and left the closing to it.
        if self.0.state.fetch_sub(1, Ordering::AcqRel) == CLOSING + 1 {
            self.0.shut();
        }
    }
}

/// What a read of a file reports that `Reader#close` has closed: the
/// inner error of an `io::Error`, which says so by its type where arrow-rs
/// hands the error on, and by this text where it hands on the text alone;
/// see `pipeline::external_error`.
#[derive(Debug)]
pub(crate) struct ClosedRead;

/// The text of a `ClosedRead`.
pub(crate) const CLOSED_READ: &str = "the file was closed under this read";

impl fmt::Display for ClosedRead {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(CLOSED_READ)
    }
}

impl StdError for ClosedRead {}

impl ClosedRead {
    fn error() -> io::Error {
        io::Error::other(ClosedRead)
    }

    /// Whether `error` is the failure of a read of a closed file.
    pub(crate) fn is(error: &io::Error) -> bool {
        error
            .get_ref()
            .is_some_and(|inner| inner.is::<ClosedRead>())
    }
}

impl PreadFile {
    fn new(file: File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        if metadata.is_dir() {
            // open(2) succeeds on a directory; only the first read would
            // fail, and with a platform-dependent error.
            return Err(io::Error::from_raw_os_error(libc::EISDIR));
        }
        if !metadata.file_type().is_file() {
            // A pipe, a socket or a device cannot be read at an offset,
            // and its size is whatever happens to be buffered right now:
            // left alone, a FIFO fails as a truncated file or with ESPIPE
            // depending on whether its writer has written yet. One error,
            // decided here, whatever the timing and the platform.
            return Err(io::Error::from_raw_os_error(libc::ESPIPE));
        }
        Ok(Self {
            file: RwLock::new(Some(file)),
            state: AtomicUsize::new(0),
            len: metadata.len(),
        })
    }

    /// Runs `read` on the file, or fails with a `ClosedRead` if the file
    /// is closed or being closed.
    fn read<T>(&self, read: impl FnOnce(&File) -> io::Result<T>) -> io::Result<T> {
        // Counted in, unless the file is closed or being closed.
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            if state & CLOSING != 0 {
                return Err(ClosedRead::error());
            }
            match self.state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(now) => state = now,
            }
        }
        // Dropped when this returns, after the lock was given back at
        // the end of the statement below: whoever finds no read counted
        // finds the lock free.
        let _reading = Reading(self);
        let outcome = match self.file.try_read() {
            Ok(file) => file.as_ref().map_or_else(|| Err(ClosedRead::error()), read),
            // A read does not panic, and the lock guards nothing that
            // one could have left half done.
            Err(TryLockError::Poisoned(file)) => file
                .into_inner()
                .as_ref()
                .map_or_else(|| Err(ClosedRead::error()), read),
            // Held for writing, which only `shut` does, and not while a
            // read is counted: this is the child of a fork, and a thread
            // of the parent was in the middle of `shut`.
            Err(TryLockError::WouldBlock) => Err(ClosedRead::error()),
        };
        outcome
    }

    /// Closes the descriptor, now if no read of it is under way, and
    /// otherwise as soon as the last such read has returned. It does not
    /// wait for one, and it runs no Ruby code.
    fn close(&self) {
        // 0: not closed before, and nothing to leave the closing to.
        if self.state.fetch_or(CLOSING, Ordering::AcqRel) == 0 {
            self.shut();
        }
    }

    /// Closes the descriptor. Called once, by whoever brought `state` to
    /// `CLOSING` and no reads.
    ///
    /// In the child of a fork that is never reached if a thread of the
    /// parent was in the middle of a read: its read stays counted for
    /// good, by a thread that does not exist there. The descriptor of
    /// such a child stays open until the last copy of the source is
    /// freed, as before there was a close in place, and for good if that
    /// thread held a copy.
    fn shut(&self) {
        // The lock is given back at the end of this statement.
        let file = match self.file.try_write() {
            Ok(mut file) => file.take(),
            Err(TryLockError::Poisoned(file)) => file.into_inner().take(),
            // Not held by a read, which would be counted. In the child
            // of a fork, by a thread of the parent that was here.
            Err(TryLockError::WouldBlock) => None,
        };
        // Taken out first and closed second, and not the other way round.
        // This may run on a decode thread while a Ruby thread forks. A
        // child that was forked between the two has a copy that says the
        // file is gone, and a descriptor that stays open. In the other
        // order its copy would say that the file is there, under a number
        // that is closed, and the child would close that number again
        // whenever it frees the copy: by then some other file's.
        drop(file);
    }
}

impl Source {
    pub(crate) fn open_path(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            // Opening a FIFO blocks until a writer appears, and that would
            // be with the GVL held. Regular files ignore the flag.
            .custom_flags(libc::O_NONBLOCK)
            .open(path)?;
        Ok(Source::File(Arc::new(PreadFile::new(file)?)))
    }

    /// Reads through a private duplicate of `fd`, so the caller's
    /// descriptor can be closed at any time. `pread` leaves the offset the
    /// two descriptors share untouched.
    pub(crate) fn from_fd(fd: RawFd) -> io::Result<Self> {
        if fd < 0 {
            return Err(io::Error::from_raw_os_error(libc::EBADF));
        }
        // SAFETY: `fd` is non-negative and is only borrowed for the dup
        // below; a stale number makes the dup fail with EBADF.
        let owned = unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?;
        Ok(Source::File(Arc::new(PreadFile::new(File::from(owned))?)))
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        Source::Mem(Bytes::copy_from_slice(bytes))
    }

    /// Closes the descriptor of a file, for every copy of this source at
    /// once; see `PreadFile`. Every read of it fails from here on. The
    /// bytes of a source that is held in memory stay with the copies
    /// that hold them: they are memory, which the GC is there for.
    pub(crate) fn close(&self) {
        match self {
            Source::File(file) => file.close(),
            Source::Mem(_) => {}
        }
    }

    /// Bytes this source keeps on the heap, for `ObjectSpace.memsize_of`.
    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Source::File(_) => size_of::<PreadFile>(),
            Source::Mem(bytes) => bytes.len(),
        }
    }

    /// The end offset of `start .. start + length`, or an error if the range
    /// leaves the file. Checked before any allocation: `length` comes from
    /// file metadata and a corrupt value could ask for gigabytes.
    fn range_end(&self, start: u64, length: usize) -> ParquetResult<u64> {
        let total = self.len();
        start
            .checked_add(length as u64)
            .filter(|&end| end <= total)
            .ok_or_else(|| {
                ParquetError::EOF(format!(
                    "expected {length} bytes at offset {start}, but the file has {total} bytes"
                ))
            })
    }
}

impl Length for Source {
    fn len(&self) -> u64 {
        match self {
            Source::File(file) => file.len,
            Source::Mem(bytes) => bytes.len() as u64,
        }
    }
}

impl ChunkReader for Source {
    type T = SourceRead;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        self.range_end(start, 0)?;
        Ok(match self {
            Source::File(file) => SourceRead::File(BufReader::new(PreadCursor {
                file: Arc::clone(file),
                position: start,
            })),
            Source::Mem(bytes) => SourceRead::Mem(bytes.slice(start as usize..).reader()),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = self.range_end(start, length)?;
        match self {
            Source::File(file) => {
                let mut buffer = vec![0; length];
                file.read(|file| file.read_exact_at(&mut buffer, start))?;
                Ok(buffer.into())
            }
            Source::Mem(bytes) => Ok(bytes.slice(start as usize..end as usize)),
        }
    }
}

/// The sequential reader `get_read` returns.
pub(crate) enum SourceRead {
    File(BufReader<PreadCursor>),
    Mem(bytes::buf::Reader<Bytes>),
}

impl Read for SourceRead {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            SourceRead::File(reader) => reader.read(buffer),
            SourceRead::Mem(reader) => reader.read(buffer),
        }
    }
}

/// A read position of its own over a shared descriptor.
pub(crate) struct PreadCursor {
    file: Arc<PreadFile>,
    position: u64,
}

impl Read for PreadCursor {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read(|file| file.read_at(buffer, self.position))?;
        self.position += read as u64;
        Ok(read)
    }
}
