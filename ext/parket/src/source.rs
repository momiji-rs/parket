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
        atomic::{AtomicBool, Ordering},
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
    /// `None` once it was closed.
    ///
    /// A read holds the lock for reading, and whoever closes the file
    /// takes it for writing, so no read is ever made through a number
    /// that the operating system has given to another file since. The
    /// lock is only ever tried, by either side, and never waited for:
    /// a read may take as long as the device likes, the thread that
    /// closes holds the GVL, and in the child of a fork the lock may be
    /// held for good by a thread that does not exist there. So a close
    /// that finds a read under way leaves the closing to that read.
    file: RwLock<Option<File>>,
    /// Set by `close`, before it tries the lock, and never taken back:
    /// no read is started from then on, and one that was under way
    /// closes the file when it returns, if it is the last.
    closing: AtomicBool,
    /// Read once at open. arrow-rs asks for the length on every footer and
    /// page read, and the stock implementation stats the file each time.
    len: u64,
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
            closing: AtomicBool::new(false),
            len: metadata.len(),
        })
    }

    /// Runs `read` on the file, or fails with a `ClosedRead` if the file
    /// is closed or being closed.
    fn read<T>(&self, read: impl FnOnce(&File) -> io::Result<T>) -> io::Result<T> {
        if self.closing.load(Ordering::Acquire) {
            return Err(ClosedRead::error());
        }
        // The lock is given back at the end of this statement.
        let outcome = match self.file.try_read() {
            Ok(file) => file.as_ref().map_or_else(|| Err(ClosedRead::error()), read),
            // A read does not panic, and the lock guards nothing that
            // one could have left half done.
            Err(TryLockError::Poisoned(file)) => file
                .into_inner()
                .as_ref()
                .map_or_else(|| Err(ClosedRead::error()), read),
            // Held for writing, which only the closing of the file does.
            Err(TryLockError::WouldBlock) => Err(ClosedRead::error()),
        };
        // A close that came while this read was under way could not
        // close the file, and left it to the reads to do: each tries
        // when it is over, and the last one finds the lock free.
        if self.closing.load(Ordering::Acquire) {
            self.release();
        }
        outcome
    }

    /// Closes the descriptor, now if no read of it is under way, and
    /// otherwise as soon as the last such read has returned. It does not
    /// wait for one, and it runs no Ruby code.
    fn close(&self) {
        self.closing.store(true, Ordering::Release);
        self.release();
    }

    /// Closes the descriptor if nothing is reading through it.
    fn release(&self) {
        // The lock is given back at the end of this statement.
        let file = match self.file.try_write() {
            Ok(mut file) => file.take(),
            Err(TryLockError::Poisoned(file)) => file.into_inner().take(),
            // A read is under way, and closes the file when it returns;
            // or, in the child of a fork, a thread of the parent was in
            // the middle of one, and the file is closed with the last
            // copy of its source, as before there was a close in place.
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
