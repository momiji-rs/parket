//! `Source`, the `ChunkReader` behind every scan: a `pread` file or bytes
//! held in memory. Never a shared file offset and never mmap.
//!
//! arrow-rs's own `ChunkReader for File` clones the descriptor and seeks,
//! and clones share one offset, so concurrent readers corrupt each other.
//! mmap would turn a file truncated under us into SIGBUS.

use std::{
    fs::{File, OpenOptions},
    io::{self, BufReader, Read},
    os::{
        fd::{BorrowedFd, RawFd},
        raw::c_int,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::Path,
    sync::Arc,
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

pub(crate) struct PreadFile {
    file: File,
    /// Read once at open. arrow-rs asks for the length on every footer and
    /// page read, and the stock implementation stats the file each time.
    len: u64,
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
            file,
            len: metadata.len(),
        })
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
                file.file.read_exact_at(&mut buffer, start)?;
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
        let read = self.file.file.read_at(buffer, self.position)?;
        self.position += read as u64;
        Ok(read)
    }
}
