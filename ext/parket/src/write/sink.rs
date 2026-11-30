//! Where the bytes of a file go. `Sink` is the file they are written to:
//! the stage that a path is written to before it is renamed. `Stage` is
//! that file's place in the directory: its name while it is written, the
//! name it is to have, and the rename from one to the other.

use std::{
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions, Permissions},
    io::{self, Write},
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        fs::{OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

/// The file a writer writes to, as arrow-rs sees it.
///
/// arrow-rs writes to what it is given whenever it lets go of it, also
/// when that is because the writer failed or was abandoned: what it had
/// buffered goes out as the file writer is dropped. A file that is being
/// given up must not grow by that, and in a process forked from the one
/// that opened it the file is not this process's to write to at all. So
/// the sink can be told that it is dead, and from then on takes every
/// byte and writes none.
pub(crate) struct Sink {
    file: File,
    dead: Arc<AtomicBool>,
    /// The process that opened the file.
    pid: u32,
}

impl Sink {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            dead: Arc::new(AtomicBool::new(false)),
            pid: process::id(),
        }
    }

    /// The switch that makes this sink write nothing more.
    pub(crate) fn dead(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.dead)
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    fn gone(&self) -> bool {
        self.dead.load(Ordering::Acquire) || process::id() != self.pid
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.gone() {
            return Ok(bytes.len());
        }
        self.file.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        // A File holds nothing back, and syncing is not what a flush is.
        Ok(())
    }
}

/// Counts the stages of this process, so that no two have one name.
static STAGES: AtomicU64 = AtomicU64::new(0);

/// The longest file name a stage is named after. A name may have 255
/// bytes on most file systems, and the stage adds to it: a dot, the
/// process and a counter.
const LONGEST_NAMED: usize = 200;

/// How many links from one symbolic link to the next are followed, which
/// is what Linux does when it opens a path.
const MOST_LINKS: usize = 40;

/// How many names are tried for a stage. One that exists was left behind
/// by a process that had this process's number before it.
const MOST_NAMES: usize = 1000;

/// The file a path is written through: a file of another name beside it,
/// which takes the name of the destination once it is complete. Whatever
/// was at the destination stays as it is until then, and stays for good
/// if the write fails.
pub(crate) struct Stage {
    /// Where the file is while it is written.
    staged: PathBuf,
    /// Where it goes: the destination, or what it is a link to.
    target: PathBuf,
    /// The process that made the stage, which is the only one that may
    /// remove or rename it.
    pid: u32,
    /// Whether the staged file is still there to remove.
    pending: bool,
}

impl Stage {
    /// Creates the stage for `destination`, the bytes of a path, and
    /// opens it. The file is new: created with a name nothing else has,
    /// and with the mode any new file gets.
    pub(crate) fn create(destination: &[u8]) -> io::Result<(Self, File)> {
        let target = resolve(Path::new(OsStr::from_bytes(destination)))?;
        let Some(name) = target.file_name() else {
            // "..", "/" or nothing at all: what is there, if anything, is
            // no file.
            return Err(match fs::metadata(&target) {
                Ok(_) => io::Error::from_raw_os_error(libc::EISDIR),
                Err(error) => error,
            });
        };
        let directory = match target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let name = if name.len() <= LONGEST_NAMED {
            name.as_bytes()
        } else {
            b"parket"
        };
        let pid = process::id();
        let mut tried = 0;
        loop {
            let serial = STAGES.fetch_add(1, Ordering::Relaxed);
            // The leading dot and the ending keep the stage out of every
            // listing that looks for Parquet files.
            let mut staged = Vec::with_capacity(name.len() + 32);
            staged.push(b'.');
            staged.extend_from_slice(name);
            staged.extend_from_slice(format!(".{pid}.{serial}.tmp").as_bytes());
            let staged = directory.join(OsString::from_vec(staged));
            let opened = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o666)
                .open(&staged);
            tried += 1;
            match opened {
                Ok(file) => {
                    let stage = Self {
                        staged,
                        target,
                        pid,
                        pending: true,
                    };
                    return Ok((stage, file));
                }
                Err(error)
                    if error.kind() == io::ErrorKind::AlreadyExists && tried < MOST_NAMES => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Gives the staged file, which `file` is, the name of the
    /// destination. A file that is there already is replaced, and the new
    /// one takes over its mode.
    pub(crate) fn publish(&mut self, file: &File) -> io::Result<()> {
        if let Ok(replaced) = fs::metadata(&self.target) {
            if replaced.is_file() {
                file.set_permissions(Permissions::from_mode(
                    replaced.permissions().mode() & 0o7777,
                ))?;
            }
        }
        fs::rename(&self.staged, &self.target)?;
        self.pending = false;
        Ok(())
    }

    /// Removes the staged file, if it is still there and this process's
    /// to remove. Calls no Ruby: the GC may be what runs this.
    pub(crate) fn discard(&mut self) {
        if self.pending && process::id() == self.pid {
            // Nothing can be done about a file that will not go away.
            let _ = fs::remove_file(&self.staged);
        }
        self.pending = false;
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        self.discard();
    }
}

/// The path a file written to `destination` ends up at: `destination`
/// itself, or if that is a symbolic link, what the link leads to. The
/// link is followed here, once, and the file it names is what gets
/// replaced; a rename onto the link would replace the link.
fn resolve(destination: &Path) -> io::Result<PathBuf> {
    let mut target = destination.to_path_buf();
    for _ in 0..MOST_LINKS {
        match fs::symlink_metadata(&target) {
            Ok(found) if found.file_type().is_symlink() => {
                let link = fs::read_link(&target)?;
                // A relative link starts where the link itself is.
                target = match target.parent() {
                    Some(parent) => parent.join(link),
                    None => link,
                };
            }
            Ok(found) if found.is_dir() => {
                return Err(io::Error::from_raw_os_error(libc::EISDIR));
            }
            // A file to replace, or nothing there yet: if the directory
            // is missing as well, creating the stage says so.
            _ => return Ok(target),
        }
    }
    Err(io::Error::from_raw_os_error(libc::ELOOP))
}
