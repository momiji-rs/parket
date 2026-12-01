//! Where the bytes of a file go. `Sink` is what arrow-rs writes them to:
//! the stage that a path is written to before it is renamed, a duplicate
//! of the descriptor of a File the caller gave, or `Spill`, the memory
//! that the thread which appends empties into an IO. `Stage` is the place
//! of a staged file in its directory: its name while it is written, the
//! name it is to have, and the rename from one to the other.

use std::{
    cell::Cell,
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions, Permissions},
    io::{self, Seek, Write},
    mem,
    os::{
        fd::{AsRawFd, BorrowedFd, RawFd},
        unix::{
            ffi::{OsStrExt, OsStringExt},
            fs::{OpenOptionsExt, PermissionsExt},
        },
    },
    path::{Path, PathBuf},
    process,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError,
    },
};

/// What a writer writes to, as arrow-rs sees it.
///
/// arrow-rs writes to what it is given whenever it lets go of it, also
/// when that is because the writer failed or was abandoned: what it had
/// buffered goes out as the file writer is dropped. A file that is being
/// given up must not grow by that, and in a process forked from the one
/// that opened it the file is not this process's to write to at all. So
/// the sink can be told that it is dead, and from then on takes every
/// byte and writes none.
pub(crate) struct Sink {
    to: To,
    dead: Arc<AtomicBool>,
    /// The process that opened the file.
    pid: u32,
}

enum To {
    /// A file of the writer's own making: the stage of a path.
    Stage(File),
    /// A duplicate of the descriptor of a File the caller gave. The File
    /// is the caller's: what is in it stays there when the write fails.
    Given(File),
    /// Memory, which the thread that appends writes to an IO from.
    Spill(Arc<Spill>),
}

thread_local! {
    /// Whether this thread is an encoder thread, and so one that may wait
    /// for room in a `Spill`. The thread that appends is the one that
    /// makes the room: it must never wait for it.
    static ENCODER: Cell<bool> = const { Cell::new(false) };
}

/// Says that the calling thread is an encoder thread.
pub(crate) fn encoder_thread() {
    ENCODER.with(|encoder| encoder.set(true));
}

impl Sink {
    fn new(to: To) -> Self {
        Self {
            to,
            dead: Arc::new(AtomicBool::new(false)),
            pid: process::id(),
        }
    }

    /// The sink of a path: the file its `Stage` has created.
    pub(crate) fn stage(file: File) -> Self {
        Self::new(To::Stage(file))
    }

    /// The sink of a File the caller gave, which `file` is a duplicate
    /// of; see `adopt`.
    pub(crate) fn given(file: File) -> Self {
        Self::new(To::Given(file))
    }

    /// The sink of an IO: memory, of which a worker fills no more than
    /// `most` bytes before it waits for the thread that appends, which is
    /// told to write them out once there are `due`.
    pub(crate) fn spill(most: usize, due: usize) -> Self {
        Self::new(To::Spill(Arc::new(Spill {
            held: Mutex::new(Held {
                bytes: Vec::new(),
                out: 0,
                rung: false,
                waiting: 0,
            }),
            room: Condvar::new(),
            bell: OnceLock::new(),
            most: most.max(1),
            // No later than an encoder thread would wait: it waits for
            // nothing but this.
            due: due.clamp(1, most.max(1)),
        })))
    }

    /// The switch that makes this sink write nothing more.
    pub(crate) fn dead(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.dead)
    }

    /// The file the bytes go to, if they go to one.
    pub(crate) fn file(&self) -> Option<&File> {
        match &self.to {
            To::Stage(file) | To::Given(file) => Some(file),
            To::Spill(_) => None,
        }
    }

    /// The memory the bytes go to, if they go there.
    pub(crate) fn spilled(&self) -> Option<&Arc<Spill>> {
        match &self.to {
            To::Spill(spill) => Some(spill),
            To::Stage(_) | To::Given(_) => None,
        }
    }

    fn gone(&self) -> bool {
        self.dead.load(Ordering::Acquire) || process::id() != self.pid
    }

    /// Fails unless a File the caller gave holds the `written` bytes that
    /// were written to it and nothing else, and is at their end.
    ///
    /// The footer of a Parquet file says where in the file everything
    /// is, counted from the first byte the writer wrote. A File that
    /// something else wrote to, moved or cut meanwhile would get a
    /// footer that is wrong about it, and read back as other rows than
    /// were written, or as none: it gets no footer instead.
    ///
    /// This finds the accidents: a File that the caller also wrote to
    /// through Ruby, rewound, or cut at the end. It is no proof. Bytes
    /// that were overwritten where they are, or cut and written again,
    /// leave the size and the offset as they should be.
    pub(crate) fn intact(&self, written: u64) -> io::Result<()> {
        let To::Given(file) = &self.to else {
            return Ok(());
        };
        if self.gone() {
            return Ok(());
        }
        let size = file.metadata()?.len();
        let mut seekable = file;
        let at = seekable.stream_position()?;
        if size == written && at == written {
            return Ok(());
        }
        Err(io::Error::other(format!(
            "the File was written to, moved or truncated by something else while the Parquet file \
             was written to it: it has {size} bytes and is at offset {at}, and {written} bytes \
             were written; what it holds is not a Parquet file"
        )))
    }

    /// Has the operating system write what it holds of the file to the
    /// device. Not for a thread that holds the GVL: this can take long.
    pub(crate) fn sync(&self) -> io::Result<()> {
        match self.file() {
            Some(file) if !self.gone() => file.sync_all(),
            _ => Ok(()),
        }
    }

    /// Cuts a File the caller gave back to its first `bytes` bytes: what
    /// is taken off is a footer that the write did not get to stand
    /// behind. Nothing can be done about a file that will not be cut.
    pub(crate) fn cut(&self, bytes: u64) {
        if let To::Given(file) = &self.to {
            if !self.gone() {
                let _ = file.set_len(bytes);
            }
        }
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.gone() {
            return Ok(bytes.len());
        }
        match &mut self.to {
            To::Stage(file) | To::Given(file) => file.write(bytes),
            To::Spill(spill) => {
                let (dead, pid) = (&self.dead, self.pid);
                let gone = || dead.load(Ordering::Acquire) || process::id() != pid;
                spill.put(bytes, ENCODER.with(Cell::get), gone)?;
                Ok(bytes.len())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        // Neither a File nor memory holds anything back, and syncing is
        // not what a flush is.
        Ok(())
    }
}

/// Why a File the caller gave is not written to.
pub(crate) enum Refused {
    /// It is not open for writing.
    ReadOnly,
    /// It holds this many bytes already.
    Holds(u64),
    /// It is empty, and at this offset all the same.
    At(u64),
    Os(io::Error),
}

/// A descriptor of the writer's own for the file that the descriptor
/// `fd` is open on, which is that of a File the caller gave: the caller
/// may close its File at any time. The two share one offset, so the
/// File is wherever the writer has written to.
///
/// The file has to be one that can be written to, empty, and at its
/// start. The footer of a Parquet file counts its offsets from the first
/// byte the writer wrote, so a file that begins with anything else reads
/// back as other rows than were written, with no error; and what was in
/// a longer file before would follow the new footer, where the old one
/// may still be found.
pub(crate) fn adopt(fd: RawFd) -> Result<File, Refused> {
    if fd < 0 {
        return Err(Refused::Os(io::Error::from_raw_os_error(libc::EBADF)));
    }
    // SAFETY: `fd` is non-negative and is only borrowed for the dup
    // below; a stale number makes the dup fail with EBADF.
    let owned = unsafe { BorrowedFd::borrow_raw(fd) }
        .try_clone_to_owned()
        .map_err(Refused::Os)?;
    let file = File::from(owned);
    // SAFETY: asks for the flags of a descriptor that is open.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(Refused::Os(io::Error::last_os_error()));
    }
    if flags & libc::O_ACCMODE == libc::O_RDONLY {
        return Err(Refused::ReadOnly);
    }
    let metadata = file.metadata().map_err(Refused::Os)?;
    if !metadata.is_file() {
        // `lib/parket/writer.rb` sends a pipe or a socket another way;
        // this is a file that became one in between, which none does.
        return Err(Refused::Os(io::Error::from_raw_os_error(libc::ESPIPE)));
    }
    if metadata.len() > 0 {
        return Err(Refused::Holds(metadata.len()));
    }
    let mut seekable = &file;
    match seekable.stream_position().map_err(Refused::Os)? {
        0 => Ok(file),
        at => Err(Refused::At(at)),
    }
}

/// The bytes of a file that goes to an IO, between the threads that
/// produce them and the thread that appends, which is the only one that
/// may call the IO: `write` is Ruby code.
///
/// An encoder thread that finds `most` bytes here waits until the thread
/// that appends has written some out; what that thread writes into here
/// itself, a row group it encodes or the footer, never waits, for nobody
/// else would make the room. So the bytes held here, those on their way
/// to the IO included, are at most `most` and one write of arrow-rs,
/// unless the thread that appends put them here itself.
///
/// The thread that appends writes them out once there are `due` of them,
/// and what is left when the file is closed. How many bytes are here is
/// all that says when: every call of `write` lets go of the GVL, and
/// beside a Ruby thread that is busy each costs a time slice, a tenth of
/// a second. A file of sixteen row groups in 2.6 MiB took 17 calls and
/// 1.9 s there while a call was made for every row group, and takes one.
pub(crate) struct Spill {
    held: Mutex<Held>,
    /// Signalled for the encoder thread that waits for room: bytes were
    /// written out, or the file is over.
    room: Condvar,
    /// Tells the thread that appends, if it is waiting, that there is
    /// something here for it to write. Set once, when the file is opened.
    bell: OnceLock<Box<dyn Fn() + Send + Sync>>,
    most: usize,
    /// The bytes from which on the thread that appends is to write them
    /// out, wherever it next looks: no more than `most`.
    due: usize,
}

struct Held {
    bytes: Vec<u8>,
    /// The bytes that the thread that appends has taken from here and
    /// not yet written to the IO.
    out: usize,
    /// Whether the bell was rung for what is here.
    rung: bool,
    /// The encoder threads that wait for room.
    waiting: usize,
}

impl Spill {
    fn lock(&self) -> MutexGuard<'_, Held> {
        // Every update is a few assignments, and nothing that can fail
        // runs with the lock held.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets what tells the thread that appends to look here. It is
    /// called with no lock of this spill held.
    pub(crate) fn set_bell(&self, bell: Box<dyn Fn() + Send + Sync>) {
        // Set once: a file is opened once.
        let _ = self.bell.set(bell);
    }

    fn ring(&self) {
        if let Some(bell) = self.bell.get() {
            bell();
        }
    }

    /// Takes `bytes`. A `patient` caller, an encoder thread, first waits
    /// while the spill is full, until room is made or the file is `gone`,
    /// which the bytes then go with.
    fn put(&self, bytes: &[u8], patient: bool, gone: impl Fn() -> bool) -> io::Result<()> {
        let mut held = self.lock();
        if patient {
            while held.bytes.len().saturating_add(held.out) >= self.most {
                if gone() {
                    return Ok(());
                }
                if !mem::replace(&mut held.rung, true) {
                    // Outside the lock: the bell takes the lock of the
                    // engine, under which the thread that appends looks
                    // here. What it has done meanwhile is looked at anew.
                    drop(held);
                    self.ring();
                    held = self.lock();
                    continue;
                }
                held.waiting += 1;
                held = self.room.wait(held).unwrap_or_else(PoisonError::into_inner);
                held.waiting = held.waiting.saturating_sub(1);
            }
        }
        held.bytes
            .try_reserve(bytes.len())
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        held.bytes.extend_from_slice(bytes);
        let ring = patient && held.bytes.len() >= self.due && !mem::replace(&mut held.rung, true);
        drop(held);
        if ring {
            self.ring();
        }
        Ok(())
    }

    /// Whether the thread that appends is to write out what is here:
    /// there are `due` bytes of it.
    ///
    /// That an encoder thread waits is no reason by itself. One waits
    /// while the bytes here and those on their way to the IO are `most`
    /// together, and those on their way are being written already: a
    /// call made for the few bytes that came in behind them would be a
    /// call of `write`, and a time slice, for a kilobyte. The thread
    /// that waits goes on when they are written; what it then puts here
    /// is written once it is `due`, or with the footer.
    pub(crate) fn due(&self) -> bool {
        self.lock().bytes.len() >= self.due
    }

    /// Moves the bytes that are here into `into`, which is empty, and
    /// leaves its memory here to be filled next. Whether there were any.
    /// They count as held until `delivered` says they are written.
    ///
    /// They are written in pieces of `most` bytes, and what is here is
    /// seldom a number of those: an encoder thread stops at `most` and
    /// has by then put the write it was in the middle of on top. Unless
    /// `whole` says that the file is closing, what would be left over
    /// for a last piece stays here if it is less than `due`, to go with
    /// what comes next: it is not worth a call of its own.
    pub(crate) fn take(&self, into: &mut Vec<u8>, whole: bool) -> bool {
        let mut held = self.lock();
        if held.bytes.is_empty() {
            return false;
        }
        held.rung = false;
        mem::swap(&mut held.bytes, into);
        held.bytes.clear();
        let over = into.len() % self.most;
        if !whole && into.len() > self.most && over < self.due {
            // A few kilobytes: less than `due`, which is copied back.
            let pieces = into.len() - over;
            if held.bytes.try_reserve(over).is_ok() {
                held.bytes
                    .extend_from_slice(into.get(pieces..).unwrap_or_default());
                into.truncate(pieces);
            }
        }
        held.out = into.len();
        true
    }

    /// Says that what `take` gave out was written to the IO: there is
    /// room for as much again.
    pub(crate) fn delivered(&self) {
        let mut held = self.lock();
        held.out = 0;
        // An encoder thread that found no room while they were written
        // has rung the bell, for a thread that was busy writing. What
        // comes in from here on is rung for anew: the thread that
        // appends may be asleep by then, and wait for the bell.
        held.rung = false;
        if held.waiting > 0 {
            self.room.notify_all();
        }
    }

    /// Wakes the encoder threads that wait for room, for them to find
    /// the file gone. To be called once the sink is dead.
    pub(crate) fn wake(&self) {
        // With the lock: a thread that has just found the file alive is
        // then waiting by the time this notifies.
        let _held = self.lock();
        self.room.notify_all();
    }

    /// The most bytes that are written to the IO in one call: what an
    /// encoder thread may leave here, so that a String for the IO is
    /// never larger than the memory it comes from is meant to be.
    pub(crate) fn piece(&self) -> usize {
        self.most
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

    /// Where the file is while it is written.
    pub(crate) fn staged(&self) -> &Path {
        &self.staged
    }

    /// The directory the file is in, as the bytes of its path.
    pub(crate) fn directory(&self) -> &[u8] {
        match self.target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.as_os_str().as_bytes(),
            _ => b".",
        }
    }

    /// Has the operating system write the directory of the file to the
    /// device: the name the file was just given is then there after a
    /// crash, as the file itself is once it was synced.
    pub(crate) fn sync_directory(&self) -> io::Result<()> {
        File::open(Path::new(OsStr::from_bytes(self.directory())))?.sync_all()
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
