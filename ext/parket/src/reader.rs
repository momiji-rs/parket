//! `Parket::Reader`: open and close, metadata accessors, and the native
//! entry points that `lib/parket/reader.rb` wraps.

use std::{
    ffi::OsStr,
    os::{fd::RawFd, unix::ffi::OsStrExt},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
    },
};

use magnus::{
    function, method, prelude::*, DataTypeFunctions, Error, RModule, RString, Ruby, TypedData,
    Value,
};
use parquet::{
    arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
    file::reader::{ChunkReader, Length},
};

use crate::{
    buffer, cursor,
    error::{check_stack, guard, guard_on_stack, Fail, ScanError, STACK_HEADROOM},
    ffi, footer, meta,
    pipeline::{Scans, Stopped},
    plan::{PlanError, ScanPlan, Selection},
    source::{Source, SourcePath},
};

/// Everything a scan needs from an open file. Scans hold their own `Arc`,
/// so `close` cannot pull the footer and the plan out from under one that
/// is running. The descriptor it does take away, from all of them at
/// once: see `Reader::close`.
pub(crate) struct Opened {
    pub(crate) source: Source,
    pub(crate) meta: ArrowReaderMetadata,
    /// Set by `close`; a running scan checks it at each batch boundary,
    /// and whenever its source has nothing more to give or fails.
    pub(crate) closed: AtomicBool,
    /// The scans on decode threads that `close` is to stop.
    pub(crate) scans: Scans,
    /// The decode threads a scan of this file may start; 0 for none.
    pub(crate) threads: usize,
    /// How many containers the most deeply nested column sits in; 0 for a
    /// file of plain columns. At most twice `meta::MAX_SCHEMA_DEPTH`.
    pub(crate) nest: usize,
    /// The rows of the file: those its row groups declare, added up.
    rows: i64,
    /// The column chunks the footer marks as encrypted, as (row group,
    /// leaf) in ascending order. Looked for when a scan first fails in a
    /// way that an encrypted chunk would explain; see `footer`.
    encrypted: OnceLock<Vec<(usize, usize)>>,
}

/// The stack arrow-rs is given per schema element while it loads a footer.
/// It recurses once per nesting level three times over (building the
/// Parquet schema, converting it to Arrow, and freeing both if the file is
/// refused), and the deepest of those measured 1.6 KiB a level.
const LOAD_STACK_PER_ELEMENT: usize = 4096;

/// The most schema elements a footer is loaded with on the caller's
/// stack, if the caller has `LOAD_STACK_PER_ELEMENT` to spare for each.
/// A footer that lists more, or a caller with less stack, gets a thread
/// for the load, which costs 20 to 80 microseconds: a quarter of the load
/// itself for a schema of a thousand columns, where walking a megabyte of
/// the caller's stack to see that it is there costs 3.
const INLINE_ELEMENTS: usize = 256;

/// The most schema elements of any footer. The thread that loads it
/// reserves, without touching it, `LOAD_STACK_PER_ELEMENT` of address
/// space for each: a gigabyte at this limit.
const MAX_ELEMENTS: usize = 1 << 18;

/// The stack a row scan or a schema walk wants per level of nesting, on
/// top of `STACK_HEADROOM`: the frames that describe, print or free one
/// level of a type are a few hundred bytes.
const WALK_STACK_PER_LEVEL: usize = 2048;

impl Opened {
    fn load(ruby: &Ruby, source: Source, threads: usize) -> Result<Arc<Self>, ScanError> {
        let elements = footer_elements(&source)?;
        if elements > MAX_ELEMENTS {
            return Err(ScanError::Unsupported(format!(
                "the footer may describe {elements} schema elements, and parket reads at most {MAX_ELEMENTS}"
            )));
        }
        // The embedded Arrow schema is ignored: honouring it lets a file
        // ask for Arrow types outside the set the converters handle, and a
        // malformed one makes the whole file unreadable.
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let load = || {
            let meta = ArrowReaderMetadata::load(&source, options)?;
            let levels = meta::schema_levels(meta.parquet_schema().root_schema());
            if levels > meta::MAX_SCHEMA_DEPTH {
                // `meta` is freed on the way out, on the stack that was
                // sized for it: freeing a schema recurses as loading does.
                return Err(ScanError::Unsupported(format!(
                    "schema nests deeper than {} levels",
                    meta::MAX_SCHEMA_DEPTH
                )));
            }
            let nest = meta::nesting(meta.schema().fields());
            Ok((meta, nest))
        };
        // arrow-rs recurses as deep as the schema nests, which is only
        // known once it has: a file may nest as deep as it has elements,
        // and a stack that runs out is not an error `guard` can catch. So
        // the stack is sized for the worst this footer can hold, and the
        // caller's is used only if it is known to have that much.
        let stack = STACK_HEADROOM + elements * LOAD_STACK_PER_ELEMENT;
        let (meta, nest) = if elements <= INLINE_ELEMENTS && ffi::stack_headroom(ruby, stack) {
            guard(load)?
        } else {
            guard_on_stack(stack, load)?
        };
        let rows = meta::held_rows(&meta)?;
        Ok(Arc::new(Self {
            source,
            meta,
            closed: AtomicBool::new(false),
            scans: Scans::default(),
            threads,
            nest,
            rows,
            encrypted: OnceLock::new(),
        }))
    }

    /// `error`, with which a scan of `plan` failed in row group `rg`, as
    /// what it is to the caller: if the scan read a column chunk of that
    /// row group that is encrypted, which this build cannot do, that is
    /// what is wrong with the file, and not the damage that arrow-rs
    /// takes the bytes of such a chunk for. The columns of such a file
    /// that are not encrypted read like any others.
    ///
    /// Only a failure that says the file is damaged is looked into, and
    /// the footer is read again for the first of those only. Calls no
    /// Ruby, and so may run on a decode thread.
    pub(crate) fn classify(&self, plan: &ScanPlan, rg: usize, error: ScanError) -> ScanError {
        if !matches!(error, ScanError::Format(_)) {
            return error;
        }
        let encrypted = self.encrypted.get_or_init(|| {
            let metadata = self.meta.metadata();
            let leaves = self.meta.parquet_schema().num_columns();
            footer::encrypted_chunks(&self.source, metadata.num_row_groups(), leaves)
        });
        match plan.column_among(encrypted, rg) {
            Some(column) => ScanError::Unsupported(format!(
                "column {column:?} is encrypted (row group {rg}), and this build of parket does \
                 not decrypt; use columns: to read the other columns"
            )),
            None => error,
        }
    }

    /// The stack a native call on this file wants free before it plans a
    /// scan or describes the schema.
    fn walk_stack(&self) -> usize {
        STACK_HEADROOM + self.nest * WALK_STACK_PER_LEVEL
    }
}

/// The eight bytes every Parquet file ends in: the length of the footer,
/// then the magic.
const TAIL: usize = 8;

/// An upper bound on the number of schema elements arrow-rs will find in
/// the footer of `source`, and so on how deep its schema can nest. 0 for a
/// file whose footer arrow-rs refuses to parse at all.
///
/// The bound must hold for every input, a hostile one included, so it
/// rests on what cannot be argued with: an element takes at least a byte,
/// so a footer holds no more of them than it has bytes. A footer that
/// starts the way every writer starts one, with the version and then the
/// schema, states the element count next, and that is used if it is
/// smaller. Nothing here tries to parse the elements themselves: a second
/// parser that disagreed with arrow-rs about one crafted byte would be a
/// hole.
fn footer_elements(source: &Source) -> Result<usize, ScanError> {
    let Some(tail_at) = source.len().checked_sub(TAIL as u64) else {
        return Ok(0);
    };
    let tail = source.get_bytes(tail_at, TAIL)?;
    let Some((length, magic)) = tail.split_first_chunk::<4>() else {
        return Ok(0);
    };
    // The encrypted magic counts too, although this build refuses such a
    // file before it parses anything: a build with decryption would not.
    if magic != b"PAR1" && magic != b"PARE" {
        return Ok(0);
    }
    let length = u64::from(u32::from_le_bytes(*length));
    let Some(footer_at) = tail_at.checked_sub(length) else {
        return Ok(0);
    };
    let length = usize::try_from(length).unwrap_or(usize::MAX);
    let head = source.get_bytes(footer_at, length.min(FOOTER_HEAD))?;
    Ok(listed_elements(&head).map_or(length, |listed| listed.min(length)))
}

/// Enough of a footer to hold its version and the header of its schema
/// list, with room for varints longer than they need to be.
const FOOTER_HEAD: usize = 24;

/// The element count of the schema list, if `head` is the start of a
/// footer that begins with field 1 as an i32 (0x15) and field 2 as a list
/// (0x19). The three tokens are read exactly as arrow-rs reads them, and
/// anything else is no answer.
fn listed_elements(head: &[u8]) -> Option<usize> {
    let (&0x15, rest) = head.split_first()? else {
        return None;
    };
    let (_version, rest) = varint(rest)?;
    let (&0x19, rest) = rest.split_first()? else {
        return None;
    };
    let (&header, rest) = rest.split_first()?;
    let short = header >> 4;
    if header == 0 || short != 15 {
        // An empty list may be a bare zero; otherwise the high half of
        // the header is the count, unless it is 15.
        return Some(usize::from(short));
    }
    let (count, _rest) = varint(rest)?;
    usize::try_from(count).ok()
}

/// An unsigned varint and the bytes after it, or `None` if `bytes` ends
/// inside it. As in arrow-rs, a varint may run to any length, and the
/// groups past the 64th bit wrap around.
fn varint(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let mut value = 0u64;
    for (index, &byte) in bytes.iter().enumerate() {
        value |= u64::from(byte & 0x7f).wrapping_shl(7 * index as u32);
        if byte & 0x80 == 0 {
            return Some((value, bytes.get(index + 1..)?));
        }
    }
    None
}

/// Holds no Ruby object, so it needs no mark hook, and its destructor calls
/// no Ruby, so the GC may free it immediately.
#[derive(TypedData)]
#[magnus(class = "Parket::Reader", free_immediately, size)]
pub(crate) struct Reader {
    opened: Mutex<Option<Arc<Opened>>>,
    /// The scans that a `close` has stopped and is waiting for, for the
    /// length of that wait and empty otherwise. They are kept here and
    /// not in the frame of the `close`: the wait lets other Ruby threads
    /// run, and what one of them leaves behind by a fork is this frame,
    /// which nothing in the child would ever unwind.
    leaving: Mutex<Stopped>,
    /// Kept outside `Opened` so that `path` still answers after `close`.
    path: Option<SourcePath>,
}

impl DataTypeFunctions for Reader {
    fn size(&self) -> usize {
        // `try_lock`: this hook must neither block nor panic. A reader that
        // is busy opening or closing just reports its fixed part.
        let held = self.opened.try_lock().ok().and_then(|opened| {
            opened.as_ref().map(|opened| {
                // `get` does not wait for a look at the footer that is
                // under way.
                let encrypted = opened
                    .encrypted
                    .get()
                    .map_or(0, |chunks| chunks.capacity() * size_of::<(usize, usize)>());
                opened.source.heap_bytes() + opened.meta.metadata().memory_size() + encrypted
            })
        });
        size_of::<Self>()
            + self.path.as_ref().map_or(0, |path| path.bytes.len())
            + held.unwrap_or(0)
    }
}

impl Reader {
    fn new(opened: Arc<Opened>, path: Option<SourcePath>) -> Self {
        Self {
            opened: Mutex::new(Some(opened)),
            leaving: Mutex::new(Stopped::default()),
            path,
        }
    }

    fn open_path(ruby: &Ruby, path: RString, threads: usize) -> Result<Self, Fail> {
        let path = SourcePath {
            // SAFETY: the bytes are copied out before any other Ruby call
            // could move or free the string.
            bytes: unsafe { path.as_slice() }.to_vec(),
            encoding: ffi::encoding_index(path),
        };
        if path.bytes.contains(&0) {
            // The OS would silently open the part before the null byte.
            return Err(Fail::from(Error::new(
                ruby.exception_arg_error(),
                "path contains a null byte",
            )));
        }
        // The failure names the file and is returned as it is. This
        // frame owns the path, and an exception is not to be made by a
        // frame that owns anything; see `Fail`.
        let opened = Source::open_path(Path::new(OsStr::from_bytes(&path.bytes)))
            .map_err(ScanError::from)
            .and_then(|source| Opened::load(ruby, source, threads))
            .map_err(|error| error.with_path(&path))?;
        Ok(Self::new(opened, Some(path)))
    }

    fn open_fd(ruby: &Ruby, fd: RawFd, threads: usize) -> Result<Self, Fail> {
        let opened = Source::from_fd(fd)
            .map_err(ScanError::from)
            .and_then(|source| Opened::load(ruby, source, threads))?;
        Ok(Self::new(opened, None))
    }

    fn open_bytes(ruby: &Ruby, bytes: RString, threads: usize) -> Result<Self, Fail> {
        // SAFETY: the bytes are copied out before any other Ruby call could
        // move or free the string.
        let source = Source::from_bytes(unsafe { bytes.as_slice() });
        let opened = Opened::load(ruby, source, threads)?;
        Ok(Self::new(opened, None))
    }

    fn lock(&self) -> MutexGuard<'_, Option<Arc<Opened>>> {
        // The lock only guards an `Option` swap, which cannot be left half
        // done, so a poisoned lock still holds a valid value.
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The open file, for the duration of one native call or one scan.
    pub(crate) fn opened(&self) -> Result<Arc<Opened>, ScanError> {
        self.lock()
            .as_ref()
            .map(Arc::clone)
            .ok_or(ScanError::Closed)
    }

    /// The open file, for a native call that plans a scan or walks the
    /// schema, once the caller's stack is known to have room for it.
    fn enter(&self, ruby: &Ruby) -> Result<Arc<Opened>, Fail> {
        let opened = self.opened()?;
        check_stack(ruby, opened.walk_stack())?;
        Ok(opened)
    }

    /// Closes the reader: every read raises from here on, the scans that
    /// are still open on it are stopped, and the descriptor is closed.
    ///
    /// A scan that was abandoned half-read holds the file, and its decode
    /// threads if it has any, until the GC frees its cursor, which the GC
    /// may not do for as long as the process runs. So neither is left to
    /// it. The decode threads of every scan are told to stop, as freeing
    /// the cursor tells them (`Scans::stop`), and the descriptor is closed
    /// where it is, for whoever still holds a copy of the source
    /// (`Source::close`): the cursor of an abandoned scan, which keeps
    /// the footer, its plan and the batch it was in the middle of, all of
    /// them memory. A scan that goes on after this, in the block that
    /// called `close`, on another thread or from an Enumerator that is
    /// asked again, yields the rows of the batch it has in hand and then
    /// raises `ClosedError`, as it always did.
    ///
    /// Then the close waits for the threads it stopped to be gone, so
    /// that "closed" does not mean "about to be": as long as the end of a
    /// scan waits for its own, with the GVL held for a moment and without
    /// it for at most `pipeline::LEAVE_WAIT`; see `Stopped::leave`. The
    /// wait depends on nothing a Ruby thread does, the caller included,
    /// so it is safe wherever `close` is called from: the block of a scan
    /// that it stops, another thread, a handler of a signal, an `ensure`
    /// on the way out of the process. A thread that is held up in a read
    /// for longer than that ends when the read returns, and the
    /// descriptor is closed then.
    ///
    /// No Ruby code runs here, so no frame of this comes back through a
    /// continuation, and nothing here needs asking whether it did.
    fn close(ruby: &Ruby, rb_self: &Self) {
        let taken = rb_self.lock().take();
        let Some(opened) = taken else {
            return;
        };
        // In this order. A scan that finds its threads stopped, or a read
        // refused, has to find the reader closed as well, or it would
        // take the one for the end of the file and the other for a fault
        // of it.
        opened.closed.store(true, Ordering::Release);
        let stopped = opened.scans.stop();
        opened.source.close();
        // The reader's hold on the footer. The wait needs none.
        drop(opened);
        if stopped.is_empty() {
            return;
        }
        // Nothing else takes this lock: a second `close`, on any thread,
        // has returned above. Tried all the same, and never waited for.
        let Ok(mut leaving) = rb_self.leaving.try_lock() else {
            return;
        };
        *leaving = stopped;
        leaving.leave(ruby);
        // The reader keeps them for the wait and no longer.
        let stopped = std::mem::take(&mut *leaving);
        drop(leaving);
        drop(stopped);
    }

    fn is_closed(&self) -> bool {
        self.lock().is_none()
    }

    fn num_rows(rb_self: &Self) -> Result<i64, Fail> {
        let opened = rb_self.opened()?;
        Ok(opened.rows)
    }

    fn num_row_groups(rb_self: &Self) -> Result<usize, Fail> {
        let opened = rb_self.opened()?;
        Ok(opened.meta.metadata().num_row_groups())
    }

    fn schema(ruby: &Ruby, rb_self: &Self) -> Result<Value, Fail> {
        let opened = rb_self.enter(ruby)?;
        let node = guard(|| meta::schema(&opened.meta))?;
        Ok(ffi::to_value(ruby, &node)?)
    }

    fn file_info(ruby: &Ruby, rb_self: &Self) -> Result<Value, Fail> {
        let opened = rb_self.opened()?;
        let node = guard(|| Ok(meta::file_info(&opened.meta)))?;
        Ok(ffi::to_value(ruby, &node)?)
    }

    /// The row groups and their column chunks, as the nested Arrays that
    /// `lib/parket/metadata.rb` makes its objects of.
    fn row_groups(ruby: &Ruby, rb_self: &Self) -> Result<Value, Fail> {
        let opened = rb_self.enter(ruby)?;
        // Under `guard`: the statistics of a file are read through
        // arrow-rs accessors that take their being well-formed for granted.
        let node = guard(|| Ok(meta::row_groups(&opened.meta)))?;
        Ok(ffi::to_value(ruby, &node)?)
    }

    fn path(ruby: &Ruby, rb_self: &Self) -> Result<Option<Value>, Fail> {
        let path = rb_self
            .path
            .as_ref()
            .map(|path| ffi::encoded_str(ruby, &path.bytes, path.encoding))
            .transpose()?;
        Ok(path)
    }

    /// The Parquet leaves that a scan of `columns` decodes a second time,
    /// in ascending order, or nil if it decodes none twice; see `int96`.
    /// For the tests only: that a value is decoded once shows in time
    /// alone, which a test cannot hold to.
    fn twin_leaves(
        ruby: &Ruby,
        rb_self: &Self,
        columns: Option<Vec<String>>,
    ) -> Result<Option<Vec<usize>>, Fail> {
        let opened = rb_self.enter(ruby)?;
        let selection = Selection {
            columns,
            row_groups: None,
            offset: 0,
            limit: None,
        };
        let plan = plan(&opened, selection, 1, false)?;
        Ok(plan.int96.as_ref().map(|twin| twin.leaves().to_vec()))
    }

    /// Validates a scan without running it and returns how much it yields:
    /// batches of `size` rows, or rows if `size` is nil. `as_array` is part
    /// of the validation: a file that repeats a column name can only be
    /// read as Arrays.
    #[allow(clippy::too_many_arguments)]
    fn scan_size(
        ruby: &Ruby,
        rb_self: &Self,
        size: Option<usize>,
        as_array: bool,
        columns: Option<Vec<String>>,
        row_groups: Option<Vec<usize>>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<u64, Fail> {
        let opened = rb_self.enter(ruby)?;
        let selection = Selection {
            columns,
            row_groups,
            offset,
            limit,
        };
        // A row count does not depend on the batch size; any valid one will do.
        let plan = plan(&opened, selection, size.unwrap_or(1), !as_array)?;
        cursor::converters(&plan)?;
        Ok(match size {
            Some(_) => plan.batches(),
            None => plan.total_rows,
        })
    }

    /// Yields every batch of the selection to the block of the calling
    /// Ruby method.
    #[allow(clippy::too_many_arguments)]
    fn each_batch(
        ruby: &Ruby,
        rb_self: &Self,
        size: usize,
        as_array: bool,
        columns: Option<Vec<String>>,
        row_groups: Option<Vec<usize>>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<(), Fail> {
        let opened = rb_self.enter(ruby)?;
        let selection = Selection {
            columns,
            row_groups,
            offset,
            limit,
        };
        // `plan` consumes the selection: once the scan starts yielding,
        // this frame may never be unwound, or may return twice, so it
        // must own no heap memory.
        let plan = plan(&opened, selection, size, !as_array)?;
        cursor::each_batch(ruby, opened, plan, as_array)
    }

    /// Yields every row of the selection to the block of the calling Ruby
    /// method.
    fn each_row(
        ruby: &Ruby,
        rb_self: &Self,
        as_array: bool,
        columns: Option<Vec<String>>,
        row_groups: Option<Vec<usize>>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<(), Fail> {
        let opened = rb_self.enter(ruby)?;
        let width = match &columns {
            Some(names) => names.len(),
            None => opened.meta.schema().fields().len(),
        };
        let selection = Selection {
            columns,
            row_groups,
            offset,
            limit,
        };
        // As in `each_batch`: nothing owned may stay in this frame.
        let plan = plan(&opened, selection, row_batch_size(width), !as_array)?;
        cursor::each_row(ruby, opened, plan, as_array)
    }

    /// The cells of the top-level column `name` as one Array, in row order.
    fn column_to_a(
        ruby: &Ruby,
        rb_self: &Self,
        name: String,
        row_groups: Option<Vec<usize>>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Value, Fail> {
        let opened = rb_self.enter(ruby)?;
        let selection = Selection {
            columns: Some(vec![name]),
            row_groups,
            offset,
            limit,
        };
        // A single column is never a Hash, so a name the file repeats is
        // no obstacle: it reads its first occurrence.
        let plan = plan(&opened, selection, row_batch_size(1), false)?;
        cursor::column_to_a(ruby, opened, plan)
    }

    /// The top-level column `name` packed into bytes: what
    /// `Parket::Buffer` is made of; see `cursor::column_to_buffer`.
    fn column_to_buffer(
        ruby: &Ruby,
        rb_self: &Self,
        name: String,
        row_groups: Option<Vec<usize>>,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Value, Fail> {
        let opened = rb_self.enter(ruby)?;
        let selection = Selection {
            columns: Some(vec![name]),
            row_groups,
            offset,
            limit,
        };
        // As in `column_to_a`: a single column, whatever the file's names.
        let plan = plan(&opened, selection, buffer::batch_rows(), false)?.packing();
        cursor::column_to_buffer(ruby, opened, plan)
    }
}

/// How many rows a row scan decodes at a time. The caller never sees these
/// batches, so the size only trades memory against decode overhead: about
/// 256K cells, so that a wide table does not hold thousands of rows of
/// every column while the block works through them one by one.
///
/// Every batch costs each column's reader a fixed amount of work, which
/// short batches of many columns pay often. Measured on 100,000 rows of
/// 200 columns: rows as Arrays took 100.4 ms with 64K cells to a batch
/// (327 rows), 93.4 ms with 128K, 89.8 ms with 256K and no less with more,
/// on a fifth less CPU time; rows as Hashes took 367, 360 and 354 ms, on
/// a tenth less. A table of up to 32 columns is read 8192 rows at a time
/// either way, and from 1024 rows up that made no difference to five
/// columns.
fn row_batch_size(columns: usize) -> usize {
    (ROW_BATCH_CELLS / columns.max(1)).clamp(64, 8192)
}

const ROW_BATCH_CELLS: usize = 262_144;

/// Plans a scan under `guard`: planning reads row-group and chunk metadata
/// through arrow-rs accessors that index without checking.
fn plan(
    opened: &Opened,
    selection: Selection,
    batch_size: usize,
    hash_keys: bool,
) -> Result<ScanPlan, PlanError> {
    guard(|| {
        Ok(ScanPlan::build(
            &opened.meta,
            &selection,
            batch_size,
            hash_keys,
        ))
    })
    .map_err(PlanError::from)
    .and_then(|planned| planned)
}

/// `Parket._footer_walks`: see `footer::WALKS`.
fn footer_walks() -> u64 {
    footer::WALKS.load(Ordering::Relaxed)
}

pub(crate) fn init(ruby: &Ruby, module: &RModule) -> Result<(), Error> {
    let class = module.define_class("Reader", ruby.class_object())?;
    // Readers come from `Parket.open` only. Without this, `Reader.new` and
    // `dup` would produce an object with no Rust state behind it.
    class.undef_default_alloc_func();
    // The wrapper finds its class by name on first use, by a call of
    // `Object.const_get`, which is Ruby code, and magnus makes that call
    // from the frame that holds the reader it is about to wrap: the first
    // `Parket.open` of a process. A call into Ruby may return twice, and
    // that frame would then wrap the one reader in two objects, each of
    // which frees it. Looked up now, there is no such call later, and
    // this frame owns nothing.
    let _ = <Reader as TypedData>::class(ruby);

    class.define_singleton_method("_open_path", function!(Reader::open_path, 2))?;
    class.define_singleton_method("_open_fd", function!(Reader::open_fd, 2))?;
    class.define_singleton_method("_open_bytes", function!(Reader::open_bytes, 2))?;
    // For the tests only, and private for that reason; see `footer::WALKS`.
    module
        .singleton_class()?
        .define_private_method("_footer_walks", function!(footer_walks, 0))?;

    class.define_method("close", method!(Reader::close, 0))?;
    class.define_method("closed?", method!(Reader::is_closed, 0))?;
    class.define_method("num_rows", method!(Reader::num_rows, 0))?;
    class.define_method("num_row_groups", method!(Reader::num_row_groups, 0))?;
    class.define_method("path", method!(Reader::path, 0))?;
    class.define_method("_schema", method!(Reader::schema, 0))?;
    class.define_method("_file_info", method!(Reader::file_info, 0))?;
    class.define_method("_row_groups", method!(Reader::row_groups, 0))?;
    class.define_method("_scan_size", method!(Reader::scan_size, 6))?;
    class.define_method("_each_batch", method!(Reader::each_batch, 6))?;
    class.define_method("_each_row", method!(Reader::each_row, 5))?;
    class.define_method("_column_to_a", method!(Reader::column_to_a, 4))?;
    // Private from the start: `lib/parket/reader.rb` makes the entry
    // points above private once it has wrapped them.
    class.define_private_method("_column_to_buffer", method!(Reader::column_to_buffer, 4))?;
    class.define_private_method("_twin_leaves", method!(Reader::twin_leaves, 1))?;
    Ok(())
}
