//! What arrow-rs reads the pages of a column chunk through: one row group
//! at a time for a reader, and a few headers at a time for the look the
//! plan takes at a row group before it cuts it.
//!
//! arrow-rs has a builder that does the first by itself. A reader is built
//! from the parts here instead for the sake of one field of a page header;
//! see `Pages`.

use std::{
    io::{self, Read, Take},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};

use bytes::Bytes;
use parquet::{
    arrow::arrow_reader::RowGroups,
    column::page::{Page, PageIterator, PageMetadata, PageReader},
    errors::{ParquetError, Result},
    file::{
        metadata::{ParquetMetaData, RowGroupMetaData},
        reader::{ChunkReader, Length},
        serialized_reader::SerializedPageReader,
    },
};

use crate::source::{Source, SourceRead};

/// One row group of a file, as the source of the pages of its columns.
pub(crate) struct Group {
    source: Arc<Source>,
    metadata: Arc<ParquetMetaData>,
    rg: usize,
}

impl Group {
    pub(crate) fn new(source: &Source, metadata: &Arc<ParquetMetaData>, rg: usize) -> Self {
        Self {
            source: Arc::new(source.clone()),
            metadata: Arc::clone(metadata),
            rg,
        }
    }

    fn group(&self) -> Option<&RowGroupMetaData> {
        self.metadata.row_groups().get(self.rg)
    }
}

impl RowGroups for Group {
    fn num_rows(&self) -> usize {
        self.group()
            .and_then(|group| usize::try_from(group.num_rows()).ok())
            .unwrap_or(0)
    }

    fn column_chunks(&self, leaf: usize) -> Result<Box<dyn PageIterator>> {
        Ok(Box::new(Chunk {
            source: Arc::clone(&self.source),
            metadata: Arc::clone(&self.metadata),
            rg: self.rg,
            leaf,
            taken: false,
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(self.group().into_iter())
    }

    fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }
}

/// The one column chunk that a leaf column has in a row group, handed to
/// arrow-rs as the sequence of chunks it asks for.
struct Chunk {
    source: Arc<Source>,
    metadata: Arc<ParquetMetaData>,
    rg: usize,
    leaf: usize,
    taken: bool,
}

impl Chunk {
    fn open(&self) -> Result<Box<dyn PageReader>> {
        // Looked up, not indexed: a corrupt footer may list fewer chunks
        // in a row group than its schema has columns.
        let group = self.metadata.row_groups().get(self.rg);
        let Some((group, chunk)) =
            group.and_then(|group| Some((group, group.columns().get(self.leaf)?)))
        else {
            return Err(ParquetError::General(format!(
                "row group {} has no column chunk {}",
                self.rg, self.leaf
            )));
        };
        let rows = usize::try_from(group.num_rows()).unwrap_or(0);
        let headers = Arc::new(AtomicUsize::new(0));
        let source = Arc::new(Counted {
            source: Source::clone(&self.source),
            headers: Arc::clone(&headers),
        });
        let pages = SerializedPageReader::new(source, chunk, rows, None)?;
        Ok(Box::new(Pages {
            pages,
            headers,
            flat: chunk.column_descr().max_rep_level() == 0,
        }))
    }
}

impl Iterator for Chunk {
    type Item = Result<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        if std::mem::replace(&mut self.taken, true) {
            return None;
        }
        Some(self.open())
    }
}

impl PageIterator for Chunk {}

/// The pages of one column chunk, as arrow-rs reads them itself, except
/// for what `peek_next_page` says of a version 2 data page, and for a
/// chunk that holds a page which is neither data nor a dictionary.
///
/// The header of a version 2 data page states two counts: its values,
/// null or not, and its rows. In a column that is not repeated every value
/// is a row, so the two are one number, and arrow-rs takes each on trust
/// in a different place: it decodes a page by its values and skips one by
/// its rows. A reader that starts in the middle of a row group, for
/// `offset:` or as one of the pieces a row group is cut into, gets to its
/// first row by skipping. With a header in which the two counts differ it
/// would start at another row than the one a reader of the whole row group
/// counts to, and the scan would yield some rows twice and others not at
/// all, without an error and depending on the number of threads.
///
/// So the row count of such a page is withheld, and arrow-rs then skips by
/// the values too: every reader counts the rows of a page the same way,
/// whether it decodes the page or passes over it.
///
/// The format has a third kind of page, the index page, which no writer
/// is known to produce. arrow-rs passes over one in two ways that do not
/// agree. Reading pages in turn, it steps over the header and the body.
/// Looking ahead, which is how it skips, it steps over the header only and
/// takes the body for the header of the next page. A body that happens to
/// read as one gives a reader that skips rows which no reader of the whole
/// row group ever sees. So a chunk with such a page is refused, by every
/// reader alike and wherever in the chunk the page is met; see
/// `Pages::one_header`.
struct Pages {
    pages: SerializedPageReader<Counted>,
    /// The page headers arrow-rs has asked the source for so far.
    headers: Arc<AtomicUsize>,
    /// Whether the column is not repeated, at any level.
    flat: bool,
}

const ODD_PAGE: &str = "a column chunk holds a page that is neither a data page nor a dictionary \
                        page, which parket does not read";

impl Pages {
    /// Fails if arrow-rs, in a call that began when it had asked for
    /// `before` headers, asked for more than the one of the page the call
    /// was for, or for any at all in a call that found the chunk at its
    /// end (`ended`): it then passed over a page of a kind it has no use
    /// for.
    ///
    /// The answer of that call is not looked at, error or not: what
    /// arrow-rs made of the bytes after such a page depends on which way
    /// it passed over it.
    fn one_header(&self, before: usize, ended: bool) -> Result<()> {
        let asked = self.headers.load(Ordering::Relaxed).wrapping_sub(before);
        if asked > usize::from(!ended) {
            return Err(ParquetError::General(ODD_PAGE.to_owned()));
        }
        Ok(())
    }
}

impl Iterator for Pages {
    type Item = Result<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for Pages {
    fn get_next_page(&mut self) -> Result<Option<Page>> {
        let before = self.headers.load(Ordering::Relaxed);
        let next = self.pages.get_next_page();
        self.one_header(before, matches!(next, Ok(None)))?;
        next
    }

    fn peek_next_page(&mut self) -> Result<Option<PageMetadata>> {
        let before = self.headers.load(Ordering::Relaxed);
        let next = self.pages.peek_next_page();
        self.one_header(before, matches!(next, Ok(None)))?;
        let mut next = next?;
        if let (true, Some(page)) = (self.flat, next.as_mut()) {
            page.num_rows = None;
        }
        Ok(next)
    }

    fn skip_next_page(&mut self) -> Result<()> {
        self.pages.skip_next_page()
    }

    fn supports_deferred_dictionary(&self) -> bool {
        self.pages.supports_deferred_dictionary()
    }

    fn take_deferred_dictionary(&mut self) -> Result<Option<Page>> {
        self.pages.take_deferred_dictionary()
    }

    fn at_record_boundary(&mut self) -> Result<bool> {
        // arrow-rs answers this by looking ahead.
        let before = self.headers.load(Ordering::Relaxed);
        let boundary = self.pages.at_record_boundary();
        self.one_header(before, false)?;
        boundary
    }
}

/// A source that counts the readers it hands out. arrow-rs asks for one
/// per page header it reads, and for one more, which it leaves unread,
/// each time it is asked for a page whose header it has already looked
/// at: at most one per call for a page, unless it passes over a page.
struct Counted {
    source: Source,
    headers: Arc<AtomicUsize>,
}

impl Length for Counted {
    fn len(&self) -> u64 {
        self.source.len()
    }
}

impl ChunkReader for Counted {
    type T = SourceRead;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        // One reader has one chunk and is used by one thread; the count
        // is atomic only so that the source can be shared the way arrow-rs
        // wants one.
        self.headers.fetch_add(1, Ordering::Relaxed);
        self.source.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        self.source.get_bytes(start, length)
    }
}

/// A source that gives out a limited number of reads, each of a limited
/// length, and a limited amount of parsing over all of them: what a look
/// at the first page headers of some column chunks is allowed to cost,
/// whatever the chunks hold.
///
/// arrow-rs reads one header per call of `get_read`. It also reads on
/// without returning for as long as the headers it finds are of a kind it
/// has no use for, so the pages cannot be counted from outside; the reads
/// can.
///
/// Nor is a header of a bounded size. arrow-rs steps over the fields of
/// one that it does not know a byte at a time, at some six nanoseconds
/// each, and a header may be made of nothing else: a file of a megabyte,
/// with 256 column chunks that all point at eighteen such headers of
/// 64 KiB, once held the calling thread, and with it every Ruby thread,
/// for 1.9 seconds per scan. So the looks of one scan share an allowance
/// of work, `LOOK_WORK`, and a look that finds it spent reads the end of
/// the file where there is none, which arrow-rs reports as a header cut
/// short.
pub(crate) struct Metered {
    source: Source,
    /// The reads still to be had, over every clone of the allowance.
    left: Arc<AtomicUsize>,
    /// The work still to be had; see `Budgeted`.
    work: Arc<AtomicU64>,
}

/// The most bytes of one read. A page header is some tens of bytes, and a
/// few kilobytes with long statistics in it.
const HEADER_BYTES: u64 = 64 * 1024;

/// The work that the looks of one scan may come to, in the units of
/// `Budgeted`: about two million single bytes, which is 12 ms of arrow-rs
/// going through unknown fields, measured at 5.9 ns each.
///
/// What a look at sound files costs is far below it. 256 column chunks
/// of 18 headers of some 60 bytes each come to 280,000 units, and with
/// four kilobytes of statistics in every header, which is the most the
/// common writers put there, to 600,000.
pub(crate) const LOOK_WORK: u64 = 2 << 20;

impl Metered {
    /// `left` is how many reads remain, and `work` how much parsing; each
    /// may be shared with other sources, which then draw on one allowance.
    pub(crate) fn new(source: &Source, left: &Arc<AtomicUsize>, work: &Arc<AtomicU64>) -> Self {
        Self {
            source: source.clone(),
            left: Arc::clone(left),
            work: Arc::clone(work),
        }
    }

    fn spend(&self) -> Result<()> {
        // A look is taken by one thread; the count is atomic only so that
        // the source can be shared the way arrow-rs wants one.
        let left = self.left.load(Ordering::Relaxed);
        if left == 0 {
            return Err(ParquetError::General(
                "too many page headers for a look at a column chunk".to_owned(),
            ));
        }
        self.left.store(left - 1, Ordering::Relaxed);
        Ok(())
    }
}

impl Length for Metered {
    fn len(&self) -> u64 {
        self.source.len()
    }
}

impl ChunkReader for Metered {
    type T = Budgeted;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        self.spend()?;
        Ok(Budgeted {
            inner: self.source.get_read(start)?.take(HEADER_BYTES),
            work: Arc::clone(&self.work),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        self.spend()?;
        if length as u64 > HEADER_BYTES || !draw(&self.work, length) {
            return Err(ParquetError::General(
                "too many bytes for a look at a column chunk".to_owned(),
            ));
        }
        self.source.get_bytes(start, length)
    }
}

/// The bytes of a read that cost as much as the read itself. arrow-rs
/// takes the bytes it parses one read each, and the ones it only copies
/// or steps over (a string, the statistics of a page) thousands at a
/// time, at a hundredth of the cost per byte.
const BYTES_PER_WORK: u64 = 64;

/// Takes what a read of `bytes` bytes costs from the allowance `work`.
/// `false` if the allowance was spent before.
fn draw(work: &AtomicU64, bytes: usize) -> bool {
    // As for `Metered::spend`: one thread, so no update is lost.
    let left = work.load(Ordering::Relaxed);
    if left == 0 {
        return false;
    }
    let cost = 1 + bytes as u64 / BYTES_PER_WORK;
    work.store(left.saturating_sub(cost), Ordering::Relaxed);
    true
}

/// What `Metered` hands out to read a header through: the bytes of the
/// source, for as long as the allowance of work lasts, and the end of the
/// file after that.
///
/// It sits outside the buffer of the source, so what it counts is what
/// the parser of arrow-rs asks for, call by call.
pub(crate) struct Budgeted {
    inner: Take<SourceRead>,
    work: Arc<AtomicU64>,
}

impl Read for Budgeted {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.work.load(Ordering::Relaxed) == 0 {
            return Ok(0);
        }
        let read = self.inner.read(buffer)?;
        draw(&self.work, read);
        Ok(read)
    }
}
