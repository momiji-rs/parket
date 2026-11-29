//! A second look at the footer, for the one thing arrow-rs leaves out of
//! what it makes of it: which column chunks are encrypted.
//!
//! A file can be encrypted with its footer left readable, and then some
//! of its columns may not be encrypted at all. arrow-rs, built without
//! decryption, reads such a footer as that of an ordinary file and drops
//! the fields that say which chunks are encrypted. The plain columns read
//! as they should. An encrypted one fails at its first page, whose bytes
//! are not a page header, with whatever arrow-rs makes of them: a message
//! about a missing Thrift field, which is also what a corrupt page gives.
//! The message cannot tell the two apart, and the footer can.
//!
//! So the look is taken when a scan has failed that way, and not before:
//! it decides the class of an error and nothing more, and a file whose
//! scans do not fail never pays for it. No column that reads is refused
//! because of what is found here.
//!
//! This is not a parser of the footer: it knows the path to one field and
//! steps over everything else by its wire type. Where arrow-rs reads a
//! footer in a way of its own, this follows it as far as that is cheap:
//! the last list of row groups counts if there are several, a second list
//! of chunks in a row group goes on where the first ended, a struct ends
//! at any byte whose low half is zero, a varint may be of any length, and
//! a field number is what its low 16 bits say. Where the two still part,
//! the answer may be wrong either way. arrow-rs reads the fields it knows
//! by the type their place in the format gives them, and this steps over
//! them by the type the bytes state, so a footer that states another type
//! for such a field is walked to somewhere else than arrow-rs reads it,
//! and a mark may be missed, or seen where there is none. A mark that is
//! missed leaves the scan failing as it would have without the look, and
//! one seen in error turns the failure of a corrupt chunk into that of
//! an encrypted one. Neither is in a file that any writer produces.

use std::sync::atomic::{AtomicU64, Ordering};

use parquet::file::reader::{ChunkReader, Length};

use crate::source::Source;

/// The eight bytes every Parquet file ends in: the length of the footer,
/// then the magic.
const TAIL: usize = 8;

/// How many footers this process has walked. Only a test reads it: that
/// a scan of a sound file walks none is a count, where the time it saves
/// is not something a test can hold to.
pub(crate) static WALKS: AtomicU64 = AtomicU64::new(0);

/// The chunks of `source` that its footer marks as encrypted, each once,
/// as (row group, leaf column), in ascending order; those of the first
/// `groups` row groups and `leaves` leaf columns, which are all that
/// arrow-rs made anything of. Empty if there are none, or if the footer
/// cannot be read the way this reads it.
pub(crate) fn encrypted_chunks(
    source: &Source,
    groups: usize,
    leaves: usize,
) -> Vec<(usize, usize)> {
    WALKS.fetch_add(1, Ordering::Relaxed);
    let footer = || {
        let tail_at = source.len().checked_sub(TAIL as u64)?;
        let tail = source.get_bytes(tail_at, TAIL).ok()?;
        let (length, magic) = tail.split_first_chunk::<4>()?;
        if magic != b"PAR1" {
            return None;
        }
        let length = u64::from(u32::from_le_bytes(*length));
        let footer_at = tail_at.checked_sub(length)?;
        source
            .get_bytes(footer_at, usize::try_from(length).ok()?)
            .ok()
    };
    let mut found = footer()
        .and_then(|footer| Walk::new(&footer).encrypted())
        .unwrap_or_default();
    found.retain(|&(rg, leaf)| rg < groups && leaf < leaves);
    // A list of row groups or of chunks that the footer has twice is not
    // walked in ascending order.
    found.sort_unstable();
    found.dedup();
    found.shrink_to_fit();
    found
}

/// The wire types of Thrift's compact protocol.
mod wire {
    pub(super) const TRUE: u8 = 1;
    pub(super) const FALSE: u8 = 2;
    pub(super) const BYTE: u8 = 3;
    pub(super) const I16: u8 = 4;
    pub(super) const I32: u8 = 5;
    pub(super) const I64: u8 = 6;
    pub(super) const DOUBLE: u8 = 7;
    pub(super) const BINARY: u8 = 8;
    pub(super) const LIST: u8 = 9;
    pub(super) const SET: u8 = 10;
    pub(super) const MAP: u8 = 11;
    pub(super) const STRUCT: u8 = 12;
    pub(super) const UUID: u8 = 13;
}

/// `FileMetaData.row_groups`, `RowGroup.columns` and
/// `ColumnChunk.crypto_metadata`, as the format numbers them.
const ROW_GROUPS: i16 = 4;
const COLUMNS: i16 = 1;
const CRYPTO_METADATA: i16 = 8;

/// How deep the values that are stepped over may nest: as deep as
/// arrow-rs steps over them. A footer nests five or six deep; the walk
/// recurses once per level, in frames of a few words.
const MAX_DEPTH: usize = 64;

/// A position in the bytes of a footer. Every step checks that the bytes
/// it takes are there, and takes at least one, so a walk ends.
struct Walk<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Walk<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn byte(&mut self) -> Option<u8> {
        let byte = *self.bytes.get(self.at)?;
        self.at += 1;
        Some(byte)
    }

    fn step(&mut self, bytes: usize) -> Option<()> {
        let end = self.at.checked_add(bytes)?;
        (end <= self.bytes.len()).then(|| self.at = end)
    }

    /// As in arrow-rs, a varint may run to any length, and the groups
    /// past the 64th bit wrap around.
    fn varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f).wrapping_shl(shift);
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift = shift.wrapping_add(7);
        }
    }

    /// The id and the wire type of the next field of the struct the walk
    /// is in, where the field before it had the id `last`; `Some(None)`
    /// at the end of the struct, which is any byte that states no type.
    fn field(&mut self, last: i16) -> Option<Option<(i16, u8)>> {
        let head = self.byte()?;
        let kind = head & 0x0f;
        if kind == 0 {
            return Some(None);
        }
        let id = match head >> 4 {
            // The id follows, zigzag-encoded, and is its low 16 bits.
            0 => {
                let coded = self.varint()?;
                ((coded >> 1) as i64 ^ -((coded & 1) as i64)) as i16
            }
            delta => last.checked_add(i16::from(delta))?,
        };
        Some(Some((id, kind)))
    }

    /// The element type and the length of the list or set that starts
    /// here.
    fn list(&mut self) -> Option<(u8, u64)> {
        let head = self.byte()?;
        let count = match head >> 4 {
            15 => self.varint()?,
            count => u64::from(count),
        };
        Some((head & 0x0f, count))
    }

    /// Steps over a value of wire type `kind` that is the element of a
    /// list or a map, or the value of a field if `field` is set: a
    /// boolean field has its value in its type.
    fn skip(&mut self, kind: u8, field: bool, depth: usize) -> Option<()> {
        let depth = depth.checked_sub(1)?;
        match kind {
            wire::TRUE | wire::FALSE if field => Some(()),
            wire::TRUE | wire::FALSE | wire::BYTE => self.step(1),
            wire::I16 | wire::I32 | wire::I64 => self.varint().map(|_| ()),
            wire::DOUBLE => self.step(8),
            wire::UUID => self.step(16),
            wire::BINARY => {
                let length = usize::try_from(self.varint()?).ok()?;
                self.step(length)
            }
            wire::LIST | wire::SET => {
                let (element, count) = self.list()?;
                for _ in 0..count {
                    self.skip(element, false, depth)?;
                }
                Some(())
            }
            wire::MAP => {
                let count = self.varint()?;
                if count == 0 {
                    return Some(());
                }
                let kinds = self.byte()?;
                for _ in 0..count {
                    self.skip(kinds >> 4, false, depth)?;
                    self.skip(kinds & 0x0f, false, depth)?;
                }
                Some(())
            }
            wire::STRUCT => {
                // The ids do not matter to a step over the fields.
                while let Some((_, kind)) = self.field(0)? {
                    self.skip(kind, true, depth)?;
                }
                Some(())
            }
            _ => None,
        }
    }

    /// Calls `each` at the start of every struct of every list of structs
    /// that a field `wanted` of the struct the walk is in holds, after
    /// `first` at the start of each such list, and steps over the other
    /// fields. `each` has to step over the struct it is called for.
    ///
    /// The field is taken for a list whatever type it states, as arrow-rs
    /// takes a field it knows.
    fn structs_of(
        &mut self,
        wanted: i16,
        first: &mut dyn FnMut(),
        each: &mut dyn FnMut(&mut Self) -> Option<()>,
    ) -> Option<()> {
        let mut last = 0;
        while let Some((id, kind)) = self.field(last)? {
            if id == wanted {
                first();
                let (element, count) = self.list()?;
                if count > 0 && element != wire::STRUCT {
                    return None;
                }
                // Each struct takes a byte at least, so a count that the
                // bytes do not hold ends the walk, not the address space.
                for _ in 0..count {
                    each(self)?;
                }
            } else {
                self.skip(kind, true, MAX_DEPTH)?;
            }
            last = id;
        }
        Some(())
    }

    /// The chunks marked as encrypted, in a walk that starts at the start
    /// of a footer: each once per list of chunks it is in.
    fn encrypted(mut self) -> Option<Vec<(usize, usize)>> {
        // Shared by the two closures below, which run in turn.
        let rg = std::cell::Cell::new(0usize);
        let found = std::cell::RefCell::new(Vec::new());
        self.structs_of(
            ROW_GROUPS,
            // arrow-rs keeps the last list of row groups it reads.
            &mut || {
                rg.set(0);
                found.borrow_mut().clear();
            },
            &mut |walk| {
                let group = rg.get();
                rg.set(group.checked_add(1)?);
                // arrow-rs appends the chunks of every list of them that
                // a row group has, so a second list goes on counting.
                let mut leaf = 0usize;
                walk.structs_of(COLUMNS, &mut || {}, &mut |walk| {
                    let at = leaf;
                    leaf = leaf.checked_add(1)?;
                    let mut marked = false;
                    let mut last = 0;
                    while let Some((id, kind)) = walk.field(last)? {
                        marked |= id == CRYPTO_METADATA;
                        walk.skip(kind, true, MAX_DEPTH)?;
                        last = id;
                    }
                    // Once per chunk, however often it has the field.
                    if marked {
                        found.borrow_mut().push((group, at));
                    }
                    Some(())
                })
            },
        )?;
        Some(found.into_inner())
    }
}
