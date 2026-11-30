//! `Writer#append_batch`: whole columns, each an Array.

use magnus::{rb_sys::protect, Error, Ruby};

use crate::ffi::{self, Bytes, Slots, VALUE};

use super::{
    cell::{Source, What},
    rows::append,
    Call, Key,
};

/// The rows of an Array of columns, from row `start` on.
struct Columns {
    columns: VALUE,
    start: usize,
}

impl Source for Columns {
    #[inline(always)]
    unsafe fn cell(&self, row: usize, column: usize) -> Result<VALUE, (What, VALUE)> {
        // SAFETY: `columns` was seen to be an Array when the append
        // began, and an object does not become anything else. What it
        // holds may have been replaced since, and is looked at again.
        let Some(values) = Slots::of(self.columns).get(column) else {
            return Err((What::Changed, self.columns));
        };
        if !ffi::is_array(values) {
            return Err((What::Changed, values));
        }
        Slots::of(values)
            .get(self.start.wrapping_add(row))
            .ok_or((What::Changed, values))
    }
}

/// How many column names a message lists.
const NAMES_IN_ERROR: usize = 20;

/// `writer.append_batch(columns)`: what `Reader#each_batch` yields, a
/// Hash of column name to Array or an Array of Arrays in the order of
/// the schema.
pub(super) fn append_batch(ruby: &Ruby, call: &mut Call<'_>, columns: VALUE) -> Result<(), Error> {
    let width = call.core().width();
    // SAFETY, here and below: `columns` is an argument of the method that
    // is running, and what is read from it is used before the next call
    // into Ruby.
    let table = if unsafe { ffi::is_hash(columns) } {
        by_name(ruby, call, columns)?
    } else if unsafe { ffi::is_array(columns) } {
        columns
    } else {
        let got = ffi::describe(ruby, columns).class;
        return Err(Error::new(
            ruby.exception_type_error(),
            format!(
                "append_batch takes a Hash of column name to Array or an Array of Arrays, \
                 got {got}"
            ),
        ));
    };
    let given = unsafe { Slots::of(table) }.len();
    if given != width {
        return Err(Error::new(
            ruby.exception_arg_error(),
            format!("{given} columns for a schema of {width}"),
        ));
    }
    // Every column an Array, and all of one length. A column changed
    // after this is found out where its cells are read.
    let mut total = 0;
    for index in 0..width {
        let values = unsafe { Slots::of(table).get(index) }.unwrap_or(ffi::NIL);
        if !unsafe { ffi::is_array(values) } {
            let got = ffi::describe(ruby, values).class;
            return Err(Error::new(
                ruby.exception_type_error(),
                format!(
                    "column {:?}: expected an Array, got {got}",
                    call.name(index)
                ),
            ));
        }
        let length = unsafe { Slots::of(values) }.len();
        if index == 0 {
            total = length;
        } else if length != total {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!(
                    "column {:?} has {length} values and column {:?} has {total}",
                    call.name(index),
                    call.name(0)
                ),
            ));
        }
    }
    let outcome = append(ruby, call, total, |start| Columns {
        columns: table,
        start,
    });
    // Of a Hash, this frame is all that holds the Array of its columns.
    ffi::keep_alive(&table);
    outcome
}

/// The columns of the Hash `batch` as an Array in the order of the
/// schema. A column is found by its name as a String or as a Symbol; one
/// that is missing or there under both, and a key that is no column,
/// raise ArgumentError.
///
/// The Array is one that Ruby code cannot get at: the columns of the
/// append are then read from where nothing can take them away, which
/// the Hash is not.
fn by_name(ruby: &Ruby, call: &Call<'_>, batch: VALUE) -> Result<VALUE, Error> {
    let table = ffi::hidden_ary(ruby)?;
    let keys = call.keys();
    let mut found = 0usize;
    // The first column that is not there, or that is there twice.
    let mut odd = None;
    let (seen, wrong) = (&raw mut found, &raw mut odd);
    // SAFETY: `ruby` proves the GVL is held and the calls run under
    // protect, in a closure that captures a slice, two pointers to this
    // frame and VALUEs. A lookup compares keys, which is Ruby code only
    // if someone has redefined it for Strings.
    protect(|| unsafe {
        for (index, key) in keys.iter().enumerate() {
            let by_string = ffi::hash_lookup(batch, key.string.get());
            let by_symbol = ffi::hash_lookup(batch, key.symbol.get());
            match (by_string, by_symbol) {
                (Some(values), None) | (None, Some(values)) => {
                    seen.write(seen.read().wrapping_add(1));
                    ffi::ary_push(table, values);
                }
                (both, _) => {
                    wrong.write(Some((index, both.is_some())));
                    break;
                }
            }
        }
        ffi::NIL
    })?;
    if let Some((index, twice)) = odd {
        let name = call.name(index);
        let message = if twice {
            format!("the batch has column {name:?} twice, as a String and as a Symbol")
        } else {
            format!("the batch has no column {name:?}")
        };
        return Err(Error::new(ruby.exception_arg_error(), message));
    }
    // SAFETY: `batch` is a Hash, an argument of the method that is running.
    if found != unsafe { ffi::hash_size(batch) } {
        return Err(Error::new(
            ruby.exception_arg_error(),
            stray_key(ruby, call, batch, keys)?,
        ));
    }
    Ok(table)
}

/// The message for a Hash that has a key no column answers to.
fn stray_key(ruby: &Ruby, call: &Call<'_>, batch: VALUE, keys: &[Key]) -> Result<String, Error> {
    let width = keys.len();
    let mut stray = None;
    let mut look = |key: VALUE| {
        // Called by Ruby for each key: it compares, and does nothing that
        // could panic or call Ruby. A key is a column if it is one of the
        // two objects kept for it, or a String of the same bytes.
        // SAFETY: a key of a Hash that is alive, read at once.
        let known = keys
            .iter()
            .any(|kept| kept.string.get() == key || kept.symbol.get() == key)
            || unsafe { ffi::is_string(key) }
                && (0..width).any(|index| unsafe { Bytes::of(key).equals(call.name(index)) });
        if !known {
            stray = Some(key);
        }
        known
    };
    // SAFETY: GVL held, under protect, and the closure captures one
    // reference; `look` is as the callee wants it.
    protect(|| unsafe {
        ffi::hash_each_key(batch, &mut look);
        ffi::NIL
    })?;
    let Some(key) = stray else {
        // Not reached: the Hash has more keys than columns were found by.
        return Ok("the batch has a key that is no column".to_owned());
    };
    let named = (0..width.min(NAMES_IN_ERROR))
        .map(|index| format!("{:?}", call.name(index)))
        .collect::<Vec<_>>()
        .join(", ");
    let more = width.saturating_sub(NAMES_IN_ERROR);
    let schema = if more > 0 {
        format!("{named}, ... ({more} more)")
    } else {
        named
    };
    Ok(match ffi::name_text(key) {
        Some(name) => format!("unknown column {name:?}; the schema has {schema}"),
        None => format!(
            "a key of class {}; the schema has {schema}",
            ffi::describe(ruby, key).class
        ),
    })
}
