//! parket: a Parquet reader for Ruby on top of arrow-rs.

#[cfg(target_endian = "big")]
compile_error!(
    "parket hands out column buffers as raw little-endian bytes and has no big-endian byte-swap path"
);
#[cfg(not(unix))]
compile_error!("parket reads files with pread and supports unix targets only");

mod buffer;
mod convert;
mod cursor;
mod emit;
mod error;
mod ffi;
mod footer;
mod gvl;
mod int96;
mod meta;
mod pages;
mod pipeline;
mod plan;
mod reader;
mod source;
mod write;

use magnus::{Error, Ruby};

#[magnus::init]
fn init(ruby: &Ruby) -> Result<(), Error> {
    let module = ruby.define_module("Parket")?;
    // Errors come first: every later module may raise them while it registers.
    error::init(ruby, &module)?;
    ffi::init(ruby, &module)?;
    gvl::init(ruby, &module)?;
    source::init(ruby, &module)?;
    reader::init(ruby, &module)?;
    meta::init(ruby, &module)?;
    plan::init(ruby, &module)?;
    pipeline::init(ruby, &module)?;
    cursor::init(ruby, &module)?;
    emit::init(ruby, &module)?;
    convert::init(ruby, &module)?;
    buffer::init(ruby, &module)?;
    write::init(ruby, &module)?;
    Ok(())
}
