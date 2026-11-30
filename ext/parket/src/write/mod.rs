//! `Parket::Writer`, the object behind `Parket.write`: its TypedData and
//! methods, its state (open, closed with the summary of the file, failed
//! with the text of the failure, aborted), the check that the process is
//! still the one that opened it, and the free hook.

mod batch;
mod cell;
mod column;
mod engine;
mod props;
mod rows;
mod schema;
mod sink;

use magnus::{Error, RModule, Ruby};

pub(crate) fn init(_ruby: &Ruby, _module: &RModule) -> Result<(), Error> {
    Ok(())
}
