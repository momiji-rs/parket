//! The arrow-rs floor of the write benchmark: encode arrays that were built
//! before the clock started into a Parquet file, with the row groups, the
//! encodings and the hand-offs of the parket file it is compared with, on
//! one thread or on a pool over (row group, column) tasks. It shares no
//! code with the extension.
//!
//! Not written yet: until it is, it says so and fails, so that no harness
//! takes its silence for a measurement.

use std::process::ExitCode;

fn main() -> ExitCode {
    eprintln!("wfloor: not implemented yet");
    ExitCode::FAILURE
}
