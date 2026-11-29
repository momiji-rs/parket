//! Deterministic data for the parket benchmark tools and test fixtures.
//!
//! Every value is a closed form of the row index and every null comes from a
//! stateless hash, so the files are byte-reproducible and a Ruby worker or a
//! test can recompute any cell without trusting what the generator wrote.
//!
//! Nothing but the module list belongs in this file. It ships with the gem,
//! and for one reason: cargo refuses to load a workspace when the manifest
//! of a member, or the file of its library target, is missing. Installing
//! the gem never compiles this crate, so the modules named here are not
//! shipped. `test/packaging_test.rb` holds the file to that.

mod common;
pub mod fixtures;
pub mod sha256;
pub mod shapes;
#[cfg(test)]
mod tests;

pub use common::{h, open_canonical, Res, BENCH_DATA, CATS, GENERATOR};
