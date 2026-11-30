//! One Ruby value into a column builder: a reader for each kind of column,
//! and `Bad`, a value that was refused, as plain data until the protect
//! around the conversion has returned.

mod bytes;
mod decimal;
mod num;
mod temporal;
