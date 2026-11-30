//! `ColumnBuilder`: the values of one column since the last hand-off, as
//! plain vectors with a validity bitmap. It counts its raw bytes, truncates
//! to a row count to undo a failed append, and gives its contents up as
//! `Parts`, which hold no Ruby value and which a worker turns into an Arrow
//! array.
