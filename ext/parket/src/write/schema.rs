//! The schema of a file being written: the field rows Ruby hands over as
//! one `ColumnSpec` (name, kind, nullable) per column, the Arrow `Schema`
//! of those, and the Parquet root that `ArrowSchemaConverter` makes of it,
//! with the leaf of a uuid column replaced by one that says UUID.
