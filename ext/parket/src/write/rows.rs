//! `Writer#<<` and `Writer#append_rows`: rows as Arrays and as Hashes, cut
//! into chunks that are converted column by column, and rolled back to the
//! row before the one that a value error names.
