//! Encoding and assembling the file: one actor per column chunk (a column
//! within a row group) with its queue of hand-offs, the encoder threads
//! that drain them, the splice of finished row groups into the file in
//! order, the same steps on the calling thread when there are no threads,
//! the waits that bound what is queued, and `Parket._write_tuning`.
