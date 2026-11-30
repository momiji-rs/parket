//! Where the bytes of a file go. `Sink` is either a file (the stage that a
//! path is written to before it is renamed, or the duplicate of a File's
//! descriptor) or a spill that the calling thread drains into an IO.
