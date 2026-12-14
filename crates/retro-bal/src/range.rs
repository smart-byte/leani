//! Reading a file by byte range, so a corpus can be local or remote.

use std::{fs::File, os::unix::fs::FileExt};

/// The bytes of one immutable file, read by offset from any thread.
pub trait RangeRead: Send + Sync + std::fmt::Debug {
    /// The file's size in bytes.
    ///
    /// # Errors
    ///
    /// Returns an error when the size cannot be learned.
    fn size(&self) -> std::io::Result<u64>;

    /// Fill `buffer` with the bytes at `offset`.
    ///
    /// # Errors
    ///
    /// Returns an error when the bytes cannot be read, including when the
    /// file ends before `buffer` is full.
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()>;

    /// Drop any copy kept of the `length` bytes at `offset`, which a reader
    /// found do not hash as their file says, so the next read fetches them
    /// again.
    fn forget(&self, _offset: u64, _length: usize) {}

    /// Whether a later read of the `length` bytes at `offset` takes no
    /// request of its own: the reader keeps the bytes, or asked for them
    /// here without waiting for them. `false` from a reader that asks for
    /// nothing ahead, whose read of the range asks as any other.
    fn read_ahead(&self, _offset: u64, _length: usize) -> bool {
        false
    }

    /// Read the `length` bytes at `offset` while no caller waits: `done`
    /// gets them, or why they could not be read, on a thread that must not
    /// wait. `false`, with `done` dropped, from a reader that reads only
    /// while its caller waits, or has no room for the request now. A
    /// reader that answered `true` may still drop `done` uncalled, as one
    /// that shuts down does.
    fn read_later(
        &self,
        _offset: u64,
        _length: usize,
        _done: Box<dyn FnOnce(std::io::Result<Vec<u8>>) + Send>,
    ) -> bool {
        false
    }
}

impl RangeRead for File {
    fn size(&self) -> std::io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        FileExt::read_exact_at(self, buffer, offset)
    }
}
