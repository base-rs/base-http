// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The connection's output: frames in order, in one `BufferList` for a
//! vectored write.
//!
//! Every frame's header is written before its payload, once the payload's
//! size is known, so nothing is filled in afterwards: a DATA frame's size is
//! chosen first, then its payload is read in place after the header or moved
//! after it from a list of the sender's own. A header is own data next to
//! the previous frame's bytes, and a shared payload a segment of its own, so
//! many frames go out in one write without a copy of their payloads.

use base_buffer::BufferList;

#[derive(Debug, Default)]
pub(crate) struct Output {
    list: BufferList,
}

impl Output {
    /// Append bytes, such as a whole control frame or a frame's header.
    #[inline]
    pub(crate) fn extend(&mut self, bytes: &[u8]) {
        self.list.extend(bytes);
    }

    /// The list to append a frame's payload to, after its header.
    #[inline]
    pub(crate) fn list(&mut self) -> &mut BufferList {
        &mut self.list
    }

    /// The bytes to write, all frames complete.
    #[inline]
    pub(crate) fn pending(&mut self) -> &mut BufferList {
        &mut self.list
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
}
