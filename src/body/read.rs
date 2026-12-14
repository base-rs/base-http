// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Fields;

/// What a read added to a buffer, and whether the body ended there.
///
/// `size` is the number of bytes the read added, 0 only when the read was
/// given a limit of 0 or the body has ended. `end` is the body's end, with any
/// trailers, reported by the read that adds the last data, or by a read that
/// adds nothing once the body knows it has ended; after that, every read
/// returns `Read { size: 0, end: Some(End { trailers: None }) }`, so trailers
/// are reported once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Read {
    /// The bytes the read added to the buffer.
    pub size: usize,
    /// The body's end, when the body ended with this read.
    pub end: Option<End>,
}

impl Read {
    /// A read that added `size` bytes, with more to follow.
    #[inline]
    pub const fn more(size: usize) -> Self {
        Self { size, end: None }
    }

    /// A read that added `size` bytes, the body's last, ending with
    /// `trailers`.
    #[inline]
    pub const fn last(size: usize, trailers: Option<Fields>) -> Self {
        Self {
            size,
            end: Some(End { trailers }),
        }
    }

    /// The read after a body's end: nothing added, and the end again, without
    /// trailers.
    #[inline]
    pub const fn ended() -> Self {
        Self::last(0, None)
    }

    /// Whether the body ended with this read.
    #[inline]
    pub fn is_end(&self) -> bool {
        self.end.is_some()
    }
}

/// A body's end, with any trailers. A read returns it with the body's last
/// data, and a write takes it with the data it sends, so that the last data
/// and the end travel together.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct End {
    /// The trailer fields, when the body has any.
    pub trailers: Option<Fields>,
}
