// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Fields;

/// What a read added to a buffer, and whether the body ended there.
///
/// `size` is the number of bytes the read added, 0 only when the read was
/// given a limit of 0 or the body has ended. `end` is the body's end, with any
/// trailers, reported by the read that adds the last data, or by a read that
/// adds nothing once the body knows it has ended; after that, every read
/// returns [`Read::ended`], an end without trailers, so trailers are
/// reported once. It is three words, so reads return it in registers.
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
    pub fn last(size: usize, trailers: Option<Fields>) -> Self {
        Self {
            size,
            end: Some(End::from_trailers(trailers)),
        }
    }

    /// The read after a body's end: nothing added, and the end again, without
    /// trailers.
    #[inline]
    pub const fn ended() -> Self {
        Self {
            size: 0,
            end: Some(End::new()),
        }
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
///
/// It is one word: trailers are kept behind a box, allocated only when a body
/// has them, so that a read's result stays small on every read.
///
/// ```rust
/// use base_http::{Fields, body::End};
///
/// assert!(End::new().trailers().is_none());
/// let fields = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
/// let end = End::with_trailers(fields.clone());
/// assert_eq!(end.trailers(), Some(&fields));
/// assert_eq!(end.into_trailers(), Some(fields));
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct End {
    trailers: Option<Box<Fields>>,
}

impl End {
    /// An end without trailers.
    #[inline]
    pub const fn new() -> Self {
        Self { trailers: None }
    }

    /// An end with `trailers`.
    #[inline]
    pub fn with_trailers(trailers: Fields) -> Self {
        Self {
            trailers: Some(Box::new(trailers)),
        }
    }

    /// An end with `trailers`, when there are any.
    #[inline]
    pub fn from_trailers(trailers: Option<Fields>) -> Self {
        Self {
            trailers: trailers.map(Box::new),
        }
    }

    /// The trailer fields, when the body has any.
    #[inline]
    pub fn trailers(&self) -> Option<&Fields> {
        self.trailers.as_deref()
    }

    /// Take the trailer fields, leaving an end without them.
    #[inline]
    pub fn take_trailers(&mut self) -> Option<Fields> {
        self.trailers.take().map(|trailers| *trailers)
    }

    /// The trailer fields, when the body has any.
    #[inline]
    pub fn into_trailers(self) -> Option<Fields> {
        self.trailers.map(|trailers| *trailers)
    }
}

/// What a body's next [`try_read`](super::ReadableBody::try_read) adds,
/// promised exactly, as [`available`](super::ReadableBody::available)
/// reports it, so that a consumer can frame the data before reading it, as
/// HTTP/2 writes a DATA frame's header first and reads the payload after it.
///
/// When `size` is not 0 or `end` is set, the body's next read, a `try_read`
/// with any `limit`, with no call that takes the body mutably between,
/// returns `Ok(Some(read))` having appended exactly `min(size, limit)` bytes,
/// `read.size`. When `end` is set and `limit` is at least `size`, that read
/// ends the body without trailers, `Read::last(size, None)`; when `limit` is
/// less, it does not end it. When `end` is not set, nothing is promised about
/// the end: the read may still end the body, with or without trailers. `size`
/// 0 with `end` set promises that the next read ends the body, adding
/// nothing and without trailers, at any limit.
///
/// [`Available::UNKNOWN`], `size` 0 without `end`, the default, promises
/// nothing: the next read may add any data, wait, or fail.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Available {
    /// The bytes the next `try_read` appends, at most its limit.
    pub size: usize,
    /// Whether the read that appends all `size` bytes ends the body, without
    /// trailers.
    pub end: bool,
}

impl Available {
    /// Nothing promised.
    pub const UNKNOWN: Self = Self {
        size: 0,
        end: false,
    };

    /// `size` bytes, with more or an end with trailers to follow, or an
    /// unknown end.
    #[inline]
    pub const fn more(size: usize) -> Self {
        Self { size, end: false }
    }

    /// `size` bytes, the body's last, ending without trailers.
    #[inline]
    pub const fn last(size: usize) -> Self {
        Self { size, end: true }
    }

    /// Whether anything is promised.
    #[inline]
    pub const fn is_known(&self) -> bool {
        self.size != 0 || self.end
    }
}
