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
