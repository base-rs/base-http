// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::data::Data;
use std::borrow::Cow;
use std::fmt;

/// A payload, kept as a description, so that the large messages of Autobahn's section 9 cost nothing until they are sent or compared.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, PartialEq, Eq)]
pub enum Bytes {
    /// These bytes.
    Literal(Cow<'static, [u8]>),
    /// `pattern` repeated, cut to `length` bytes, as Autobahn's `payload_len` repeats a payload.
    Repeat {
        pattern: &'static [u8],
        length: usize,
    },
    /// `length` bytes of `data` from `start`, wrapping around from its end to its start, as Autobahn's sections 12 and 13 take their messages.
    Data {
        data: Data,
        start: usize,
        length: usize,
    },
}

impl Bytes {
    /// No bytes.
    pub const EMPTY: Self = Self::Literal(Cow::Borrowed(&[]));

    /// `pattern` repeated, cut to `length` bytes.
    ///
    /// # Panics
    ///
    /// When `pattern` is empty, which is a mistake in the case.
    pub fn repeat(pattern: &'static [u8], length: usize) -> Self {
        assert!(!pattern.is_empty(), "a repeated payload needs a pattern");
        Self::Repeat { pattern, length }
    }

    /// Appends the bytes to `output`.
    pub fn write(&self, output: &mut Vec<u8>) {
        match self {
            Self::Literal(bytes) => output.extend_from_slice(bytes),
            Self::Repeat { pattern, length } => {
                output.reserve(*length);
                let whole = length / pattern.len();
                for _ in 0..whole {
                    output.extend_from_slice(pattern);
                }
                output.extend_from_slice(&pattern[..length % pattern.len()]);
            }
            &Self::Data {
                data,
                start,
                length,
            } => {
                let (first, second) = Self::parts(data, start, length);
                output.reserve(first.len() + second.len());
                output.extend_from_slice(first);
                output.extend_from_slice(second);
            }
        }
    }

    /// The bytes of a `Data` payload: those from its start, and those after wrapping around.
    fn parts(data: Data, start: usize, length: usize) -> (&'static [u8], &'static [u8]) {
        let bytes = data.bytes();
        let end = (start + length).min(bytes.len());
        (&bytes[start..end], &bytes[..start + length - end])
    }

    /// How many bytes there are.
    pub fn len(&self) -> usize {
        match self {
            Self::Literal(bytes) => bytes.len(),
            Self::Repeat { length, .. } | Self::Data { length, .. } => *length,
        }
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The bytes.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut output = Vec::new();
        self.write(&mut output);
        output
    }

    /// Whether `bytes` are these bytes.
    pub fn matches(&self, bytes: &[u8]) -> bool {
        bytes.len() == self.len() && self.begins_with(bytes)
    }

    /// Whether `bytes` could begin these bytes, so that a message arriving in pieces can be judged as it arrives.
    pub fn begins_with(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Literal(literal) => literal.starts_with(bytes),
            Self::Repeat { pattern, length } => {
                bytes.len() <= *length
                    && bytes
                        .iter()
                        .enumerate()
                        .all(|(index, &byte)| byte == pattern[index % pattern.len()])
            }
            &Self::Data {
                data,
                start,
                length,
            } => {
                let (first, second) = Self::parts(data, start, length);
                let split = bytes.len().min(first.len());
                bytes.len() <= self.len()
                    && first.starts_with(&bytes[..split])
                    && second.starts_with(&bytes[split..])
            }
        }
    }

    /// The bytes from `start` to `end`, as a fragment of a message.
    pub fn slice(&self, start: usize, end: usize) -> Self {
        match self {
            Self::Literal(Cow::Borrowed(bytes)) => Self::Literal(Cow::Borrowed(&bytes[start..end])),
            Self::Literal(Cow::Owned(bytes)) => Self::from(bytes[start..end].to_vec()),
            Self::Repeat { pattern, length } => {
                assert!(
                    start <= end && end <= *length,
                    "the slice {start}..{end} is beyond {length} bytes"
                );
                Self::from(
                    (start..end)
                        .map(|index| pattern[index % pattern.len()])
                        .collect::<Vec<u8>>(),
                )
            }
            Self::Data {
                data,
                start: from,
                length,
            } => {
                assert!(
                    start <= end && end <= *length,
                    "the slice {start}..{end} is beyond {length} bytes"
                );
                Self::Data {
                    data: *data,
                    start: (from + start) % data.bytes().len(),
                    length: end - start,
                }
            }
        }
    }
}

impl From<&'static [u8]> for Bytes {
    fn from(bytes: &'static [u8]) -> Self {
        Self::Literal(Cow::Borrowed(bytes))
    }
}

impl<const N: usize> From<&'static [u8; N]> for Bytes {
    fn from(bytes: &'static [u8; N]) -> Self {
        Self::Literal(Cow::Borrowed(bytes))
    }
}

impl From<&'static str> for Bytes {
    fn from(text: &'static str) -> Self {
        Self::Literal(Cow::Borrowed(text.as_bytes()))
    }
}

impl From<Vec<u8>> for Bytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Literal(Cow::Owned(bytes))
    }
}

impl From<String> for Bytes {
    fn from(text: String) -> Self {
        Self::Literal(Cow::Owned(text.into_bytes()))
    }
}

impl fmt::Debug for Bytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(bytes) => write!(formatter, "{}", Shown(bytes)),
            Self::Repeat { pattern, length } => {
                write!(formatter, "{} repeated to {length} bytes", Shown(pattern))
            }
            Self::Data {
                data,
                start,
                length,
            } => write!(
                formatter,
                "{length} bytes of {} from byte {start}",
                data.name()
            ),
        }
    }
}

impl fmt::Display for Bytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, formatter)
    }
}

/// How many bytes of a payload a transcript or reason shows.
const SHOWN: usize = 64;

/// Displays bytes as an escaped string, at most 64 of them, with the size of the rest.
pub struct Shown<'a>(pub &'a [u8]);

impl fmt::Display for Shown<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shown = &self.0[..self.0.len().min(SHOWN)];
        formatter.write_str("\"")?;
        for chunk in shown.utf8_chunks() {
            for character in chunk.valid().chars() {
                write!(formatter, "{}", character.escape_debug())?;
            }
            for byte in chunk.invalid() {
                write!(formatter, "\\x{byte:02x}")?;
            }
        }
        formatter.write_str("\"")?;
        if self.0.len() > SHOWN {
            write!(formatter, "… ({} bytes)", self.0.len())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Bytes, Shown};

    #[test]
    fn describes_and_compares() {
        let literal = Bytes::from("hello");
        assert_eq!(literal.len(), 5);
        assert!(!literal.is_empty());
        assert!(Bytes::EMPTY.is_empty());
        assert!(literal.matches(b"hello"));
        assert!(!literal.matches(b"hell"));
        assert!(literal.begins_with(b"hel"));
        assert!(!literal.begins_with(b"help"));
        let repeated = Bytes::repeat(b"ab", 5);
        assert_eq!(repeated.to_vec(), b"ababa");
        assert!(repeated.matches(b"ababa"));
        assert!(!repeated.matches(b"abab"));
        assert!(!repeated.matches(b"abbba"));
        assert!(repeated.begins_with(b"aba"));
        assert!(!repeated.begins_with(b"ababab"));
        assert_eq!(repeated.slice(1, 4).to_vec(), b"bab");
        assert_eq!(literal.slice(1, 3), Bytes::from("el"));
        assert_eq!(Bytes::from(vec![1, 2, 3]).slice(1, 2).to_vec(), [2]);
        assert_eq!(Bytes::from(vec![1, 2]).to_vec(), [1, 2]);
        assert_eq!(Bytes::from(String::from("a")).to_vec(), b"a");
        assert_eq!(Bytes::from(&b"ab"[..]).to_vec(), b"ab");
        assert_eq!(Bytes::from(b"ab").to_vec(), b"ab");
    }

    #[test]
    fn takes_data_wrapping_around() {
        use crate::model::data::Data;
        let bytes = Data::Json.bytes();
        let size = bytes.len();
        let wrapped = Bytes::Data {
            data: Data::Json,
            start: size - 3,
            length: 5,
        };
        let expected: Vec<u8> = bytes[size - 3..]
            .iter()
            .chain(&bytes[..2])
            .copied()
            .collect();
        assert_eq!(wrapped.len(), 5);
        assert_eq!(wrapped.to_vec(), expected);
        assert!(wrapped.matches(&expected));
        assert!(wrapped.begins_with(&expected[..2]));
        assert!(wrapped.begins_with(&expected[..4]));
        assert!(!wrapped.begins_with(&[expected[0], expected[1], expected[2], !expected[3]]));
        assert!(!wrapped.begins_with(&[!expected[0]]));
        let mut longer = expected.clone();
        longer.push(0);
        assert!(!wrapped.begins_with(&longer));
        assert_eq!(wrapped.slice(1, 4).to_vec(), expected[1..4]);
        assert_eq!(
            wrapped.slice(4, 5),
            Bytes::Data {
                data: Data::Json,
                start: 1,
                length: 1
            }
        );
        assert_eq!(
            format!("{wrapped:?}"),
            format!("5 bytes of data1.json from byte {}", size - 3)
        );
    }

    #[test]
    #[should_panic(expected = "the slice 2..6 is beyond 5 bytes")]
    fn refuses_a_slice_beyond_the_data() {
        let data = Bytes::Data {
            data: crate::model::data::Data::Json,
            start: 0,
            length: 5,
        };
        let _ = data.slice(2, 6);
    }

    #[test]
    #[should_panic(expected = "a repeated payload needs a pattern")]
    fn refuses_an_empty_pattern() {
        let _ = Bytes::repeat(b"", 1);
    }

    #[test]
    fn shows_at_most_64_bytes() {
        assert_eq!(
            format!("{:?}", Bytes::from("a\"\n\u{3ba}")),
            "\"a\\\"\\n\u{3ba}\""
        );
        assert_eq!(Bytes::from(vec![0xFF, b'a']).to_string(), "\"\\xffa\"");
        assert_eq!(
            format!("{:?}", Bytes::repeat(b"\xfe", 3)),
            "\"\\xfe\" repeated to 3 bytes"
        );
        let long = Shown(&[b'x'; 65]).to_string();
        assert!(long.ends_with("\"… (65 bytes)"), "{long}");
        assert_eq!(long.len(), 64 + 2 + "… (65 bytes)".len());
        crate::model::fails_at_every_write(&Shown(b"a\xff"));
        crate::model::fails_at_every_write(&Shown(&[b'x'; 65]));
    }
}
