// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::fmt;

/// The WebSocket version this crate speaks, `13`, as [RFC 6455 §4.1]
/// requires a client to send in `Sec-WebSocket-Version` and a server to
/// check.
///
/// [RFC 6455 §4.1]: https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1
pub const VERSION: &str = "13";

// The GUID RFC 6455 §1.3 appends to a key before hashing it.
const GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// A handshake's `Sec-WebSocket-Key`: base64 of 16 bytes, 24 characters,
/// held inline.
///
/// A client makes one from 16 random bytes for each handshake with
/// [`new`](Self::new); a server checks the one it received with
/// [`parse`](Self::parse), and answers with its [`accept`](Self::accept)
/// value.
///
/// ```rust
/// use base_http_websocket::wire::Key;
///
/// // The example of RFC 6455 §1.3.
/// let key = Key::parse(b"dGhlIHNhbXBsZSBub25jZQ==").unwrap();
/// assert_eq!(key.accept().as_str(), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
/// assert_eq!(Key::new(*b"the sample nonce"), key);
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key([u8; 24]);

impl Key {
    /// The key for `random`, 16 bytes which must come from a random source,
    /// new for each handshake.
    pub fn new(random: [u8; 16]) -> Self {
        let mut key = [0; 24];
        encode(&random, &mut key);
        Self(key)
    }

    /// The key a field's value carries, when it is base64 of 16 bytes, as
    /// [RFC 6455 §4.2.1] requires: 22 characters of the base64 alphabet and
    /// `==`. Bits left over in the last character are not required to be
    /// zero, since the value still decodes to 16 bytes.
    ///
    /// [RFC 6455 §4.2.1]: https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.1
    pub fn parse(value: &[u8]) -> Option<Self> {
        let key: [u8; 24] = value.try_into().ok()?;
        (key[..22].iter().all(|&byte| decodes(byte)) && key[22..] == *b"==").then_some(Self(key))
    }

    /// The key as sent.
    pub fn as_str(&self) -> &str {
        // The alphabet and padding are ASCII.
        std::str::from_utf8(&self.0).expect("base64 is ASCII")
    }

    /// The `Sec-WebSocket-Accept` value that answers this key: base64 of the
    /// SHA-1 of the key and RFC 6455's GUID.
    pub fn accept(&self) -> Accept {
        let mut hash = sha1_smol::Sha1::new();
        hash.update(&self.0);
        hash.update(GUID);
        let mut accept = [0; 28];
        encode(&hash.digest().bytes(), &mut accept);
        Accept(accept)
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("Key").field(&self.as_str()).finish()
    }
}

/// A handshake's `Sec-WebSocket-Accept`: base64 of a SHA-1 hash, 28
/// characters, held inline, which [`Key::accept`] computes.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Accept([u8; 28]);

impl Accept {
    /// The value as sent.
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).expect("base64 is ASCII")
    }

    /// Whether a received field's value is exactly this one.
    pub fn matches(&self, value: &[u8]) -> bool {
        value == self.0
    }
}

impl fmt::Debug for Accept {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Accept")
            .field(&self.as_str())
            .finish()
    }
}

// Whether `byte` is in the base64 alphabet.
fn decodes(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/'
}

// Encode `input` as padded base64 into `output`, which is exactly its
// encoded length.
fn encode(input: &[u8], output: &mut [u8]) {
    debug_assert_eq!(output.len(), input.len().div_ceil(3) * 4);
    for (chunk, out) in input.chunks(3).zip(output.chunks_mut(4)) {
        let bits = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for (index, byte) in out.iter_mut().enumerate() {
            *byte = if index <= chunk.len() {
                ALPHABET[(bits >> (18 - 6 * index)) as usize & 63]
            } else {
                b'='
            };
        }
    }
}

/// The tokens of a comma-separated list field, such as
/// `Sec-WebSocket-Protocol` ([RFC 6455 §4.3]), from each of its values in
/// turn: whitespace around elements and empty elements are skipped, as
/// [RFC 9110 §5.6.1] allows a recipient to, and an element that is not a
/// token is an error, after which the list yields nothing more.
///
/// ```rust
/// use base_http_websocket::wire::tokens;
///
/// let values = [&b"chat, , superchat"[..], b"v2.chat"];
/// let offered: Result<Vec<_>, _> = tokens(values).collect();
/// assert_eq!(offered.unwrap(), ["chat", "superchat", "v2.chat"]);
/// assert!(tokens([&b"chat, not a token"[..]]).any(|token| token.is_err()));
/// ```
///
/// [RFC 6455 §4.3]: https://www.rfc-editor.org/rfc/rfc6455.html#section-4.3
/// [RFC 9110 §5.6.1]: https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.1
pub fn tokens<'a, I: IntoIterator<Item = &'a [u8]>>(values: I) -> Tokens<'a, I::IntoIter> {
    Tokens {
        values: values.into_iter(),
        elements: None,
        failed: false,
    }
}

/// An iterator over a list field's tokens, which [`tokens`] makes.
#[derive(Debug)]
pub struct Tokens<'a, I> {
    values: I,
    elements: Option<Elements<'a>>,
    failed: bool,
}

// A field value's elements, split at commas.
type Elements<'a> = std::slice::Split<'a, u8, fn(&u8) -> bool>;

/// A list field's element that is not a token, which fails the handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidToken;

impl fmt::Display for InvalidToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a list field's element is not a token")
    }
}

impl std::error::Error for InvalidToken {}

impl<'a, I: Iterator<Item = &'a [u8]>> Iterator for Tokens<'a, I> {
    type Item = Result<&'a str, InvalidToken>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            let Some(element) = self.elements.as_mut().and_then(Iterator::next) else {
                let comma: fn(&u8) -> bool = |&byte| byte == b',';
                self.elements = Some(self.values.next()?.split(comma));
                continue;
            };
            let element = element.trim_ascii();
            if element.is_empty() {
                continue;
            }
            if !element.iter().all(|&byte| is_token(byte)) {
                self.failed = true;
                return Some(Err(InvalidToken));
            }
            return Some(Ok(std::str::from_utf8(element).expect("tokens are ASCII")));
        }
    }
}

// Whether `byte` is a `tchar` of RFC 9110 §5.6.2.
pub(crate) fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_encodes_every_remainder() {
        let mut two = [0; 4];
        encode(b"f", &mut two);
        assert_eq!(&two, b"Zg==");
        encode(b"fo", &mut two);
        assert_eq!(&two, b"Zm8=");
        encode(b"foo", &mut two);
        assert_eq!(&two, b"Zm9v");
    }
}
