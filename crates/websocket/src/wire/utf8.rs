// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Incremental UTF-8 checking: text arrives in pieces that can end within a
// character, and each piece is checked once, as it arrives.

use std::str;

// The width of the character `lead` begins, or 0 when it cannot begin one.
pub(crate) fn width(lead: u8) -> usize {
    match lead {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf7 => 4,
        _ => 0,
    }
}

// Whether `bytes` begins a character that more bytes could complete.
pub(crate) fn is_prefix(bytes: &[u8]) -> bool {
    matches!(str::from_utf8(bytes), Err(error) if error.error_len().is_none())
}

// Check `bytes` as text that may end within a character: the complete text,
// and the number of bytes at the end that begin a character more bytes could
// complete. `None` when the bytes cannot be text, however they continue.
pub(crate) fn split(bytes: &[u8]) -> Option<(&str, usize)> {
    let cut = incomplete(bytes);
    let text = str::from_utf8(&bytes[..cut]).ok()?;
    let tail = &bytes[cut..];
    (tail.is_empty() || is_prefix(tail)).then_some((text, tail.len()))
}

// Where a character that `bytes` ends within begins, or the length of `bytes`
// when it ends on a boundary. Only the last three bytes are examined, so the
// text before the cut is checked in one pass.
fn incomplete(bytes: &[u8]) -> usize {
    let length = bytes.len();
    for back in 1..=length.min(3) {
        let index = length - back;
        let byte = bytes[index];
        if byte & 0xc0 != 0x80 {
            return if width(byte) > back { index } else { length };
        }
    }
    length
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_at_an_incomplete_character() {
        assert_eq!(split(b"ab"), Some(("ab", 0)));
        assert_eq!(split("a€".as_bytes()), Some(("a€", 0)));
        assert_eq!(split(&"a€".as_bytes()[..3]), Some(("a", 2)));
        assert_eq!(split(&"😀".as_bytes()[..3]), Some(("", 3)));
        // Only continuation bytes: no character can end the cut there.
        assert_eq!(split(&[0x80, 0x80, 0x80]), None);
        // A lead byte that no character begins with.
        assert_eq!(split(&[b'a', 0xff]), None);
        // A prefix that no continuation can make valid.
        assert_eq!(split(&[b'a', 0xe0, 0x80]), None);
        assert_eq!(split(&[]), Some(("", 0)));
    }
}
