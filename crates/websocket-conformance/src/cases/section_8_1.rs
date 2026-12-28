// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Text messages' UTF-8 ([RFC 6455 §8.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-8.1), [§5.6](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.6)): Autobahn's section 6, with the sequences of Markus Kuhn's UTF-8 decoder capability and stress test that its cases 6.5 to 6.23 send.

use crate::autobahn::{
    INVALID_PAYLOAD, NORMAL, Part, Script, case, fail_fast, fragments, ok, text,
};
use crate::model::Bytes;
use crate::model::frame::opcode;
use crate::{Frame, WebSocket};
use base_conformance::{Case, Level, Role};
use std::time::Duration;

const VALID: &str = "the payload of a text message is UTF-8, which an endpoint delivers as it was sent, however it is fragmented";
const INVALID: &str = "when an endpoint is to interpret a byte stream as UTF-8 but finds that it is not a valid UTF-8 stream, it MUST Fail the WebSocket Connection, with the status code 1007";
const FAIL_FAST: &str = "an endpoint that finds a text message's payload is not valid UTF-8 MUST Fail the WebSocket Connection, which it can do as soon as the invalid byte arrives";

const SECOND: Duration = Duration::from_secs(1);

/// `κόσμε`, Autobahn's valid sample.
const KOSME: &[u8] = b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5";
/// Autobahn's 6.2 sample.
const SAMPLE: &str = "Hello-\u{b5}@\u{df}\u{f6}\u{e4}\u{fc}\u{e0}\u{e1}-UTF-8!!";
/// Autobahn's invalid sample for 6.3: `κόσμε`, a UTF-16 surrogate, and `edited`.
const SURROGATE: &[u8] =
    b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5\xed\xa0\x80\x65\x64\x69\x74\x65\x64";
/// Autobahn's invalid sample for 6.4: `κόσμε`, a code point beyond U+10FFFF that is invalid from its second byte, at byte 12, and `edited`.
const BEYOND: &[u8] =
    b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5\xf4\x90\x80\x80\x65\x64\x69\x74\x65\x64";

fn valid(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    frames: Vec<Frame>,
    payload: impl Into<Bytes>,
) -> Case<WebSocket> {
    case(role, identifier, autobahn, "5.6", Level::Must, VALID).steps(
        Script::new(role)
            .send(frames)
            .closed_by_peer(SECOND, [text(payload)], &[NORMAL]),
    )
}

/// Autobahn's 6.1.1: an empty text message.
pub fn empty_text(role: Role) -> Case<WebSocket> {
    valid(role, "empty_text", "6.1.1", vec![Frame::text("")], "")
}

/// Autobahn's 6.1.2: an empty text message in three empty fragments.
pub fn empty_text_in_empty_fragments(role: Role) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("").fin(false),
        Frame::continuation("").fin(false),
        Frame::continuation(""),
    ];
    valid(role, "empty_text_in_empty_fragments", "6.1.2", frames, "")
}

/// Autobahn's 6.1.3: a text message whose only payload is in its middle fragment.
pub fn text_between_empty_fragments(role: Role) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("").fin(false),
        Frame::continuation("middle frame payload").fin(false),
        Frame::continuation(""),
    ];
    valid(
        role,
        "text_between_empty_fragments",
        "6.1.3",
        frames,
        "middle frame payload",
    )
}

/// Autobahn's 6.2.1: a valid UTF-8 text message in one frame.
pub fn utf8_text(role: Role) -> Case<WebSocket> {
    valid(
        role,
        "utf8_text",
        "6.2.1",
        vec![Frame::text(SAMPLE)],
        SAMPLE,
    )
}

/// Autobahn's 6.2.2: a valid UTF-8 text message in two fragments, split between code points.
pub fn utf8_text_in_two_fragments(role: Role) -> Case<WebSocket> {
    let split = "Hello-\u{b5}@\u{df}\u{f6}\u{e4}".len();
    let frames = vec![
        Frame::text(&SAMPLE[..split]).fin(false),
        Frame::continuation(&SAMPLE[split..]),
    ];
    valid(role, "utf8_text_in_two_fragments", "6.2.2", frames, SAMPLE)
}

/// Autobahn's 6.2.3 and 6.2.4: a valid UTF-8 text message in fragments of one byte, splitting its code points.
pub fn utf8_text_in_1_byte_fragments(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    payload: &'static [u8],
) -> Case<WebSocket> {
    valid(
        role,
        identifier,
        autobahn,
        fragments(opcode::TEXT, payload, 1),
        payload,
    )
}

/// Autobahn's 6.3.1 and 6.3.2: a text message with a UTF-16 surrogate, in one frame, or in fragments of `size` bytes.
pub fn surrogate_in_text(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    size: Option<usize>,
) -> Case<WebSocket> {
    let frames = fragments(opcode::TEXT, SURROGATE, size.unwrap_or(SURROGATE.len()));
    case(role, identifier, autobahn, "8.1", Level::Must, INVALID).steps(
        Script::new(role)
            .send(frames)
            .failed(SECOND, &[ok([])], &[INVALID_PAYLOAD], false),
    )
}

/// Autobahn's 6.4.1 and 6.4.2: a text message in three fragments a second apart, the second making the payload invalid, split after byte `at` and the next byte, or after the sample's valid and invalid code points.
pub fn invalid_in_fragments(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    at: usize,
) -> Case<WebSocket> {
    let second = if at == KOSME.len() { at + 4 } else { at + 1 };
    let parts = [
        Part::Frame(Frame::text(&BEYOND[..at]).fin(false)),
        Part::Frame(Frame::continuation(&BEYOND[at..second]).fin(false)),
        Part::Frame(Frame::continuation(&BEYOND[second..])),
    ];
    fail_fast(
        case(role, identifier, autobahn, "8.1", Level::Must, FAIL_FAST),
        parts,
    )
}

/// Autobahn's 6.4.3 and 6.4.4: a text message in one frame whose bytes are sent in three pieces a second apart, the second making the payload invalid, split as [`invalid_in_fragments`] splits it.
pub fn invalid_in_pieces(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    at: usize,
) -> Case<WebSocket> {
    let second = if at == KOSME.len() { at + 4 } else { at + 1 };
    let payload = Bytes::from(BEYOND);
    let parts = [
        Part::Piece {
            payload: payload.clone(),
            range: 0..at,
        },
        Part::Piece {
            payload: payload.clone(),
            range: at..second,
        },
        Part::Piece {
            payload,
            range: second..BEYOND.len(),
        },
    ];
    fail_fast(
        case(role, identifier, autobahn, "8.1", Level::Must, FAIL_FAST),
        parts,
    )
}

/// Autobahn's 6.5.x to 6.23.x: the `index`th sequence, from 1, of the `family`th family of [`sequences`], from Autobahn's 6.5, in a text message, echoed when it is valid UTF-8 and failing the connection when it is not.
pub fn sequence(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    family: usize,
    index: usize,
) -> Case<WebSocket> {
    let (_, members) = &sequences()[family - 5];
    let (is_valid, payload) = members[index - 1].clone();
    let script = Script::new(role).send([Frame::text(payload.clone())]);
    // Autobahn waits half a second for these.
    let time = Duration::from_millis(500);
    if is_valid {
        case(role, identifier, autobahn, "5.6", Level::Must, VALID).steps(script.closed_by_peer(
            time,
            [text(payload)],
            &[NORMAL],
        ))
    } else {
        case(role, identifier, autobahn, "8.1", Level::Must, INVALID).steps(script.failed(
            time,
            &[ok([])],
            &[INVALID_PAYLOAD],
            false,
        ))
    }
}

/// A family of UTF-8 sequences: its title, and its members, each whether it is valid and its bytes.
pub type Family = (&'static str, Vec<(bool, Vec<u8>)>);

/// Autobahn's UTF-8 sequences, family by family from its case 6.5, each with its title and its members: whether each is valid, and its bytes. Ported from `createUtf8TestSequences` of Autobahn's `case6_x_x.py`.
pub fn sequences() -> Vec<Family> {
    fn family(title: &'static str, members: &[(bool, &[u8])]) -> Family {
        (
            title,
            members
                .iter()
                .map(|(valid, bytes)| (*valid, bytes.to_vec()))
                .collect(),
        )
    }
    let mut families = Vec::new();
    families.push(family(
        "Some valid UTF-8 sequences",
        &[
            (true, b"hello\x24world"),
            (true, b"hello\xc2\xa2world"),
            (true, b"hello\xe2\x82\xacworld"),
            (true, b"hello\xf0\xa4\xad\xa2world"),
            (true, KOSME),
        ],
    ));
    let prefixes = (1..=KOSME.len())
        .map(|length| {
            (
                std::str::from_utf8(&KOSME[..length]).is_ok(),
                KOSME[..length].to_vec(),
            )
        })
        .collect();
    families.push((
        "All prefixes of a valid UTF-8 string that contains multi-byte code points",
        prefixes,
    ));
    families.push(family(
        "First possible sequence of a certain length",
        &[
            (true, b"\x00"),
            (true, b"\xc2\x80"),
            (true, b"\xe0\xa0\x80"),
            (true, b"\xf0\x90\x80\x80"),
        ],
    ));
    families.push(family(
        "First possible sequence length 5/6 (invalid codepoints)",
        &[
            (false, b"\xf8\x88\x80\x80\x80"),
            (false, b"\xfc\x84\x80\x80\x80\x80"),
        ],
    ));
    families.push(family(
        "Last possible sequence of a certain length",
        &[
            (true, b"\x7f"),
            (true, b"\xdf\xbf"),
            (true, b"\xef\xbf\xbf"),
            (true, b"\xf4\x8f\xbf\xbf"),
        ],
    ));
    families.push(family(
        "Last possible sequence length 4/5/6 (invalid codepoints)",
        &[
            (false, b"\xf7\xbf\xbf\xbf"),
            (false, b"\xfb\xbf\xbf\xbf\xbf"),
            (false, b"\xfd\xbf\xbf\xbf\xbf\xbf"),
        ],
    ));
    families.push(family(
        "Other boundary conditions",
        &[
            (true, b"\xed\x9f\xbf"),
            (true, b"\xee\x80\x80"),
            (true, b"\xef\xbf\xbd"),
            (true, b"\xf4\x8f\xbf\xbf"),
            (false, b"\xf4\x90\x80\x80"),
        ],
    ));
    let mut continuations = family(
        "Unexpected continuation bytes",
        &[
            (false, b"\x80"),
            (false, b"\xbf"),
            (false, b"\x80\xbf"),
            (false, b"\x80\xbf\x80"),
            (false, b"\x80\xbf\x80\xbf"),
            (false, b"\x80\xbf\x80\xbf\x80"),
            (false, b"\x80\xbf\x80\xbf\x80\xbf"),
        ],
    );
    // Autobahn's range stops before 0xBF.
    continuations.1.push((false, (0x80..0xBF).collect()));
    families.push(continuations);
    let lonely = [
        (0xC0, 0xDF),
        (0xE0, 0xEF),
        (0xF0, 0xF7),
        (0xF8, 0xFB),
        (0xFC, 0xFD),
    ]
    .into_iter()
    .map(|(first, last): (u8, u8)| (false, (first..last).flat_map(|byte| [byte, 0x20]).collect()))
    .collect();
    families.push(("Lonely start characters", lonely));
    let incomplete: [&[u8]; 10] = [
        b"\xc0",
        b"\xe0\x80",
        b"\xf0\x80\x80",
        b"\xf8\x80\x80\x80",
        b"\xfc\x80\x80\x80\x80",
        b"\xdf",
        b"\xef\xbf",
        b"\xf7\xbf\xbf",
        b"\xfb\xbf\xbf\xbf",
        b"\xfd\xbf\xbf\xbf\xbf",
    ];
    families.push((
        "Sequences with last continuation byte missing",
        incomplete
            .iter()
            .map(|bytes| (false, bytes.to_vec()))
            .collect(),
    ));
    families.push((
        "Concatenation of incomplete sequences",
        vec![(false, incomplete.concat())],
    ));
    families.push(family(
        "Impossible bytes",
        &[
            (false, b"\xfe"),
            (false, b"\xff"),
            (false, b"\xfe\xfe\xff\xff"),
        ],
    ));
    families.push(family(
        "Examples of an overlong ASCII character",
        &[
            (false, b"\xc0\xaf"),
            (false, b"\xe0\x80\xaf"),
            (false, b"\xf0\x80\x80\xaf"),
            (false, b"\xf8\x80\x80\x80\xaf"),
            (false, b"\xfc\x80\x80\x80\x80\xaf"),
        ],
    ));
    families.push(family(
        "Maximum overlong sequences",
        &[
            (false, b"\xc1\xbf"),
            (false, b"\xe0\x9f\xbf"),
            (false, b"\xf0\x8f\xbf\xbf"),
            (false, b"\xf8\x87\xbf\xbf\xbf"),
            (false, b"\xfc\x83\xbf\xbf\xbf\xbf"),
        ],
    ));
    families.push(family(
        "Overlong representation of the NUL character",
        &[
            (false, b"\xc0\x80"),
            (false, b"\xe0\x80\x80"),
            (false, b"\xf0\x80\x80\x80"),
            (false, b"\xf8\x80\x80\x80\x80"),
            (false, b"\xfc\x80\x80\x80\x80\x80"),
        ],
    ));
    families.push(family(
        "Single UTF-16 surrogates",
        &[
            (false, b"\xed\xa0\x80"),
            (false, b"\xed\xad\xbf"),
            (false, b"\xed\xae\x80"),
            (false, b"\xed\xaf\xbf"),
            (false, b"\xed\xb0\x80"),
            (false, b"\xed\xbe\x80"),
            (false, b"\xed\xbf\xbf"),
        ],
    ));
    families.push(family(
        "Paired UTF-16 surrogates",
        &[
            (false, b"\xed\xa0\x80\xed\xb0\x80"),
            (false, b"\xed\xa0\x80\xed\xbf\xbf"),
            (false, b"\xed\xad\xbf\xed\xb0\x80"),
            (false, b"\xed\xad\xbf\xed\xbf\xbf"),
            (false, b"\xed\xae\x80\xed\xb0\x80"),
            (false, b"\xed\xae\x80\xed\xbf\xbf"),
            (false, b"\xed\xaf\xbf\xed\xb0\x80"),
            (false, b"\xed\xaf\xbf\xed\xbf\xbf"),
        ],
    ));
    let mut noncharacters = family(
        "Non-character code points (valid UTF-8)",
        &[(true, b"\xef\xbf\xbe"), (true, b"\xef\xbf\xbf")],
    );
    for first in [0xF0, 0xF1, 0xF2, 0xF3, 0xF4] {
        for second in [0x8F, 0x9F, 0xAF, 0xBF] {
            // Beyond U+10FFFF.
            if first == 0xF4 && second != 0x8F {
                continue;
            }
            for last in [0xBE, 0xBF] {
                let bytes = vec![first, second, 0xBF, last];
                // Overlong.
                if bytes[..3] != [0xF0, 0x8F, 0xBF] {
                    noncharacters.1.push((true, bytes));
                }
            }
        }
    }
    families.push(noncharacters);
    families.push(family(
        "Unicode specials (i.e. replacement char)",
        &[
            (true, b"\xef\xbf\xb9"),
            (true, b"\xef\xbf\xba"),
            (true, b"\xef\xbf\xbb"),
            (true, b"\xef\xbf\xbc"),
            (true, b"\xef\xbf\xbd"),
            (true, b"\xef\xbf\xbe"),
            (true, b"\xef\xbf\xbf"),
        ],
    ));
    families
}

#[cfg(test)]
mod tests {
    use super::sequences;

    #[test]
    fn sequences_are_autobahns() {
        let sizes: Vec<usize> = sequences()
            .iter()
            .map(|(_, members)| members.len())
            .collect();
        // The members of Autobahn's 6.5 to 6.23, as its reports list them.
        assert_eq!(
            sizes,
            [5, 11, 4, 2, 4, 3, 5, 8, 5, 10, 1, 3, 5, 5, 5, 7, 8, 34, 7]
        );
        for (title, members) in sequences() {
            for (valid, bytes) in members {
                assert_eq!(
                    std::str::from_utf8(&bytes).is_ok(),
                    valid,
                    "{title}: {bytes:x?}"
                );
            }
        }
    }
}
