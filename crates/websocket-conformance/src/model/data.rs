// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! The data Autobahn's sections 12 and 13 take their messages from, its `WS_COMPRESSION_TESTDATA`: three of its files, which `data/readme.md` describes, and, in place of the two the suite cannot redistribute, a photograph and a paper, data generated to the same size and character.

use super::Bytes;
use std::sync::OnceLock;

/// One of the sets of data of Autobahn's sections 12 and 13.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Data {
    /// `data1.json`, a JSON report of Autobahn's, of 194,056 bytes, sent as text: 12.1 and 13.
    Json,
    /// In place of `lena512.bmp`, a 512 by 512 greyscale bitmap of 263,222 bytes, generated, sent as binary: 12.2.
    Bitmap,
    /// `pg2229.txt`, Goethe's Faust from Project Gutenberg, in German, of 222,218 bytes, sent as binary, as Autobahn sends it: 12.3.
    Faust,
    /// `data1.html`, an HTML report of Autobahn's, of 263,647 bytes, sent as text: 12.4.
    Html,
    /// In place of `10.1.1.105.5439.pdf`, a PDF's objects of 1,042,328 bytes, mostly compressed streams, generated, sent as binary: 12.5.
    Pdf,
}

impl Data {
    /// The data's bytes.
    pub fn bytes(self) -> &'static [u8] {
        static BITMAP: OnceLock<Vec<u8>> = OnceLock::new();
        static PDF: OnceLock<Vec<u8>> = OnceLock::new();
        match self {
            Self::Json => include_bytes!("../../data/data1.json"),
            Self::Bitmap => BITMAP.get_or_init(bitmap),
            Self::Faust => include_bytes!("../../data/pg2229.txt"),
            Self::Html => include_bytes!("../../data/data1.html"),
            Self::Pdf => PDF.get_or_init(pdf),
        }
    }

    /// The data's name in a payload's description.
    pub fn name(self) -> &'static str {
        match self {
            Self::Json => "data1.json",
            Self::Bitmap => "the generated bitmap",
            Self::Faust => "pg2229.txt",
            Self::Html => "data1.html",
            Self::Pdf => "the generated PDF",
        }
    }

    /// Whether Autobahn sends the data as text, so that it cuts it into messages by characters rather than bytes.
    pub fn is_text(self) -> bool {
        matches!(self, Self::Json | Self::Html)
    }

    /// For text, the byte offset of each character, and of the end.
    fn characters(self) -> Option<&'static [usize]> {
        static JSON: OnceLock<Vec<usize>> = OnceLock::new();
        static HTML: OnceLock<Vec<usize>> = OnceLock::new();
        let offsets = match self {
            Self::Json => &JSON,
            Self::Html => &HTML,
            _ => return None,
        };
        let offsets = offsets.get_or_init(|| {
            let bytes = self.bytes();
            let text = std::str::from_utf8(bytes).expect("Autobahn's text is UTF-8");
            text.char_indices()
                .map(|(offset, _)| offset)
                .chain([bytes.len()])
                .collect()
        });
        Some(offsets)
    }

    /// The payloads of `count` messages of `length` units each, characters for text and bytes otherwise, taken in turn from the data and wrapping around from its end to its start, as Autobahn's `sendOne` takes them.
    ///
    /// # Panics
    ///
    /// When `length` is not less than the data's size, which no case asks for.
    pub fn messages(self, length: usize, count: usize) -> Vec<Bytes> {
        let bytes = self.bytes();
        let characters = self.characters();
        // The byte offset of each unit.
        let offset = |unit: usize| characters.map_or(unit, |offsets| offsets[unit]);
        let units = characters.map_or(bytes.len(), |offsets| offsets.len() - 1);
        assert!(length < units, "a message is shorter than its data");
        let mut pointer = 0;
        (0..count)
            .map(|_| {
                let (from, to) = (pointer, (pointer + length) % units);
                pointer = to;
                let start = offset(from);
                let size = if to > from {
                    offset(to) - start
                } else {
                    bytes.len() - start + offset(to)
                };
                Bytes::Data {
                    data: self,
                    start,
                    length: size,
                }
            })
            .collect()
    }
}

/// The generators' pseudo-random numbers: Marsaglia's xorshift, in integers, so that the data is the same everywhere.
fn xorshift(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

/// A triangle wave of `period`, rising from 0 to half of it and falling back.
fn triangle(value: i32, period: i32) -> i32 {
    let value = value % period;
    if value < period / 2 {
        value
    } else {
        period - value
    }
}

/// A greyscale bitmap of 512 by 512 pixels, in place of the photograph of Autobahn's 12.2: a header, a palette of 256 greys, and smooth shading with noise, which DEFLATE compresses at zlib's default level to about 85% of its size, as it does the photograph.
fn bitmap() -> Vec<u8> {
    let mut output = Vec::with_capacity(263_222);
    output.extend_from_slice(b"BM");
    for value in [263_222u32, 0, 1078, 40, 512, 512] {
        output.extend_from_slice(&value.to_le_bytes());
    }
    output.extend_from_slice(&1u16.to_le_bytes());
    output.extend_from_slice(&8u16.to_le_bytes());
    for value in [0u32, 262_144, 0, 0, 256, 0] {
        output.extend_from_slice(&value.to_le_bytes());
    }
    for grey in 0..=255 {
        output.extend_from_slice(&[grey, grey, grey, 0]);
    }
    let mut state = 0x2545_F491;
    for y in 0..512 {
        for x in 0..512 {
            let noise = (xorshift(&mut state) & 7) as i32 - 3;
            let value = triangle(3 * x + y, 700) * 255 / 350 / 2
                + triangle(2 * y + 5 * x / 3, 460) * 255 / 230 / 3
                + triangle(x * y / 64, 300) * 255 / 150 / 6
                + noise;
            output.push(value.clamp(0, 255) as u8);
        }
    }
    output
}

/// A PDF's objects of 1,042,328 bytes, in place of the paper of Autobahn's 12.5: pages, their text content, and streams of pseudo-random bytes standing for compressed images and fonts, which DEFLATE compresses at zlib's default level to about 75% of their size, as it does the paper.
fn pdf() -> Vec<u8> {
    const SIZE: usize = 1_042_328;
    let mut output = b"%PDF-1.2\n%\xe2\xe3\xcf\xd3\n".to_vec();
    let mut state = 0x9E37_79B9;
    let mut number = 1;
    while output.len() < SIZE {
        let random = xorshift(&mut state);
        output.extend_from_slice(format!("{number} 0 obj\n<< /Type /Page /Parent 1 0 R /MediaBox [0 0 612 792] /Contents {} 0 R /Resources << /Font << /F1 3 0 R /F2 4 0 R >> /ProcSet [/PDF /Text] >> >>\nendobj\n", number + 1).as_bytes());
        let mut text = String::new();
        for line in 0..random % 24 + 8 {
            let random = xorshift(&mut state);
            text.push_str(&format!(
                "BT /F{} {} Tf 72 {} Td (Section {number}.{line} of the conformance report) Tj ET\n",
                random % 2 + 1,
                9 + random % 4,
                700 - 14 * line as i32
            ));
        }
        output.extend_from_slice(
            format!(
                "{} 0 obj\n<< /Length {} >>\nstream\n{text}\nendstream\nendobj\n",
                number + 1,
                text.len()
            )
            .as_bytes(),
        );
        let length = 1500 + state % 5600;
        output.extend_from_slice(
            format!(
                "{} 0 obj\n<< /Length {length} /Filter /FlateDecode >>\nstream\n",
                number + 2
            )
            .as_bytes(),
        );
        for _ in 0..length {
            output.push((xorshift(&mut state) >> 24) as u8);
        }
        output.extend_from_slice(b"\nendstream\nendobj\n");
        number += 3;
    }
    output.truncate(SIZE - 6);
    output.extend_from_slice(b"%%EOF\n");
    output
}

#[cfg(test)]
mod tests {
    use super::Data;
    use crate::model::{Bytes, sha1};

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn has_autobahn_s_data_and_its_replacements() {
        for (data, size, digest) in [
            (
                Data::Json,
                194_056,
                "29a6391ee3ef8be4e76625707124af339ccc73bb",
            ),
            (
                Data::Bitmap,
                263_222,
                "208c9ec2a03c8aa87b3dc60be02c7fa376261f0c",
            ),
            (
                Data::Faust,
                222_218,
                "92183e58d19126b4caf19fafd78ef4511b3260c8",
            ),
            (
                Data::Html,
                263_647,
                "1fdd46e75af0e5e5f246b2b1cf0956b1bb2e4a75",
            ),
            (
                Data::Pdf,
                1_042_328,
                "f0b5db824646ccbdf04340b77afeb345346135e6",
            ),
        ] {
            assert_eq!(data.bytes().len(), size, "{data:?}");
            assert_eq!(hex(&sha1(data.bytes())), digest, "{data:?}");
        }
        let names: std::collections::HashSet<&str> =
            [Data::Json, Data::Bitmap, Data::Faust, Data::Html, Data::Pdf]
                .map(Data::name)
                .into();
        assert_eq!(names.len(), 5);
    }

    #[test]
    fn takes_messages_in_turn_wrapping_around() {
        let messages = Data::Faust.messages(100_000, 3);
        assert_eq!(
            messages,
            [
                Bytes::Data {
                    data: Data::Faust,
                    start: 0,
                    length: 100_000
                },
                Bytes::Data {
                    data: Data::Faust,
                    start: 100_000,
                    length: 100_000
                },
                Bytes::Data {
                    data: Data::Faust,
                    start: 200_000,
                    length: 100_000
                },
            ]
        );
        // Text is cut by characters: data1.html has some of more than one byte.
        let bytes = Data::Html.bytes();
        let characters = std::str::from_utf8(bytes).unwrap().chars().count();
        assert_eq!(characters, 263_620);
        let messages = Data::Html.messages(131_072, 3);
        let texts: Vec<String> = messages
            .iter()
            .map(|message| String::from_utf8(message.to_vec()).unwrap())
            .collect();
        assert!(texts.iter().all(|text| text.chars().count() == 131_072));
        // The second has every character of more than one byte; the third wraps around to the start.
        assert_eq!(
            messages.iter().map(Bytes::len).collect::<Vec<_>>(),
            [131_072, 131_099, 131_072]
        );
        let all: String = std::str::from_utf8(bytes).unwrap().to_owned();
        assert_eq!(
            texts[0].clone() + &texts[1],
            all.chars().take(262_144).collect::<String>()
        );
        assert!(
            texts[2].ends_with(
                &all.chars()
                    .take(131_072 * 3 - characters)
                    .collect::<String>()
            )
        );
    }

    #[test]
    #[should_panic(expected = "a message is shorter than its data")]
    fn refuses_a_message_as_long_as_its_data() {
        let _ = Data::Json.messages(194_056, 1);
    }
}
