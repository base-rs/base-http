// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::Shown;
use super::frame::opcode;
use std::fmt;

/// What the reference model decoded from what the implementation sent. The decoder is lenient: whatever arrives is an observation, and the patterns judge it.
#[derive(Debug, PartialEq, Eq)]
pub enum Observation {
    /// An HTTP head: a server's response to the opening handshake, or a client's request.
    Head(Head),
    /// What follows a response that does not switch protocols, as it arrived.
    Body(Vec<u8>),
    /// A WebSocket frame.
    Frame(Observed),
    /// What was left when the transport closed: a head or frame cut short.
    Truncated(Vec<u8>),
}

/// An HTTP head as it arrived: its start line and fields, as text with any invalid UTF-8 replaced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub start: String,
    pub fields: Vec<(String, String)>,
}

impl Head {
    /// Parses a head's lines, without the blank line that ends it.
    pub fn parse(text: &[u8]) -> Self {
        let text = String::from_utf8_lossy(text);
        let mut lines = text.split("\r\n");
        let start = lines.next().unwrap_or_default().to_owned();
        let fields = lines
            .map(|line| match line.split_once(':') {
                Some((name, value)) => {
                    (name.to_owned(), value.trim_matches([' ', '\t']).to_owned())
                }
                None => (line.to_owned(), String::new()),
            })
            .collect();
        Self { start, fields }
    }

    /// A response's status code, when the start line is a response's.
    pub fn status(&self) -> Option<u16> {
        let (version, rest) = self.start.split_once(' ')?;
        let status = rest.split(' ').next().unwrap_or(rest);
        if !version.starts_with("HTTP/") || status.len() != 3 {
            return None;
        }
        status.parse().ok()
    }

    /// The values of the fields named `name`, in order, compared case-insensitively.
    pub fn values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.fields
            .iter()
            .filter(move |(field, _)| field.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The value of the field named `name`, when it appears exactly once.
    pub fn value<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        let mut values = self.values(name);
        let value = values.next()?;
        values.next().is_none().then_some(value)
    }

    /// Whether the comma-separated values of the fields named `name` include `token`, case-insensitively.
    pub fn has_token(&self, name: &str, token: &str) -> bool {
        self.values(name)
            .flat_map(|value| value.split(','))
            .any(|item| item.trim().eq_ignore_ascii_case(token))
    }
}

/// A WebSocket frame as it arrived, unmasked, with what is wrong with its encoding, if anything.
#[derive(PartialEq, Eq)]
pub struct Observed {
    pub fin: bool,
    pub rsv: u8,
    pub opcode: u8,
    pub mask: Option<[u8; 4]>,
    /// The payload, or, for a frame of a compressed message, nothing until its last frame, whose payload is the message decompressed.
    pub payload: Vec<u8>,
    /// For a frame of a compressed message ([RFC 7692 §6](https://www.rfc-editor.org/rfc/rfc7692.html#section-6)), how many bytes of compressed data it carried.
    pub compressed: Option<usize>,
    /// What is wrong with how the frame was encoded, which the role it came from or the negotiated extension forbids.
    pub problem: Option<&'static str>,
}

impl Observed {
    /// Whether the frame is a control frame ([§5.5](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5)).
    pub fn is_control(&self) -> bool {
        self.opcode & 0x8 != 0
    }

    /// What is wrong with the frame on its own, whatever came before it: its encoding, its reserved bits and opcode, and a control frame's size and fragmentation ([§5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.2), [§5.5](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5)).
    pub fn violation(&self) -> Option<String> {
        if let Some(problem) = self.problem {
            return Some(problem.to_owned());
        }
        // permessage-deflate's RSV1 begins a compressed message (RFC 7692 §6); the decoder notes it on any other frame as a problem.
        let deflated = if self.compressed.is_some() { 0b100 } else { 0 };
        if self.rsv & !deflated != 0 {
            return Some(format!(
                "reserved bits {:#05b} are set, with no extension negotiated that uses them",
                self.rsv & !deflated
            ));
        }
        if !matches!(
            self.opcode,
            opcode::CONTINUATION
                | opcode::TEXT
                | opcode::BINARY
                | opcode::CLOSE
                | opcode::PING
                | opcode::PONG
        ) {
            return Some(format!("the opcode {:#x} is reserved", self.opcode));
        }
        if self.is_control() && !self.fin {
            return Some("a control frame is fragmented".to_owned());
        }
        if self.is_control() && self.payload.len() > 125 {
            return Some(format!(
                "a control frame's payload is {} bytes, more than 125",
                self.payload.len()
            ));
        }
        None
    }
}

impl fmt::Debug for Observed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} {:#x}",
            opcode::name(self.opcode),
            self.opcode
        )?;
        if !self.fin {
            formatter.write_str(" not final")?;
        }
        if self.rsv != 0 {
            write!(formatter, " rsv {:#05b}", self.rsv)?;
        }
        if let Some(mask) = self.mask {
            write!(
                formatter,
                " masked {:02x}{:02x}{:02x}{:02x}",
                mask[0], mask[1], mask[2], mask[3]
            )?;
        }
        match self.payload.as_slice() {
            [high, low, reason @ ..] if self.opcode == opcode::CLOSE => write!(
                formatter,
                " {} {}",
                u16::from_be_bytes([*high, *low]),
                Shown(reason)
            )?,
            payload => write!(formatter, " {}", Shown(payload))?,
        }
        if let Some(compressed) = self.compressed {
            write!(formatter, ", from {compressed} bytes compressed")?;
        }
        if let Some(problem) = self.problem {
            write!(formatter, " ({problem})")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Head, Observed};

    fn frame(fin: bool, rsv: u8, opcode: u8, payload: usize) -> Observed {
        Observed {
            fin,
            rsv,
            opcode,
            mask: None,
            payload: vec![b'x'; payload],
            compressed: None,
            problem: None,
        }
    }

    #[test]
    fn parses_heads_leniently() {
        let head = Head::parse(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nconnection:\tkeep-alive, Upgrade \r\nbroken\r\nX: 1\r\nx: 2");
        assert_eq!(head.status(), Some(101));
        assert_eq!(head.value("upgrade"), Some("websocket"));
        assert_eq!(head.value("X"), None);
        assert_eq!(head.values("x").collect::<Vec<_>>(), ["1", "2"]);
        assert_eq!(head.value("missing"), None);
        assert!(head.has_token("Connection", "upgrade"));
        assert!(!head.has_token("Connection", "close"));
        assert_eq!(head.fields[2], ("broken".to_owned(), String::new()));
        for start in [
            "GET / HTTP/1.1",
            "HTTP/1.1",
            "HTTP/1.1 10 x",
            "HTTP/1.1 abc x",
            "HTTP/1.1 1011",
        ] {
            assert_eq!(Head::parse(start.as_bytes()).status(), None, "{start}");
        }
        assert_eq!(Head::parse(b"HTTP/1.1 400").status(), Some(400));
    }

    #[test]
    fn finds_what_a_frame_violates() {
        assert_eq!(frame(true, 0, 1, 1).violation(), None);
        assert!(
            frame(true, 4, 1, 1)
                .violation()
                .unwrap()
                .contains("reserved bits 0b100")
        );
        assert!(
            frame(true, 0, 3, 1)
                .violation()
                .unwrap()
                .contains("opcode 0x3 is reserved")
        );
        assert!(
            frame(true, 0, 0xB, 1)
                .violation()
                .unwrap()
                .contains("opcode 0xb is reserved")
        );
        assert!(
            frame(false, 0, 9, 1)
                .violation()
                .unwrap()
                .contains("fragmented")
        );
        assert!(
            frame(true, 0, 0xA, 126)
                .violation()
                .unwrap()
                .contains("126 bytes")
        );
        assert_eq!(frame(true, 0, 8, 125).violation(), None);
        // RSV1 of a compressed message, and other bits beside it.
        let mut compressed = frame(true, 4, 1, 0);
        compressed.compressed = Some(2);
        assert_eq!(compressed.violation(), None);
        compressed.rsv = 6;
        assert!(
            compressed
                .violation()
                .unwrap()
                .contains("reserved bits 0b010")
        );
        let mut problem = frame(true, 0, 1, 0);
        problem.problem = Some("masked");
        assert_eq!(problem.violation().as_deref(), Some("masked"));
    }

    #[test]
    fn shows_frames() {
        let mut observed = frame(false, 1, 1, 2);
        observed.mask = Some([1, 2, 0xab, 0xff]);
        observed.problem = Some("masked by a server");
        assert_eq!(
            format!("{observed:?}"),
            "text 0x1 not final rsv 0b001 masked 0102abff \"xx\" (masked by a server)"
        );
        let names: Vec<String> = [0, 2, 8, 9, 0xA, 0xF]
            .into_iter()
            .map(|code| format!("{:?}", frame(true, 0, code, 0)))
            .collect();
        assert_eq!(
            names,
            [
                "continuation 0x0 \"\"",
                "binary 0x2 \"\"",
                "close 0x8 \"\"",
                "ping 0x9 \"\"",
                "pong 0xa \"\"",
                "reserved 0xf \"\""
            ]
        );
        let mut close = frame(true, 0, 8, 0);
        close.payload = b"\x03\xe8ok".to_vec();
        assert_eq!(format!("{close:?}"), "close 0x8 1000 \"ok\"");
        close.fin = false;
        close.rsv = 2;
        close.mask = Some([0; 4]);
        close.problem = Some("masked by a server");
        crate::model::fails_at_every_write(&crate::model::AsDebug(&close));
        crate::model::fails_at_every_write(&crate::model::AsDebug(&observed));
        let mut compressed = frame(false, 4, 1, 1);
        compressed.compressed = Some(7);
        assert_eq!(
            format!("{compressed:?}"),
            "text 0x1 not final rsv 0b100 \"x\", from 7 bytes compressed"
        );
        compressed.problem = Some("problem");
        crate::model::fails_at_every_write(&crate::model::AsDebug(&compressed));
    }
}
