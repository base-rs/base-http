// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::deflate::{Compressor, Inflater};
use super::extension::{self, Direction, Kind, PERMESSAGE_DEFLATE, Parameters};
use super::frame::{Accept, Fields, Mask, Message, Text, fragments, opcode};
use super::{Frame, Head, Observation, Observed, accept};
use crate::WebSocket;
use base_conformance::network::ServerUrl;
use base_conformance::{Captures, Encoder, Reason, Role};

/// The most a message the implementation compresses may decompress to: far more than any case sends.
const LIMIT: usize = 1 << 24;

/// The reference model for one connection: it encodes what the peer sends, frames and the opening handshake's heads, and decodes leniently what the implementation sends, first its head, then its frames.
#[derive(Debug)]
pub struct Codec {
    /// The implementation's role.
    role: Role,
    /// The authority and request target of the URL naming a server under test, which the opening handshake sends.
    server: Option<(String, String)>,
    reading: Reading,
    /// How many frames the peer has masked, from which it derives each fresh key.
    masked: u32,
    /// The permessage-deflate offers of a client under test's opening handshake, which the peer's response may accept.
    offers: Vec<Parameters>,
    /// permessage-deflate, once the opening handshake has negotiated it.
    deflate: Option<Deflate>,
}

/// permessage-deflate on a connection: the peer's compressor, and the decoder of what the implementation compresses, each with the agreed parameters of its direction.
#[derive(Debug)]
struct Deflate {
    compressor: Compressor,
    inflater: Inflater,
    /// The compressed data of the message arriving, while its frames arrive.
    message: Option<Vec<u8>>,
}

impl Deflate {
    /// Compresses with `peer`'s parameters, and decompresses with `implementation`'s.
    fn new(peer: Direction, implementation: Direction) -> Self {
        Self {
            compressor: Compressor::new(peer.window_bits, peer.takeover),
            inflater: Inflater::new(implementation.window_bits, implementation.takeover, LIMIT),
            message: None,
        }
    }

    /// Takes a data frame of the implementation's: a compressed message's frames are gathered, and the last carries the message decompressed, RFC 7692 §6.2. RSV1 is RFC 7692's only on a message's first frame (§6.1).
    fn receive(&mut self, observed: &mut Observed) {
        let compressed = observed.rsv & 0b100 != 0;
        match observed.opcode {
            opcode::TEXT | opcode::BINARY => self.message = compressed.then(Vec::new),
            opcode::CONTINUATION if compressed => {
                observed.problem = observed.problem.or(Some(
                    "RSV1 is set on a frame other than a message's first, which RFC 7692 §6.1 forbids",
                ));
            }
            opcode::CONTINUATION => {}
            _ => {
                if compressed && observed.is_control() {
                    observed.problem = observed.problem.or(Some(
                        "RSV1 is set on a control frame, which RFC 7692 §6.1 forbids",
                    ));
                }
                return;
            }
        }
        let Some(message) = &mut self.message else {
            return;
        };
        observed.compressed = Some(observed.payload.len());
        message.append(&mut observed.payload);
        if !observed.fin {
            return;
        }
        let data = std::mem::take(message);
        self.message = None;
        match self.inflater.message(&data) {
            Ok(payload) => observed.payload = payload,
            Err(error) => {
                observed.payload = data;
                observed.problem = observed.problem.or(Some(error.describe()));
            }
        }
    }
}

/// What the decoder expects next.
#[derive(Debug, PartialEq, Eq)]
enum Reading {
    Head,
    Frames,
    /// The body of a response that did not switch protocols.
    Body,
}

impl Codec {
    /// The codec for a connection to an implementation in `role`, without a server's URL: a server's opening handshake does not encode.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            server: None,
            reading: Reading::Head,
            masked: 0,
            offers: Vec::new(),
            deflate: None,
        }
    }

    /// The codec for a connection to the server under test that `url` names.
    pub fn server(url: &ServerUrl) -> Self {
        Self {
            server: Some((url.authority().to_owned(), url.request_target().to_owned())),
            ..Self::new(Role::Server)
        }
    }

    /// Text of the opening handshake, the server's taken from its URL.
    fn text<'a>(&'a self, text: &'a Text) -> Result<&'a str, Reason> {
        let server = || {
            self.server.as_ref().ok_or_else(|| {
                Reason::new("the opening handshake")
                    .with_expected("a connection to a server named by its URL")
            })
        };
        Ok(match text {
            Text::Literal(text) => text,
            Text::Authority => &server()?.0,
            Text::RequestTarget => &server()?.1,
        })
    }

    // A fresh, deterministic key for each frame, never all zeros, so that an implementation that does not unmask cannot pass.
    fn key(&mut self) -> [u8; 4] {
        self.masked = self.masked.wrapping_add(1);
        (0x37FA_213D ^ self.masked.wrapping_mul(0x9E37_79B9)).to_be_bytes()
    }

    fn encode_frame(&mut self, fields: &Fields, output: &mut Vec<u8>) {
        output.push(u8::from(fields.fin) << 7 | (fields.rsv & 0x7) << 4 | fields.opcode & 0xF);
        let mask = match fields.mask {
            // The peer is the client when the implementation is the server.
            Mask::Role if self.role == Role::Server => Some(self.key()),
            Mask::Role | Mask::Unmasked => None,
            Mask::Key(key) => Some(key),
        };
        let bit = if mask.is_some() { 0x80 } else { 0 };
        let length = fields.payload.len();
        match length {
            0..=125 => output.push(bit | length as u8),
            126..=0xFFFF => {
                output.push(bit | 126);
                output.extend_from_slice(&(length as u16).to_be_bytes());
            }
            _ => {
                output.push(bit | 127);
                output.extend_from_slice(&(length as u64).to_be_bytes());
            }
        }
        if let Some(key) = mask {
            output.extend_from_slice(&key);
        }
        let start = output.len();
        fields.payload.write(output);
        if let Some(key) = mask {
            for (index, byte) in output[start..].iter_mut().enumerate() {
                *byte ^= key[index % 4];
            }
        }
    }

    fn decode_head(&mut self, input: &[u8]) -> Option<(Observation, usize)> {
        let end = input.windows(4).position(|window| window == b"\r\n\r\n")?;
        let head = Head::parse(&input[..end]);
        // A server that does not switch protocols answers with a response that may have a body.
        self.reading = if self.role == Role::Server && head.status() != Some(101) {
            Reading::Body
        } else {
            Reading::Frames
        };
        let elements = extension::parse(head.values("Sec-WebSocket-Extensions"));
        match self.role {
            // The client's offers, which the peer's response may accept.
            Role::Client => {
                self.offers = elements
                    .and_then(|elements| extension::offers(&elements))
                    .map(|(offers, _)| offers)
                    .unwrap_or_default();
            }
            // A server accepting permessage-deflate alone, with parameters the decoder can follow; the patterns judge the response.
            Role::Server if self.reading == Reading::Frames => {
                if let Ok([element]) = elements.as_deref()
                    && element.name.eq_ignore_ascii_case(PERMESSAGE_DEFLATE)
                    && let Ok(response) = Parameters::parse(element, Kind::Response)
                {
                    let agreed = response.agreed();
                    self.deflate = Some(Deflate::new(agreed.client, agreed.server));
                }
            }
            Role::Server => {}
        }
        Some((Observation::Head(head), end + 4))
    }

    /// The frames of a compressed message: its compressed payload, in fragments, RSV1 on the first frame only.
    fn encode_message(&mut self, message: &Message, output: &mut Vec<u8>) -> Result<(), Reason> {
        let deflate = self.deflate.as_mut().ok_or_else(|| {
            Reason::new("a compressed message")
                .with_expected("permessage-deflate negotiated in the opening handshake")
                .with_observed("no extension negotiated")
        })?;
        let payload = deflate.compressor.message(&message.payload.to_vec());
        let ranges = fragments(payload.len(), message.fragment);
        let last = ranges.len() - 1;
        for (index, range) in ranges.into_iter().enumerate() {
            let first = index == 0;
            let fields = Fields {
                fin: index == last,
                rsv: if first { 0b100 } else { 0 },
                opcode: if first {
                    message.opcode
                } else {
                    opcode::CONTINUATION
                },
                mask: Mask::Role,
                payload: super::Bytes::from(payload[range].to_vec()),
            };
            self.encode_frame(&fields, output);
        }
        Ok(())
    }

    fn decode_frame(&mut self, input: &[u8]) -> Option<(Observation, usize)> {
        let [first, second, ..] = *input else {
            return None;
        };
        let masked = second & 0x80 != 0;
        let (length, mut offset, mut problem) = match second & 0x7F {
            126 => {
                let length = u16::from_be_bytes(input.get(2..4)?.try_into().unwrap());
                (
                    u64::from(length),
                    4,
                    (length < 126).then_some("its length is not encoded in the fewest bytes"),
                )
            }
            127 => {
                let length = u64::from_be_bytes(input.get(2..10)?.try_into().unwrap());
                let problem = if length >> 63 != 0 {
                    Some("its 64-bit length has the most significant bit set")
                } else {
                    (length <= 0xFFFF).then_some("its length is not encoded in the fewest bytes")
                };
                (length, 10, problem)
            }
            length => (u64::from(length), 2, None),
        };
        let mask = if masked {
            let key: [u8; 4] = input.get(offset..offset + 4)?.try_into().unwrap();
            offset += 4;
            Some(key)
        } else {
            None
        };
        // A length beyond what can be held is never whole.
        let end = offset.checked_add(usize::try_from(length).unwrap_or(usize::MAX))?;
        let mut payload = input.get(offset..end)?.to_vec();
        if let Some(key) = mask {
            for (index, byte) in payload.iter_mut().enumerate() {
                *byte ^= key[index % 4];
            }
        }
        problem = problem.or(match (self.role, masked) {
            (Role::Server, true) => Some("a server masked it"),
            (Role::Client, false) => Some("a client did not mask it"),
            _ => None,
        });
        let mut observed = Observed {
            fin: first & 0x80 != 0,
            rsv: first >> 4 & 0x7,
            opcode: first & 0xF,
            mask,
            payload,
            compressed: None,
            problem,
        };
        if let Some(deflate) = &mut self.deflate {
            deflate.receive(&mut observed);
        }
        Some((Observation::Frame(observed), end))
    }
}

fn write_fields<'a>(fields: impl IntoIterator<Item = (&'a str, &'a str)>, output: &mut Vec<u8>) {
    for (name, value) in fields {
        output.extend_from_slice(name.as_bytes());
        output.extend_from_slice(b": ");
        output.extend_from_slice(value.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
}

/// The bytes the peer sends for `frame` to an implementation in `role`, masked with a fixed key when the peer is the client, for a fallback case that sends a frame in pieces over time.
///
/// # Panics
///
/// When `frame` is not a WebSocket frame, which is a mistake in the case.
pub fn encode(frame: &Frame, role: Role) -> Vec<u8> {
    let Frame::Data(fields) = frame else {
        panic!("only a WebSocket frame encodes without captures, not {frame:?}");
    };
    let mut output = Vec::new();
    Codec::new(role).encode_frame(fields, &mut output);
    output
}

impl Encoder<WebSocket> for Codec {
    fn encode(
        &mut self,
        frame: &Frame,
        captures: &Captures,
        output: &mut Vec<u8>,
    ) -> Result<(), Reason> {
        match frame {
            Frame::Data(fields) => self.encode_frame(fields, output),
            Frame::CloseReply(name) => {
                let fields = Fields {
                    fin: true,
                    rsv: 0,
                    opcode: super::frame::opcode::CLOSE,
                    mask: Mask::Role,
                    payload: super::Bytes::from(captures.bytes(name)?.to_vec()),
                };
                self.encode_frame(&fields, output);
            }
            Frame::Request(request) => {
                output.extend_from_slice(
                    format!(
                        "{} {} {}\r\n",
                        request.method,
                        self.text(&request.target)?,
                        request.version
                    )
                    .as_bytes(),
                );
                let fields = request
                    .fields
                    .iter()
                    .map(|(name, value)| Ok((name.as_ref(), self.text(value)?)))
                    .collect::<Result<Vec<_>, Reason>>()?;
                write_fields(fields, output);
                output.extend_from_slice(b"\r\n");
            }
            Frame::Response(response) => {
                output.extend_from_slice(
                    format!("HTTP/1.1 {} {}\r\n", response.status, response.reason).as_bytes(),
                );
                write_fields(
                    response
                        .fields
                        .iter()
                        .map(|(name, value)| (name.as_ref(), value.as_ref())),
                    output,
                );
                let value = match &response.accept {
                    Accept::Captured(name) => Some(accept(captures.bytes(name)?)),
                    Accept::Literal(value) => Some(value.to_string()),
                    Accept::Omitted => None,
                };
                if let Some(value) = value {
                    output
                        .extend_from_slice(format!("Sec-WebSocket-Accept: {value}\r\n").as_bytes());
                }
                if let Some(requests) = &response.deflate {
                    let (_, accepted) =
                        extension::accept(requests, &self.offers).ok_or_else(|| {
                            Reason::new("the response's acceptance of permessage-deflate")
                                .with_expected("an offer of the client's that it applies to")
                                .with_observed(format!("{} offers", self.offers.len()))
                        })?;
                    output.extend_from_slice(
                        format!("Sec-WebSocket-Extensions: {}\r\n", accepted.response()).as_bytes(),
                    );
                    let agreed = accepted.agreed();
                    self.deflate = Some(Deflate::new(agreed.server, agreed.client));
                }
                output.extend_from_slice(b"\r\n");
            }
            Frame::Message(message) => self.encode_message(message, output)?,
        }
        Ok(())
    }
}

impl base_conformance::network::Codec<WebSocket> for Codec {
    fn decode(&mut self, input: &[u8]) -> Option<(Observation, usize)> {
        match self.reading {
            Reading::Head => self.decode_head(input),
            Reading::Frames => self.decode_frame(input),
            Reading::Body => {
                (!input.is_empty()).then(|| (Observation::Body(input.to_vec()), input.len()))
            }
        }
    }

    fn finish(&mut self, input: &[u8]) -> Observation {
        Observation::Truncated(input.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::Codec;
    use crate::WebSocket;
    use crate::model::extension::Request as Requested;
    use crate::model::frame::{Accept, Mask, Request, Response, opcode};
    use crate::model::{Frame, Head, Observation, Observed};
    use base_conformance::network::Codec as _;
    use base_conformance::network::{ServerUrl, WireProtocol};
    use base_conformance::{Captures, Encoder, Role, Value};

    fn encode(codec: &mut Codec, frame: Frame) -> Vec<u8> {
        let mut output = Vec::new();
        let mut captures = Captures::new();
        captures.set("key", Value::Bytes(b"dGhlIHNhbXBsZSBub25jZQ==".to_vec()));
        codec.encode(&frame, &captures, &mut output).unwrap();
        output
    }

    fn frame(observation: Option<(Observation, usize)>) -> (Observed, usize) {
        let Some((Observation::Frame(observed), used)) = observation else {
            unreachable!("not a frame: {observation:?}");
        };
        (observed, used)
    }

    /// A codec past the head, for an implementation in `role`.
    fn framing(role: Role) -> Codec {
        let mut codec = Codec::new(role);
        let head: &[u8] = if role == Role::Server {
            b"HTTP/1.1 101 OK\r\n\r\n"
        } else {
            b"GET / HTTP/1.1\r\n\r\n"
        };
        assert!(matches!(
            codec.decode(head),
            Some((Observation::Head(_), 19 | 18))
        ));
        codec
    }

    #[test]
    fn masks_as_the_peer_and_unmasks_what_it_reads() {
        // The implementation is the server, so the peer masks; a client codec reads it back.
        let mut peer = Codec::new(Role::Server);
        let bytes = encode(&mut peer, Frame::text("Hello").fin(false).rsv(5));
        assert_eq!(bytes[0], 0x51);
        assert_eq!(bytes[1], 0x85);
        let mut reader = framing(Role::Client);
        let (observed, used) = frame(reader.decode(&bytes));
        assert_eq!(used, bytes.len());
        assert_eq!(
            (
                observed.fin,
                observed.rsv,
                observed.opcode,
                observed.payload.as_slice()
            ),
            (false, 5, 1, &b"Hello"[..])
        );
        assert_eq!(observed.problem, None);
        let next = encode(&mut peer, Frame::text("Hello"));
        assert_ne!(next[2..6], bytes[2..6], "a fresh key per frame");
        // A server's frame, unmasked, read by a server codec: the client did not mask it.
        let mut peer = Codec::new(Role::Client);
        let bytes = encode(&mut peer, Frame::binary(vec![1, 2, 3]));
        assert_eq!(bytes, [0x82, 3, 1, 2, 3]);
        let (observed, _) = frame(framing(Role::Server).decode(&bytes));
        assert_eq!(observed.problem, None);
        let (observed, _) = frame(framing(Role::Client).decode(&bytes));
        assert_eq!(observed.problem, Some("a client did not mask it"));
    }

    #[test]
    fn masks_as_a_case_says() {
        let mut peer = Codec::new(Role::Client);
        let bytes = encode(&mut peer, Frame::ping("ab").mask(Mask::Key([1, 2, 3, 4])));
        assert_eq!(bytes, [0x89, 0x82, 1, 2, 3, 4, b'a' ^ 1, b'b' ^ 2]);
        let (observed, _) = frame(framing(Role::Server).decode(&bytes));
        assert_eq!(observed.mask, Some([1, 2, 3, 4]));
        assert_eq!(observed.problem, Some("a server masked it"));
        let mut peer = Codec::new(Role::Server);
        assert_eq!(
            encode(&mut peer, Frame::pong("").mask(Mask::Unmasked)),
            [0x8A, 0]
        );
    }

    #[test]
    fn encodes_lengths_in_the_fewest_bytes() {
        let mut peer = Codec::new(Role::Client);
        for (length, header) in [(125, 2), (126, 4), (65535, 4), (65536, 10)] {
            let bytes = encode(
                &mut peer,
                Frame::binary(crate::model::Bytes::repeat(b"\xfe", length)),
            );
            assert_eq!(bytes.len(), header + length);
            let (observed, used) = frame(framing(Role::Server).decode(&bytes));
            assert_eq!(
                (observed.payload.len(), used, observed.problem),
                (length, bytes.len(), None)
            );
            assert_eq!(
                framing(Role::Server).decode(&bytes[..bytes.len() - 1]),
                None
            );
        }
    }

    #[test]
    fn notices_lengths_not_encoded_in_the_fewest_bytes() {
        let cases: [(&[u8], Option<&str>); 5] = [
            (
                &[0x81, 126, 0, 5, b'a', b'b', b'c', b'd', b'e'],
                Some("its length is not encoded in the fewest bytes"),
            ),
            (
                &[0x81, 127, 0, 0, 0, 0, 0, 0, 0, 1, b'a'],
                Some("its length is not encoded in the fewest bytes"),
            ),
            (&[0x81, 127, 0x80, 0, 0, 0, 0, 0, 0, 0], None),
            (
                &[0x81, 127, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
                None,
            ),
            // A length that overflows the offset of its end.
            (
                &[0x81, 127, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF],
                None,
            ),
        ];
        for (bytes, problem) in cases {
            let decoded = framing(Role::Server).decode(bytes);
            match problem {
                Some(problem) => assert_eq!(frame(decoded).0.problem, Some(problem)),
                // A length that cannot arrive whole waits for more, until the transport closes.
                None => assert_eq!(decoded, None),
            }
        }
        // The most significant bit is reported once the frame is whole, which it never is; the decoder names it when it could be.
        let mut codec = framing(Role::Server);
        assert_eq!(codec.decode(&[0x81]), None);
        assert_eq!(codec.decode(&[0x81, 126, 0]), None);
        assert_eq!(codec.decode(&[0x81, 127, 0]), None);
        assert_eq!(codec.decode(&[0x81, 0x80 | 1, 1, 2]), None);
        assert_eq!(codec.finish(&[0x81]), Observation::Truncated(vec![0x81]));
    }

    #[test]
    fn reads_a_response_and_then_frames_or_a_body() {
        let mut codec = Codec::new(Role::Server);
        assert_eq!(codec.decode(b"HTTP/1.1 101 Switching"), None);
        let (head, used) = codec
            .decode(b"HTTP/1.1 101 Switching\r\nUpgrade: websocket\r\n\r\n\x81\x00")
            .unwrap();
        assert_eq!(used, 46);
        assert!(
            matches!(head, Observation::Head(Head { ref start, .. }) if start == "HTTP/1.1 101 Switching")
        );
        assert!(matches!(
            codec.decode(b"\x81\x00"),
            Some((Observation::Frame(_), 2))
        ));
        let mut codec = Codec::new(Role::Server);
        assert!(codec.decode(b"HTTP/1.1 400 Bad Request\r\n\r\n").is_some());
        assert_eq!(
            codec.decode(b"no"),
            Some((Observation::Body(b"no".to_vec()), 2))
        );
        assert_eq!(codec.decode(b""), None);
        // A client's request is followed by its frames.
        let mut codec = Codec::new(Role::Client);
        assert!(codec.decode(b"GET / HTTP/1.1\r\n\r\n").is_some());
        assert!(matches!(
            codec.decode(&[0x81, 0x80, 0, 0, 0, 0]),
            Some((Observation::Frame(_), 6))
        ));
    }

    #[test]
    fn writes_heads() {
        let url = |text| ServerUrl::parse(text, WebSocket::SCHEMES).unwrap();
        // The server's request target and authority, as its URL gives them: at `localhost`, the export's bytes.
        let mut codec = <WebSocket as WireProtocol>::server_codec(&url("ws://localhost/"));
        let request = encode(&mut codec, Frame::Request(Request::opening()));
        assert_eq!(
            request,
            b"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        let mut codec = Codec::server(&url("wss://[::1]:9001/chat?room=1"));
        let request = encode(
            &mut codec,
            Frame::Request(Request::opening().field("Host", "example.com")),
        );
        assert!(request.starts_with(b"GET /chat?room=1 HTTP/1.1\r\nHost: example.com\r\n"));
        let request = encode(&mut codec, Frame::Request(Request::opening()));
        assert!(request.starts_with(b"GET /chat?room=1 HTTP/1.1\r\nHost: [::1]:9001\r\n"));
        // Without a server's URL, neither the server's request target nor its authority encodes.
        for request in [
            Request::opening(),
            Request {
                target: "/".into(),
                ..Request::opening()
            },
        ] {
            let mut output = Vec::new();
            let error = Encoder::<WebSocket>::encode(
                &mut <WebSocket as WireProtocol>::client_codec(),
                &Frame::Request(request),
                &Captures::new(),
                &mut output,
            );
            assert_eq!(
                error.unwrap_err().to_string(),
                "the opening handshake: expected a connection to a server named by its URL"
            );
        }
        let mut codec = Codec::new(Role::Client);
        let response = encode(&mut codec, Frame::Response(Response::accepting()));
        assert_eq!(
            response,
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
        );
        let literal = encode(
            &mut codec,
            Frame::Response(Response::accepting().accept(Accept::Literal("x".into()))),
        );
        assert!(literal.ends_with(b"Sec-WebSocket-Accept: x\r\n\r\n"));
        let omitted = encode(
            &mut codec,
            Frame::Response(Response::accepting().accept(Accept::Omitted)),
        );
        assert!(omitted.ends_with(b"Upgrade\r\n\r\n"));
        let mut output = Vec::new();
        let missing = Encoder::<WebSocket>::encode(
            &mut codec,
            &Frame::Response(Response::accepting()),
            &Captures::new(),
            &mut output,
        );
        assert_eq!(
            missing.unwrap_err().to_string(),
            "capture `key` was not set"
        );
        let reply = Encoder::<WebSocket>::encode(
            &mut codec,
            &Frame::CloseReply("close"),
            &Captures::new(),
            &mut output,
        );
        assert_eq!(
            reply.unwrap_err().to_string(),
            "capture `close` was not set"
        );
    }

    /// The frames of `bytes`, decoded by `codec`.
    fn frames(codec: &mut Codec, mut bytes: &[u8]) -> Vec<Observed> {
        let mut frames = Vec::new();
        while !bytes.is_empty() {
            let (observed, used) = frame(codec.decode(bytes));
            frames.push(observed);
            bytes = &bytes[used..];
        }
        frames
    }

    fn encode_error(codec: &mut Codec, frame: Frame) -> String {
        let mut output = Vec::new();
        let mut captures = Captures::new();
        captures.set("key", Value::Bytes(b"dGhlIHNhbXBsZSBub25jZQ==".to_vec()));
        codec
            .encode(&frame, &captures, &mut output)
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn follows_a_server_s_acceptance_of_permessage_deflate() {
        let mut codec = Codec::new(Role::Server);
        let response: &[u8] = b"HTTP/1.1 101 OK\r\nSec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_max_window_bits=9\r\n\r\n";
        assert!(codec.decode(response).is_some());
        // RFC 7692 §7.2.3.1's message, whole and in two fragments, then a ping and a message that is not compressed.
        let bytes = [
            &[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00][..],
            &[
                0x41, 0x03, 0xf2, 0x48, 0xcd, 0x80, 0x04, 0xc9, 0xc9, 0x07, 0x00,
            ],
            &[0x89, 0x00, 0x81, 0x01, b'a'],
        ]
        .concat();
        let observed = frames(&mut codec, &bytes);
        let shown: Vec<(Vec<u8>, Option<usize>, Option<String>)> = observed
            .iter()
            .map(|frame| (frame.payload.clone(), frame.compressed, frame.violation()))
            .collect();
        assert_eq!(
            shown,
            [
                (b"Hello".to_vec(), Some(7), None),
                (vec![], Some(3), None),
                (b"Hello".to_vec(), Some(4), None),
                (vec![], None, None),
                (b"a".to_vec(), None, None),
            ]
        );
        // Without context takeover, the server's second message cannot refer to its first.
        let observed = frames(&mut codec, &[0xc1, 0x05, 0xf2, 0x00, 0x11, 0x00, 0x00]);
        assert_eq!(observed[0].payload, [0xf2, 0x00, 0x11, 0x00, 0x00]);
        assert!(
            observed[0]
                .violation()
                .unwrap()
                .contains("refers back before its context")
        );
        // RSV1 on a continuation frame and on a control frame.
        let observed = frames(
            &mut codec,
            &[0x01, 0x01, b'a', 0xc0, 0x01, b'b', 0xc9, 0x00],
        );
        assert!(
            observed[1]
                .violation()
                .unwrap()
                .contains("other than a message's first")
        );
        assert!(
            observed[2]
                .violation()
                .unwrap()
                .contains("on a control frame")
        );
        // A reserved opcode with RSV1 is a reserved bit set.
        let observed = frames(&mut codec, &[0xc3, 0x00]);
        assert!(
            observed[0]
                .violation()
                .unwrap()
                .contains("reserved bits 0b100")
        );
        // The peer compresses within a window of 9 bits, with context takeover, in fragments, masked.
        let bytes = encode(
            &mut codec,
            Frame::compressed(opcode::TEXT, "Hello, Hello, Hello", 4),
        );
        let mut client = Codec::new(Role::Client);
        assert!(client.decode(b"GET / HTTP/1.1\r\n\r\n").is_some());
        let observed = frames(&mut client, &bytes);
        assert!(observed.len() > 1);
        assert_eq!(
            (observed[0].rsv, observed[0].opcode, observed[0].fin),
            (4, opcode::TEXT, false)
        );
        assert!(
            observed[1..]
                .iter()
                .all(|frame| frame.rsv == 0 && frame.opcode == opcode::CONTINUATION)
        );
        assert!(
            observed
                .iter()
                .all(|frame| frame.mask.is_some() && frame.problem.is_none())
        );
        let compressed: Vec<u8> = observed
            .iter()
            .flat_map(|frame| frame.payload.clone())
            .collect();
        // Fragments of 4 bytes, and a last one of the rest, which may be empty.
        let last = observed.last().unwrap();
        assert_eq!(
            (observed.len(), last.payload.len(), last.fin),
            (compressed.len() / 4 + 1, compressed.len() % 4, true)
        );
        let mut inflater = crate::model::deflate::Inflater::new(9, true, 1 << 10);
        assert_eq!(
            inflater.message(&compressed).unwrap(),
            b"Hello, Hello, Hello"
        );
        let bytes = encode(&mut codec, Frame::compressed(opcode::BINARY, "Hello", 0));
        let observed = frames(&mut client, &bytes);
        assert_eq!(
            (observed.len(), observed[0].rsv, observed[0].fin),
            (1, 4, true)
        );
        assert_eq!(inflater.message(&observed[0].payload).unwrap(), b"Hello");
    }

    #[test]
    fn compresses_only_once_permessage_deflate_is_negotiated() {
        for response in [
            &b"HTTP/1.1 101 OK\r\n\r\n"[..],
            b"HTTP/1.1 101 OK\r\nSec-WebSocket-Extensions: permessage-deflate; x\r\n\r\n",
            b"HTTP/1.1 101 OK\r\nSec-WebSocket-Extensions: permessage-deflate, permessage-deflate\r\n\r\n",
            b"HTTP/1.1 101 OK\r\nSec-WebSocket-Extensions: x-foo\r\n\r\n",
            b"HTTP/1.1 400 No\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n",
        ] {
            let mut codec = Codec::new(Role::Server);
            assert!(codec.decode(response).is_some());
            assert_eq!(
                encode_error(&mut codec, Frame::compressed(opcode::TEXT, "a", 0)),
                "a compressed message: expected permessage-deflate negotiated in the opening handshake, observed no extension negotiated"
            );
            // Without the extension, RSV1 is a reserved bit set.
            if response.starts_with(b"HTTP/1.1 101") {
                let observed = frames(&mut codec, &[0xc1, 0x00]);
                assert!(observed[0].violation().unwrap().contains("reserved bits 0b100"));
            }
        }
    }

    #[test]
    fn accepts_a_client_s_offer_of_permessage_deflate() {
        let requests = vec![Requested {
            no_context_takeover: true,
            max_window_bits: 10,
        }];
        let mut codec = Codec::new(Role::Client);
        assert!(codec.decode(b"GET / HTTP/1.1\r\nSec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=12, permessage-deflate; client_max_window_bits\r\n\r\n").is_some());
        let response = encode(
            &mut codec,
            Frame::Response(Response::accepting().deflate(requests.clone())),
        );
        assert!(
            response.ends_with(b"Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover; client_max_window_bits=10\r\n\r\n"),
            "{}",
            String::from_utf8_lossy(&response)
        );
        // The client compresses within 10 bits and without context takeover; the peer, as the server, with the default window.
        let observed = frames(
            &mut codec,
            &[
                0xc1, 0x87, 0, 0, 0, 0, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00,
            ],
        );
        assert_eq!(observed[0].payload, b"Hello");
        let observed = frames(
            &mut codec,
            &[0xc1, 0x85, 0, 0, 0, 0, 0xf2, 0x00, 0x11, 0x00, 0x00],
        );
        assert!(
            observed[0]
                .violation()
                .unwrap()
                .contains("before its context")
        );
        let bytes = encode(&mut codec, Frame::compressed(opcode::TEXT, "Hello", 0));
        assert_eq!(bytes[..2], [0xc1, 7]);
        // An offer the requests do not apply to, and none at all.
        for request in [
            &b"GET / HTTP/1.1\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"[..],
            b"GET / HTTP/1.1\r\nSec-WebSocket-Extensions: permessage-deflate; x\r\n\r\n",
            b"GET / HTTP/1.1\r\nSec-WebSocket-Extensions: ;\r\n\r\n",
            b"GET / HTTP/1.1\r\n\r\n",
        ] {
            let mut codec = Codec::new(Role::Client);
            assert!(codec.decode(request).is_some());
            assert!(
                encode_error(&mut codec, Frame::Response(Response::accepting().deflate(requests.clone())))
                    .starts_with("the response's acceptance of permessage-deflate: expected an offer of the client's that it applies to")
            );
        }
    }

    #[test]
    #[should_panic(expected = "only a WebSocket frame encodes without captures")]
    fn encodes_only_websocket_frames_without_captures() {
        let _ = super::encode(&Frame::Request(Request::opening()), Role::Server);
    }
}
