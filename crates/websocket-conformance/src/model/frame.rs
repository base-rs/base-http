// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::extension::Request as Requested;
use super::{Bytes, Shown};
use std::borrow::Cow;
use std::fmt;

/// The opcodes of [RFC 6455 §5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.2).
/// Where a payload of `length` bytes is divided into fragments of `size` bytes, as Autobahn's `sendMessage` divides a message with `fragmentSize` or `autoFragmentSize`: in one frame when it is no longer than `size`, or when `size` is 0, and otherwise in fragments of `size` bytes and a last one of the rest, empty when `size` divides `length`.
pub fn fragments(length: usize, size: usize) -> Vec<std::ops::Range<usize>> {
    if size == 0 || length <= size {
        return std::iter::once(0..length).collect();
    }
    (0..=length / size)
        .map(|index| index * size..length.min((index + 1) * size))
        .collect()
}

pub mod opcode {
    pub const CONTINUATION: u8 = 0x0;
    pub const TEXT: u8 = 0x1;
    pub const BINARY: u8 = 0x2;
    pub const CLOSE: u8 = 0x8;
    pub const PING: u8 = 0x9;
    pub const PONG: u8 = 0xA;

    /// The name of the frame type `opcode` gives, or `reserved`.
    pub fn name(opcode: u8) -> &'static str {
        match opcode {
            CONTINUATION => "continuation",
            TEXT => "text",
            BINARY => "binary",
            CLOSE => "close",
            PING => "ping",
            PONG => "pong",
            _ => "reserved",
        }
    }
}

/// What the test peer sends: a WebSocket frame built field by field, invalid values included, or an HTTP head of the opening handshake.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, PartialEq, Eq)]
pub enum Frame {
    /// A WebSocket frame ([§5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.2)).
    Data(Fields),
    /// An opening handshake's request, which the peer sends a server under test.
    Request(Request),
    /// An opening handshake's response, which the peer sends a client under test.
    Response(Response),
    /// A close frame replying to the implementation's, with the code captured under this name, or no code when the implementation's had none, as Autobahn replies.
    CloseReply(&'static str),
    /// A message compressed as permessage-deflate's agreed parameters say ([RFC 7692 §6.1](https://www.rfc-editor.org/rfc/rfc7692.html#section-6.1)), which encodes only once the extension is negotiated.
    Message(Message),
}

/// A message the peer compresses and sends, in fragments of its compressed payload when `fragment` is not 0, as Autobahn's `sendMessage` with `autoFragmentSize` sends it: RSV1 on the first frame only.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The opcode of its first frame: text or binary.
    pub opcode: u8,
    pub payload: Bytes,
    /// The most bytes of compressed payload in a frame, or 0 for one frame.
    pub fragment: usize,
}

/// A frame's fields, any of which may be invalid.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fields {
    pub fin: bool,
    /// RSV1 to RSV3, as the three low bits.
    pub rsv: u8,
    /// Four bits, reserved values included.
    pub opcode: u8,
    pub mask: Mask,
    pub payload: Bytes,
}

/// Whether the peer masks a frame.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mask {
    /// As its role requires ([§5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.1)): masked with a fresh key when the peer is the client, unmasked when it is the server.
    Role,
    /// Unmasked, whatever the peer's role.
    Unmasked,
    /// Masked with this key, whatever the peer's role.
    Key([u8; 4]),
}

impl Frame {
    /// A frame with `opcode` and `payload`, final, without reserved bits, masked as the peer's role requires.
    pub fn new(opcode: u8, payload: impl Into<Bytes>) -> Self {
        Self::Data(Fields {
            fin: true,
            rsv: 0,
            opcode,
            mask: Mask::Role,
            payload: payload.into(),
        })
    }

    /// A text frame.
    pub fn text(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::TEXT, payload)
    }

    /// A binary frame.
    pub fn binary(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::BINARY, payload)
    }

    /// A continuation frame.
    pub fn continuation(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::CONTINUATION, payload)
    }

    /// A ping.
    pub fn ping(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::PING, payload)
    }

    /// A pong.
    pub fn pong(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::PONG, payload)
    }

    /// A close with `code` and `reason` ([§5.5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.1)).
    pub fn close(code: u16, reason: impl AsRef<[u8]>) -> Self {
        let mut payload = code.to_be_bytes().to_vec();
        payload.extend_from_slice(reason.as_ref());
        Self::new(opcode::CLOSE, payload)
    }

    /// A message of `opcode` and `payload`, compressed, in fragments of at most `fragment` bytes of its compressed payload, as [`fragments`] divides it, or in one frame when `fragment` is 0.
    pub fn compressed(opcode: u8, payload: impl Into<Bytes>, fragment: usize) -> Self {
        Self::Message(Message {
            opcode,
            payload: payload.into(),
            fragment,
        })
    }

    /// A close with this payload, as it is.
    pub fn close_with(payload: impl Into<Bytes>) -> Self {
        Self::new(opcode::CLOSE, payload)
    }

    /// The same frame, final or not.
    pub fn fin(self, fin: bool) -> Self {
        self.map(|fields| fields.fin = fin)
    }

    /// The same frame, with the reserved bits `rsv`, RSV1 as 4, RSV2 as 2 and RSV3 as 1.
    pub fn rsv(self, rsv: u8) -> Self {
        self.map(|fields| fields.rsv = rsv)
    }

    /// The same frame, masked as `mask` says.
    pub fn mask(self, mask: Mask) -> Self {
        self.map(|fields| fields.mask = mask)
    }

    fn map(mut self, change: impl FnOnce(&mut Fields)) -> Self {
        match &mut self {
            Self::Data(fields) => change(fields),
            other => panic!("only a WebSocket frame has frame fields, not {other:?}"),
        }
        self
    }
}

/// The key of the peer's opening handshake: RFC 6455's sample, whose accept value its §1.3 gives.
pub const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

/// Text of a head the peer sends: the case's own, or the server's, which the codec of a connection to a server under test takes from the URL naming it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Text {
    Literal(Cow<'static, str>),
    /// The URL's authority, as `Host` gives it ([RFC 6455 §4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)).
    Authority,
    /// The URL's path and query, as the request line gives them.
    RequestTarget,
}

impl From<&'static str> for Text {
    fn from(text: &'static str) -> Self {
        Self::Literal(Cow::Borrowed(text))
    }
}

impl From<String> for Text {
    fn from(text: String) -> Self {
        Self::Literal(Cow::Owned(text))
    }
}

impl PartialEq<&str> for Text {
    fn eq(&self, other: &&str) -> bool {
        matches!(self, Self::Literal(text) if text == other)
    }
}

/// The text, or what the server's stands for, as a frame's description shows it.
impl fmt::Display for Text {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(text) => formatter.write_str(text),
            Self::Authority => formatter.write_str("{the server's authority}"),
            Self::RequestTarget => formatter.write_str("{the server's request target}"),
        }
    }
}

/// A literal as a string, and the server's text as `{"server": "authority"}` or `{"server": "request_target"}`.
#[cfg(feature = "runner")]
impl serde::Serialize for Text {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        struct Server {
            server: &'static str,
        }
        let server = match self {
            Self::Literal(text) => return serializer.serialize_str(text),
            Self::Authority => "authority",
            Self::RequestTarget => "request_target",
        };
        Server { server }.serialize(serializer)
    }
}

/// A header field: its name and value, as sent.
pub type Field = (Cow<'static, str>, Cow<'static, str>);

/// A request's header field, whose value may be the server's.
pub type RequestField = (Cow<'static, str>, Text);

/// An HTTP/1.1 request head, as the peer writes it out ([§4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)).
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub method: Cow<'static, str>,
    pub target: Text,
    pub version: Cow<'static, str>,
    pub fields: Vec<RequestField>,
}

impl Request {
    /// A valid opening handshake for the server's request target, with its authority as `Host`, the key [`KEY`] and version 13.
    pub fn opening() -> Self {
        Self {
            method: Cow::Borrowed("GET"),
            target: Text::RequestTarget,
            version: Cow::Borrowed("HTTP/1.1"),
            fields: vec![
                (Cow::Borrowed("Host"), Text::Authority),
                (Cow::Borrowed("Upgrade"), "websocket".into()),
                (Cow::Borrowed("Connection"), "Upgrade".into()),
                (Cow::Borrowed("Sec-WebSocket-Key"), KEY.into()),
                (Cow::Borrowed("Sec-WebSocket-Version"), "13".into()),
            ],
        }
    }

    /// The same request, with this method.
    pub fn method(mut self, method: &'static str) -> Self {
        self.method = Cow::Borrowed(method);
        self
    }

    /// The same request, with this version.
    pub fn version(mut self, version: &'static str) -> Self {
        self.version = Cow::Borrowed(version);
        self
    }

    /// The same request, with `name`'s fields replaced by one of `value`, or with it added.
    pub fn field(mut self, name: &'static str, value: impl Into<Text>) -> Self {
        set(&mut self.fields, name, value.into());
        self
    }

    /// The same request, with `name`'s fields added again with `value`.
    pub fn repeated(mut self, name: &'static str, value: impl Into<Text>) -> Self {
        self.fields.push((Cow::Borrowed(name), value.into()));
        self
    }

    /// The same request, without `name`'s fields.
    pub fn without(mut self, name: &'static str) -> Self {
        self.fields
            .retain(|(field, _)| !field.eq_ignore_ascii_case(name));
        self
    }
}

/// How a response the peer sends gives `Sec-WebSocket-Accept`.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Accept {
    /// The value for the key captured under this name.
    Captured(&'static str),
    /// This value.
    Literal(Cow<'static, str>),
    /// No such field.
    Omitted,
}

/// An HTTP/1.1 response head, as the peer writes it out to a client under test ([§4.2.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)).
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub reason: Cow<'static, str>,
    pub fields: Vec<Field>,
    pub accept: Accept,
    /// When given, `Sec-WebSocket-Extensions` accepting the first of the client's permessage-deflate offers one of these requests applies to, as Autobahn's server accepts one; the response does not encode when none applies.
    pub deflate: Option<Vec<Requested>>,
}

impl Response {
    /// A valid acceptance of the opening handshake whose key was captured as `key`.
    pub fn accepting() -> Self {
        Self {
            status: 101,
            reason: Cow::Borrowed("Switching Protocols"),
            fields: vec![
                (Cow::Borrowed("Upgrade"), Cow::Borrowed("websocket")),
                (Cow::Borrowed("Connection"), Cow::Borrowed("Upgrade")),
            ],
            accept: Accept::Captured("key"),
            deflate: None,
        }
    }

    /// The same response, with this status.
    pub fn status(mut self, status: u16, reason: &'static str) -> Self {
        self.status = status;
        self.reason = Cow::Borrowed(reason);
        self
    }

    /// The same response, with `name`'s fields replaced by one of `value`, or with it added.
    pub fn field(mut self, name: &'static str, value: impl Into<Cow<'static, str>>) -> Self {
        set(&mut self.fields, name, value.into());
        self
    }

    /// The same response, without `name`'s fields.
    pub fn without(mut self, name: &'static str) -> Self {
        self.fields
            .retain(|(field, _)| !field.eq_ignore_ascii_case(name));
        self
    }

    /// The same response, giving `Sec-WebSocket-Accept` as `accept` says.
    pub fn accept(mut self, accept: Accept) -> Self {
        self.accept = accept;
        self
    }

    /// The same response, accepting permessage-deflate with the first of `requests` that applies to one of the client's offers.
    pub fn deflate(mut self, requests: Vec<Requested>) -> Self {
        self.deflate = Some(requests);
        self
    }
}

/// Shows a frame as a case's listing and reasons name it: a WebSocket frame as an observed one is shown, and a head by its start line and fields.
impl fmt::Debug for Frame {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Data(fields) => {
                write!(
                    formatter,
                    "{} {:#x}",
                    opcode::name(fields.opcode),
                    fields.opcode
                )?;
                if !fields.fin {
                    formatter.write_str(" not final")?;
                }
                if fields.rsv != 0 {
                    write!(formatter, " rsv {:#05b}", fields.rsv)?;
                }
                match fields.mask {
                    Mask::Role => {}
                    Mask::Unmasked => formatter.write_str(" unmasked")?,
                    Mask::Key(key) => write!(
                        formatter,
                        " masked {:02x}{:02x}{:02x}{:02x}",
                        key[0], key[1], key[2], key[3]
                    )?,
                }
                match &fields.payload {
                    Bytes::Literal(bytes) if fields.opcode == opcode::CLOSE && bytes.len() >= 2 => {
                        write!(
                            formatter,
                            " {} {}",
                            u16::from_be_bytes([bytes[0], bytes[1]]),
                            Shown(&bytes[2..])
                        )
                    }
                    payload => write!(formatter, " {payload}"),
                }
            }
            Self::Request(request) => {
                write!(
                    formatter,
                    "the request \"{} {} {}\"",
                    request.method, request.target, request.version
                )?;
                HeadFields(&request.fields).fmt(formatter)
            }
            Self::Response(response) => {
                write!(
                    formatter,
                    "the response \"{} {}\"",
                    response.status, response.reason
                )?;
                HeadFields(&response.fields).fmt(formatter)?;
                match &response.accept {
                    Accept::Captured(name) => write!(
                        formatter,
                        ", with `Sec-WebSocket-Accept` for the key captured as `{name}`"
                    ),
                    Accept::Literal(value) => {
                        write!(formatter, ", with `Sec-WebSocket-Accept: {value}`")
                    }
                    Accept::Omitted => formatter.write_str(", without `Sec-WebSocket-Accept`"),
                }?;
                if let Some(requests) = &response.deflate {
                    formatter.write_str(", accepting the first permessage-deflate offer that one of these applies to:")?;
                    for request in requests {
                        write!(
                            formatter,
                            " (client_no_context_takeover {}, client_max_window_bits {})",
                            request.no_context_takeover, request.max_window_bits
                        )?;
                    }
                }
                Ok(())
            }
            Self::CloseReply(name) => {
                write!(formatter, "a close with the code captured as `{name}`")
            }
            Self::Message(message) => {
                write!(
                    formatter,
                    "a {} message {}, compressed",
                    opcode::name(message.opcode),
                    message.payload
                )?;
                if message.fragment != 0 {
                    write!(formatter, ", in fragments of {} bytes", message.fragment)?;
                }
                Ok(())
            }
        }
    }
}

/// A head's fields, as ` with Name: value, …`, or nothing.
struct HeadFields<'a, V>(&'a [(Cow<'static, str>, V)]);

impl<V: fmt::Display> HeadFields<'_, V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (name, value)) in self.0.iter().enumerate() {
            let separator = if index == 0 { " with " } else { ", " };
            write!(formatter, "{separator}{name}: {value}")?;
        }
        Ok(())
    }
}

fn set<V>(fields: &mut Vec<(Cow<'static, str>, V)>, name: &'static str, value: V) {
    match fields
        .iter()
        .position(|(field, _)| field.eq_ignore_ascii_case(name))
    {
        Some(index) => {
            fields[index].1 = value;
            let mut seen = false;
            fields.retain(|(field, _)| {
                let keep = !field.eq_ignore_ascii_case(name) || !seen;
                seen |= field.eq_ignore_ascii_case(name);
                keep
            });
        }
        None => fields.push((Cow::Borrowed(name), value)),
    }
}

#[cfg(test)]
mod tests {
    use super::{Accept, Fields, Frame, Mask, Request, Requested, Response, fragments, opcode};
    use crate::model::Bytes;

    /// A request serialises the server's text as what it stands for, and its own as a string.
    #[cfg(feature = "runner")]
    #[test]
    fn serialises_the_server_s_text() {
        let request = serde_json::to_value(Request::opening().without("Upgrade")).unwrap();
        assert_eq!(
            request["target"],
            serde_json::json!({"server": "request_target"})
        );
        assert_eq!(
            request["fields"][0],
            serde_json::json!(["Host", {"server": "authority"}])
        );
        assert_eq!(
            request["fields"][1],
            serde_json::json!(["Connection", "Upgrade"])
        );
    }

    #[test]
    fn divides_payloads_as_autobahn_does() {
        let ranges = |length, size| -> Vec<(usize, usize)> {
            fragments(length, size)
                .into_iter()
                .map(|range| (range.start, range.end))
                .collect()
        };
        assert_eq!(ranges(0, 2), [(0, 0)]);
        assert_eq!(ranges(5, 0), [(0, 5)]);
        assert_eq!(ranges(2, 2), [(0, 2)]);
        assert_eq!(ranges(5, 2), [(0, 2), (2, 4), (4, 5)]);
        assert_eq!(ranges(4, 2), [(0, 2), (2, 4), (4, 4)]);
        // 4 MiB in fragments of 1 KiB, as 9.3.3 sends it: 4,097 frames.
        assert_eq!(fragments(4 << 20, 1 << 10).len(), 4097);
    }

    #[test]
    fn builds_frames_field_by_field() {
        assert_eq!(
            Frame::text("a").fin(false).rsv(4).mask(Mask::Unmasked),
            Frame::Data(Fields {
                fin: false,
                rsv: 4,
                opcode: opcode::TEXT,
                mask: Mask::Unmasked,
                payload: Bytes::from("a"),
            })
        );
        for (frame, code) in [
            (Frame::binary(""), opcode::BINARY),
            (Frame::continuation(""), opcode::CONTINUATION),
            (Frame::ping(""), opcode::PING),
            (Frame::pong(""), opcode::PONG),
            (Frame::close_with(""), opcode::CLOSE),
        ] {
            assert!(matches!(frame, Frame::Data(Fields { opcode, .. }) if opcode == code));
        }
        assert_eq!(Frame::close(1000, "ok"), Frame::close_with(b"\x03\xe8ok"));
    }

    #[test]
    fn shows_frames() {
        let shown = |frame: Frame| format!("{frame:?}");
        assert_eq!(shown(Frame::text("a")), "text 0x1 \"a\"");
        assert_eq!(
            shown(Frame::binary("").fin(false).rsv(5).mask(Mask::Unmasked)),
            "binary 0x2 not final rsv 0b101 unmasked \"\""
        );
        assert_eq!(
            shown(Frame::new(0xB, Bytes::repeat(b"x", 3)).mask(Mask::Key([1, 2, 3, 0xff]))),
            "reserved 0xb masked 010203ff \"x\" repeated to 3 bytes"
        );
        assert_eq!(shown(Frame::close(1002, "no")), "close 0x8 1002 \"no\"");
        assert_eq!(shown(Frame::close_with(b"\x03")), "close 0x8 \"\\u{3}\"");
        assert_eq!(
            shown(Frame::close_with(Bytes::repeat(b"x", 2))),
            "close 0x8 \"x\" repeated to 2 bytes"
        );
        assert_eq!(
            shown(Frame::CloseReply("close")),
            "a close with the code captured as `close`"
        );
        assert_eq!(
            shown(Frame::Request(
                Request::opening()
                    .without("Host")
                    .without("Sec-WebSocket-Key")
                    .without("Sec-WebSocket-Version")
            )),
            "the request \"GET {the server's request target} HTTP/1.1\" with Upgrade: websocket, Connection: Upgrade"
        );
        assert_eq!(
            shown(Frame::Request(
                Request::opening()
                    .field("Sec-WebSocket-Version", "8")
                    .without("Sec-WebSocket-Key")
                    .without("Upgrade")
                    .without("Connection")
            )),
            "the request \"GET {the server's request target} HTTP/1.1\" with Host: {the server's authority}, Sec-WebSocket-Version: 8"
        );
        let response = Response::accepting().without("Connection");
        assert_eq!(
            shown(Frame::Response(response.clone())),
            "the response \"101 Switching Protocols\" with Upgrade: websocket, with `Sec-WebSocket-Accept` for the key captured as `key`"
        );
        assert_eq!(
            shown(Frame::Response(
                response
                    .clone()
                    .without("Upgrade")
                    .accept(Accept::Literal("x".into()))
            )),
            "the response \"101 Switching Protocols\", with `Sec-WebSocket-Accept: x`"
        );
        assert_eq!(
            shown(Frame::Response(response.clone().accept(Accept::Omitted))),
            "the response \"101 Switching Protocols\" with Upgrade: websocket, without `Sec-WebSocket-Accept`"
        );
        assert_eq!(
            shown(Frame::Response(response.accept(Accept::Omitted).deflate(
                vec![
                    Requested {
                        no_context_takeover: true,
                        max_window_bits: 9
                    },
                    Requested {
                        no_context_takeover: false,
                        max_window_bits: 0
                    },
                ]
            ))),
            "the response \"101 Switching Protocols\" with Upgrade: websocket, without `Sec-WebSocket-Accept`, accepting the first permessage-deflate offer that one of these applies to: (client_no_context_takeover true, client_max_window_bits 9) (client_no_context_takeover false, client_max_window_bits 0)"
        );
        assert_eq!(
            shown(Frame::compressed(opcode::TEXT, "a", 0)),
            "a text message \"a\", compressed"
        );
        assert_eq!(
            shown(Frame::compressed(opcode::BINARY, "a", 256)),
            "a binary message \"a\", compressed, in fragments of 256 bytes"
        );
        let frames = [
            Frame::text("a").fin(false).rsv(1).mask(Mask::Key([0; 4])),
            Frame::ping("").mask(Mask::Unmasked),
            Frame::close(1000, "a"),
            Frame::Request(Request::opening()),
            Frame::Response(Response::accepting()),
            Frame::Response(Response::accepting().accept(Accept::Omitted)),
            Frame::Response(Response::accepting().accept(Accept::Literal("x".into()))),
            Frame::Response(Response::accepting().deflate(vec![Requested {
                no_context_takeover: true,
                max_window_bits: 9,
            }])),
            Frame::compressed(opcode::TEXT, "a", 0),
            Frame::compressed(opcode::BINARY, "a", 3),
        ];
        for frame in &frames {
            crate::model::fails_at_every_write(&crate::model::AsDebug(frame));
        }
    }

    #[test]
    #[should_panic(expected = "only a WebSocket frame has frame fields")]
    fn refuses_frame_fields_for_a_head() {
        let _ = Frame::Request(Request::opening()).fin(false);
    }

    #[test]
    fn edits_heads() {
        let request = Request::opening()
            .method("POST")
            .version("HTTP/1.0")
            .repeated("Upgrade", "h2c")
            .field("upgrade", "websocket")
            .field("Origin", "http://example.com")
            .without("Host");
        assert_eq!(request.method, "POST");
        assert_eq!(request.version, "HTTP/1.0");
        let names: Vec<&str> = request
            .fields
            .iter()
            .map(|(name, _)| name.as_ref())
            .collect();
        assert_eq!(
            names,
            [
                "Upgrade",
                "Connection",
                "Sec-WebSocket-Key",
                "Sec-WebSocket-Version",
                "Origin"
            ]
        );
        assert_eq!(request.fields[0].1, "websocket");
        let response = Response::accepting()
            .status(200, "OK")
            .field("Upgrade", "h2c")
            .without("Connection")
            .accept(Accept::Omitted);
        assert_eq!((response.status, response.reason.as_ref()), (200, "OK"));
        assert_eq!(response.fields.len(), 1);
        assert_eq!(response.fields[0].1, "h2c");
        assert_eq!(response.accept, Accept::Omitted);
    }
}
