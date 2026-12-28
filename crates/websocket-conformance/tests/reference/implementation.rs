// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A small RFC 6455 echo server and client over blocking TCP, written for the self-tests with framing of their own, so that the suite's model is checked against an implementation that shares none of its code; each fault makes it break one requirement. It negotiates permessage-deflate (RFC 7692) when offered or accepted, compressing with flate2 over zlib-rs, which shares no code with the suite's DEFLATE.

use base_http_websocket_conformance::model::{accept, base64, base64_decode};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

/// How the implementation breaks RFC 6455, if at all.
#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    /// As a server, serves only this request target, with its own address as `Host`, answering any other request with 404, as a server at a URL's path does.
    pub serves_at: Option<&'static str>,
    /// Never answers a ping.
    pub no_pong: bool,
    /// Answers only the last of the pings that arrive together.
    pub last_pong: bool,
    /// Fails the connection with 1000 rather than the code the failure calls for.
    pub normal_failure_code: bool,
    /// Leaves the TCP connection open after the closing handshake, for the client to close.
    pub keeps_connection: bool,
    /// Accepts frames with reserved bits set.
    pub ignores_reserved_bits: bool,
    /// Masks the frames it sends as a server, or does not mask them as a client.
    pub wrong_masking: bool,
    /// Never checks that text is UTF-8.
    pub no_utf8_check: bool,
    /// Checks text only once the message has ended.
    pub late_utf8_check: bool,
    /// Never echoes an uncompressed message.
    pub no_echo: bool,
    /// Echoes uncompressed messages only once nothing more has arrived, as the last-pong fault answers pings, so that a failure arriving with them comes first.
    pub echoes_when_drained: bool,
    /// Fails the connection with 1002 when an uncompressed text message ends, rather than echoing it.
    pub fails_on_text: bool,
    /// Closes the TCP connection on a close frame, without replying.
    pub drops_on_close: bool,
    /// Answers the opening handshake with the wrong accept value.
    pub wrong_accept: bool,
    /// Fails the connection by closing the TCP connection, without a close frame.
    pub drops_on_failure: bool,
    /// Accepts any opening handshake, and any response to its own.
    pub lax_handshake: bool,
    /// Selects the extension the client offers.
    pub selects_extension: bool,
    /// Never negotiates permessage-deflate: a server declines every offer, and a client offers none.
    pub declines_deflate: bool,
    /// As a server, accepts permessage-deflate without the parameters the offer requests.
    pub ignores_offer: bool,
    /// As a client, offers permessage-deflate without `client_max_window_bits`.
    pub offers_without_window: bool,
    /// As a client, offers permessage-deflate with an invalid parameter.
    pub invalid_offer: bool,
    /// As a client, offers permessage-deflate with a parameter RFC 7692 does not define, then validly.
    pub invalid_offer_first: bool,
    /// Compresses with context takeover, whatever the agreed parameters say.
    pub ignores_no_context_takeover: bool,
    /// Compresses with a window of 15 bits, whatever the agreed parameters say.
    pub ignores_window: bool,
    /// Sends a compressed echo in two frames, with RSV1 on both.
    pub rsv1_on_continuation: bool,
    /// Echoes messages uncompressed, which RFC 7692 allows.
    pub uncompressed_echoes: bool,
    /// Echoes a compressed message's compressed data, uncompressed.
    pub echoes_compressed_data: bool,
    /// Compresses a message without removing the flush's last 4 octets, `00 00 FF FF`.
    pub keeps_tail: bool,
}

/// The base-2 logarithm of the largest LZ77 sliding window.
const WINDOW: u8 = 15;

/// The end of a flush, which permessage-deflate removes from a message and appends before decompressing it.
const TAIL: [u8; 4] = [0, 0, 0xFF, 0xFF];

/// permessage-deflate on a connection, as negotiated.
struct Deflate {
    compress: Compress,
    decompress: Decompress,
    /// Whether this end resets its compressor after each message.
    reset: bool,
    /// Whether it leaves the flush's tail at the end of each message.
    keeps_tail: bool,
}

impl Deflate {
    /// Compresses with a window of `bits`, without context takeover when `reset`, and decompresses with a window of `peer`.
    fn new(bits: u8, reset: bool, peer: u8, faults: Faults) -> Self {
        let bits = if faults.ignores_window { WINDOW } else { bits };
        Self {
            compress: Compress::new_with_window_bits(Compression::default(), false, bits),
            decompress: Decompress::new_with_window_bits(false, peer),
            reset: reset && !faults.ignores_no_context_takeover,
            keeps_tail: faults.keeps_tail,
        }
    }

    fn compress(&mut self, payload: &[u8]) -> Vec<u8> {
        let mut output = Vec::with_capacity(payload.len() + 64);
        let start = self.compress.total_in();
        loop {
            let consumed = (self.compress.total_in() - start) as usize;
            output.reserve(payload.len() / 2 + 64);
            self.compress
                .compress_vec(&payload[consumed..], &mut output, FlushCompress::Sync)
                .unwrap();
            if (self.compress.total_in() - start) as usize == payload.len()
                && output.ends_with(&TAIL)
                && output.len() < output.capacity()
            {
                break;
            }
        }
        if !self.keeps_tail {
            output.truncate(output.len() - TAIL.len());
        }
        if self.reset {
            self.compress.reset();
        }
        output
    }

    /// Decompresses a message, or fails as zlib does with data that refers too far back.
    fn decompress(&mut self, payload: &[u8]) -> Option<Vec<u8>> {
        let mut input = payload.to_vec();
        input.extend_from_slice(&TAIL);
        let mut output = Vec::with_capacity(payload.len() * 4 + 64);
        let start = self.decompress.total_in();
        loop {
            let consumed = (self.decompress.total_in() - start) as usize;
            output.reserve(payload.len() * 4 + 64);
            let status = self
                .decompress
                .decompress_vec(&input[consumed..], &mut output, FlushDecompress::Sync)
                .ok()?;
            let done = (self.decompress.total_in() - start) as usize == input.len();
            if done && output.len() < output.capacity() || status == Status::StreamEnd {
                return Some(output);
            }
        }
    }
}

/// The permessage-deflate offers in `value`, each as its parameters with their values, unquoted.
fn deflate_offers(value: &str) -> Vec<Vec<(String, Option<String>)>> {
    value
        .split(',')
        .filter_map(|element| {
            let mut parts = element.split(';').map(str::trim);
            if !parts.next()?.eq_ignore_ascii_case("permessage-deflate") {
                return None;
            }
            Some(
                parts
                    .map(|parameter| match parameter.split_once('=') {
                        Some((name, value)) => (
                            name.trim().to_ascii_lowercase(),
                            Some(value.trim().trim_matches('"').to_owned()),
                        ),
                        None => (parameter.to_ascii_lowercase(), None),
                    })
                    .collect(),
            )
        })
        .collect()
}

/// A window's bits, from 9 to 15: zlib's raw DEFLATE has no window of 8 bits.
fn bits(value: Option<&String>) -> Option<u8> {
    let value = value?;
    let bits: u8 = value.parse().ok()?;
    (!value.starts_with('0') && (9..=WINDOW).contains(&bits)).then_some(bits)
}

/// A server's acceptance of the first offer it supports: its response's extension, and permessage-deflate as it agrees.
fn negotiate(value: &str, faults: Faults) -> Option<(String, Deflate)> {
    deflate_offers(value).into_iter().find_map(|offer| {
        let mut server_reset = false;
        let mut server_bits = None;
        let mut names = Vec::new();
        for (name, value) in &offer {
            if names.contains(name) {
                return None;
            }
            names.push(name.clone());
            match (name.as_str(), value) {
                ("server_no_context_takeover", None) => server_reset = true,
                ("server_max_window_bits", value) => server_bits = Some(bits(value.as_ref())?),
                ("client_no_context_takeover", None) => {}
                ("client_max_window_bits", None) => {}
                ("client_max_window_bits", value) => {
                    bits(value.as_ref())?;
                }
                _ => return None,
            }
        }
        let mut response = String::from("permessage-deflate");
        if !faults.ignores_offer {
            if server_reset {
                response.push_str("; server_no_context_takeover");
            }
            if let Some(bits) = server_bits {
                response.push_str(&format!("; server_max_window_bits={bits}"));
            }
        }
        let deflate = Deflate::new(server_bits.unwrap_or(WINDOW), server_reset, WINDOW, faults);
        Some((response, deflate))
    })
}

/// A client's permessage-deflate as a response accepting its offer agrees, or `None` when the response is not one it can follow.
fn agree(value: &str, faults: Faults) -> Option<Deflate> {
    let mut offers = deflate_offers(value);
    if offers.len() != 1 || value.split(',').count() != 1 {
        return None;
    }
    let (mut client_reset, mut client_bits, mut server_bits) = (false, WINDOW, WINDOW);
    for (name, value) in offers.remove(0) {
        match (name.as_str(), value) {
            ("server_no_context_takeover", None) => {}
            ("client_no_context_takeover", None) => client_reset = true,
            ("server_max_window_bits", value) => server_bits = bits(value.as_ref())?,
            ("client_max_window_bits", value) if !faults.offers_without_window => {
                client_bits = bits(value.as_ref())?;
            }
            _ => return None,
        }
    }
    Some(Deflate::new(client_bits, client_reset, server_bits, faults))
}

/// How a connection ends.
enum Failure {
    /// With this close code.
    Close(u16),
    /// With this close code, in reply to the peer's close.
    Reply(u16),
    /// The peer closed or the transport failed.
    Transport,
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Transport
    }
}

/// What carries a connection's bytes: TCP, or TLS over it.
pub trait Transport: Read + Write + Send {
    /// Closes the connection in both directions: over TLS, cleanly, with `close_notify`, so that the faults that drop a connection are for TCP.
    fn close(&mut self);
}

impl Transport for TcpStream {
    fn close(&mut self) {
        let _ = self.shutdown(Shutdown::Both);
    }
}

struct Connection {
    stream: Box<dyn Transport>,
    /// Whether this end is the server.
    server: bool,
    faults: Faults,
    input: Vec<u8>,
    deflate: Option<Deflate>,
}

struct Header {
    fin: bool,
    rsv: u8,
    opcode: u8,
    payload: Vec<u8>,
}

fn valid_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1011 | 3000..=4999)
}

impl Connection {
    fn fill(&mut self, size: usize) -> Result<(), Failure> {
        let mut buffer = [0; 64 * 1024];
        while self.input.len() < size {
            let read = self.stream.read(&mut buffer)?;
            if read == 0 {
                return Err(Failure::Transport);
            }
            self.input.extend_from_slice(&buffer[..read]);
        }
        Ok(())
    }

    fn take(&mut self, size: usize) -> Result<Vec<u8>, Failure> {
        self.fill(size)?;
        Ok(self.input.drain(..size).collect())
    }

    /// Reads the next frame, or the failure its header calls for.
    fn frame(&mut self) -> Result<Header, Failure> {
        let head = self.take(2)?;
        let (fin, rsv, opcode, masked) = (
            head[0] & 0x80 != 0,
            head[0] >> 4 & 7,
            head[0] & 0xF,
            head[1] & 0x80 != 0,
        );
        let length = match head[1] & 0x7F {
            126 => u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as usize,
            127 => u64::from_be_bytes(self.take(8)?.try_into().unwrap()) as usize,
            length => length as usize,
        };
        // A client's frames are masked, and a server's are not.
        if masked != self.server {
            return Err(Failure::Close(1002));
        }
        let key = if masked { self.take(4)? } else { vec![0; 4] };
        let mut payload = self.take(length)?;
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte ^= key[index % 4];
        }
        Ok(Header {
            fin,
            rsv,
            opcode,
            payload,
        })
    }

    /// Sends a message, compressed when permessage-deflate was negotiated.
    fn send_message(&mut self, opcode: u8, payload: &[u8]) -> io::Result<()> {
        let Some(deflate) = self
            .deflate
            .as_mut()
            .filter(|_| !self.faults.uncompressed_echoes)
        else {
            return self.send(opcode, payload);
        };
        let compressed = deflate.compress(payload);
        if self.faults.rsv1_on_continuation {
            let (first, second) = compressed.split_at(compressed.len() / 2);
            self.send_frame(false, 0x40 | opcode, first)?;
            return self.send_frame(true, 0x40, second);
        }
        self.send_frame(true, 0x40 | opcode, &compressed)
    }

    fn send(&mut self, opcode: u8, payload: &[u8]) -> io::Result<()> {
        self.send_frame(true, opcode, payload)
    }

    /// Sends a frame of `first`, its reserved bits and opcode.
    fn send_frame(&mut self, fin: bool, first: u8, payload: &[u8]) -> io::Result<()> {
        let mask = self.server == self.faults.wrong_masking;
        let mut frame = vec![u8::from(fin) << 7 | first];
        let bit = if mask { 0x80 } else { 0 };
        match payload.len() {
            length @ 0..=125 => frame.push(bit | length as u8),
            length @ 126..=0xFFFF => {
                frame.push(bit | 126);
                frame.extend_from_slice(&(length as u16).to_be_bytes());
            }
            length => {
                frame.push(bit | 127);
                frame.extend_from_slice(&(length as u64).to_be_bytes());
            }
        }
        let key = [0x12, 0x34, 0x56, 0x78];
        if mask {
            frame.extend_from_slice(&key);
        }
        let start = frame.len();
        frame.extend_from_slice(payload);
        if mask {
            for (index, byte) in frame[start..].iter_mut().enumerate() {
                *byte ^= key[index % 4];
            }
        }
        self.stream.write_all(&frame)
    }

    /// Echoes messages until the connection ends, returning the code it failed with, if it did.
    fn echo(&mut self) -> Result<(), Failure> {
        let mut message: Option<(u8, Vec<u8>)> = None;
        // Whether the message arriving is compressed.
        let mut compressed = false;
        let mut pings: Vec<Vec<u8>> = Vec::new();
        // With the drained-echo fault, the messages to echo once nothing more has arrived.
        let mut echoes: Vec<(u8, Vec<u8>)> = Vec::new();
        loop {
            // With the last-pong fault, pings that arrived together are answered once nothing more has arrived, only the last of them.
            if self.input.is_empty()
                && let Some(payload) = pings.pop()
            {
                pings.clear();
                self.send(0xA, &payload)?;
            }
            if self.input.is_empty() {
                for (opcode, payload) in std::mem::take(&mut echoes) {
                    self.send_message(opcode, &payload)?;
                }
            }
            let frame = self.frame()?;
            // RSV1 begins a compressed message, once permessage-deflate is negotiated.
            let deflated =
                self.deflate.is_some() && matches!(frame.opcode, 0x1 | 0x2) && message.is_none();
            let rsv = if deflated {
                frame.rsv & !0b100
            } else {
                frame.rsv
            };
            if rsv != 0 && !self.faults.ignores_reserved_bits {
                return Err(Failure::Close(1002));
            }
            if deflated {
                compressed = frame.rsv & 0b100 != 0;
            }
            match frame.opcode {
                // A close that is itself invalid has been received, and is answered.
                0x8 if !frame.fin || frame.payload.len() > 125 => return Err(Failure::Reply(1002)),
                0x9 | 0xA if !frame.fin || frame.payload.len() > 125 => {
                    return Err(Failure::Close(1002));
                }
                0x9 if self.faults.last_pong => pings.push(frame.payload),
                0x9 if !self.faults.no_pong => self.send(0xA, &frame.payload)?,
                0x9 | 0xA => {}
                0x8 => return self.closed(&frame.payload),
                0x1 | 0x2 if message.is_none() => message = Some((frame.opcode, frame.payload)),
                0x0 if message.is_some() => message
                    .as_mut()
                    .unwrap()
                    .1
                    .extend_from_slice(&frame.payload),
                _ => return Err(Failure::Close(1002)),
            }
            if frame.opcode > 0x2 {
                continue;
            }
            if compressed {
                // A compressed message is checked once decompressed.
                if frame.fin {
                    let (opcode, data) = message.take().unwrap();
                    let payload = if self.faults.echoes_compressed_data {
                        data
                    } else {
                        let deflate = self.deflate.as_mut().unwrap();
                        deflate.decompress(&data).ok_or(Failure::Close(1007))?
                    };
                    if opcode == 0x1 && std::str::from_utf8(&payload).is_err() {
                        return Err(Failure::Close(1007));
                    }
                    if self.faults.echoes_compressed_data {
                        self.send(opcode, &payload)?;
                    } else {
                        self.send_message(opcode, &payload)?;
                    }
                }
                continue;
            }
            let (opcode, payload) = message.as_ref().unwrap();
            if *opcode == 0x1 && !self.faults.no_utf8_check {
                match std::str::from_utf8(payload) {
                    Err(error) if error.error_len().is_some() && !self.faults.late_utf8_check => {
                        return Err(Failure::Close(1007));
                    }
                    Err(_) if frame.fin => return Err(Failure::Close(1007)),
                    _ => {}
                }
            }
            if frame.fin {
                let (opcode, payload) = message.take().unwrap();
                if self.faults.fails_on_text && opcode == 0x1 {
                    return Err(Failure::Close(1002));
                }
                if self.faults.echoes_when_drained {
                    echoes.push((opcode, payload));
                } else if !self.faults.no_echo {
                    self.send_message(opcode, &payload)?;
                }
            }
        }
    }

    /// Answers the peer's close.
    fn closed(&mut self, payload: &[u8]) -> Result<(), Failure> {
        if self.faults.drops_on_close {
            return Err(Failure::Transport);
        }
        match payload {
            [] => self.send(0x8, &[])?,
            [_] => return Err(Failure::Reply(1002)),
            [high, low, reason @ ..] => {
                let code = u16::from_be_bytes([*high, *low]);
                if !valid_code(code) {
                    return Err(Failure::Reply(1002));
                }
                if std::str::from_utf8(reason).is_err() {
                    return Err(Failure::Reply(1007));
                }
                self.send(0x8, &code.to_be_bytes())?;
            }
        }
        Ok(())
    }

    /// Runs the connection after its opening handshake, and closes it.
    fn run(mut self) {
        match self.echo() {
            Ok(()) => {}
            Err(Failure::Reply(code)) => {
                let code = if self.faults.normal_failure_code {
                    1000
                } else {
                    code
                };
                let _ = self.send(0x8, &code.to_be_bytes());
            }
            Err(Failure::Close(_)) if self.faults.drops_on_failure => {
                self.stream.close();
                return;
            }
            Err(Failure::Close(code)) => {
                let code = if self.faults.normal_failure_code {
                    1000
                } else {
                    code
                };
                if self.send(0x8, &code.to_be_bytes()).is_ok() {
                    // Waits for the peer's close, discarding what comes before it.
                    while let Ok(frame) = self.frame() {
                        if frame.opcode == 0x8 {
                            break;
                        }
                    }
                }
            }
            Err(Failure::Transport) => {
                self.stream.close();
                return;
            }
        }
        if self.server {
            if self.faults.keeps_connection {
                // Waits for the client to close.
                let _ = self.stream.read(&mut [0; 1]);
            }
        } else {
            // A client waits for the server to close first.
            let _ = self.stream.read(&mut [0; 1]);
        }
        self.stream.close();
    }
}

fn head(stream: &mut impl Read) -> io::Result<(String, Vec<u8>)> {
    let mut input = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        if let Some(end) = input.windows(4).position(|window| window == b"\r\n\r\n") {
            let rest = input.split_off(end + 4);
            return Ok((String::from_utf8_lossy(&input).into_owned(), rest));
        }
        let read = stream.read(&mut buffer)?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        input.extend_from_slice(&buffer[..read]);
    }
}

fn field<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (field, value) = line.split_once(':')?;
        field.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// Whether `head` has the field `name` with `token` among its comma-separated values, case-insensitively.
fn has_token(head: &str, name: &str, token: &str) -> bool {
    field(head, name).is_some_and(|value| {
        value
            .split(',')
            .any(|item| item.trim().eq_ignore_ascii_case(token))
    })
}

/// Makes a connection's transport of its TCP stream.
pub type Carry = fn(TcpStream) -> io::Result<Box<dyn Transport>>;

/// Serves one connection, at `address`, carried as `carry` says.
fn serve(stream: TcpStream, address: SocketAddr, faults: Faults, carry: Carry) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut stream = carry(stream)?;
    let (request, input) = head(&mut stream)?;
    if let Some(target) = faults.serves_at {
        let line = format!("GET {target} HTTP/1.1\r\n");
        let host = address.to_string();
        if !request.starts_with(&line) || field(&request, "Host") != Some(host.as_str()) {
            return stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
        }
    }
    let key = field(&request, "Sec-WebSocket-Key").unwrap_or_default();
    let valid = request.starts_with("GET ")
        && has_token(&request, "Upgrade", "websocket")
        && has_token(&request, "Connection", "upgrade")
        && base64_decode(key.as_bytes()).is_some_and(|nonce| nonce.len() == 16);
    let version = field(&request, "Sec-WebSocket-Version");
    if !faults.lax_handshake {
        if !valid || version.is_none() {
            return stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
        }
        if version != Some("13") {
            return stream.write_all(b"HTTP/1.1 426 Upgrade Required\r\nSec-WebSocket-Version: 13\r\nContent-Length: 0\r\n\r\n");
        }
    }
    let value = if faults.wrong_accept {
        base64(b"not the accept value")
    } else {
        accept(key.as_bytes())
    };
    let offered = field(&request, "Sec-WebSocket-Extensions");
    let negotiated = offered
        .filter(|_| !faults.declines_deflate)
        .and_then(|offered| negotiate(offered, faults));
    let (extension, deflate) = match (offered, negotiated) {
        (Some(offered), _) if faults.selects_extension => {
            (format!("Sec-WebSocket-Extensions: {offered}\r\n"), None)
        }
        (_, Some((response, deflate))) => (
            format!("Sec-WebSocket-Extensions: {response}\r\n"),
            Some(deflate),
        ),
        _ => (String::new(), None),
    };
    write!(
        stream,
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {value}\r\n{extension}\r\n"
    )?;
    Connection {
        stream,
        server: true,
        faults,
        input,
        deflate,
    }
    .run();
    Ok(())
}

/// A server listening on loopback, serving each connection on a thread of its own, until the process ends.
pub fn server(faults: Faults) -> SocketAddr {
    server_over(faults, |stream| Ok(Box::new(stream)))
}

/// A server as [`server`] is, each connection carried as `carry` makes it of its TCP stream, such as over TLS.
pub fn server_over(faults: Faults, carry: Carry) -> SocketAddr {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve(stream, address, faults, carry));
        }
    });
    address
}

/// A client: connects to `url`, completes the opening handshake, and echoes until the connection ends.
pub fn client(url: &str, faults: Faults) {
    let rest = url.strip_prefix("ws://").unwrap();
    let (authority, target) = rest.split_at(rest.find('/').unwrap());
    let Ok(mut stream) = TcpStream::connect(authority) else {
        return;
    };
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let key = base64(b"sixteen byte key");
    let offer = if faults.declines_deflate {
        ""
    } else if faults.invalid_offer {
        "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits=7\r\n"
    } else if faults.invalid_offer_first {
        "Sec-WebSocket-Extensions: permessage-deflate; x-unknown, permessage-deflate; client_max_window_bits\r\n"
    } else if faults.offers_without_window {
        "Sec-WebSocket-Extensions: permessage-deflate\r\n"
    } else {
        "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n"
    };
    let request = format!(
        "GET {target} HTTP/1.1\r\nHost: {authority}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n{offer}\r\n"
    );
    if stream.write_all(request.as_bytes()).is_err() {
        return;
    }
    let Ok((response, input)) = head(&mut stream) else {
        return;
    };
    // A response may accept the offer of permessage-deflate, and nothing else.
    let extension = field(&response, "Sec-WebSocket-Extensions");
    let deflate = extension.and_then(|value| agree(value, faults));
    let valid = response.starts_with("HTTP/1.1 101")
        && has_token(&response, "Upgrade", "websocket")
        && has_token(&response, "Connection", "upgrade")
        && field(&response, "Sec-WebSocket-Accept") == Some(accept(key.as_bytes()).as_str())
        && (extension.is_none() || deflate.is_some() && !faults.declines_deflate)
        && field(&response, "Sec-WebSocket-Protocol").is_none();
    if !valid && !faults.lax_handshake {
        // A client that finds the handshake invalid fails the connection.
        stream.close();
        return;
    }
    Connection {
        stream: Box::new(stream),
        server: false,
        faults,
        input,
        deflate,
    }
    .run();
}
