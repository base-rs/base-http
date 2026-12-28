// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server scripted from the sans-I/O HTTP/2 connection, on a thread.
use base_buffer::StreamBuffer;
use base_http::Status;
use base_http_client::Options;
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_http2::{Connection, ErrorCode, Event, Role, frame::StreamId};
use std::{
    io::{ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    time::{Duration, Instant},
};

/// Client options speaking HTTP/2 over plain TCP, with prior knowledge.
pub fn options() -> Options {
    Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
            plaintext: Plaintext::Http2,
            require_alpn: false,
        },
        ..Default::default()
    }
}

/// One accepted connection, served by the sans-I/O server.
pub struct Origin {
    pub socket: TcpStream,
    pub connection: Connection,
    input: StreamBuffer,
    events: Vec<Event>,
}

impl Origin {
    pub fn accept(listener: &TcpListener, options: base_http2::Options) -> Self {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket.set_nodelay(true).unwrap();
        let mut origin = Self {
            socket,
            connection: Connection::new(Role::Server, options, Instant::now()),
            input: StreamBuffer::new(),
            events: Vec::new(),
        };
        origin.flush();
        origin
    }

    pub fn flush(&mut self) {
        let output = self.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        if !bytes.is_empty() {
            // A client that has closed may no longer read.
            let _ = self.socket.write_all(&bytes);
        }
    }

    // Read and process what arrives once; false at the end of input.
    pub fn read(&mut self) -> bool {
        let mut buffer = [0; 16 << 10];
        let size = match self.socket.read(&mut buffer) {
            Ok(size) => size,
            Err(error) if error.kind() == ErrorKind::ConnectionReset => 0,
            Err(error) => panic!("reading the client: {error}"),
        };
        if size == 0 {
            return false;
        }
        self.input.extend(&buffer[..size]);
        self.connection
            .receive(&mut self.input, Instant::now())
            .unwrap();
        while let Some(event) = self.connection.poll_event() {
            if let Event::Data { stream, data, .. } = &event {
                self.connection.release(*stream, data.len());
            }
            self.events.push(event);
        }
        self.flush();
        true
    }

    pub fn until(&mut self, done: impl Fn(&Self) -> bool) {
        while !done(self) {
            assert!(self.read(), "the client closed the connection");
        }
    }

    // Read until the client closes the connection.
    pub fn closed(&mut self) {
        while self.read() {}
    }

    pub fn requests(&self) -> Vec<StreamId> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::Request { stream, .. } => Some(*stream),
                _ => None,
            })
            .collect()
    }

    pub fn reset(&self, id: StreamId) -> Option<ErrorCode> {
        self.events.iter().find_map(|event| match event {
            Event::Reset { stream, code, .. } if *stream == id => Some(*code),
            _ => None,
        })
    }

    // Whether the client has sent GOAWAY.
    pub fn went_away(&self) -> bool {
        self.events
            .iter()
            .any(|event| matches!(event, Event::GoAway { .. }))
    }

    pub fn ended(&self, id: StreamId) -> bool {
        self.events.iter().any(|event| match event {
            Event::Request {
                stream,
                end_stream: true,
                ..
            }
            | Event::Data {
                stream,
                end_stream: true,
                ..
            }
            | Event::Trailers { stream, .. } => *stream == id,
            _ => false,
        })
    }

    pub fn path(&self, id: StreamId) -> String {
        self.events
            .iter()
            .find_map(|event| match event {
                Event::Request { stream, head, .. } if *stream == id => {
                    Some(head.path.as_ref().unwrap().as_str().to_owned())
                }
                _ => None,
            })
            .unwrap()
    }

    // Answer with `body`, ending the stream.
    pub fn respond(&mut self, id: StreamId, body: &[u8]) {
        let head = base_http::ResponseMetadata::new(Status::OK);
        self.connection
            .respond(id, &head, Some(body.len() as u64), body.is_empty())
            .unwrap();
        if !body.is_empty() {
            self.connection
                .send_data_exact(id, body.len(), true, |list, _| {
                    list.extend(body);
                    true
                })
                .unwrap();
        }
        self.flush();
    }

    // Answer each request with its path.
    pub fn echo_paths(&mut self, ids: &[StreamId]) {
        for &id in ids {
            let path = self.path(id);
            self.respond(id, path.as_bytes());
        }
    }

    // Answer with the head of a body of `length`, and its first `part`,
    // leaving the stream open.
    pub fn respond_partly(&mut self, id: StreamId, length: u64, part: &[u8]) {
        let head = base_http::ResponseMetadata::new(Status::OK);
        self.connection
            .respond(id, &head, Some(length), false)
            .unwrap();
        self.connection
            .send_data_exact(id, part.len(), false, |list, _| {
                list.extend(part);
                true
            })
            .unwrap();
        self.flush();
    }

    // Serve one request with its path, then read until the client closes.
    pub fn serve_once(listener: &TcpListener) {
        let mut origin = Self::accept(listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.closed();
    }
}
