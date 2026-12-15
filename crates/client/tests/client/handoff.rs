// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A call writes its request body until the response head arrives, and the
//! driver writes the rest. The calling future's upload is dropped wherever it
//! is at that moment, and none of the body may be lost or repeated.
use super::{accept, head, peer, remainder, run_endpoint};
use base_http::{
    Method, Request,
    body::{self, BodyBuffer, BodyError, ReadableBody},
};
use base_http_client::{Endpoint, Options};
use base_http_fixtures::Latch;
use base_scheduler::Cancellation;
use std::{
    collections::VecDeque,
    io::{Read, Write},
};

/// The bytes of each read copied into the buffer's own buffer, before the
/// rest of the piece is given.
const COPIED: usize = 3000;

/// A request body of known length whose every read copies the start of a
/// piece into the buffer's own buffer and gives the rest, so the buffer holds
/// two segments and the upload writes them one at a time. Before its read at
/// `wait`, it waits for the latch.
struct Pieces {
    pieces: VecDeque<Vec<u8>>,
    read: usize,
    wait: Option<(usize, Latch)>,
    length: u64,
}

impl Pieces {
    fn new(pieces: &[Vec<u8>], wait: Option<(usize, Latch)>) -> Self {
        Self {
            pieces: pieces.iter().cloned().collect(),
            read: 0,
            wait,
            length: pieces.iter().map(|piece| piece.len() as u64).sum(),
        }
    }
}

impl ReadableBody for Pieces {
    type Error = BodyError;

    fn length(&self) -> Option<u64> {
        Some(self.length)
    }

    fn may_have_trailers(&self) -> bool {
        false
    }

    fn close(&mut self, _: Option<BodyError>) {
        self.pieces.clear();
    }

    async fn read(
        &mut self,
        buffer: &mut BodyBuffer,
        _limit: usize,
        cancellation: &Cancellation,
    ) -> Result<body::Read, BodyError> {
        if let Some((at, latch)) = &self.wait
            && *at == self.read
        {
            // The wait stays until it completes, so a dropped read repeats it.
            latch.wait(cancellation).await?;
            self.wait = None;
        }
        self.read += 1;
        let mut size = 0;
        if let Some(mut piece) = self.pieces.pop_front() {
            size = piece.len();
            let given = piece.split_off(COPIED.min(piece.len()));
            buffer.extend(&piece);
            if !given.is_empty() {
                buffer.give(given);
            }
        }
        Ok(if self.pieces.is_empty() {
            body::Read::last(size, None)
        } else {
            body::Read::more(size)
        })
    }
}

/// `count` pieces of `size` bytes, each distinct, so a lost or repeated
/// piece changes the upload.
fn pieces(count: usize, size: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| {
            // A block of prime length, so blocks do not align with pieces.
            let block: Vec<u8> = (0..4093)
                .map(|offset| (index * 31 + offset * 7) as u8)
                .collect();
            let mut piece = Vec::with_capacity(size + block.len());
            while piece.len() < size {
                piece.extend_from_slice(&block);
            }
            piece.truncate(size);
            piece
        })
        .collect()
}

/// Call with `body`, the peer sending the response head once it has read
/// `prefix` bytes of the upload, then check that the peer receives the whole
/// upload once, and that the connection is reused afterwards. The peer reads
/// no more, and the latch, if any, is not released, until the call has
/// returned, so the driver writes the rest.
fn hand_off(pieces: Vec<Vec<u8>>, wait: Option<usize>, prefix: usize) {
    let expected = pieces.concat();
    let latch = Latch::new();
    let body = Pieces::new(&pieces, wait.map(|at| (at, latch.clone())));
    let (returned, wait_returned) = std::sync::mpsc::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        let fields = head(&mut stream).to_ascii_lowercase();
        assert!(fields.contains(&format!("content-length: {}", expected.len())));
        let mut upload = vec![0; expected.len()];
        stream.read_exact(&mut upload[..prefix]).unwrap();
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        wait_returned
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        stream.read_exact(&mut upload[prefix..]).unwrap();
        assert!(upload == expected, "the upload lost or repeated data");
        assert!(head(&mut stream).starts_with("GET /next "));
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .unwrap();
        assert!(remainder(&mut stream).is_empty());
    });
    run_endpoint(
        Endpoint::new(address),
        Options::default(),
        async move |client| {
            let never = Cancellation::never();
            let response = client
                .call(Request::new(Method::POST, "/upload", body), &never)
                .await
                .unwrap();
            assert!(response.body.is_empty());
            drop(response);
            assert_eq!(
                client.pool_stats().uses,
                1,
                "the call returned with its upload unfinished"
            );
            latch.release();
            returned.send(()).unwrap();
            // The one connection is reused once the driver finishes the upload.
            let response = client
                .call(
                    Request::new(Method::GET, "/next", base_http::body::EmptyBody),
                    &never,
                )
                .await
                .unwrap();
            assert!(response.body.is_empty());
            assert_eq!(client.pool_stats().live, 1);
            client.begin_close();
        },
    );
    peer.join().unwrap();
}

#[test]
fn an_upload_handed_off_while_waiting_for_its_body_loses_nothing() {
    // The response head arrives while the upload waits for each read in turn,
    // after every earlier piece was sent.
    let pieces = pieces(5, COPIED + 5000);
    for wait in 0..pieces.len() {
        let prefix = pieces[..wait].iter().map(Vec::len).sum();
        hand_off(pieces.clone(), Some(wait), prefix);
    }
}

#[test]
fn an_upload_handed_off_while_writing_loses_nothing() {
    // The peer stops reading at points within the pieces and sends the
    // response head, so the upload is dropped with a write in progress,
    // holding data the transport has not taken. The upload is larger than
    // the socket buffers can hold, which Linux allows to grow to 32 MiB for
    // receiving and 4 MiB for sending.
    let size = 4 * 1024 * 1024;
    let pieces = pieces(12, size);
    for prefix in [
        0,
        1,
        COPIED - 1,
        COPIED,
        COPIED + 1,
        size + COPIED / 2,
        3 * size + 7,
    ] {
        hand_off(pieces.clone(), None, prefix);
    }
}
