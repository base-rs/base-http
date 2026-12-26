// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Body reads into buffers: synchronous reads of buffered input, reads of
//! every size at every split of input, the connection buffer, and dropped
//! reads.

use crate::{
    observer,
    support::{Collected, Segments, is_invalid, output},
};
use base_endpoint::stream::ReadableStream;
use base_http::{
    Fields, Method, RequestMetadata, Response, Status,
    body::{BufferList, End, Read, ReadableBody},
};
use base_http1::{Error, Options, RequestReader, ResponseReader};
use base_scheduler::{Cancellation, OperationResult};
use futures_lite::future::{block_on, poll_once};
use std::{
    io,
    pin::pin,
    sync::{Arc, Mutex},
};

/// Delivers `bytes[..split]` in its first read, as input that arrives with
/// the head, then the rest in reads of at most `step` bytes, then ends.
/// Records the room each read offered.
struct Split {
    bytes: &'static [u8],
    split: Option<usize>,
    step: usize,
    offered: Arc<Mutex<Vec<usize>>>,
}

impl Split {
    fn new(bytes: &'static [u8], split: usize, step: usize) -> Self {
        Self {
            bytes,
            split: Some(split),
            step,
            offered: Arc::default(),
        }
    }
}

impl ReadableStream for Split {
    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        Ok(self.try_read_into(buffer)?)
    }
    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.offered.lock().unwrap().push(buffer.len());
        let limit = self.split.take().unwrap_or(self.step);
        let n = self.bytes.len().min(buffer.len()).min(limit);
        buffer[..n].copy_from_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        Ok(n)
    }
    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Read `body` to its end into `buffer`, at most `limit` bytes a read, where
// the buffer or the limit offers at most `room` bytes a read, first taking
// buffered input synchronously when `try_first` is set, as the response
// writer does. Every read must add what it reports, within the room, or end
// the body; a synchronous read that reports nothing must change nothing.
async fn read_checked<B: ReadableBody<Error = Error>>(
    body: &mut B,
    buffer: &mut BufferList,
    room: usize,
    limit: usize,
    try_first: bool,
) -> Result<Collected, Error> {
    let mut collected = Collected::default();
    loop {
        let tried = match try_first {
            true => body.try_read(buffer, limit)?,
            false => None,
        };
        if try_first && tried.is_none() {
            assert!(buffer.is_empty(), "{buffer:?}");
        }
        let next = match tried {
            Some(next) => next,
            None => body.read(buffer, limit, &Cancellation::never()).await?,
        };
        let length = buffer.len();
        assert_eq!(length, next.size, "a read added other than it reported");
        assert!(
            length <= room,
            "a read added {length} bytes to room for {room}"
        );
        assert!(length != 0 || next.is_end(), "a read added nothing");
        if length != 0 {
            collected.reads += 1;
        }
        collected.data.extend_from_slice(buffer.make_contiguous());
        buffer.advance(length);
        if let Some(trailers) = next.end.map(End::into_trailers) {
            collected.trailers = trailers;
            return Ok(collected);
        }
    }
}

// One read of `for_every_read`: the input, a buffer, the limit of each read,
// which with the buffer offers `room` bytes a read, whether to try buffered
// input first, and how many bytes after the head arrived with it.
struct Case<'a> {
    input: Split,
    buffer: &'a mut BufferList,
    room: usize,
    limit: usize,
    try_first: bool,
    buffered: usize,
}

// Run `read` for every split of `bytes` after its first `head` bytes, with
// later input arriving a byte at a time, a few at a time and all at once,
// into buffers of every read size, and with every limit, up to `largest`, trying
// buffered input first and not.
fn for_every_read(bytes: &'static [u8], head: usize, largest: usize, read: impl Fn(Case<'_>)) {
    for split in head..=bytes.len() {
        for step in [1, 7, usize::MAX] {
            for room in 1..=largest {
                for try_first in [false, true] {
                    read(Case {
                        input: Split::new(bytes, split, step),
                        buffer: &mut BufferList::with_read_size(room),
                        room,
                        limit: usize::MAX,
                        try_first,
                        buffered: split - head,
                    });
                    read(Case {
                        input: Split::new(bytes, split, step),
                        buffer: &mut BufferList::new(),
                        room,
                        limit: room,
                        try_first,
                        buffered: split - head,
                    });
                }
            }
        }
    }
}

const NEXT: &[u8] = b"GET /next HTTP/1.1\r\nHost: x\r\n\r\n";

// Read a request body, then the pipelined request after it, which no read may
// have taken into the buffer.
fn read_request_body(case: Case<'_>) -> Collected {
    let Case {
        input,
        buffer,
        room,
        limit,
        try_first,
        ..
    } = case;
    let mut input = RequestReader::new(input, Options::default()).unwrap();
    block_on(async {
        let never = Cancellation::never();
        let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
        let collected = read_checked(&mut request.body, buffer, room, limit, try_first)
            .await
            .unwrap();
        assert!(exchange.is_complete());
        drop(request);
        assert!(input.is_reusable());
        let (next, _) = input.read_request(&never).await.unwrap().unwrap();
        assert_eq!(next.path.as_deref(), Some("/next"));
        collected
    })
}

#[test]
fn fixed_bodies_read_into_buffers_of_every_size_at_every_split() {
    const HEAD: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 11\r\n\r\n";
    const MESSAGE: &[u8] =
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 11\r\n\r\nhello worldGET /next HTTP/1.1\r\nHost: x\r\n\r\n";
    assert!(MESSAGE.ends_with(NEXT));
    for_every_read(MESSAGE, HEAD.len(), 12, |case| {
        let (room, buffered) = (case.room, case.buffered);
        let collected = read_request_body(case);
        assert_eq!(collected.data, b"hello world", "room {room}");
        assert!(collected.trailers.is_none());
        // With the body buffered, every read fills the buffer, and the last
        // data's read ends the body.
        if buffered >= 11 {
            assert_eq!(collected.reads, 11usize.div_ceil(room), "room {room}");
        }
    });
}

#[test]
fn chunked_bodies_with_extensions_and_trailers_read_into_buffers_of_every_size_at_every_split() {
    const HEAD: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n";
    const MESSAGE: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5;a=b\r\nhello\r\n1\r\n \r\n5 ; q=\"x;y\"\r\nworld\r\n0;end\r\nX-Tail: 1\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\n\r\n";
    assert!(MESSAGE.ends_with(NEXT));
    for_every_read(MESSAGE, HEAD.len(), 12, |case| {
        let room = case.room;
        let collected = read_request_body(case);
        assert_eq!(collected.data, b"hello world", "room {room}");
        let trailers = collected.trailers.expect("the trailer section");
        let [trailer] = trailers.pairs() else {
            panic!("unexpected trailers: {trailers:?}");
        };
        assert_eq!((trailer.name(), trailer.value()), ("X-Tail", &b"1"[..]));
    });
}

// Read a response body to the end of its input.
fn read_response_body(request: &RequestMetadata, case: Case<'_>) -> Collected {
    let Case {
        input,
        buffer,
        room,
        limit,
        try_first,
        ..
    } = case;
    let mut input = ResponseReader::new(input, Options::default()).unwrap();
    block_on(async {
        let mut response = input
            .read_response(request, &mut observer(), &Cancellation::never())
            .await
            .unwrap();
        read_checked(&mut response.body, buffer, room, limit, try_first)
            .await
            .unwrap()
    })
}

#[test]
fn close_delimited_bodies_read_into_buffers_of_every_size_at_every_split() {
    const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\n\r\n";
    const MESSAGE: &[u8] = b"HTTP/1.1 200 OK\r\n\r\nhello world";
    let get = RequestMetadata::new(Method::GET);
    for_every_read(MESSAGE, HEAD.len(), 12, |case| {
        let room = case.room;
        let collected = read_response_body(&get, case);
        assert_eq!(collected.data, b"hello world", "room {room}");
        assert!(collected.trailers.is_none());
    });
}

#[test]
fn raw_tunnel_input_reads_into_buffers_of_every_size_at_every_split() {
    const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\n\r\n";
    // A tunnel's input is not HTTP, however much it looks like it.
    const MESSAGE: &[u8] = b"HTTP/1.1 200 OK\r\n\r\nraw 0\r\n\r\nGET / HTTP/1.1\r\n\r\n";
    let mut connect = RequestMetadata::new(Method::CONNECT);
    connect.authority = Some("example:443".into());
    for_every_read(MESSAGE, HEAD.len(), 12, |case| {
        let room = case.room;
        let collected = read_response_body(&connect, case);
        assert_eq!(collected.data, &MESSAGE[HEAD.len()..], "room {room}");
        assert!(collected.trailers.is_none());
    });

    // A server's CONNECT request body becomes raw input once its response
    // switches the connection.
    const REQUEST: &[u8] = b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\n";
    const TUNNEL: &[u8] = b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\nraw 0\r\n\r\nGET / HTTP/1.1\r\n\r\n";
    for_every_read(TUNNEL, REQUEST.len(), 12, |case| {
        let Case {
            input,
            buffer,
            room,
            limit,
            try_first,
            ..
        } = case;
        let mut input = RequestReader::new(input, Options::default()).unwrap();
        block_on(async {
            let never = Cancellation::never();
            let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
            let (mut output, _) = output();
            output
                .write_response(&exchange, &mut Response::empty(Status::OK), &never)
                .await
                .unwrap();
            assert!(exchange.is_tunnel());
            let collected = read_checked(&mut request.body, buffer, room, limit, try_first)
                .await
                .unwrap();
            assert_eq!(collected.data, &TUNNEL[REQUEST.len()..], "room {room}");
        });
    });
}

// Reads into a buffer that offers at least the connection's read size, with no
// input buffered, take the transport's data straight into the buffer, never
// past the body; smaller reads go through the connection's buffer, which
// reads what follows too.
#[test]
fn small_reads_go_through_the_connection_buffer_and_large_ones_into_the_buffer() {
    const HEAD: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 40000\r\n\r\n";
    let mut message = HEAD.to_vec();
    message.extend((0..40000).map(|i| (i % 251) as u8));
    message.extend_from_slice(NEXT);
    let message: &'static [u8] = message.leak();
    let body = &message[HEAD.len()..HEAD.len() + 40000];
    let read_size = Options::default().read_size;

    for (room, expected) in [
        // Reads of at least the read size are direct, and take the body to
        // its end, after which the next request is read into the buffer.
        (20000, vec![read_size, 20000, 20000, read_size]),
        // A buffer larger than the body reads exactly the body.
        (65536, vec![read_size, 40000, read_size]),
        // A read just under the read size, and every later one, is served
        // from the buffer's reads.
        (
            read_size - 1,
            vec![read_size, read_size, read_size, read_size],
        ),
    ] {
        let input = Split::new(message, HEAD.len(), usize::MAX);
        let offered = input.offered.clone();
        let mut input = RequestReader::new(input, Options::default()).unwrap();
        block_on(async {
            let never = Cancellation::never();
            let (mut request, _) = input.read_request(&never).await.unwrap().unwrap();
            let mut buffer = BufferList::with_read_size(room);
            let collected = read_checked(&mut request.body, &mut buffer, room, usize::MAX, true)
                .await
                .unwrap();
            assert_eq!(collected.data, body, "room {room}");
            drop(request);
            let (next, _) = input.read_request(&never).await.unwrap().unwrap();
            assert_eq!(next.path.as_deref(), Some("/next"));
        });
        assert_eq!(*offered.lock().unwrap(), expected, "room {room}");
    }

    // A direct read that finds the input ended reports the body truncated.
    let mut input =
        RequestReader::new(Split::new(HEAD, HEAD.len(), 1), Options::default()).unwrap();
    block_on(async {
        let never = Cancellation::never();
        let (mut request, _) = input.read_request(&never).await.unwrap().unwrap();
        assert!(matches!(
            request
                .body
                .read(&mut BufferList::new(), usize::MAX, &never)
                .await,
            Err(Error::Truncated)
        ));
    });
    assert!(input.has_ended());
    assert!(input.is_poisoned());
}

const CHUNKED: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n";

// Input whose head arrives with `parts` in one read, so that they are
// buffered, followed by segments as the test pushes them.
fn segmented(parts: &[&[u8]], options: Options) -> (RequestReader<Segments>, Segments) {
    let segments = Segments::default();
    segments.push(parts.concat().leak());
    (
        RequestReader::new(segments.clone(), options).unwrap(),
        segments,
    )
}

// Read synchronously, asserting what the read added and whether it ended the
// body, and returning the trailers it ended with.
fn try_read_expecting<B: ReadableBody<Error = Error>>(
    body: &mut B,
    buffer: &mut BufferList,
    expected: Option<(&[u8], bool)>,
) -> Option<Fields> {
    try_read_expecting_at(body, buffer, usize::MAX, expected)
}

// Read synchronously at most `limit` bytes, as `try_read_expecting` does.
fn try_read_expecting_at<B: ReadableBody<Error = Error>>(
    body: &mut B,
    buffer: &mut BufferList,
    limit: usize,
    expected: Option<(&[u8], bool)>,
) -> Option<Fields> {
    let before = buffer.len();
    let next = body.try_read(buffer, limit).unwrap();
    match expected {
        Some((data, end)) => {
            let next = next.unwrap_or_else(|| panic!("expected {data:?}"));
            assert_eq!(&buffer.make_contiguous()[before..], data);
            assert_eq!(next.size, data.len());
            assert_eq!(next.is_end(), end);
            let n = buffer.len();
            buffer.advance(n);
            next.end.and_then(End::into_trailers)
        }
        None => {
            assert!(next.is_none(), "{next:?}");
            assert_eq!(buffer.len(), before);
            None
        }
    }
}

// Poll a read once, dropping it if it waits.
async fn read_once<B: ReadableBody<Error = Error>>(
    body: &mut B,
    buffer: &mut BufferList,
) -> Option<Result<Read, Error>> {
    poll_once(pin!(body.read(buffer, usize::MAX, &Cancellation::never()))).await
}

const FIXED: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 8\r\n\r\n";

#[test]
fn fixed_input_is_read_synchronously_only_while_buffered() {
    // Without buffered input, nothing is read synchronously.
    let (mut input, segments) = segmented(&[FIXED], Options::default());
    block_on(async {
        let (mut request, exchange) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::new();
        try_read_expecting(&mut request.body, &mut buffer, None);
        // Buffered input is read synchronously, up to what is buffered.
        assert!(read_once(&mut request.body, &mut buffer).await.is_none());
        segments.push(b"abc");
        assert!(matches!(
            read_once(&mut request.body, &mut buffer).await,
            Some(Ok(Read { size: 3, end: None }))
        ));
        assert_eq!(buffer.front().unwrap_or_default(), b"abc");
        buffer.advance(3);
        try_read_expecting(&mut request.body, &mut buffer, None);
        assert!(!exchange.is_complete());
        segments.push(b"defgh");
        let next = request
            .body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!(
            (buffer.front().unwrap_or_default(), next),
            (&b"defgh"[..], Read::last(5, None))
        );
        assert!(exchange.is_complete());
    });
    assert!(input.is_reusable());

    // The body and the next request arrive with the head.
    let (mut input, _) = segmented(&[FIXED, b"abcdefgh", NEXT], Options::default());
    block_on(async {
        let (mut request, exchange) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::with_read_size(3);
        try_read_expecting(&mut request.body, &mut buffer, Some((b"abc", false)));
        try_read_expecting(&mut request.body, &mut buffer, Some((b"def", false)));
        // The last data's read ends the body, and never takes the next request.
        try_read_expecting(&mut request.body, &mut buffer, Some((b"gh", true)));
        assert!(exchange.is_complete());
        // After the end, a synchronous read ends the body again, adding nothing.
        try_read_expecting(&mut request.body, &mut buffer, Some((b"", true)));
        let next = request
            .body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        assert!(buffer.is_empty() && next == Read::ended());
    });
    let (next, _) = block_on(input.read_request(&Cancellation::never()))
        .unwrap()
        .unwrap();
    assert_eq!(next.path.as_deref(), Some("/next"));
}

// A chunked body whose head arrives with `buffered`: each synchronous read
// adds what `synchronous` lists, or nothing; then `rest` arrives, and reads
// resume where the synchronous ones stopped, adding `resumed` and ending with
// an `X-Tail` trailer.
fn resume_after_synchronous_reads(
    buffered: &[u8],
    synchronous: &[Option<&[u8]>],
    rest: &'static [u8],
    resumed: &[u8],
) {
    let (mut input, segments) = segmented(&[CHUNKED, buffered], Options::default());
    block_on(async {
        let never = Cancellation::never();
        let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
        let mut buffer = BufferList::new();
        for expected in synchronous {
            try_read_expecting(
                &mut request.body,
                &mut buffer,
                expected.map(|data| (data, false)),
            );
        }
        assert!(!exchange.is_complete());
        // A read waits for the rest, and a dropped read loses nothing.
        assert!(read_once(&mut request.body, &mut buffer).await.is_none());
        assert!(buffer.is_empty());
        segments.push(rest);
        let collected =
            crate::support::collect_into(&mut request.body, &mut buffer, usize::MAX, &never)
                .await
                .unwrap();
        assert_eq!(collected.data, resumed, "{buffered:?}");
        let trailers = collected.trailers.expect("the trailer section");
        assert_eq!(trailers.values("x-tail").next(), Some(&b"1"[..]));
        assert!(exchange.is_complete());
        drop(request);
        let (next, _) = input.read_request(&never).await.unwrap().unwrap();
        assert_eq!(next.path.as_deref(), Some("/next"));
    });
}

#[test]
fn chunk_boundaries_are_parsed_synchronously_only_when_buffered_whole() {
    const TAIL: &[u8] = b"\r\n0\r\nX-Tail: 1\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\n\r\n";
    let rest = |data: &[u8]| -> &'static [u8] { [data, TAIL].concat().leak() };
    // Nothing buffered.
    resume_after_synchronous_reads(b"", &[None], rest(b"3\r\nabc"), b"abc");
    // A partial size line.
    resume_after_synchronous_reads(b"3;a", &[None, None], rest(b"=b\r\nabc"), b"abc");
    // A whole size line, then part of the data.
    resume_after_synchronous_reads(b"3;a=b\r\nab", &[Some(b"ab"), None], rest(b"c"), b"c");
    // A whole chunk, then a partial delimiter.
    resume_after_synchronous_reads(
        b"3\r\nabc\r",
        &[Some(b"abc"), None],
        rest(b"\n2\r\nde"),
        b"de",
    );
    // A delimiter, then a partial size line: the waiting path resumes after
    // the delimiter the synchronous path consumed.
    resume_after_synchronous_reads(
        b"3\r\nabc\r\n2",
        &[Some(b"abc"), None],
        rest(b"\r\nde"),
        b"de",
    );
    // A delimiter and a whole size line, then nothing of its data.
    resume_after_synchronous_reads(
        b"3\r\nabc\r\n2\r\n",
        &[Some(b"abc"), None],
        rest(b"de"),
        b"de",
    );
    // A partial last-chunk line.
    resume_after_synchronous_reads(
        b"3\r\nabc\r\n0",
        &[Some(b"abc"), None],
        b"\r\nX-Tail: 1\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\n\r\n",
        b"",
    );
    // The last chunk and an unterminated trailer section: the waiting path
    // reads the trailer section after the last-chunk line the synchronous
    // path consumed.
    for trailers in [&b""[..], b"X-Tail: 1", b"X-Tail: 1\r\n", b"X-Tail: 1\r\n\r"] {
        let buffered: &[u8] = [&b"3\r\nabc\r\n0;end\r\n"[..], trailers].concat().leak();
        let full = b"X-Tail: 1\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\n\r\n";
        resume_after_synchronous_reads(
            buffered,
            &[Some(b"abc"), None, None],
            &full[trailers.len()..],
            b"",
        );
    }

    // Every boundary buffered whole is parsed synchronously, through the end
    // of the trailer section, and the next request is left buffered.
    let (mut input, _) = segmented(
        &[
            CHUNKED,
            b"2\r\nab\r\n1;x=\"q\"\r\nc\r\n0\r\nX-Tail: 2\r\n\r\n",
            NEXT,
        ],
        Options::default(),
    );
    block_on(async {
        let (mut request, exchange) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::new();
        try_read_expecting(&mut request.body, &mut buffer, Some((b"ab", false)));
        try_read_expecting(&mut request.body, &mut buffer, Some((b"c", false)));
        let trailers = try_read_expecting(&mut request.body, &mut buffer, Some((b"", true)))
            .expect("the trailer section");
        assert_eq!(trailers.values("x-tail").next(), Some(&b"2"[..]));
        assert!(exchange.is_complete());
    });
    let (next, _) = block_on(input.read_request(&Cancellation::never()))
        .unwrap()
        .unwrap();
    assert_eq!(next.path.as_deref(), Some("/next"));

    // An empty trailer section, buffered.
    let (mut input, _) = segmented(&[CHUNKED, b"0\r\n\r\n"], Options::default());
    block_on(async {
        let (mut request, _) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::new();
        let trailers = try_read_expecting(&mut request.body, &mut buffer, Some((b"", true)));
        assert!(trailers.is_some_and(|trailers| trailers.is_empty()));
    });
    assert!(input.is_reusable());
}

#[test]
fn chunk_boundary_errors_found_synchronously_poison_the_input() {
    let line_limit = Options {
        chunk_line_length_limit: 4,
        ..Options::default()
    };
    // The head's two fields fit, but three trailer fields do not.
    let field_limit = Options {
        field_count_limit: 2,
        ..Options::default()
    };
    // Each error's description, as found synchronously.
    for (body, options, data, expected) in [
        (
            &b"1\r\naXY"[..],
            Options::default(),
            &b"a"[..],
            "missing chunk delimiter",
        ),
        (b"1;ab\r\n", line_limit, b"", "line length"),
        (b"zz\r\n", Options::default(), b"", "invalid chunk size"),
        (
            b"1;\r\n",
            Options::default(),
            b"",
            "missing chunk extension name",
        ),
        (
            b"0\r\nbad\r\n\r\n",
            Options::default(),
            b"",
            "invalid field name",
        ),
        (
            b"0\r\na: 1\r\nb: 2\r\nc: 3\r\n\r\n",
            field_limit,
            b"",
            "trailer count",
        ),
        // A field that may not be a trailer.
        (
            b"0\r\ncontent-length: 1\r\n\r\n",
            Options::default(),
            b"",
            "content-length",
        ),
    ] {
        // Found synchronously, and by the waiting path, which reads input
        // already buffered the same way.
        for synchronous in [true, false] {
            let (mut input, _) = segmented(&[CHUNKED, body], options.clone());
            block_on(async {
                let never = Cancellation::never();
                let (mut request, _) = input.read_request(&never).await.unwrap().unwrap();
                let mut buffer = BufferList::new();
                let error = if synchronous {
                    if !data.is_empty() {
                        try_read_expecting(&mut request.body, &mut buffer, Some((data, false)));
                    }
                    request.body.try_read(&mut buffer, usize::MAX).unwrap_err()
                } else {
                    if !data.is_empty() {
                        let next = request
                            .body
                            .read(&mut buffer, usize::MAX, &never)
                            .await
                            .unwrap();
                        assert_eq!(
                            (buffer.front().unwrap_or_default(), next),
                            (data, Read::more(data.len()))
                        );
                        buffer.advance(data.len());
                    }
                    request
                        .body
                        .read(&mut buffer, usize::MAX, &never)
                        .await
                        .unwrap_err()
                };
                // A forbidden trailer field is reported as its source.
                let source = std::error::Error::source(&error).map(ToString::to_string);
                let description = format!("{error}: {}", source.unwrap_or_default());
                assert!(description.contains(expected), "{body:?}: {description}");
                assert!(buffer.is_empty());
                assert!(is_invalid(
                    request.body.try_read(&mut buffer, usize::MAX),
                    "previous body read failed"
                ));
                assert!(is_invalid(
                    request.body.read(&mut buffer, usize::MAX, &never).await,
                    "previous body read failed"
                ));
            });
            assert!(input.is_poisoned(), "{body:?}");
            assert!(!input.is_reusable());
        }
    }
}

// Echoing a request body, the response writer takes input already buffered
// synchronously, and reports a failed synchronous read as the body's error.
#[test]
fn an_echoed_body_is_read_synchronously_while_buffered() {
    let (mut input, segments) = segmented(&[CHUNKED, b"5\r\nhello\r\n"], Options::default());
    block_on(async {
        let never = Cancellation::never();
        let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
        segments.push(b"1\r\n!\r\n0\r\nX-Tail: 1\r\n\r\n");
        let (mut output, bytes) = output();
        let mut response = Response::new(Status::OK, &mut request.body);
        assert!(
            output
                .write_response(&exchange, &mut response, &never)
                .await
                .unwrap()
        );
        assert_eq!(
            *bytes.lock().unwrap(),
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n1\r\n!\r\n0\r\nX-Tail: 1\r\n\r\n"
        );
    });
    assert!(input.is_reusable());

    let (mut input, _) = segmented(&[CHUNKED, b"5\r\nhello\r\nzz\r\n"], Options::default());
    block_on(async {
        let never = Cancellation::never();
        let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
        let (mut output, _) = output();
        let mut response = Response::new(Status::OK, &mut request.body);
        let error = output
            .write_response(&exchange, &mut response, &never)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::Body(source) if source.to_string().contains("invalid chunk size")),
            "{error:?}"
        );
        assert!(!output.is_usable());
    });
    assert!(input.is_poisoned());
}

#[test]
fn a_buffer_limited_to_no_read_takes_nothing() {
    for (head, body) in [
        (
            &b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n"[..],
            &b"hello"[..],
        ),
        (CHUNKED, b"5\r\nhello\r\n0\r\n\r\n"),
    ] {
        let (mut input, _) = segmented(&[head, body], Options::default());
        block_on(async {
            let (mut request, _) = input
                .read_request(&Cancellation::never())
                .await
                .unwrap()
                .unwrap();
            let mut buffer = BufferList::with_read_size(3);
            try_read_expecting(&mut request.body, &mut buffer, Some((b"hel", false)));
            buffer.extend(b"xyz");
            // At a limit of 0, a try reads nothing, and a read returns at
            // once, adding nothing and not ending the body.
            try_read_expecting_at(&mut request.body, &mut buffer, 0, None);
            let next = request
                .body
                .read(&mut buffer, 0, &Cancellation::never())
                .await
                .unwrap();
            assert_eq!(
                (buffer.front().unwrap_or_default(), next),
                (&b"xyz"[..], Read::more(0))
            );
            // Given data the buffer holds changes nothing.
            buffer.advance(3);
            buffer.give(b"given".to_vec());
            try_read_expecting_at(&mut request.body, &mut buffer, 0, None);
            let next = request
                .body
                .read(&mut buffer, 0, &Cancellation::never())
                .await
                .unwrap();
            assert_eq!(
                (buffer.front().unwrap_or_default(), next),
                (&b"given"[..], Read::more(0))
            );
            buffer.advance(5);
            let mut rest = Vec::new();
            loop {
                let next = request
                    .body
                    .read(&mut buffer, usize::MAX, &Cancellation::never())
                    .await
                    .unwrap();
                rest.extend_from_slice(buffer.front().unwrap_or_default());
                let n = buffer.len();
                buffer.advance(n);
                if next.is_end() {
                    break;
                }
            }
            assert_eq!(rest, b"lo");
        });
        assert!(input.is_reusable());
    }

    // Raw input, at the end of a chunk's size line, too.
    let mut connect = RequestMetadata::new(Method::CONNECT);
    connect.authority = Some("example:443".into());
    let mut input = ResponseReader::new(
        crate::support::input(b"HTTP/1.1 200 OK\r\n\r\nraw", usize::MAX),
        Options::default(),
    )
    .unwrap();
    block_on(async {
        let mut response = input
            .read_response(&connect, &mut observer(), &Cancellation::never())
            .await
            .unwrap();
        let mut buffer = BufferList::with_read_size(2);
        try_read_expecting(&mut response.body, &mut buffer, Some((b"ra", false)));
        buffer.extend(b"..");
        try_read_expecting_at(&mut response.body, &mut buffer, 0, None);
        let next = response
            .body
            .read(&mut buffer, 0, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!(
            (buffer.front().unwrap_or_default(), next),
            (&b".."[..], Read::more(0))
        );
    });
}

#[test]
fn raw_input_is_read_synchronously_only_while_buffered() {
    let get = RequestMetadata::new(Method::GET);
    let mut input = ResponseReader::new(
        crate::support::input(b"HTTP/1.1 200 OK\r\n\r\nhello", usize::MAX),
        Options::default(),
    )
    .unwrap();
    block_on(async {
        let mut response = input
            .read_response(&get, &mut observer(), &Cancellation::never())
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        // Only the input's end ends the body, which takes a read.
        try_read_expecting(&mut response.body, &mut buffer, Some((b"hello", false)));
        try_read_expecting(&mut response.body, &mut buffer, None);
        let next = response
            .body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        assert!(buffer.is_empty() && next == Read::ended());
        try_read_expecting(&mut response.body, &mut buffer, Some((b"", true)));
    });

    // A server's CONNECT body takes no input synchronously until a read
    // switches it to raw input.
    let (mut input, _) = segmented(
        &[b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\nraw more"],
        Options::default(),
    );
    block_on(async {
        let never = Cancellation::never();
        let (mut request, exchange) = input.read_request(&never).await.unwrap().unwrap();
        let mut buffer = BufferList::with_read_size(3);
        try_read_expecting(&mut request.body, &mut buffer, Some((b"", true)));
        let (mut output, _) = output();
        output
            .write_response(&exchange, &mut Response::empty(Status::OK), &never)
            .await
            .unwrap();
        try_read_expecting(&mut request.body, &mut buffer, None);
        let next = request
            .body
            .read(&mut buffer, usize::MAX, &never)
            .await
            .unwrap();
        assert_eq!(
            (buffer.front().unwrap_or_default(), next),
            (&b"raw"[..], Read::more(3))
        );
        buffer.advance(3);
        try_read_expecting(&mut request.body, &mut buffer, Some((b" mo", false)));
        try_read_expecting(&mut request.body, &mut buffer, Some((b"re", false)));
        try_read_expecting(&mut request.body, &mut buffer, None);
    });
}

// A 205 response has no content, so content that arrives anyway is an error,
// found synchronously or not, which poisons the input.
#[test]
fn content_on_a_205_is_refused_synchronously_or_not() {
    let get = RequestMetadata::new(Method::GET);
    for try_first in [true, false] {
        let mut input = ResponseReader::new(
            crate::support::input(
                b"HTTP/1.1 205 Reset Content\r\nContent-Length: 2\r\n\r\nhi",
                usize::MAX,
            ),
            Options::default(),
        )
        .unwrap();
        block_on(async {
            let mut response = input
                .read_response(&get, &mut observer(), &Cancellation::never())
                .await
                .unwrap();
            let mut buffer = BufferList::new();
            let result = if try_first {
                response.body.try_read(&mut buffer, usize::MAX).map(|_| ())
            } else {
                response
                    .body
                    .read(&mut buffer, usize::MAX, &Cancellation::never())
                    .await
                    .map(|_| ())
            };
            assert!(is_invalid(result, "content on 205"), "{try_first}");
            assert!(buffer.is_empty());
            assert!(is_invalid(
                response.body.try_read(&mut buffer, usize::MAX),
                "previous body read failed"
            ));
        });
        assert!(!input.is_reusable());
    }

    // Without content, a 205 ends synchronously.
    let mut input = ResponseReader::new(
        crate::support::input(
            b"HTTP/1.1 205 Reset Content\r\nContent-Length: 0\r\n\r\n",
            usize::MAX,
        ),
        Options::default(),
    )
    .unwrap();
    block_on(async {
        let mut response = input
            .read_response(&get, &mut observer(), &Cancellation::never())
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        try_read_expecting(&mut response.body, &mut buffer, Some((b"", true)));
    });
    assert!(input.is_reusable());
}

#[test]
fn a_dropped_read_leaves_the_buffers_data_unchanged() {
    // A small read waits in the connection's buffer, and a large one in the buffer.
    for length in [8, 10000] {
        let head: &'static [u8] =
            format!("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {length}\r\n\r\n")
                .into_bytes()
                .leak();
        let (mut input, segments) = segmented(&[head], Options::default());
        segments.push(b"abc");
        block_on(async {
            let (mut request, _) = input
                .read_request(&Cancellation::never())
                .await
                .unwrap()
                .unwrap();
            // Data read before, data of the buffer's own and a given segment.
            let mut buffer = BufferList::new();
            request
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
                .unwrap();
            buffer.give(vec![b'g'; 20000]);
            let mut expected = b"abc".to_vec();
            expected.extend(vec![b'g'; 20000]);
            assert!(read_once(&mut request.body, &mut buffer).await.is_none());
            assert_eq!(buffer.len(), expected.len());
            assert_eq!(buffer.make_contiguous(), expected);

            // Cancelling the wait leaves it unchanged too.
            let cancellation = Cancellation::new();
            {
                let mut read = pin!(request.body.read(&mut buffer, usize::MAX, &cancellation));
                assert!(poll_once(read.as_mut()).await.is_none());
                cancellation.cancel();
                assert!(matches!(
                    poll_once(read.as_mut()).await,
                    Some(Err(Error::Cancelled))
                ));
            }
            assert_eq!(buffer.make_contiguous(), expected);

            // A later read adds after it.
            segments.push(b"de");
            request
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
                .unwrap();
            expected.extend_from_slice(b"de");
            assert_eq!(buffer.make_contiguous(), expected);
        });
        assert!(!input.is_poisoned());
    }

    // A buffer partly filled.
    let (mut input, segments) = segmented(&[CHUNKED, b"5\r\nab"], Options::default());
    block_on(async {
        let (mut request, _) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::with_read_size(8);
        try_read_expecting(&mut request.body, &mut buffer, Some((b"ab", false)));
        buffer.extend(b"kept");
        assert!(read_once(&mut request.body, &mut buffer).await.is_none());
        assert_eq!(buffer.front().unwrap_or_default(), b"kept");
        segments.push(b"cde\r\n0\r\n\r\n");
        assert!(matches!(
            read_once(&mut request.body, &mut buffer).await,
            Some(Ok(Read { size: 3, end: None }))
        ));
        assert_eq!(buffer.front().unwrap_or_default(), b"keptcde");
    });
}
