// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::{Segments, failing_input, input, is_invalid, is_io, output, reader};
use base_http::{
    Fields, Method, Response, Status,
    body::{BufferList, End, Read, ReadableBody},
};
use base_http1::{Error, LentInput, Options, RequestReader};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once};
use std::{io, pin::pin};

#[test]
fn limits_that_cannot_hold_a_minimal_message_are_rejected() {
    let limits = [
        Options {
            head_size_limit: 3,
            ..Options::default()
        },
        Options {
            field_count_limit: 0,
            ..Options::default()
        },
        Options {
            chunk_line_length_limit: 1,
            ..Options::default()
        },
        Options {
            read_size: 0,
            ..Options::default()
        },
    ];
    for options in limits {
        assert!(is_invalid(options.validate(), "invalid HTTP/1 limits"));
        assert!(is_invalid(
            RequestReader::new(input(b"", 1), options),
            "invalid HTTP/1 limits"
        ));
    }
    assert!(Options::default().validate().is_ok());
}

#[test]
fn standard_and_extension_methods_are_preserved() {
    for (bytes, method) in [
        (&b"DELETE / HTTP/1.1\r\nHost: x\r\n\r\n"[..], Method::DELETE),
        (b"TRACE / HTTP/1.1\r\nHost: x\r\n\r\n", Method::TRACE),
        (b"PATCH / HTTP/1.1\r\nHost: x\r\n\r\n", Method::PATCH),
        (b"QUERY / HTTP/1.1\r\nHost: x\r\n\r\n", Method::QUERY),
        (
            b"PURGE / HTTP/1.1\r\nHost: x\r\n\r\n",
            Method::new("PURGE").unwrap(),
        ),
    ] {
        let bytes: &'static [u8] = bytes;
        let mut input = reader(bytes, usize::MAX);
        let (request, _) = block_on(input.read_request(&Cancellation::never()))
            .unwrap()
            .unwrap();
        assert_eq!(request.method, method);
    }
}

#[test]
fn an_absolute_target_without_a_path_requests_the_root() {
    let mut input = reader(
        b"GET http://example.com HTTP/1.1\r\nHost: example.com\r\n\r\n",
        usize::MAX,
    );
    let (request, _) = block_on(input.read_request(&Cancellation::never()))
        .unwrap()
        .unwrap();
    assert_eq!(request.scheme.as_deref(), Some("http"));
    assert_eq!(request.authority.as_deref(), Some("example.com"));
    assert_eq!(request.path.as_deref(), Some("/"));
}

#[test]
fn input_already_read_comes_first() {
    // Read sizes smaller than the input already read, and larger.
    for size in [1, 4, 32] {
        let mut input = RequestReader::with_input(
            input(b"T / HTTP/1.1\r\nHost: x\r\n\r\n", 3),
            Options {
                read_size: size,
                ..Options::default()
            },
            b"GE",
        )
        .unwrap();
        let (request, _) = block_on(input.read_request(&Cancellation::never()))
            .unwrap()
            .unwrap();
        assert_eq!(request.method, Method::GET);
    }
    assert!(is_invalid(
        RequestReader::with_input(
            input(b"", 1),
            Options {
                read_size: 0,
                ..Options::default()
            },
            b"G"
        ),
        "invalid HTTP/1 limits"
    ));
}

#[test]
fn input_failures_while_reading_a_head_prevent_reuse() {
    for bytes in [&b""[..], b"GET / HTTP/1.1\r\n"] {
        let mut input = RequestReader::new(failing_input(bytes), Options::default()).unwrap();
        let result = block_on(input.read_request(&Cancellation::never()));
        assert!(is_io(result, io::ErrorKind::ConnectionReset));
        assert!(!input.is_reusable());
    }
}

fn body_result(bytes: &'static [u8], step: usize, options: Options) -> Result<Vec<u8>, Error> {
    let input = crate::support::Input {
        bytes,
        step,
        fail: false,
    };
    body_result_from(RequestReader::new(input, options).unwrap())
}

fn body_result_from(mut input: RequestReader<crate::support::Input>) -> Result<Vec<u8>, Error> {
    block_on(async {
        let never = Cancellation::never();
        let (mut request, _) = input.read_request(&never).await?.unwrap();
        let mut body = Vec::new();
        let mut buffer = BufferList::new();
        loop {
            let next = request.body.read(&mut buffer, usize::MAX, &never).await?;
            while !buffer.is_empty() {
                let data = buffer.front().unwrap_or_default();
                body.extend_from_slice(data);
                let n = data.len();
                buffer.advance(n);
            }
            if next.is_end() {
                return Ok(body);
            }
        }
    })
}

#[test]
fn input_failures_while_reading_a_body_are_reported() {
    for bytes in [
        &b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nab"[..],
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nab",
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5",
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na",
    ] {
        let bytes: &'static [u8] = bytes;
        let input = RequestReader::new(failing_input(bytes), Options::default()).unwrap();
        assert!(is_io(
            body_result_from(input),
            io::ErrorKind::ConnectionReset
        ));
    }
}

#[test]
fn a_chunk_without_its_delimiter_is_invalid_at_every_fragment_size() {
    // Other bytes, a bare LF, and a CR followed by anything but LF.
    for bytes in [
        &b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naXY0\r\n\r\n"[..],
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\n0\r\n\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\rX0\r\n\r\n",
    ] {
        let bytes: &'static [u8] = bytes;
        for step in 1..=bytes.len() {
            assert!(
                is_invalid(
                    body_result(bytes, step, Options::default()),
                    "missing chunk delimiter"
                ),
                "{bytes:?} at step {step}"
            );
        }
    }
    // A delimiter that is merely incomplete still waits for more input.
    const SPLIT: &[u8] =
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n0\r\n\r\n";
    for step in 1..=SPLIT.len() {
        assert_eq!(body_result(SPLIT, step, Options::default()).unwrap(), b"a");
    }
}

#[test]
fn chunked_input_ending_early_is_truncated() {
    for bytes in [
        &b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r"[..],
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n",
    ] {
        let bytes: &'static [u8] = bytes;
        let result = body_result(bytes, usize::MAX, Options::default());
        assert!(matches!(result, Err(Error::Truncated)), "{bytes:?}");
    }
}

#[test]
fn chunk_lines_and_trailers_respect_their_limits() {
    let options = Options {
        chunk_line_length_limit: 4,
        ..Options::default()
    };
    // The limit applies whether the line ends within one read or is still incomplete.
    for step in [1, usize::MAX] {
        let result = body_result(
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1;ab\r\na\r\n0\r\n\r\n",
            step,
            options.clone(),
        );
        assert!(
            matches!(result, Err(Error::Limit("line length"))),
            "step {step}"
        );
    }

    let options = Options {
        field_count_limit: 2,
        ..Options::default()
    };
    let result = body_result(
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\na: 1\r\nb: 2\r\nc: 3\r\n\r\n",
        usize::MAX,
        options,
    );
    assert!(matches!(result, Err(Error::Limit("trailer count"))));
}

#[test]
fn a_failed_body_read_cannot_be_retried() {
    let mut input = reader(
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX\r\n0\r\n\r\n",
        usize::MAX,
    );
    block_on(async {
        let never = Cancellation::never();
        let (mut request, _) = input.read_request(&never).await.unwrap().unwrap();
        let mut buffer = BufferList::new();
        let next = request
            .body
            .read(&mut buffer, usize::MAX, &never)
            .await
            .unwrap();
        assert_eq!(
            (buffer.front().unwrap_or_default(), next),
            (&b"a"[..], Read::more(1))
        );
        assert!(is_invalid(
            request.body.read(&mut buffer, usize::MAX, &never).await,
            "missing chunk delimiter"
        ));
        assert!(is_invalid(
            request.body.read(&mut buffer, usize::MAX, &never).await,
            "previous body read failed"
        ));
    });
    assert!(!input.is_reusable());
    assert!(input.is_poisoned());
}

#[test]
fn a_cancelled_body_read_consumes_no_input() {
    let mut input = reader(
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nab",
        usize::MAX,
    );
    block_on(async {
        let (mut request, _) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let mut buffer = BufferList::new();
        assert!(matches!(
            request.body.read(&mut buffer, usize::MAX, &cancelled).await,
            Err(Error::Cancelled)
        ));
        let next = request
            .body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!(
            (buffer.front().unwrap_or_default(), next),
            (&b"ab"[..], Read::last(2, None))
        );
    });
    assert!(input.is_reusable());
    assert!(!input.is_poisoned());
}

const CHUNKED_HEAD: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n";

fn segmented(head: &'static [u8]) -> (RequestReader<Segments>, Segments) {
    let segments = Segments::default();
    segments.push(head);
    (
        RequestReader::new(segments.clone(), Options::default()).unwrap(),
        segments,
    )
}

// Poll a read once, dropping it if it waits.
async fn try_one_read(
    body: &mut impl ReadableBody<Error = Error>,
    buffer: &mut BufferList,
) -> Option<Result<Read, Error>> {
    poll_once(pin!(body.read(buffer, usize::MAX, &Cancellation::never()))).await
}

// What a body read added to its buffer, and whether it ended the body,
// collected for assertions.
#[derive(Debug)]
struct ReadResult {
    data: Vec<u8>,
    end: bool,
    trailers: Option<Fields>,
}

// Before each segment arrives, start a read, let it wait and drop it. Then
// collect what every read the segment completes adds.
async fn read_dropping_pending_reads(
    body: &mut impl ReadableBody<Error = Error>,
    segments: &Segments,
    arrivals: &[&'static [u8]],
) -> Vec<ReadResult> {
    let mut results = Vec::new();
    let mut buffer = BufferList::new();
    for segment in arrivals {
        assert!(
            try_one_read(body, &mut buffer).await.is_none(),
            "read waits before {segment:?}"
        );
        segments.push(segment);
        while let Some(result) = try_one_read(body, &mut buffer).await {
            let next = result.unwrap();
            let data = buffer.front().unwrap_or_default().to_vec();
            assert_eq!(next.size, data.len());
            let end = next.is_end();
            let trailers = next.end.and_then(End::into_trailers);
            results.push(ReadResult {
                data,
                end,
                trailers,
            });
            buffer.clear();
            if end {
                break;
            }
        }
    }
    results
}

#[test]
fn dropping_a_pending_chunked_read_at_any_position_loses_no_input() {
    let (mut input, segments) = segmented(CHUNKED_HEAD);
    block_on(async {
        let (mut request, exchange) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let results = read_dropping_pending_reads(
            &mut request.body,
            &segments,
            &[
                // Each segment ends where the next read waits: within a chunk
                // size line, within data, before and within a delimiter, after
                // a delimiter, after the last-chunk line and within trailers.
                b"5",
                b"\r\nhel",
                b"lo",
                b"\r",
                b"\n",
                b"3;name=value\r\nabc",
                b"\r\n0\r\n",
                b"X-Trailer: 1\r\n",
                b"\r\n",
            ],
        )
        .await;
        let [first, second, third, last] = results.as_slice() else {
            panic!("unexpected reads: {results:?}");
        };
        assert!(!first.end && !second.end && !third.end && last.end);
        assert!(last.data.is_empty());
        assert_eq!(
            [first.data.as_slice(), &second.data, &third.data],
            [&b"hel"[..], b"lo", b"abc"]
        );
        let trailers = last.trailers.as_ref().expect("expected trailers");
        let [trailer] = trailers.pairs() else {
            panic!("unexpected trailers: {trailers:?}");
        };
        assert_eq!((trailer.name(), trailer.value()), ("X-Trailer", &b"1"[..]));
        assert!(exchange.is_complete());
    });
    assert!(input.is_reusable());
}

#[test]
fn dropping_a_pending_fixed_length_read_loses_no_input() {
    let (mut input, segments) =
        segmented(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n");
    block_on(async {
        let (mut request, _) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let results =
            read_dropping_pending_reads(&mut request.body, &segments, &[b"he", b"llo"]).await;
        let [first, second] = results.as_slice() else {
            panic!("unexpected reads: {results:?}");
        };
        assert!(!first.end && second.end);
        assert_eq!([first.data.as_slice(), &second.data], [&b"he"[..], b"llo"]);
    });
    assert!(input.is_reusable());
}

#[test]
fn cancelling_a_waiting_body_read_loses_no_input() {
    let (mut input, segments) = segmented(CHUNKED_HEAD);
    segments.push(b"5\r\nhello\r\n");
    block_on(async {
        let (mut request, _) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        let mut buffer = BufferList::new();
        assert!(matches!(
            try_one_read(&mut request.body, &mut buffer).await,
            Some(Ok(Read { size: 5, end: None }))
        ));
        assert_eq!(buffer.front().unwrap_or_default(), b"hello");
        buffer.clear();
        // The read consumes the delimiter, then waits for the next size line.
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
        assert!(buffer.is_empty());
        segments.push(b"0\r\n\r\n");
        assert!(matches!(
            try_one_read(&mut request.body, &mut buffer).await,
            Some(Ok(Read {
                size: 0,
                end: Some(_)
            }))
        ));
        assert!(buffer.is_empty());
    });
    assert!(input.is_reusable());
}

#[test]
fn dropping_a_body_after_a_dropped_read_prevents_reuse() {
    let (mut input, segments) = segmented(CHUNKED_HEAD);
    block_on(async {
        let (mut request, exchange) = input
            .read_request(&Cancellation::never())
            .await
            .unwrap()
            .unwrap();
        segments.push(b"5\r\nhel");
        let mut buffer = BufferList::new();
        assert!(matches!(
            try_one_read(&mut request.body, &mut buffer).await,
            Some(Ok(Read { size: 3, end: None }))
        ));
        assert_eq!(buffer.front().unwrap_or_default(), b"hel");
        assert!(try_one_read(&mut request.body, &mut buffer).await.is_none());
        assert_eq!(buffer.front().unwrap_or_default(), b"hel");
        drop(request);
        assert!(exchange.is_abandoned());
    });
    // Abandoned input cannot be reused, but no read failed.
    assert!(!input.is_reusable());
    assert!(!input.is_poisoned());
}

// Only chunked framing can carry trailers, so only a chunked request body reports that it may have them; HTTP/1.0 never does. A body that ends with a `Trailer` field announced ends without trailers.
#[test]
fn only_chunked_request_bodies_may_have_trailers() {
    for (bytes, trailers) in [
        (
            &b"POST / HTTP/1.0\r\nContent-Length: 2\r\nTrailer: x-digest\r\n\r\nhi"[..],
            false,
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nTrailer: x-digest\r\n\r\nhi",
            false,
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\nx-digest: 1\r\n\r\n",
            true,
        ),
    ] {
        let mut input = reader(bytes, usize::MAX);
        let (mut request, _) = block_on(input.read_request(&Cancellation::never()))
            .unwrap()
            .unwrap();
        assert_eq!(request.body.may_have_trailers(), trailers, "{bytes:?}");
        let mut buffer = BufferList::new();
        let ended_with_trailers = loop {
            let next = block_on(request.body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
            buffer.clear();
            if let Some(end) = next.end.map(End::into_trailers) {
                break end.is_some();
            }
        };
        assert_eq!(ended_with_trailers, trailers, "{bytes:?}");
        // Received trailers stay out of the header section.
        assert!(!request.fields.contains("x-digest"), "{bytes:?}");
    }
}

#[test]
fn switched_input_belongs_to_the_switched_protocol() {
    let mut input = reader(
        b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\nraw",
        usize::MAX,
    );
    let never = Cancellation::never();
    let (request, exchange) = block_on(input.read_request(&never)).unwrap().unwrap();
    assert!(!exchange.is_tunnel());
    let (mut output, _) = output();
    block_on(output.write_response(&exchange, &mut Response::empty(Status::OK), &never)).unwrap();
    drop(request);
    assert!(input.is_switched());
    assert!(!input.is_reusable());
}

// A switched protocol's read fails as its transport does and poisons the
// input, whether its room takes the read straight from the transport or,
// smaller than the read size, through the connection's buffer. The first read
// takes the byte buffered with the head, which makes the body raw; the second
// finds nothing buffered.
#[test]
fn a_failed_read_of_switched_input_poisons_it() {
    let never = Cancellation::never();
    for limit in [10, usize::MAX] {
        let mut input = RequestReader::new(
            failing_input(b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\nx"),
            Options::default(),
        )
        .unwrap();
        let (mut request, exchange) = block_on(input.read_request(&never)).unwrap().unwrap();
        let (mut output, _) = output();
        block_on(output.write_response(&exchange, &mut Response::empty(Status::OK), &never))
            .unwrap();
        assert!(exchange.is_tunnel());
        let mut buffer = BufferList::new();
        block_on(request.body.read(&mut buffer, limit, &never)).unwrap();
        assert_eq!(buffer.front(), Some(&b"x"[..]), "limit {limit}");
        assert!(
            is_io(
                block_on(request.body.read(&mut buffer, limit, &never)),
                io::ErrorKind::ConnectionReset
            ),
            "limit {limit}"
        );
        assert_eq!(buffer.front(), Some(&b"x"[..]), "limit {limit}");
        drop(request);
        assert!(input.is_poisoned(), "limit {limit}");
    }
}

#[test]
fn discarding_input_reads_it_to_its_end() {
    let mut input = reader(
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhelloGET / HTTP/1.1\r\n",
        3,
    );
    let never = Cancellation::never();
    let (request, _) = block_on(input.read_request(&never)).unwrap().unwrap();
    drop(request);
    assert!(!input.has_ended());
    block_on(input.discard(&never)).unwrap();
    assert!(input.has_ended());
    assert!(input.is_poisoned());

    // A failure while discarding is reported.
    let mut input = RequestReader::new(failing_input(b"GET /"), Options::default()).unwrap();
    assert!(is_io(
        block_on(input.discard(&never)),
        io::ErrorKind::ConnectionReset
    ));
}

// A stop while idle still takes a request already in the transport, but a
// transport that fails then holds none.
#[test]
fn a_failed_immediate_read_while_stopping_finds_no_request() {
    let stopped = Cancellation::new();
    stopped.cancel();
    let mut input =
        LentInput::new(RequestReader::new(failing_input(b""), Options::default()).unwrap());
    let result = block_on(input.read_request_with_idle(&stopped, &Cancellation::never()));
    assert!(matches!(result, Err(Error::Cancelled)));
}

// A buffer whose owner allows no read takes nothing, synchronously or not, and
// a read returns at once without ending the body.
#[test]
fn a_buffer_with_no_read_room_takes_nothing() {
    for (bytes, data) in [
        (
            &b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nhi"[..],
            &b"hi"[..],
        ),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n",
            b"hi",
        ),
    ] {
        let mut input = reader(bytes, usize::MAX);
        let never = Cancellation::never();
        let (mut request, _) = block_on(input.read_request(&never)).unwrap().unwrap();
        let mut buffer = BufferList::new();
        assert_eq!(request.body.try_read(&mut buffer, 0).unwrap(), None);
        let next = block_on(request.body.read(&mut buffer, 0, &never)).unwrap();
        assert!(buffer.is_empty() && next == Read::more(0));
        // At a larger limit, the body reads as before.
        let collected = block_on(crate::support::collect_into(
            &mut request.body,
            &mut buffer,
            usize::MAX,
            &never,
        ))
        .unwrap();
        assert_eq!(collected.data, data);
    }
}

// A body that knows its end without input reports it at a limit of 0:
// one of no length, and one already read to its end.
#[test]
fn a_buffer_with_no_read_room_still_finds_a_known_end() {
    let never = Cancellation::never();
    let mut input = reader(
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n",
        usize::MAX,
    );
    let (mut request, _) = block_on(input.read_request(&never)).unwrap().unwrap();
    let mut buffer = BufferList::new();
    assert_eq!(
        request.body.try_read(&mut buffer, 0).unwrap(),
        Some(Read::ended())
    );
    let next = block_on(request.body.read(&mut buffer, 0, &never)).unwrap();
    assert_eq!(next, Read::ended());

    let mut input = reader(
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nhi",
        usize::MAX,
    );
    let (mut request, _) = block_on(input.read_request(&never)).unwrap().unwrap();
    let collected = block_on(crate::support::collect(&mut request.body, &never)).unwrap();
    assert_eq!(collected.data, b"hi");
    buffer.clear();
    let next = block_on(request.body.read(&mut buffer, 0, &never)).unwrap();
    assert!(buffer.is_empty() && next == Read::ended());
}
