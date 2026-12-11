// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::{Segments, failing_input, input, is_invalid, is_io, output, reader};
use base_http::{
    Fields, Method, Response, Status,
    body::{Frame, ReadableBody},
};
use base_http1::{Error, LentInput, Options, RequestReader};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once};
use std::{io, pin::pin};

#[test]
fn limits_that_cannot_hold_a_minimal_message_are_rejected() {
    let limits = [
        Options {
            max_head_bytes: 3,
            ..Options::default()
        },
        Options {
            max_fields: 0,
            ..Options::default()
        },
        Options {
            max_chunk_line_bytes: 1,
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
        let mut frame = Frame::new();
        loop {
            request.body.read(&mut frame, &never).await?;
            while !frame.is_empty() {
                let data = frame.data();
                body.extend_from_slice(data);
                frame.advance(data.len());
            }
            if frame.is_end() {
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
        max_chunk_line_bytes: 4,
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
        max_fields: 2,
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
        let mut frame = Frame::new();
        request.body.read(&mut frame, &never).await.unwrap();
        assert_eq!((frame.data(), frame.is_end()), (&b"a"[..], false));
        assert!(is_invalid(
            request.body.read(&mut frame, &never).await,
            "missing chunk delimiter"
        ));
        assert!(is_invalid(
            request.body.read(&mut frame, &never).await,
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
        let mut frame = Frame::new();
        assert!(matches!(
            request.body.read(&mut frame, &cancelled).await,
            Err(Error::Cancelled)
        ));
        request
            .body
            .read(&mut frame, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!((frame.data(), frame.is_end()), (&b"ab"[..], true));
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
    frame: &mut Frame<'_>,
) -> Option<Result<(), Error>> {
    poll_once(pin!(body.read(frame, &Cancellation::never()))).await
}

// What a body read added to its frame, collected for assertions.
#[derive(Debug)]
struct FrameResult {
    data: Vec<u8>,
    end: bool,
    trailers: Option<Fields>,
}

// Before each segment arrives, start a read, let it wait and drop it. Then
// collect every frame the segment completes.
async fn read_dropping_pending_reads(
    body: &mut impl ReadableBody<Error = Error>,
    segments: &Segments,
    arrivals: &[&'static [u8]],
) -> Vec<FrameResult> {
    let mut results = Vec::new();
    let mut frame = Frame::new();
    for segment in arrivals {
        assert!(
            try_one_read(body, &mut frame).await.is_none(),
            "read waits before {segment:?}"
        );
        segments.push(segment);
        while let Some(result) = try_one_read(body, &mut frame).await {
            result.unwrap();
            let data = frame.data().to_vec();
            let end = frame.is_end();
            let trailers = frame.take_trailers();
            results.push(FrameResult {
                data,
                end,
                trailers,
            });
            frame.reset();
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
            panic!("unexpected frames: {results:?}");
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
            panic!("unexpected frames: {results:?}");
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
        let mut frame = Frame::new();
        assert!(matches!(
            try_one_read(&mut request.body, &mut frame).await,
            Some(Ok(()))
        ));
        assert_eq!((frame.data(), frame.is_end()), (&b"hello"[..], false));
        frame.reset();
        // The read consumes the delimiter, then waits for the next size line.
        let cancellation = Cancellation::new();
        {
            let mut read = pin!(request.body.read(&mut frame, &cancellation));
            assert!(poll_once(read.as_mut()).await.is_none());
            cancellation.cancel();
            assert!(matches!(
                poll_once(read.as_mut()).await,
                Some(Err(Error::Cancelled))
            ));
        }
        assert!(frame.is_empty());
        segments.push(b"0\r\n\r\n");
        assert!(matches!(
            try_one_read(&mut request.body, &mut frame).await,
            Some(Ok(()))
        ));
        assert!(frame.is_empty() && frame.is_end());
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
        let mut frame = Frame::new();
        assert!(matches!(
            try_one_read(&mut request.body, &mut frame).await,
            Some(Ok(()))
        ));
        assert_eq!((frame.data(), frame.is_end()), (&b"hel"[..], false));
        assert!(try_one_read(&mut request.body, &mut frame).await.is_none());
        assert_eq!(frame.data(), b"hel");
        drop(request);
        assert!(exchange.is_abandoned());
    });
    // Abandoned input cannot be reused, but no read failed.
    assert!(!input.is_reusable());
    assert!(!input.is_poisoned());
}

// Only chunked framing can carry trailers, so only a chunked request body reports that it may have them; HTTP/1.0 never does. A body that ends with a `Trailer` field announced yields no trailer frame.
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
        let mut frame = Frame::new();
        let mut ended_with_trailers = false;
        loop {
            block_on(request.body.read(&mut frame, &Cancellation::never())).unwrap();
            ended_with_trailers |= frame.take_trailers().is_some();
            let end = frame.is_end();
            frame.reset();
            if end {
                break;
            }
        }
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

// A frame whose owner allows no read takes nothing, synchronously or not.
#[test]
fn a_frame_with_no_read_room_takes_nothing() {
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
        let mut frame = Frame::new();
        frame.set_read_limit(0);
        assert!(!request.body.try_read(&mut frame).unwrap());
        block_on(request.body.read(&mut frame, &never)).unwrap();
        assert!(frame.is_empty() && !frame.is_end());
        // The limit lifted, the body reads as before.
        frame.set_read_limit(usize::MAX);
        let collected = block_on(crate::support::collect_into(
            &mut request.body,
            &mut frame,
            &never,
        ))
        .unwrap();
        assert_eq!(collected.data, data);
    }
}
