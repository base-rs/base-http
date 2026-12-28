// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::{
    GET, HEAD, exchange, failing_output, is_invalid, is_io, output, unflushable_output,
};
use base_http::{
    Fields, InterimHandler, Protocol, Response, ResponseMetadata, Status, Version,
    body::{BufferList, BufferedBody, Read, ReadableBody},
};
use base_http1::Error;
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, yield_now};
use std::{collections::VecDeque, io};

const GET_10: &[u8] = b"GET / HTTP/1.0\r\n\r\n";
const UPGRADE: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n";

/// What one read of a scripted body adds: data, or the end with any trailers.
enum Step {
    Data(Vec<u8>),
    End(Option<Fields>),
}

/// A scripted body, which ends once its steps run out. `length` and `trailers` are its hints, and `suspend` makes its first read wait once.
struct Script {
    steps: VecDeque<Result<Step, io::Error>>,
    length: Option<u64>,
    trailers: bool,
    ready: bool,
    suspend: bool,
    cancel: Option<Cancellation>,
}

impl Script {
    fn new(steps: impl IntoIterator<Item = Result<Step, io::Error>>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            length: None,
            trailers: true,
            ready: true,
            suspend: false,
            cancel: None,
        }
    }
}

impl ReadableBody for Script {
    type Error = io::Error;
    fn may_have_trailers(&self) -> bool {
        self.trailers
    }
    fn length(&self) -> Option<u64> {
        self.length
    }
    fn close(&mut self, _: Option<io::Error>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        if std::mem::take(&mut self.suspend) {
            yield_now().await;
        }
        // Cancellation can arrive while the body is producing data.
        if let Some(cancellation) = &self.cancel {
            cancellation.cancel();
        }
        Ok(
            match self.steps.pop_front().unwrap_or(Ok(Step::End(None)))? {
                Step::Data(data) => {
                    let size = data.len();
                    buffer.give(data);
                    Read::more(size)
                }
                Step::End(trailers) => Read::last(0, trailers),
            },
        )
    }
}

fn data(bytes: &[u8]) -> Result<Step, io::Error> {
    Ok(Step::Data(bytes.to_vec()))
}

fn end(trailers: Fields) -> Result<Step, io::Error> {
    Ok(Step::End(Some(trailers)))
}

fn write<B: ReadableBody>(
    request: &'static [u8],
    response: &mut Response<B>,
) -> Result<String, Error> {
    let (mut output, bytes) = output();
    block_on(output.write_response(&exchange(request), response, &Cancellation::never()))?;
    Ok(String::from_utf8(bytes.lock().unwrap().clone()).unwrap())
}

#[test]
fn rejection_closes_output_once() {
    let (mut output, bytes) = output();
    let never = Cancellation::never();
    let cancelled = Cancellation::new();
    cancelled.cancel();
    assert!(matches!(
        block_on(output.reject(Status::BAD_REQUEST, &cancelled)),
        Err(Error::Cancelled)
    ));
    assert!(output.is_usable());
    block_on(output.reject(Status::BAD_REQUEST, &never)).unwrap();
    assert_eq!(
        *bytes.lock().unwrap(),
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    assert!(!output.is_usable());
    assert!(is_invalid(
        block_on(output.reject(Status::BAD_REQUEST, &never)),
        "response output is not reusable"
    ));

    let mut output = failing_output();
    let result = block_on(output.reject(Status::BAD_REQUEST, &never));
    assert!(is_io(result, io::ErrorKind::BrokenPipe));
    assert!(!output.is_usable());

    // Bytes accepted by the transport are not delivered until it flushes.
    let (mut output, bytes) = unflushable_output();
    let result = block_on(output.reject(Status::BAD_REQUEST, &never));
    assert!(is_io(result, io::ErrorKind::TimedOut));
    assert!(
        bytes
            .lock()
            .unwrap()
            .starts_with(b"HTTP/1.1 400 Bad Request\r\n")
    );
    assert!(!output.is_usable());
}

#[test]
fn a_cancelled_response_writes_nothing() {
    let (mut output, bytes) = output();
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let mut response = Response::empty(Status::OK);
    let result = block_on(output.write_response(&exchange(GET), &mut response, &cancelled));
    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(bytes.lock().unwrap().is_empty());
    assert!(output.is_usable());
}

#[test]
fn invalid_responses_are_rejected_before_any_output() {
    type Case = (&'static [u8], Response<Script>, &'static str);
    let response = |status: u16| Response::new(Status::new(status).unwrap(), Script::new([]));
    let with = |status: u16, fields: &[(&str, &str)]| {
        let mut response = response(status);
        for (name, value) in fields {
            response.fields.add(name, value).unwrap();
        }
        response
    };
    let with_protocol = |status: u16| {
        let mut response = response(status);
        response.protocol = Some(Protocol::new("echo").unwrap());
        response
    };
    let mut cases: Vec<Case> = vec![
        (GET, response(103), "final response required"),
        (
            GET,
            with(200, &[("Content-Length", "0"), ("Content-Length", "0")]),
            "duplicate singleton field",
        ),
        (
            GET,
            with(200, &[("Transfer-Encoding", "chunked"), ("Transfer-Encoding", "chunked")]),
            "duplicate singleton field",
        ),
        (GET, with(200, &[("Content-Length", "x")]), "invalid content-length"),
        (
            b"POST / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\nContent-Length: 1\r\n\r\n",
            with_protocol(101),
            "switch with unread request body",
        ),
        (UPGRADE, with(101, &[("Upgrade", "echo"), ("Content-Length", "0")]), "framing fields on tunnel response"),
        (GET, with_protocol(101), "unsolicited upgrade"),
        (UPGRADE, response(101), "missing selected protocol"),
        (
            b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\n",
            with_protocol(200),
            "protocol on traditional CONNECT",
        ),
        (GET, with_protocol(200), "protocol without upgrade status"),
        (GET_10, with(200, &[("Transfer-Encoding", "chunked")]), "HTTP/1.0 transfer-encoding"),
        (
            b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n",
            with(200, &[("Transfer-Encoding", "chunked")]),
            "trailers or transfer-encoding on bodyless response",
        ),
        (GET, with(204, &[("Content-Length", "0")]), "content-length on 204"),
        (GET, with(205, &[("Content-Length", "1")]), "content on 205"),
    ];
    let mut versioned = response(200);
    versioned.version = Some(Version::Http10);
    cases.push((GET, versioned, "response version differs from request"));
    let mut declared = with(200, &[("Transfer-Encoding", "chunked")]);
    declared.content_length = Some(0);
    cases.push((GET, declared, "content-length with transfer-encoding"));
    let mut known = response(205);
    known.body.length = Some(1);
    cases.push((GET, known, "content on 205"));

    for (request, mut response, reason) in cases {
        let (mut output, bytes) = output();
        let result = block_on(output.write_response(
            &exchange(request),
            &mut response,
            &Cancellation::never(),
        ));
        assert!(is_invalid(result, reason), "{reason}");
        assert!(bytes.lock().unwrap().is_empty(), "{reason}");
    }
}

#[test]
fn reset_content_and_transfer_encoding_select_their_framing() {
    let mut empty = Response::new(Status::RESET_CONTENT, BufferedBody::default());
    assert_eq!(
        write(GET, &mut empty).unwrap(),
        "HTTP/1.1 205 Reset Content\r\nContent-Length: 0\r\n\r\n"
    );

    // A Trailer field is only a hint, so a body without trailers keeps fixed-length framing.
    let mut announced = Response::new(Status::RESET_CONTENT, BufferedBody::default());
    announced.fields.add("Trailer", "x-digest").unwrap();
    assert_eq!(
        write(GET, &mut announced).unwrap(),
        "HTTP/1.1 205 Reset Content\r\nTrailer: x-digest\r\nContent-Length: 0\r\n\r\n"
    );
    let mut announced = Response::new(Status::OK, BufferedBody::from(b"hi".to_vec()));
    announced.fields.add("Trailer", "x-digest").unwrap();
    assert_eq!(
        write(GET, &mut announced).unwrap(),
        "HTTP/1.1 200 OK\r\nTrailer: x-digest\r\nContent-Length: 2\r\n\r\nhi"
    );

    let mut chunked = Response::new(Status::OK, BufferedBody::from(b"hi".to_vec()));
    chunked.fields.add("Transfer-Encoding", "chunked").unwrap();
    assert_eq!(
        write(GET, &mut chunked).unwrap(),
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n"
    );
}

#[test]
fn an_upgrade_replaces_the_application_upgrade_field_with_the_selected_protocol() {
    let mut response = Response::new(Status::SWITCHING_PROTOCOLS, BufferedBody::default());
    response.fields.add("Server", "example").unwrap();
    response.fields.add("upgrade", "ECHO").unwrap();
    assert_eq!(
        write(UPGRADE, &mut response).unwrap(),
        "HTTP/1.1 101 Switching Protocols\r\nServer: example\r\nUpgrade: ECHO\r\nConnection: upgrade\r\n\r\n"
    );
}

// HTTP/1.0 has no chunked framing, so trailers are validated and dropped, from fixed-length and close-delimited bodies alike.
#[test]
fn trailers_on_an_http_10_body_are_dropped_after_its_data() {
    let trailed = |length| {
        let mut trailers = Fields::new();
        trailers.add("x-digest", "1").unwrap();
        let mut body = Script::new([data(b"hi"), end(trailers)]);
        body.length = length;
        Response::new(Status::OK, body)
    };
    assert_eq!(
        write(GET_10, &mut trailed(Some(2))).unwrap(),
        "HTTP/1.0 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi"
    );
    assert_eq!(
        write(GET_10, &mut trailed(None)).unwrap(),
        "HTTP/1.0 200 OK\r\nConnection: close\r\n\r\nhi"
    );

    // A Trailer field is only a hint, so it neither selects framing nor is refused.
    let mut announced = trailed(Some(2));
    announced.fields.add("Trailer", "x-digest").unwrap();
    assert_eq!(
        write(GET_10, &mut announced).unwrap(),
        "HTTP/1.0 200 OK\r\nTrailer: x-digest\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi"
    );

    // A 205 whose body may have trailers still declares that it is empty.
    let mut reset = Response::new(Status::RESET_CONTENT, Script::new([]));
    reset.fields.add("Trailer", "x-digest").unwrap();
    assert_eq!(
        write(GET_10, &mut reset).unwrap(),
        "HTTP/1.0 205 Reset Content\r\nTrailer: x-digest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );

    // Dropped trailers are still validated, as chunked framing would.
    let mut trailers = Fields::new();
    trailers.add("content-length", "2").unwrap();
    let mut body = Script::new([data(b"hi"), end(trailers)]);
    body.length = Some(2);
    let mut response = Response::new(Status::OK, body);
    let error = write(GET_10, &mut response).expect_err("an invalid trailer");
    assert!(
        matches!(&error, Error::Body(source) if source.to_string().contains("content-length")),
        "{error:?}"
    );
}

// A body that disclaims trailers gets fixed-length framing on HTTP/1.1, which cannot carry the trailers it then produces.
#[test]
fn unannounced_trailers_on_an_http_11_fixed_body_are_rejected() {
    let mut trailers = Fields::new();
    trailers.add("x-digest", "1").unwrap();
    let mut body = Script::new([data(b"hi"), end(trailers)]);
    body.length = Some(2);
    body.trailers = false;
    let mut response = Response::new(Status::OK, body);
    assert!(is_invalid(
        write(GET, &mut response),
        "trailers require chunked framing"
    ));
}

#[test]
fn output_failures_at_each_flush_point_are_reported() {
    const EXPECT: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\nExpect: 100-continue\r\n\r\n";
    let switching = || {
        let mut response = Response::new(Status::SWITCHING_PROTOCOLS, Script::new([]));
        response.protocol = Some(Protocol::new("echo").unwrap());
        response
    };
    let mut not_ready = Script::new([]);
    not_ready.ready = false;
    let mut suspending = Script::new([]);
    suspending.suspend = true;
    for (request, mut response) in [
        (EXPECT, switching()),
        (UPGRADE, switching()),
        (GET, Response::new(Status::OK, not_ready)),
        (GET, Response::new(Status::OK, suspending)),
    ] {
        let mut output = failing_output();
        let result = block_on(output.write_response(
            &exchange(request),
            &mut response,
            &Cancellation::never(),
        ));
        assert!(is_io(result, io::ErrorKind::BrokenPipe));
        assert!(!output.is_usable());
    }
}

// A body whose steps are each ready at once.
struct Ready(VecDeque<Step>);

impl ReadableBody for Ready {
    type Error = io::Error;
    fn close(&mut self, _: Option<io::Error>) {}
    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, io::Error> {
        Ok(Some(match self.0.pop_front().expect("a step") {
            Step::Data(data) => {
                let size = data.len();
                buffer.give(data);
                Read::more(size)
            }
            Step::End(trailers) => Read::last(0, trailers),
        }))
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        Ok(self.try_read(buffer, limit)?.expect("ready"))
    }
}

// A batch filled by ready data is sent before the next read, and that send's
// failure is the response's.
#[test]
fn a_failed_send_of_a_full_batch_is_reported() {
    let body = Ready(VecDeque::from([
        Step::Data(vec![b'a'; 20 * 1024]),
        Step::End(None),
    ]));
    let mut response = Response::new(Status::OK, body);
    let mut output = failing_output();
    let result =
        block_on(output.write_response(&exchange(GET), &mut response, &Cancellation::never()));
    assert!(is_io(result, io::ErrorKind::BrokenPipe));
    assert!(!output.is_usable());
}

#[test]
fn cancellation_during_a_body_read_is_reported_as_cancellation() {
    for step in [data(b"late"), Err(io::Error::other("stopped"))] {
        let cancellation = Cancellation::new();
        let mut body = Script::new([step]);
        body.cancel = Some(cancellation.clone());
        let mut response = Response::new(Status::OK, body);
        let (mut output, _) = output();
        let result = block_on(output.write_response(&exchange(GET), &mut response, &cancellation));
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(!output.is_usable());
    }
}

#[test]
fn invalid_interim_responses_are_rejected_before_any_output() {
    let never = Cancellation::never();
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let early_hints = || ResponseMetadata::new(Status::new(103).unwrap());
    let with_field = |name: &str| {
        let mut response = early_hints();
        response.fields.add(name, "0").unwrap();
        response
    };
    let mut length = early_hints();
    length.content_length = Some(0);
    let mut protocol = early_hints();
    protocol.protocol = Some(Protocol::new("echo").unwrap());
    for (version, response, cancellation, reason) in [
        (
            Version::Http11,
            ResponseMetadata::new(Status::OK),
            &never,
            Some("invalid interim status"),
        ),
        (
            Version::Http11,
            ResponseMetadata::new(Status::SWITCHING_PROTOCOLS),
            &never,
            Some("invalid interim status"),
        ),
        (
            Version::Http10,
            early_hints(),
            &never,
            Some("HTTP/1.0 interim response"),
        ),
        (
            Version::Http11,
            with_field("Content-Length"),
            &never,
            Some("invalid interim framing"),
        ),
        (
            Version::Http11,
            with_field("Transfer-Encoding"),
            &never,
            Some("invalid interim framing"),
        ),
        (
            Version::Http11,
            length,
            &never,
            Some("invalid interim framing"),
        ),
        (
            Version::Http11,
            protocol,
            &never,
            Some("invalid interim framing"),
        ),
        (Version::Http11, early_hints(), &cancelled, None),
    ] {
        let (mut output, bytes) = output();
        let result = block_on(
            output
                .interim(version)
                .on_interim_response(response, cancellation),
        );
        match reason {
            Some(reason) => assert!(is_invalid(result, reason), "{reason}"),
            None => assert!(matches!(result, Err(Error::Cancelled))),
        }
        assert!(bytes.lock().unwrap().is_empty());
        assert!(output.is_usable());
    }

    let (mut output, _) = output();
    block_on(output.reject(Status::BAD_REQUEST, &never)).unwrap();
    let result = block_on(
        output
            .interim(Version::Http11)
            .on_interim_response(early_hints(), &never),
    );
    assert!(is_invalid(result, "response output is not reusable"));
}

// HEAD, 204 and 304 responses never carry a body, so a body that may have trailers leaves them without framing.
#[test]
fn bodyless_responses_skip_the_trailer_rule() {
    for (request, status, expected) in [
        (HEAD, Status::OK, "HTTP/1.1 200 OK\r\n\r\n"),
        (GET, Status::NO_CONTENT, "HTTP/1.1 204 No Content\r\n\r\n"),
        (
            GET,
            Status::NOT_MODIFIED,
            "HTTP/1.1 304 Not Modified\r\n\r\n",
        ),
    ] {
        let mut response = Response::new(status, Script::new([]));
        assert!(response.body.may_have_trailers());
        assert_eq!(write(request, &mut response).unwrap(), expected);
    }
}

// Tunnel output after a successful CONNECT is raw bytes, not an HTTP/1.0 body, so trailers are refused rather than dropped.
#[test]
fn http_10_tunnels_refuse_trailers() {
    let mut response = Response::new(
        Status::OK,
        Script::new([
            data(b"raw"),
            end(Fields::try_from_pairs([("x-digest", "1")]).unwrap()),
        ]),
    );
    let result = write(b"CONNECT example:443 HTTP/1.0\r\n\r\n", &mut response);
    assert!(is_invalid(result, "trailers require chunked framing"));
}

#[test]
fn finishing_output_ends_it_after_complete_messages() {
    let never = Cancellation::never();
    let (mut output, bytes) = output();
    assert!(output.is_complete());
    let mut response = Response::new(Status::OK, BufferedBody::from(&b"hi"[..]));
    assert!(block_on(output.write_response(&exchange(GET), &mut response, &never)).unwrap());
    assert!(output.is_complete());
    // This transport cannot end its output alone, which finishing reports;
    // the output is ended either way.
    assert!(is_io(
        block_on(output.finish(&never)),
        io::ErrorKind::Unsupported
    ));
    assert!(!output.is_usable());
    assert_eq!(
        *bytes.lock().unwrap(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"
    );

    // A message cut short leaves output incomplete.
    let mut body = Script::new([data(b"hi")]);
    body.length = Some(4);
    let mut response = Response::new(Status::OK, body);
    let (mut output, _) = crate::support::output();
    assert!(matches!(
        block_on(output.write_response(&exchange(GET), &mut response, &never)),
        Err(Error::LengthMismatch)
    ));
    assert!(!output.is_complete());
}

#[test]
fn a_failed_body_read_is_reported_as_the_bodys_error() {
    let mut response = Response::new(
        Status::OK,
        Script::new([data(b"partial"), Err(io::Error::other("stopped"))]),
    );
    let error = write(GET, &mut response).expect_err("a failed body");
    assert!(
        matches!(&error, Error::Body(source) if source.to_string() == "stopped"),
        "{error:?}"
    );
}

// Interim responses are sent as written, and a 100 Continue sent before a
// switch is not sent again with it.
#[test]
fn an_interim_continue_is_sent_once() {
    const EXPECT: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\nExpect: 100-continue\r\n\r\n";
    let never = Cancellation::never();
    let (mut output, bytes) = output();
    let mut hints = ResponseMetadata::new(Status::EARLY_HINTS);
    hints.fields.add("link", "</style.css>").unwrap();
    for interim in [hints, ResponseMetadata::new(Status::CONTINUE)] {
        block_on(
            output
                .interim(Version::Http11)
                .on_interim_response(interim, &never),
        )
        .unwrap();
    }
    assert!(output.is_usable() && output.is_complete());
    let mut response = Response::new(Status::SWITCHING_PROTOCOLS, Script::new([]));
    response.protocol = Some(Protocol::new("echo").unwrap());
    block_on(output.write_response(&exchange(EXPECT), &mut response, &never)).unwrap();
    assert_eq!(
        *bytes.lock().unwrap(),
        b"HTTP/1.1 103 Early Hints\r\nlink: </style.css>\r\n\r\nHTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 101 Switching Protocols\r\nUpgrade: echo\r\nConnection: upgrade\r\n\r\n"
    );
}

// A body whose one read adds `added` bytes and reports `reported`, with the
// end, or, when it is not `last`, with more to follow. When it `waits`, a
// ready read of one byte comes first, so the writer sends a batch before the
// misreporting read, which only `read` performs. When it `hides` its data,
// a ready read adds it and reports that nothing was ready.
struct Misreporting {
    added: usize,
    reported: usize,
    last: bool,
    length: Option<u64>,
    waits: bool,
    hides: bool,
    started: bool,
}

impl Misreporting {
    fn misreport(&mut self, buffer: &mut BufferList) -> Read {
        buffer.extend(&vec![b'z'; self.added]);
        let end = self.last.then(base_http::body::End::default);
        Read {
            size: self.reported,
            end,
        }
    }
}

impl ReadableBody for Misreporting {
    type Error = io::Error;
    fn length(&self) -> Option<u64> {
        self.length
    }
    fn may_have_trailers(&self) -> bool {
        false
    }
    fn close(&mut self, _: Option<io::Error>) {}
    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, io::Error> {
        if self.hides {
            buffer.extend(&vec![b'z'; self.added]);
            return Ok(None);
        }
        if !self.waits {
            return Ok(Some(self.misreport(buffer)));
        }
        if !std::mem::replace(&mut self.started, true) {
            buffer.extend(b"a");
            return Ok(Some(Read::more(1)));
        }
        Ok(None)
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        Ok(self.misreport(buffer))
    }
}

// A body that misreports what it added, or adds nothing without ending,
// fails the response rather than framing data it cannot place or spinning,
// and the connection is not kept.
#[test]
fn a_body_misreporting_its_reads_fails_the_response() {
    // A body of a known length of at most 1 KiB is read straight after the
    // head, and one longer, or of no known length, into the body buffer.
    for (added, reported, last, length, waits, hides) in [
        (10, 5, true, Some(5), false, false),
        (10, 5, true, None, false, false),
        (5, 10, true, Some(10), false, false),
        (5, 10, false, None, false, false),
        (0, 0, false, None, false, false),
        (0, 0, false, Some(4), false, false),
        (10, 5, true, Some(6), true, false),
        (5, 10, true, Some(11), true, false),
        (0, 0, false, Some(4), true, false),
        (4, 0, false, Some(4), false, true),
        (4, 0, false, Some(4096), false, true),
    ] {
        let body = Misreporting {
            added,
            reported,
            last,
            length,
            waits,
            hides,
            started: false,
        };
        let (mut output, bytes) = output();
        let result = block_on(output.write_response(
            &exchange(GET),
            &mut Response::new(Status::OK, body),
            &Cancellation::never(),
        ));
        let reason = if added == 0 {
            "body read added nothing and did not end"
        } else {
            "body read reported other than it added"
        };
        assert!(is_invalid(result, reason), "{added} {reported}");
        assert!(!output.is_usable());
        // Nothing of the body was sent before the head.
        let sent = bytes.lock().unwrap().clone();
        assert!(sent.is_empty() || sent.starts_with(b"HTTP/1.1 200 OK\r\n"));
    }
}

// A body whose ready read fails.
struct FailingTry;

impl ReadableBody for FailingTry {
    type Error = io::Error;
    fn length(&self) -> Option<u64> {
        Some(4)
    }
    fn may_have_trailers(&self) -> bool {
        false
    }
    fn close(&mut self, _: Option<io::Error>) {}
    fn try_read(&mut self, _: &mut BufferList, _: usize) -> Result<Option<Read>, io::Error> {
        Err(io::Error::other("ready read failed"))
    }
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        unreachable!("the ready read failed")
    }
}

// A short body whose ready read fails, while the head waits in the batch,
// fails the response with the body's error and sends nothing.
#[test]
fn a_short_body_failing_its_ready_read_fails_the_response() {
    let (mut output, bytes) = output();
    let result = block_on(output.write_response(
        &exchange(GET),
        &mut Response::new(Status::OK, FailingTry),
        &Cancellation::never(),
    ));
    assert!(matches!(result, Err(base_http1::Error::Body(_))));
    assert!(!output.is_usable());
    assert!(bytes.lock().unwrap().is_empty());
}
