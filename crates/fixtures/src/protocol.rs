// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The [`protocol_tests!`](crate::protocol_tests) suite, ported from `async-http`'s `AProtocol` shared behaviour.
//!
//! One application, [`App`], serves every case on its own route, so a runner only chooses how to serve and connect: the HTTP version, options and transport. Each case is a standalone `pub async fn` taking the running [`Context`], so a partial implementation can call a subset. The cases address the application through `H: Borrow<App>`, so a test can wrap it to change its behaviour.
use crate::{Context, Latch, Scheduler, body};
use base_http::{
    ClientContext, Fields, Method, Request, Response, ResponseMetadata, Status, Version,
    body::{Available, BodyError, BodyReader, BufferList, BufferedBody, End, Read, ReadableBody},
};
use base_http_server::{Handler, HandlerContext, ServerContext};
use base_scheduler::Cancellation;
use event_listener::{Event, listener};
use futures_lite::future::zip;
use std::{
    borrow::Borrow,
    cell::Cell,
    collections::VecDeque,
    convert::Infallible,
    io,
    sync::{Arc, Mutex},
};

/// The size of the large download, as in `AProtocol`'s "huge body".
pub const LARGE_BODY: u64 = 8 * 1024 * 1024;
/// The size of each direction of the two-way stream in [`duplex_stream`], many times [`DUPLEX_WINDOW`].
pub const DUPLEX_BODY: u64 = 16 * 1024 * 1024;
/// The size of each chunk [`duplex_stream`] uploads.
pub const DUPLEX_CHUNK: usize = 16 * 1024;
const LINK: &str = "</style.css>; rel=preload; as=style";

/// The application serving every protocol case.
///
/// | Route | Response |
/// | --- | --- |
/// | `GET /`, `HEAD /` | `200` with `my-header: my-value` and `{method} {version}` |
/// | `POST /` | `200` streaming the request body back |
/// | `POST /duplex` | `200` streaming the request body back, for the two-way streaming case |
/// | `POST /duplex-chunked` | `200` streaming the request body back with no length and possible trailers, so HTTP/1.1 chunks it |
/// | `POST /length` | `200` with `Content Length: {n}`, the request body's length |
/// | `GET /interim` | `103 Early Hints` with a `link` field to HTTP/1.1 clients, then `200` with `Hello World` |
/// | `POST /request-trailer` | `200` with the request's `etag` trailer, after releasing [`App::request_received`] |
/// | `GET /response-trailer` | `200` with `response trailer`, then an `etag: abcd` trailer once [`App::release_response`] is called |
/// | `GET /large` | `200` with [`LARGE_BODY`] zero bytes |
/// | `GET /broken` | a handler error |
/// | `GET /incorrect-length` | `200` declaring 10 bytes and sending `Borked` |
///
/// Anything else receives `404`.
#[derive(Clone, Debug, Default)]
pub struct App {
    request_received: Latch,
    response_released: Latch,
}

impl App {
    /// A fresh application.
    pub fn new() -> Self {
        Self::default()
    }

    /// Released when `/request-trailer` has received its request head.
    pub fn request_received(&self) -> &Latch {
        &self.request_received
    }

    /// Released by [`App::release_response`]; `/response-trailer` waits for it before its trailer.
    pub fn response_released(&self) -> &Latch {
        &self.response_released
    }

    /// Let `/response-trailer` send its trailer.
    pub fn release_response(&self) {
        self.response_released.release();
    }
}

fn text(status: Status, text: impl Into<Vec<u8>>) -> Response<BufferedBody> {
    Response::new(status, BufferedBody::from(text.into()))
}

impl<'h> Handler<'h, ServerContext> for App {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Reply<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        mut request: Request<B>,
        context: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Reply<B>>, io::Error> {
        let version = request.version.unwrap_or(Version::Http11);
        let path = request.path.as_deref().unwrap_or_default().to_owned();
        let response = match (&request.method, path.as_str()) {
            (method, "/") if *method == Method::GET || *method == Method::HEAD => {
                let mut response = text(Status::OK, format!("{method} {version}"));
                response
                    .fields
                    .add("my-header", "my-value")
                    .expect("valid field");
                response
            }
            (method, "/") if *method == Method::POST => {
                return Ok(Response::new(Status::OK, Reply::Echo(request.body)));
            }
            (_, "/duplex") => {
                return Ok(Response::new(Status::OK, Reply::Echo(request.body)));
            }
            (_, "/duplex-chunked") => {
                return Ok(Response::new(Status::OK, Reply::Stream(request.body)));
            }
            (_, "/length") => {
                let length = request
                    .body
                    .length()
                    .map_or("unknown".into(), |n| n.to_string());
                text(Status::OK, format!("Content Length: {length}"))
            }
            (_, "/interim") => {
                let mut hint = ResponseMetadata::new(Status::EARLY_HINTS);
                hint.fields.add("link", LINK).expect("valid field");
                // HTTP/1.0 has no interim responses, so the server refuses this one; a hint is advisory and its failure does not prevent the final response.
                let _ = context
                    .interim()
                    .send_interim_response(hint, cancellation)
                    .await;
                text(Status::OK, "Hello World")
            }
            (_, "/request-trailer") => {
                self.request_received.release();
                let collected = body::collect(&mut request.body, cancellation)
                    .await
                    .map_err(io::Error::other)?;
                let etag = collected.trailers.as_ref().and_then(|trailers| {
                    trailers
                        .values("etag")
                        .next()
                        .map(|value| String::from_utf8_lossy(value).into_owned())
                });
                text(
                    Status::OK,
                    format!(
                        "{} with etag: {}",
                        String::from_utf8_lossy(&collected.data),
                        etag.unwrap_or_default()
                    ),
                )
            }
            (_, "/response-trailer") => {
                let mut trailers = Fields::new();
                trailers.add("etag", "abcd").expect("valid field");
                let mut response = Response::new(
                    Status::OK,
                    Reply::Staged(Staged::new(
                        [
                            Step::Data(b"response trailer".to_vec()),
                            Step::Wait(self.response_released.clone()),
                            Step::Trailers(trailers),
                        ],
                        None,
                    )),
                );
                response.fields.add("trailer", "etag").expect("valid field");
                return Ok(response);
            }
            (_, "/large") => {
                return Ok(Response::new(
                    Status::OK,
                    Reply::Zeroes(Zeroes::new(LARGE_BODY)),
                ));
            }
            (_, "/broken") => return Err(io::Error::other("simulated failure")),
            (_, "/incorrect-length") => {
                // A wait, though released, is never ready to a try, so the
                // writer sends the head before reading the short body.
                let released = Latch::new();
                released.release();
                return Ok(Response::new(
                    Status::OK,
                    Reply::Staged(Staged::new(
                        [Step::Wait(released), Step::Data(b"Borked".to_vec())],
                        Some(10),
                    )),
                ));
            }
            _ => text(Status::NOT_FOUND, "Not Found"),
        };
        Ok(response.map_body(Reply::Buffered))
    }
}

/// A step of a [`Staged`] body.
#[derive(Clone, Debug)]
pub enum Step {
    /// Give this data.
    Data(Vec<u8>),
    /// Wait for a latch before producing anything further.
    Wait(Latch),
    /// End the body with these trailers.
    Trailers(Fields),
}

/// A body producing scripted steps, waiting on latches between them, with an optional declared length that need not match its data.
#[derive(Clone, Debug)]
pub struct Staged {
    steps: VecDeque<Step>,
    length: Option<u64>,
}

impl Staged {
    /// A body performing `steps` in order, declaring `length`.
    pub fn new(steps: impl IntoIterator<Item = Step>, length: Option<u64>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            length,
        }
    }
}

impl Staged {
    // The steps before the next wait: up to `limit` bytes of data, with the
    // end and any trailers when they follow it at once, trailers or the end,
    // or the latch of a wait that is first. At a limit of 0 data waits, and a
    // known end is reported.
    fn ready(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Read, Latch> {
        loop {
            return match self.steps.pop_front() {
                Some(Step::Wait(latch)) => {
                    self.steps.push_front(Step::Wait(latch.clone()));
                    Err(latch)
                }
                // Empty data adds nothing, which a read must not return.
                Some(Step::Data(data)) if data.is_empty() => continue,
                Some(Step::Data(data)) if limit == 0 => {
                    self.steps.push_front(Step::Data(data));
                    Ok(Read::more(0))
                }
                Some(Step::Data(mut data)) => {
                    if data.len() > limit {
                        self.steps.push_front(Step::Data(data.split_off(limit)));
                    }
                    let size = data.len();
                    buffer.give(data);
                    // The end, when no wait or data follows, comes with the
                    // last data, as a body that knows it reports it.
                    while let Some(Step::Data(data)) = self.steps.front()
                        && data.is_empty()
                    {
                        self.steps.pop_front();
                    }
                    Ok(match self.steps.front() {
                        None => Read::last(size, None),
                        Some(Step::Trailers(_)) => {
                            let Some(Step::Trailers(fields)) = self.steps.pop_front() else {
                                unreachable!("the front step is the trailers")
                            };
                            Read::last(size, Some(fields))
                        }
                        Some(_) => Read::more(size),
                    })
                }
                Some(Step::Trailers(fields)) => Ok(Read::last(0, Some(fields))),
                None => Ok(Read::ended()),
            };
        }
    }
}

impl ReadableBody for Staged {
    type Error = BodyError;

    fn may_have_trailers(&self) -> bool {
        self.steps
            .iter()
            .any(|step| matches!(step, Step::Trailers(_)))
    }

    fn is_empty(&self) -> bool {
        self.steps.iter().all(|step| matches!(step, Step::Wait(_)))
    }

    fn length(&self) -> Option<u64> {
        self.length
    }

    fn close(&mut self, _: Option<BodyError>) {
        self.steps.clear();
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        cancellation.check()?;
        // A limit of 0 returns at once, without waiting: a known end, or
        // else nothing.
        if limit == 0 {
            return Ok(self.ready(buffer, 0).unwrap_or(Read::more(0)));
        }
        loop {
            // A wait that is first stays queued until it completes, so a
            // dropped read does not skip it.
            match self.ready(buffer, limit) {
                Ok(read) => return Ok(read),
                Err(latch) => {
                    latch.wait(cancellation).await?;
                    self.steps.pop_front();
                }
            }
        }
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        Ok(match self.ready(buffer, limit) {
            Ok(read) if read.size != 0 || read.is_end() => Some(read),
            _ => None,
        })
    }
}

/// The body of an [`App`] response.
#[derive(Debug)]
pub enum Reply<B> {
    /// A static body.
    Buffered(BufferedBody),
    /// The request body, streamed back.
    Echo(B),
    /// The request body, streamed back without its length and reporting that it may have trailers, so an HTTP/1.1 response is chunked.
    Stream(B),
    /// A scripted body.
    Staged(Staged),
    /// Zero bytes, produced on demand.
    Zeroes(Zeroes),
}

/// A body of zero bytes produced on demand, which reports its total length however much remains.
#[derive(Debug)]
pub struct Zeroes {
    length: u64,
    remaining: u64,
}

impl Zeroes {
    /// A body of `length` zero bytes.
    pub fn new(length: u64) -> Self {
        Self {
            length,
            remaining: length,
        }
    }

    // Fill the buffer's spare room with zeroes, at most `limit` bytes,
    // returning what it read, or `None` when `limit` is 0 and the end is not
    // reached.
    fn read(&mut self, buffer: &mut BufferList, limit: usize) -> Option<Read> {
        let mut size = 0;
        if self.remaining != 0 {
            if limit == 0 {
                return None;
            }
            let wanted = usize::try_from(self.remaining)
                .unwrap_or(usize::MAX)
                .min(limit);
            let spare = buffer.spare_up_to(wanted);
            size = spare.len().min(wanted);
            spare[..size].fill(0);
            buffer.filled(size);
            self.remaining -= size as u64;
        }
        Some(match self.remaining {
            0 => Read::last(size, None),
            _ => Read::more(size),
        })
    }
}

impl<B: ReadableBody> ReadableBody for Reply<B> {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        match self {
            Self::Buffered(body) => body.is_empty(),
            Self::Echo(body) | Self::Stream(body) => body.is_empty(),
            Self::Staged(body) => body.is_empty(),
            Self::Zeroes(body) => body.remaining == 0,
        }
    }

    fn length(&self) -> Option<u64> {
        match self {
            Self::Buffered(body) => body.length(),
            Self::Echo(body) => body.length(),
            Self::Stream(_) => None,
            Self::Staged(body) => body.length(),
            Self::Zeroes(body) => Some(body.length),
        }
    }

    fn may_have_trailers(&self) -> bool {
        match self {
            Self::Buffered(body) => body.may_have_trailers(),
            Self::Echo(body) => body.may_have_trailers(),
            Self::Stream(_) => true,
            Self::Staged(body) => body.may_have_trailers(),
            Self::Zeroes(_) => false,
        }
    }

    fn close(&mut self, error: Option<BodyError>) {
        match self {
            Self::Buffered(body) => body.close(None),
            Self::Echo(body) | Self::Stream(body) => body.close(None),
            Self::Staged(body) => body.close(error),
            Self::Zeroes(body) => body.remaining = 0,
        }
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        match self {
            Self::Buffered(body) => Ok(body.read(buffer, limit, cancellation).await?),
            Self::Echo(body) | Self::Stream(body) => body
                .read(buffer, limit, cancellation)
                .await
                .map_err(BodyError::new),
            Self::Staged(body) => body.read(buffer, limit, cancellation).await,
            Self::Zeroes(body) => {
                cancellation.check()?;
                Ok(body.read(buffer, limit).unwrap_or(Read::more(0)))
            }
        }
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        match self {
            Self::Buffered(body) => body.try_read(buffer, limit).map_err(Into::into),
            Self::Echo(body) | Self::Stream(body) => {
                body.try_read(buffer, limit).map_err(BodyError::new)
            }
            Self::Staged(body) => body.try_read(buffer, limit),
            Self::Zeroes(body) => Ok(body.read(buffer, limit)),
        }
    }

    fn available(&self) -> Available {
        match self {
            Self::Buffered(body) => body.available(),
            Self::Echo(body) | Self::Stream(body) => body.available(),
            Self::Staged(_) | Self::Zeroes(_) => Available::UNKNOWN,
        }
    }
}

fn never() -> Cancellation {
    Cancellation::never()
}

/// A GET succeeds with a known content length, the application's field and its version.
pub async fn get<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let mut response = context
        .client()
        .call(
            context.request(Method::GET, "/", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("GET /");
    let expected = format!("GET {}", context.version());
    assert_eq!(response.status, Status::OK);
    assert_eq!(
        response.fields.values("my-header").collect::<Vec<_>>(),
        [b"my-value".as_slice()],
        "the application's field"
    );
    assert_eq!(response.body.length(), Some(expected.len() as u64));
    assert_eq!(body::payload(&mut response.body).await, expected.as_bytes());
}

/// A HEAD succeeds with an empty body that keeps the representation's length.
pub async fn head<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let mut response = context
        .client()
        .call(
            context.request(Method::HEAD, "/", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("HEAD /");
    assert_eq!(response.status, Status::OK);
    assert!(
        response.body.is_empty(),
        "a HEAD response body must be empty"
    );
    let expected = format!("HEAD {}", context.version());
    assert_eq!(
        response.body.length(),
        Some(expected.len() as u64),
        "the representation length of a HEAD response"
    );
    assert!(body::payload(&mut response.body).await.is_empty());
}

/// A POST streams its body back.
pub async fn post<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let upload = BufferedBody::new([b"Hello".to_vec(), b" ".to_vec(), b"World".to_vec()]);
    let mut response = context
        .client()
        .call(context.request(Method::POST, "/", upload), &never())
        .await
        .expect("POST /");
    assert_eq!(response.status, Status::OK);
    assert_eq!(
        body::payload(&mut response.body).await,
        b"Hello World",
        "the echoed body"
    );
}

/// The data of the two-way stream from `offset`: a pattern with a period of 251 bytes, which does not divide the chunk size, so a lost, repeated or reordered chunk changes the data or its length.
pub fn duplex_data(offset: u64, length: usize) -> Vec<u8> {
    // Copy whole periods rather than computing each byte: per-byte work dominates the parallel two-way cases under coverage instrumentation.
    let mut data = Vec::with_capacity(length);
    let mut start = (offset % DUPLEX_PERIOD.len() as u64) as usize;
    while data.len() < length {
        let end = DUPLEX_PERIOD.len().min(start + length - data.len());
        data.extend_from_slice(&DUPLEX_PERIOD[start..end]);
        start = 0;
    }
    data
}

// One period of the two-way stream's data.
const DUPLEX_PERIOD: [u8; 251] = {
    let mut period = [0; 251];
    let mut index = 0;
    while index < period.len() {
        period[index] = index as u8;
        index += 1;
    }
    period
};

/// How far, in bytes, the upload of [`duplex_stream`] and [`duplex_chunked_stream`] may run ahead of the echo it has received: a few chunks, far less than the stream.
pub const DUPLEX_WINDOW: u64 = 4 * DUPLEX_CHUNK as u64;

/// A request body streams up while its echo streams down at the same time, each [`DUPLEX_BODY`] long.
///
/// The upload never runs more than [`DUPLEX_WINDOW`] ahead of the echo the test has received, so the exchange can only finish if the client delivers the response while it is still sending the request, and the server echoes the request while it is still receiving it. A client which finished its upload before reading the echo, or a server which read the whole request before replying, stalls the exchange until the test's deadline, whatever the sockets buffer. The request declares its length, so it is sent with `Content-Length` over every version, and so is the echo, an incoming body of known length. Over HTTP/1 that length frames it, so it has no trailers; over HTTP/2 any body may end with trailers.
pub async fn duplex_stream<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let http2 = context.version() == Version::Http2;
    duplex(context, "/duplex", |may_have_trailers, length| {
        // The request's known length frames it, and the echo inherits it.
        assert!(
            may_have_trailers == http2 && length == Some(DUPLEX_BODY),
            "the echo's framing: may have trailers {may_have_trailers}, length {length:?}"
        );
    })
    .await;
}

/// As [`duplex_stream`], but the server streams the echo back as a body of unknown length which may have trailers, so over HTTP/1.1 the response is chunked while the fixed-length request is still being received. HTTP/1.0 has no chunked framing, so there the echo is close-delimited. HTTP/2 frames every body the same way.
pub async fn duplex_chunked_stream<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let trailers = matches!(context.version(), Version::Http11 | Version::Http2);
    duplex(context, "/duplex-chunked", |may_have_trailers, length| {
        // Only a chunked or HTTP/2 incoming body may have trailers; none of them has a length.
        assert!(
            may_have_trailers == trailers && length.is_none(),
            "the echo's framing: may have trailers {may_have_trailers}, length {length:?}"
        );
    })
    .await;
}

// The two-way stream through `path`, passing the response body's `may_have_trailers` and length to `framing` before reading it.
async fn duplex<S: Scheduler, H: Borrow<App>>(
    context: &Context<'_, S, H>,
    path: &str,
    framing: impl FnOnce(bool, Option<u64>),
) {
    let (upload, mut writer) = BodyReader::with_length(4 * DUPLEX_CHUNK, 4, DUPLEX_BODY);
    let request = context.request(Method::POST, path, upload);
    let received = Cell::new(0);
    let progress = Event::new();
    let produce = async {
        let mut offset = 0;
        while offset < DUPLEX_BODY {
            // Wait for the echo to catch up to within the window.
            // The consumer runs in this task, so the echo cannot advance between the check and the listener's registration.
            while offset > received.get() + DUPLEX_WINDOW {
                listener!(progress => echoed);
                echoed.await;
            }
            writer
                .write(
                    &mut BufferList::from(duplex_data(offset, DUPLEX_CHUNK)),
                    None,
                    &never(),
                )
                .await
                .expect("write the request body");
            offset += DUPLEX_CHUNK as u64;
        }
        writer.close_write(None);
    };
    let consume = async {
        let mut response = context
            .client()
            .call(request, &never())
            .await
            .expect("POST to the two-way stream");
        assert_eq!(response.status, Status::OK);
        framing(response.body.may_have_trailers(), response.body.length());
        let mut echoed = Vec::new();
        let mut buffer = BufferList::new();
        let read = loop {
            match response.body.read(&mut buffer, usize::MAX, &never()).await {
                Ok(next) => {
                    while !buffer.is_empty() {
                        echoed.extend_from_slice(buffer.front().unwrap_or_default());
                        let n = buffer.front().unwrap_or_default().len();
                        buffer.advance(n);
                    }
                    received.set(echoed.len() as u64);
                    progress.notify(usize::MAX);
                    if next.is_end() {
                        break Ok(());
                    }
                }
                Err(error) => break Err(error),
            }
        };
        let intact = read.is_ok()
            && echoed.len() as u64 == DUPLEX_BODY
            && echoed == duplex_data(0, echoed.len());
        // Report the length or error rather than the data.
        assert!(
            intact,
            "the echoed stream: {} of {DUPLEX_BODY} bytes, {read:?}",
            echoed.len()
        );
    };
    zip(produce, consume).await;
}

/// The server observes a request body's length.
pub async fn request_length<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let upload = BufferedBody::from(b"Hello World!".to_vec());
    let mut response = context
        .client()
        .call(context.request(Method::POST, "/length", upload), &never())
        .await
        .expect("POST /length");
    assert_eq!(response.body.length(), Some(18));
    assert_eq!(
        body::payload(&mut response.body).await,
        b"Content Length: 12",
        "the request length the server observed"
    );
}

/// An informational response reaches the client's observer before the final response, over HTTP/1.1; HTTP/1.0 has none.
pub async fn interim_response<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observer = observed.clone();
    let mut client_context = ClientContext::new(move |metadata: ResponseMetadata| {
        let link = metadata.fields.values("link").next().map(<[u8]>::to_vec);
        observer.lock().unwrap().push((metadata.status, link));
        async { Ok::<_, Infallible>(()) }
    });
    // The client implements the shared request interface for a client context.
    let mut response = Handler::call(
        context.client(),
        context.request(Method::GET, "/interim", BufferedBody::default()),
        &mut client_context,
        &never(),
    )
    .await
    .expect("GET /interim");
    assert_eq!(response.status, Status::OK);
    assert_eq!(body::payload(&mut response.body).await, b"Hello World");
    let expected = match context.version() {
        Version::Http10 => vec![],
        _ => vec![(Status::EARLY_HINTS, Some(LINK.as_bytes().to_vec()))],
    };
    assert_eq!(
        *observed.lock().unwrap(),
        expected,
        "the interim responses observed"
    );
}

/// A large body downloads completely.
pub async fn large_body<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let mut response = context
        .client()
        .call(
            context.request(Method::GET, "/large", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("GET /large");
    assert_eq!(response.status, Status::OK);
    assert_eq!(response.body.length(), Some(LARGE_BODY));
    let data = body::payload(&mut response.body).await;
    assert_eq!(data.len() as u64, LARGE_BODY);
    assert!(data.iter().all(|byte| *byte == 0), "unexpected data");
}

/// A failing handler produces a server error, and the client can still make further requests.
pub async fn broken_server<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let mut response = context
        .client()
        .call(
            context.request(Method::GET, "/broken", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("GET /broken");
    assert_eq!(
        response.status,
        Status::INTERNAL_SERVER_ERROR,
        "the status of a failing handler"
    );
    assert!(body::payload(&mut response.body).await.is_empty());
    get(context).await;
}

/// A response body shorter than its declared length fails the client's read.
///
/// Over HTTP/1 the server abandons the connection, so the cause depends on the transport: plaintext reports a truncated message, and TLS reports the missing close notification instead, as an I/O error of kind `UnexpectedEof`. Over HTTP/2 the server resets the stream alone, with `INTERNAL_ERROR`, over either transport.
pub async fn incorrect_length<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let mut response = context
        .client()
        .call(
            context.request(Method::GET, "/incorrect-length", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("GET /incorrect-length");
    assert_eq!(response.status, Status::OK);
    assert_eq!(response.body.length(), Some(10));
    let error = body::collect(&mut response.body, &never())
        .await
        .expect_err("a truncated body must fail");
    let chain = crate::error_chain(&error);
    let scheme = context.endpoint().scheme();
    let cause = if context.version() == Version::Http2 {
        innermost(&chain, "reset by the peer with INTERNAL_ERROR")
    } else if scheme == "http" {
        innermost(&chain, "truncated HTTP/1 message")
    } else {
        // TLS reports the missing close notification by its kind, since its
        // message is rustls's own.
        assert_eq!(scheme, "https", "a known scheme");
        let error: &(dyn std::error::Error + 'static) = &error;
        std::iter::successors(Some(error), |error| error.source())
            .filter_map(|error| error.downcast_ref::<std::io::Error>())
            .any(|error| error.kind() == std::io::ErrorKind::UnexpectedEof)
    };
    assert!(cause, "unexpected failure: {chain:?}");
}

// Whether the innermost of `chain`'s messages contains `expected`.
fn innermost(chain: &[String], expected: &str) -> bool {
    chain.last().expect("an error message").contains(expected)
}

/// A request trailer sent after the server has received the request head reaches the handler over HTTP/1.1. HTTP/1.0 cannot frame trailers, so the client sends the data with its length and the handler receives no trailer.
pub async fn request_trailer<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let app: &App = context.handler().borrow();
    let http10 = context.version() == Version::Http10;
    let (upload, mut writer) = if http10 {
        BodyReader::with_length(1024, 4, 5)
    } else {
        BodyReader::bounded(1024, 4)
    };
    let mut request = context.request(Method::POST, "/request-trailer", upload);
    request.fields.add("trailer", "etag").expect("valid field");
    let produce = async {
        writer
            .write_all(b"Hello", &never())
            .await
            .expect("write the request body");
        app.request_received()
            .wait(&never())
            .await
            .expect("wait for the request");
        let mut trailers = Fields::new();
        trailers.add("etag", "abcd").expect("valid field");
        writer
            .write(
                &mut BufferList::new(),
                Some(End::with_trailers(trailers)),
                &never(),
            )
            .await
            .expect("write the request trailer");
    };
    let (response, ()) = zip(context.client().call(request, &never()), produce).await;
    let mut response = response.expect("POST /request-trailer");
    assert_eq!(response.status, Status::OK);
    let expected = if http10 {
        "Hello with etag: "
    } else {
        "Hello with etag: abcd"
    };
    assert_eq!(
        body::payload(&mut response.body).await,
        expected.as_bytes(),
        "the request data and trailer the handler received"
    );
}

/// A response trailer, sent after the client has received the response head and data, reaches the client after the data over HTTP/1.1. HTTP/1.0 cannot frame trailers, so the server drops it and the client receives the data alone.
pub async fn response_trailer<S: Scheduler, H: Borrow<App>>(context: &Context<'_, S, H>) {
    let app: &App = context.handler().borrow();
    let mut response = context
        .client()
        .call(
            context.request(Method::GET, "/response-trailer", BufferedBody::default()),
            &never(),
        )
        .await
        .expect("GET /response-trailer");
    let http10 = context.version() == Version::Http10;
    assert_eq!(response.status, Status::OK);
    assert!(response.fields.contains("trailer"));
    assert!(!response.fields.contains("etag"));
    let mut buffer = BufferList::new();
    let read = response
        .body
        .read(&mut buffer, usize::MAX, &never())
        .await
        .expect("read data");
    assert!(
        buffer.front().unwrap_or_default() == b"response trailer" && read == Read::more(16),
        "unexpected read: {buffer:?}, {read:?}"
    );
    app.release_response();
    let collected = body::collect(&mut response.body, &never())
        .await
        .expect("read the trailer");
    assert!(collected.data.is_empty(), "data after the response trailer");
    let etags: Vec<&[u8]> = collected
        .trailers
        .iter()
        .flat_map(|trailers| trailers.values("etag"))
        .collect();
    let expected: &[&[u8]] = if http10 { &[] } else { &[b"abcd"] };
    assert_eq!(etags, expected, "the response trailer");
}

/// Generate `#[test]` functions for the version-independent protocol cases, ported from `async-http`'s `AProtocol`.
///
/// The runner receives a fresh [`App`] and an async closure taking the running [`Context`]. It chooses the version, options and transport, typically by serving the application with a [`ServerFixture`](crate::ServerFixture), and owns the deadline. [`ServerFixture::run`](crate::ServerFixture::run) runs the server, the client and the case on the test's thread, which is reproducible; [`ServerFixture::run_spawned`](crate::ServerFixture::run_spawned) runs the server on the scheduler's workers in parallel with the client, which can expose cross-thread wake-up bugs and races. Invoke it inside a dedicated module:
///
/// ```
/// use base_http::Version;
/// use base_http_fixtures::{Context, ServerFixture, protocol::App};
/// use base_scheduler_native::NativeScheduler;
///
/// fn http10(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
///     ServerFixture::new()
///         .handler(app)
///         .version(Version::Http10)
///         .run(test);
/// }
///
/// mod http10 {
///     base_http_fixtures::protocol_tests!(run: super::http10);
/// }
///
/// // The same cases with the server spawned onto the scheduler's workers, in parallel with the client.
/// fn http10_spawned(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
///     ServerFixture::new()
///         .handler(app)
///         .version(Version::Http10)
///         .run_spawned(test);
/// }
///
/// mod http10_spawned {
///     base_http_fixtures::protocol_tests!(run: super::http10_spawned);
/// }
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! protocol_tests {
    (run: $run:path $(,)?) => {
        $crate::__protocol_cases! { $run;
            get,
            head,
            post,
            request_length,
            interim_response,
            large_body,
            broken_server,
            incorrect_length,
            duplex_stream,
            duplex_chunked_stream,
        }
    };
}

/// Generate `#[test]` functions for the trailer cases. Over HTTP/1.0, which cannot frame trailers, they check that trailers are dropped and the data arrives intact. The runner is as for [`protocol_tests!`](crate::protocol_tests).
#[macro_export]
macro_rules! protocol_trailer_tests {
    (run: $run:path $(,)?) => {
        $crate::__protocol_cases! { $run;
            request_trailer,
            response_trailer,
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __protocol_cases {
    ($run:path; $($name:ident),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                $run(
                    $crate::protocol::App::new(),
                    async |context| $crate::protocol::$name(context).await,
                );
            }
        )+
    };
}
