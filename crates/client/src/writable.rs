// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Imperative HTTP/1 output with direct, independently owned codec directions,
//! and HTTP/2's, through streams of the connection's driver.
#[cfg(feature = "http2")]
pub(crate) mod http2;

use crate::{
    Client, Error,
    driver::{CancelOnDrop, Pending, checked, lock},
    observer::{Interim, Observer},
    reuse::{Cache, Entry, Recycle, Reused},
    sink::{BoxedWrite, IdleOwner, Owner, owned_sink},
};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    InterimHandler, InterimResponses, Method, Path, RequestMetadata, Response, ResponseMetadata,
    Status,
    body::{BufferList, DynReadableBody, End, Read, ReadableBody, WritableBody},
};
use base_http1::{DetachedBody, RequestWriter, ResponseReader};
use base_scheduler::Cancellation;
use futures_util::{Sink, SinkExt, task::AtomicWaker};
use pin_project_lite::pin_project;
use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    task::{Context, Poll},
};

trait Push: Sink<Cancellation, Error = Error> + IdleOwner + Recycle {}
impl<T: Sink<Cancellation, Error = Error> + IdleOwner + Recycle> Push for T {}

/// The request writer a sink owns, with the buffer `call`'s upload writes from
/// and the end, when its data is the body's last: filled while the sink is idle, and moved into
/// the write, so that a write in progress keeps its data and the end however
/// its caller's future is dropped. An imperative write instead sends from its
/// caller's buffer, through [`Owner::write_from`].
struct Writer<'scope, W> {
    output: Return<'scope, RequestWriter<W>>,
    buffer: BufferList,
    end: Option<End>,
    /// The client's lifetime, checked around each write.
    lifetime: Cancellation,
}

impl<W: WritableStream> Writer<'_, W> {
    // Write the caller's `buffer`, then `end`.
    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        send(&mut self.output, &self.lifetime, buffer, end, cancellation).await
    }
}

// Write `buffer`, then `end`, checking the client's lifetime and the write's
// cancellation around it, and return the request writer to its connection
// after the end.
async fn send<W: WritableStream>(
    output: &mut Return<'_, RequestWriter<W>>,
    lifetime: &Cancellation,
    buffer: &mut BufferList,
    end: Option<End>,
    cancellation: &Cancellation,
) -> Result<(), Error> {
    let ends = end.is_some();
    let exchange = &output.completion.cancellation;
    let writer = output
        .value
        .as_mut()
        .expect("request output drops its sink after the end");
    let mut transport = false;
    let result = checked(
        checked(
            async {
                writer.write(buffer, end, exchange).await.map_err(|error| {
                    transport = is_transport(&error);
                    Error::from(error)
                })
            },
            cancellation,
        ),
        lifetime,
    )
    .await;
    if let Err(error) = result {
        if transport {
            output.fail(error.clone());
        }
        return Err(error);
    }
    if ends {
        output.complete();
    }
    Ok(())
}

/// Whether a request writer's failure is its transport's, which ends the
/// output but leaves the response to be read, rather than the exchange's own.
pub(crate) fn is_transport(error: &base_http1::Error) -> bool {
    matches!(error, base_http1::Error::Io(_))
}

impl<W: WritableStream> Owner for Writer<'_, W> {
    fn upload(&mut self) -> (&mut BufferList, &mut Option<End>) {
        (&mut self.buffer, &mut self.end)
    }
    fn write_from<'a>(
        &'a mut self,
        buffer: &'a mut BufferList,
        end: Option<End>,
        cancellation: &'a Cancellation,
    ) -> BoxedWrite<'a> {
        Box::pin(self.write(buffer, end, cancellation))
    }
}
/// A response's input: its head read first, then its body, whose reads are
/// boxed through [`DynReadableBody`] since its transport's type is hidden.
trait Input {
    fn poll_head(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<Head, Error>>;
    /// The body, once the head is read and while the response body holds
    /// its input.
    fn body(self: Pin<&mut Self>) -> &mut dyn DynReadableBody<Error = Error>;
}

trait Receive: Input + Recycle {}
impl<T: Input + Recycle> Receive for T {}

impl<F: Input> Input for Entry<F> {
    fn poll_head(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<Head, Error>> {
        self.work().poll_head(cx)
    }
    fn body(self: Pin<&mut Self>) -> &mut dyn DynReadableBody<Error = Error> {
        self.work().body()
    }
}

/// A response head, with what its body declares.
struct Head {
    metadata: ResponseMetadata,
    length: Option<u64>,
    trailers: bool,
    empty: bool,
}

/// What reading a response head leaves: the response head, and its body.
struct HeadRead<B> {
    metadata: ResponseMetadata,
    body: B,
}

/// A response body holding its connection's input, which it returns once
/// it ends.
trait Held: ReadableBody<Error = Error> {
    /// Return the input, the body having ended.
    fn complete(&mut self);

    // After a read: an ended body returns its input.
    fn settle<T>(
        &mut self,
        result: Result<T, Error>,
        end: impl Fn(&T) -> bool,
    ) -> Result<T, Error> {
        if result.as_ref().is_ok_and(end) {
            self.complete();
        }
        result
    }
}

/// A response body's input: the connection's reader, which it reads, and the
/// body's framing, with the exchange's cancellations. An ended body returns
/// the reader to its connection; one dropped before its end retires it.
struct ResponseInput<'scope, R> {
    input: Return<'scope, ResponseReader<R>>,
    body: DetachedBody,
    lifetime: Cancellation,
    cancellation: Cancellation,
}

impl<R: ReadableStream + Send> Held for ResponseInput<'_, R> {
    fn complete(&mut self) {
        self.input.complete();
    }
}

impl<R: ReadableStream + Send> ReadableBody for ResponseInput<'_, R> {
    type Error = Error;

    fn length(&self) -> Option<u64> {
        self.body.length()
    }

    fn may_have_trailers(&self) -> bool {
        self.body.may_have_trailers()
    }

    fn is_empty(&self) -> bool {
        self.body.is_empty()
    }

    /// Abandon the exchange.
    fn close(&mut self, _error: Option<Error>) {
        self.cancellation.cancel();
    }

    /// Socket reads observe the exchange's cancellation; the caller's and the
    /// client's are checked around them.
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        let result = {
            let ResponseInput {
                input,
                body,
                lifetime,
                cancellation: exchange,
            } = self;
            let reader = input
                .value
                .as_mut()
                .expect("a reading body holds its input");
            checked(
                checked(
                    async {
                        reader
                            .read_body(body, buffer, limit, exchange)
                            .await
                            .map_err(Error::from)
                    },
                    lifetime,
                ),
                cancellation,
            )
            .await
        };
        self.settle(result, Read::is_end)
    }

    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, Error> {
        let reader = self
            .input
            .value
            .as_mut()
            .expect("a reading body holds its input");
        let result = reader
            .try_read_body(&mut self.body, buffer, limit)
            .map_err(Error::from);
        self.settle(result, |read| read.as_ref().is_some_and(Read::is_end))
    }
}

pin_project! {
    #[project = ReceivingProjection]
    enum Receiving<B, F> {
        Head { #[pin] future: F },
        Body { body: B },
        Done,
    }
}

impl<B, F> Input for Receiving<B, F>
where
    B: Held,
    F: Future<Output = Result<HeadRead<B>, Error>>,
{
    fn poll_head(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<Head, Error>> {
        let ReceivingProjection::Head { future } = self.as_mut().project() else {
            unreachable!("a response head is read once");
        };
        let result = std::task::ready!(future.poll(cx));
        // From here the state is set in place, which drops the old one there,
        // rather than replaced, which would return it to be dropped.
        let HeadRead { metadata, mut body } = match result {
            Ok(read) => read,
            Err(error) => {
                self.set(Self::Done);
                return Poll::Ready(Err(error));
            }
        };
        let head = Head {
            metadata,
            length: body.length(),
            trailers: body.may_have_trailers(),
            empty: body.is_empty(),
        };
        if head.empty {
            // The decoder has already returned its input direction.
            body.complete();
            self.set(Self::Done);
        } else {
            self.set(Self::Body { body });
        }
        Poll::Ready(Ok(head))
    }

    fn body(self: Pin<&mut Self>) -> &mut dyn DynReadableBody<Error = Error> {
        match self.project() {
            ReceivingProjection::Body { body } => body,
            _ => unreachable!("a response body holds its input only while it reads"),
        }
    }
}

pub(crate) trait OpeningOperation<'scope>:
    Future<Output = Result<WritableRequest<'scope>, Error>> + Recycle
{
}
impl<'scope, T: Future<Output = Result<WritableRequest<'scope>, Error>> + Recycle>
    OpeningOperation<'scope> for T
{
}
type PushSink<'scope> = Reused<dyn Push + Send + 'scope>;
type ResponseStream<'scope> = Reused<dyn Receive + Send + 'scope>;
pub(crate) type Opening<'scope> = Reused<dyn OpeningOperation<'scope> + Send + 'scope>;
pub(crate) type OpenFactory<'scope, R, W> = Box<
    dyn Fn(
            Return<'scope, ResponseReader<R>>,
            Return<'scope, RequestWriter<W>>,
            RequestMetadata,
            Box<dyn Observer + 'scope>,
            Cancellation,
        ) -> Opening<'scope>
        + Send
        + Sync
        + 'scope,
>;

pub(crate) fn failed_open<'scope>(error: Error) -> Opening<'scope> {
    Reused::new(Cache::new().take(|| std::future::ready(Err(error))))
}

impl<'scope> Client<'scope> {
    /// Acquire a connection and send metadata for an imperative upload.
    /// Unknown length uses chunked HTTP/1.1 framing. Drive the client driver
    /// concurrently for establishment, TLS progress and cleanup. Established
    /// plaintext requests run entirely in the calling future.
    pub async fn open(
        &self,
        method: Method,
        path: impl Into<Path>,
        cancellation: &Cancellation,
    ) -> Result<WritableRequest<'scope>, Error> {
        let mut metadata = RequestMetadata::new(method);
        metadata.path = Some(path.into());
        self.open_request(metadata, cancellation).await
    }

    /// Open with explicit fields, authority and optional content length.
    /// A request with a `protocol`, or a CONNECT, opens a tunnel. Once its
    /// response has switched, a 101 with the protocol or a 2xx to CONNECT,
    /// the writer sends the tunnel's bytes raw, while the response body reads
    /// the peer's. Until then a write with data fails with
    /// `Error::Unsupported("writing a tunnel before its response has
    /// switched")`, and after a declined switch with
    /// `Error::Unsupported("writing a tunnel whose switch was declined")`,
    /// sending nothing, so that the server never reads the tunnel's bytes as
    /// a request; ending the output sends nothing either. The connection is
    /// retired after it. Tunnels open over HTTP/1 only, so far: over an HTTP/2 connection
    /// the request fails with `Error::Unsupported("tunnels over HTTP/2")`,
    /// and the connection keeps serving. The version is known only once a
    /// connection is chosen, so with none pooled the client may dial and
    /// negotiate HTTP/2 only to refuse the tunnel. Automatic request replay remains
    /// unsupported.
    pub async fn open_request(
        &self,
        metadata: RequestMetadata,
        cancellation: &Cancellation,
    ) -> Result<WritableRequest<'scope>, Error> {
        self.open_request_with_interim(
            metadata,
            |_: ResponseMetadata| async { Ok::<_, Infallible>(()) },
            cancellation,
        )
        .await
    }

    /// Observe informational responses while the pending response is polled.
    /// Opening and writing alone do not read input or wait for 100 Continue.
    pub async fn open_request_with_interim<I: InterimHandler + 'scope>(
        &self,
        mut metadata: RequestMetadata,
        interim: I,
        cancellation: &Cancellation,
    ) -> Result<WritableRequest<'scope>, Error> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // A tunnel, a CONNECT or an upgrade naming its protocol, is opened
        // as any request is, its head sent without a body; once the response
        // has switched, the writer sends the tunnel's bytes raw, refusing
        // them before, and the response body reads them, and the connection
        // is retired after it.
        // An `Upgrade` field without a protocol is not one the client can
        // follow.
        if metadata.protocol.is_none() && metadata.fields.contains("upgrade") {
            return Err(Error::Unsupported("upgrades without a protocol"));
        }
        if metadata
            .scheme
            .as_deref()
            .is_some_and(|scheme| scheme != self.scheme())
        {
            return Err(Error::Unsupported(
                "request scheme does not match the endpoint",
            ));
        }
        metadata.scheme.get_or_insert_with(|| self.request_scheme());
        metadata
            .authority
            .get_or_insert_with(|| self.authority.clone());
        let pending = Pending::new(self.queue.clone())?;
        let lifetime = match self.context.lifetime() {
            Some(lifetime) => lifetime,
            None => {
                self.context
                    .published_lifetime(&self.queue, cancellation)
                    .await?
            }
        };
        // A stop ends acquisition, while the exchange, once open, finishes
        // under the driver's I/O signal until the stop is forced.
        let local = lifetime.io.child();
        let mut guard = CancelOnDrop(local.clone(), true);
        let active = checked(
            checked(self.context.acquire(&local), &lifetime.stop),
            cancellation,
        )
        .await
        .map_err(|error| match error {
            // A dropped driver, or a stop not yet forced, closed the client to
            // new calls; a forced or cancelled one reports cancellation.
            Error::Cancelled
                if !cancellation.is_cancelled()
                    && (self.queue.is_abandoned()
                        || (lifetime.stop.is_cancelled() && !lifetime.io.is_cancelled())) =>
            {
                Error::Closed
            }
            error => error,
        })?;
        let connection = active.clone_handle();
        let opening = Open {
            metadata,
            interim: Box::new(interim),
            active,
            pending,
            cancellation: local,
            lifetime: cancellation.clone(),
        };
        let result = checked(connection.open(opening), cancellation).await?;
        guard.1 = false;
        Ok(result)
    }
}

/// An active request, distinct from the semantic `Request<B>` message value.
/// Writes drive HTTP output. `finish` consumes this handle and returns the
/// response. `split` permits independent upload and response consumption.
/// Sequential upload can deadlock against a peer which blocks on response
/// output before consuming the request; proxies must drive both directions.
#[must_use = "finish or split the request; dropping it abandons the exchange"]
pub struct WritableRequest<'scope> {
    output: RequestBodyWriter<'scope>,
    response: PendingResponse<'scope>,
}
impl<'scope> WritableRequest<'scope> {
    /// Write all of the buffer's data, then `end`, if given, as
    /// [`RequestBodyWriter::write`] does.
    pub async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.output.write(buffer, end, cancellation).await
    }
    /// Write a copy of `bytes`.
    pub async fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.output.write_all(bytes, cancellation).await
    }
    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.output.flush(cancellation).await
    }
    pub fn split(self) -> (RequestBodyWriter<'scope>, PendingResponse<'scope>) {
        (self.output, self.response)
    }
    /// Complete output, then read final response metadata. For early responses
    /// or simultaneous streaming, split and poll both directions concurrently.
    pub async fn finish(
        self,
        cancellation: &Cancellation,
    ) -> Result<Response<StreamingResponseBody<'scope>>, Error> {
        let (output, response) = self.split();
        output.finish(cancellation).await?;
        checked(response, cancellation).await
    }
}

/// Direct request output. Each write sends from the caller's buffer, without a
/// copy, through one boxed write, since the sink that owns the request writer
/// hides its type; no producer queue is crossed.
#[must_use = "finish request output or explicitly abort it"]
pub struct RequestBodyWriter<'scope> {
    sink: Option<PushSink<'scope>>,
    exchange: Arc<ExchangeCompletion<'scope>>,
    ended: bool,
    completion: Option<Result<(), Error>>,
}
struct Writing<'a, 'scope> {
    sink: &'a mut Option<PushSink<'scope>>,
    exchange: &'a ExchangeCompletion<'scope>,
    armed: bool,
}
impl Drop for Writing<'_, '_> {
    fn drop(&mut self) {
        if self.armed {
            // An output whose transport failed has ended without cancelling
            // its exchange, whose response may still be read.
            if !self.exchange.is_failed() {
                self.exchange.cancellation.cancel();
            }
            self.sink.take();
        }
    }
}
impl RequestBodyWriter<'_> {
    /// Write all of the buffer's data, advancing the buffer, and finish the
    /// request when `end` is given, with its trailers. The data is sent
    /// from the caller's buffer, with its chunk's framing in one vectored
    /// write. A write that is cancelled or dropped, or fails for the
    /// exchange's own reasons, abandons the exchange. One whose transport
    /// fails, or whose stream the peer resets or whose connection ends, ends
    /// the output instead and leaves the response to be read, as a server
    /// may answer before the request is complete (RFC 9110 §7.5); later
    /// writes report the failure, or `Error::Cancelled` once the exchange
    /// has ended, as when its response is dropped. A peer that stops the request before its
    /// end, as an HTTP/2 server that answered may (RFC 9113 §8.1), ends the
    /// output: the write discards what it was not sent and succeeds, and
    /// later writes report `Error::Closed`.
    pub async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if cancellation.is_cancelled() || self.exchange.cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.ended {
            return Err(match &self.completion {
                Some(Err(error)) => error.clone(),
                _ => Error::Closed,
            });
        }
        if buffer.is_empty() && end.is_none() {
            return Ok(());
        }
        if !buffer.is_empty() {
            self.exchange.check_tunnel()?;
        }
        let ends = end.is_some();
        let mut guard = Writing {
            sink: &mut self.sink,
            exchange: &self.exchange,
            armed: true,
        };
        let sink = guard
            .sink
            .as_mut()
            .expect("unended output retains its sink until the exchange is cancelled");
        // Each write returns once it is sent, and one that fails or is
        // dropped takes the sink, so the sink is idle. The data is sent from
        // the caller's buffer, through one boxed write, as an erased body's
        // reads are.
        let result = sink
            .idle_owner()
            .write_from(buffer, end, cancellation)
            .await;
        if let Err(error) = result {
            drop(guard);
            if self.exchange.is_failed() {
                self.ended = true;
                self.completion = Some(Err(error.clone()));
            }
            return Err(error);
        }
        guard.armed = false;
        drop(guard);
        if ends || self.exchange.is_stopped() {
            self.ended = true;
            self.sink.take();
            self.completion = Some(Ok(()));
        }
        Ok(())
    }
    /// Write a copy of `bytes`.
    pub async fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mut buffer = BufferList::new();
        buffer.extend(bytes);
        self.write(&mut buffer, None, cancellation).await
    }
    /// Every accepted write is already flushed to the transport. After normal
    /// `close_write`, also wait for final framing. This does not promise that
    /// the peer has received or processed the bytes.
    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(result) = &self.completion {
            return result.clone();
        }
        if self.exchange.cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.ended {
            self.wait_finished(cancellation).await
        } else {
            Ok(())
        }
    }
    async fn wait_finished(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if let Some(result) = &self.completion {
            return result.clone();
        }
        // The result belongs to the exchange, so a cancelled or dropped wait
        // cannot consume it before a later flush.
        let result = self.exchange.wait_output(cancellation).await;
        if matches!(result, Err(Error::Cancelled)) {
            return result;
        }
        self.completion = Some(result.clone());
        result
    }
    pub async fn finish(mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if !self.ended {
            self.write(&mut BufferList::new(), Some(End::default()), cancellation)
                .await?;
        }
        self.wait_finished(cancellation).await
    }
    /// Signal normal closure. The connection supervisor sends final framing;
    /// use asynchronous `finish` when completion must be observed.
    pub fn close_write(&mut self, error: Option<Error>) {
        if !self.ended {
            if let Some(error) = error {
                self.completion = Some(Err(error));
                self.exchange.cancellation.cancel();
            } else {
                self.exchange.output_mode.store(FINALIZE, Ordering::Release);
            }
            self.sink.take();
            self.ended = true;
        }
    }
    pub fn abort(&mut self) {
        self.exchange.cancellation.cancel();
        self.sink.take();
        self.ended = true;
    }
    /// Poll until the previous write is done, for callers that interleave
    /// output with other work. The write in progress stays in the sink, so a
    /// dropped poll loses nothing. After the end, the sink is released once
    /// it is written.
    pub(crate) fn poll_writable(
        &mut self,
        cx: &mut Context<'_>,
        cancellation: &Cancellation,
    ) -> Poll<Result<(), Error>> {
        if cancellation.is_cancelled() || self.exchange.cancellation.is_cancelled() {
            return Poll::Ready(Err(Error::Cancelled));
        }
        let sink = self
            .sink
            .as_mut()
            .expect("output retains its sink until its end is written or its transport fails");
        if let Err(error) = std::task::ready!(sink.poll_ready_unpin(cx)) {
            if self.exchange.is_failed() {
                // The transport failed, which ended the output without
                // cancelling the exchange: its response may still be read.
                self.sink.take();
                self.ended = true;
                self.completion = Some(Err(error.clone()));
            } else {
                self.abort();
            }
            return Poll::Ready(Err(error));
        }
        if self.ended || self.exchange.is_stopped() {
            self.ended = true;
            self.sink.take();
            self.completion = Some(Ok(()));
        }
        Poll::Ready(Ok(()))
    }
    /// Cancelled when the exchange ends early, such as when its response is
    /// dropped unfinished.
    pub(crate) fn exchange_cancellation(&self) -> &Cancellation {
        &self.exchange.cancellation
    }
    /// Whether the end has been started, or the peer stopped the request.
    pub(crate) fn is_ended(&self) -> bool {
        self.ended
    }
    /// Whether the peer stopped the request.
    pub(crate) fn is_stopped(&self) -> bool {
        self.exchange.is_stopped()
    }
    /// Whether the output's transport failed, which ended it without
    /// cancelling the exchange.
    pub(crate) fn is_failed(&self) -> bool {
        self.exchange.is_failed()
    }
    /// The buffer the next write sends, and what follows its data, to fill
    /// once [`poll_writable`](Self::poll_writable) is ready.
    pub(crate) fn upload(&mut self) -> (&mut BufferList, &mut Option<End>) {
        self.sink
            .as_mut()
            .expect("output retains its sink until its end is written or its transport fails")
            .idle_owner()
            .upload()
    }
    /// Start writing the upload once [`poll_writable`](Self::poll_writable)
    /// is ready, before the end.
    pub(crate) fn start(&mut self, cancellation: &Cancellation) {
        let sink = self
            .sink
            .as_mut()
            .expect("output retains its sink until its end is written or its transport fails");
        self.ended = sink.idle_owner().upload().1.is_some();
        sink.start_send_unpin(cancellation.clone())
            .expect("a ready sink accepts a write");
    }
}
impl WritableBody for RequestBodyWriter<'_> {
    type Error = Error;
    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        Self::write(self, buffer, end, cancellation).await
    }
    async fn write_all(&mut self, bytes: &[u8], cancellation: &Cancellation) -> Result<(), Error> {
        Self::write_all(self, bytes, cancellation).await
    }
    async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        Self::flush(self, cancellation).await
    }
    fn close_write(&mut self, error: Option<Error>) {
        Self::close_write(self, error);
    }
    fn abort(&mut self) {
        Self::abort(self);
    }
}

/// A future for final response metadata. Poll independently of output to accept
/// an early response. Dropping it retires unfinished HTTP/1 input.
#[must_use = "poll the response or drop it to abandon input"]
pub struct PendingResponse<'scope> {
    stream: Option<ResponseStream<'scope>>,
    cancellation: Cancellation,
}
impl<'scope> Future for PendingResponse<'scope> {
    type Output = Result<Response<StreamingResponseBody<'scope>>, Error>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let head = if self.cancellation.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            std::task::ready!(
                self.stream
                    .as_mut()
                    .expect("response already polled")
                    .pinned()
                    .poll_head(cx)
            )
        };
        match head {
            Ok(head) => {
                let mut stream = self.stream.take();
                if head.empty {
                    // The decoder has already returned its input direction.
                    // Release storage even if this empty body is retained.
                    stream.take();
                }
                Poll::Ready(Ok(Response::from_parts(
                    head.metadata,
                    StreamingResponseBody {
                        stream,
                        cancellation: self.cancellation.clone(),
                        length: head.length,
                        trailers: head.trailers,
                        empty: head.empty,
                        failure: None,
                    },
                )))
            }
            Err(error) => {
                self.cancellation.cancel();
                self.stream.take();
                Poll::Ready(Err(error))
            }
        }
    }
}
impl Drop for PendingResponse<'_> {
    fn drop(&mut self) {
        if self.stream.is_some() {
            self.cancellation.cancel();
        }
    }
}

/// Pull input backed by the connection's HTTP reader, with no response
/// queue: each read reads the transport into the caller's buffer. Dropping a
/// pending read loses nothing; cancelling an active read retires the
/// exchange. Return/drop active handles before joining cancelled cleanup.
pub struct StreamingResponseBody<'scope> {
    stream: Option<ResponseStream<'scope>>,
    cancellation: Cancellation,
    length: Option<u64>,
    trailers: bool,
    empty: bool,
    /// The failure reported by a close, which later reads return.
    failure: Option<Error>,
}
impl ReadableBody for StreamingResponseBody<'_> {
    type Error = Error;
    fn length(&self) -> Option<u64> {
        self.length
    }
    fn may_have_trailers(&self) -> bool {
        self.trailers
    }
    fn is_empty(&self) -> bool {
        self.empty
    }
    /// Abandon the rest of the response, which retires its connection unless
    /// the body had ended. Later reads report `error`, or the end without one.
    fn close(&mut self, error: Option<Error>) {
        if let Some(body) = self.stream.as_mut().map(|stream| stream.pinned().body()) {
            body.close(None);
        }
        self.stream.take();
        self.empty = true;
        self.failure = error;
    }
    /// Input the connection has already buffered, or the end of a body read
    /// to its end.
    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, Error> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        if self.empty {
            return Ok(Some(Read::ended()));
        }
        let Some(body) = self.stream.as_mut().map(|stream| stream.pinned().body()) else {
            return Err(Error::Closed);
        };
        let result = body.try_read(buffer, limit);
        self.settle(result, |read| read.as_ref().is_some_and(Read::is_end))
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        if self.empty {
            return Ok(Read::ended());
        }
        let Some(body) = self.stream.as_mut().map(|stream| stream.pinned().body()) else {
            return Err(Error::Closed);
        };
        // Input already buffered needs no future; otherwise one box keeps the
        // read's readiness wait, and with it the task's wakeup, until it
        // returns.
        let result = body.read(buffer, limit, cancellation).await;
        self.settle(result, Read::is_end)
    }
}

impl StreamingResponseBody<'_> {
    // After a read: an ended body releases its input's storage, and a failed
    // or cancelled one retires the exchange.
    fn settle<T>(
        &mut self,
        result: Result<T, Error>,
        end: impl Fn(&T) -> bool,
    ) -> Result<T, Error> {
        match result {
            Ok(value) => {
                if end(&value) {
                    self.empty = true;
                    self.stream.take();
                }
                Ok(value)
            }
            Err(error) => {
                self.cancellation.cancel();
                self.stream.take();
                Err(error)
            }
        }
    }
}

pub(crate) struct Open<'scope> {
    pub metadata: RequestMetadata,
    pub interim: Box<dyn Observer + 'scope>,
    pub active: base_pool::MultiplexUse<crate::Connection<'scope>>,
    pub pending: Pending<'scope>,
    pub cancellation: Cancellation,
    pub lifetime: Cancellation,
}

// Last-direction completion is synchronous. Codec owners first restore their
// values to the connection, then release admission or retire a poisoned use.
pub(crate) struct ExchangeCompletion<'scope> {
    state: Mutex<CompletionState<'scope>>,
    cancellation: Cancellation,
    /// Whether the connection carries other exchanges, so that cancelling
    /// this one leaves it usable: an HTTP/2 stream's reset concerns only its
    /// exchange, while an HTTP/1 exchange cut short leaves its connection's
    /// framing unknown.
    multiplexed: bool,
    registration: base_pool::MultiplexResource<crate::Connection<'scope>>,
    output_mode: AtomicU8,
    output_finished: AtomicWaker,
    /// Whether the peer stopped the request, wanting none of the rest: an
    /// HTTP/2 server that answered and reset the stream with `NO_ERROR`
    /// (RFC 9113 §8.1). Only the writer's task writes it, and the writer
    /// reads it once the write that set it has completed, which orders the
    /// two.
    stopped: AtomicBool,
    /// Where a tunnel's switch stands, one of `NOT_TUNNEL`, `AWAITING`,
    /// `SWITCHED` and `DECLINED`. The response sets it once its head is read,
    /// before the caller can see the head, and the writer reads it before
    /// sending data.
    tunnel: AtomicU8,
    /// Whether the output's transport failed, or its stream's peer or
    /// connection ended it, which ends the output without cancelling the
    /// exchange, whose response may still arrive: on HTTP/1 the connection
    /// then retires, and on HTTP/2 only the stream ended. It is ordered as
    /// `stopped` is.
    failed: AtomicBool,
}
struct CompletionState<'scope> {
    active: Option<base_pool::MultiplexUse<crate::Connection<'scope>>>,
    pending: Option<Pending<'scope>>,
    directions: u8,
    reusable: bool,
    output_result: Option<Result<(), Error>>,
}
impl<'scope> ExchangeCompletion<'scope> {
    pub(crate) fn new(
        active: base_pool::MultiplexUse<crate::Connection<'scope>>,
        pending: Pending<'scope>,
        cancellation: Cancellation,
        registration: base_pool::MultiplexResource<crate::Connection<'scope>>,
    ) -> Arc<Self> {
        Self::with_mode(active, pending, cancellation, registration, false)
    }
    /// A completion whose cancellation leaves the connection usable.
    #[cfg(feature = "http2")]
    pub(crate) fn multiplexed(
        active: base_pool::MultiplexUse<crate::Connection<'scope>>,
        pending: Pending<'scope>,
        cancellation: Cancellation,
        registration: base_pool::MultiplexResource<crate::Connection<'scope>>,
    ) -> Arc<Self> {
        Self::with_mode(active, pending, cancellation, registration, true)
    }
    fn with_mode(
        active: base_pool::MultiplexUse<crate::Connection<'scope>>,
        pending: Pending<'scope>,
        cancellation: Cancellation,
        registration: base_pool::MultiplexResource<crate::Connection<'scope>>,
        multiplexed: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CompletionState {
                active: Some(active),
                pending: Some(pending),
                directions: 0,
                reusable: true,
                output_result: None,
            }),
            cancellation,
            multiplexed,
            registration,
            output_mode: AtomicU8::new(ABANDONED),
            output_finished: AtomicWaker::new(),
            stopped: AtomicBool::new(false),
            tunnel: AtomicU8::new(NOT_TUNNEL),
            failed: AtomicBool::new(false),
        })
    }
    /// Note that the exchange opens a tunnel, whose writes wait for its
    /// switch.
    fn await_switch(&self) {
        self.tunnel.store(AWAITING, Ordering::Release);
    }
    /// Note whether a tunnel's response switched, once its head is read.
    fn switch_answered(&self, switched: bool) {
        if self.tunnel.load(Ordering::Acquire) == AWAITING {
            let answer = if switched { SWITCHED } else { DECLINED };
            self.tunnel.store(answer, Ordering::Release);
        }
    }
    /// Whether data may be written: a tunnel's only once its response has
    /// switched, so that nothing the server might read as a request is sent
    /// before it agrees, nor after it declines.
    fn check_tunnel(&self) -> Result<(), Error> {
        match self.tunnel.load(Ordering::Acquire) {
            AWAITING => Err(Error::Unsupported(
                "writing a tunnel before its response has switched",
            )),
            DECLINED => Err(Error::Unsupported(
                "writing a tunnel whose switch was declined",
            )),
            _ => Ok(()),
        }
    }
    /// Note that the peer stopped the request; the output is returned
    /// complete.
    #[cfg(feature = "http2")]
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }
    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }
    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }
    pub(crate) fn cancellation(&self) -> &Cancellation {
        &self.cancellation
    }
    async fn wait_output(&self, cancellation: &Cancellation) -> Result<(), Error> {
        // Only the request writer waits for output completion. Unregister its
        // task even if this particular flush future is dropped or cancelled.
        struct Waiting<'a>(&'a AtomicWaker);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.take();
            }
        }
        let _waiting = Waiting(&self.output_finished);
        checked(
            std::future::poll_fn(|cx| {
                self.output_finished.register(cx.waker());
                match lock(&self.state).output_result.clone() {
                    Some(result) => Poll::Ready(result),
                    None => Poll::Pending,
                }
            }),
            cancellation,
        )
        .await
    }
    pub(crate) fn returned(
        &self,
        direction: u8,
        reusable: bool,
        output: Option<Result<(), Error>>,
    ) {
        let mut state = lock(&self.state);
        state.directions |= direction;
        state.reusable &= reusable;
        if let Some(output) = output {
            state.output_result.get_or_insert(output);
        }
        let completed = if state.directions == 3 {
            Some((
                state.pending.take(),
                state.active.take().unwrap(),
                !state.reusable || (!self.multiplexed && self.cancellation.is_cancelled()),
            ))
        } else {
            None
        };
        drop(state);
        if let Some((pending, active, retire)) = completed {
            if retire {
                self.registration.retire();
            }
            drop(pending);
            active.complete();
        }
        if direction == 2 {
            self.output_finished.wake();
        }
    }
}

const NOT_TUNNEL: u8 = 0;
const AWAITING: u8 = 1;
const SWITCHED: u8 = 2;
const DECLINED: u8 = 3;

pub(crate) const ABANDONED: u8 = 0;
pub(crate) const COMPLETE: u8 = 1;
pub(crate) const FINALIZE: u8 = 2;
/// The output's transport failed: it returns without cancelling the
/// exchange, and is not reused.
pub(crate) const FAILED: u8 = 3;
pub(crate) trait ReturnTo<'scope, T>: Send + Sync {
    fn give_back(self: Arc<Self>, value: T, mode: u8, completion: Arc<ExchangeCompletion<'scope>>);
}
pub(crate) struct Return<'scope, T> {
    pub value: Option<T>,
    return_to: Arc<dyn ReturnTo<'scope, T> + 'scope>,
    mode: u8,
    output: bool,
    completion: Arc<ExchangeCompletion<'scope>>,
}
impl<'scope, T> Return<'scope, T> {
    pub(crate) fn new(
        value: T,
        completion: Arc<ExchangeCompletion<'scope>>,
        return_to: Arc<dyn ReturnTo<'scope, T> + 'scope>,
        output: bool,
    ) -> Self {
        Self {
            value: Some(value),
            return_to,
            mode: ABANDONED,
            output,
            completion,
        }
    }
    pub(crate) fn complete(&mut self) {
        self.mode = COMPLETE;
        self.release();
    }
    pub(crate) fn report_error(&mut self, error: Error) {
        lock(&self.completion.state)
            .output_result
            .get_or_insert(Err(error));
    }
    /// Note that the output's transport failed with `error`: once released,
    /// it returns without cancelling the exchange.
    pub(crate) fn fail(&mut self, error: Error) {
        self.mode = FAILED;
        self.completion.failed.store(true, Ordering::Relaxed);
        self.report_error(error);
    }
    fn release(&mut self) {
        if let Some(value) = self.value.take() {
            let mode = if self.output && self.mode == ABANDONED {
                // Consume FINALIZE once. A dropped deferred-finalization guard
                // must abandon output rather than enqueue another finalizer.
                self.completion
                    .output_mode
                    .swap(ABANDONED, Ordering::AcqRel)
            } else {
                self.mode
            };
            if mode == ABANDONED {
                self.completion.cancellation.cancel();
            }
            self.return_to
                .clone()
                .give_back(value, mode, self.completion.clone());
        }
    }
}
impl<T> Drop for Return<'_, T> {
    fn drop(&mut self) {
        self.release();
    }
}

/// Each connection retains only empty adapter allocations. The factory hides
/// their concrete future types without changing caller-driven HTTP/1 progress.
pub(crate) fn factory<'scope, R, W>() -> OpenFactory<'scope, R, W>
where
    R: ReadableStream + 'scope,
    W: WritableStream + 'scope,
{
    let writing_cache = Cache::new();
    let receiving_cache = Cache::new();
    let adapters = move |mut input: Return<'scope, ResponseReader<R>>,
                         output: Return<'scope, RequestWriter<W>>,
                         metadata: RequestMetadata,
                         observer: Box<dyn Observer + 'scope>,
                         lifetime: Cancellation| {
        let exchange = output.completion.clone();
        let connect = metadata.method == Method::CONNECT;
        if connect || metadata.protocol.is_some() {
            exchange.await_switch();
        }
        let local = exchange.cancellation.clone();
        let writing = writing_cache.take(|| {
            owned_sink(
                Writer {
                    output,
                    buffer: BufferList::new(),
                    end: None,
                    lifetime: lifetime.clone(),
                },
                move |mut owner: Writer<'scope, W>, cancellation: Cancellation| async move {
                    let Writer {
                        output,
                        buffer,
                        end,
                        lifetime,
                    } = &mut owner;
                    let end = end.take();
                    send(output, lifetime, buffer, end, &cancellation).await?;
                    Ok(owner)
                },
            )
        });
        let receive_cancel = local.clone();
        let receiving = receiving_cache.take(|| Receiving::Head {
            future: async move {
                let mut observer = observer;
                let mut interim = InterimResponses::new(Interim(observer.as_mut()));
                // Socket reads and interim callbacks already observe receive_cancel.
                // Keep only the separate caller-lifetime check around that operation.
                let (metadata, body) = checked(
                    async {
                        input
                            .value
                            .as_mut()
                            .unwrap()
                            .read_response_detached(&metadata, &mut interim, &receive_cancel)
                            .await
                            .map_err(Error::from)
                    },
                    &lifetime,
                )
                .await?;
                // As the codec switches: a 101 to an upgrade, or a 2xx to a
                // CONNECT.
                input.completion.switch_answered(
                    metadata.status == Status::SWITCHING_PROTOCOLS
                        || (connect && metadata.status.is_success()),
                );
                Ok(HeadRead {
                    metadata,
                    body: ResponseInput {
                        input,
                        body,
                        lifetime,
                        cancellation: receive_cancel,
                    },
                })
            },
        });
        let response = PendingResponse {
            stream: Some(Reused::new(receiving)),
            cancellation: local.clone(),
        };
        WritableRequest {
            output: RequestBodyWriter {
                sink: Some(Reused::new(writing)),
                exchange,
                ended: false,
                completion: None,
            },
            response,
        }
    };
    let adapters = Arc::new(adapters);
    let opening_cache = Cache::new();
    Box::new(move |input, mut output, metadata, observer, lifetime| {
        let adapters = adapters.clone();
        Reused::new(opening_cache.take(|| async move {
            let local = output.completion.cancellation.clone();
            checked(
                async {
                    output
                        .value
                        .as_mut()
                        .unwrap()
                        .begin_request(&metadata, &local)
                        .await
                        .map_err(Error::from)
                },
                &lifetime,
            )
            .await?;
            Ok(adapters(input, output, metadata, observer, lifetime))
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_opening_reports_its_error() {
        let opening = failed_open(Error::Closed);
        let error = futures_lite::future::block_on(opening).err().unwrap();
        assert_eq!(error.to_string(), "HTTP client is closed");
    }
}
