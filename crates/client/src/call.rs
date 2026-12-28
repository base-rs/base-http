// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Requests with a body to send: the calling future writes the body until the
//! response head arrives, then the client's driver writes any remainder.
use crate::{
    Client, Error, RequestBodyWriter, StreamingResponseBody, WritableRequest, driver::checked,
};
use base_http::{
    ClientContext, Handler, HandlerContext, InterimHandler, InterimRelay, Method, Request,
    RequestMetadata, Response, ResponseMetadata, body::ReadableBody,
};
use base_scheduler::Cancellation;
use futures_util::future::{Either, select};
use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    pin::{Pin, pin},
    task::{Context, Poll},
};

/// A request body being written to its exchange's output.
struct Upload<'scope, B> {
    source: B,
    sink: RequestBodyWriter<'scope>,
    cancellation: Cancellation,
}

/// How many writes in a row an upload makes without waiting before it
/// yields, so that a transport that takes every write at once, as from a
/// server reading as fast as loopback allows, neither keeps the call from
/// its response head, nor its worker from other tasks and timers, for as
/// long as the body lasts, which for a stream may be forever. A yield costs
/// a poll of the head and a turn of the executor, thousands of instructions,
/// so that yielding every 128 writes, as tokio's per-task budget does after
/// 128 operations in a poll, adds about 1% to a long upload's user-space
/// instructions, against about 4–5% every 16. A body of fewer reads than
/// this never yields, such as one in memory of fewer chunks, each of which
/// is read whole.
const UNWAITED_WRITES: usize = 128;

/// Why an upload stopped before its end.
struct Halt {
    error: Error,
    /// Whether the output's transport failed, which ended the output and
    /// left the exchange's response to arrive.
    failed: bool,
}

impl<B: ReadableBody> Upload<'_, B> {
    /// Write the rest of the body, reading it into the sink's buffer while
    /// the sink is idle and starting the write in the same step as the
    /// read's result. Dropping this future loses nothing: a read's data and
    /// any end it returned stay in the sink until they are written, the sink
    /// retains a write in progress, and a pending read consumes nothing. It
    /// returns `Pending` when the transport or the source makes it wait, and
    /// yields once it has started [`UNWAITED_WRITES`] writes without waiting,
    /// before it drives the last of them.
    async fn run(&mut self) -> Result<(), Halt> {
        let mut unwaited = 0;
        loop {
            let writable = poll_fn(|cx| {
                if unwaited == UNWAITED_WRITES {
                    unwaited = 0;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                let writable = self.sink.poll_writable(cx, &self.cancellation);
                if writable.is_pending() {
                    unwaited = 0;
                }
                writable
            })
            .await;
            if let Err(error) = writable {
                return Err(Halt {
                    error,
                    failed: self.sink.is_failed(),
                });
            }
            if self.sink.is_ended() {
                // A peer that stopped the request wants none of the rest of
                // the body, which closing a body already read whole does not
                // change.
                if self.sink.is_stopped() {
                    self.source.close(None);
                }
                return Ok(());
            }
            // The sink is idle, so its last write sent all of its buffer, and
            // was not the end, after which the sink is ended. A read waiting
            // for the source stops when the exchange ends early, such as when
            // its response is dropped unfinished. A server declines the rest
            // of the request only in its final head, which the call awaits
            // before it leaves the upload to the client's driver, so the call
            // stops a read waiting then.
            let (buffer, end, exchange) = self.sink.upload();
            debug_assert!(buffer.is_empty() && end.is_none());
            // Each read takes what the body gives: memory a whole chunk at a
            // time, without a copy, and a source a buffer's read size at a
            // time.
            let read = match self.source.try_read(buffer, usize::MAX) {
                Ok(Some(read)) => Ok(read),
                Ok(None) => {
                    let read = async {
                        self.source
                            .read(buffer, usize::MAX, &self.cancellation)
                            .await
                            .map_err(Error::body)
                    };
                    checked(read, exchange.cancellation()).await
                }
                Err(error) => Err(Error::body(error)),
            };
            let read = read.map_err(|error| Halt {
                error,
                failed: false,
            })?;
            // A body that misreports what it added, or adds nothing without
            // ending, which would make this loop spin, breaks its contract.
            let broken = if read.size != buffer.len() {
                Some("request body read reported other than it added")
            } else if read.size == 0 && read.end.is_none() {
                Some("request body read added nothing and did not end")
            } else {
                None
            };
            if let Some(broken) = broken {
                return Err(Halt {
                    error: Error::body(io::Error::other(broken)),
                    failed: false,
                });
            }
            *end = read.end;
            self.sink.start(&self.cancellation);
            unwaited += 1;
        }
    }

    /// Stop writing after a failure. A transport failure already ended the
    /// output, leaving the exchange to its response, so only the source is
    /// closed; any other abandons the exchange's output.
    fn stop(mut self) {
        if !self.sink.is_failed() {
            self.sink.abort();
        }
        self.source.close(None);
    }
}

/// How far an upload got while its exchange's response head was awaited.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Uploaded {
    /// Still writing, for the client's driver to finish.
    Partly,
    /// Written to its end.
    Whole,
    /// Ended by its transport's failure.
    Failed,
}

/// Write `upload` until the response's head arrives, then return what
/// `work`, the head's future, makes of it, noting how far the upload got in
/// `uploaded`, which starts as `Partly`: returning the two as a pair would
/// copy the head's result once more.
///
/// Each poll polls the upload before the head, so the head is first polled
/// once the upload waits, yields, ends or fails: the request's head went out
/// only as the exchange opened, so a head polled sooner has rarely arrived,
/// and polling it for nothing cost 4–6% of an HTTP/1 1 KiB or 64 KiB
/// request's instructions. A server that answers before the request is complete
/// (RFC 9110 §7.5) is seen once its transport pushes back, as when it stops
/// reading or closes the connection, and that ends the poll, which lets
/// other tasks run. A transport that accepts every write at once, as from a
/// server reading as fast as loopback allows, is seen when the upload
/// yields, after [`UNWAITED_WRITES`] such writes. A request that should not
/// send its body before the server agrees to take it asks with
/// `Expect: 100-continue` (RFC 9110 §10.1.1). An HTTP/2 upload waits for the
/// connection's driver to take each write, so its head is polled at each
/// write.
///
/// A transport failure of the upload leaves the head to arrive, since a
/// server may answer before the request is complete: its response is
/// returned, or if the head fails after the upload saw that failure, the
/// upload's failure, unless the head's error says the request was refused or
/// the caller cancelled. Any other upload failure, as the source's or a
/// cancellation, is returned at once, even after the head arrived, since it
/// abandons the exchange. Once the head has its result, the upload is polled
/// once more, so that one that can finish without waiting does so here
/// rather than on the client's driver, unless it yields then, which leaves
/// it to the driver and costs the caller a needless wake.
async fn alongside<B: ReadableBody, T>(
    upload: &mut Upload<'_, B>,
    work: impl Future<Output = Result<T, Error>>,
    cancellation: &Cancellation,
    uploaded: &mut Uploaded,
) -> Result<T, Error> {
    let mut work = pin!(work);
    let mut failure = None;
    let mut run = pin!(upload.run());
    // The head's result is moved only once it has arrived.
    poll_fn(|cx| {
        if let Some(error) = advance(run.as_mut(), uploaded, &mut failure, cx) {
            return Poll::Ready(Err(error));
        }
        match work.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            // A head that failed after the upload's transport failure reports
            // that failure, which caused it, unless the caller cancelled the
            // call, or the head says the request was refused, so that it may
            // be sent again. The head's failure cancels the exchange, so the
            // upload is not polled again.
            Poll::Ready(Err(error)) => {
                let failure = failure
                    .take()
                    .filter(|_| !cancellation.is_cancelled() && !error.is_refused());
                Poll::Ready(Err(failure.unwrap_or(error)))
            }
            // An upload that waits now is left to the client's driver, which
            // polls it afresh.
            Poll::Ready(Ok(value)) => {
                Poll::Ready(match advance(run.as_mut(), uploaded, &mut failure, cx) {
                    Some(error) => Err(error),
                    None => Ok(value),
                })
            }
        }
    })
    .await
}

// Poll the upload `run` unless it has stopped, noting how far it got in
// `uploaded`, and a transport failure, which leaves the head to arrive, in
// `failure`. Returns any other failure, which ends the call.
fn advance(
    run: Pin<&mut impl Future<Output = Result<(), Halt>>>,
    uploaded: &mut Uploaded,
    failure: &mut Option<Error>,
    cx: &mut Context<'_>,
) -> Option<Error> {
    if *uploaded != Uploaded::Partly {
        return None;
    }
    match run.poll(cx) {
        Poll::Pending => None,
        Poll::Ready(Ok(())) => {
            *uploaded = Uploaded::Whole;
            None
        }
        Poll::Ready(Err(Halt {
            error,
            failed: true,
        })) => {
            *uploaded = Uploaded::Failed;
            *failure = Some(error);
            None
        }
        Poll::Ready(Err(Halt { error, .. })) => Some(error),
    }
}

/// Split `request`, declaring its body's known length so the request is
/// framed by its body, as a server's response is: a body of known length is
/// sent with `Content-Length`, which a contradicting declaration cannot change.
fn framed<B: ReadableBody>(request: Request<B>) -> (RequestMetadata, B) {
    let (mut metadata, source) = request.into_parts();
    if let Some(length) = source.length() {
        metadata.content_length = Some(length);
    }
    (metadata, source)
}

fn ignore(_: ResponseMetadata) -> std::future::Ready<Result<(), Infallible>> {
    std::future::ready(Ok(()))
}

// Whether `call` sends `metadata`: not a tunnel, whose upload never ends
// and would be moved to the driver at the response head, so that its every
// byte crossed a queue; a tunnel is opened with `open_request` instead.
fn calls(metadata: &RequestMetadata) -> Result<(), Error> {
    if metadata.method == Method::CONNECT
        || metadata.protocol.is_some()
        || metadata.fields.contains("upgrade")
    {
        return Err(Error::Unsupported(
            "tunnels and upgrades through call; open them with open_request",
        ));
    }
    Ok(())
}

impl<'scope> Client<'scope> {
    /// Send `request` and return its response once the head arrives.
    ///
    /// This future writes the request body until then; any remainder is
    /// written by the client's driver, so the body must outlive the client's
    /// scope, as a server's request body does. An HTTP/1 response that says
    /// its server closes the connection stops the upload instead (RFC 9112
    /// §9.5). The response body reads directly from the connection as it is
    /// read, so read it, or drop it to give the connection up. Interim
    /// responses are discarded; call the client through [`Handler`] with a
    /// [`ClientContext`] to observe them. A reused idle connection is checked
    /// before any request bytes are sent, and one the server closed is
    /// replaced. No automatic retries occur.
    pub async fn call<B: ReadableBody + 'scope>(
        &self,
        request: Request<B>,
        cancellation: &Cancellation,
    ) -> Result<Response<StreamingResponseBody<'scope>>, Error> {
        let (metadata, mut source) = framed(request);
        if let Err(error) = calls(&metadata) {
            source.close(None);
            return Err(error);
        }
        let opened = match self
            .open_request_with_interim(metadata, ignore, cancellation)
            .await
        {
            Ok(opened) => opened,
            Err(error) => {
                source.close(None);
                return Err(error);
            }
        };
        self.send(source, opened, |pending| pending, cancellation)
            .await
    }

    /// As [`call`](Self::call), relaying interim responses to `context`'s
    /// observer as they arrive.
    async fn call_with_context<B: ReadableBody + 'scope, I: InterimHandler>(
        &self,
        request: Request<B>,
        context: &mut ClientContext<I>,
        cancellation: &Cancellation,
    ) -> Result<Response<StreamingResponseBody<'scope>>, Error> {
        let (metadata, mut source) = framed(request);
        if let Err(error) = calls(&metadata) {
            source.close(None);
            return Err(error);
        }
        // The exchange retains its observer for the client's scope, longer
        // than this borrow of the context, so it hands each interim response
        // to this call, which relays it while waiting for the final head.
        let relay = InterimRelay::new();
        let opened = match self
            .open_request_with_interim(metadata, relay.sender(), cancellation)
            .await
        {
            Ok(opened) => opened,
            Err(error) => {
                source.close(None);
                return Err(error);
            }
        };
        let relay = &relay;
        self.send(
            source,
            opened,
            |mut pending| async move {
                loop {
                    let interim = match select(&mut pending, pin!(relay.next())).await {
                        Either::Left((response, _)) => return response,
                        Either::Right((interim, _)) => interim,
                    };
                    let observed = context
                        .interim()
                        .send_interim_response(interim, cancellation)
                        .await;
                    relay.complete(observed);
                }
            },
            cancellation,
        )
        .await
    }

    async fn send<B, F, Head>(
        &self,
        source: B,
        opened: WritableRequest<'scope>,
        head: F,
        cancellation: &Cancellation,
    ) -> Result<Response<StreamingResponseBody<'scope>>, Error>
    where
        B: ReadableBody + 'scope,
        F: FnOnce(crate::PendingResponse<'scope>) -> Head,
        Head: Future<Output = Result<Response<StreamingResponseBody<'scope>>, Error>>,
    {
        let (sink, pending) = opened.split();
        let mut upload = Upload {
            source,
            sink,
            cancellation: cancellation.clone(),
        };
        let mut uploaded = Uploaded::Partly;
        let response =
            match alongside(&mut upload, head(pending), cancellation, &mut uploaded).await {
                Ok(response) => response,
                Err(error) => {
                    upload.stop();
                    return Err(error);
                }
            };
        match uploaded {
            // A server that declined the rest of the request said so in the
            // head, so the upload stops here, even while its source waits,
            // as a proxy's might for this very response.
            Uploaded::Partly if upload.sink.is_rest_declined() => {
                upload.sink.cease();
                upload.source.close(None);
            }
            Uploaded::Partly => {
                // A closed queue drops this work, whose sink abandons the
                // exchange.
                let _ = self.queue.push_work(Box::pin(async move {
                    if upload.run().await.is_err() {
                        upload.stop();
                    }
                }));
            }
            Uploaded::Whole => {}
            Uploaded::Failed => upload.stop(),
        }
        Ok(response)
    }
}

/// A client is the upstream end of the shared request interface: middleware
/// written for any context, or for [`ClientContext`], wraps it.
impl<'scope, I: InterimHandler> Handler<'scope, ClientContext<I>> for Client<'scope> {
    type Error = Error;
    type Body<B: ReadableBody + 'scope> = StreamingResponseBody<'scope>;

    fn call<B: ReadableBody + 'scope>(
        &self,
        request: Request<B>,
        context: &mut ClientContext<I>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Response<StreamingResponseBody<'scope>>, Error>> + Send {
        self.call_with_context(request, context, cancellation)
    }
}
