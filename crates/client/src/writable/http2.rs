// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2 exchanges. Each opens a stream of its connection's driver from the
//! calling task, writes its request body from the caller's buffers, and
//! reads its response from the stream's queue; the connection's session
//! reads and writes the transport. Cancelling an exchange resets its stream
//! only, so the connection stays usable.
use super::{
    COMPLETE, ExchangeCompletion, FINALIZE, HeadRead, Held, Open, Opening, PendingResponse,
    Receiving, RequestBodyWriter, Return, ReturnTo, WritableRequest,
};
use crate::{
    Error,
    driver::checked,
    observer::Observer,
    reuse::{Cache, Reused},
    sink::{BoxedWrite, Owner, owned_sink},
};
use base_http::{
    Method,
    body::{BodyError, BufferList, End, Read, ReadableBody},
};
use base_http2::{Answer, Driver, IncomingBody, SendError, frame::StreamId};
use base_pool::MultiplexResource;
use base_scheduler::Cancellation;
use std::{future::poll_fn, sync::Arc};

/// The stream a request's output sends on, and whether its head ended it.
pub(crate) struct Sent {
    id: StreamId,
    ended: bool,
}

/// The stream a response's input reads from.
pub(crate) struct Received(StreamId);

type Factory<'scope> = Box<
    dyn Fn(Arc<Http2Exchanges<'scope>>, Open<'scope>) -> Opening<'scope> + Send + Sync + 'scope,
>;

/// An HTTP/2 connection's side of its exchanges: the driver their streams
/// share, and the registration that admits them.
pub(crate) struct Http2Exchanges<'scope> {
    driver: Driver,
    registration: MultiplexResource<crate::Connection<'scope>>,
    open: Factory<'scope>,
}

impl<'scope> Http2Exchanges<'scope> {
    pub(crate) fn new(
        driver: Driver,
        registration: MultiplexResource<crate::Connection<'scope>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            driver,
            registration,
            open: factory(),
        })
    }

    pub(crate) fn open(self: Arc<Self>, opening: Open<'scope>) -> Opening<'scope> {
        (self.open)(self.clone(), opening)
    }

    /// Whether the connection can still open streams; one that cannot
    /// retires its registration.
    pub(crate) fn probe(&self) -> bool {
        let viable = self.driver.concurrency_limit().is_some();
        if !viable {
            self.registration.retire();
        }
        viable
    }
}

impl<'scope> ReturnTo<'scope, Sent> for Http2Exchanges<'scope> {
    fn give_back(
        self: Arc<Self>,
        sent: Sent,
        mode: u8,
        completion: Arc<ExchangeCompletion<'scope>>,
    ) {
        let result = match mode {
            COMPLETE => Ok(()),
            // Ending the stream needs no credit, so it is queued at once.
            FINALIZE if sent.ended => Ok(()),
            FINALIZE => match self.driver.send_end(sent.id, End::default()) {
                // A server that answered stopped the request (RFC 9113
                // §8.1), so it needs no end.
                Err(base_http2::Error::Send(SendError::Closed)) => Ok(()),
                result => result.map_err(Error::from),
            },
            _ => Err(Error::Abandoned),
        };
        // An unfinished request is reset.
        self.driver.finish(sent.id);
        completion.returned(2, true, Some(result));
    }
}

impl<'scope> ReturnTo<'scope, Received> for Http2Exchanges<'scope> {
    fn give_back(
        self: Arc<Self>,
        received: Received,
        _: u8,
        completion: Arc<ExchangeCompletion<'scope>>,
    ) {
        // A response not yet taken abandons its stream's input; a taken
        // one's body abandons it as it drops, after this, unless it ended.
        self.driver.discard(received.0);
        completion.returned(1, true, None);
    }
}

/// The request output a sink owns, as HTTP/1's [`Writer`](super::Writer)
/// is, sending on its stream.
struct Writer<'scope> {
    output: Return<'scope, Sent>,
    driver: Driver,
    buffer: BufferList,
    end: Option<End>,
    lifetime: Cancellation,
}

impl Owner for Writer<'_> {
    fn upload(&mut self) -> (&mut BufferList, &mut Option<End>) {
        (&mut self.buffer, &mut self.end)
    }

    fn write_from<'a>(
        &'a mut self,
        buffer: &'a mut BufferList,
        end: Option<End>,
        cancellation: &'a Cancellation,
    ) -> BoxedWrite<'a> {
        Box::pin(send(
            &mut self.output,
            &self.driver,
            &self.lifetime,
            buffer,
            end,
            cancellation,
        ))
    }
}

// Send `buffer`, then `end`, checking the client's lifetime and the write's
// cancellation around it, and return the output after the end.
async fn send(
    output: &mut Return<'_, Sent>,
    driver: &Driver,
    lifetime: &Cancellation,
    buffer: &mut BufferList,
    end: Option<End>,
    cancellation: &Cancellation,
) -> Result<(), Error> {
    let ends = end.is_some();
    let exchange = &output.completion.cancellation;
    let sent = output
        .value
        .as_ref()
        .expect("request output drops its sink after the end");
    if sent.ended {
        // A head that ended the stream declared no content.
        if !buffer.is_empty() || end.as_ref().is_some_and(|end| end.trailers().is_some()) {
            return Err(base_http2::Error::Send(SendError::DeclaredSize).into());
        }
    } else {
        let id = sent.id;
        let mut transport = false;
        let result = checked(
            checked(
                async {
                    match driver.send(id, buffer, end, exchange).await {
                        // The stream sends no more, as when a server that
                        // answered stops the request (RFC 9113 §8.1).
                        Err(base_http2::Error::Send(SendError::Closed)) => Ok(true),
                        result => result.map(|()| false).map_err(|error| {
                            transport = is_transport(&error);
                            Error::from(error)
                        }),
                    }
                },
                cancellation,
            ),
            lifetime,
        )
        .await;
        let stopped = match result {
            Ok(stopped) => stopped,
            Err(error) => {
                if transport {
                    output.fail(error.clone());
                }
                return Err(error);
            }
        };
        if stopped {
            // What the server does not want is discarded, and the output is
            // complete.
            buffer.clear();
            output.completion.stop();
            output.complete();
            return Ok(());
        }
    }
    if ends {
        output.complete();
    }
    Ok(())
}

// Whether a send failed for its transport, as when the peer reset its
// stream or its connection ended, which ends the output but leaves the
// response to be read, rather than for the exchange's own reasons. The
// driver reports a connection its transport ended as `Closed`.
fn is_transport(error: &base_http2::Error) -> bool {
    matches!(
        error,
        base_http2::Error::Reset { remote: true, .. }
            | base_http2::Error::GoAway(_)
            | base_http2::Error::Closed
            | base_http2::Error::Protocol(_)
    )
}

/// A response body read from its stream's queue, holding the exchange's
/// input until it ends.
struct ResponseBody<'scope> {
    input: Return<'scope, Received>,
    body: IncomingBody,
    lifetime: Cancellation,
    cancellation: Cancellation,
}

impl Held for ResponseBody<'_> {
    fn complete(&mut self) {
        self.input.complete();
    }
    // A stream's server never declines the rest of the request so, and its
    // exchange starts out wanting it.
    fn decide_rest(&mut self) {}
}

impl ReadableBody for ResponseBody<'_> {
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

    /// Do nothing, as dropping the body abandons the exchange. The response
    /// body that holds this one, its only caller, drops it as it closes it,
    /// and the drop does all that closing needs: the stream's input is
    /// abandoned, which resets the stream, and the input returns abandoned,
    /// which cancels the exchange.
    fn close(&mut self, _error: Option<Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        let result = {
            let Self {
                body,
                lifetime,
                cancellation: exchange,
                ..
            } = self;
            checked(
                checked(
                    async { body.read(buffer, limit, exchange).await.map_err(received) },
                    lifetime,
                ),
                cancellation,
            )
            .await
        };
        self.settle(result, Read::is_end)
    }

    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, Error> {
        let result = self.body.try_read(buffer, limit).map_err(received);
        self.settle(result, |read| read.as_ref().is_some_and(Read::is_end))
    }
}

// A failed read of a stream's queue: the stream's or the connection's error,
// as the driver reported it, or the read's cancellation. An `IncomingBody`
// fails a read in no other way: it returns `BodyError::Cancelled` when its
// cancellation ends the read, and otherwise only the error the driver gave
// its queue, which the queue wraps with `BodyError::new` as
// `BodyError::Failed`, since the driver's error is not itself a `BodyError`.
fn received(error: BodyError) -> Error {
    match error {
        BodyError::Failed(failure) => failure
            .downcast_ref::<base_http2::Error>()
            .expect("a stream's queue fails only with the driver's error")
            .clone()
            .into(),
        _ => Error::Cancelled,
    }
}

/// Each connection retains only empty adapter allocations, as HTTP/1's
/// [`factory`](super::factory) does.
fn factory<'scope>() -> Factory<'scope> {
    let writing_cache = Cache::new();
    let receiving_cache = Cache::new();
    let opening_cache = Cache::new();
    Box::new(
        move |connection: Arc<Http2Exchanges<'scope>>, opening: Open<'scope>| {
            let (writing_cache, receiving_cache) = (writing_cache.clone(), receiving_cache.clone());
            Reused::new(opening_cache.take(|| async move {
                let Open {
                    metadata,
                    interim,
                    active,
                    pending,
                    cancellation: exchange,
                    lifetime,
                } = opening;
                let completion = ExchangeCompletion::multiplexed(
                    active,
                    pending,
                    exchange.clone(),
                    connection.registration.clone(),
                );
                // A tunnel opens over HTTP/1 only, so far: over HTTP/2 it is a
                // CONNECT or extended CONNECT stream, which the client doesn't
                // open yet. No stream is opened, and the connection keeps
                // serving.
                if metadata.method == Method::CONNECT || metadata.protocol.is_some() {
                    let error = Error::Unsupported("tunnels over HTTP/2");
                    completion.returned(3, true, Some(Err(error.clone())));
                    return Err(error);
                }
                // A request declaring no content ends its stream with its head.
                let length = metadata.content_length;
                let ended = length == Some(0);
                let opened = checked(
                    async {
                        connection
                            .driver
                            .open(&metadata, length, ended, &exchange)
                            .await
                            .map_err(Error::from)
                    },
                    &lifetime,
                )
                .await;
                let id = match opened {
                    Ok((id, _)) => id,
                    Err(error) => {
                        // No stream was opened, so both directions are done.
                        completion.returned(3, true, Some(Err(error.clone())));
                        return Err(error);
                    }
                };
                let driver = connection.driver.clone();
                let input =
                    Return::new(Received(id), completion.clone(), connection.clone(), false);
                let output = Return::new(Sent { id, ended }, completion.clone(), connection, true);
                let writing = writing_cache.take(|| {
                    owned_sink(
                        Writer {
                            output,
                            driver: driver.clone(),
                            buffer: BufferList::new(),
                            end: None,
                            lifetime: lifetime.clone(),
                        },
                        |mut owner: Writer<'scope>, cancellation: Cancellation| async move {
                            let Writer {
                                output,
                                driver,
                                buffer,
                                end,
                                lifetime,
                            } = &mut owner;
                            let end = end.take();
                            send(output, driver, lifetime, buffer, end, &cancellation).await?;
                            Ok(owner)
                        },
                    )
                });
                let receive_cancel = exchange.clone();
                let receiving = receiving_cache.take(|| Receiving::Head {
                    future: answer(driver, id, input, interim, receive_cancel, lifetime),
                });
                Ok(WritableRequest {
                    output: RequestBodyWriter {
                        sink: Some(Reused::new(writing)),
                        exchange: completion,
                        ended: false,
                        completion: None,
                    },
                    response: PendingResponse {
                        stream: Some(Reused::new(receiving)),
                        cancellation: exchange,
                    },
                })
            }))
        },
    )
}

// Receive the stream's interim responses, passing each to the observer,
// then its final response.
async fn answer<'scope>(
    driver: Driver,
    id: StreamId,
    input: Return<'scope, Received>,
    mut observer: Box<dyn Observer + 'scope>,
    exchange: Cancellation,
    lifetime: Cancellation,
) -> Result<HeadRead<ResponseBody<'scope>>, Error> {
    loop {
        let answer = checked(
            checked(
                poll_fn(|context| driver.poll_answer(id, context).map_err(Error::from)),
                &exchange,
            ),
            &lifetime,
        )
        .await?;
        match answer {
            Answer::Interim(head) => checked(observer.response(head, &exchange), &lifetime).await?,
            Answer::Response(response) => {
                let (metadata, body) = response.into_parts();
                return Ok(HeadRead {
                    metadata,
                    body: ResponseBody {
                        input,
                        body,
                        lifetime,
                        cancellation: exchange,
                    },
                });
            }
        }
    }
}
