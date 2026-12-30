// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Inbound connections speaking the selected protocol.
use crate::{Error, Handler, Options, Peer, ServerContext, cancellable};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    InterimHandler, InterimRelay, Scheme, Status,
    body::{ReadableBody, Streamable},
};
use base_http_protocol::HttpProtocol;
use base_http1::{LentInput, RequestReader, ResponseWriter};
use base_scheduler::{Cancellation, Clock, Parent};
use futures_util::{
    FutureExt,
    future::{Either, poll_immediate, select},
};
use std::{pin::pin, sync::Arc, time::Duration};

/// One inbound connection speaking the selected protocol, as Async::HTTP's
/// `Protocol::HTTP1::Server` is: it reads each request, calls the handler with
/// it and writes the response, until the connection ends. There is one variant
/// for each engine compiled in, on which the server dispatches.
#[cfg_attr(
    feature = "http2",
    expect(
        clippy::large_enum_variant,
        reason = "one value a connection, alive for the connection's life: boxing the larger variant would allocate once a connection to save about 200 bytes"
    )
)]
pub(crate) enum ServerConnection<R, W> {
    Http1(Http1Connection<R, W>),
    #[cfg(feature = "http2")]
    Http2(crate::http2::Http2Connection<R, W>),
}

impl<R: ReadableStream + Send, W: WritableStream> ServerConnection<R, W> {
    /// Construct a connection of `protocol` over an established stream, with
    /// options the caller has validated, and a protocol selected among
    /// [`ENGINES`](crate::ENGINES). Only TLS and HTTP/2's detection
    /// select among several.
    pub(crate) fn new(protocol: HttpProtocol, reader: R, writer: W, options: &Options) -> Self {
        match protocol {
            HttpProtocol::Http1 => Self::http1(reader, writer, options, &[]),
            #[cfg(feature = "http2")]
            HttpProtocol::Http2 => Self::Http2(crate::http2::Http2Connection::new(
                reader,
                writer,
                base_buffer::StreamBuffer::new(),
                options,
            )),
            protocol => unreachable!("{protocol:?} is not among the engines selected from"),
        }
    }

    // An HTTP/1 connection whose input begins with `input`.
    fn http1(reader: R, writer: W, options: &Options, input: &[u8]) -> Self {
        Self::Http1(Http1Connection {
            input: LentInput::new(
                RequestReader::with_input(reader, options.http1.clone(), input)
                    .expect("validated options construct server codecs"),
            ),
            output: ResponseWriter::new(writer),
            close_time: options.close_time,
        })
    }

    /// Construct the connection a plain TCP server's policy selects: its
    /// engine, or the one preface detection finds.
    #[cfg(feature = "http2")]
    pub(crate) async fn plaintext<C: Clock>(
        plaintext: base_http_protocol::Plaintext,
        reader: R,
        writer: W,
        options: &Options,
        clock: &C,
        cancellation: &Cancellation,
    ) -> Result<Self, Error> {
        use crate::http2::{Detected, Http2Connection, detect};
        let Some(protocol) = plaintext.engine() else {
            let (mut reader, mut writer) = (reader, writer);
            return match detect(&mut reader, options, clock, cancellation).await {
                Ok(Detected::Http2(input)) => Ok(Self::Http2(Http2Connection::new(
                    reader, writer, input, options,
                ))),
                Ok(Detected::Http1(input)) => Ok(Self::http1(reader, writer, options, &input)),
                // Both directions retire; detection's failure explains any
                // failure to close them.
                Err(error) => {
                    let _ = reader.close().await;
                    let _ = writer.close().await;
                    Err(error)
                }
            };
        };
        Ok(Self::new(protocol, reader, writer, options))
    }

    /// Construct the connection a plain TCP server's policy selects, which
    /// without HTTP/2 is always HTTP/1.
    #[cfg(not(feature = "http2"))]
    pub(crate) fn plaintext(
        _: base_http_protocol::Plaintext,
        reader: R,
        writer: W,
        options: &Options,
    ) -> Self {
        Self::http1(reader, writer, options, &[])
    }

    /// Serve requests with `handler` until the connection ends, counting them
    /// in `count`, then retire the connection's directions. The caller closes
    /// the transport.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn serve<'scope, H, C, P>(
        self,
        handler: &H,
        peer: &Arc<Peer>,
        signals: Signals<'_>,
        progress: &mut Progress,
        scheme: &Scheme,
        clock: &C,
        parent: P,
    ) -> Result<(), Error>
    where
        R: 'scope,
        H: Handler<'scope, ServerContext>,
        C: Clock,
        P: Parent<'scope> + 'scope,
        P::Scheduler: Clock + Sync,
    {
        match self {
            Self::Http1(connection) => {
                connection
                    .serve(handler, peer, signals, progress, scheme, clock, parent)
                    .await
            }
            #[cfg(feature = "http2")]
            Self::Http2(connection) => {
                connection
                    .serve(handler, peer, signals, progress, scheme, clock, parent)
                    .await
            }
        }
    }
}

/// What a connection's exchanges have done, known however serving ends.
#[derive(Default)]
pub(crate) struct Progress {
    /// Requests answered.
    pub requests: u64,
    /// Whether an exchange is in progress, from a complete request head until
    /// its response is written and its request body returned.
    pub exchanging: bool,
}

/// A connection's signals. A stop request through `stop` ends its wait for
/// another request, while `io`, a deferred child of `stop`, governs the exchange
/// in progress and its handler until the stop is forced.
#[derive(Clone, Copy)]
pub(crate) struct Signals<'a> {
    pub stop: &'a Cancellation,
    pub io: &'a Cancellation,
}

/// An HTTP/1 connection: its request input, lent to each request body, and its
/// response output.
pub(crate) struct Http1Connection<R, W> {
    input: LentInput<R>,
    output: ResponseWriter<W>,
    close_time: Duration,
}

impl<R: ReadableStream + Send, W: WritableStream> Http1Connection<R, W> {
    /// Serve requests until the connection ends, then retire both directions.
    #[allow(clippy::too_many_arguments)]
    async fn serve<'scope, H, C, P>(
        mut self,
        handler: &H,
        peer: &Arc<Peer>,
        signals: Signals<'_>,
        progress: &mut Progress,
        scheme: &Scheme,
        clock: &C,
        parent: P,
    ) -> Result<(), Error>
    where
        R: 'scope,
        H: Handler<'scope, ServerContext>,
        C: Clock,
        P: Parent<'scope> + 'scope,
        P::Scheduler: Clock + Sync,
    {
        let Self {
            input,
            output,
            close_time,
        } = &mut self;
        let result = exchanges(
            input, output, handler, peer, signals, progress, scheme, parent,
        )
        .await;
        // After a normal end, wait for the last request body before retiring input,
        // so work still reading it, such as a forwarded upload, can finish.
        // Cancellation, or any failure, takes the input back from the body at once.
        // A stop forced during that wait cuts the last exchange off.
        let result = match result {
            Ok(()) => match input.returned(signals.io).await {
                Err(base_http1::Error::Cancelled) if signals.io.is_cancelled() => {
                    Err(Error::Cancelled)
                }
                _ => Ok(()),
            },
            error => error,
        };
        // A clean close ends the output, so the client reads the end of the
        // last response and then of the stream; over TLS, `close_notify` too.
        // A forced stop or a response cut short closes without.
        let io = signals.io;
        let clean = !io.is_cancelled()
            && !matches!(result, Err(Error::Cancelled))
            // A response cut short ends abruptly, so the client cannot take it
            // as complete, as it could a close-delimited body.
            && output.is_complete();
        if clean {
            // The server is closing the connection, unless the client already
            // has or a switched protocol owns the input: after ending the
            // output, read and discard input until the client closes, so that
            // input left unread cannot reset the connection and discard the end
            // of the last response.
            let lingers = !close_time.is_zero()
                && input
                    .input()
                    .is_some_and(|input| !input.has_ended() && !input.is_switched());
            // The close time bounds the whole close, ending the output as well
            // as discarding input, since a client that stops reading can hold
            // either, whether or not the connection lingers. Zero gives
            // `finish` one attempt, after which the transport discards the
            // rest of the output: a hard close, which over TLS in practice
            // sends no `close_notify`. A close that is not clean comes with a
            // failed result or a forced stop, so over TLS teardown aborts
            // rather than send `close_notify` and wait for it.
            within_close_time(clock, *close_time, async {
                if output.finish(io).await.is_ok() && lingers {
                    let _ = input.discard(io).await;
                }
            })
            .await;
        }
        // Both cleanups run regardless of the exchange or the other cleanup result.
        let input_closed = input.close().await;
        let output_closed = output.close().await;
        result?;
        input_closed?;
        output_closed?;
        Ok(())
    }
}

/// Run `closing` for at most `close_time`, dropping it when the time passes.
/// Zero polls it once, without a timer. A time the clock cannot represent
/// means no bound but the I/O signal the close observes; `timeout` would
/// instead fail at once and end the close. A timer the clock cannot arm, as
/// when its queue is full, likewise ends the close at once, as the time
/// passing does: a shortage of timers closes abruptly rather than without a
/// bound. The returned future is whichever of the three applies, built from
/// combinators rather than an `async` body, which would hold `closing` both
/// as its argument and as what it awaits.
pub(crate) fn within_close_time<C: Clock, F: Future + Send>(
    clock: &C,
    close_time: Duration,
    closing: F,
) -> impl Future<Output = ()> + Send {
    if close_time.is_zero() {
        Either::Left(poll_immediate(closing).map(drop))
    } else if clock.now().checked_add(close_time).is_some() {
        Either::Right(Either::Left(clock.timeout(close_time, closing).map(drop)))
    } else {
        Either::Right(Either::Right(closing.map(drop)))
    }
}

#[allow(clippy::too_many_arguments)]
async fn exchanges<'scope, R, W, H, P>(
    input: &mut LentInput<R>,
    output: &mut ResponseWriter<W>,
    handler: &H,
    peer: &Arc<Peer>,
    signals: Signals<'_>,
    progress: &mut Progress,
    scheme: &Scheme,
    parent: P,
) -> Result<(), Error>
where
    R: ReadableStream + Send + 'scope,
    W: WritableStream,
    H: Handler<'scope, ServerContext>,
    P: Parent<'scope> + 'scope,
    P::Scheduler: Clock + Sync,
{
    let Signals { stop, io } = signals;
    let relay = InterimRelay::new();
    // One context serves every exchange, renewed for each.
    let mut context = ServerContext::new(peer.clone(), relay.sender());
    loop {
        // A stop ends the wait for the next request, but not one the client has begun sending.
        let (mut request, exchange) = match input.read_request_with_idle(stop, io).await {
            Ok(Some(pair)) => pair,
            Ok(None) => return Ok(()),
            // A stop that ends the wait for another request closes the
            // connection cleanly, ending the output within the close time,
            // over TLS with close_notify when the client reads it.
            Err(base_http1::Error::Cancelled) if stop.is_cancelled() && !io.is_cancelled() => {
                return Ok(());
            }
            Err(error) => {
                if !matches!(error, base_http1::Error::Cancelled) {
                    let status = if matches!(error, base_http1::Error::Limit(_)) {
                        Status::new(431).unwrap()
                    } else {
                        Status::BAD_REQUEST
                    };
                    // A bad request cannot be reused even if rejection succeeds.
                    let _ = output.reject(status, io).await;
                }
                return Err(error.into());
            }
        };
        progress.exchanging = true;
        request.scheme.get_or_insert_with(|| scheme.clone());
        let result = {
            context.renew(peer, &relay);
            let mut called = pin!(handler.call(request, &mut context, io));
            // Write each interim response the handler hands over while still
            // polling the handler, which waits for it. Each wait is cancellable
            // on its own, rather than as one block, so that the interim writer,
            // large and rarely used, is pinned here when used instead of being
            // moved with the block for every request.
            let result = loop {
                let response =
                    match cancellable(select(called.as_mut(), pin!(relay.next())), io).await {
                        Ok(Either::Left((result, _))) => break Ok(result),
                        Ok(Either::Right((response, _))) => response,
                        Err(error) => break Err(error),
                    };
                let mut writer = output.interim(exchange.version());
                let written = pin!(writer.on_interim_response(response, io));
                match cancellable(select(written, called.as_mut()), io).await {
                    Ok(Either::Left((written, _))) => relay.complete(written),
                    // The handler abandoned its send; dropping the write
                    // poisons output if it had started.
                    Ok(Either::Right((result, _))) => break Ok(result),
                    Err(error) => break Err(error),
                }
            };
            relay.finish();
            result?
        };
        // The response can borrow the input lane, which a failure inspects, so only a successful result leaves this block.
        let mut response = 'handled: {
            let error = match result.map_err(|error| Error::Handler(Box::new(error))) {
                Ok(response) => break 'handled response,
                Err(error) => error,
            };
            // Cancellation can arrive between polling the outer signal and polling a handler which propagates a cancelled body operation.
            if io.is_cancelled() {
                return Err(Error::Cancelled);
            }
            // No final head has been written, so the peer can still learn of the failure: failed request input means the request was bad, and anything else is a server error. The input position may be unknown and unread input may remain, so the connection always closes afterwards; output already out of sync refuses the response and just closes. The input is taken back from a request body that outlived the handler, whose later reads fail.
            input.reclaim().await;
            let status = if input.input().is_some_and(RequestReader::is_poisoned) {
                Status::BAD_REQUEST
            } else {
                Status::INTERNAL_SERVER_ERROR
            };
            let _ = output.reject(status, io).await;
            return Err(error);
        };
        // A connection asked to stop closes after this exchange, and says so if it still can.
        if stop.is_cancelled() {
            response.persistent = Some(false);
        }
        // A switching response whose body streams itself is given the
        // connection's output once its head is written, and its input, since
        // the connection reads no further request. The connection ends after
        // it.
        if ResponseWriter::<W>::switches(&exchange, &response.metadata)
            && let Some(streamable) = response.body.take_streamable()
        {
            // The input is taken back before the switch is written, from when
            // a read of the request body would read raw input owed to the
            // session. A switch the writer accepts has its request body read,
            // and an ended body reads without its input, so the input comes
            // back as soon as any read that ended it returns. One it refuses,
            // as over an unread body, is refused first: the response may hold
            // a read of that body, which only dropping the response, below,
            // lets go of.
            let written = async {
                output.check_switch(&exchange, &response.metadata, io)?;
                input.reclaim().await;
                output.write_switch(&exchange, &response.metadata, io).await
            }
            .await;
            let switched = match written {
                Ok(switched) => switched,
                Err(error) => {
                    drop(streamable);
                    drop(response);
                    if output.is_usable() && !matches!(error, base_http1::Error::Cancelled) {
                        // Taken back from the request body, so the connection
                        // can linger after the refusal.
                        input.reclaim().await;
                        let _ = output.reject(Status::INTERNAL_SERVER_ERROR, io).await;
                        return Err(Error::Response(error.into()));
                    }
                    return Err(error.into());
                }
            };
            let streamed = streamable
                .stream(Some(input.switched()), switched, parent, io)
                .await;
            drop(response);
            progress.requests += 1;
            return match streamed {
                Ok(()) => {
                    output.end_switch();
                    Ok(())
                }
                Err(_) if io.is_cancelled() => Err(Error::Cancelled),
                Err(error) => Err(Error::Handler(Box::new(error))),
            };
        }
        let written = output.write_response(&exchange, &mut response, io).await;
        drop(response);
        let persistent = match written {
            Ok(persistent) => persistent,
            // Usable output means the writer refused the response before writing any of it, so the peer can still learn of the failure; the request may be unfinished, so the connection closes afterwards.
            Err(error) if output.is_usable() && !matches!(error, base_http1::Error::Cancelled) => {
                // Take the input back from the request body, so the connection
                // can linger after the rejection.
                input.reclaim().await;
                let _ = output.reject(Status::INTERNAL_SERVER_ERROR, io).await;
                return Err(Error::Response(error.into()));
            }
            Err(error) => return Err(error.into()),
        };
        progress.requests += 1;
        if !persistent {
            return Ok(());
        }
        // The request body may outlive its handler, such as one a client is
        // still forwarding; the next request waits until it ends or is dropped.
        input.returned(io).await?;
        progress.exchanging = false;
        if !input.is_reusable() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base_scheduler_native::NativeScheduler;
    use futures_lite::future::{block_on, yield_now};
    use std::{
        hint::black_box,
        mem::{align_of_val, size_of_val},
    };

    // A close that holds 4 KiB while it waits.
    fn closing() -> impl Future<Output = ()> + Send {
        let held = [0_u8; 4096];
        async move {
            yield_now().await;
            black_box(&held);
        }
    }

    #[test]
    fn bounding_a_close_by_the_close_time_holds_it_once() {
        let scheduler = NativeScheduler::new().unwrap();
        let close_time = Duration::from_secs(1);
        let timeout = size_of_val(&scheduler.timeout(close_time, closing()));
        let bounded = within_close_time(&scheduler, close_time, closing());
        let size = size_of_val(&bounded);
        // At most a discriminant, padded to the future's alignment, more
        // than the timeout, which holds it once.
        assert!(
            size <= timeout + align_of_val(&bounded),
            "{size} bytes for a {timeout}-byte timeout"
        );
        // Run it too, so that the close it bounds runs.
        block_on(bounded);
        block_on(scheduler.shutdown());
    }
}
