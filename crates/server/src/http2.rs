// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2 connections: one driver per connection, which polls every
//! stream's exchange within the connection's own future, without spawning.

use crate::{
    Error, Handler, Options, Peer, ServerContext, cancellable,
    connection::{Progress, Signals, within_close_time},
    exchanges::Worker,
};
use base_buffer::StreamBuffer;
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    InterimRelay, Response, Scheme, Status,
    body::{EmptyBody, End, ReadableBody, Streamable},
};
use base_http_protocol::ProtocolError;
use base_http2::{Driver, ErrorCode, Incoming, Role, StreamOutput, frame::StreamId};
use base_scheduler::{Cancellation, Clock, OperationError, Parent, TimeoutError};
use std::{
    future::poll_fn,
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

/// The HTTP/2 connection preface a client sends first (RFC 9113 §3.4).
const PREFACE: &[u8; 24] = base_http2::frame::PREFACE;

/// An HTTP/2 connection, and any input read before it was selected.
pub(crate) struct Http2Connection<R, W> {
    reader: R,
    writer: W,
    input: StreamBuffer,
    options: base_http2::Options,
    close_time: Duration,
}

/// What preface detection found, with the bytes it read.
pub(crate) enum Detected {
    /// The HTTP/2 preface.
    Http2(StreamBuffer),
    /// Bytes that are not the preface: they cannot begin it, or the input
    /// ended first.
    Http1(Vec<u8>),
}

/// Read until the bytes are the HTTP/2 preface or cannot begin it, within
/// the preface timeout.
pub(crate) async fn detect<R: ReadableStream, C: Clock>(
    reader: &mut R,
    options: &Options,
    clock: &C,
    cancellation: &Cancellation,
) -> Result<Detected, Error> {
    let mut inspected = [0; PREFACE.len()];
    let mut size = 0;
    let reading = async {
        while size < PREFACE.len() {
            let read = reader
                .read_into(&mut inspected[size..], cancellation)
                .await
                .map_err(|error| match error {
                    OperationError::Cancelled(_) => Error::Cancelled,
                    OperationError::Io(error) => Error::Io(error),
                })?;
            if read == 0 {
                break;
            }
            size += read;
            if inspected[..size] != PREFACE[..size] {
                break;
            }
        }
        Ok::<_, Error>(())
    };
    match clock.timeout(options.http2.preface_timeout, reading).await {
        Ok(result) => result?,
        Err(TimeoutError::Elapsed) => {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "no request or HTTP/2 preface in time",
            )));
        }
        // A timer that could not be armed, as when the scheduler's timer
        // queue is full, ends the connection with the clock's error: the
        // peer did not miss its deadline.
        Err(TimeoutError::Clock(error)) => return Err(Error::Io(error.into())),
    }
    let inspected = &inspected[..size];
    if size == PREFACE.len() && inspected == PREFACE {
        let mut input = StreamBuffer::new();
        input.extend(inspected);
        Ok(Detected::Http2(input))
    } else {
        Ok(Detected::Http1(inspected.to_vec()))
    }
}

impl<R: ReadableStream + Send, W: WritableStream> Http2Connection<R, W> {
    pub(crate) fn new(reader: R, writer: W, input: StreamBuffer, options: &Options) -> Self {
        Self {
            reader,
            writer,
            input,
            options: options.http2.clone(),
            close_time: options.close_time,
        }
    }

    /// Serve the connection's streams until it ends, then retire both
    /// directions. A graceful stop drains the connection: its streams
    /// complete, and no more are accepted. A switched stream's streamable is
    /// given `parent`, the connection's, as over HTTP/1.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn serve<'scope, H, C, P>(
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
        let Signals { stop, io } = signals;
        let driver = Driver::new(Role::Server, self.options.clone(), clock.now(), io);
        let Self {
            reader,
            writer,
            input,
            close_time,
            ..
        } = &mut self;
        let (read, write) = {
            let mut reading = pin!(driver.read(reader, input, clock, io));
            let mut writing = pin!(driver.write(writer, io));
            let mut stopping = pin!(stop.cancelled());
            let mut forcing = pin!(io.cancelled());
            // The responses sent whole, counted by the workers, which run
            // only within this connection's poll.
            let answered_count = AtomicUsize::new(0);
            let mut exchanges = crate::exchanges::Exchanges::new();
            let (mut read, mut write) = (None, None);
            let (mut draining, mut forced) = (false, false);
            poll_fn(|context| {
                loop {
                    if !forced && forcing.as_mut().poll(context).is_ready() {
                        forced = true;
                        driver.stop();
                    }
                    if !draining && stopping.as_mut().poll(context).is_ready() {
                        draining = true;
                        driver.drain(clock.now());
                    }
                    if read.is_none()
                        && let Poll::Ready(result) = reading.as_mut().poll(context)
                    {
                        read = Some(result);
                    }
                    exchanges.poll(context, |worker| {
                        let connection = Serving {
                            driver: &driver,
                            peer,
                            scheme,
                            answered_count: &answered_count,
                            clock,
                            close_time: *close_time,
                        };
                        work(worker, connection, handler, parent)
                    });
                    progress.requests += answered_count.load(Ordering::Relaxed) as u64;
                    answered_count.store(0, Ordering::Relaxed);
                    progress.exchanging = !exchanges.is_empty();
                    if write.is_none()
                        && let Poll::Ready(result) = writing.as_mut().poll(context)
                    {
                        write = Some(result);
                        // The exchanges learn that the connection ended.
                        continue;
                    }
                    break;
                }
                // A forced stop abandons handlers that ignore it.
                if write.is_some() && (exchanges.is_empty() || forced) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            (read, write.expect("the writer ended"))
        };
        // The driver reports cancellation only when `io` is cancelled.
        let result = match (write, read) {
            _ if io.is_cancelled() => Err(Error::Cancelled),
            (Err(error), _) | (Ok(()), Some(Err(error))) => {
                Err(Error::Protocol(ProtocolError::Http2(error)))
            }
            _ => Ok(()),
        };
        if result.is_ok() {
            // End the output, so the client reads the GOAWAY and then the end
            // of the stream; over TLS, `close_notify` too.
            within_close_time(clock, *close_time, async {
                let _ = writer.finish(io).await;
            })
            .await;
        }
        let input_closed = reader.close().await;
        let output_closed = writer.close().await;
        result?;
        input_closed?;
        output_closed?;
        Ok(())
    }
}

/// What a connection's workers share.
struct Serving<'c, C> {
    driver: &'c Driver,
    peer: &'c Arc<Peer>,
    scheme: &'c Scheme,
    // The responses sent whole.
    answered_count: &'c AtomicUsize,
    clock: &'c C,
    close_time: Duration,
}

/// A worker: accept a stream and run its exchange, the handler then its
/// response, until the connection accepts no more. The exchange runs within
/// the worker's own state, so that what it accepts moves least. Its relay and
/// its context outlive each exchange, as HTTP/1's do a connection's, and the
/// context is renewed for each.
async fn work<'scope, H, C, P>(worker: Worker, connection: Serving<'_, C>, handler: &H, parent: P)
where
    H: Handler<'scope, ServerContext>,
    C: Clock,
    P: Parent<'scope> + 'scope,
    P::Scheduler: Clock + Sync,
{
    let Serving {
        driver,
        peer,
        scheme,
        answered_count,
        ..
    } = connection;
    let relay = InterimRelay::default();
    let mut context = ServerContext::new(peer.clone(), relay.sender());
    // Where the driver writes each request it accepts, so that the request
    // moves from there into its handler rather than through the accept.
    let mut slot = None;
    while poll_fn(|_| {
        worker.poll_accept(false, |context| driver.poll_accept_into(context, &mut slot))
    })
    .await
    {
        let Incoming {
            stream,
            mut request,
            cancellation,
        } = slot.take().expect("an accepted request is in the slot");
        request
            .metadata
            .scheme
            .get_or_insert_with(|| scheme.clone());
        let mut result = {
            context.renew(peer, &relay);
            let mut called = pin!(handler.call(request, &mut context, &cancellation));
            let mut next = pin!(relay.next());
            // Send each interim response the handler hands over while still
            // polling the handler, which waits for it; the handler is polled
            // first, and its result is returned as it is, never moved through
            // a selection. A reset cancels the handler, whether or not it
            // observes its cancellation.
            let polled = poll_fn(|context| {
                loop {
                    if let Poll::Ready(result) = called.as_mut().poll(context) {
                        return Poll::Ready(result);
                    }
                    let Poll::Ready(response) = next.as_mut().poll(context) else {
                        return Poll::Pending;
                    };
                    next.set(relay.next());
                    relay.complete(driver.send_interim(stream, &response));
                }
            });
            let result = cancellable(polled, &cancellation).await;
            relay.finish();
            result
        };
        // The streamable is taken through a borrow of the result, where the
        // response lies, rather than through a mutable binding of the
        // response: borrowing such a binding was found to give it a slot of
        // its own, and so a copy of the response, before the response is
        // sent.
        let streamable = match &mut result {
            Ok(Ok(response)) => response.body.take_streamable(),
            _ => None,
        };
        let answered = match result {
            Ok(Ok(response)) => match streamable {
                Some(streamable) => {
                    switch(
                        &connection,
                        stream,
                        response,
                        streamable,
                        parent,
                        &cancellation,
                    )
                    .await
                }
                None => {
                    let sent = driver.send_response(stream, response, &cancellation).await;
                    // A head the driver refused, before any of it was sent,
                    // is answered as a handler's failure is.
                    if sent.is_err() && driver.is_unanswered(stream) {
                        fail(driver, stream, &cancellation).await;
                    }
                    sent.is_ok()
                }
            },
            // No final head has been sent, so the peer can still learn of the
            // failure; the connection's other streams go on.
            Ok(Err(_)) => {
                fail(driver, stream, &cancellation).await;
                false
            }
            Err(_) => false,
        };
        driver.finish(stream);
        if answered {
            // Only this connection's poll counts, so no read-modify-write.
            answered_count.store(
                answered_count.load(Ordering::Relaxed) + 1,
                Ordering::Relaxed,
            );
        }
    }
}

// Answer a stream with a 500, which a stream already answered or reset
// refuses.
async fn fail(driver: &Driver, stream: StreamId, cancellation: &Cancellation) {
    let response = Response::new(Status::INTERNAL_SERVER_ERROR, EmptyBody);
    let _ = driver.send_response(stream, response, cancellation).await;
}

/// Run a switched exchange: the response's head, a 2xx to a CONNECT, then
/// its streamable, given the request body as its input and the stream's
/// output, polled in the worker, which is the stream's own future, until it
/// finishes. Returns whether it finished. A streamable on a response that
/// does not switch, such as a 2xx to another method or a 101 to a GET, or
/// one whose head the driver refuses, is answered with a 500 instead, as
/// `design/duplex.md` requires. One that fails resets the stream with
/// `INTERNAL_ERROR`. Once the streamable has finished and the output has
/// ended, the peer's END_STREAM is awaited within the close time, so that
/// the switched connection closes in order (RFC 8441 §5); a peer that does
/// not end it by then is reset with `CANCEL` when the stream finishes.
async fn switch<'scope, B, S, C, P>(
    connection: &Serving<'_, C>,
    stream: StreamId,
    response: Response<B>,
    streamable: S,
    parent: P,
    cancellation: &Cancellation,
) -> bool
where
    B: ReadableBody,
    S: Streamable,
    C: Clock,
    P: Parent<'scope> + 'scope,
    P::Scheduler: Clock + Sync,
{
    let driver = connection.driver;
    if driver.send_head(stream, &response.metadata).is_err() {
        drop(streamable);
        drop(response);
        fail(driver, stream, cancellation).await;
        return false;
    }
    let output = StreamOutput::new(driver, stream);
    let streamed = streamable
        .stream(None::<EmptyBody>, output, parent, cancellation)
        .await;
    drop(response);
    if streamed.is_err() {
        // An exchange is cancelled only once its stream is reset or closed,
        // or its connection has ended, so a cancelled session's reset sends
        // nothing.
        driver.reset_stream(stream, ErrorCode::INTERNAL_ERROR);
        return false;
    }
    // The server ends an output the streamable did not; one already ended
    // or reset has nothing to end.
    let _ = driver.send_end(stream, End::default());
    within_close_time(
        connection.clock,
        connection.close_time,
        poll_fn(|context| driver.poll_remote_end(stream, context)),
    )
    .await;
    true
}
