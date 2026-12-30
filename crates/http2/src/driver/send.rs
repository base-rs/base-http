// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sending a stream's messages: heads at once, and bodies a frame at a
//! time as credit and the output's room allow.

use super::{
    Driver, Error, OUTPUT_SIZE_LIMIT, State,
    room::{RoomWait, Wait},
    set_waker,
};
use crate::{ErrorCode, SendError, frame::StreamId};
use base_http::{
    Response,
    body::{Available, BodyError, BufferList, End, Read, ReadableBody},
};
use base_scheduler::Cancellation;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::MutexGuard,
    task::{Context, Poll},
};

impl Driver {
    /// Send a server's final response: its head, then its body and any
    /// trailers. Once the head is sent, a body that fails, or a send that is
    /// cancelled, resets the stream; only a body that ends ends the stream.
    /// A response refused before its head leaves the stream to `finish`.
    ///
    /// A send woken for its turn at the output's room is to be polled, or
    /// dropped: until it is, the connection's other senders waiting for
    /// room may wait for it, until the writer next takes the output.
    pub async fn send_response<B: ReadableBody>(
        &self,
        id: StreamId,
        response: Response<B>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let (head, mut body) = response.into_parts();
        let content_length = match (head.content_length, body.length()) {
            (Some(declared), Some(size)) if declared != size => {
                return Err(Error::Send(SendError::Invalid(
                    "content-length contradicts the body's length",
                )));
            }
            (declared, size) => declared.or(size),
        };
        // A body that already knows its end, such as an empty one, lets the
        // head end the stream.
        let mut scratch = BufferList::new();
        let end = match body.try_read(&mut scratch, 0) {
            Ok(Some(Read { end, .. })) => end,
            Ok(None) => None,
            Err(error) => return Err(Error::Body(BodyError::new(error))),
        };
        {
            let mut state = self.lock();
            state.check(id)?;
            let ended = state.connection.is_bodiless(id, head.status)
                || end.as_ref().is_some_and(|end| end.trailers().is_none());
            state.connection.respond(id, &head, content_length, ended)?;
            state.wake_writer();
            if ended {
                body.close(None);
                return Ok(());
            }
        }
        let result = self.pump(id, &mut body, end, cancellation).await;
        self.failed(id, &mut body, result)
    }

    /// Whether a server's stream has yet to send its final response's head,
    /// as after a response refused before it, so that another can be sent.
    pub fn is_unanswered(&self, id: StreamId) -> bool {
        self.lock().connection.is_awaiting_head(id)
    }

    // Reset the stream of a body that failed or was cancelled.
    fn failed<B: ReadableBody>(
        &self,
        id: StreamId,
        body: &mut B,
        result: Result<(), Error>,
    ) -> Result<(), Error> {
        if let Err(error) = &result {
            // Never END_STREAM for a body that did not end.
            let code = match error {
                Error::Body(_) | Error::Send(SendError::Promise | SendError::DeclaredSize) => {
                    ErrorCode::INTERNAL_ERROR
                }
                _ => ErrorCode::CANCEL,
            };
            {
                let mut state = self.lock();
                self.reset(&mut state, id, code);
                state.wake_writer();
            }
            body.close(None);
        }
        result
    }

    async fn pump<B: ReadableBody>(
        &self,
        id: StreamId,
        body: &mut B,
        mut end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        // Data the body has read and the windows have not yet let out.
        let mut staged = BufferList::new();
        loop {
            if staged.is_empty()
                && let Some(end) = end.take()
            {
                return self.send_end(id, end);
            }
            // A body that has only its end left sends it without credit,
            // which an empty END_STREAM needs none of.
            if staged.is_empty() && body.available() == Available::last(0) {
                end = match body.try_read(&mut staged, 0) {
                    Ok(Some(Read {
                        size: 0,
                        end: Some(end),
                    })) => Some(end),
                    Ok(_) => return Err(Error::Send(SendError::Promise)),
                    Err(error) => return Err(Error::Body(BodyError::new(error))),
                };
                continue;
            }
            let limit = match self.writable_now(id, cancellation) {
                Some(limit) => limit,
                None => self.writable(id, cancellation).await?,
            };
            if limit == 0 {
                // The declared size is sent: only the end may follow, which
                // a read of one byte finds without a read at 0 spinning.
                let read = self.read_body(body, &mut staged, 1, cancellation).await?;
                if read.size != 0 {
                    return Err(Error::Send(SendError::DeclaredSize));
                }
                end = read.end;
                continue;
            }
            if staged.is_empty() {
                let available = body.available();
                if available.is_known() {
                    // Path 1: the body said what its next read adds, so the
                    // frame's header is written first and the payload read
                    // in place after it, under the lock, which a read that
                    // performs no I/O, as `try_read` is, holds briefly. A
                    // read that panics has its frame removed and its stream
                    // reset before the panic continues.
                    let mut read = None;
                    let mut failure = None;
                    let sent = {
                        // The writer is woken as the lock is released, even
                        // by a read's panic, whose stream reset it writes.
                        let mut state = WakingWriter(self.lock());
                        // The guard's state.
                        state.0.connection.send_data_exact(
                            id,
                            available.size,
                            available.end,
                            |list, size| match body.try_read(list, size) {
                                Ok(Some(next)) => {
                                    // A promised end must come, without trailers,
                                    // since the frame's header carries it.
                                    let kept = !(available.end && size == available.size)
                                        || next
                                            .end
                                            .as_ref()
                                            .is_some_and(|end| end.trailers().is_none());
                                    read = Some(next);
                                    kept
                                }
                                Ok(None) => false,
                                Err(error) => {
                                    failure = Some(error);
                                    false
                                }
                            },
                        )
                    };
                    let sent = match sent {
                        Err(SendError::Promise) => {
                            return Err(match failure {
                                Some(error) => Error::Body(BodyError::new(error)),
                                None => Error::Send(SendError::Promise),
                            });
                        }
                        sent => sent?,
                    };
                    // The frame ended the stream.
                    if available.end && sent == available.size {
                        return Ok(());
                    }
                    match read {
                        // The body ended unpromised, perhaps with trailers,
                        // which the loop sends next.
                        Some(Read {
                            end: Some(next), ..
                        }) => end = Some(next),
                        // More follows, or the window let nothing out.
                        _ => yield_now().await,
                    }
                    continue;
                }
                // Path 2: read what the body has available, or wait for it, into
                // a list of the stream's own, outside the connection's lock,
                // since `read` waits, and move it after the frame's header.
                let read = body
                    .try_read(&mut staged, limit)
                    .map_err(|error| Error::Body(BodyError::new(error)))?;
                match read {
                    Some(read) => end = read.end,
                    None => {
                        end = self
                            .read_body(body, &mut staged, limit, cancellation)
                            .await?
                            .end;
                        // The wait may have outlasted the stream or its
                        // credit, which the loop checks again.
                        continue;
                    }
                }
            }
            let ending = end.as_ref().is_some_and(|end| end.trailers().is_none());
            {
                let mut state = self.lock();
                state.connection.send_data_from(id, &mut staged, ending)?;
                state.wake_writer();
            }
            if ending && staged.is_empty() {
                return Ok(());
            }
            yield_now().await;
        }
    }

    async fn read_body<B: ReadableBody>(
        &self,
        body: &mut B,
        staged: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        body.read(staged, limit, cancellation)
            .await
            .map_err(|error| match cancellation.is_cancelled() {
                true => Error::Cancelled,
                false => Error::Body(BodyError::new(error)),
            })
    }

    /// End the body of a stream whose data is all sent: send its trailers,
    /// or end the stream.
    pub fn send_end(&self, id: StreamId, mut end: End) -> Result<(), Error> {
        let mut state = self.lock();
        state.check(id)?;
        let result = match end.take_trailers() {
            Some(trailers) => state.connection.trailers(id, &trailers),
            None => state
                .connection
                .send_data_exact(id, 0, true, |_, _| true)
                .map(|_| ()),
        };
        // An end that fails for the stream's own reasons reset it, which its
        // receiver learns of, as a failed send's does; the writer writes the
        // reset.
        if let Err(SendError::DeclaredSize | SendError::Promise) = result {
            self.reset(&mut state, id, ErrorCode::INTERNAL_ERROR);
        }
        state.wake_writer();
        Ok(result?)
    }

    // How much `id` may send at once, when it is not cancelled, has credit,
    // and finds room in the output that no other sender waits for, as most
    // frames do: `writable`'s ready case, without its wait. `None` changes
    // nothing, and leaves every other case to `writable`.
    #[inline(always)]
    fn writable_now(&self, id: StreamId, cancellation: &Cancellation) -> Option<usize> {
        if cancellation.is_cancelled() {
            return None;
        }
        let mut state = self.lock();
        if !state.has_free_room() || state.check(id).is_err() {
            return None;
        }
        let capacity = state.connection.send_capacity(id);
        if capacity == 0 {
            return None;
        }
        let frame_size = state.connection.remote_settings().frame_size_limit as usize;
        Some(capacity.min(frame_size))
    }

    // Wait until `id` may send data, returning how much: some credit and
    // room in the output, or only its end when its declared size is sent.
    pub(super) async fn writable(
        &self,
        id: StreamId,
        cancellation: &Cancellation,
    ) -> Result<usize, Error> {
        let mut cancelled = pin!(cancellation.cancelled());
        let mut wait = RoomWait::new(self, id);
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Error::Cancelled));
            }
            wait.polled(poll_writable(&mut self.lock(), id, context))
        })
        .await
    }
}

// Whether `id` may send data, and how much: some credit and room in the
// output, or only its end when its declared size is sent. The client sends
// under the same lock, so it sends what this found, which nothing can change
// between; the server's `pump`, which may read its body outside the lock,
// waits through `writable` and sends under a later one. It is inlined: called, it slowed the server's loop by about 4%
// of its cycles under one codegen unit, from its layout.
#[inline(always)]
pub(super) fn poll_writable(
    state: &mut State,
    id: StreamId,
    context: &mut Context<'_>,
) -> Poll<Result<usize, Error>> {
    if let Err(error) = state.check(id) {
        state.leave_room(id);
        return Poll::Ready(Err(error));
    }
    let capacity = state.connection.send_capacity(id);
    if capacity == 0 {
        // Waiting for credit, not for room, which a turn it was woken for
        // passes to the next sender.
        state.leave_room(id);
        if state.connection.send_remaining(id) == Some(0) {
            return Poll::Ready(Ok(0));
        }
        // The check found the stream's entry.
        let entry = state
            .streams
            .get_mut(&id)
            .expect("a checked stream has its entry");
        set_waker(&mut entry.sender, context);
        return Poll::Pending;
    }
    std::task::ready!(state.poll_room(id, Wait::Send, context));
    let frame_size = state.connection.remote_settings().frame_size_limit as usize;
    Poll::Ready(Ok(capacity.min(frame_size)))
}

pub(super) fn output_is_full(state: &mut State) -> bool {
    state.connection.output().len() >= OUTPUT_SIZE_LIMIT
}

// Let the connection's other streams send before this one sends again.
pub(super) async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

// The driver's state, whose writer is woken when it is released.
struct WakingWriter<'a>(MutexGuard<'a, State>);

impl Drop for WakingWriter<'_> {
    fn drop(&mut self) {
        self.0.wake_writer();
    }
}
