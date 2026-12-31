// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A client's streams: each opens with its request, sends its body from
//! the caller's buffers, and receives its interim responses, then its final
//! one.

use super::{
    Driver, Entry, Error, Heads, IncomingBody, State, body::Inbox, register, room::RoomWait,
    set_waker,
};
use crate::{SendError, frame::StreamId};
use base_buffer::BufferList;
use base_http::{RequestMetadata, Response, ResponseMetadata, body::End};
use base_scheduler::Cancellation;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll, ready},
};

/// What a client's stream receives in answer to its request.
#[derive(Debug)]
pub enum Answer {
    /// An interim response, 1xx other than 101; more follow.
    Interim(ResponseMetadata),
    /// The final response.
    Response(Response<IncomingBody>),
}

impl Driver {
    /// Wait until the number of streams this client may have open at once
    /// differs from `limit`, and return it: the peer's limit, bounded by the
    /// identifiers left and at most
    /// [`ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT`](crate::connection::ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT)
    /// until the peer's first SETTINGS, as
    /// [`Connection::concurrency_limit`](crate::Connection::concurrency_limit)
    /// says. `None`, once no more streams can be opened, is final.
    pub fn poll_concurrency_limit(
        &self,
        context: &mut Context<'_>,
        limit: Option<u32>,
    ) -> Poll<Option<u32>> {
        let mut state = self.lock();
        let current = concurrency_limit(&state);
        if current != limit || current.is_none() {
            return Poll::Ready(current);
        }
        register(&mut state.capacity, context);
        Poll::Pending
    }

    /// The number of streams this client may have open at once now, as
    /// [`poll_concurrency_limit`](Self::poll_concurrency_limit) returns it.
    pub fn concurrency_limit(&self) -> Option<u32> {
        concurrency_limit(&self.lock())
    }

    /// Open a stream with a client's request, once the peer's limit on
    /// concurrent streams allows: `content_length` is its body's declared size,
    /// and `end` ends the stream with the head, for a request without a
    /// body. The stream's cancellation is cancelled when it is reset or the
    /// connection ends. Fails with [`SendError::Unavailable`] once no more
    /// streams can be opened, as after GOAWAY. A request sent as extended
    /// CONNECT waits for the peer's first SETTINGS, even while streams may
    /// open before it, and fails unsent, with [`SendError::Invalid`], unless the
    /// peer enabled extended CONNECT, as
    /// [`Connection::open`](crate::Connection::open) says.
    pub async fn open(
        &self,
        head: &RequestMetadata,
        content_length: Option<u64>,
        end: bool,
        cancellation: &Cancellation,
    ) -> Result<(StreamId, Cancellation), Error> {
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Error::Cancelled));
            }
            let mut state = self.lock();
            if let Some(ended) = state.ended {
                return Poll::Ready(Err(ended.error()));
            }
            if state.connection.concurrency_limit().is_none() {
                return Poll::Ready(Err(Error::Send(SendError::Unavailable)));
            }
            // Every read wakes the capacity's wakers, so the peer's first
            // SETTINGS does.
            if !state.connection.has_room()
                || (head.protocol.is_some()
                    && !state.connection.has_remote_settings()
                    && crate::encode::request_form(head)
                        == Ok(crate::encode::RequestForm::ExtendedConnect))
            {
                register(&mut state.capacity, context);
                return Poll::Pending;
            }
            let id = state.connection.open(head, content_length, end)?;
            let queue = Inbox::new(id, self.shared.signal.clone(), false);
            let stream = self.shared.cancellation.child();
            // Made inside the map's insert rather than here, which saves two
            // of its moves into the slot.
            state.streams.insert_with(id, || {
                let mut entry = Entry::new(queue, Heads::responses(), stream.clone());
                entry.receiving = true;
                entry
            });
            state.wake_writer();
            Poll::Ready(Ok((id, stream)))
        })
        .await
    }

    /// The next answer to a client's request: its interim responses, then
    /// its final response, whose body the stream's data fills. A stream this
    /// driver doesn't know, or a server's stream, has none: `Error::Closed`.
    pub fn poll_answer(
        &self,
        id: StreamId,
        context: &mut Context<'_>,
    ) -> Poll<Result<Answer, Error>> {
        let mut state = self.lock();
        let ended = state.ended;
        // A server's stream has no answer to wait for.
        let Some(entry) = state
            .streams
            .get_mut(&id)
            .filter(|entry| matches!(entry.heads, Heads::Responses { .. }))
        else {
            return Poll::Ready(Err(Error::Closed));
        };
        let (interim, response) = entry.responses();
        if let Some(head) = interim.pop_front() {
            return Poll::Ready(Ok(Answer::Interim(head)));
        }
        if let Some(head) = response.take() {
            entry.receiving = false;
            // The declared size is the representation's, even for a
            // response to HEAD, which sends none of it; a body received
            // whole without one knows its size.
            let size = head.content_length.or_else(|| entry.queue.ended_size());
            let body = IncomingBody::new(entry.queue.clone(), size);
            // The body reads its queue itself, so a stream whose request
            // and response have both ended is done.
            state.retire(id);
            return Poll::Ready(Ok(Answer::Response(Response::from_parts(head, body))));
        }
        let error = match (entry.reset, ended) {
            (Some((code, remote)), _) => Error::Reset { code, remote },
            (None, Some(ended)) => ended.error(),
            (None, None) => {
                set_waker(&mut entry.receiver, context);
                return Poll::Pending;
            }
        };
        // No answer will come.
        entry.receiving = false;
        state.retire(id);
        Poll::Ready(Err(error))
    }

    /// Stop waiting for a client's answer, abandoning the stream's input:
    /// the stream is reset with `CANCEL` unless its input had ended.
    pub fn discard(&self, id: StreamId) {
        let mut state = self.lock();
        if let Some(entry) = state.streams.get_mut(&id)
            && entry.receiving
        {
            entry.receiving = false;
            entry.heads = Heads::responses();
            // A body nobody reads abandons the input, as dropping one does.
            drop(IncomingBody::new(entry.queue.clone(), None));
            state.retire(id);
        }
        state.wake_writer();
    }

    /// Send the data in `buffer` on a stream whose head is sent, a frame at
    /// a time as credit and the output's room allow, then `end`, when
    /// given: trailers, or the end of the stream. A send that fails or is
    /// cancelled resets the stream; one refused because the stream sends no
    /// more, `Send(Closed)`, leaves it to receive, as when a server that
    /// answered resets it with `NO_ERROR`, asking the client to stop sending
    /// the request without error (RFC 9113 §8.1).
    ///
    /// A send woken for its turn at the output's room is to be polled, or
    /// dropped: until it is, the connection's other senders waiting for
    /// room may wait for it, until the writer next takes the output.
    pub async fn send(
        &self,
        id: StreamId,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let result = self.push(id, buffer, end, cancellation).await;
        if let Err(error) = &result
            && !matches!(error, Error::Send(SendError::Closed))
        {
            let mut state = self.lock();
            self.reset(&mut state, id, reset_code(error));
            state.wake_writer();
        }
        result
    }

    async fn push(
        &self,
        id: StreamId,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        // Data ends the stream with its last frame, when no trailers follow.
        let ending = end.as_ref().is_some_and(|end| end.trailers().is_none());
        let mut cancelled = pin!(cancellation.cancelled());
        let mut wait = RoomWait::new(self, id);
        while !buffer.is_empty() {
            // Each frame is sent under the lock that found the stream may
            // send it, so a reset is either seen by the check or comes after
            // the frame.
            poll_fn(|context| {
                if cancelled.as_mut().poll(context).is_ready() {
                    return Poll::Ready(Err(Error::Cancelled));
                }
                let mut state = self.lock();
                let state = &mut *state;
                if ready!(wait.polled(super::send::poll_writable(state, id, context)))? == 0 {
                    // The declared size is sent, yet data remains.
                    return Poll::Ready(Err(Error::Send(SendError::DeclaredSize)));
                }
                state.connection.send_data_from(id, buffer, ending)?;
                state.wake_writer();
                Poll::Ready(Ok(()))
            })
            .await?;
            if ending && buffer.is_empty() {
                return Ok(());
            }
            super::send::yield_now().await;
        }
        match end {
            Some(end) => self.send_end(id, end),
            None => Ok(()),
        }
    }
}

fn concurrency_limit(state: &State) -> Option<u32> {
    match state.ended {
        Some(_) => None,
        None => state.connection.concurrency_limit(),
    }
}

// The code a stream is reset with when its send fails.
fn reset_code(error: &Error) -> crate::ErrorCode {
    match error {
        Error::Send(SendError::DeclaredSize | SendError::Promise) => {
            crate::ErrorCode::INTERNAL_ERROR
        }
        _ => crate::ErrorCode::CANCEL,
    }
}
