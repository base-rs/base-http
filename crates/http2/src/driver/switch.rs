// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server's switched streams: a 2xx to a CONNECT, classic or extended,
//! after which the stream's DATA carries the switched exchange's bytes both
//! ways (RFC 9113 §8.5, RFC 8441 §5), the request body its input and a
//! [`StreamOutput`] its output.

use super::{
    Driver, Error, register,
    room::{RoomWait, Wait},
};
use crate::{ErrorCode, SendError, frame::StreamId};
use base_http::{
    ResponseMetadata,
    body::{BufferList, End, WritableBody},
};
use base_scheduler::Cancellation;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll},
};

impl Driver {
    /// Switch a server's stream with its final response, a 2xx to a
    /// CONNECT, whose head does not end the stream and declares no content,
    /// as [`Connection::switch`](crate::Connection::switch) says. A head
    /// that does not switch is refused before any of it is sent, leaving
    /// the stream to answer otherwise. The stream's output is then a
    /// [`StreamOutput`], and its input the request body.
    pub fn send_head(&self, id: StreamId, head: &ResponseMetadata) -> Result<(), Error> {
        let mut state = self.lock();
        state.check(id)?;
        state.connection.switch(id, head)?;
        state.wake_writer();
        Ok(())
    }

    /// Whether a switched stream's peer has ended it: ready once its
    /// END_STREAM or a reset has arrived, or the stream or the connection
    /// ended otherwise, so that a server that ended its output can wait for
    /// the orderly close RFC 8441 §5 maps END_STREAM to before it finishes
    /// the stream.
    pub fn poll_remote_end(&self, id: StreamId, context: &mut Context<'_>) -> Poll<()> {
        let mut state = self.lock();
        if state.ended.is_some() || !state.connection.is_switched_open(id) {
            return Poll::Ready(());
        }
        register(&mut state.ends, context);
        Poll::Pending
    }

    /// Reset a stream with `code`, for this endpoint's reasons, as a
    /// switched exchange that failed (`INTERNAL_ERROR`) or was abandoned
    /// (`CANCEL`) is. Its input fails, and its exchange's cancellation is
    /// cancelled. Nothing is sent for a stream already closed.
    pub fn reset_stream(&self, id: StreamId, code: ErrorCode) {
        let mut state = self.lock();
        self.reset(&mut state, id, code);
        state.wake_writer();
    }

    // Wait until the connection's output is below its size limit, as a
    // write's next frame does. What `id` wrote was queued for the
    // connection's writer when its write returned: this waits for room, not
    // for the writer to write it.
    async fn output_room(&self, id: StreamId, cancellation: &Cancellation) -> Result<(), Error> {
        let mut cancelled = pin!(cancellation.cancelled());
        let mut wait = RoomWait::new(self, id);
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(Error::Cancelled));
            }
            let mut state = self.lock();
            if let Err(error) = state.check(id) {
                state.leave_room(id);
                return wait.polled(Poll::Ready(Err(error)));
            }
            wait.polled(state.poll_room(id, Wait::Flush, context).map(Ok))
        })
        .await
    }
}

/// A switched stream's output: each write sends its data as DATA frames as
/// credit and the connection's output allow, through
/// [`Driver::send`], which is the client's send path, and the end of the
/// output is END_STREAM, the orderly close RFC 8441 §5 maps it to. A
/// connected stream carries no trailers (RFC 9113 §8.5), so an end with
/// trailers is refused and resets the stream, as closing with an error or
/// aborting an output that has not ended does, with `CANCEL`. A write's
/// frames are in the connection's output when it returns, and the
/// connection's writer is woken to write them. `flush` waits until that
/// output has room; once the output has ended in order it returns at once,
/// as HTTP/1's switched output does once a write has ended it. A write or
/// flush woken for its turn at the output's room is to be polled, or
/// dropped: until it is, the connection's other senders waiting for room
/// may wait for it, until the writer next takes the output.
#[derive(Debug)]
pub struct StreamOutput<'d> {
    driver: &'d Driver,
    id: StreamId,
    // Whether the output ended, in order or by a reset.
    closed: bool,
    // Whether it ended in order, its END_STREAM queued.
    ended: bool,
}

impl<'d> StreamOutput<'d> {
    /// The output of `id`, a stream switched with
    /// [`send_head`](Driver::send_head).
    pub fn new(driver: &'d Driver, id: StreamId) -> Self {
        Self {
            driver,
            id,
            closed: false,
            ended: false,
        }
    }

    /// Whether the output ended, through its end, `close_write` or `abort`,
    /// or a write that failed.
    pub fn is_closed(&self) -> bool {
        self.closed
    }
}

impl WritableBody for StreamOutput<'_> {
    type Error = Error;

    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.closed {
            return Err(Error::Send(SendError::Closed));
        }
        if end.as_ref().is_some_and(|end| end.trailers().is_some()) {
            self.abort();
            return Err(Error::Send(SendError::Invalid(
                "trailers on a connected stream",
            )));
        }
        let ends = end.is_some();
        let result = self.driver.send(self.id, buffer, end, cancellation).await;
        // A failed send reset the stream, or found it closed.
        self.closed = ends || result.is_err();
        self.ended = ends && result.is_ok();
        result
    }

    async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        // An output that ended in order has nothing left to flush: its
        // END_STREAM is queued, and the peer's end may close the stream
        // before the flush.
        if self.ended {
            return Ok(());
        }
        self.driver.output_room(self.id, cancellation).await
    }

    fn close_write(&mut self, error: Option<Error>) {
        if std::mem::replace(&mut self.closed, true) {
            return;
        }
        match error {
            // Ending the stream needs no credit, so it is queued at once; a
            // stream already reset or closed has nothing to end.
            None => self.ended = self.driver.send_end(self.id, End::default()).is_ok(),
            Some(_) => self.driver.reset_stream(self.id, ErrorCode::CANCEL),
        }
    }

    // An output already ended has nothing unfinished to abandon, and a
    // reset would end the input too.
    fn abort(&mut self) {
        if !std::mem::replace(&mut self.closed, true) {
            self.driver.reset_stream(self.id, ErrorCode::CANCEL);
        }
    }
}
