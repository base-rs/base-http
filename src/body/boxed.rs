// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Available, BufferList, Read, ReadableBody};
use base_scheduler::Cancellation;
use std::{future::Future, pin::Pin};

/// A read a [`DynReadableBody`] returns, boxed so that its type, which is the
/// hidden body's, need not be named.
pub type BoxedRead<'a, E> = Pin<Box<dyn Future<Output = Result<Read, E>> + Send + 'a>>;

/// A body whose type is hidden, such as a middleware's body of a type chosen
/// at run time, boxed as a [`DynReadableBody`]. A `BoxedBody` is already
/// erased: hand it on as it is, since boxing it again would box each read
/// twice.
///
/// Boxing hides whether the body streams itself: a `BoxedBody` never offers
/// a [`Streamable`](super::Streamable) through
/// [`take_streamable`](ReadableBody::take_streamable), whose return type is
/// the hidden body's, so a switching response with a boxed body is read
/// rather than streamed. Give a switching response a body that streams
/// itself unboxed.
pub struct BoxedBody<'a, E>(Box<dyn DynReadableBody<Error = E> + 'a>);

impl<'a, E> BoxedBody<'a, E> {
    /// Hide `body`'s type.
    pub fn new<B: ReadableBody<Error = E> + 'a>(body: B) -> Self {
        Self(Box::new(body))
    }
}

impl<'a, E> From<Box<dyn DynReadableBody<Error = E> + 'a>> for BoxedBody<'a, E> {
    /// Wrap a body already boxed, without boxing it again.
    fn from(body: Box<dyn DynReadableBody<Error = E> + 'a>) -> Self {
        Self(body)
    }
}

/// The object-safe form of [`ReadableBody`], which every readable body
/// implements, so that a body's type can be hidden behind `dyn`.
///
/// A read's future has the hidden body's type, and borrows the caller's buffer
/// for that one read, so it is boxed: a read cannot be made afresh at each
/// poll and dropped when pending, since the readiness wait it registered, and
/// with it the task's wakeup, is dropped too. Each read is therefore one small
/// allocation, beside the system call and wakeup of a read that waits. The
/// erased body's [`ReadableBody::read`] first takes what is already in
/// memory with [`ReadableBody::try_read`], which needs no future and
/// performs no I/O, so only a read that may wait is boxed.
///
/// `dyn DynReadableBody` is itself a [`ReadableBody`], as is a [`BoxedBody`],
/// so callers use [`ReadableBody`]'s methods; this trait's are named apart
/// from them, so that both traits can be in scope.
pub trait DynReadableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// As [`ReadableBody::is_empty`].
    fn dyn_is_empty(&self) -> bool;
    /// As [`ReadableBody::length`].
    fn dyn_length(&self) -> Option<u64>;
    /// As [`ReadableBody::may_have_trailers`].
    fn dyn_may_have_trailers(&self) -> bool;
    /// As [`ReadableBody::is_rewindable`].
    fn dyn_is_rewindable(&self) -> bool;
    /// As [`ReadableBody::rewind`].
    fn dyn_rewind(&mut self) -> bool;
    /// As [`ReadableBody::close`].
    fn dyn_close(&mut self, error: Option<Self::Error>);
    /// [`ReadableBody::read`], boxed.
    fn dyn_read<'a>(
        &'a mut self,
        buffer: &'a mut BufferList,
        limit: usize,
        cancellation: &'a Cancellation,
    ) -> BoxedRead<'a, Self::Error>;
    /// As [`ReadableBody::try_read`].
    fn dyn_try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error>;
    /// As [`ReadableBody::available`]: nothing is promised by default.
    fn dyn_available(&self) -> Available {
        Available::UNKNOWN
    }
}

impl<B: ReadableBody> DynReadableBody for B {
    type Error = B::Error;

    fn dyn_is_empty(&self) -> bool {
        ReadableBody::is_empty(self)
    }
    fn dyn_length(&self) -> Option<u64> {
        ReadableBody::length(self)
    }
    fn dyn_may_have_trailers(&self) -> bool {
        ReadableBody::may_have_trailers(self)
    }
    fn dyn_is_rewindable(&self) -> bool {
        ReadableBody::is_rewindable(self)
    }
    fn dyn_rewind(&mut self) -> bool {
        ReadableBody::rewind(self)
    }
    fn dyn_close(&mut self, error: Option<Self::Error>) {
        ReadableBody::close(self, error)
    }
    fn dyn_read<'a>(
        &'a mut self,
        buffer: &'a mut BufferList,
        limit: usize,
        cancellation: &'a Cancellation,
    ) -> BoxedRead<'a, Self::Error> {
        Box::pin(ReadableBody::read(self, buffer, limit, cancellation))
    }
    fn dyn_try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        ReadableBody::try_read(self, buffer, limit)
    }
    fn dyn_available(&self) -> Available {
        ReadableBody::available(self)
    }
}

impl<'b, E: std::error::Error + Send + Sync + 'static> ReadableBody
    for dyn DynReadableBody<Error = E> + 'b
{
    type Error = E;

    fn is_empty(&self) -> bool {
        self.dyn_is_empty()
    }
    fn length(&self) -> Option<u64> {
        self.dyn_length()
    }
    fn may_have_trailers(&self) -> bool {
        self.dyn_may_have_trailers()
    }
    fn is_rewindable(&self) -> bool {
        self.dyn_is_rewindable()
    }
    fn rewind(&mut self) -> bool {
        self.dyn_rewind()
    }
    fn close(&mut self, error: Option<E>) {
        self.dyn_close(error)
    }
    /// What is ready without a box, and otherwise one boxed read, so that
    /// erasing a body never changes its answer, at any limit.
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, E> {
        // A read already cancelled consumes nothing, and reports the body's
        // own error.
        if !cancellation.is_cancelled()
            && let Some(read) = self.dyn_try_read(buffer, limit)?
        {
            return Ok(read);
        }
        self.dyn_read(buffer, limit, cancellation).await
    }
    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, E> {
        self.dyn_try_read(buffer, limit)
    }
    fn available(&self) -> Available {
        self.dyn_available()
    }
}

impl<E: std::error::Error + Send + Sync + 'static> ReadableBody for BoxedBody<'_, E> {
    type Error = E;

    fn is_empty(&self) -> bool {
        self.0.dyn_is_empty()
    }
    fn length(&self) -> Option<u64> {
        self.0.dyn_length()
    }
    fn may_have_trailers(&self) -> bool {
        self.0.dyn_may_have_trailers()
    }
    fn is_rewindable(&self) -> bool {
        self.0.dyn_is_rewindable()
    }
    fn rewind(&mut self) -> bool {
        self.0.dyn_rewind()
    }
    fn close(&mut self, error: Option<E>) {
        self.0.dyn_close(error)
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, E> {
        ReadableBody::read(&mut *self.0, buffer, limit, cancellation).await
    }
    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, E> {
        self.0.dyn_try_read(buffer, limit)
    }
    fn available(&self) -> Available {
        self.0.dyn_available()
    }
}
