// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Available, BodyError, BodyReader, BodyWriter, BufferList, Read, ReadableBody};
use base_scheduler::Cancellation;
use std::{any::Any, future::Future};

/// A body that any task may read, from [`relay`]: the body itself, when it
/// may move to another task, or the reader its relay writes.
///
/// Its errors are [`BodyError`]s: a moved body's own errors are wrapped as
/// [`BodyError::new`] wraps them, which passes a `BodyError` through as it
/// is. Closing it with an error passes the error on to a moved body whose
/// errors are `BodyError`s, and closes any other without one.
pub struct RemoteBody<M> {
    inner: Inner<M>,
}

enum Inner<M> {
    Moved(M),
    // The reader, and whether the body may have had trailers: a body that
    // promised none keeps its promise through the relay.
    Relayed(BodyReader, bool),
}

/// Make `body` one that any task may read, and the future that relays it,
/// which the task that may read `body` must poll, as it polls its own work,
/// until the other task has read it: joined with its wait for that task, for
/// example.
///
/// A body that may move, as [`ReadableBody::take_remote`] says, such as an
/// HTTP/2 request's, is moved, and the future relays nothing. Any other,
/// such as an HTTP/1 request's, which only the connection's task may read,
/// is read by the future, in reads of at most `size_limit` bytes, into a
/// [`BodyReader`] pair bounded by `size_limit` and `chunk_count_limit`.
///
/// - **Backpressure:** the future waits while the pair is full, holding the
///   read that did not fit, so that at most twice `size_limit` bytes are read
///   from `body` ahead of the remote body's reader.
/// - **Copies:** each piece the future reads moves into the pair as
///   [`BufferList::take_front`] takes it from the future's own buffer: shared
///   without a copy when it is large enough, from 512 bytes, and otherwise
///   copied, so that a small piece kept in the pair does not keep the buffer's
///   storage alive.
/// - **Endings:** a failure to read `body` fails the remote body with it; a
///   cancellation of `cancellation` fails it with [`BodyError::Cancelled`] and
///   closes `body`; a remote body closed or gone closes `body` at the
///   future's next write, once any read it waits in returns, so a task that
///   no longer needs the body before it ends drops the future, and `body`
///   with it, rather than waiting for it. Trailers larger than `size_limit`
///   fail the remote body with [`BodyError::ChunkTooLarge`].
/// - **Lifetime:** a moved body stays readable after the task that gave it
///   up finishes, as its protocol allows, while a relayed body fails with
///   [`BodyError::Abandoned`] once the future is dropped before it ends.
///
/// # Panics
///
/// When `size_limit` or `chunk_count_limit` is 0, or `chunk_count_limit` is
/// above base-scheduler's `QUEUE_LENGTH_LIMIT`, as for
/// [`BodyReader::bounded`], whether `body` moves or not.
pub fn relay<'c, B: ReadableBody>(
    mut body: B,
    size_limit: usize,
    chunk_count_limit: usize,
    cancellation: &'c Cancellation,
) -> (
    RemoteBody<impl ReadableBody + 'static + use<B>>,
    impl Future<Output = ()> + Send + use<'c, B>,
) {
    super::writable::check_limits(size_limit, chunk_count_limit);
    let (remote, relayed) = match body.take_remote() {
        Some(moved) => (Inner::Moved(moved), None),
        None => {
            let (reader, writer) = match body.length() {
                Some(length) => BodyReader::with_length(size_limit, chunk_count_limit, length),
                None => BodyReader::bounded(size_limit, chunk_count_limit),
            };
            let trailers = body.may_have_trailers();
            (Inner::Relayed(reader, trailers), Some((body, writer)))
        }
    };
    let relay = async move {
        if let Some((body, writer)) = relayed {
            run(body, writer, size_limit, cancellation).await;
        }
    };
    (RemoteBody { inner: remote }, relay)
}

// Read `body` into `writer` until it ends, fails or the reader goes.
async fn run<B: ReadableBody>(
    mut body: B,
    mut writer: BodyWriter,
    size_limit: usize,
    cancellation: &Cancellation,
) {
    let mut buffer = BufferList::new();
    loop {
        let read = match body.read(&mut buffer, size_limit, cancellation).await {
            Ok(read) => read,
            Err(error) => {
                // A read the cancellation stopped fails the remote body as a
                // write it stopped does, whatever the body's error type.
                let error = match cancellation.check() {
                    Err(cancelled) => {
                        body.close(None);
                        cancelled.into()
                    }
                    Ok(()) => BodyError::new(error),
                };
                writer.close_write(Some(error));
                return;
            }
        };
        let end = read.end.is_some();
        if let Err(error) = writer.write(&mut buffer, read.end, cancellation).await {
            // The reader went, or the relay was cancelled: what is left of
            // the body is not read.
            body.close(None);
            writer.close_write(Some(error));
            return;
        }
        if end {
            return;
        }
    }
}

// Give `error` back as an `E`, when `E` is `BodyError`, and otherwise give
// `None`.
fn passed_on<E: 'static>(error: Option<BodyError>) -> Option<E> {
    let mut error = error;
    (&mut error as &mut dyn Any)
        .downcast_mut::<Option<E>>()
        .and_then(Option::take)
}

impl<M: ReadableBody> ReadableBody for RemoteBody<M> {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        match &self.inner {
            Inner::Moved(body) => body.is_empty(),
            Inner::Relayed(reader, _) => reader.is_empty(),
        }
    }
    fn length(&self) -> Option<u64> {
        match &self.inner {
            Inner::Moved(body) => body.length(),
            Inner::Relayed(reader, _) => reader.length(),
        }
    }
    fn may_have_trailers(&self) -> bool {
        match &self.inner {
            Inner::Moved(body) => body.may_have_trailers(),
            Inner::Relayed(_, trailers) => *trailers,
        }
    }
    fn is_rewindable(&self) -> bool {
        match &self.inner {
            Inner::Moved(body) => body.is_rewindable(),
            Inner::Relayed(..) => false,
        }
    }
    fn rewind(&mut self) -> bool {
        match &mut self.inner {
            Inner::Moved(body) => body.rewind(),
            Inner::Relayed(..) => false,
        }
    }
    fn close(&mut self, error: Option<BodyError>) {
        match &mut self.inner {
            Inner::Moved(body) => body.close(passed_on(error)),
            Inner::Relayed(reader, _) => reader.close(error),
        }
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        match &mut self.inner {
            Inner::Moved(body) => body
                .read(buffer, limit, cancellation)
                .await
                .map_err(BodyError::new),
            Inner::Relayed(reader, _) => reader.read(buffer, limit, cancellation).await,
        }
    }
    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        match &mut self.inner {
            Inner::Moved(body) => body.try_read(buffer, limit).map_err(BodyError::new),
            Inner::Relayed(reader, _) => reader.try_read(buffer, limit),
        }
    }
    fn available(&self) -> Available {
        match &self.inner {
            Inner::Moved(body) => body.available(),
            Inner::Relayed(reader, _) => reader.available(),
        }
    }
}
