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
    Relayed(BodyReader),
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
/// [`BodyReader`] pair bounded by `size_limit` and `chunk_count_limit`, which
/// moves the data it reads without a copy and waits while the pair is full,
/// so that the body's own backpressure holds. A failure to read `body` fails
/// the remote body with it, a cancellation of `cancellation` fails it with
/// the cancellation, and a remote body closed or gone closes `body`.
///
/// # Panics
///
/// When `size_limit` or `chunk_count_limit` is 0, as [`BodyReader::bounded`]
/// does.
pub fn relay<'c, B: ReadableBody>(
    mut body: B,
    size_limit: usize,
    chunk_count_limit: usize,
    cancellation: &'c Cancellation,
) -> (
    RemoteBody<impl ReadableBody + 'static + use<B>>,
    impl Future<Output = ()> + Send + use<'c, B>,
) {
    let (remote, relayed) = match body.take_remote() {
        Some(moved) => (Inner::Moved(moved), None),
        None => {
            let (reader, writer) = match body.length() {
                Some(length) => BodyReader::with_length(size_limit, chunk_count_limit, length),
                None => BodyReader::bounded(size_limit, chunk_count_limit),
            };
            (Inner::Relayed(reader), Some((body, writer)))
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
                writer.close_write(Some(BodyError::new(error)));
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

// `error` as `E`'s, when `E` is `BodyError`.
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
            Inner::Relayed(reader) => reader.is_empty(),
        }
    }
    fn length(&self) -> Option<u64> {
        match &self.inner {
            Inner::Moved(body) => body.length(),
            Inner::Relayed(reader) => reader.length(),
        }
    }
    fn may_have_trailers(&self) -> bool {
        match &self.inner {
            Inner::Moved(body) => body.may_have_trailers(),
            Inner::Relayed(reader) => reader.may_have_trailers(),
        }
    }
    fn is_rewindable(&self) -> bool {
        match &self.inner {
            Inner::Moved(body) => body.is_rewindable(),
            Inner::Relayed(_) => false,
        }
    }
    fn rewind(&mut self) -> bool {
        match &mut self.inner {
            Inner::Moved(body) => body.rewind(),
            Inner::Relayed(_) => false,
        }
    }
    fn close(&mut self, error: Option<BodyError>) {
        match &mut self.inner {
            Inner::Moved(body) => body.close(passed_on(error)),
            Inner::Relayed(reader) => reader.close(error),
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
            Inner::Relayed(reader) => reader.read(buffer, limit, cancellation).await,
        }
    }
    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        match &mut self.inner {
            Inner::Moved(body) => body.try_read(buffer, limit).map_err(BodyError::new),
            Inner::Relayed(reader) => reader.try_read(buffer, limit),
        }
    }
    fn available(&self) -> Available {
        match &self.inner {
            Inner::Moved(body) => body.available(),
            Inner::Relayed(reader) => reader.available(),
        }
    }
}
