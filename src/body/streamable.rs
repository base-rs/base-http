// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{BodyError, ReadableBody, WritableBody};
use base_scheduler::{Cancellation, Clock, Parent};
use std::future::Future;

/// A switched exchange's body that writes to the connection itself, such as
/// a WebSocket session's frames or a tunnel's bytes, as `protocol-http`'s
/// `Body::Streamable` is called with the stream.
///
/// A handler returns its switching response, a 101 to an accepted upgrade or
/// a 2xx to CONNECT, with a body whose
/// [`take_streamable`](super::ReadableBody::take_streamable) returns one of
/// these. Once the server has written the switching head, it calls
/// [`stream`](Self::stream) with the switched input and the connection's
/// output and polls it in the connection's task until it finishes, then
/// retires the exchange, rather than reading the body. So the body's reads
/// continue while its writes wait, and its writer owns the output with no
/// queue between it and the transport.
///
/// Over HTTP/1, which reads no further request on a switched connection, the
/// input is the connection's own, as hyper's `upgrade::on` hands over the
/// connection with the bytes it read past the head and async-http calls a
/// streaming body with the connection's stream, but lent for the call, so
/// work the body places cannot keep it. The request body's reads, and those
/// of anything wrapping it, then fail, unless it was closed, when they end.
/// Over HTTP/2 no input is given, and the request body is the input: the
/// stream's DATA, as the output is, once a 2xx answers a CONNECT, classic or
/// extended (RFC 8441 §5). HTTP/3's server will do the same.
pub trait Streamable: Send {
    /// Stream the switched exchange from `input` to `output`, both lent for
    /// the call. The body ends `output` with [`WritableBody::close_write`]
    /// when it has finished writing; the server ends it otherwise.
    ///
    /// `input` is the connection's own over HTTP/1, with what it read past
    /// the head; `None` leaves the request body the switched input, as it
    /// does over HTTP/2, and will over HTTP/3, whose streams share their
    /// connection.
    ///
    /// `parent` is the connection's: work the body places runs in its own
    /// future when the server was given the scheduler, and as a task of the
    /// scope when given a scope, which the server's shutdown also covers. Its
    /// scheduler is also the body's clock. `cancellation` is the exchange's
    /// own signal, through which a graceful stop arrives as
    /// [`Cancellation::stop_requested`] and a forced one as cancellation.
    fn stream<'a, 'p, I, O, P>(
        self,
        input: Option<I>,
        output: O,
        parent: P,
        cancellation: &'a Cancellation,
    ) -> impl Future<Output = Result<(), BodyError>> + Send + 'a
    where
        Self: 'a,
        I: ReadableBody + 'a,
        O: WritableBody + 'a,
        P: Parent<'p> + 'p,
        P::Scheduler: Clock + Sync,
        'p: 'a;
}

/// The streamable of a body that does not stream itself, which
/// [`ReadableBody::take_streamable`](super::ReadableBody::take_streamable)
/// returns by default: there is none.
#[derive(Debug)]
pub enum NotStreamable {}

impl Streamable for NotStreamable {
    #[allow(clippy::manual_async_fn)]
    fn stream<'a, 'p, I, O, P>(
        self,
        _: Option<I>,
        _: O,
        _: P,
        _: &'a Cancellation,
    ) -> impl Future<Output = Result<(), BodyError>> + Send + 'a
    where
        Self: 'a,
        I: ReadableBody + 'a,
        O: WritableBody + 'a,
        P: Parent<'p> + 'p,
        P::Scheduler: Clock + Sync,
        'p: 'a,
    {
        async move { match self {} }
    }
}
