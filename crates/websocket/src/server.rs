// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Accepting a WebSocket in a server's handler, and running its session as
//! the switching response's body.

use std::{
    fmt,
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use base_http::{
    Method, Request, Response, Status, Version,
    body::{BodyError, BufferList, EmptyBody, Read, ReadableBody, Streamable, WritableBody},
};
use base_scheduler::{Cancellation, Clock, Parent};

use crate::{
    Error, Options, WebSocket,
    wire::{CloseCode, Key, Role, VERSION, tokens},
};

/// How [`accept`] checks and answers a handshake.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct AcceptOptions {
    /// The subprotocols the server supports, in its order of preference: the
    /// first of them the request offers is selected. None by default.
    pub protocols: Vec<String>,
    /// Which origins may open a WebSocket: the request's own host by default.
    pub origin: OriginPolicy,
    /// The session's options.
    pub session: Options,
}

/// Which origins [`accept`] admits, against cross-site WebSocket hijacking:
/// a page on another site that opens a WebSocket to this server sends the
/// user's cookies with the handshake, as a form would, and could act as the
/// user if the server accepted it. Browsers send the page's origin in
/// `Origin`, which other clients usually omit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum OriginPolicy {
    /// Admit a handshake without `Origin`, or whose origin's host and port
    /// are the request's own, and decline any other with 403. A page served
    /// from another host than its WebSocket server must be listed instead.
    #[default]
    SameHost,
    /// Admit a handshake without `Origin`, or with one of these origins, as
    /// a browser serializes them, such as `https://example.com`, compared
    /// ASCII case-insensitively, and decline any other with 403.
    Allow(Vec<String>),
    /// Admit any origin.
    Any,
}

/// What [`accept`] found in a request.
pub enum Accepted<B> {
    /// A valid WebSocket handshake, to accept or decline.
    Upgrade(Upgrade<B>),
    /// A request for a WebSocket that is invalid, or from an origin not
    /// admitted, with the response to return.
    Declined(Response<EmptyBody>),
    /// A request that did not ask for a WebSocket, returned unchanged.
    Ordinary(Request<B>),
}

impl<B> fmt::Debug for Accepted<B> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Upgrade(upgrade) => formatter.debug_tuple("Upgrade").field(upgrade).finish(),
            Self::Declined(response) => formatter
                .debug_tuple("Declined")
                .field(&response.status)
                .finish(),
            Self::Ordinary(_) => formatter.write_str("Ordinary"),
        }
    }
}

/// A valid WebSocket handshake, from [`accept`]: the handler can inspect its
/// request, then [`respond`](Self::respond) with the session to run, or
/// [`decline`](Self::decline).
pub struct Upgrade<B> {
    request: Request<B>,
    key: Key,
    protocol: Option<String>,
    options: Options,
}

impl<B> fmt::Debug for Upgrade<B> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Upgrade")
            .field("path", &self.request.path)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl<B> Upgrade<B> {
    /// The handshake's request. The session reads the connection's input
    /// rather than its body, as [`respond`](Self::respond) says.
    pub fn request(&self) -> &Request<B> {
        &self.request
    }

    /// The request's `Origin`, if it sent one.
    pub fn origin(&self) -> Option<&[u8]> {
        self.request.fields.values("origin").next()
    }

    /// The subprotocol selected, the first of the server's that the request
    /// offered, which the response names.
    pub fn protocol(&self) -> Option<&str> {
        self.protocol.as_deref()
    }

    /// The subprotocols the request offered, in its order.
    pub fn offered_protocols(&self) -> impl Iterator<Item = &str> {
        tokens(self.request.fields.values("sec-websocket-protocol")).map_while(Result::ok)
    }

    /// Decline the handshake with `status`, a 4xx or 5xx.
    pub fn decline(self, status: Status) -> Response<EmptyBody> {
        Response::new(status, EmptyBody)
    }

    /// The switching response, 101, whose body runs `application` over the
    /// session once the server has sent it: the peer's frames are the
    /// connection's input after the handshake, which the server hands over,
    /// and this side's go to the connection's output. So the session drops
    /// the body given to [`accept`] unread, whether the request's body, one
    /// wrapping it, or any other, and reads past it, as hyper's
    /// `upgrade::on` does. A server that gives the session no input, as
    /// HTTP/2 and HTTP/3 will, has it read that body instead.
    pub fn respond<A: Application>(self, application: A) -> Response<Session<B, A>>
    where
        B: ReadableBody,
    {
        let Upgrade {
            request,
            key,
            protocol,
            options,
        } = self;
        let (metadata, body) = request.into_parts();
        let mut response = Response::new(
            Status::SWITCHING_PROTOCOLS,
            Session {
                running: Some(Running {
                    body,
                    application,
                    options,
                }),
            },
        );
        response.protocol = metadata.protocol;
        response
            .fields
            .add("Sec-WebSocket-Accept", key.accept().as_str())
            .expect("an accept value is a valid field");
        if let Some(protocol) = protocol {
            response
                .fields
                .add("Sec-WebSocket-Protocol", protocol)
                .expect("a selected protocol is a token");
        }
        response
    }
}

/// What a server runs over an accepted WebSocket: implemented by the
/// application, for any input, output and clock, since the session's input
/// and output are the connection's, or its stream's, whose types only the
/// server knows.
///
/// ```rust
/// use base_http::body::{ReadableBody, WritableBody};
/// use base_http_websocket::{Error, WebSocket, server::Application, wire::Message};
/// use base_scheduler::{Cancellation, Clock};
///
/// /// Sends every text and binary message back.
/// struct Echo;
///
/// impl Application for Echo {
///     async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
///         self,
///         websocket: &mut WebSocket<'_, I, O, C>,
///         cancellation: &Cancellation,
///     ) -> Result<(), Error> {
///         loop {
///             match websocket.read(cancellation).await? {
///                 message @ (Message::Text(_) | Message::Binary(_)) => {
///                     let owned = message.into_owned();
///                     websocket.send(&owned, cancellation).await?;
///                 }
///                 Message::Close(_) => return Ok(()),
///                 _ => {}
///             }
///         }
///     }
/// }
/// ```
pub trait Application: Send {
    /// Run the session until it is done. The session closes the
    /// connection, with 1000, if the application returns before the
    /// closing handshake, and fails it with 1011 if it returns an error.
    ///
    /// The session's input is the connection's, handed over, or the
    /// request's body when the server gives it none, as HTTP/2 and HTTP/3
    /// will, so its type is the server's to choose, as its output's is.
    fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}

/// The body of an accepted WebSocket's switching response: the server
/// streams it, running the application over the session, and never reads
/// it.
pub struct Session<B, A> {
    running: Option<Running<B, A>>,
}

impl<B, A> fmt::Debug for Session<B, A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Session").finish_non_exhaustive()
    }
}

impl<B: ReadableBody, A: Application> ReadableBody for Session<B, A> {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {
        self.running = None;
    }

    async fn read(&mut self, _: &mut BufferList, _: usize, _: &Cancellation) -> io::Result<Read> {
        Err(io::Error::other(
            "a WebSocket session's body is streamed by the server, not read",
        ))
    }

    fn take_streamable(&mut self) -> Option<impl Streamable + use<B, A>> {
        self.running.take()
    }
}

struct Running<B, A> {
    body: B,
    application: A,
    options: Options,
}

impl<B: ReadableBody, A: Application> Streamable for Running<B, A> {
    #[allow(clippy::manual_async_fn)]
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
        'p: 'a,
    {
        stream(self, input, output, parent.scheduler(), cancellation)
    }
}

// Run the session over the connection's own input, handed over, or else the
// request body.
async fn stream<'a, B, I, A, O, C>(
    running: Running<B, A>,
    input: Option<I>,
    output: O,
    clock: &'a C,
    cancellation: &'a Cancellation,
) -> Result<(), BodyError>
where
    B: ReadableBody + 'a,
    I: ReadableBody + 'a,
    A: Application + 'a,
    O: WritableBody + 'a,
    C: Clock + ?Sized,
{
    let Running {
        body,
        application,
        options,
    } = running;
    match input {
        // The request body, whose reads the connection no longer serves, is
        // dropped unread.
        Some(input) => {
            drop(body);
            run(input, application, options, output, clock, cancellation).await
        }
        None => run(body, application, options, output, clock, cancellation).await,
    }
}

// The session itself, over a clock named as a type of its own rather than as
// the parent's scheduler, so that its future's `Send` is proved for it.
async fn run<'a, I, A, O, C>(
    input: I,
    application: A,
    options: Options,
    output: O,
    clock: &'a C,
    cancellation: &'a Cancellation,
) -> Result<(), BodyError>
where
    I: ReadableBody + 'a,
    A: Application + 'a,
    O: WritableBody + 'a,
    C: Clock + ?Sized,
{
    let mut websocket = WebSocket::new(Role::Server, input, output, clock, options);
    let ran = {
        let mut running = pin!(application.run(&mut websocket, cancellation));
        let mut stopping = pin!(cancellation.stop_requested());
        // The stop's wait is polled with a waker of the session's own, which
        // records that it woke: polled on every wake of the task, it would
        // register its listener again each time, under the listener's lock,
        // which cost a frame's echo some 200 instructions.
        let stop = Arc::new(Stop {
            woken: AtomicBool::new(false),
            task: Mutex::new(Waker::noop().clone()),
        });
        let waker = Waker::from(Arc::clone(&stop));
        let mut task: Option<Waker> = None;
        poll_fn(|context| {
            if let Poll::Ready(result) = running.as_mut().poll(context) {
                return Poll::Ready(Some(result));
            }
            if !task
                .as_ref()
                .is_some_and(|task| task.will_wake(context.waker()))
            {
                let current = context.waker().clone();
                *stop.task.lock().unwrap_or_else(PoisonError::into_inner) = current.clone();
                task = Some(current);
                // Polled first, and whenever its waker woke.
                stop.woken.store(true, Ordering::Relaxed);
            }
            // A load first: the flag is almost always clear, and a swap is a
            // locked instruction on every poll.
            if stop.woken.load(Ordering::Relaxed)
                && stop.woken.swap(false, Ordering::Acquire)
                && stopping
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
            {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await
    };
    // A graceful stop of the server ends the application, as a cancelled
    // read or write leaves the session, and closes with 1001, going away,
    // within the close timeout: however that ends, the session did what the
    // stop asked, unless the stop was forced first. A session that had
    // already failed lingers for its peer and reports its failure.
    let result = match ran {
        Some(result) => result,
        None => match websocket.failure {
            Some(error) => {
                websocket.linger(cancellation).await;
                Err(Error::Protocol(error))
            }
            None => match websocket
                .close(CloseCode::GOING_AWAY, "", cancellation)
                .await
            {
                Err(Error::Cancelled) => Err(Error::Cancelled),
                _ => Ok(()),
            },
        },
    };
    websocket.finish(&result, cancellation).await;
    result.map_err(BodyError::new)
}

/// Check `request` as a WebSocket handshake ([RFC 6455 §4.2]) with
/// `options`.
///
/// A request whose protocol is not `websocket` is [ordinary](Accepted::Ordinary).
/// Over HTTP/2 and HTTP/3, an extended CONNECT ([RFC 8441 §5], [RFC 9220])
/// is declined with 501 Not Implemented, since base-http-server runs a
/// session over HTTP/1 only, so far. Its HTTP/2 server sends a response
/// body by reading it and never takes a [`Session`]'s streamable, and a
/// session can only be streamed, so its first read fails: answered with
/// 200, the stream would be reset with `INTERNAL_ERROR` after the head.
/// Chromium and Firefox open
/// WebSockets over an HTTP/2 connection whose server advertises
/// `SETTINGS_ENABLE_CONNECT_PROTOCOL`, so a server serving WebSockets should
/// not turn it on, through base-http2's `Options::connect_protocol`, which is
/// off by default, until it streams them.
///
/// Otherwise the request must be a `GET` over HTTP/1.1, with
/// `Sec-WebSocket-Version: 13` and a `Sec-WebSocket-Key` of base64 of 16
/// bytes, or it is declined with 400, naming the version this server speaks
/// when the version was wrong; and its origin must be admitted, or it is
/// declined with 403.
///
/// [RFC 6455 §4.2]: https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2
/// [RFC 8441 §5]: https://www.rfc-editor.org/rfc/rfc8441.html#section-5
/// [RFC 9220]: https://www.rfc-editor.org/rfc/rfc9220.html
pub fn accept<B>(request: Request<B>, options: &AcceptOptions) -> Accepted<B> {
    if !request
        .protocol
        .as_ref()
        .is_some_and(|protocol| protocol.as_str().eq_ignore_ascii_case("websocket"))
    {
        return Accepted::Ordinary(request);
    }
    if !matches!(
        request.version,
        Some(Version::Http10 | Version::Http11) | None
    ) {
        return declined(Status::NOT_IMPLEMENTED);
    }
    if request.method != Method::GET || request.version == Some(Version::Http10) {
        return declined(Status::BAD_REQUEST);
    }
    if !single(&request, "sec-websocket-version")
        .is_some_and(|version| version == VERSION.as_bytes())
    {
        let mut response = Response::new(Status::BAD_REQUEST, EmptyBody);
        response
            .fields
            .add("Sec-WebSocket-Version", VERSION)
            .expect("a version is a valid field");
        return Accepted::Declined(response);
    }
    let Some(key) = single(&request, "sec-websocket-key").and_then(Key::parse) else {
        return declined(Status::BAD_REQUEST);
    };
    if !admits(&request, &options.origin) {
        return declined(Status::FORBIDDEN);
    }
    let mut protocol = None;
    for offered in tokens(request.fields.values("sec-websocket-protocol")) {
        let Ok(offered) = offered else {
            return declined(Status::BAD_REQUEST);
        };
        let rank = options
            .protocols
            .iter()
            .position(|supported| supported == offered);
        if let Some(rank) = rank
            && protocol.is_none_or(|(best, _)| rank < best)
        {
            protocol = Some((rank, offered));
        }
    }
    let protocol = protocol.map(|(_, protocol)| protocol.to_owned());
    Accepted::Upgrade(Upgrade {
        request,
        key,
        protocol,
        options: options.session.clone(),
    })
}

fn declined<B>(status: Status) -> Accepted<B> {
    Accepted::Declined(Response::new(status, EmptyBody))
}

// The value of a field the request sends once, if it sends it once.
fn single<'a, B>(request: &'a Request<B>, name: &'a str) -> Option<&'a [u8]> {
    let mut values = request.fields.values(name);
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

// Whether the request's origin is admitted by `policy`.
fn admits<B>(request: &Request<B>, policy: &OriginPolicy) -> bool {
    let mut origins = request.fields.values("origin");
    let Some(origin) = origins.next() else {
        return true;
    };
    if origins.next().is_some() {
        return matches!(policy, OriginPolicy::Any);
    }
    match policy {
        OriginPolicy::Any => true,
        OriginPolicy::Allow(allowed) => allowed
            .iter()
            .any(|allowed| allowed.as_bytes().eq_ignore_ascii_case(origin)),
        OriginPolicy::SameHost => {
            let host = request
                .authority
                .as_ref()
                .map(|authority| authority.as_str().as_bytes())
                .or_else(|| single(request, "host"));
            let scheme = request.scheme.as_ref().map(|scheme| scheme.as_str());
            let (Some((origin_scheme, origin_host, origin_port)), Some(host)) =
                (origin_host(origin), host)
            else {
                return false;
            };
            let (host, port) = split_port(host);
            let origin_port = origin_port.or_else(|| default_port(origin_scheme));
            let port = port.or_else(|| default_port(scheme.unwrap_or(origin_scheme)));
            origin_host.eq_ignore_ascii_case(host) && origin_port.is_some() && origin_port == port
        }
    }
}

// An origin's scheme, host and explicit port, as RFC 6454 serializes it:
// `scheme://host[:port]`; `None` for `null` and anything else.
fn origin_host(origin: &[u8]) -> Option<(&str, &[u8], Option<u16>)> {
    let origin = std::str::from_utf8(origin).ok()?;
    let (scheme, rest) = origin.split_once("://")?;
    let (host, port) = split_port(rest.as_bytes());
    if host.is_empty() || host.contains(&b'/') {
        return None;
    }
    Some((scheme, host, port))
}

// A host and its port, if it names one, from `host[:port]`, where an IPv6
// host is bracketed.
fn split_port(authority: &[u8]) -> (&[u8], Option<u16>) {
    let colon = authority.iter().rposition(|&byte| byte == b':');
    let bracket = authority.iter().rposition(|&byte| byte == b']');
    match colon {
        Some(colon) if bracket.is_none_or(|bracket| bracket < colon) => {
            let port = std::str::from_utf8(&authority[colon + 1..])
                .ok()
                .and_then(|port| port.parse().ok());
            (&authority[..colon], port)
        }
        _ => (authority, None),
    }
}

fn default_port(scheme: &str) -> Option<u16> {
    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("ws") {
        Some(80)
    } else if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("wss") {
        Some(443)
    } else {
        None
    }
}

// The waker a session's wait for a graceful stop is polled with: it records
// that the wait woke, and wakes the session's task.
struct Stop {
    woken: AtomicBool,
    task: Mutex<Waker>,
}

impl Wake for Stop {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wake_by_ref();
    }
}
