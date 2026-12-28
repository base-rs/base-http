// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Endpoint, Handler, Server, ServerContext};
use base_scheduler::{
    Cancellation, Clock, Parent, SocketAccept, SocketClose, SocketLocalAddress, SocketPeerAddress,
    SocketRegistration, SocketSetOption, SocketStreamReading, SocketStreamWriting, Spawn,
    SpawnScoped, TcpNoDelay,
};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use base_scheduler_tokio::TokioScheduler;
use futures_util::{
    future::{Either, select},
    stream::{FuturesUnordered, StreamExt},
};
use http_body_util::Full;
use hyper::{body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, io::Write, net::TcpListener, pin::pin, sync::Arc};

mod raw;
mod tls;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const BODY: &[u8] = b"Hello, world!";
const CONNECTION_COUNT_LIMIT: usize = 1024;
// Keep Native's stall rescue on, the default, so the benchmark measures what users get. base-scheduler suggests turning it off for benchmarks, but on this benchmark its monitor thread used no CPU ticks over about 1.1 million requests.
const STALL_RESCUE: bool = true;

struct Hello;
impl<'h> Handler<'h, ServerContext> for Hello {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    #[allow(clippy::manual_async_fn)] // Drop the unused request at the service-call boundary.
    fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> impl std::future::Future<Output = std::result::Result<Response<Self::Body<B>>, Infallible>> + Send
    {
        // Match Hyper's service closure: the unused request is dropped before
        // returning a future, which constructs a fresh response when polled.
        async {
            let mut response = Response::new(Status::OK, BufferedBody::from(BODY));
            response.fields.add("Content-Type", "text/plain").unwrap();
            Ok(response)
        }
    }
}

fn ready(listener: &TcpListener) -> Result<()> {
    println!("{}", listener.local_addr()?);
    std::io::stdout().flush()?;
    Ok(())
}

fn connection_finished<T, E: std::fmt::Display>(result: std::result::Result<T, E>) {
    if let Err(error) = result {
        // Load generators may close a socket with an in-flight final request.
        // Peer failures do not stop admission, as in base_http_server::Server::run.
        eprintln!("connection: {error}");
    }
}

// HTTP variants serve through base_http_server::Server::run, which sets TCP_NODELAY on
// every accepted socket. Given the scheduler, it polls every connection within its own
// future, on one application worker; given a scope, it runs each connection as a task.
async fn base_server<'p, P, S>(parent: P, options: &'p base_http_server::Options) -> Result<()>
where
    P: Parent<'p, Scheduler = S> + 'p,
    S: SocketRegistration
        + SocketAccept
        + Clock
        + SocketSetOption<TcpNoDelay>
        + SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Sync
        + 'p,
    S::Socket: Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    ready(&listener)?;
    let listener = parent.scheduler().register_listener(listener)?;
    let server = Server::new(&Hello, Endpoint::new(listener), options);
    // Peer failures are counted without stopping admission, so only a listener failure returns.
    server.run(parent, &Cancellation::never()).await?;
    Ok(())
}

fn server_options() -> base_http_server::Options {
    base_http_server::Options {
        connection_count_limit: CONNECTION_COUNT_LIMIT,
        ..Default::default()
    }
}

// Hyper's response, built as Base's handler builds its own.
async fn hello(
    _: hyper::Request<hyper::body::Incoming>,
) -> std::result::Result<hyper::Response<Full<Bytes>>, Infallible> {
    let mut response = hyper::Response::new(Full::new(Bytes::from_static(BODY)));
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("text/plain"),
    );
    Ok(response)
}

async fn hyper_server() -> Result<()> {
    let builder = hyper_builder();
    hyper_connections(|socket| builder.serve_connection(TokioIo::new(socket), service_fn(hello)))
        .await
}

// As `hyper_server`, encrypting every connection with tokio-rustls before serving it.
async fn hyper_tls_server() -> Result<()> {
    let builder = hyper_builder();
    let acceptor = tokio_rustls::TlsAcceptor::from(tls::server_config());
    hyper_connections(|socket| {
        let (builder, accept) = (&builder, acceptor.accept(socket));
        async move {
            let stream = accept.await?;
            builder
                .serve_connection(TokioIo::new(stream), service_fn(hello))
                .await
                .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
        }
    })
    .await
}

fn hyper_builder() -> http1::Builder {
    let mut builder = http1::Builder::new();
    // Base currently emits no automatic Date field. Match the response work.
    builder.auto_date_header(false);
    builder
}

// Accept connections and poll each one served by `serve` within this future, at most CONNECTION_COUNT_LIMIT at once.
async fn hyper_connections<F, E>(mut serve: impl FnMut(tokio::net::TcpStream) -> F) -> Result<()>
where
    F: std::future::Future<Output = std::result::Result<(), E>>,
    E: std::fmt::Display,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    ready(&listener)?;
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let mut connections = FuturesUnordered::new();
    loop {
        if connections.len() == CONNECTION_COUNT_LIMIT {
            connection_finished(connections.next().await.unwrap());
            continue;
        }
        let accepted = {
            let mut accept = pin!(listener.accept());
            loop {
                let completed = pin!(async {
                    if connections.is_empty() {
                        std::future::pending().await
                    } else {
                        connections.next().await.unwrap()
                    }
                });
                match select(accept.as_mut(), completed).await {
                    Either::Left((accepted, _)) => break accepted,
                    Either::Right((completed, _)) => {
                        connection_finished(completed);
                    }
                }
            }
        };
        let (socket, _) = accepted?;
        socket.set_nodelay(true)?;
        connections.push(serve(socket));
    }
}

fn main() -> Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some(backend @ ("base-native" | "base-native-background" | "base-native-raw" | "base-native-tls")) => {
            let scheduler = Arc::new(if backend == "base-native-background" {
                NativeScheduler::with_selector(
                    base_scheduler_native::ReadinessSelector::with_options(
                        base_scheduler_selector::SelectorOptions {
                            blocking_operation_thread_count: 1,
                            blocking_operation_queue_length_limit: CONNECTION_COUNT_LIMIT - 1,
                        },
                    )?,
                    base_scheduler_native::NativeExecutorOptions { worker_count: 1, stall_rescue: STALL_RESCUE, ..Default::default() },
                )?
            } else {
                NativeScheduler::with_options(NativeOptions {
                    worker_count: 1, blocking_operation_thread_count: 1,
                    blocking_operation_queue_length_limit: CONNECTION_COUNT_LIMIT - 1, stall_rescue: STALL_RESCUE,
                    ..Default::default()
                })?
            });
            let shared = scheduler.clone();
            let raw = backend == "base-native-raw";
            let encrypted = backend == "base-native-tls";
            let server = scheduler.spawn(async move {
                if raw {
                    raw::base_server::<_, false>(shared.as_ref()).await
                } else if encrypted {
                    tls::base_server(shared.as_ref(), &server_options()).await
                } else {
                    base_server(shared.as_ref(), &server_options()).await
                }
            })?;
            let result = scheduler
                .block_on(server)
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            scheduler.block_on(scheduler.shutdown());
            result
        }
        Some(backend @ ("base-native-spawned" | "base-native-spawned-2")) => {
            let scheduler = NativeScheduler::with_options(NativeOptions {
                worker_count: if backend == "base-native-spawned-2" { 2 } else { 1 },
                blocking_operation_thread_count: 1,
                blocking_operation_queue_length_limit: CONNECTION_COUNT_LIMIT - 1, stall_rescue: STALL_RESCUE,
                ..Default::default()
            })?;
            // Spawned connections borrow the options, so they outlive the scope.
            let options = server_options();
            // The scope's root runs on this thread, so the accept loop runs as a task of
            // the scope, on a worker, as base-native's does; this thread only waits.
            let result = scheduler.scope(async |scope| {
                scope
                    .spawn(base_server(scope, &options))
                    .map_err(|error| std::io::Error::other(error.to_string()))?
                    .await
                    .map_err(|error| std::io::Error::other(error.to_string()))?
            });
            scheduler.block_on(scheduler.shutdown());
            result
        }
        #[cfg(target_os = "linux")]
        Some(backend @ ("base-iouring" | "base-iouring-raw" | "base-iouring-owned-raw" | "base-iouring-owned-connections-raw" | "base-iouring-connections-raw")) => {
            use base_scheduler_iouring::{IoUringOptions, IoUringSelector};
            let (selector, drivers) = IoUringSelector::with_workers(IoUringOptions {
                request_count_limit: CONNECTION_COUNT_LIMIT,
                fallback: base_scheduler_selector::SelectorOptions {
                    blocking_operation_thread_count: 1,
                    blocking_operation_queue_length_limit: CONNECTION_COUNT_LIMIT - 1,
                },
                ..Default::default()
            }, 1)?;
            let scheduler = Arc::new(NativeScheduler::with_drivers(selector, drivers,
                base_scheduler_native::NativeExecutorOptions { worker_count: 1, stall_rescue: STALL_RESCUE, ..Default::default() })?);
            let shared = scheduler.clone();
            let raw = backend.ends_with("-raw");
            let owned_receive = backend.starts_with("base-iouring-owned-");
            let connection_tasks = backend.ends_with("-connections-raw");
            let server = if connection_tasks {
                scheduler.spawn(async move {
                    if owned_receive { raw::base_task_server::<_, true>(shared).await }
                    else { raw::base_task_server::<_, false>(shared).await }
                })?
            } else {
                scheduler.spawn(async move {
                    if owned_receive { raw::base_server::<_, true>(shared.as_ref()).await }
                    else if raw { raw::base_server::<_, false>(shared.as_ref()).await }
                    else { base_server(shared.as_ref(), &server_options()).await }
                })?
            };
            let result = scheduler.block_on(server)
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            scheduler.block_on(scheduler.shutdown());
            result
        }
        Some(backend @ ("base-tokio" | "hyper-tokio" | "hyper-tokio-tls" | "hyper-task-tokio" | "base-tokio-raw" | "tokio-raw" | "tokio-task-raw" | "tokio-connections-raw")) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async {
                if backend == "tokio-connections-raw" {
                    tokio::spawn(raw::tokio_server::<true>()).await?
                } else if backend == "tokio-task-raw" {
                    tokio::spawn(raw::tokio_server::<false>()).await?
                } else if backend == "tokio-raw" {
                    raw::tokio_server::<false>().await
                } else if backend == "hyper-task-tokio" {
                    tokio::spawn(hyper_server()).await?
                } else if backend == "hyper-tokio" {
                    hyper_server().await
                } else if backend == "hyper-tokio-tls" {
                    hyper_tls_server().await
                } else {
                    let scheduler = TokioScheduler::new(tokio::runtime::Handle::current());
                    let result = if backend == "base-tokio-raw" {
                        raw::base_server::<_, false>(&scheduler).await
                    } else {
                        base_server(&scheduler, &server_options()).await
                    };
                    scheduler.shutdown().await;
                    result
                }
            })
        }
        _ => Err(
            "usage: base-http-hello-benchmark base-native|base-native-spawned|base-native-spawned-2|base-native-background|base-iouring|base-iouring-raw|base-iouring-owned-raw|base-iouring-owned-connections-raw|base-iouring-connections-raw|base-tokio|hyper-tokio|hyper-task-tokio|base-native-tls|hyper-tokio-tls|base-native-raw|base-tokio-raw|tokio-raw|tokio-task-raw|tokio-connections-raw"
                .into(),
        ),
    }
}
