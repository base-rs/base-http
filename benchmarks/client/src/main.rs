// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_endpoint::tls::Connector;
use base_http::{
    Method, Request, RequestMetadata,
    body::{BufferList, BufferedBody, EmptyBody, End, ReadableBody, SharedBuffer, StreamBuffer},
};
use base_http_client::{Client as BaseClient, Endpoint, Options, SecurityFor, Tls};
use base_scheduler::{Cancellation, Clock, Parent, Spawn, SpawnScoped};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_util::{StreamExt, future::join, stream::FuturesUnordered};
use hdrhistogram::Histogram;
use http_body_util::{BodyExt, Empty, Full};
use hyper::{body::Bytes, service::service_fn};
use hyper_util::{
    client::legacy::{Client as HyperClient, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer},
};
use serde_json::json;
use std::{
    convert::Infallible,
    future::Future,
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

mod allocation;
mod established;
mod pool;
mod proxy;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
/// The response body: `Hello World` by default, or `--payload` bytes of a
/// repeating pattern.
static PAYLOAD: OnceLock<Bytes> = OnceLock::new();
fn payload() -> &'static Bytes {
    PAYLOAD
        .get()
        .expect("the payload is set before serving or requesting")
}
/// The request body: none by default, or `--upload` bytes of the same
/// pattern, written or given, shared, in pieces of `UPLOAD_PIECE` bytes.
static UPLOAD: OnceLock<&'static [u8]> = OnceLock::new();
const UPLOAD_PIECE: usize = 16 * 1024;
/// The alignment of the upload's first byte, and so of every piece's, a
/// cache line.
const UPLOAD_ALIGNMENT: usize = 64;
fn upload() -> &'static [u8] {
    UPLOAD.get().copied().unwrap_or(&[])
}
/// `size` bytes of the payload's pattern, kept for the program's life and
/// starting on a cache line. An upload's cycles depend on where in a cache
/// line its data starts, which wherever the allocator placed it would
/// otherwise decide, differently from one build to another; aligned, every
/// run and every build sends its data from the same offset.
fn make_upload(size: usize) -> &'static [u8] {
    let storage = vec![0; size + UPLOAD_ALIGNMENT - 1].leak();
    let offset = storage.as_ptr().align_offset(UPLOAD_ALIGNMENT);
    assert!(offset < UPLOAD_ALIGNMENT, "the upload can be aligned");
    let upload = &mut storage[offset..offset + size];
    for (index, byte) in upload.iter_mut().enumerate() {
        *byte = (index % 251) as u8;
    }
    upload
}
fn make_payload(size: Option<usize>) -> Bytes {
    match size {
        None => Bytes::from_static(b"Hello World"),
        Some(size) => (0..size).map(|index| (index % 251) as u8).collect(),
    }
}

#[derive(Clone)]
struct Args {
    role: String,
    implementation: String,
    address: SocketAddr,
    identity: PathBuf,
    tls: bool,
    /// Choose TLS at runtime through `with_optional_tls`, from `--optional-tls`, rather than in the endpoint's type.
    optional_tls: bool,
    fresh: bool,
    /// Run the client's connections as tasks of a scope, from an implementation's `-spawned` suffix.
    spawned: bool,
    concurrency: usize,
    seconds: f64,
    warmup: f64,
    /// The response body's size, from `--payload`.
    payload: Option<usize>,
    /// The request body's size, from `--upload`.
    upload: Option<usize>,
    /// Upload without a declared length, from `--chunked`; `base-call`'s
    /// buffered body declares its length regardless.
    chunked: bool,
    /// The origin a proxy forwards to, from `--origin`.
    origin: Option<SocketAddr>,
}
impl Args {
    fn parse() -> Result<Self> {
        let mut args = std::env::args().skip(1);
        let mut config = Self {
            role: args.next().ok_or("missing role")?,
            implementation: "base-open".into(),
            address: "127.0.0.1:0".parse()?,
            identity: PathBuf::from("/tmp/base-http-benchmark-identity"),
            tls: false,
            optional_tls: false,
            fresh: false,
            spawned: false,
            concurrency: 1,
            seconds: 5.0,
            warmup: 1.0,
            payload: None,
            upload: None,
            chunked: false,
            origin: None,
        };
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "--tls" => config.tls = true,
                "--optional-tls" => config.optional_tls = true,
                "--fresh" => config.fresh = true,
                "--implementation" => {
                    config.implementation = args.next().ok_or("missing implementation")?
                }
                "--address" => config.address = args.next().ok_or("missing address")?.parse()?,
                "--identity" => config.identity = args.next().ok_or("missing identity")?.into(),
                "--concurrency" => {
                    config.concurrency = args.next().ok_or("missing concurrency")?.parse()?
                }
                "--seconds" => config.seconds = args.next().ok_or("missing seconds")?.parse()?,
                "--warmup" => config.warmup = args.next().ok_or("missing warmup")?.parse()?,
                "--upload" => config.upload = Some(args.next().ok_or("missing upload")?.parse()?),
                "--chunked" => config.chunked = true,
                "--origin" => config.origin = Some(args.next().ok_or("missing origin")?.parse()?),
                "--payload" => {
                    config.payload = Some(args.next().ok_or("missing payload")?.parse()?)
                }
                _ => return Err(format!("unknown flag {flag}").into()),
            }
        }
        if let Some(implementation) = config.implementation.strip_suffix("-spawned") {
            config.implementation = implementation.into();
            config.spawned = true;
        }
        if config.optional_tls && !config.tls {
            return Err("--optional-tls needs --tls".into());
        }
        if config.optional_tls
            && !matches!(config.implementation.as_str(), "base-open" | "base-call")
        {
            return Err("--optional-tls applies to base-open and base-call only".into());
        }
        if config.concurrency == 0 || config.seconds <= 0.0 || config.warmup <= 0.0 {
            return Err("invalid measurement limits".into());
        }
        Ok(config)
    }
}
fn certificate(args: &Args) -> Result<CertificateDer<'static>> {
    Ok(std::fs::read(args.identity.join("certificate.der"))?.into())
}
// Named for every TLS peer, rather than taken from the process default, so that every peer measured uses the same provider.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}
fn client_config(args: &Args) -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(certificate(args)?)?;
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.resumption = rustls::client::Resumption::disabled();
    Ok(config)
}
fn server_config(args: &Args) -> Result<ServerConfig> {
    let key = PrivateKeyDer::try_from(std::fs::read(args.identity.join("private-key.der"))?)?;
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![certificate(args)?], key)?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.send_tls13_tickets = 0;
    Ok(config)
}
/// The process's resource use so far: user and system CPU seconds, and voluntary and involuntary context switches.
#[derive(Clone, Copy)]
struct Usage {
    user: f64,
    system: f64,
    voluntary: libc::c_long,
    involuntary: libc::c_long,
}
impl Usage {
    fn now() -> Self {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // Process accounting only; no pointers escape the synchronous syscall.
        assert_eq!(
            unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) },
            0
        );
        let usage = unsafe { usage.assume_init() };
        let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1_000_000.0;
        Self {
            user: seconds(usage.ru_utime),
            system: seconds(usage.ru_stime),
            voluntary: usage.ru_nvcsw,
            involuntary: usage.ru_nivcsw,
        }
    }
    fn since(self, start: Self) -> Self {
        Self {
            user: self.user - start.user,
            system: self.system - start.system,
            voluntary: self.voluntary - start.voluntary,
            involuntary: self.involuntary - start.involuntary,
        }
    }
}
fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap()
}
fn check_data(offset: &mut usize, bytes: &[u8]) -> Result<()> {
    if payload().get(*offset..*offset + bytes.len()) != Some(bytes) {
        return Err("incorrect response data".into());
    }
    *offset += bytes.len();
    Ok(())
}
trait BenchClient: Sync + Sized {
    fn request(&self) -> impl Future<Output = Result<()>> + Send;
    fn settle(&self) -> impl Future<Output = Result<()>> + Send;
    fn phase(
        &self,
        concurrency: usize,
        seconds: f64,
    ) -> impl Future<Output = Result<Histogram<u64>>> + Send {
        phase(self, concurrency, seconds)
    }
}
struct Base<'a> {
    scheduler: &'a NativeScheduler,
    client: BaseClient<'a>,
    direct: bool,
    fresh: bool,
    chunked: bool,
}
impl BenchClient for Base<'_> {
    async fn settle(&self) -> Result<()> {
        self.scheduler
            .sleep(Duration::from_millis(50), &Cancellation::never())
            .await?;
        Ok(())
    }
    async fn request(&self) -> Result<()> {
        let cancel = Cancellation::never();
        let upload = upload();
        let mut metadata = RequestMetadata::new(if upload.is_empty() {
            Method::GET
        } else {
            Method::POST
        });
        metadata.path = Some("/hello".into());
        metadata.content_length = (!self.chunked).then_some(upload.len() as u64);
        if self.fresh {
            metadata.persistent = Some(false);
        }
        if self.direct {
            let mut request = self.client.open_request(metadata, &cancel).await?;
            // A producer's buffer, given each piece shared, as a body holding
            // its data gives it, so that the request reads the piece where
            // the upload placed it, on a cache line, rather than from the
            // buffer's own storage, wherever the allocator placed that.
            let mut buffer = BufferList::new();
            for piece in upload.chunks(UPLOAD_PIECE) {
                buffer.push(SharedBuffer::from_static(piece));
                request.write(&mut buffer, None, &cancel).await?;
            }
            let response = request.finish(&cancel).await?;
            if response.status.as_u16() != 200 {
                return Err("incorrect status".into());
            }
            consume_base(response.body).await
        } else if !upload.is_empty() {
            // A body giving its data, shared, as a proxied body does.
            let body = BufferedBody::new(upload.chunks(UPLOAD_PIECE));
            let response = self
                .client
                .call(Request::from_parts(metadata, body), &cancel)
                .await?;
            if response.status.as_u16() != 200 {
                return Err("incorrect status".into());
            }
            consume_base(response.body).await
        } else {
            let response = self
                .client
                .call(Request::from_parts(metadata, EmptyBody), &cancel)
                .await?;
            if response.status.as_u16() != 200 {
                return Err("incorrect status".into());
            }
            consume_base(response.body).await
        }
    }
}
async fn consume_base(mut body: impl ReadableBody) -> Result<()> {
    let mut offset = 0;
    let mut buffer = BufferList::new();
    loop {
        let next = match body.try_read(&mut buffer, usize::MAX)? {
            Some(next) => next,
            None => {
                body.read(&mut buffer, usize::MAX, &Cancellation::never())
                    .await?
            }
        };
        while !buffer.is_empty() {
            let data = buffer.front().unwrap_or_default();
            check_data(&mut offset, data)?;
            let n = data.len();
            buffer.advance(n);
        }
        if next.is_end() {
            break;
        }
    }
    if offset != payload().len() {
        return Err("truncated response".into());
    }
    Ok(())
}
#[derive(Clone)]
struct Hyper {
    client: HyperClient<hyper_rustls::HttpsConnector<HttpConnector>, Empty<Bytes>>,
    uri: hyper::Uri,
    fresh: bool,
}
impl BenchClient for Hyper {
    async fn settle(&self) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    }
    async fn phase(&self, concurrency: usize, seconds: f64) -> Result<Histogram<u64>> {
        let deadline = Instant::now() + Duration::from_secs_f64(seconds);
        let mut tasks = FuturesUnordered::new();
        for _ in 0..concurrency {
            let client = self.clone();
            tasks.push(tokio::spawn(async move { lane(&client, deadline).await }));
        }
        let mut total = histogram();
        while let Some(task) = tasks.next().await {
            total.add(task.map_err(|error| error.to_string())??)?;
        }
        Ok(total)
    }
    async fn request(&self) -> Result<()> {
        let mut builder = hyper::Request::get(self.uri.clone()).header("Content-Length", "0");
        if self.fresh {
            builder = builder.header("Connection", "close");
        }
        let response = self.client.request(builder.body(Empty::new())?).await?;
        if response.status().as_u16() != 200 {
            return Err("incorrect status".into());
        }
        let mut body = response.into_body();
        let mut offset = 0;
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame?.into_data() {
                check_data(&mut offset, &data)?;
            }
        }
        if offset != payload().len() {
            return Err("truncated response".into());
        }
        Ok(())
    }
}
async fn lane(client: &impl BenchClient, deadline: Instant) -> Result<Histogram<u64>> {
    let mut latency = histogram();
    while Instant::now() < deadline {
        let start = Instant::now();
        client.request().await?;
        latency.record(start.elapsed().as_nanos().max(1) as u64)?;
    }
    Ok(latency)
}
async fn phase(
    client: &impl BenchClient,
    concurrency: usize,
    duration: f64,
) -> Result<Histogram<u64>> {
    let deadline = Instant::now() + Duration::from_secs_f64(duration);
    let mut lanes = FuturesUnordered::new();
    for _ in 0..concurrency {
        lanes.push(lane(client, deadline));
    }
    let mut total = histogram();
    while let Some(lane) = lanes.next().await {
        total.add(lane?)?;
    }
    Ok(total)
}
async fn measure(client: &impl BenchClient, args: &Args) -> Result<serde_json::Value> {
    let mut opening = FuturesUnordered::new();
    for _ in 0..args.concurrency {
        opening.push(client.request());
    }
    while let Some(request) = opening.next().await {
        request?;
    }
    client.settle().await?;
    let warm = client.phase(args.concurrency, args.warmup).await?;
    let start = Instant::now();
    let usage_start = Usage::now();
    let allocations = allocation::Snapshot::now();
    let measured = client.phase(args.concurrency, args.seconds).await?;
    let allocations = allocations.finish();
    let usage = Usage::now().since(usage_start);
    let elapsed = start.elapsed().as_secs_f64();
    let mut result = result_json(
        args,
        warm.len() + args.concurrency as u64,
        &measured,
        elapsed,
        usage,
    );
    allocations.attach(&mut result);
    Ok(result)
}
fn result_json(
    args: &Args,
    warmup_requests: u64,
    measured: &Histogram<u64>,
    elapsed: f64,
    usage: Usage,
) -> serde_json::Value {
    let cpu = usage.user + usage.system;
    let requests = measured.len() as f64;
    json!({
        "implementation": args.implementation, "spawned": args.spawned, "tls": args.tls, "optional_tls": args.optional_tls, "fresh": args.fresh,
        "concurrency": args.concurrency, "warmup_requests": warmup_requests, "requests": measured.len(),
        "elapsed_seconds": elapsed, "requests_per_second": requests / elapsed,
        "client_cpu_seconds": cpu, "client_cpu_us_per_request": cpu * 1e6 / requests,
        "client_user_us_per_request": usage.user * 1e6 / requests,
        "client_system_us_per_request": usage.system * 1e6 / requests,
        "client_voluntary_switches_per_request": usage.voluntary as f64 / requests,
        "client_involuntary_switches_per_request": usage.involuntary as f64 / requests,
        "latency_us": {"p50": measured.value_at_quantile(0.5) as f64 / 1000.0,
            "p90": measured.value_at_quantile(0.9) as f64 / 1000.0,
            "p99": measured.value_at_quantile(0.99) as f64 / 1000.0,
            "mean": measured.mean() / 1000.0, "maximum": measured.max() as f64 / 1000.0},
    })
}
// Given the scheduler, the driver polls every connection within its own future; given a scope,
// it runs each connection as a task of the scope.
async fn base_client<'p, P, Sec>(
    parent: P,
    args: &Args,
    endpoint: Endpoint<Sec>,
) -> Result<serde_json::Value>
where
    P: Parent<'p, Scheduler = NativeScheduler>,
    Sec: SecurityFor<NativeScheduler> + 'p,
{
    let scheduler = parent.scheduler();
    let options = Options {
        pool: base_pool::Options {
            resource_count_limit: args.concurrency * 2,
            construction_count_limit: args.concurrency,
            waiter_count_limit: args.concurrency * 4,
        },
        request_count_limit: args.concurrency * 4,
        ..Default::default()
    };
    let (client, driver) = BaseClient::new(scheduler, endpoint, options)?;
    let client = Base {
        scheduler,
        client,
        direct: args.implementation == "base-open",
        fresh: args.fresh,
        chunked: args.chunked,
    };
    let lifetime = Cancellation::new();
    let work = async {
        let result = measure(&client, args).await;
        if result.is_err() {
            lifetime.cancel();
        }
        client.client.begin_close();
        result
    };
    let (driven, measured) = join(driver.run(parent, &lifetime), work).await;
    driven?;
    assert_eq!(client.client.pool_stats().total(), 0);
    measured
}
async fn hyper_client(args: &Args) -> Result<serde_json::Value> {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    // Match the Base client's default; the server uses NODELAY.
    http.set_nodelay(true);
    let mut tls = client_config(args)?;
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = hyper_rustls::HttpsConnector::from((http, Arc::new(tls)));
    let mut builder = HyperClient::builder(TokioExecutor::new());
    builder
        .pool_max_idle_per_host(args.concurrency * 2)
        .pool_idle_timeout(None)
        .retry_canceled_requests(false);
    let client = Hyper {
        client: builder.build(connector),
        uri: format!(
            "{}://{}/hello",
            if args.tls { "https" } else { "http" },
            args.address
        )
        .parse()?,
        fresh: args.fresh,
    };
    measure(&client, args).await
}
async fn serve_io<I>(io: I, requests: Arc<AtomicU64>) -> Result<()>
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
        let expected = if upload().is_empty() {
            hyper::Method::GET
        } else {
            hyper::Method::POST
        };
        assert_eq!(request.method(), expected);
        assert_eq!(request.uri().path(), "/hello");
        let requests = requests.clone();
        async move {
            let body = request
                .into_body()
                .collect()
                .await
                .map_err(std::io::Error::other)?
                .to_bytes();
            if body != upload() {
                return Err(std::io::Error::other("incorrect request body"));
            }
            requests.fetch_add(1, Ordering::Relaxed);
            Ok(hyper::Response::new(Full::new(payload().clone())))
        }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(io), service)
        .await?;
    Ok(())
}
async fn server(args: &Args) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(args.address).await?;
    let acceptor = if args.tls {
        Some(tokio_rustls::TlsAcceptor::from(Arc::new(server_config(
            args,
        )?)))
    } else {
        None
    };
    let connections = Arc::new(AtomicU64::new(0));
    let requests = Arc::new(AtomicU64::new(0));
    let failures = Arc::new(AtomicU64::new(0));
    let mut stop = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    println!("READY {}", listener.local_addr()?);
    std::io::stdout().flush()?;
    loop {
        tokio::select! {
            _ = stop.recv() => break,
            socket = listener.accept() => {
                let (socket, _) = socket?;
                socket.set_nodelay(true)?;
                connections.fetch_add(1, Ordering::Relaxed);
                let (requests, failures, acceptor) = (requests.clone(), failures.clone(), acceptor.clone());
                tokio::spawn(async move {
                    let result = async {
                        if let Some(acceptor) = acceptor {
                            let mut tls = acceptor.accept(socket).await?;
                            assert_eq!(tls.get_ref().1.protocol_version(), Some(rustls::ProtocolVersion::TLSv1_3));
                            assert_eq!(tls.get_ref().1.alpn_protocol(), Some(b"http/1.1".as_slice()));
                            let result = serve_io(&mut tls, requests).await;
                            let _ = tokio::io::AsyncWriteExt::shutdown(&mut tls).await;
                            result
                        } else { serve_io(socket, requests).await }
                    }.await;
                    if let Err(error) = result {
                        failures.fetch_add(1, Ordering::Relaxed);
                        eprintln!("connection error: {error}");
                    }
                });
            }
        }
    }
    println!(
        "STATS {}",
        json!({"connections": connections.load(Ordering::Relaxed), "requests": requests.load(Ordering::Relaxed), "failures": failures.load(Ordering::Relaxed)})
    );
    Ok(())
}
fn main() -> Result<()> {
    if std::env::var_os("BENCH_TRACE").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter("hyper=trace,hyper_util=trace")
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .init();
    }
    let args = Args::parse()?;
    PAYLOAD
        .set(make_payload(args.payload))
        .expect("the payload is set once");
    if let Some(size) = args.upload {
        if args.role == "client"
            && !matches!(args.implementation.as_str(), "base-open" | "base-call")
        {
            return Err("only base-open and base-call upload".into());
        }
        UPLOAD
            .set(make_upload(size))
            .expect("the upload is set once");
    }
    match args.role.as_str() {
        "pool" => {
            futures_lite::future::block_on(pool::run(&args)).map(|result| println!("{result}"))
        }
        "identity" => {
            std::fs::create_dir_all(&args.identity)?;
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
            std::fs::write(args.identity.join("certificate.der"), identity.cert.der())?;
            std::fs::write(
                args.identity.join("private-key.der"),
                identity.signing_key.serialize_der(),
            )?;
            Ok(())
        }
        "server" => tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(server(&args)),
        "proxy" => {
            let scheduler = Arc::new(NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                blocking_operation_thread_count: 1,
                blocking_operation_queue_length_limit: 1023,
                timer_capacity: 1024,
                stall_rescue: true,
                ..NativeOptions::default()
            })?);
            let worker = scheduler.clone();
            let task = scheduler.spawn(async move {
                proxy::run(&worker, &args)
                    .await
                    .map_err(|error| error.to_string())
            })?;
            let result = scheduler.block_on(task).map_err(|error| error.to_string());
            scheduler.block_on(scheduler.shutdown());
            Ok(result??)
        }
        "client" if args.implementation.starts_with("hyper") => {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async move {
                    tokio::spawn(async move {
                        if args.implementation == "hyper-connection" {
                            established::hyper(&args).await
                        } else {
                            hyper_client(&args).await
                        }
                    })
                    .await?
                })
                .map(|result| println!("{result}"))
        }
        "client"
            if ["base-call", "base-open", "base-connection"]
                .contains(&args.implementation.as_str()) =>
        {
            // The security is chosen before any task is spawned, so each spawned task has one endpoint type, as in a program that does not choose TLS at runtime.
            if args.implementation == "base-connection" {
                return native_established(args);
            }
            let endpoint = Endpoint::new(args.address);
            if !args.tls {
                return native_client(args, endpoint);
            }
            let connector = Connector::from_rustls(Arc::new(client_config(&args)?));
            if args.optional_tls {
                let tls = Tls::new(connector, "127.0.0.1");
                native_client(args, endpoint.with_optional_tls(Some(tls)))
            } else {
                native_client(args, endpoint.with_tls(connector, "127.0.0.1"))
            }
        }
        _ => Err("expected identity, server, or client with base-open/base-call/hyper".into()),
    }
}
/// A native scheduler with one worker, for the base implementations.
fn native_scheduler() -> Result<Arc<NativeScheduler>> {
    Ok(Arc::new(NativeScheduler::with_options(NativeOptions {
        worker_count: 1,
        blocking_operation_thread_count: 1,
        blocking_operation_queue_length_limit: 1023,
        timer_capacity: 1024,
        // Keep stall rescue on, the default, so the benchmark measures what users get. base-scheduler suggests turning it off for benchmarks, but on the hello benchmark its monitor thread used no CPU ticks over about 1.1 million requests.
        stall_rescue: true,
        ..NativeOptions::default()
    })?))
}
/// Run the base-connection implementation, which has no client and so no endpoint, on a native scheduler.
fn native_established(args: Args) -> Result<()> {
    if args.spawned {
        return Err("base-connection has no driver to place".into());
    }
    let scheduler = native_scheduler()?;
    let worker = scheduler.clone();
    let task = scheduler.spawn(async move { established::base(&worker, &args).await })?;
    let result = scheduler.block_on(task).map_err(|error| error.to_string());
    scheduler.block_on(scheduler.shutdown());
    println!("{}", result??);
    Ok(())
}
/// Run a base client implementation on a native scheduler, over `endpoint`.
fn native_client<Sec>(args: Args, endpoint: Endpoint<Sec>) -> Result<()>
where
    Sec: SecurityFor<NativeScheduler> + 'static,
{
    let scheduler = native_scheduler()?;
    let result = if args.spawned {
        // The scope's root runs on this thread, so the client runs as a task of the
        // scope, on the worker, as in the scoped mode; this thread only waits.
        scheduler.scope(
            async |scope| match scope.spawn(base_client(scope, &args, endpoint)) {
                Ok(task) => task.await.map_err(|error| error.to_string()),
                Err(error) => Err(error.to_string()),
            },
        )
    } else {
        let worker = scheduler.clone();
        let task =
            scheduler.spawn(async move { base_client(worker.as_ref(), &args, endpoint).await })?;
        scheduler.block_on(task).map_err(|error| error.to_string())
    };
    scheduler.block_on(scheduler.shutdown());
    println!("{}", result??);
    Ok(())
}
