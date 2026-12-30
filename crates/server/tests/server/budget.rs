// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Connections polled in place share their server's task, and so the
//! scheduler's budget of each of its polls: one whose output never waits must
//! not keep the others from ever completing an operation.
use base_http::{
    Request, Response, ServerContext, Status,
    body::{self, BufferList, ReadableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server};
use base_scheduler::{
    Cancellation, SocketBind, SocketListen, SocketLocalAddress, SocketOpen, SocketType, SpawnScoped,
};
use base_scheduler_native::NativeScheduler;
use std::{
    convert::Infallible,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

/// A response body: for `/stream`, one that never ends, 1 KiB a read, each
/// read waiting until the client has read at least as many bytes as the body
/// gave before, so that the server's every write finds the connection's
/// buffers all but empty and is taken at once; otherwise five bytes.
struct Paced {
    read: Option<Arc<AtomicUsize>>,
    given: usize,
}

impl ReadableBody for Paced {
    type Error = Infallible;
    fn close(&mut self, _: Option<Infallible>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Infallible> {
        let Some(read) = &self.read else {
            if self.given != 0 {
                return Ok(body::Read::ended());
            }
            self.given = 5;
            buffer.extend(b"hello");
            return Ok(body::Read::last(5, None));
        };
        while read.load(Ordering::SeqCst) < self.given {
            std::thread::yield_now();
        }
        let spare = buffer.spare_up_to(1 << 10);
        let size = spare.len();
        spare.fill(b's');
        buffer.filled(size);
        self.given += size;
        Ok(body::Read::more(size))
    }
}

struct Paces(Arc<AtomicUsize>);

impl<'h> Handler<'h, ServerContext> for Paces {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = Paced;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Paced>, Infallible> {
        let read = request
            .metadata
            .path
            .as_ref()
            .is_some_and(|path| path.as_str() == "/stream")
            .then(|| self.0.clone());
        Ok(Response::new(Status::OK, Paced { read, given: 0 }))
    }
}

/// On drop, lets every [`Paced`] read through.
struct Release(Arc<AtomicUsize>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.store(usize::MAX, Ordering::SeqCst);
    }
}

// The streaming client reads as fast as the server writes until told to stop;
// once it has read 1 MiB, a second client asks for `/`, and reports whether
// its response arrived within five seconds.
fn clients(
    address: SocketAddr,
    read: Arc<AtomicUsize>,
    cancellation: Cancellation,
) -> std::thread::JoinHandle<Option<String>> {
    std::thread::spawn(move || {
        let _release = Release(read.clone());
        let (stop, stopped) = mpsc::channel::<()>();
        let streaming = {
            let read = read.clone();
            std::thread::spawn(move || {
                let mut stream = TcpStream::connect(address).unwrap();
                stream
                    .write_all(b"GET /stream HTTP/1.1\r\nHost: test\r\n\r\n")
                    .unwrap();
                let mut data = vec![0; 1 << 16];
                let mut total = 0;
                while stopped.try_recv().is_err() {
                    match stream.read(&mut data) {
                        Ok(0) | Err(_) => break,
                        Ok(size) => total += size,
                    }
                    read.store(total, Ordering::SeqCst);
                }
                read.store(usize::MAX, Ordering::SeqCst);
            })
        };
        while read.load(Ordering::SeqCst) < 1 << 20 {
            std::thread::yield_now();
        }
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut response = Vec::new();
        let answered = match stream.read_to_end(&mut response) {
            Ok(_) => Some(String::from_utf8_lossy(&response).into_owned()),
            Err(_) => None,
        };
        let _ = stop.send(());
        streaming.join().unwrap();
        cancellation.cancel();
        answered
    })
}

async fn listen(
    scheduler: &NativeScheduler,
) -> (
    <NativeScheduler as base_scheduler::SocketOperation>::Socket,
    SocketAddr,
) {
    let never = Cancellation::never();
    let address: SocketAddr = ([127, 0, 0, 1], 0).into();
    let listener = scheduler
        .socket_open(address.into(), SocketType::Stream, None, &never)
        .await
        .unwrap();
    scheduler
        .socket_bind(&listener, address, &never)
        .await
        .unwrap();
    scheduler
        .socket_listen(&listener, 16, &never)
        .await
        .unwrap();
    let address = scheduler.socket_local_address(&listener).unwrap();
    (listener, address)
}

fn check(answered: Option<String>) {
    let answered = answered.expect("the second connection was not answered within 5 s");
    assert!(answered.starts_with("HTTP/1.1 200 OK\r\n"), "{answered}");
    assert!(answered.contains("hello"), "{answered}");
}

#[test]
fn a_connection_whose_output_never_waits_does_not_starve_another_under_block_on() {
    let scheduler = NativeScheduler::new().unwrap();
    let read = Arc::new(AtomicUsize::new(0));
    let handler = Paces(read.clone());
    let options = Options::default();
    let cancellation = Cancellation::new();
    let answered = scheduler.block_on(async {
        let (listener, address) = listen(&scheduler).await;
        let clients = clients(address, read.clone(), cancellation.clone());
        let _ = Server::new(&handler, Endpoint::new(listener), &options)
            .run(&scheduler, &cancellation)
            .await;
        clients.join().unwrap()
    });
    futures_lite::future::block_on(scheduler.shutdown());
    check(answered);
}

#[test]
fn a_connection_whose_output_never_waits_does_not_starve_another_on_a_worker() {
    let scheduler = NativeScheduler::new().unwrap();
    let read = Arc::new(AtomicUsize::new(0));
    let handler = Paces(read.clone());
    let options = Options::default();
    let cancellation = Cancellation::new();
    let answered = scheduler.scope(async |scope| {
        let (listener, address) = listen(&scheduler).await;
        let clients = clients(address, read.clone(), cancellation.clone());
        // One worker task polls the server and, in place, its connections.
        let served = scope
            .spawn(async {
                let _ = Server::new(&handler, Endpoint::new(listener), &options)
                    .run(&scheduler, &cancellation)
                    .await;
            })
            .unwrap();
        let _ = served.await;
        clients.join().unwrap()
    });
    futures_lite::future::block_on(scheduler.shutdown());
    check(answered);
}
