// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A handler served in the scoped mode within the scheduler's scope can spawn work that borrows from outside the scope, which runs on a worker while the connection is polled on the thread that entered the scope.
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{
    Cancellation, Scope, SocketBind, SocketListen, SocketLocalAddress, SocketOpen, SocketType,
    SpawnScoped,
};
use base_scheduler_native::NativeScheduler;
use std::{
    convert::Infallible,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    thread::{self, ThreadId},
};

// Answers with the borrowed greeting, read by work spawned into the scope, whether the handler ran on the thread that entered the scope, and whether the work ran on another.
struct Greeting<'scope, 'env, S: SpawnScoped> {
    scope: &'scope Scope<'scope, 'env, S>,
    greeting: &'env str,
    entered: ThreadId,
}

impl<'h, S: SpawnScoped + Sync> Handler<'h, ServerContext> for Greeting<'_, '_, S> {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, Infallible> {
        let greeting = self.greeting;
        let handler: ThreadId = thread::current().id();
        let entered = handler == self.entered;
        let task = self
            .scope
            .spawn(async move {
                let moved = thread::current().id() != handler;
                format!("{greeting} entered={entered} moved={moved}")
            })
            .expect("the scope accepts the work");
        let body = task.await.expect("the work completes");
        Ok(Response::new(Status::OK, body.into()))
    }
}

#[test]
fn a_handler_spawns_work_that_borrows_from_outside_the_scope() {
    let scheduler = NativeScheduler::new().unwrap();
    // Created before the scope, and borrowed by the spawned work without an `Arc`.
    let greeting = String::from("hello");
    let options = Options::default();
    let cancellation = Cancellation::new();
    let entered = thread::current().id();
    let (response, served) = scheduler.scope(async |scope| {
        let scheduler = scope.scheduler();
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
        let peer = {
            let cancellation = cancellation.clone();
            thread::spawn(move || {
                let mut stream = TcpStream::connect(address).unwrap();
                stream
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).unwrap();
                cancellation.cancel();
                response
            })
        };
        let handler = Greeting {
            scope,
            greeting: &greeting,
            entered,
        };
        // The scoped mode: connections are polled within this root.
        let served = Server::new(&handler, Endpoint::new(listener), &options)
            .run(scheduler, &cancellation)
            .await;
        (peer.join().unwrap(), served)
    });
    futures_lite::future::block_on(scheduler.shutdown());
    assert_eq!(served.unwrap().connections, 1);
    assert!(response.starts_with("HTTP/1.1 200 "), "{response:?}");
    assert!(
        response.ends_with("\r\n\r\nhello entered=true moved=true"),
        "{response:?}"
    );
}
