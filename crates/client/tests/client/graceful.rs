// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Stopping the client gracefully: new calls are refused, calls in progress
//! finish, idle connections close, and the stop's deadline forces the rest.
//! Also calls made before the driver runs, which wait for its signals.
use super::*;
use base_http_client::Error;
use base_http_fixtures::body::collect;
use futures_lite::future::yield_now;
use std::{sync::mpsc, time::Instant};

// Drive `application` with a client of `address` until the driver returns.
// Every test's stop has a deadline, so a client that fails to stop is forced
// rather than leaving the test waiting; a broken test is still bounded, its
// driver and application dropped before the scheduler shuts down.
fn drive_client(
    address: SocketAddr,
    lifetime: &Cancellation,
    application: impl for<'scope> AsyncFnOnce(Client<'scope>),
) -> Result<(), Error> {
    let scheduler = NativeScheduler::new().unwrap();
    let finished = block_on(async {
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(&scheduler, lifetime), application(client)),
            )
            .await
    });
    block_on(scheduler.shutdown());
    let (result, ()) = finished.expect("the client and its driver did not finish within 15 s");
    result
}

// Wait for a message from the peer thread without blocking the executor.
async fn received<T>(receiver: &mpsc::Receiver<T>) -> T {
    loop {
        if let Ok(value) = receiver.try_recv() {
            return value;
        }
        yield_now().await;
    }
}

#[test]
fn a_stop_refuses_new_calls_and_lets_a_response_in_progress_finish() {
    let (release, released) = mpsc::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("GET /slow HTTP/1.1\r\n"));
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndo")
            .unwrap();
        released.recv().unwrap();
        stream.get_mut().write_all(b"ne").unwrap();
        // The client closes the connection once the response has been read.
        assert!(remainder(&mut stream).is_empty());
    });
    let lifetime = Cancellation::new();
    let result = drive_client(address, &lifetime, async |client| {
        let never = Cancellation::never();
        let mut response = client
            .call(Request::new(Method::GET, "/slow", EmptyBody), &never)
            .await
            .unwrap();
        assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        let refused = client
            .call(Request::new(Method::GET, "/next", EmptyBody), &never)
            .await
            .err()
            .unwrap();
        assert!(matches!(refused, Error::Closed), "{refused:?}");
        release.send(()).unwrap();
        // The response body, still arriving, finishes under the stop.
        let body = collect(&mut response.body, &never).await.unwrap();
        assert_eq!(body.data, b"done");
    });
    result.unwrap();
    peer.join().unwrap();
}

#[test]
fn a_stop_closes_an_idle_connection_at_once() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("GET / HTTP/1.1\r\n"));
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .unwrap();
        // The connection stays open until the stop closes it.
        assert!(remainder(&mut stream).is_empty());
    });
    let lifetime = Cancellation::new();
    let started = Instant::now();
    let result = drive_client(address, &lifetime, async |client| {
        let response = client
            .call(
                Request::new(Method::GET, "/", EmptyBody),
                &Cancellation::never(),
            )
            .await
            .unwrap();
        assert!(response.body.is_empty());
        drop(response);
        assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
    });
    result.unwrap();
    // The idle connection closed at once, not when the deadline forced it.
    assert!(started.elapsed() < Duration::from_secs(5));
    peer.join().unwrap();
}

#[test]
fn the_stops_deadline_forces_a_call_that_does_not_finish() {
    let (requested, request) = mpsc::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("GET /never HTTP/1.1\r\n"));
        requested.send(()).unwrap();
        // No response is sent; the forced client closes the connection.
        assert!(remainder(&mut stream).is_empty());
    });
    let lifetime = Cancellation::new();
    let started = Instant::now();
    let result = drive_client(address, &lifetime, async |client| {
        let never = Cancellation::never();
        let call = client.call(Request::new(Method::GET, "/never", EmptyBody), &never);
        let stopping = async {
            received(&request).await;
            assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_millis(100))));
        };
        let (result, ()) = zip(call, stopping).await;
        let error = result.err().unwrap();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
    });
    // The driver retires every connection and returns normally, as when cancelled.
    result.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(100));
    peer.join().unwrap();
}

// Respond to one request with no content, then wait for the client to close.
fn respond_once(listener: TcpListener) {
    let mut stream = accept(&listener);
    assert!(head(&mut stream).starts_with("GET / HTTP/1.1\r\n"));
    stream
        .get_mut()
        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
        .unwrap();
    assert!(remainder(&mut stream).is_empty());
}

#[test]
fn a_call_made_before_the_driver_runs_waits_for_it() {
    let (address, peer) = peer(respond_once);
    let scheduler = NativeScheduler::new().unwrap();
    let lifetime = Cancellation::new();
    block_on(async {
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        // The call is polled first, so it waits until the driver publishes its signals.
        let application = async {
            let response = client
                .call(
                    Request::new(Method::GET, "/", EmptyBody),
                    &Cancellation::never(),
                )
                .await
                .unwrap();
            assert!(response.body.is_empty());
            drop(response);
            assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        };
        let ((), result) = zip(application, driver.run(&scheduler, &lifetime)).await;
        result.unwrap();
    });
    block_on(scheduler.shutdown());
    peer.join().unwrap();
}

#[test]
fn a_call_cancelled_while_waiting_for_the_driver_reports_cancellation() {
    let scheduler = NativeScheduler::new().unwrap();
    let lifetime = Cancellation::new();
    block_on(async {
        let (client, driver) = Client::new(
            &scheduler,
            Endpoint::new("127.0.0.1:1".parse().unwrap()),
            Options::default(),
        )
        .unwrap();
        let cancelled = Cancellation::new();
        let application = async {
            let call = client.call(Request::new(Method::GET, "/", EmptyBody), &cancelled);
            let cancelling = async {
                cancelled.cancel();
            };
            let (result, ()) = zip(call, cancelling).await;
            let error = result.err().unwrap();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
            assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        };
        let ((), result) = zip(application, driver.run(&scheduler, &lifetime)).await;
        result.unwrap();
    });
    block_on(scheduler.shutdown());
}

#[test]
fn a_stop_while_a_connection_is_being_established_closes_it() {
    // The peer's backlog completes connections that it never accepts.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    // The stop lands at several points of establishment.
    for yields in 0..4 {
        for pause in [0, 20] {
            let lifetime = Cancellation::new();
            let result = drive_client(address, &lifetime, async |client| {
                let never = Cancellation::never();
                let call = client.call(Request::new(Method::GET, "/", EmptyBody), &never);
                let stopping = async {
                    for _ in 0..yields {
                        yield_now().await;
                    }
                    thread::sleep(Duration::from_millis(pause));
                    assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_millis(100))));
                };
                let (result, ()) = zip(call, stopping).await;
                // A stop before the request is sent closes the call; one after
                // finds it in progress, forced at the deadline, since this peer
                // never responds. Neither panics, and either way the connection
                // leaves the pool, abandoned or retired.
                let error = result.err().unwrap();
                assert!(
                    matches!(error, Error::Closed | Error::Cancelled),
                    "{error:?}"
                );
                while client.pool_stats().total() != 0 {
                    yield_now().await;
                }
            });
            result.unwrap();
        }
    }
}

#[test]
fn closing_the_client_before_the_driver_runs_finishes_accepted_calls() {
    let (address, peer) = peer(respond_once);
    let scheduler = NativeScheduler::new().unwrap();
    let lifetime = Cancellation::new();
    block_on(async {
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        let application = async {
            let never = Cancellation::never();
            let call = client.call(Request::new(Method::GET, "/", EmptyBody), &never);
            // The call is accepted before the client closes.
            let closing = async {
                client.begin_close();
            };
            let (response, ()) = zip(call, closing).await;
            assert!(response.unwrap().body.is_empty());
        };
        // The driver starts only after the client has closed.
        let driving = async {
            for _ in 0..3 {
                yield_now().await;
            }
            driver.run(&scheduler, &lifetime).await
        };
        let ((), result) = zip(application, driving).await;
        result.unwrap();
    });
    block_on(scheduler.shutdown());
    peer.join().unwrap();
}

#[test]
fn a_stop_lets_a_tls_response_finish_then_closes_its_connection() {
    use base_http_fixtures::{ServerFixture, protocol::App};
    ServerFixture::new()
        .handler(App::new())
        .tls()
        .run(async |context| {
            let scheduler = context.scheduler();
            let (client, driver) =
                Client::new(scheduler, context.endpoint().clone(), Options::default()).unwrap();
            let lifetime = Cancellation::new();
            let started = Instant::now();
            let application = async {
                let never = Cancellation::never();
                // The response's trailer waits until the test releases it.
                let mut response = client
                    .call(
                        context.request(Method::GET, "/response-trailer", EmptyBody),
                        &never,
                    )
                    .await
                    .unwrap();
                assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
                let refused = client
                    .call(context.request(Method::GET, "/", EmptyBody), &never)
                    .await;
                let error = refused.err().unwrap();
                assert!(matches!(error, Error::Closed), "{error:?}");
                // The response in progress finishes after the stop.
                context.handler().release_response();
                let body = collect(&mut response.body, &never).await.unwrap();
                assert_eq!(body.data, b"response trailer");
                assert!(body.trailers.is_some());
            };
            let (result, ()) = zip(driver.run(scheduler, &lifetime), application).await;
            result.unwrap();
            // The connection, idle once the response finished, closed at once
            // rather than when the deadline forced it.
            assert!(started.elapsed() < Duration::from_secs(5));
            assert_eq!(client.pool_stats().total(), 0);
        });
}

// A server that answers, during a graceful stop, that it closes the
// connection and wants none of the rest of the request still sees the client
// end its side at once, while the response is unread (RFC 9112 §9.5): the stop
// has ended the connection's session, so its close ends the output.
#[test]
fn a_response_that_closes_the_connection_during_a_stop_ends_the_output() {
    let (stop, stopping) = mpsc::channel();
    let (ended, ending) = mpsc::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("POST / HTTP/1.1\r\n"));
        stopping.recv().unwrap();
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nrrrrr")
            .unwrap();
        // The client ends its output, so the read reaches the end.
        ended.send(remainder(&mut stream)).unwrap();
    });
    let lifetime = Cancellation::new();
    let result = drive_client(address, &lifetime, async |client| {
        let never = Cancellation::never();
        let mut request = client.open(Method::POST, "/", &never).await.unwrap();
        request.write_all(b"uuuu", &never).await.unwrap();
        assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(30))));
        stop.send(()).unwrap();
        let (mut output, response) = request.split();
        let mut response = response.await.unwrap();
        // The server declined the rest, so this sends nothing.
        output.write_all(b"vvvv", &never).await.unwrap();
        drop(output);
        let rest = received(&ending).await;
        assert!(rest.ends_with(b"4\r\nuuuu\r\n"), "{rest:?}");
        let body = collect(&mut response.body, &never).await.unwrap();
        assert_eq!(body.data, b"rrrrr");
    });
    result.unwrap();
    peer.join().unwrap();
}
