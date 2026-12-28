// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2's own client behaviour, against a server scripted from the
//! sans-I/O connection on a thread: requests multiplexed on one connection,
//! admission following the server's stream limit, a cancelled exchange
//! resetting only its stream, refused streams and GOAWAY retiring the
//! connection, request bodies and response bodies ended early, and the
//! connection's end, by the server or by a forced stop.

use crate::support::{
    http2::{Origin, options},
    payload, peer, run_endpoint,
};
use base_http::{
    Method, Request, RequestMetadata, ResponseMetadata, Status,
    body::{BufferList, BufferedBody, EmptyBody, ReadableBody},
};
use base_http_client::{Client, Endpoint, Error};
use base_http2::ErrorCode;
use base_scheduler::{Cancellation, Clock};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, poll_once, yield_now, zip};
use futures_util::future::join_all;
use std::{
    io::{ErrorKind, Write},
    net::{Shutdown, SocketAddr},
    pin::pin,
    sync::mpsc,
    thread,
    time::Duration,
};

// Run the application, then close the client, which drains its connection:
// the runner keeps a handle of its own, so dropping the application's does
// not close it.
fn run(address: SocketAddr, application: impl for<'scope> AsyncFnOnce(&Client<'scope>)) {
    run_endpoint(Endpoint::new(address), options(), async move |client| {
        application(&client).await;
        client.begin_close();
    });
}

async fn get(client: &Client<'_>, path: &str) -> Result<Vec<u8>, Error> {
    let request = Request::new(Method::GET, path, EmptyBody);
    let mut response = client.call(request, &Cancellation::never()).await?;
    assert_eq!(response.metadata.status, Status::OK);
    Ok(payload(&mut response.body).await)
}

#[test]
fn concurrent_requests_are_multiplexed_on_one_connection() {
    const COUNT: usize = 8;
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        // Every request arrives before any is answered.
        origin.until(|origin| origin.requests().len() >= COUNT);
        let ids = origin.requests();
        origin.echo_paths(&ids);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let paths: Vec<String> = (0..COUNT).map(|index| format!("/{index}")).collect();
        let responses = join_all(paths.iter().map(|path| get(client, path))).await;
        for (path, response) in paths.iter().zip(responses) {
            assert_eq!(response.unwrap(), path.as_bytes());
        }
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_tunnel_is_refused_over_http2_without_a_stream_and_the_connection_keeps_serving() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        // Only the ordinary request opened a stream.
        let ids = origin.requests();
        assert_eq!(ids.len(), 1);
        origin.echo_paths(&ids);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let mut connect = RequestMetadata::new(Method::CONNECT);
        connect.authority = Some("example.com:443".into());
        let mut upgrade = RequestMetadata::new(Method::GET);
        upgrade.path = Some("/chat".into());
        upgrade.protocol = Some(base_http::Protocol::new("websocket").unwrap());
        for metadata in [connect, upgrade] {
            let opened = client.open_request(metadata, &Cancellation::never()).await;
            assert!(matches!(
                opened.err(),
                Some(Error::Unsupported("tunnels over HTTP/2"))
            ));
        }
        assert_eq!(get(client, "/after").await.unwrap(), b"/after");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn admission_follows_the_servers_limit_on_concurrent_streams() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(
            &listener,
            base_http2::Options {
                concurrent_stream_count_limit: 2,
                ..Default::default()
            },
        );
        // The first request's response follows the SETTINGS, so the client
        // knows the limit before the others.
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests()[..1]);
        origin.until(|origin| origin.requests().len() >= 3);
        // No third stream opens while two are open.
        thread::sleep(Duration::from_millis(50));
        origin.socket.set_nonblocking(true).unwrap();
        let mut probe = [0; 1];
        assert!(matches!(
            origin.socket.peek(&mut probe),
            Err(error) if error.kind() == ErrorKind::WouldBlock
        ));
        origin.socket.set_nonblocking(false).unwrap();
        origin.echo_paths(&origin.requests()[1..2]);
        origin.until(|origin| origin.requests().len() >= 4);
        origin.echo_paths(&origin.requests()[2..]);
        origin.until(|origin| origin.requests().len() >= 5);
        origin.echo_paths(&origin.requests()[4..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/first").await.unwrap(), b"/first");
        let paths = ["/a", "/b", "/c", "/d"];
        let responses = join_all(paths.iter().map(|path| get(client, path))).await;
        for (path, response) in paths.iter().zip(responses) {
            assert_eq!(response.unwrap(), path.as_bytes());
        }
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn an_abandoned_exchange_resets_only_its_stream() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let abandoned = origin.requests()[0];
        origin.until(|origin| origin.reset(abandoned).is_some());
        assert_eq!(origin.reset(abandoned), Some(ErrorCode::CANCEL));
        // The connection still carries the next request.
        origin.until(|origin| origin.requests().len() >= 2);
        let next = origin.requests()[1];
        origin.respond(next, b"still here");
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        let mut request = client.open(Method::POST, "/upload", &never).await.unwrap();
        request.write_all(b"partial", &never).await.unwrap();
        drop(request);
        assert_eq!(get(client, "/next").await.unwrap(), b"still here");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn closing_the_output_ends_the_stream_and_the_response_follows() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        // Each request is answered once its stream ends.
        for (index, body) in [&b"closed"[..], b"empty"].into_iter().enumerate() {
            origin.until(|origin| origin.requests().len() > index);
            let id = origin.requests()[index];
            origin.until(|origin| origin.ended(id));
            origin.respond(id, body);
        }
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        // A body ended by closing its output.
        let mut request = client.open(Method::POST, "/closed", &never).await.unwrap();
        request.write_all(b"data", &never).await.unwrap();
        let (mut output, response) = request.split();
        output.close_write(None);
        let mut response = response.await.unwrap();
        assert_eq!(payload(&mut response.body).await, b"closed");
        output.flush(&never).await.unwrap();
        // A request declaring no content ends its stream with its head, so
        // only its end may follow.
        let empty = || {
            let mut metadata = base_http::RequestMetadata::new(Method::POST);
            metadata.path = Some("/empty".into());
            metadata.content_length = Some(0);
            metadata
        };
        let request = client.open_request(empty(), &never).await.unwrap();
        let (mut output, response) = request.split();
        output.close_write(None);
        let mut response = response.await.unwrap();
        assert_eq!(payload(&mut response.body).await, b"empty");
        output.flush(&never).await.unwrap();
        // Data may not follow it.
        let mut request = client.open_request(empty(), &never).await.unwrap();
        let mut data = BufferList::new();
        data.extend(b"x");
        let error = request.write(&mut data, None, &never).await.unwrap_err();
        assert!(data.is_empty());
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("contradicts its declared length"),
            "{chain:?}"
        );
    });
    origin.join().unwrap();
}

#[test]
fn a_refused_stream_fails_its_request_as_refused() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let refused = origin.requests()[0];
        origin.connection.cancel(refused, ErrorCode::REFUSED_STREAM);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 2);
        let next = origin.requests()[1];
        origin.respond(next, b"accepted");
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let error = get(client, "/refused").await.unwrap_err();
        assert!(error.is_refused(), "{error:?}");
        // A refused stream leaves the connection usable.
        assert_eq!(get(client, "/next").await.unwrap(), b"accepted");
        assert!(!Error::Closed.is_refused());
    });
    origin.join().unwrap();
}

#[test]
fn a_goaway_refuses_unprocessed_streams_and_retires_the_connection() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        // Both requests arrive before either is processed.
        origin.until(|origin| origin.requests().len() >= 2);
        let processed = origin.requests()[0];
        // A graceful GOAWAY naming the first stream as the last processed.
        let mut goaway = Vec::new();
        goaway.extend_from_slice(&[0, 0, 8, 7, 0, 0, 0, 0, 0]);
        goaway.extend_from_slice(&processed.get().to_be_bytes());
        goaway.extend_from_slice(&0u32.to_be_bytes());
        origin.socket.write_all(&goaway).unwrap();
        origin.respond(processed, b"processed");
        // The client finishes the processed stream, then closes.
        origin.closed();
        // The next request uses a new connection.
        let mut next = Origin::accept(&listener, base_http2::Options::default());
        next.until(|origin| !origin.requests().is_empty());
        next.echo_paths(&next.requests());
        next.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        // The first request is open before the second is sent.
        let mut first = client
            .open(Method::GET, "/processed", &never)
            .await
            .unwrap();
        first.flush(&never).await.unwrap();
        let (mut first_output, first_response) = first.split();
        first_output.close_write(None);
        let second = get(client, "/unprocessed");
        let (first, second) = futures_lite::future::zip(first_response, second).await;
        let mut first = first.unwrap();
        assert_eq!(payload(&mut first.body).await, b"processed");
        drop(first);
        first_output.flush(&never).await.unwrap();
        let error = second.unwrap_err();
        assert!(error.is_refused(), "{error:?}");
        assert_eq!(get(client, "/after").await.unwrap(), b"/after");
    });
    origin.join().unwrap();
}

#[test]
fn an_upload_refused_by_a_goaway_with_an_error_fails_its_call_as_refused() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        let processed = origin.requests()[0];
        origin.echo_paths(&origin.requests());
        // The upload's data waits for credit, which never comes.
        origin.until(|origin| origin.requests().len() >= 2);
        // A GOAWAY with an error, naming the first stream as the last
        // processed, which ends the connection and refuses the upload's.
        let mut goaway = Vec::new();
        goaway.extend_from_slice(&[0, 0, 8, 7, 0, 0, 0, 0, 0]);
        goaway.extend_from_slice(&processed.get().to_be_bytes());
        goaway.extend_from_slice(&ErrorCode::INTERNAL_ERROR.0.to_be_bytes());
        origin.socket.write_all(&goaway).unwrap();
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = Request::new(Method::POST, "/upload", BufferedBody::from(b"body"));
        let error = client
            .call(request, &Cancellation::never())
            .await
            .err()
            .unwrap();
        // The upload fails with the connection's end, but the refusal says
        // the request may be sent again.
        assert!(error.is_refused(), "{error:?}");
    });
    origin.join().unwrap();
}

#[test]
fn a_response_body_reset_mid_way_fails_its_read() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let id = origin.requests()[0];
        let head = base_http::ResponseMetadata::new(Status::OK);
        origin
            .connection
            .respond(id, &head, Some(10), false)
            .unwrap();
        origin
            .connection
            .send_data_exact(id, 4, false, |list, _| {
                list.extend(b"part");
                true
            })
            .unwrap();
        origin.connection.cancel(id, ErrorCode::INTERNAL_ERROR);
        origin.flush();
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let request = Request::new(Method::GET, "/", EmptyBody);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(response.body.length(), Some(10));
        let error = base_http_fixtures::body::collect(&mut response.body, &Cancellation::never())
            .await
            .unwrap_err();
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with INTERNAL_ERROR"),
            "{chain:?}"
        );
    });
    origin.join().unwrap();
}

// A server that grants no credit for request bodies, so that a request's data
// waits for credit until its stream ends otherwise. A request answered first
// shows that the client has applied the server's SETTINGS.
fn creditless() -> base_http2::Options {
    base_http2::Options {
        stream_window_size: 0,
        ..Default::default()
    }
}

#[test]
fn dropping_the_response_cancels_a_write_waiting_for_credit() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        let upload = origin.requests()[1];
        origin.until(|origin| origin.reset(upload).is_some());
        assert_eq!(origin.reset(upload), Some(ErrorCode::CANCEL));
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = client.open(Method::POST, "/upload", &never).await.unwrap();
        let (mut output, response) = request.split();
        let mut data = BufferList::new();
        data.extend(b"waits for credit");
        let error = {
            let mut write = pin!(output.write(&mut data, None, &never));
            assert!(poll_once(write.as_mut()).await.is_none());
            // Dropping the response ends the exchange, cancelling its
            // stream's send, which resets the stream.
            drop(response);
            write.await.unwrap_err()
        };
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        // What the cancelled write did not send is discarded.
        assert!(data.is_empty());
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_stream_reset_during_an_upload_fails_the_call() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // The upload's data waits for credit, which never comes.
        let upload = origin.requests()[1];
        origin.connection.cancel(upload, ErrorCode::INTERNAL_ERROR);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = Request::new(Method::POST, "/upload", BufferedBody::from(b"body"));
        let error = client
            .call(request, &Cancellation::never())
            .await
            .err()
            .unwrap();
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with INTERNAL_ERROR"),
            "{chain:?}"
        );
        // The reset concerns only its stream.
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_failing_interim_observer_fails_the_response_and_resets_its_stream() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let id = origin.requests()[0];
        let hints = ResponseMetadata::new(Status::EARLY_HINTS);
        origin.connection.respond(id, &hints, None, false).unwrap();
        origin.flush();
        origin.until(|origin| origin.reset(id).is_some());
        assert_eq!(origin.reset(id), Some(ErrorCode::CANCEL));
        origin.until(|origin| origin.requests().len() >= 2);
        origin.echo_paths(&origin.requests()[1..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        let mut metadata = RequestMetadata::new(Method::GET);
        metadata.path = Some("/hints".into());
        metadata.content_length = Some(0);
        let observer = |_: ResponseMetadata| {
            std::future::ready(Err::<(), _>(std::io::Error::other("hints refused")))
        };
        let (mut output, response) = client
            .open_request_with_interim(metadata, observer, &never)
            .await
            .unwrap()
            .split();
        output.close_write(None);
        let error = response.await.err().unwrap();
        assert!(matches!(error, Error::Body(_)), "{error:?}");
        assert_eq!(
            crate::support::chain(&error).last().unwrap(),
            "hints refused"
        );
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn closing_a_response_body_resets_its_stream_and_keeps_the_connection() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let id = origin.requests()[0];
        origin.respond_partly(id, 10, b"part");
        origin.until(|origin| origin.reset(id).is_some());
        assert_eq!(origin.reset(id), Some(ErrorCode::CANCEL));
        origin.until(|origin| origin.requests().len() >= 2);
        origin.echo_paths(&origin.requests()[1..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        let request = Request::new(Method::GET, "/partial", EmptyBody);
        let mut response = client.call(request, &never).await.unwrap();
        response.body.close(None);
        // A closed body reads as ended.
        let read = response
            .body
            .read(&mut BufferList::new(), usize::MAX, &never)
            .await
            .unwrap();
        assert!(read.is_end(), "{read:?}");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn closing_the_response_body_cancels_a_write_waiting_for_credit() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // The upload is answered at once, with a body still to come.
        let upload = origin.requests()[1];
        origin.respond_partly(upload, 10, b"part");
        origin.until(|origin| origin.reset(upload).is_some());
        assert_eq!(origin.reset(upload), Some(ErrorCode::CANCEL));
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = client.open(Method::POST, "/upload", &never).await.unwrap();
        let (mut output, response) = request.split();
        let mut response = response.await.unwrap();
        let mut data = BufferList::new();
        data.extend(b"waits for credit");
        let mut write = pin!(output.write(&mut data, None, &never));
        assert!(poll_once(write.as_mut()).await.is_none());
        // Closing the response body abandons the exchange, cancelling its
        // stream's send.
        response.body.close(None);
        let error = write.await.unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn aborting_the_output_cancels_a_response_body_read_waiting_for_data() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        let id = origin.requests()[0];
        // The head declares a body, none of which is sent.
        let head = ResponseMetadata::new(Status::OK);
        origin
            .connection
            .respond(id, &head, Some(10), false)
            .unwrap();
        origin.flush();
        origin.until(|origin| origin.reset(id).is_some());
        assert_eq!(origin.reset(id), Some(ErrorCode::CANCEL));
        origin.until(|origin| origin.requests().len() >= 2);
        origin.echo_paths(&origin.requests()[1..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        let mut metadata = RequestMetadata::new(Method::GET);
        metadata.path = Some("/waiting".into());
        metadata.content_length = Some(0);
        let (mut output, response) = client.open_request(metadata, &never).await.unwrap().split();
        let mut response = response.await.unwrap();
        let mut buffer = BufferList::new();
        let mut read = pin!(response.body.read(&mut buffer, usize::MAX, &never));
        assert!(poll_once(read.as_mut()).await.is_none());
        // Aborting the exchange cancels its stream's input.
        output.abort();
        let error = read.await.unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_connection_the_server_closes_is_retired_and_replaced() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        // The server ends its output without GOAWAY, still reading, so the
        // client's input ends before its output.
        origin.socket.shutdown(Shutdown::Write).unwrap();
        origin.closed();
        Origin::serve_once(&listener);
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/first").await.unwrap(), b"/first");
        while client.pool_stats().total() != 0 {
            yield_now().await;
        }
        assert_eq!(get(client, "/second").await.unwrap(), b"/second");
    });
    origin.join().unwrap();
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
fn a_forced_stop_cancels_an_unanswered_call_and_the_driver_returns_normally() {
    let (requested, request) = mpsc::channel();
    let (address, origin) = peer(move |listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        requested.send(()).unwrap();
        // No response is sent; the forced client closes the connection.
        origin.closed();
    });
    let scheduler = NativeScheduler::new().unwrap();
    let lifetime = Cancellation::new();
    let finished = block_on(async {
        let (client, driver) = Client::new(&scheduler, Endpoint::new(address), options()).unwrap();
        let application = async {
            let never = Cancellation::never();
            let call = client.call(Request::new(Method::GET, "/never", EmptyBody), &never);
            let stopping = async {
                received(&request).await;
                lifetime.cancel();
            };
            let (result, ()) = zip(call, stopping).await;
            let error = result.err().unwrap();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
        };
        // The timeout only bounds a broken test.
        scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(&scheduler, &lifetime), application),
            )
            .await
    });
    block_on(scheduler.shutdown());
    let (result, ()) = finished.expect("the client and its driver did not finish within 15 s");
    // The connection's abrupt close is not a failure of the driver.
    result.unwrap();
    origin.join().unwrap();
}

// A request body that never ends, counting the times it is closed.
struct Endless(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl ReadableBody for Endless {
    type Error = std::convert::Infallible;

    fn close(&mut self, _: Option<Self::Error>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<base_http::body::Read, Self::Error> {
        buffer.extend(b"more");
        Ok(base_http::body::Read::more(4))
    }
}

// Answer `id` in full with `body`, then reset it with `code`, in one write,
// so that the client reads the response and the reset together.
fn answer_and_reset(
    origin: &mut Origin,
    id: base_http2::frame::StreamId,
    body: &[u8],
    code: ErrorCode,
) {
    let head = ResponseMetadata::new(Status::OK);
    origin
        .connection
        .respond(id, &head, Some(body.len() as u64), false)
        .unwrap();
    origin
        .connection
        .send_data_exact(id, body.len(), true, |list, _| {
            list.extend(body);
            true
        })
        .unwrap();
    origin.connection.cancel(id, code);
    origin.flush();
}

// A server that answers the second request in full, while its body waits for
// credit, and stops it with `NO_ERROR`, then answers the rest with their
// paths.
fn answering_and_stopping(listener: std::net::TcpListener) {
    let mut origin = Origin::accept(&listener, creditless());
    origin.until(|origin| !origin.requests().is_empty());
    origin.echo_paths(&origin.requests());
    origin.until(|origin| origin.requests().len() >= 2);
    let upload = origin.requests()[1];
    answer_and_reset(&mut origin, upload, b"answered", ErrorCode::NO_ERROR);
    origin.until(|origin| origin.requests().len() >= 3);
    origin.echo_paths(&origin.requests()[2..]);
    origin.closed();
}

#[test]
fn a_server_that_answers_and_stops_the_request_keeps_its_response() {
    let (address, origin) = peer(answering_and_stopping);
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
        // RFC 9113 §8.1: the client must not discard the response for a
        // reset with `NO_ERROR` after it; the request's output ends instead,
        // closing its source, whose rest is not wanted.
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(response.metadata.status, Status::OK);
        assert_eq!(payload(&mut response.body).await, b"answered");
        // Only the stream ended, so the connection serves the next request,
        // by whose answer the upload has stopped.
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(closes.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_write_the_server_stops_succeeds_and_ends_the_output() {
    let (address, origin) = peer(answering_and_stopping);
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = client.open(Method::POST, "/upload", &never).await.unwrap();
        let (mut output, response) = request.split();
        let mut data = BufferList::new();
        data.extend(b"waits for credit");
        // The write waits for credit until the server stops the request,
        // and then discards what it did not send.
        output.write(&mut data, None, &never).await.unwrap();
        assert!(data.is_empty());
        let error = output.write_all(b"more", &never).await.unwrap_err();
        assert!(matches!(error, Error::Closed), "{error:?}");
        output.flush(&never).await.unwrap();
        output.finish(&never).await.unwrap();
        let mut response = response.await.unwrap();
        assert_eq!(payload(&mut response.body).await, b"answered");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
    });
    origin.join().unwrap();
}

#[test]
fn a_reset_with_no_error_before_the_response_fails_the_call() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // Without a response, `NO_ERROR` stops nothing that was answered:
        // the stream is reset (RFC 9113 §5.4.2, §6.4).
        let upload = origin.requests()[1];
        origin.connection.cancel(upload, ErrorCode::NO_ERROR);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
        let error = client
            .call(request, &Cancellation::never())
            .await
            .err()
            .unwrap();
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with NO_ERROR"),
            "{chain:?}"
        );
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
    });
    origin.join().unwrap();
}

#[test]
fn a_reset_with_no_error_before_the_response_ends_fails_its_body() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // The head arrives, but the reset cuts its body short, which
        // `NO_ERROR` does not make complete.
        let upload = origin.requests()[1];
        origin.respond_partly(upload, 8, b"part");
        origin.connection.cancel(upload, ErrorCode::NO_ERROR);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        let mut buffer = BufferList::new();
        let error = loop {
            match response
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
            {
                Ok(read) => assert!(read.end.is_none(), "the body ended"),
                Err(error) => break error,
            }
        };
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with NO_ERROR"),
            "{chain:?}"
        );
        drop(response);
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
    });
    origin.join().unwrap();
}

#[test]
fn a_reset_with_an_error_after_the_head_keeps_the_response_and_fails_its_body() {
    let (address, origin) = peer(|listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // The head and part of its body arrive with a reset, which fails the
        // upload waiting for credit, and cuts the body short.
        let upload = origin.requests()[1];
        origin.respond_partly(upload, 8, b"part");
        origin.connection.cancel(upload, ErrorCode::CANCEL);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
        // The response that arrived is the call's result, though the reset
        // failed its upload, which closes its source.
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(response.metadata.status, Status::OK);
        // The reset fails the upload, which closes its source, while the
        // response is kept.
        while closes.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            yield_now().await;
        }
        let mut buffer = BufferList::new();
        let error = loop {
            match response
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
            {
                Ok(read) => assert!(read.end.is_none(), "the body ended"),
                Err(error) => break error,
            }
        };
        // The part that arrived before the reset is read.
        assert_eq!(buffer.len(), 4);
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with CANCEL"),
            "{chain:?}"
        );
        drop(response);
        // Only the stream failed: the connection serves the next request.
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(closes.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn a_reset_after_the_call_returned_ends_only_its_upload() {
    let (returned, returning) = mpsc::channel::<()>();
    let (address, origin) = peer(move |listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        let upload = origin.requests()[1];
        origin.respond_partly(upload, 8, b"part");
        // Once the call has returned, its upload waits for credit on the
        // client's driver, where the reset fails it.
        returning.recv().unwrap();
        origin.connection.cancel(upload, ErrorCode::CANCEL);
        origin.flush();
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        returned.send(()).unwrap();
        // The upload's failure closes its source without abandoning the
        // exchange, so the body reports the peer's reset.
        while closes.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            yield_now().await;
        }
        let mut buffer = BufferList::new();
        let error = loop {
            match response
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
            {
                Ok(read) => assert!(read.end.is_none(), "the body ended"),
                Err(error) => break error,
            }
        };
        assert_eq!(buffer.len(), 4);
        let chain = crate::support::chain(&error);
        assert!(
            chain
                .last()
                .unwrap()
                .contains("reset by the peer with CANCEL"),
            "{chain:?}"
        );
        drop(response);
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

// A server that answers the second request whole while its body waits for
// credit, then ends the connection as `end` does, in the same write.
fn answering_then_ending(end: fn(&mut Origin)) -> impl FnOnce(std::net::TcpListener) {
    move |listener| {
        let mut origin = Origin::accept(&listener, creditless());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        let upload = origin.requests()[1];
        let head = ResponseMetadata::new(Status::OK);
        origin
            .connection
            .respond(upload, &head, Some(8), false)
            .unwrap();
        origin
            .connection
            .send_data_exact(upload, 8, true, |list, _| {
                list.extend(b"answered");
                true
            })
            .unwrap();
        end(&mut origin);
    }
}

// Call with a body that waits for credit, which the connection's end fails,
// and read the whole response that arrived before it.
async fn answered_before_the_end(client: &Client<'_>) {
    assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
    let closes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let request = Request::new(Method::POST, "/upload", Endless(closes.clone()));
    let mut response = client.call(request, &Cancellation::never()).await.unwrap();
    while closes.load(std::sync::atomic::Ordering::Relaxed) == 0 {
        yield_now().await;
    }
    assert_eq!(payload(&mut response.body).await, b"answered");
    drop(response);
    while client.pool_stats().total() != 0 {
        yield_now().await;
    }
}

#[test]
fn a_goaway_with_an_error_after_a_whole_response_keeps_it() {
    let (address, origin) = peer(answering_then_ending(|origin| {
        origin.connection.go_away(ErrorCode::INTERNAL_ERROR);
        origin.flush();
        origin.socket.shutdown(Shutdown::Write).unwrap();
        origin.closed();
    }));
    run(address, answered_before_the_end);
    origin.join().unwrap();
}

#[test]
fn a_close_after_a_whole_response_keeps_it() {
    let (address, origin) = peer(answering_then_ending(|origin| {
        origin.flush();
        origin.socket.shutdown(Shutdown::Write).unwrap();
        origin.closed();
    }));
    run(address, answered_before_the_end);
    origin.join().unwrap();
}

/// A body whose read waits until `answered`, registering no waker, then
/// fails.
struct FailsOnceAnswered(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl ReadableBody for FailsOnceAnswered {
    type Error = std::io::Error;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<base_http::body::Read, Self::Error> {
        std::future::poll_fn(|_| {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        Err(std::io::Error::other("the source failed"))
    }
}

#[test]
fn a_source_that_fails_when_the_head_may_have_arrived_fails_the_call() {
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_answered = answered.clone();
    let (address, origin) = peer(move |listener| {
        let mut origin = Origin::accept(&listener, base_http2::Options::default());
        origin.until(|origin| !origin.requests().is_empty());
        origin.echo_paths(&origin.requests());
        origin.until(|origin| origin.requests().len() >= 2);
        // The source may fail from before the head is sent, so that the
        // call fails whether or not the head has arrived when it is next
        // polled; the HTTP/1 suite pins the head arriving first.
        server_answered.store(true, std::sync::atomic::Ordering::SeqCst);
        let upload = origin.requests()[1];
        origin.respond_partly(upload, 8, b"part");
        origin.until(|origin| origin.requests().len() >= 3);
        origin.echo_paths(&origin.requests()[2..]);
        origin.closed();
    });
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = Request::new(Method::POST, "/upload", FailsOnceAnswered(answered.clone()));
        // The source's failure abandons the exchange, so it is the call's
        // result even if the head arrived.
        let error = client
            .call(request, &Cancellation::never())
            .await
            .err()
            .unwrap();
        let chain = crate::support::chain(&error);
        assert!(
            chain.iter().any(|cause| cause == "the source failed"),
            "{chain:?}"
        );
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
    });
    origin.join().unwrap();
}

#[test]
fn a_server_that_stops_the_requests_last_write_keeps_its_response() {
    let (address, origin) = peer(answering_and_stopping);
    run(address, async |client: &Client<'_>| {
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        // The body is read whole, with its end, so the write the server
        // stops is the request's last.
        let request = Request::new(Method::POST, "/upload", BufferedBody::from(b"body"));
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(payload(&mut response.body).await, b"answered");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        assert_eq!(client.pool_stats().total(), 1);
    });
    origin.join().unwrap();
}

#[test]
fn closing_the_output_of_a_request_the_server_stopped_succeeds() {
    let (address, origin) = peer(answering_and_stopping);
    run(address, async |client: &Client<'_>| {
        let never = Cancellation::never();
        assert_eq!(get(client, "/settings").await.unwrap(), b"/settings");
        let request = client.open(Method::POST, "/upload", &never).await.unwrap();
        let (mut output, response) = request.split();
        // The server answers and stops the request before anything is
        // written, so closing the output finds it stopped.
        let mut response = response.await.unwrap();
        assert_eq!(payload(&mut response.body).await, b"answered");
        assert_eq!(get(client, "/next").await.unwrap(), b"/next");
        output.close_write(None);
        output.flush(&never).await.unwrap();
    });
    origin.join().unwrap();
}
