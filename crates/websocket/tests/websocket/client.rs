// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Opening a WebSocket with the client's direct path: against Base's own
//! server, a session each way; against a raw server, each response RFC 6455
//! §4.1 requires the client to fail, and one that declines.
#![cfg(feature = "client")]

use std::io::Write as _;

use base_http::{Method, RequestMetadata, Status};
use base_http_client::Endpoint;
use base_http_fixtures::{ClientFixture, RawServer, ServerFixture, native};
use base_http_websocket::{
    Error,
    client::{ConnectError, ConnectOptions, connect},
    wire::{CloseCode, Key, Message},
};
use base_scheduler::Cancellation;

use crate::support::Echoing;

fn request(path: &str) -> RequestMetadata {
    let mut request = RequestMetadata::new(Method::GET);
    request.path = Some(path.into());
    request
}

#[test]
fn a_client_session_echoes_through_bases_server() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        let never = Cancellation::never();
        let mut options = ConnectOptions::default();
        options.protocols = vec!["other".into(), "chat".into()];
        let connected = connect(
            context.client(),
            request("/"),
            context.scheduler(),
            &options,
            &never,
        )
        .await
        .unwrap();
        assert!(format!("{connected:?}").contains("101"));
        assert_eq!(connected.protocol.as_deref(), Some("chat"));
        let mut websocket = connected.websocket;
        for payload in [&b"small"[..], &[7; 70_000][..]] {
            websocket
                .send(&Message::Binary(payload.into()), &never)
                .await
                .unwrap();
            match websocket.read(&never).await.unwrap() {
                Message::Binary(echo) => assert_eq!(echo.as_bytes(), payload),
                other => panic!("{other:?}"),
            }
        }
        websocket
            .close(CloseCode::NORMAL, "", &never)
            .await
            .unwrap();
        assert!(websocket.is_closed());
    });
}

#[test]
fn a_server_that_returns_closes_the_client_session() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        let never = Cancellation::never();
        let connected = connect(
            context.client(),
            request("/return"),
            context.scheduler(),
            &ConnectOptions::default(),
            &never,
        )
        .await
        .unwrap();
        assert_eq!(connected.protocol, None);
        let mut websocket = connected.websocket;
        match websocket.read(&never).await.unwrap() {
            Message::Close(Some(frame)) => assert_eq!(frame.code, CloseCode::NORMAL),
            other => panic!("{other:?}"),
        }
        assert!(matches!(websocket.read(&never).await, Err(Error::Closed)));
    });
}

// A raw server answering one handshake with `fields` after its 101 head,
// `accept` choosing the accept value from the request's key.
fn answering(accept: fn(&Key) -> String, fields: &'static str) -> RawServer {
    RawServer::spawn(move |listener| {
        let mut peer = listener.accept();
        let head = peer.read_head();
        let key = Key::parse(head.get("sec-websocket-key").unwrap().as_bytes()).unwrap();
        assert_eq!(head.get("sec-websocket-version"), Some("13"));
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n{}{fields}\r\n",
            accept(&key)
        );
        let _ = peer.get_mut().write_all(response.as_bytes());
        let _ = peer.read_to_end();
    })
}

// How a raw server answers a key.
type Accept = fn(&Key) -> String;

fn accepted(key: &Key) -> String {
    format!("Sec-WebSocket-Accept: {}\r\n", key.accept().as_str())
}

#[test]
fn invalid_switching_responses_fail_the_open() {
    let cases: [(Accept, &str, &str); 6] = [
        (|_| String::new(), "", "no Sec-WebSocket-Accept"),
        (
            |_| "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n".into(),
            "",
            "Sec-WebSocket-Accept does not match the key",
        ),
        (
            accepted,
            "Sec-WebSocket-Extensions: permessage-deflate\r\n",
            "an extension was selected, and none was offered",
        ),
        (
            accepted,
            "Sec-WebSocket-Protocol: other\r\n",
            "a subprotocol was selected that was not offered",
        ),
        (
            accepted,
            "Sec-WebSocket-Protocol: chat, chat\r\n",
            "more than one subprotocol was selected",
        ),
        (
            accepted,
            "Sec-WebSocket-Protocol: \"chat\"\r\n",
            "Sec-WebSocket-Protocol is not a token",
        ),
    ];
    for (accept, fields, reason) in cases {
        let server = answering(accept, fields);
        native(|scheduler| {
            ClientFixture::new(Endpoint::new(server.address())).run_on(scheduler, async |client| {
                let mut options = ConnectOptions::default();
                options.protocols = vec!["chat".into()];
                let error = connect(
                    client,
                    request("/"),
                    scheduler,
                    &options,
                    &Cancellation::never(),
                )
                .await
                .unwrap_err();
                assert!(
                    matches!(error, ConnectError::Handshake(found) if found == reason),
                    "{error:?}"
                );
                assert!(error.to_string().contains(reason));
                assert!(format!("{error:?}").contains("Handshake"));
                assert!(std::error::Error::source(&error).is_none());
            })
        });
        server.join();
    }
}

#[test]
fn a_declining_response_is_returned_with_its_body() {
    let server = RawServer::spawn(|listener| {
        let mut peer = listener.accept();
        peer.read_head();
        peer.write("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno");
        let _ = peer.read_to_end();
    });
    native(|scheduler| {
        ClientFixture::new(Endpoint::new(server.address())).run_on(scheduler, async |client| {
            let never = Cancellation::never();
            let error = connect(
                client,
                request("/"),
                scheduler,
                &ConnectOptions::default(),
                &never,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("403"));
            assert!(format!("{error:?}").contains("Declined"));
            let ConnectError::Declined(response) = error else {
                panic!("not declined");
            };
            assert_eq!(response.status, Status::FORBIDDEN);
        })
    });
    server.join();
}

#[test]
fn a_failed_request_is_a_client_error() {
    // Nothing listens on port 1, which no test binds and the OS never assigns
    // for port 0; a port bound and released here could be taken by another
    // test's server in the meantime.
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    native(|scheduler| {
        ClientFixture::new(Endpoint::new(address)).run_on(scheduler, async |client| {
            let error = connect(
                client,
                request("/"),
                scheduler,
                &ConnectOptions::default(),
                &Cancellation::never(),
            )
            .await
            .unwrap_err();
            assert!(matches!(error, ConnectError::Client(_)), "{error:?}");
            assert!(std::error::Error::source(&error).is_some());
            assert!(format!("{error:?}").contains("Client"));
            assert_eq!(error.to_string(), "WebSocket request failed");
        })
    });
}

#[test]
fn a_connection_closed_before_the_response_is_a_client_error() {
    let server = RawServer::spawn(|listener| {
        let mut peer = listener.accept();
        peer.read_head();
    });
    native(|scheduler| {
        ClientFixture::new(Endpoint::new(server.address())).run_on(scheduler, async |client| {
            let error = connect(
                client,
                request("/"),
                scheduler,
                &ConnectOptions::default(),
                &Cancellation::never(),
            )
            .await
            .unwrap_err();
            assert!(matches!(error, ConnectError::Client(_)), "{error:?}");
        })
    });
    server.join();
}

#[test]
fn an_offered_subprotocol_must_be_a_token() {
    // Refused before anything is sent: nothing listens on port 1.
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    native(|scheduler| {
        ClientFixture::new(Endpoint::new(address)).run_on(scheduler, async |client| {
            for protocols in [
                vec!["chat".to_owned(), "two words".to_owned()],
                vec![String::new()],
            ] {
                let mut options = ConnectOptions::default();
                options.protocols = protocols;
                let error = connect(
                    client,
                    request("/"),
                    scheduler,
                    &options,
                    &Cancellation::never(),
                )
                .await
                .unwrap_err();
                assert!(
                    matches!(
                        error,
                        ConnectError::Handshake("an offered subprotocol is not a token")
                    ),
                    "{error:?}"
                );
            }
        })
    });
}
