// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sessions over Base's own server and client in each of the fixtures'
//! placements: the server's connections run in place, as tasks of a scope,
//! and spawned onto a scheduler's workers. In each, a client sends 8 MiB
//! through a duplex run while reading the server's duplex echo of it.
#![cfg(feature = "client")]

use base_http::{Method, RequestMetadata};
use base_http_fixtures::{Context, ServerFixture};
use base_http_websocket::{
    Error,
    client::{ConnectOptions, connect},
    wire::{CloseCode, Message},
};
use base_scheduler::Cancellation;
use base_scheduler_native::NativeScheduler;
use futures_lite::future::zip;

use crate::support::Echoing;

const TOTAL: usize = 8 << 20;
const SIZE: usize = 64 << 10;

async fn exchange(context: &Context<'_, NativeScheduler, Echoing>) {
    let never = Cancellation::never();
    let mut request = RequestMetadata::new(Method::GET);
    request.path = Some("/duplex".into());
    let connected = connect(
        context.client(),
        request,
        context.scheduler(),
        &ConnectOptions::default(),
        &never,
    )
    .await
    .unwrap();
    let mut websocket = connected.websocket;
    let received = websocket
        .duplex(
            async |reader, sender| {
                let sending = async {
                    let payload: Vec<u8> = (0..SIZE).map(|index| index as u8).collect();
                    for _ in 0..TOTAL / SIZE {
                        sender
                            .write(&Message::Binary((&payload[..]).into()), &never)
                            .await?;
                    }
                    sender.close(CloseCode::NORMAL, "", &never).await
                };
                let reading = async {
                    let mut received = 0;
                    loop {
                        match reader.read(&never).await? {
                            Message::Binary(payload) => {
                                let payload = payload.as_bytes();
                                assert_eq!(payload.len(), SIZE);
                                assert!(
                                    payload
                                        .iter()
                                        .enumerate()
                                        .all(|(index, &byte)| byte == index as u8)
                                );
                                received += payload.len();
                            }
                            Message::Close(_) => return Ok::<_, Error>(received),
                            other => panic!("{other:?}"),
                        }
                    }
                };
                let (sent, received) = zip(sending, reading).await;
                sent?;
                received
            },
            &never,
        )
        .await
        .unwrap();
    assert_eq!(received, TOTAL);
    assert!(websocket.is_closed());
}

#[test]
fn in_place() {
    ServerFixture::new().handler(Echoing).run(exchange);
}

#[test]
fn scoped() {
    ServerFixture::new().handler(Echoing).run_in_scope(exchange);
}

#[test]
fn spawned() {
    ServerFixture::new().handler(Echoing).run_spawned(exchange);
}
