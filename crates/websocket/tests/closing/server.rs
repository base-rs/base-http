// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How a session over Base's own server ends once its application returns or fails, bounded by the wall clock.

use std::io::{Read as _, Write as _};

use base_http_fixtures::ServerFixture;
use base_http_websocket::wire::CloseCode;

use crate::support::{Echoing, open};

#[test]
fn an_application_that_returns_closes_with_1000_and_one_that_fails_with_1011() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        for (path, code) in [
            ("/return", CloseCode::NORMAL),
            ("/fail", CloseCode::INTERNAL_ERROR),
        ] {
            context
                .raw(move |mut peer| {
                    open(&mut peer, path);
                    let mut close = [0; 4];
                    peer.read_exact(&mut close).unwrap();
                    assert_eq!(close[0], 0x88);
                    assert_eq!(u16::from_be_bytes([close[2], close[3]]), code.get());
                    let mut reason = vec![0; usize::from(close[1]) - 2];
                    peer.read_exact(&mut reason).unwrap();
                    // Answered, the server ends the connection; after a
                    // failure, once the peer ends its input too, lingering
                    // for a peer that may still be sending.
                    peer.get_mut()
                        .write_all(&[0x88, 0x82, 0, 0, 0, 0, close[2], close[3]])
                        .ok();
                    let started = std::time::Instant::now();
                    if code == CloseCode::INTERNAL_ERROR {
                        peer.get_mut().shutdown(std::net::Shutdown::Write).unwrap();
                    }
                    let mut rest = Vec::new();
                    let _ = peer.get_mut().read_to_end(&mut rest);
                    assert!(rest.is_empty());
                    let waited = started.elapsed();
                    assert!(waited < std::time::Duration::from_millis(250), "{waited:?}");
                })
                .await;
        }
    });
}

#[test]
fn an_application_that_returns_after_its_close_leaves_the_handshake_to_the_session() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        for answers in [true, false] {
            context
                .raw(move |mut peer| {
                    open(&mut peer, "/abandon");
                    let mut close = [0; 4];
                    peer.read_exact(&mut close).unwrap();
                    assert_eq!(close, [0x88, 2, 0x03, 0xe9]);
                    // The session waits for the answer, within its close
                    // timeout, then ends the connection.
                    if answers {
                        peer.write([0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe9]);
                    }
                    let started = std::time::Instant::now();
                    let mut rest = Vec::new();
                    let _ = peer.get_mut().read_to_end(&mut rest);
                    assert!(rest.is_empty());
                    let waited = started.elapsed();
                    if answers {
                        assert!(waited < std::time::Duration::from_millis(250), "{waited:?}");
                    } else {
                        assert!(
                            waited >= std::time::Duration::from_millis(250),
                            "{waited:?}"
                        );
                    }
                })
                .await;
        }
    });
}
