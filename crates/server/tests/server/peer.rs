// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Handlers observe the connection a request arrived on through their context.

use base_http::{
    InterimRelay, Request, Response, ResponseMetadata, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Handler, HandlerContext, ServerContext};
use base_scheduler::Cancellation;
use std::{
    io::{self, Write},
    sync::Arc,
};

use super::support::*;

struct Reporting;
impl<'h> Handler<'h, ServerContext> for Reporting {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        context: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        // A handler may change its whole context, or finish its interim
        // responses; the next exchange on the connection must not see either.
        match request.path.as_deref() {
            Some("/replace") => {
                let other = InterimRelay::new();
                *context = ServerContext::new(Arc::default(), other.sender());
            }
            Some("/swap") => {
                let other = InterimRelay::new();
                let mut own = ServerContext::new(Arc::default(), other.sender());
                std::mem::swap(context, &mut own);
            }
            Some("/finish") => context.interim().finish(),
            Some("/hints") => context
                .interim()
                .send_interim_response(ResponseMetadata::new(Status::EARLY_HINTS), cancellation)
                .await
                .map_err(io::Error::other)?,
            _ => {}
        }
        let peer = context.peer();
        let mut response = Response::new(Status::OK, BufferedBody::default());
        for (name, value) in [
            ("x-peer", peer.address().map(|address| address.to_string())),
            (
                "x-local",
                peer.local_address().map(|address| address.to_string()),
            ),
            ("x-encrypted", Some(peer.is_encrypted().to_string())),
            ("x-early-data", Some(peer.is_early_data().to_string())),
        ] {
            response
                .fields
                .add(name, value.unwrap_or_default().as_str())
                .unwrap();
        }
        Ok(response)
    }
}

#[test]
fn handlers_observe_the_peer_and_local_addresses_of_their_connection() {
    let (served, (expected, response)) = connection(Reporting, |mut peer, _| {
        let socket = peer.get_ref();
        let expected = (socket.local_addr().unwrap(), socket.peer_addr().unwrap());
        peer.get_mut()
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .unwrap();
        (expected, head(&mut peer))
    });
    assert_eq!(served.unwrap(), 1);
    assert_eq!(response.status, 200);
    let (address, local) = expected;
    assert_eq!(response.get("x-peer"), Some(address.to_string().as_str()));
    assert_eq!(response.get("x-local"), Some(local.to_string().as_str()));
    assert_eq!(response.get("x-encrypted"), Some("false"));
    assert_eq!(response.get("x-early-data"), Some("false"));
}

#[test]
fn a_later_request_sees_its_own_context_whatever_an_earlier_one_did_to_it() {
    let (served, ()) = connection(Reporting, |mut peer, _| {
        let address = peer.get_ref().local_addr().unwrap().to_string();
        for path in ["/replace", "/swap", "/finish"] {
            let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
            peer.get_mut().write_all(request.as_bytes()).unwrap();
            let changed = head(&mut peer);
            assert_eq!(changed.status, 200);
            body(&mut peer, &changed);
            // The next request on the same connection reuses the context.
            peer.get_mut()
                .write_all(b"GET /hints HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            assert_eq!(head(&mut peer).status, 103, "after {path}");
            let next = head(&mut peer);
            assert_eq!(next.status, 200);
            assert_eq!(next.get("x-peer"), Some(address.as_str()), "after {path}");
            body(&mut peer, &next);
        }
    });
    assert_eq!(served.unwrap(), 6);
}
