// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Tunnels opened on the direct path: an upgrade naming its protocol and a
//! CONNECT, each sent without a body, written raw once the response has
//! switched and read raw from the response body, and the connection retired
//! after; a tunnel refused is an ordinary response; a tunnel with a body is
//! refused before it is sent.
use super::{accept, chain, head, payload, peer, remainder, run};
use base_http::{
    Method, Protocol, RequestMetadata, Status,
    body::{BufferList, ReadableBody},
};
use base_http_client::Error;
use base_scheduler::Cancellation;
use std::io::{Read, Write};

fn upgrade() -> RequestMetadata {
    let mut metadata = RequestMetadata::new(Method::GET);
    metadata.path = Some("/chat".into());
    metadata.protocol = Some(Protocol::new("websocket").unwrap());
    metadata
}

// Read from `body` until `size` bytes have arrived.
async fn read_exactly(body: &mut impl ReadableBody, size: usize) -> Vec<u8> {
    let mut buffer = BufferList::new();
    while buffer.len() < size {
        let read = body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .map_err(|_| ())
            .unwrap();
        assert!(
            !read.is_end() || buffer.len() >= size,
            "the tunnel ended early"
        );
    }
    buffer.make_contiguous().to_vec()
}

#[test]
fn an_upgrade_tunnel_is_written_and_read_raw_and_retired() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        let head = head(&mut stream);
        assert!(head.starts_with("GET /chat HTTP/1.1\r\n"), "{head}");
        assert!(head.contains("Upgrade: websocket\r\n"), "{head}");
        assert!(head.contains("Connection: upgrade\r\n"), "{head}");
        assert!(!head.contains("Transfer-Encoding"), "{head}");
        assert!(!head.contains("Content-Length"), "{head}");
        stream
            .get_mut()
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\nhello",
            )
            .unwrap();
        let mut world = [0; 5];
        stream.read_exact(&mut world).unwrap();
        assert_eq!(&world, b"world");
        stream
            .get_mut()
            .shutdown(std::net::Shutdown::Write)
            .unwrap();
        // The client ends its side once it has ended its output.
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async |client| {
        let never = Cancellation::never();
        let request = client.open_request(upgrade(), &never).await.unwrap();
        let (mut writer, response) = request.split();
        let mut response = response.await.unwrap();
        assert_eq!(response.status, Status::SWITCHING_PROTOCOLS);
        assert_eq!(
            response.protocol.as_ref().map(Protocol::as_str),
            Some("websocket")
        );
        assert_eq!(read_exactly(&mut response.body, 5).await, b"hello");
        writer.write_all(b"world", &never).await.unwrap();
        // The peer's end ends the tunnel's input.
        assert!(payload(&mut response.body).await.is_empty());
        writer.finish(&never).await.unwrap();
        drop(response);
        // The connection is not reused.
        assert_eq!(client.pool_stats().available, 0);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_connect_tunnel_is_written_and_read_raw() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        let head = head(&mut stream);
        assert!(
            head.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"),
            "{head}"
        );
        assert!(!head.contains("Transfer-Encoding"), "{head}");
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        let mut ping = [0; 4];
        stream.read_exact(&mut ping).unwrap();
        assert_eq!(&ping, b"ping");
        stream.get_mut().write_all(b"pong").unwrap();
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async |client| {
        let never = Cancellation::never();
        let mut metadata = RequestMetadata::new(Method::CONNECT);
        metadata.authority = Some("example.com:443".into());
        let request = client.open_request(metadata, &never).await.unwrap();
        let (mut writer, response) = request.split();
        let mut response = response.await.unwrap();
        assert_eq!(response.status, Status::OK);
        writer.write_all(b"ping", &never).await.unwrap();
        assert_eq!(read_exactly(&mut response.body, 4).await, b"pong");
        writer.finish(&never).await.unwrap();
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_refused_tunnel_is_an_ordinary_response_and_retires_its_connection() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno")
            .unwrap();
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async |client| {
        let never = Cancellation::never();
        let request = client.open_request(upgrade(), &never).await.unwrap();
        let (mut writer, response) = request.split();
        let mut response = response.await.unwrap();
        assert_eq!(response.status, Status::FORBIDDEN);
        assert_eq!(payload(&mut response.body).await, b"no");
        // The declined tunnel's bytes are refused, and the peer reads
        // nothing more; its output still ends.
        assert!(matches!(
            writer.write_all(b"late", &never).await,
            Err(Error::Unsupported(
                "writing a tunnel whose switch was declined"
            ))
        ));
        writer.finish(&never).await.unwrap();
        assert_eq!(client.pool_stats().available, 0);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_tunnel_refused_by_a_closing_response_still_refuses_its_writes() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream
            .get_mut()
            .write_all(
                b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 2\r\n\r\nno",
            )
            .unwrap();
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async |client| {
        let never = Cancellation::never();
        let request = client.open_request(upgrade(), &never).await.unwrap();
        let (mut writer, response) = request.split();
        let mut response = response.await.unwrap();
        assert_eq!(response.status, Status::FORBIDDEN);
        assert_eq!(payload(&mut response.body).await, b"no");
        // A tunnel's request has no rest for the close to decline, so its
        // writes are refused as the switch's, not discarded.
        assert!(matches!(
            writer.write_all(b"late", &never).await,
            Err(Error::Unsupported(
                "writing a tunnel whose switch was declined"
            ))
        ));
        assert!(matches!(
            writer.write_all(b"later", &never).await,
            Err(Error::Unsupported(
                "writing a tunnel whose switch was declined"
            ))
        ));
        writer.finish(&never).await.unwrap();
        assert_eq!(client.pool_stats().available, 0);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_write_before_the_switch_is_refused_and_sends_nothing() {
    let (refused, answer) = std::sync::mpsc::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // Answer only once the client's early write has been refused.
        answer.recv().unwrap();
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
            .unwrap();
        // The first bytes after the head are those written after the switch.
        let mut ping = [0; 4];
        stream.read_exact(&mut ping).unwrap();
        assert_eq!(&ping, b"ping");
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async move |client| {
        let never = Cancellation::never();
        let request = client.open_request(upgrade(), &never).await.unwrap();
        let (mut writer, response) = request.split();
        let mut early = BufferList::from(b"early".to_vec());
        assert!(matches!(
            writer.write(&mut early, None, &never).await,
            Err(Error::Unsupported(
                "writing a tunnel before its response has switched"
            ))
        ));
        // Nothing was taken from the buffer.
        assert_eq!(early.len(), 5);
        refused.send(()).unwrap();
        let response = response.await.unwrap();
        assert_eq!(response.status, Status::SWITCHING_PROTOCOLS);
        writer.write_all(b"ping", &never).await.unwrap();
        writer.finish(&never).await.unwrap();
        drop(response);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_tunnel_with_a_body_is_refused() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(remainder(&mut stream).is_empty());
    });
    run(address, async |client| {
        let never = Cancellation::never();
        let mut metadata = upgrade();
        metadata.content_length = Some(3);
        let error = client.open_request(metadata, &never).await.err().unwrap();
        assert_eq!(
            chain(&error),
            ["invalid HTTP/1 message: a tunnel request has no body"]
        );
        client.begin_close();
    });
    peer.join().unwrap();
}
