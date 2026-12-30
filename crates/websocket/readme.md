# Base HTTP WebSocket

WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over Base HTTP bodies, inspired by Socketry's `protocol-websocket` and `async-websocket`. A server accepts a WebSocket in its handler, with `server::accept`, and returns the session as the switching response's body; a client opens one with `client::connect`, behind the `client` feature. Either way the session, a `WebSocket`, reads and sends messages, closes with the closing handshake within a timeout, keeps the connection alive with pings, and can run full duplex, its reader and sender in one task. Under them, the `wire` module is the protocol without I/O, and the `session` module reads Base HTTP bodies into its decoder, as the [WebSocket design](https://github.com/base-rs/base-http/blob/main/design/websocket.md) describes. Only version 13 of the protocol, RFC 6455's, is spoken; permessage-deflate is not yet supported, and opening a WebSocket through a client `Handler`, so that client middleware sees the handshake, comes in a later release.

## Accepting a WebSocket

`accept` tells a handshake from an ordinary request, and checks it: the version, the key, the subprotocols offered and the `Origin`, which by default, when present, must name the request's own host and port. An accepted handshake is answered with `respond`, whose response body is the session: the server writes the switching response, then hands the body the connection, and the `Application` runs over it until it returns, when the session closes with 1000, or fails, when it closes with 1011.

```rust
use base_http::{
    Request, Response, Status,
    body::{EmptyBody, ReadableBody, WritableBody},
};
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, Session, accept},
    wire::Message,
};
use base_scheduler::{Cancellation, Clock};

/// Sends every text and binary message back.
struct Echo;

impl Application for Echo {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        loop {
            match websocket.read(cancellation).await? {
                message @ (Message::Text(_) | Message::Binary(_)) => {
                    // Kept past the next read, which reuses the input.
                    let owned = message.into_owned();
                    websocket.send(&owned, cancellation).await?;
                }
                Message::Close(_) => return Ok(()),
                _ => {}
            }
        }
    }
}

/// In a handler: the session for a handshake, or the response that declines
/// one, or the request back when it is not one.
fn handle<B: ReadableBody>(
    request: Request<B>,
    options: &AcceptOptions,
) -> Result<Response<Session<B, Echo>>, Result<Response<EmptyBody>, Request<B>>> {
    match accept(request, options) {
        Accepted::Upgrade(upgrade) => Ok(upgrade.respond(Echo)),
        Accepted::Declined(response) => Err(Ok(response)),
        Accepted::Ordinary(request) => Err(Err(request)),
    }
}
# let _ = (handle::<EmptyBody>, Status::OK);
```

[`examples/echo.rs`](https://github.com/base-rs/base-http/blob/main/crates/websocket/examples/echo.rs) is a whole server, with a handler whose body is the session or an empty body.

## Opening a WebSocket

With the `client` feature, `connect` sends the handshake through a base-http-client `Client`'s direct path and checks the server's answer, and the session's input and output are the response's body and the request's writer:

```rust
# #[cfg(feature = "client")]
# mod example {
use base_http::{Method, RequestMetadata};
use base_http_client::Client;
use base_http_websocket::{
    client::{ConnectError, ConnectOptions, connect},
    wire::Message,
};
use base_scheduler::{Cancellation, Clock};

async fn hello<C: Clock>(
    client: &Client<'_>,
    clock: &C,
    cancellation: &Cancellation,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut request = RequestMetadata::new(Method::GET);
    request.path = Some("/chat".into());
    let mut options = ConnectOptions::default();
    options.protocols = vec!["chat".to_owned()];
    let connected = match connect(client, request, clock, &options, cancellation).await {
        Ok(connected) => connected,
        // The server answered without switching.
        Err(ConnectError::Declined(response)) => {
            return Err(format!("declined with {}", response.status).into());
        }
        Err(error) => return Err(error.to_string().into()),
    };
    let mut websocket = connected.websocket;
    websocket.send(&Message::Text("hello".into()), cancellation).await?;
    let reply = websocket.read(cancellation).await?.into_owned();
    println!("{:?}", reply.as_message());
    websocket.close(base_http_websocket::wire::CloseCode::NORMAL, "", cancellation).await?;
    Ok(())
}
# }
```

## The codec


The `wire` module frames bytes without knowing where they come from. A client encodes and masks a message, and a server decodes it:

```rust
use base_http_websocket::wire::{Decoder, Encoder, Message, MessageKind, ProtocolError, Role, apply_mask};

// A client masks every frame, with a new random key each time.
let key = [0x37, 0xfa, 0x21, 0x3d];
let mut encoder = Encoder::new(Role::Client);
let mut payload = b"Hello".to_vec();
let header = encoder.data(MessageKind::Text, true, payload.len(), Some(key));
apply_mask(&mut payload, key, 0);

// The bytes as the server receives them, in any number of chunks.
let mut received = header.as_ref().to_vec();
received.extend(payload);

let mut decoder = Decoder::new(Role::Server);
// Read into the decoder's input, as a session reads its body; `extend`
// copies borrowed bytes into it, and `adopt` takes an owned vector.
let mut input = decoder.input();
let spare = input.spare_up_to(received.len());
spare.copy_from_slice(&received);
input.filled(received.len());
assert!(decoder.decode_message()?);
assert_eq!(decoder.message(), Some(Message::Text("Hello".into())));
// Kept beyond the next read: shared without a copy when large, copied
// when small.
let kept = decoder.message().unwrap().into_owned();
assert_eq!(kept, Message::Text("Hello".into()));
// Nothing more until more input arrives.
assert!(!decoder.decode_message()?);
# Ok::<(), ProtocolError>(())
```

The decoder's input is a base-buffer `StreamBuffer` of its own, which is the one way it is fed, through `input()`, which hands it out only to be added to: a session reads what it receives into it, with `session::read` for a Base HTTP body, which is safe to drop while it waits, copies borrowed bytes into it with `extend`, or gives it an owned `Vec<u8>` with `adopt`, which becomes the input itself, without a copy, when nothing is unread. It unmasks payload in place there:

- `decode_message` finds whole messages and control frames, which `message` borrows until the next call to decode. A message in one frame is borrowed where it arrived, the input growing in steps of at most 256 KiB while a large one arrives; a fragmented one is assembled in place; both up to a limit of 16 MiB by default.
- `decode_event` finds pieces of messages as they arrive, which `event` borrows, so a message larger than any buffer streams through without being held whole.
- `decode_messages` offers every whole message and control frame the input holds to a closure, each borrowed for its call, in one pass over the input; the closure returns `ControlFlow`, and stopping leaves the message it stopped at found, for `message`.
- `next_message` and `next_event` decode and borrow in one call.

A `Message` is borrowed, `Copy` and without a destructor, so reading one costs what reading a slice does: a data message's payload is `Bytes`, read as `&[u8]`, or `Text`, read as `&str`, both `Copy`, and a ping's, a pong's and a close frame's reason are `&[u8]` and `&str`. A message needed for longer than the decode loop that found it is kept with `Message::into_owned`, wherever it is held, after `decode_message` or inside `decode_messages`' closure, as an `OwnedMessage`: a large payload, at least 512 bytes and half of the input's storage, is shared where it arrived, without a copy, the input never writing it again while it is shared, and a smaller one is copied; `OwnedMessage::binary` and `OwnedMessage::text` make one from the application's own buffer, adopting a payload of at least 512 bytes without a copy; checked text stays checked. An `OwnedMessage` is `Send`, cloned by sharing its payload again, and read as the `Message` it holds, with `as_message`.

Text is checked as UTF-8 as each piece arrives, unmasked and checked in one pass; nothing outside the decoder can change it, since `input()` only adds to the input and `session::read` lends a body only the input's spare room; it is not checked again when it is returned as `&str`, unless `with_text_validation(false)` leaves it to the application, which then sees it only as bytes, `UncheckedText`, and must fail the connection with 1007 on text that is not UTF-8. A violation of the protocol, including text that is not UTF-8 and a message over the limit, fails the decoder with a `ProtocolError` carrying the close code with which to fail the connection, and every later call returns it again. After the peer's close frame, the decoder reads nothing more.

The encoder writes frame headers as `FrameHeader` values of at most 14 bytes, which are `base-http` body data, so sending a frame allocates nothing; `Encoder::message` writes the header of any `Message` or `OwnedMessage`. It continues fragmented messages and checks the rules a sender must keep. `ClosePayload` holds a close frame's code and reason inline. `session::write_message` writes either into a body buffer: an owned message's payload of more than 1 KiB, kept with `into_owned` or made with `OwnedMessage::binary` or `text`, is given without a copy after its header, which the buffer keeps in front of it as its own data, so that one message sent to many connections costs each a header written and a count, and neither a copy nor an allocation; anything else is copied after the header, costing what encoding and copying it directly does.

A fuzz target in `fuzz` compares the decoder with a model of the rules and with tungstenite on arbitrary input, split into arbitrary chunks, read into the input, copied or adopted, and read either way, with text checked or not; run `cargo fuzz run decode corpus/decode seeds/decode -- -dict=decode.dict` there with a nightly toolchain, so that it starts from the seed inputs and the dictionary of the rules' edges. A second target, `hostile`, reads through the session layer from bodies that misbehave as the fuzzer chooses, changing, advancing, clearing or swapping the buffer they are lent, giving rather than reading, or leaking a read, and turns text checking on and off between reads, panicking when text the decoder offers is not UTF-8 or a message kept with `into_owned` changes; run it with `ASAN_OPTIONS=detect_leaks=0 cargo fuzz run hostile corpus/hostile seeds/hostile -- -detect_leaks=0`, since a leaked read leaks by design. Tests check that steady-state decoding and encoding allocate nothing per frame, and [`benchmarks/websocket`](https://github.com/base-rs/base-http/blob/main/benchmarks/websocket/readme.md) measures the codec.

Neither performs I/O nor uses a scheduler, so a session over Base HTTP bodies, a blocking thread or any other I/O model can drive them. Rust 1.92 is the declared minimum. The library denies `unsafe` code, allowing it in one function, which offers text the decoder checked as it arrived, or that was given as text, as `&str` without checking it again.

## See Also

- [`base-http-websocket-conformance`](https://docs.rs/base-http-websocket-conformance) is the WebSocket conformance suite this crate's tests run against its server and client.
- [`base-http`](https://docs.rs/base-http) defines the bodies a session reads and writes.
- [`base-http-server`](https://docs.rs/base-http-server) serves the switching response whose body is the session.
- [`base-http-client`](https://docs.rs/base-http-client)'s `Client` makes the handshake's request for `client::connect`, behind the `client` feature.
