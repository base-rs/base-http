# Base HTTP WebSocket

WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over Base HTTP bodies, inspired by Socketry's `protocol-websocket` and `async-websocket`. It is in development and not yet published: so far it provides the `wire` module, the protocol without I/O, on which the handshake and sessions over `base-http` bodies will be built, as the [WebSocket design](https://github.com/base-rs/base-http/blob/main/design/websocket.md) describes.

## Usage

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
decoder.push(received);
assert_eq!(decoder.next_message()?, Some(Message::Text("Hello")));
// `None` until the next chunk is pushed.
assert_eq!(decoder.next_message()?, None);
# Ok::<(), ProtocolError>(())
```

The decoder is given each received chunk, owned, and unmasks it in place:

- `next_message` returns whole messages and control frames. A message that arrived as one frame within one chunk is borrowed from the chunk; any other is assembled in a buffer the decoder reuses, up to a limit of 16 MiB by default.
- `next_event` returns pieces of messages as they arrive, borrowed from the chunk, so a message larger than any buffer streams through without being held whole.

Text is checked as UTF-8 as each piece arrives. A violation of the protocol, including text that is not UTF-8 and a message over the limit, fails the decoder with a `ProtocolError` carrying the close code with which to fail the connection, and every later call returns it again. After the peer's close frame, the decoder reads nothing more.

The encoder writes frame headers as `FrameHeader` values of at most 14 bytes, which are `base-http` body data, so sending a frame allocates nothing. It continues fragmented messages and checks the rules a sender must keep. `ClosePayload` holds a close frame's code and reason inline.

A fuzz target in `fuzz` compares the decoder with tungstenite on arbitrary input, split into arbitrary chunks and read either way; run `cargo fuzz run decode corpus/decode seeds/decode -- -dict=decode.dict` there with a nightly toolchain, so that it starts from the seed inputs and the dictionary of the rules' edges. Tests check that steady-state decoding and encoding allocate nothing, and [`benchmarks/websocket`](../../benchmarks/websocket/readme.md) measures the codec.

Neither performs I/O nor uses a scheduler, so a session over Base HTTP bodies, a blocking thread or any other I/O model can drive them. Rust 1.92 is the declared minimum, and the crate forbids `unsafe` code.
