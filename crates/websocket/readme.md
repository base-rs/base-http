# Base HTTP WebSocket

WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over Base HTTP bodies, inspired by Socketry's `protocol-websocket` and `async-websocket`. It is in development and not yet published: so far it provides the `wire` module, the protocol without I/O, and the `session` module, which reads `base-http` bodies into the decoder and writes messages into body buffers, on which the handshake will be built, as the [WebSocket design](https://github.com/base-rs/base-http/blob/main/design/websocket.md) describes.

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

The encoder writes frame headers as `FrameHeader` values of at most 14 bytes, which are `base-http` body data, so sending a frame allocates nothing; `Encoder::message` writes the header of any `Message` or `OwnedMessage`. It continues fragmented messages and checks the rules a sender must keep. `ClosePayload` holds a close frame's code and reason inline. `session::write_message` writes either into a body buffer: an owned message's payload of more than 1 KiB is given without a copy, so that one message sent to many connections costs each a header and a count, and one kept as a server received it is given with the header a server sends it with, written before it in the input as it was found, as one piece, as one an application builds from its own bytes is, copied once with that header when kept, or, for a message made with `OwnedMessage::binary` or `text`, or reassembled with nothing before it in the input, after a block of the header and the payload's first bytes, or all of it, built the first time it is sent and kept with it, which costs neither a copy nor an allocation for each connection; anything else is copied after the header, costing what encoding and copying it directly does.

A fuzz target in `fuzz` compares the decoder with a model of the rules and with tungstenite on arbitrary input, split into arbitrary chunks, read into the input, copied or adopted, and read either way, with text checked or not; run `cargo fuzz run decode corpus/decode seeds/decode -- -dict=decode.dict` there with a nightly toolchain, so that it starts from the seed inputs and the dictionary of the rules' edges. A second target, `hostile`, reads through the session layer from bodies that misbehave as the fuzzer chooses, changing, advancing, clearing or swapping the buffer they are lent, giving rather than reading, or leaking a read, and turns text checking on and off between reads, panicking when text the decoder offers is not UTF-8 or a message kept with `into_owned` changes; run it with `ASAN_OPTIONS=detect_leaks=0 cargo fuzz run hostile corpus/hostile seeds/hostile -- -detect_leaks=0`, since a leaked read leaks by design. Tests check that steady-state decoding and encoding allocate nothing per frame, and [`benchmarks/websocket`](../../benchmarks/websocket/readme.md) measures the codec.

Neither performs I/O nor uses a scheduler, so a session over Base HTTP bodies, a blocking thread or any other I/O model can drive them. Rust 1.92 is the declared minimum. The library denies `unsafe` code, allowing it in one function, which offers text the decoder checked as it arrived, or that was given as text, as `&str` without checking it again.
