# WebSocket

Proposed 2026-11-22 and accepted by the user on 2026-12-05; implementation began on 2026-12-08 with the codec. The user decided its nine [open questions](#open-questions) between 2026-11-24 and 2026-12-05. It adds WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over HTTP/1 `Upgrade`, and over extended CONNECT on HTTP/2 ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html)) and HTTP/3 ([RFC 9220](https://www.rfc-editor.org/rfc/rfc9220.html)), on top of the [protocol switching](protocol-switching.md) the codecs already plan, the [shared request interface](middleware.md#shared-request-interface) and the [body model](proposal.md#5-streaming-body-contract). The [proposal](proposal.md#2-scope-and-boundaries) lists WebSocket as a separate follow-up, and the [roadmap](roadmap.md) lists it as milestone WS, as [roadmap placement](#roadmap-placement) proposed.

In plain terms: once the handshake has switched an exchange, Base already treats it as two byte streams, the request body carrying what the peer sends and the response body carrying what this side sends, as the server's [upgrade test](../crates/server/tests/server/end_to_end.rs) shows with a handler that echoes one into the other. A WebSocket is a codec over those two bodies, turning bytes into messages and back. This is the same layering as Ruby's: `protocol-websocket` frames a stream without knowing where it came from, and `async-websocket` gets that stream from Async::HTTP's hijacked response or HTTP/2 stream. Here the stream is a pair of bodies, so the same WebSocket code runs over every HTTP version, scoped or spawned, without a detached socket; over HTTP/1 the server hands a session the connection's input itself in place of the request body, as [server sessions](#sessions) describe.

## Summary

- One new crate in this workspace, `base-http-websocket`: its `wire` module is a sans-IO codec, performing no I/O and using no scheduler, and the rest of the crate is the handshake and sessions over `base-http` bodies. No existing crate depends on it.
- The decoder takes ownership of received chunks, unmasks payload in place, and hands out payload borrowed from those chunks; it allocates nothing per frame and copies only to reassemble a message that spans chunks or fragments.
- The encoder writes frame headers without allocating, moves owned payloads to the transport, and masks a client's owned payload in place.
- Text is validated as UTF-8 incrementally, failing at the first invalid byte; close codes, control-frame rules, masking direction and message size limits are enforced.
- A server accepts a WebSocket through the shared `Handler` with one call that returns either a 101 response, a declining response, or the request back; the codecs map the 101 to 200 over HTTP/2 and HTTP/3 as [protocol switching](protocol-switching.md#requirement) requires.
- The server's session runs inside its response body, as Async::HTTP's hijack body runs the `async-websocket` block in the connection's fiber, so it needs no task and runs where the connection runs.
- A client opens a WebSocket through `base-http-client`'s direct path, so it writes frames from its own task with no queue.
- One `WebSocket` type reads messages, writes messages and answers pings; for full duplex it runs as `Live`'s page does, a writer owning the output and draining a bounded queue, a keepalive and a reader joined in one task. A server session is a [streamable](duplex.md#streamable-switched-exchanges) response body that the connection drives after the switch.
- Every operation takes a `Cancellation`; the closing handshake has a timeout; keepalive pings are optional.
- permessage-deflate is a `deflate` feature, on by default, asking for 12-bit windows and accepting every size RFC 7692 allows, with decompressed size bounded.
- Evidence: unit tests and fuzzing of the codec, Autobahn's fuzzingclient and fuzzingserver against both sides, independent peers on each version, the load balancer's echo scenarios, and an echo benchmark.
- Its client needs `base-http-client`'s tunnels, which `open_request` opens over HTTP/1; over HTTP/2 the client doesn't open them yet, and HTTP/3 needs M9.

## Reference implementations and their defects

This section is background for the requirements that follow and states no requirement of its own.

The Ruby gems are the model for the layering and the handshake flow. References are to upstream main on 2026-11-22: [protocol-websocket `a8c595d`](https://github.com/socketry/protocol-websocket/tree/a8c595daf07474e0e8eaf9aa12c260c6eea60348) and [async-websocket `6fac40a`](https://github.com/socketry/async-websocket/tree/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c), both of 2026-10-24.

The following carry over:

- The split between a framing layer that knows nothing of HTTP and an integration that performs the handshake.
- `Protocol::WebSocket::Connection`'s shape: one object that reads and writes messages, answers pings and runs the closing handshake.
- [`Adapters::HTTP.open`](https://github.com/socketry/async-websocket/blob/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c/lib/async/websocket/adapters/http.rb#L22-L55), which recognises a WebSocket request by its protocol and returns a response whose body runs the application's block once the switch is written.
- The client choosing `Upgrade` or extended CONNECT by connection, in [`Request#call`](https://github.com/socketry/async-websocket/blob/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c/lib/async/websocket/request.rb#L42-L50). Here the codecs make that choice, as [protocol switching](protocol-switching.md#requirement) decided.
- Running Autobahn's cases in CI, as protocol-websocket's `autobahn-server-tests.yaml` workflow does with the fuzzingclient. Here CI runs them in process, through `base-http-websocket-conformance`, as the [requirement](#conformance-interoperability-and-performance-evidence) below explains.

The following must not carry over:

| Reviewed behavior | Source | Upstream status |
| --- | --- | --- |
| A received frame's mask bit is never checked against the receiver's role, so a server accepts unmasked client frames and a client accepts masked server frames, which [RFC 6455 §5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.1) requires to fail the connection. | [`framer.rb#L53-L120`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/framer.rb#L53-L120) | Present. |
| The default frame limit is 2^63 bytes, and fragments accumulate with no message limit. | [`framer.rb#L29`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/framer.rb#L29), [`connection.rb#L151-L175`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/connection.rb#L151-L175) | Present. |
| Text is checked for UTF-8 only after the whole message is assembled, so invalid text in an early fragment is reported after the last one, rather than failing fast, which Autobahn's case 6.4 checks. | [`text_frame.rb#L26`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/text_frame.rb#L26) | Present. |
| Each payload is read into a new string and unmasking duplicates it, so a masked frame is copied twice; fragmented messages are joined, a third copy. | [`framer.rb#L110`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/framer.rb#L110), [`frame.rb#L116`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/frame.rb#L116) | Single-frame messages are no longer joined; otherwise present. |
| permessage-deflate inflates a whole message with no bound on its output, so a small compressed message can expand without limit. | [`inflate.rb#L78-L85`](https://github.com/socketry/protocol-websocket/blob/a8c595daf07474e0e8eaf9aa12c260c6eea60348/lib/protocol/websocket/extension/compression/inflate.rb#L78-L85) | Present. |
| The server accepts any `Sec-WebSocket-Version`, any method and any key, and answers 400 only when the key is absent. | [`upgrade_response.rb#L20-L31`](https://github.com/socketry/async-websocket/blob/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c/lib/async/websocket/upgrade_response.rb#L20-L31) | Present. |
| The client accepts whatever `Sec-WebSocket-Protocol` the server returns, even one it did not offer, which [RFC 6455 §4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1) requires to fail. | [`client.rb#L116`](https://github.com/socketry/async-websocket/blob/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c/lib/async/websocket/client.rb#L116) | Present. |

Rust prior art was compared briefly:

- **tungstenite** (with tokio-tungstenite) is the most used. Adopt its explicit limits on frame and message size, and its incremental UTF-8 checking. Avoid its owned message per read and its design around blocking `Read`/`Write` streams. Its released crate has lacked permessage-deflate for most of its history; forks and open pull requests carry it.
- **fastwebsockets** (Deno) is the fastest common choice and passes Autobahn. Adopt its frame-level API beside a message API, in-place unmasking over wide words, automatic pong and close replies, and vectored writes. Avoid its split halves, whose reader must be given a callback to send the pongs it owes, and its fragment collector, which its maintainers [report](https://github.com/denoland/fastwebsockets/issues/64) is not cancel-safe.
- **hyper's upgrade API** (`hyper::upgrade::on`) hands over a type-erased, boxed connection, detached from the server, which the application must drive in a spawned `'static` task. Base keeps a switched exchange as bodies under the connection's supervision, as the [proposal](proposal.md#9-client-and-server) requires ("a separate upgrade future, detached transport or tunnel handle is unnecessary"), and this design keeps that. Over HTTP/1 the server does hand a session the connection's input, with the bytes read past the head, as `upgrade::on` does, but lends it for the session's call, in the connection's task, rather than detaching it.

## Packages and dependencies

### Requirement

| Package | Directory | Responsibility | Production dependencies |
| --- | --- | --- | --- |
| `base-http-websocket` | `crates/websocket` | In its `wire` module, the sans-IO frame decoder and encoder, masking, message reassembly, UTF-8 checking, close codes, limits, and the handshake's computations: the accept value from a key, key validation, and parsing of the protocol and extension lists. Around it, the handshake over `Request` and `Response`, server acceptance through `Handler`, the client's open, and sessions over `ReadableBody` and `WritableBody` with cancellation, close timeouts and keepalive. | `base-http`, `base-scheduler`, `sha1_smol`, `getrandom`. With `client`: `base-http-client`. With `deflate`: `flate2` using its `zlib-rs` backend. |

- No existing crate gains a dependency or a feature. An application that does not depend on this crate builds exactly as before, so HTTP/1-only builds of `base-http`, `base-http1`, `base-http-protocol`, `base-http-server` and `base-http-client` pull in nothing new.
- The `wire` module performs no I/O and uses no scheduler, body trait or random source: received data is read into the decoder's own base-buffer `StreamBuffer`, copied into it or adopted by it, and mask keys come from the caller. It used `base-http` only for `Chunk`, which its frame headers implemented, until [body frames](body-frames.md) removed `Chunk`; a header is now given to a body's buffer as bytes, and the module no longer depends on `base-http`. Since its input became a `StreamBuffer`, as [body frames](body-frames.md#the-websocket-decoder) decided, it depends on `base-buffer` for the buffer, and still not on `base-http`.
- `base-http-websocket` takes its random source from `getrandom`, for mask keys and client keys only, and implements its base64 of 16 and 20 bytes directly rather than through a dependency.
- The crate denies `unsafe` code and allows it in one private function, which offers text the decoder checked as it arrived as `&str` without checking it again, as decided by the user on 2026-12-15 and [body frames](body-frames.md#one-unsafe-function-for-text-checked-once) explains; it forbade `unsafe` code before, as `base-http` and `base-http-client` do.
- The load balancer's [WebSocket layer](middleware.md#load-balancer-layers) uses the `wire` module's handshake computations, so the SHA-1 and key rules exist once.

### Rationale

The layering is protocol-websocket's and async-websocket's: the codec frames bytes without knowing where they come from, as the `wire` module's name says, and the sessions bring the I/O. It is a module rather than a crate of its own, decided by the user on 2026-12-08 in place of the separate `base-http-websocket-wire` crate decided on 2026-11-24. A separate crate's reasons did not hold: a module without I/O is fuzzed and benchmarked as well as a crate, as `base-http1`, which depends on `base-http` and `base-scheduler`, is fuzzed; the load balancer depends on `base-http` anyway; and use by applications outside Base, such as on Tokio, is speculative, unlike `base-quic-wire`, which the stateless router needs without the transport. One crate is one package to build, document and release, and its frame header implemented `base-http`'s `Chunk` directly, which a crate without `base-http` could not, since Rust lets an implementation of a trait for a type be written only in the crate of one or the other; since [body frames](body-frames.md) removed `Chunk`, a header is given to a body's buffer as bytes, and the decoder is to read into a `StreamBuffer`. Should outside use appear, the module can become a crate and be re-exported from here without breaking its users. One workspace, rather than a separate repository, because the integration's tests need the server, client and fixtures, and the handshake depends on the codecs' [protocol switching](protocol-switching.md), which changes with them. The [proxy](load-balancer.md#packages) is a sub-crate for the same reason.

`sha1_smol` has no dependencies and is small; SHA-1 here is a handshake check, not a security primitive, but a maintained implementation tested against standard vectors is still preferable to a local one. `zlib-rs` is pure Rust and supports the window sizes that permessage-deflate negotiates, which `miniz_oxide` does not support for compression. `getrandom` is already in the lock file, through `ring` and `tempfile`.

### Scope

The manifest of the new crate and those of the existing crates.

### Validation

Inspect `cargo tree -e normal` for each existing crate before and after the change, with default and all features, for any difference. Inspect `cargo tree -e normal -p base-http-websocket` without `client` for `base-http-client`, and without `deflate` for `flate2`. Inspect the `wire` module for any use of `base-scheduler` or `base-http`, and the crate for `#![deny(unsafe_code)]`, allowed in the decoder's one function.

## Frame codec

### Requirement

The decoder reads from a buffer it owns: the session reads what it receives into the decoder's input, a base-buffer `StreamBuffer` that `input()` returns, copies borrowed bytes into it with `extend`, or gives it an owned vector with `adopt`, which becomes the input itself when nothing is unread, and asks for what was decoded; the input is the one way it is fed. The `session` module's `read` and `try_read` read a `ReadableBody` into the input, cancel-safely. The input is handed out append-only, as `wire::Input`, and a session's read is lent only its spare room, so nothing outside the decoder can change text it offers as `&str`. What it finds is a data piece (text or binary, whether it ends its frame, whether it ends its message), a whole message, a ping, a pong or a close. It never reads from I/O itself, so a session can race a read against a timer or a command and lose nothing, as [`ReadableBody::read`](../src/body/mod.rs) requires of bodies. Its [fourth step](body-frames.md#the-websocket-decoder) built it on the `StreamBuffer`, with the [decisions](#the-decoders-fourth-step) below.

- **Headers.** A frame header, 2 to 14 bytes, split between reads waits in the input and is parsed again where it is when more arrives, without a copy.
- **Payload.** Payload is unmasked in place in the input, in 32-byte blocks and then whole keys, in safe code, and the mask's position carries across reads. A data piece is the payload that has arrived, borrowed from the input, so a frame larger than any buffer streams through without being held whole. A control frame, at most 125 bytes of payload, waits in the input until it is whole.
- **Validation.** The decoder fails the connection, with the close code RFC 6455 assigns, on: a reserved bit set without a negotiated extension using it; a reserved opcode; a fragmented control frame or one over 125 bytes; a 64-bit length with its top bit set; a masked frame received by a client or an unmasked frame received by a server ([§5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.1)); a continuation with no message in progress, or a new text or binary frame while one is in progress ([§5.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.4)). Control frames between fragments are accepted. A length encoded in more bytes than necessary is accepted, since its value is unambiguous; the encoder always uses the shortest form.
- **Text.** By default, text is checked as UTF-8 as each piece arrives, and not again when offered as `&str`, and the connection fails with 1007 at the first invalid byte. Masked text is unmasked and checked for ASCII in one pass, and checked as UTF-8 only when it is not all ASCII. A close reason is checked once its frame, of at most 125 bytes, is complete. Pieces of text are exposed as `&str` of whole characters: a character split between reads or frames waits in the input and joins the next piece. A message is offered where it lies, checked as it arrived, since nothing outside the decoder can change the input's data. With checking off, text is exposed only as bytes, and the application must fail the connection with 1007 on text that is not UTF-8, as RFC 6455's section 8.1 requires; close reasons are still checked.
- **Messages.** Above the pieces, the reader assembles a message in the input: one that arrived as a single frame is returned borrowed from the input, after its header, without copying, the input growing in steps of at most 256 KiB while a large frame arrives; a fragmented one is assembled in place, each fragment moved back over the headers and control frames before it, then unmasked; those consumed bytes are released once longer than the held message bytes and the read size, so memory stays bounded. A message the application keeps beyond the next read is kept with `Message::into_owned` as an `OwnedMessage`, its payload shared where it arrived when it is large and copied when small. A message over the limit fails with 1009 as soon as a frame header announces a length that would exceed it, before its payload is buffered.
- **Closing.** A close payload of one byte, or carrying a code that [§7.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.4) or the IANA registry does not allow on the wire (below 1000, 1004 to 1006, 1015, 1016 to 2999, and 5000 or more), fails with 1002. Codes 1012 to 1014, registered after RFC 6455, are accepted. After a close frame, the decoder reports the end of input and ignores what follows.
- **Encoder.** The encoder writes a header into a value of at most 14 bytes, which a writer copies into its buffer's own storage, so the codec allocates nothing to send a frame; the client's writer sends a buffer's data from where it is, as [body frames](body-frames.md)' third step implemented. An owned payload moves to the transport after the header. A client masks an owned payload in place, with a mask key per frame from the caller's source; a borrowed payload, which it cannot mask in place, is copied once into an owned buffer while masking. A payload given with reserved headroom, from the writer's `buffer()`, is sent as one chunk with the header written into the headroom.
- **Allocation.** In steady state the decoder and encoder allocate nothing per frame or per message. The decoder's read size is 16 KiB and 16 bytes by default: room for a 16 KiB message's frame with a frame header's largest size, 14 bytes, rounded up to a multiple of the 8 bytes in which storage is allocated, so that the frame can arrive in one read and storage doubled once stays within twice the read size, which keeps it. The decoder's only allocation is its input's storage, of its read size, grown for a message larger than that while it arrives, kept while large messages keep arriving, and returned to the read size once they stop; an owned chunk given with `adopt` becomes the input, with a handle allocated for it; a message kept with `into_owned` is shared where it arrived when its input fenced it, and copied otherwise.

### Rationale

The user's priority is runtime efficiency, then simplicity. A session reads its body into the decoder's input, so a received byte is copied once, by the read, and unmasking in place, borrowing pieces and messages from the input, and sharing a large kept message cost no further copy and no allocation. Ruby's framer reads whole payloads into new strings and copies again to unmask; tungstenite returns an owned message per read; this design does neither. Streaming pieces bound memory by the chunk, not the frame, so the message limit applies only to messages an application asks to have assembled. Failing at the first invalid UTF-8 byte, or as soon as a message exceeds its limit, stops a peer from making the endpoint buffer data that will be rejected.

Safe 32-byte blocks let the compiler vectorise unmasking without `unsafe`. The [codec microbenchmark](../benchmarks/websocket/readme.md) measured it against fastwebsockets' unmasking, whose hand-written SIMD is now disabled in favour of the compiler's vectorisation of aligned words, which needs `unsafe`: on hana, within about 1 ns of it for a 64-byte payload, 3.8–4.9 ns across builds against 4.2 ns, faster at 4 KiB and equal at 64 KiB, close enough that `unsafe` is not needed for it.

Accepting non-minimal lengths follows tungstenite and fastwebsockets: RFC 6455 places the shortest-form rule on senders and gives receivers no instruction.

### Scope

The decoder, encoder and limits in `base-http-websocket`'s `wire` module.

### Validation

Unit tests cover each rule above and each close code, at every split point of headers, masks and UTF-8 characters across chunks, in the style of the HTTP/1 codec's fragmentation tests, and the input's growth, sharing and assembly in place. A fuzz target, beside `crates/http1/fuzz`, feeds arbitrary input in arbitrary chunks, read into the input, copied or adopted, read by pieces, by messages or switching between them, with text checked or not and what is found taken or not, and checks that the decoder never panics, keeps its reading contract, and agrees exactly, on messages and close codes, including the limit's 1009, with a reference model of the rules, which tungstenite in turn checks as a differential oracle, a development dependency as `httparse` is for HTTP/1. An allocation-counting test checks that steady-state decoding and encoding allocate nothing per frame.

### The decoder's fourth step

[Body frames](body-frames.md#the-websocket-decoder)' fourth step settled six decisions, each recorded there in full:

1. **Reading and what it found.** Decided by the user on 2026-12-13: `decode_message() -> Result<bool>` with `message(&self)`, and `decode_event()` with `event(&self)`; `next_message` and `next_event` stay as wrappers. Decided on 2026-12-20: [`decode_messages`](body-frames.md#several-messages-per-call-and-lending-without-a-count) offers every whole message the input holds to a closure in one pass. Decided on 2026-12-21: [one `Message`, borrowed or owned, kept with `into_owned`](body-frames.md#one-message-kept-with-into_owned), replaces `take_payload`, and the encoder sends any message; the same day, [separate types](body-frames.md#borrowed-messages-copy-kept-as-an-ownedmessage): a `Copy` `Message` kept as an `OwnedMessage`. The user's [future directions](body-frames.md#future-directions), recorded that day, hand the connection's buffer to the decoder on upgrade and pool shared storage, without changing these interfaces.
2. **Partial units.** Decided by the user on 2026-12-15: no fixed arrays; an incomplete header or character waits in the input and is parsed again, and control frames are taken from the input like any frame.
3. **Text.** Decided by the user on 2026-12-15: checking is optional and on by default; when on, each byte is checked once and text is offered as `&str`; when off, text is offered only as bytes, and the application must fail the connection on text that is not UTF-8. Refined on 2026-12-18: the input is [append-only by type](body-frames.md#the-input-append-only-by-type), so text is checked as it arrives and offered whole without freezing.
4. **Compaction.** Decided by the user on 2026-12-13: it is the `StreamBuffer`'s.
5. **The input.** Decided by the user on 2026-12-13, its dependency moved to base-buffer on 2026-12-14: the `wire` module owns a `StreamBuffer` for its input and depends on base-buffer, not on base-http's body types.
6. **Sizes.** Decided by the user on 2026-12-15: `with_read_size` only; the 256 KiB growth step is a private constant, and there is no `with_retained`.

Decided by the user on 2026-12-15, with the step: unchecked text as variants of its own, `Message::UncheckedText` and `Payload::UncheckedText`, chosen with `with_text_validation(bool)`; [one `unsafe` function](body-frames.md#one-unsafe-function-for-text-checked-once) for text checked once; [`take_payload`](body-frames.md#taking-what-was-found) as the one way to keep a message; base-buffer 0.1.1's [lazy shrinking](body-frames.md#lazy-shrinking); and an owned vector adopted when nothing is unread. Decided by the user on 2026-12-16: the decoder is fed [only through its input](body-frames.md#feeding-only-through-the-input), `push` removed; [completing a frame from an owned chunk](body-frames.md#completing-a-frame-from-an-owned-chunk-not-now) is not taken now; and base-buffer 0.1.1 [compacts no more than is freed](body-frames.md#compacting-no-more-than-is-freed), with lazy shrinking's values and `adopt` accepted. Decided by the user on 2026-12-17, after review: checked text that [outlives a decoder call](body-frames.md#freezing-only-what-outlives-a-call-superseded) is taken out of the input before the input is handed out, refining [freezing as it is checked](body-frames.md#freezing-checked-text-superseded), both superseded on 2026-12-18 by [checking in the decode that offers](body-frames.md#checking-in-the-decode-that-offers), and `input()` returns `&mut StreamBuffer`, superseding the [append-only](body-frames.md#an-append-only-input-superseded) appender decided earlier that day; the `session` module [reads a body into the input](body-frames.md#reading-a-body-into-the-input), cancel-safely; and base-buffer's `clear` returns grown storage at once. The [gap between fragments](body-frames.md#releasing-the-gap-between-fragments) is released once it outgrows the held bytes.

## Opening handshake

### Requirement

A server handler accepts a WebSocket with one call, `accept(request, &options)`, which returns one of:

- **Upgrade**: the request was a valid WebSocket handshake. It exposes the request's path, `Origin` and offered protocols, so the handler can check them, and becomes a response by being given the session to run (see [sessions](#sessions)).
- **Declined**: the request asked for `websocket` but is invalid, with the response to return.
- **Ordinary**: the request did not ask for `websocket`, returned unchanged so the handler continues, as `Adapters::HTTP.open` returns nil.

The checks and the fields, for each version:

|  | HTTP/1 | HTTP/2 and HTTP/3 |
| --- | --- | --- |
| Recognised by | `protocol` is `websocket`, ASCII case-insensitively, as handlers test it per [protocol switching](protocol-switching.md#requirement) | The same |
| Method and version | `GET`, HTTP/1.1 | `CONNECT`, as the codecs deliver it |
| `Sec-WebSocket-Version` | Must be `13` | Must be `13`, which RFC 8441 §5 keeps |
| `Sec-WebSocket-Key` | Required: base64 of 16 bytes | Not required; ignored for validation |
| Accepting response | 101 with `protocol` set to the request's value, and `Sec-WebSocket-Accept` | 101 with `protocol`, which the codec sends as 200; `Sec-WebSocket-Accept` only when the request carried a key |
| Declining response | 400, with `Sec-WebSocket-Version: 13` when the version was wrong | The same; the codec refuses a 2xx without `protocol` |

- **Subprotocols.** The options list the subprotocols the server supports, in its order of preference. The first of them that the request offers, across all its `Sec-WebSocket-Protocol` lines, is selected and returned in the response; if none is offered, the response has none, and the handler can decline instead.
- **Extensions.** Only permessage-deflate is known, with the `deflate` feature. Offers of other extensions are ignored, and the reserved bits stay forbidden. There is no general extension interface until a second extension is needed.
- **Origin.** `accept` checks `Origin` by default against the request's own host, to prevent cross-site WebSocket hijacking: a handshake without `Origin`, as clients other than browsers send, or whose `Origin` host matches the request's authority or `Host`, is accepted, and any other is declined with 403. The options can instead allow a list of origins, or turn the check off. Its documentation explains the attack, and why a page and WebSocket server on different hosts must list the page's origin.

A client opens a WebSocket by building a request for its path with `protocol` set to `websocket` and passing it to `connect`, with the `client` feature, over `base-http-client`'s direct path. It adds `Sec-WebSocket-Version: 13`, its offered subprotocols and extensions, and always a fresh `Sec-WebSocket-Key`, because it does not know which version the request will be sent over until the client admits it to a connection. On the response:

- HTTP/1 switches only on 101 with `protocol`, as the codec reports; the client then requires `Sec-WebSocket-Accept` to match its key.
- HTTP/2 and HTTP/3 switch on 2xx with `protocol`; the client ignores any `Sec-WebSocket-Accept`.
- On every version, a selected subprotocol the client did not offer, or an extension or parameter it did not offer, fails the open, as RFC 6455 §4.1 requires; the session's first write is possible only after this check.
- A declining response is returned to the caller as an error carrying its status and fields, with its body readable or dropped.

### Consistency with protocol switching

This follows [protocol switching](protocol-switching.md#requirement) and changes none of it:

- Handlers test `protocol`, not the method; the server answers 101 on every version, and the HTTP/2 and HTTP/3 codecs send it as 200.
- `Sec-WebSocket-Key` and `Sec-WebSocket-Accept` stay out of the codecs, which pass them as ordinary fields.
- Declining with 4xx is correct on every version, and needs no special case over HTTP/2 and HTTP/3, where the codecs refuse a 2xx without a protocol.

Two points the protocol switching requirements leave open, flagged rather than decided here:

- A client always sending `Sec-WebSocket-Key` sends an unused field over HTTP/2 and HTTP/3. RFC 8441 §5 says only that implementations do not process it, so this is permitted; the alternative of the HTTP/2 and HTTP/3 client codecs removing it would make a WebSocket field a codec concern, which protocol switching rejected. The [open questions](#open-questions) list this.
- The mapped set is "initially `websocket`", but the comparison is not stated. The HTTP/1 server compares offers ASCII case-insensitively (`accepts_upgrade` in [`input.rs`](../crates/http1/src/input.rs)); an HTTP/1 `Upgrade: WebSocket` crossing to HTTP/2 should therefore map, and be sent as lowercase `websocket`, which RFC 8441 registers. Protocol switching should say so when M7 implements the mapping.

### Rationale

Returning the request for non-WebSocket exchanges lets one handler serve both, as `Async::WebSocket::Server` does as middleware; returning the declining response, rather than an error, keeps the decision with the handler, which may prefer another status. Checking the version and key closes the gap in async-websocket's server. 400 rather than 426 for a wrong version: RFC 6455 §4.4's example uses 400, and 426 requires an `Upgrade` field, which HTTP/2 and HTTP/3 cannot carry, so 400 is the one answer correct on every version.

Answering `Sec-WebSocket-Accept` over HTTP/2 and HTTP/3 when a key is present costs one SHA-1 and matches async-websocket's [`ConnectResponse`](https://github.com/socketry/async-websocket/blob/6fac40a5d83226b6c421a3eaa720fc1f7e56d06c/lib/async/websocket/connect_response.rb#L22-L25), which does so for HTTP/1 clients behind translating proxies. Server preference for subprotocols, where async-websocket takes the client's order, because the server's list is where versions of an application protocol are ranked.

The client's always-sent key follows from Base's client choosing the connection inside the call. Async's client acquires a connection first and asks it for its version, which Base's `Handler` interface and direct path do not expose.

### Scope

`accept` and its options, and the client's `connect`, in `base-http-websocket`; the handshake computations in its `wire` module.

### Validation

Tests for each version: a valid handshake is accepted with the right status on the wire (101 over HTTP/1, 200 over HTTP/2 and HTTP/3) and the right fields; each invalid handshake, a wrong version, a missing or malformed key over HTTP/1, `POST` over HTTP/1, receives 400 and no switch; a request without `websocket` is returned unchanged; subprotocol selection follows the server's order; by default, a handshake without `Origin` or with the request's own host is accepted and a cross-origin one is declined with 403; an allowed list admits its origins and declines others; and with the check off, any origin is accepted. Client tests: a wrong or missing `Sec-WebSocket-Accept` over HTTP/1, an unoffered subprotocol and an unoffered extension each fail the open; a declining response is reported with its status. The RFC 6455 §1.3 example key produces its documented accept value.

## Sessions

### Requirement

A `WebSocket` is generic over its input, a `ReadableBody` of received bytes, and its output, a `WritableBody` of outgoing chunks, so the same type serves the server and client and every version. Unsplit, it is used by one future at a time:

- `read(&cancellation)` returns the next message, text as `&str` or binary as `&[u8]`, borrowed from the decoder until the next read, or the end, with the peer's close code and reason. `read_frame` returns pieces instead, for messages too large to assemble. A ping received while reading is answered by a pong, written before the read continues; for several pings before a pong can be written, only the latest is answered, as [§5.5.3](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.3) permits.
- `write(message, &cancellation)` sends one message, waiting while the output is full, so the transport's backpressure reaches the writer; `write_fragment` sends a message in pieces, between which control frames can still be sent. `flush` waits until written frames have been handed to the transport; `send` is `write` then `flush`.
- `close(code, reason, &cancellation)` starts the closing handshake: it sends a close frame, then reads, discarding data, until the peer's close arrives or the close timeout expires, and ends the output. Receiving a close first replies with the same code and ends the output. A server ends its side after the handshake; a client waits, up to the same timeout, for the server to end its side, as [§7.1.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.1.1) prefers. A protocol error sends the close code for it and ends the output without waiting for the peer's close, then lingers: it reads and discards input until the peer ends it, within the close timeout, since input left unread when the connection closes makes TCP reset it, which can discard the close on its way to a peer still sending, as [RFC 9112 §9.6](https://www.rfc-editor.org/rfc/rfc9112.html#section-9.6) describes for HTTP/1. Ending a switched HTTP/1 output sends the end, a TCP FIN or TLS `close_notify`, at once, so a client waiting for the server to close first, as §7.1.1 has it, sees the end and closes too.
- For full duplex, a session runs as `Live`'s page does: a writer future owns the output and drains a bounded queue of outgoing frames, flushing when the queue is empty so that queued frames leave in one write; a keepalive enqueues pings; and a reader dispatches received messages to the application, which sends through the queue. Sending waits while the queue is full, so backpressure reaches the application. Pongs and keepalive's pings take a one-frame priority slot beside the queue, which the writer sends before queued data, so the reader never waits for queue space; a ping read while the last pong is still in the slot waits for the writer to take it, so that every ping is answered in order, as the unsplit session answers them, which Autobahn's case 2.10 checks. Closes, including a failure's, go after queued data, as the unsplit session would have written that data before reading on, which Autobahn's cases 3.2 to 5.15 check. These are futures joined in one task, so reads continue while a write waits, and the output needs no lock.

Timeouts and keepalive use `base-scheduler`'s `Clock`, which the session is given:

- The close timeout bounds the wait for the peer's close, and then for the transport to end.
- With keepalive enabled, a reader that receives nothing for the interval sends a ping, and fails the connection with 1011 if nothing, pong or otherwise, arrives within the pong timeout. Keepalive is off by default.

Cancellation follows the workspace's rules. A cancelled read loses nothing: the decoder keeps its position and the next read continues. A cancelled write that had not yet handed any part of its frame to the output leaves the writer usable; one cancelled within a frame poisons the writer, and the session ends both sides without a close frame, as a poisoned HTTP/1 output closes its connection.

**Server sessions.** A server session is a [streamable](duplex.md#streamable-switched-exchanges) response body: the handler returns the 101 with a body built from the request body and the application, and once the server has written the head it calls the body's `stream` with the switched input, the connection's output and its parent, and polls it in the connection's task, as Async::HTTP calls async-websocket's block with the stream. Over HTTP/1 the switched input is the connection's own, [handed over](duplex.md#streamable-switched-exchanges) to the session, which drops the request body unread; over HTTP/2 and HTTP/3 it is the request body. So `Application::run` is generic over the input as well as the output. The session runs in place when the server was given the scheduler and as part of the connection's task when given a scope; work it places follows the same parent. Its writer writes frames to the output directly, so consecutive small frames leave in one vectored write with no queue between the session and the transport.

**Client sessions.** A client session can also be opened through client middleware, as [question 4](#open-questions) records. `connect` opens the request on the direct path and splits it, so the session's writer is the `RequestBodyWriter` and its reader the streaming response body. Both run in the caller's futures, with no queue or driver work between the application and the connection. Over HTTP/1, the connection stays charged to the pool while the session lasts and is retired after it, as [exchange completion](client-connection.md#exchange-completion-and-reuse) requires of tunnels; over HTTP/2 and HTTP/3 it is one stream.

### Rationale

One type over two bodies is what makes the session independent of version and placement: HTTP/1 tunnels, HTTP/2 streams and HTTP/3 streams already present a switched exchange as bodies. It is protocol-websocket's `Connection` over a body pair instead of a stream.

One writer owning the output is what fastwebsockets lacks: its read half cannot write, so it returns the pongs it owes to the caller. Here the reader hands its pong to the writer's priority slot, and no lock is needed, because only the writer writes.

Running the server's session as a streamable body, rather than as a body the server reads, is what lets its reader run while its output waits: a body the server reads is polled only when the server can write, so a peer that stopped reading would also stop being read. The user decided on 2026-11-24, after reviewing `Live`, which runs its writer, keepalive and reader as separate fibers; the alternatives considered, and why the streamable was chosen, are in [streamable switched exchanges](duplex.md#streamable-switched-exchanges).

The client uses the direct path because `call` moves an upload unfinished at the response head to the client's driver, and a WebSocket's upload is never finished then: every outgoing frame would cross a queue and wake another task. The direct path writes from the caller's future, which the [middleware spike](middleware.md#shared-request-interface) measured at the direct writer's cost.

### Scope

`WebSocket`, its streamable session body and `connect` in `base-http-websocket`.

### Validation

Tests over HTTP/1 now, and over HTTP/2 and HTTP/3 as they arrive, through the fixtures' placement parameter so each runs scoped and spawned:

- echo of text and binary messages in single and fragmented frames;
- full duplex: a client and a server each send 8 MiB while reading, a server whose peer stops reading still receives, and a server whose writer is idle answers pings;
- pings answered during a fragmented outgoing message;
- the closing handshake started by either side, a peer that never answers the close, failing at the timeout, and a protocol error closing at once with its code;
- keepalive failing a silent peer with 1011;
- a cancelled read resuming without loss; a write cancelled before its frame leaving the writer usable, and one cancelled within its frame ending the session;
- a server session dropped by server shutdown releasing its connection; a client session releasing or retiring its pool use exactly once.

Inspect the server's session for allocations per frame, of which there should be none.

## Defaults

Defaults, decided by the user on 2026-12-05 as HTTP/2's [defaults](http2.md#default-limits) were:

| Setting | Default | Reason |
| --- | --- | --- |
| Assembled message size limit, after decompression | 16 MiB | Bounds memory per connection while a message is assembled. Pieces from `read_frame` are not limited. The user chose 16 MiB over the proposed 1 MiB on 2026-12-05, so applications sending large messages need no configuration, and Autobahn's case 9, which sends 16 MiB messages, runs with the defaults. |
| Close timeout | 10 seconds | Matches HTTP/2's timeouts. |
| Keepalive ping interval | Off | An application or deployment choice; proxies that cut idle connections need it. |
| Pong timeout, when keepalive is on | The ping interval | One missed interval. |
| Outgoing queue | 64 KiB and 32 frames | Enough to batch small frames into one write; a larger frame is accepted alone when the queue is empty. |
| Subprotocols | None | Offered or accepted only when configured. |
| permessage-deflate | On, with the [parameters below](#permessage-deflate) | The user's decision, as the Ruby gems default to it; a small window keeps its memory per connection low. |

## permessage-deflate

### Requirement

permessage-deflate ([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html)) is the `deflate` feature of `base-http-websocket`, on by default, and offered by clients and accepted by servers unless the application turns it off, as protocol-websocket and async-websocket do. Its defaults are smaller than theirs, so that compression costs little per connection:

| Parameter | Default | protocol-websocket's |
| --- | --- | --- |
| `server_max_window_bits` | 12, a 4 KiB window, where Base chooses | 15 |
| `client_max_window_bits` | 12, when the client offers the parameter, as browsers do, where Base chooses | 15 |
| Context takeover | Kept in both directions | Kept |
| Compression memory level | 5 | zlib's default, 8 |
| Compression level | zlib's default | zlib's default |
| Messages compressed | Text; binary only when the sender asks, since binary payloads are often compressed already | The same |
| Windows accepted | Every size RFC 7692 allows, 8 to 15 bits, in both directions, with and without context takeover ([below](#every-window-size-is-supported)); for 8 bits zlib compresses with a 9-bit window, settled in step 3 | 9 to 15 bits; a request for 8 is raised to 9 |

A client that offers the extension without `client_max_window_bits` may compress with a 15-bit window, which the server must then inflate, about 39 KiB for that connection; its own compressor keeps the configured window.

- Negotiation supports `server_no_context_takeover`, `client_no_context_takeover`, `server_max_window_bits` and `client_max_window_bits`. An offer the configuration cannot honour is declined by not accepting the extension, never by failing the handshake.
- Inflation writes into the reassembly buffer in bounded steps and fails with 1009 as soon as the decompressed message exceeds the message size limit, so a small compressed message cannot expand without bound.
- With context takeover, compression state lives for the connection; without it, it is reset per message and its memory can be released between messages.
- Compressed messages are reassembled before delivery; `read_frame` pieces are delivered after inflation, so piece-level reads still see the message's data.

### Every window size is supported

Decided by the user on 2026-12-26: Base supports every window size RFC 7692 allows, 8 to 15 bits, for `server_max_window_bits` and `client_max_window_bits` alike, with and without context takeover in either direction. Twelve bits is Base's default only where the choice is Base's, what a client offers or a server asks a client for; it is not a limit on what Base accepts from a peer, which it honours whatever size the RFC allows. zlib cannot compress raw deflate with an 8-bit window and uses 9 when asked for 8; how Base answers an offer of 8 bits follows what Autobahn's section 13 expects, settled in the milestone's third step.

### Rationale

Compression trades CPU and memory for bandwidth, and both Ruby gems offer and accept it by default. The user decided on 2026-11-24 that it is the default here too, with a reasonably small window. By zlib's formulas, compressing needs about 2^(window + 2) + 2^(memory level + 9) bytes and inflating about 2^window bytes plus 7 KiB: with the Ruby defaults, a 15-bit window and memory level 8, about 295 KiB per connection, or 2.9 GB at ten thousand connections; with 12 bits and memory level 5, about 43 KiB, or 430 MB; with 10 bits and level 4, about 20 KiB. Twelve bits is provisional: the [benchmark](#conformance-interoperability-and-performance-evidence) measures compression ratio and CPU per message at 12 and 10 bits on small and large messages, and the default follows it. Applications that turn the feature off compile no zlib. Because it is the default, it was to land before the crate is first released; since the user's decision of 2026-12-21 it may follow that release, after the core passes Autobahn without it, as the milestone's third step.

### Scope

The `deflate` feature of `base-http-websocket`.

### Validation

Autobahn's cases 12 and 13 pass with the defaults and with 15-bit windows, against both sides, and a browser negotiates the defaults. A test sends a message that inflates beyond the limit and checks that the connection fails with 1009 and that memory stays within the limit. Inspect `cargo tree -e normal` without the feature for `flate2`.

## Conformance, interoperability and performance evidence

### Requirement

- **Autobahn.** The [Autobahn test suite](https://github.com/crossbario/autobahn-testsuite)'s fuzzingclient runs against a Base echo server, and its fuzzingserver against a Base client test driver, over HTTP/1, with the default 16 MiB limit covering case 9. Every case is OK, or NON-STRICT or INFORMATIONAL with a recorded reason; the report is recorded with each release, in the [interoperability records](../crates/websocket/interop/readme.md#autobahn). CI runs Autobahn's cases on every change in process, through `base-http-websocket-conformance`'s port of them, against the sequential and duplex servers and the client; the real image's fuzzingclient and fuzzingserver run before each release and are recorded. This changes the earlier requirement, a CI workflow running the image on changes to the WebSocket crate, as protocol-websocket's does, which was written before the port existed: decided by the coordinator on 2026-12-28, since the port runs every case on every change already. A workflow running the image is added if a recorded run ever disagrees with the port.
- **Independent peers, per version.** HTTP/1: Autobahn, async-websocket over Async::HTTP, and one further client and server, such as Python's `websockets`. HTTP/2: async-websocket over Async::HTTP's HTTP/2, whose `ConnectRequest` sends `CONNECT` with `:protocol` rather than the malformed `GET` form [protocol switching](protocol-switching.md#rationale) criticises, and a hyper peer using extended CONNECT with tokio-tungstenite. HTTP/3: a peer supporting RFC 9220, chosen when M9 starts, as [protocol switching](protocol-switching.md#validation) already requires. All are development tools only, never dependencies of the published crates.
- **Load balancer.** The [proxy](load-balancer.md#proxy-forwarding) and [WebSocket layer](middleware.md#load-balancer-layers) echo scenarios use the independent servers above, and also a Base WebSocket server and client as the ends, so a Base client reaches a Base server through the load balancer across every pair of versions.
- **Shared suites.** Conformance suites shared across Base's protocol implementations, each tested at the layer where incompatibilities are observed, are proposed in [base-rs/base-conformance#1](https://github.com/base-rs/base-conformance/pull/1), not yet accepted; the evidence this section requires is unchanged by it.
- **Coverage.** The workspace's 100% region coverage applies to the crate, from Rust tests alone. Autobahn and interoperability runs are evidence but not coverage, so every rule they exercise also has a unit test.
- **Benchmark.** `benchmarks/websocket`, following [`benchmarks/echo`](../benchmarks/echo/readme.md)'s method and client arrangement: one and 64 connections; 64-byte and 4 KiB messages, one outstanding round trip per connection, and 1 MiB messages for throughput; masked client frames; Base's server against tokio-tungstenite and fastwebsockets servers on matched hardware, with the same load generator. It records round trips per second, round-trip latency, server CPU and allocations per message, and a codec microbenchmark of decoding and unmasking throughput per frame size. The steady-state target is no allocation per message in the codec; the allocation per transport read that HTTP/1 raw input makes today is reported separately.

### Rationale

Tests written from this document share its reading of RFC 6455; Autobahn is the shared conformance suite that every WebSocket implementation reports against. Async-websocket is the user's own independent implementation and the ecosystem Base follows, so interoperating with it over HTTP/1 and HTTP/2 matters beyond conformance. The benchmark compares against the fastest Rust implementations, because efficiency is the first priority, and reuses the echo method so its numbers sit beside the existing transport measurements.

### Scope

The test suites, CI workflows and benchmarks of the WebSocket crate.

### Validation

Inspect the recorded Autobahn reports for every case, the interoperability records per version, the coverage report and the benchmark results.

## What exists and what this depends on

Today, on `main` at `7ae6fac`:

- `RequestMetadata::protocol` and `ResponseMetadata::protocol` carry the semantic protocol ([`request.rs`](../src/request.rs), [`response.rs`](../src/response.rs)); `Protocol` holds one token ([`protocol.rs`](../src/protocol.rs)).
- The HTTP/1 server reports a single offered `Upgrade` token as the request's protocol and compares it ASCII case-insensitively ([`input.rs`](../crates/http1/src/input.rs), `accepts_upgrade`). A 101 with that protocol switches the exchange: the request body continues as raw input, including bytes read ahead with the handshake, and the response body is written raw, without framing (`read_inner` in [`input.rs`](../crates/http1/src/input.rs), `Framing::Raw` in [`output.rs`](../crates/http1/src/output.rs)). An unsolicited 101 is refused. Tests: `upgrade_keeps_managed_duplex_body_and_buffered_input` and the unsolicited-upgrade case in [`end_to_end.rs`](../crates/server/tests/server/end_to_end.rs).
- Raw input copies each transport read into a new `Vec<u8>`, one allocation per read. HTTP/1 output batches chunks under 16 KiB into one reusable buffer and writes larger chunks directly, without vectored writes ([`output.rs`](../crates/http1/src/output.rs), `write_all`).
- `Handler<'scope, C>`, `ServerContext` and `ClientContext` are implemented ([`handler.rs`](../src/handler.rs)), as are [body frames](body-frames.md) and `BodyReader::bounded`, which takes data given to its writer's buffer without a copy ([`writable.rs`](../src/body/writable.rs)).
- `Server::run` and the client's `Driver::run` take a `Placement`, now `Parent`, so the scoped and spawned modes exist ([connection placement](connection-placement.md)). `base-scheduler` 0.6 provides `Clock::sleep` and `Clock::timeout`.
- The client has `call`, `open`, `open_request` and `WritableRequest::split` ([`writable.rs`](../crates/client/src/writable.rs)). `RequestBodyWriter` writes from frames, moving data given to them without a copy, and flushes each write. `open_request` opens a CONNECT, or a request with a protocol, as a tunnel over HTTP/1: its head is sent without a body, and once the response has switched the writer sends raw bytes, refusing them before and after a declined switch, and the response body reads them; the pool use stays charged until both directions end, and the connection is retired after them. Over HTTP/2 it refuses them, and `call` refuses them over either. The HTTP/1 client codec frames a tunnel request raw, classifies a 101 and exposes raw input ([`client.rs`](../crates/http1/src/client.rs)).
- **The client's direct writer accepts the codec's frames whole**, built in the milestone's second step, on 2026-12-28, after `7ae6fac`. A session queues each frame's header and payload in one `BufferList`, which [body frames](body-frames.md) make possible, and hands the queue to `RequestBodyWriter::write` in one write. HTTP/1 sends it with its chunk's framing in one vectored write, without flushing between a frame's header and payload. The write sends the caller's buffer through the request sink's write in place, exchanging it for the sink's empty buffer and back, so in steady state it allocates nothing of its own; until 2026-12-28 each write was boxed, one allocation per hand-over. base-http-client's `tests/allocations.rs` counts none over 2,000 writes of 16 bytes and of 70 KB, over HTTP/1 and HTTP/2, each with a cancellation that is never cancelled and with one that may be. A client session's reads still allocate: `StreamingResponseBody` reads its erased input through `DynReadableBody`, which boxes each read that waits for the transport, one allocation per wait. Decided by the coordinator on 2026-12-28, that allocation stays for this milestone; removing it is later work, the sixth item below.

What this needs that is not built:

1. **Holding a client tunnel's writes.** `open_request` refuses a write with data until the response confirms the switch, and after it declines, so nothing the server could read as a request is sent; RFC 6455 §4.1 also asks a WebSocket client to write nothing until then. This is the safe subset of holding those writes until the switch and failing them if it declines, which is future work and would break no caller, since writes refused now would then succeed. Asked on 2026-12-28 whether client tunnels should keep refusing writes until the server confirms the switch, with holding left as future work, the user answered "sure 1". The roadmap lists managed client tunnels as remaining M3 work and an M11 prerequisite, without a milestone of its own.
2. **HTTP/2 extended CONNECT**: [protocol switching](protocol-switching.md) in HTTP/1 and HTTP/2. M7's `base-http2` hands an extended CONNECT to the handler, and its server streams a switched exchange in both directions, as any other. Since #194, merged on 2026-12-30, the HTTP/2 server also takes a [`Streamable`](duplex.md), as HTTP/1's does, and streams it over the stream's DATA once it has sent a 2xx or a 101 accepting an extended CONNECT's protocol. It gives it no input, and a `Session` given none reads the body it was built with, the request body. What remains of the step's server work is `accept` taking RFC 8441's handshake, an extended CONNECT without `Sec-WebSocket-Key`, and `respond` answering it without `Sec-WebSocket-Accept`. Until then, `accept` declines an extended CONNECT over HTTP/2 or HTTP/3 with 501, chosen on 2026-12-28, so that a server advertising `SETTINGS_ENABLE_CONNECT_PROTOCOL`, which Chromium and Firefox use for their WebSockets once advertised, fails clearly. `base-http2` no longer advertises it by default until then, since #154: asked on 2026-12-28 whether the HTTP/2 server should stop advertising extended CONNECT by default until WebSockets over HTTP/2 work, the user answered "Yes that's okay". Chromium and Firefox then open their WebSockets over HTTP/1.1, and a server that enables the setting itself meanwhile should not serve WebSockets over it. The client refuses tunnels over HTTP/2.

   Once the client opens tunnels over HTTP/2, `connect` chooses the connection by a rule the user set: asked on 2026-12-28 "Should WebSockets use HTTP/1.1 by default, with HTTP/2 only when the application selects it explicitly, and a clear error if the server hasn't advertised it?", the user answered "On the client side, I think that's reasonable unless existing HTTP/2 connections exist in the pool". So `connect` reuses a pooled HTTP/2 connection to the origin whose server has advertised `SETTINGS_ENABLE_CONNECT_PROTOCOL`, and otherwise, by default, opens or reuses an HTTP/1.1 connection, never a new HTTP/2 one, whatever protocols the client uses for ordinary requests. An application that selects HTTP/2 for a call, through an API still to be designed, fails clearly if the server has not advertised the setting, and with HTTP/1.1 turned off in `Options::protocols`, `connect` uses HTTP/2 or fails clearly. That a pooled connection counts only once its server has advertised the setting is the coordinator's reading of the answer, since [RFC 8441 §3](https://www.rfc-editor.org/rfc/rfc8441.html#section-3) lets a client use extended CONNECT only after receiving it; so one whose server's SETTINGS have not arrived does not count yet.

   The user asked on 2026-12-28 for this step to be worked on now, since [question 9](#open-questions) requires WebSocket over HTTP/2 in M7's exit evidence. The step ends with `base-http2` advertising the setting by default.
3. **HTTP/3 extended CONNECT**: M9's `base-http3` and protocol switching there.
4. **Server write deadlines**, which bound a session whose peer stops reading. Planned for M11; until then the close timeout and keepalive bound only sessions that are being polled.
5. Optionally, **vectored writes in HTTP/1 raw output**, so a header and a payload of 16 KiB or more go out in one system call rather than two. `base-scheduler`'s stream writers already provide `write_vectored`. Added only if the benchmark shows the difference.
6. Later, **a client read that waits without allocating**, a question for base-endpoint. Removing the box needs a wait that borrows nothing of the caller's buffer, since a dropped read is cancel-safe and the session's input holds read-ahead frames that an exchanged buffer would hide. base-endpoint's `ReadableStream` offers an async `read_into` and a synchronous `try_read_into`, but no such wait. A poll-based readiness wait there, such as `poll_read_ready`, implemented by its streams, TLS included, would let the client's erased input poll readiness and then read synchronously, with no allocation and no copy. It changes base-endpoint's public trait and has to fit completion-based I/O such as io_uring. The alternative, an owned read into the input's own buffer copied out, avoids the allocation at the cost of a copy per read.

## Roadmap placement

A WebSocket milestone, called WS here, ordered after M6 and before M7, with its HTTP/2 and HTTP/3 parts added to M7 and M9:

1. **Codec.** `base-http-websocket`'s `wire` module with its unit tests, fuzzing and microbenchmark. Depends on nothing unbuilt and can start at any time, as `base-quic-wire` can alongside M7. The decoder, encoder, masking, close codes and limits, with their unit tests, were implemented on 2026-12-08, then its fuzz target, the [microbenchmark](../benchmarks/websocket/readme.md) and the allocation-counting test. The fuzz target compares the decoder with a reference model of the rules, which a review showed catches errors that comparing with tungstenite alone missed, since tungstenite checks a frame only once the frame is whole and checks its length first; tungstenite checks the model in turn, allowing for those differences and for reporting a close code not allowed on the wire as a close of 1002, checking a close frame's reason before its code, refusing 1014, and needing a frame limit, without which it reserves a frame's announced length and aborts on a large one. Once tungstenite's order for a close frame was allowed for, which fuzzing found, a 15-minute run of 7.6 million inputs found no disagreement. Two rules are checked only by the model and the decoder, which share them: accepting 1014, and failing a length with its top bit set, for which tungstenite reports only that the frame is too long. A dictionary of the close codes' and UTF-8's edges, and seed inputs, let fuzzing find errors at those edges, which random mutation alone did not. On hana, decoding masked messages as a server, each implementation copying its input once, Base decodes messages of up to 125 bytes 2.0–2.5 times as fast as tungstenite and fastwebsockets, whose owned messages cost atomic reference counting, and from 64 KiB takes 24–40% longer than fastwebsockets, which reads a large frame into a buffer of its length, while Base copies a message that spans chunks a second time to assemble it. The handshake's computations land with step 2's handshake, and the encoder's header written into a writer's `buffer()` headroom with the sessions, since no body writer offers headroom yet.
2. **HTTP/1 server and client.** `base-http-websocket`, managed client tunnels and the direct writer change. The HTTP/1 server path exists; the client needs M6's version-neutral connections only in that its tunnel code should be written once against them. Exit evidence: Autobahn on both sides, HTTP/1 interoperability, the session tests in both placements, and the benchmark against tokio-tungstenite and fastwebsockets.
3. **permessage-deflate.** The `deflate` feature, on by default, after step 2 passes Autobahn without it; it may follow the crate's first release, as decided on 2026-12-21, below. Exit evidence: Autobahn cases 12 and 13, the bound test, and the benchmark that sets the default window.
4. **HTTP/2**, in M7's exit evidence: the session suite and HTTP/2 interoperability over extended CONNECT.
5. **HTTP/3**, in M9's exit evidence: the same over RFC 9220.

Decided by the user on 2026-12-21: `base-http-websocket` stays unpublished, `publish = false`, through base-http 0.5, and is published once it is usable, that is with the opening handshake, a server's accept with its Origin check and a client's open, and sessions with close timeouts and keepalive, which are step 2; permessage-deflate can follow as a feature in a later release. Until then its interface, the decoder, `Message` and `OwnedMessage`, and the encoder and `session` functions, may change without a release. With step 2's handshake and sessions built, the user decided on 2026-12-28 that it is published with base-http 0.9.0: asked "Should `base-http-websocket` be published with 0.9.0, with the `Handler` route coming in a later release?", they answered "yes". So a client through `Handler`, [open question 4](#open-questions), follows in a later release. The crate's conformance suite, `base-http-websocket-conformance`, is published with it: asked on 2026-12-28 "Should the WebSocket conformance suite publish with 0.9.0 alongside `base-http-websocket`?", the user answered "Yes".

Before M7 rather than after it, because managed client tunnels are needed by M11 anyway, the HTTP/1 path is independently usable, as the roadmap asks of each protocol, and running WebSocket over bodies before HTTP/2's stream bodies are built tests the switched-exchange body contract HTTP/2 will implement. Calling it WS rather than renumbering avoids changing the milestone links in other documents.

## Open questions

1. **Packaging and names.** Decided by the user on 2026-11-24: two crates, `base-http-websocket-wire` at `crates/websocket-wire` and `base-http-websocket` at `crates/websocket`. The `-wire` suffix names the protocol without I/O, its mechanics exposed for any scheduler, blocking thread or other I/O model, as `protocol-websocket` is beside `async-websocket`. Revised by the user on 2026-12-08, when implementation began: one crate, `base-http-websocket` at `crates/websocket`, with the codec as its `wire` module, to be split out later if use outside Base makes it worthwhile, as the [rationale](#rationale) explains.
2. **The client key over HTTP/2 and HTTP/3.** Decided by the user on 2026-12-05: always send `Sec-WebSocket-Key`, and check `Sec-WebSocket-Accept` only on HTTP/1 responses. It costs 24 bytes, RFC 8441 permits it, and it needs no interface. Having the HTTP/2 and HTTP/3 client codecs drop it would put handshake fields into the codecs, against protocol switching, and revealing the connection's version before the request is built would add client interface for those 24 bytes.
3. **Where server sessions run.** Decided by the user on 2026-11-24: as a [streamable](duplex.md#streamable-switched-exchanges) response body, driven by the connection with its output and its parent after the switch, in `Live`'s shape.
4. **A client through `Handler`.** Decided by the user on 2026-12-05: yes, from the first release, with as few hand-offs as possible and their cost measured. Besides `connect` on a `Client`, a WebSocket can be opened through any `Handler<ClientContext>`, so client middleware sees and may change the handshake's request and response heads. To avoid a queue per frame, the request body is streamable, as a server's response body is: once the switching response arrives, the client hands it the connection's request writer, and the session writes frames on the direct path from then on, at the cost of one hand-off at the switch. Only a middleware that replaces the request body forces a bounded queue that the client pulls. The WebSocket benchmark measures both against the direct path, on HTTP/1 and, with M7, on HTTP/2. The exact hand-over, including how long the writer is lent, is settled when the client is implemented. On 2026-12-28 the user relaxed "from the first release": asked "Should `base-http-websocket` be published with 0.9.0, with the `Handler` route coming in a later release?", they answered "yes". So the crate is first published without it.
5. **Defaults.** Decided by the user on 2026-12-05: as proposed, except the assembled message limit, which is 16 MiB rather than 1 MiB.
6. **permessage-deflate.** Decided by the user on 2026-11-24: on by default, with 12-bit windows in both directions, memory level 5, context takeover, text compressed and binary only when asked, and 9 bits at least; the benchmark settles 12 against 10 bits, and the feature lands before the first release. Superseded on 2026-12-21 in one respect: the feature may follow the first release. Revised by the user on 2026-12-26: every window size RFC 7692 allows is supported, in both directions, with and without context takeover, and 12 bits is the default only where the choice is Base's, as [above](#every-window-size-is-supported); the 8-bit case follows what Autobahn's section 13 expects, settled in step 3.
7. **Graceful shutdown.** Decided by the user on 2026-12-05, through the [graceful shutdown](graceful-shutdown.md) design rather than an application-owned drain signal: a session's writer waits on its I/O signal's `stop_requested()` as one more arm of its select, queues a close frame with 1001, Going Away, and waits for the peer's close, bounded by its close timeout and by forcing at the stop's deadline. A deferred signal does not report its ancestor's deadline, a choice the user made during the scheduler's implementation, since forcing already bounds the close. A server session receives that signal from `Streamable::stream`.
8. **Origin.** Decided by the user on 2026-12-05: check the same host by default, accepting a missing `Origin` and declining other origins with 403, with an allow-list and an off switch in the options, rather than the draft's recommendation of no check. Allowing a missing `Origin` keeps clients other than browsers working, while applications that authenticate with cookies are protected without configuring anything. Go's gorilla/websocket and Rails' Action Cable default to the same check.
9. **Roadmap.** Decided by the user on 2026-12-05: WS after M6 and before M7, as [above](#roadmap-placement), with WebSocket over HTTP/2 and HTTP/3 required by M7's and M9's exit evidence. The HTTP/1 path is usable on its own, where browsers mostly run WebSockets, and it tests the switched-exchange body contract before HTTP/2 builds on it. Graceful cancellation in `base-scheduler` 0.6.5 and base-http's [graceful shutdown](graceful-shutdown.md) come first, since sessions use them.
