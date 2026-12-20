# Body frames

Proposed 2026-12-09, accepted by the user on 2026-12-10. The user asked on 2026-12-09 to revisit whether a body should be readable into storage the caller gives, as they had sometimes wondered whether `Body#read(buffer)` should exist in Ruby's `protocol-http`, after the [WebSocket codec's benchmark](../benchmarks/websocket/readme.md) showed fastwebsockets decoding large messages faster because it reads each frame into a buffer of the frame's length. Over the same day they had prototypes measured, had the design reviewed three times, and settled its shape: a body is read into a frame the caller owns, `read(&mut Frame)`, and written from one, `write(&mut Frame)`, and how a frame stores its bytes is its own business. The [decisions](#decisions) record each step. The prototype's [measurements](#measurements) are taken, and the user accepted the design on 2026-12-10, after six reviews; it is implemented in four measured steps, frames and the read side, the writers, the client and the decoder, before the WebSocket sessions. On 2026-12-14, after reviewing the buffer that base-scheduler had gained for it, the user moved buffers into a crate of their own, `base-buffer`, and settled the body interface described here: a `BodyBuffer` of given and own data, reads with a limit that return a `Read`, and the end as an `End` beside the data.

In plain terms: a body used to hand out data as owned chunks, and a consumer that wanted the data in its own storage copied it there; over HTTP/1, every byte of a large WebSocket message was copied three times before an application saw it, where fastwebsockets copies once. Here the consumer keeps a `BodyBuffer` and lends it to each read, with a limit, as Ruby's `IO#read(length, buffer)` takes a length and a buffer. A body reading from a transport reads straight into the buffer's own storage, a base-buffer `StreamBuffer`; a body that already holds its data, owned, shared or static, gives it to the buffer as `SharedBytes`, which the buffer keeps in order without copying. Each read returns a `Read`: the bytes it added and, when the body has ended, its `End`, with any trailers. The buffer's owner keeps the data's life cycle, and each copy is made once, where the data is used.

## Summary

- **A body is read into a buffer the caller owns, with a limit:** `read(&mut BodyBuffer, limit)` adds at most `limit` bytes of the body's next data to the buffer and returns `Read { size, end }`, the bytes it added and, with the body's last data when the body knows it, the body's `End` with any trailers. It is the one way to read a body; `BodyFrame` and owned chunks go.
- **A body is written from a buffer:** `write(&mut BodyBuffer, Option<End>)` takes all of the buffer's data and, given an end, finishes the body, so forwarding a body is reading into a buffer and writing it with the end the read returned.
- **The buffer is base-http's `BodyBuffer`:** data given to it, a base-buffer `SharedBytesList` of `SharedBytes` kept without a copy, followed by data read into its own storage, a base-buffer `StreamBuffer`. Giving moves any own data into the given list first, so the order is always the given data, then the own data. Bodies fill it with `spare_up_to` and `filled` or by giving; consumers take from it with `data` and `advance`, send it from `segments`, or keep its data beyond it with `take_front`, which shares large pieces and copies small ones. `base-http` has no `unsafe` code.
- **The limit is a parameter of each read, not state of the buffer,** so a flow-controlled writer passes its credit, a stream adapter its slice's length, and a consumer that only wants a known end passes 0. A read adds nothing only when its limit is 0 or the body has ended; a body holding a chunk longer than the limit gives the chunk's front, a view of the same bytes.
- **Transport data is read straight into the buffer,** which removes a copy and an allocation from every HTTP/1 body read; **data a body holds is given to the buffer,** so cached, static, rewindable and application-built responses are written from where they are, and a rewindable body keeps its data.
- **A read consumes at once,** and the buffer's owner holds what it read, so a dropped read loses nothing and a writer's buffer keeps a write in progress: the client's hand-off of an upload to its driver stays safe.
- **Bodies stay pulled.** Writers, and later HTTP/2's and HTTP/3's connection drivers, read each body into a buffer of their own when they choose. HTTP/1's writer writes heads, framing and trailers into a `StreamBuffer` of its own and reads the body into a `BodyBuffer`, and sends the head, a chunk's size line, the body's segments, its closing CRLF and the ending in one vectored write. The data read into one batch is one chunk. Streamable bodies stay as accepted, for switched exchanges only.
- **The channel queues what it takes with `take_front`,** so a producer's small writes are queued as small copies, and gives each queued piece to the reader's buffer without a copy, splitting it at the read's limit.
- **A body is a `ReadableStream` through a buffer of the adapter's,** read with the caller's slice's length as the limit and copied once into the slice.
- **The WebSocket decoder keeps its input in a `StreamBuffer`:** a session reads its input into it, so a large message arrives contiguous and is read with one copy; a message the application keeps is taken with `take_front`.
- **Measured on prototypes on hana:** at the same read size, HTTP/1 bodies take 20–30% less time read into a caller's storage than by chunks; forwarding takes 24% less; built, cached and static responses given to a writer's batch are written as cheaply as before from 64 KiB up, within 4%, and rewindable ones 24–60% more cheaply, where reading them into the writer's buffer costs 16–28% more; small requests read with `try_read` take 4–5% less time than by chunks; and WebSocket messages over HTTP/1 read into the decoder's storage match fastwebsockets from 4 KiB up, where by chunks they took up to 58% longer.
- It is a breaking change for base-http's unreleased 0.5.0: both body traits, every body, every consumer and `Handler`'s body types, which lose their `Data` bounds.

## Requirement

### The body buffer

```rust
/// The buffer a body is read into and written from.
pub struct BodyBuffer {
    given: SharedBytesList,
    own: StreamBuffer,
}

impl BodyBuffer {
    pub const fn new() -> Self;
    pub const fn with_read_size(read_size: usize) -> Self;
    /// Take the own storage from a pool's slots when one is free.
    pub fn with_pool(self, pool: HeapBufferPool) -> Self;

    // Filling, for bodies:
    pub fn give(&mut self, data: impl Into<SharedBytes>);
    pub fn extend(&mut self, bytes: &[u8]);
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8];
    pub fn filled(&mut self, n: usize);
    /// The own storage, for reads that lend its room or read through a
    /// closure.
    pub fn own_mut(&mut self) -> &mut StreamBuffer;

    // Owning, for consumers:
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn data(&self) -> &[u8];
    pub fn data_mut(&mut self) -> &mut [u8];
    pub fn segments(&self) -> impl Iterator<Item = &[u8]>;
    pub fn advance(&mut self, n: usize);
    pub fn take_front(&mut self, limit: usize) -> Option<SharedBytes>;
    /// Empty the buffer for another body, keeping its own storage.
    pub fn clear(&mut self);
}

/// What a read added to a buffer, and whether the body ended there.
pub struct Read {
    pub size: usize,
    pub end: Option<End>,
}

/// A body's end, with any trailers, kept behind a box so that `End` is one
/// word and `Read` three.
pub struct End {
    trailers: Option<Box<Fields>>,
}

impl End {
    pub const fn new() -> Self;
    pub fn with_trailers(trailers: Fields) -> Self;
    pub fn from_trailers(trailers: Option<Fields>) -> Self;
    pub fn trailers(&self) -> Option<&Fields>;
    pub fn take_trailers(&mut self) -> Option<Fields>;
    pub fn into_trailers(self) -> Option<Fields>;
}
```

- **Storage.** A buffer's data is the `SharedBytes` given to it, in order, followed by the data in its own storage, a [base-buffer](https://github.com/base-rs/base-buffer/blob/main/design/buffers.md) `StreamBuffer`. Giving moves any own data into the given list first, taking it with the own storage's `take_front`, which shares a large piece and copies a small one, so the order is always the given data, then the own data, and nothing is gathered to add data after a given segment. Reads from a source fill the own storage after the given data.
- **Consuming.** Consumers take the data a segment at a time with `data` and `advance`, which crosses from the given segments into the own data, send every segment at once from `segments`, or keep data beyond the buffer with `take_front`, a given segment as it is, split when longer, unless it is a small part of a large storage, or the own data's front, shared or copied as the own storage decides. `data_mut` returns the data contiguous and mutable: the own data in place, after gathering any given data into new own storage before it.
- **The own storage.** A buffer keeps its own storage through every body it reads. Its read size, 16 KiB by default, is the room a read is offered; a new buffer's first allocation is what `spare_up_to` asks for, up to the read size, so a buffer created for a 1 KiB `Content-Length` body allocates 1 KiB. A buffer given a pool takes its storage from the pool's slots, and falls back to the heap when none is free. base-buffer's design records how the own storage grows, shrinks, shares and lends.
- **Giving.** Given data is kept without a copy: shared and static data by their handle, so the giving body keeps its data, and owned data once, as `SharedBytes`. Given data of at most 1 KiB, or of the read size when smaller, is copied after the own data instead, as [decided](#copying-small-given-data) on 2026-12-15; the threshold is internal.
- **The end is returned, not stored.** A read returns its `Read`; the buffer holds only bytes, so it needs no reset to read another body, only `clear`, and a wrapper that passes a read's result on forwards the trailers by construction.

### Reading

```rust
pub trait ReadableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Add at most `limit` bytes of the body's next data to `buffer`,
    /// returning what was added and, at the end, the trailers.
    fn read(
        &mut self,
        buffer: &mut BodyBuffer,
        limit: usize,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Read, Self::Error>> + Send;

    /// Add data that is ready without waiting, as `read` does, or return
    /// `None` when nothing is ready and the end is not known; never ready by
    /// default.
    fn try_read(&mut self, buffer: &mut BodyBuffer, limit: usize) -> Result<Option<Read>, Self::Error> {
        Ok(None)
    }

    // length, is_empty, may_have_trailers, is_rewindable, rewind and close.
}
```

- **A synchronous path.** `try_read`, as `ReadableStream::try_read_into`, lets a consumer take input that is already in memory without creating a read's future; consumers call it before `read`, and wrappers forward it. It performs no I/O, and reports everything the body knows without waiting, including a known end. A body that does not provide it is correct, and only slower.
- **Consumption.** The data a read adds is consumed from the body at once and belongs to the buffer's owner.
- **Cancellation.** Pre-cancellation prevents consumption. A dropped or cancelled read loses nothing and leaves the buffer's data as it was, though `spare_up_to` may have moved or grown its own storage. A read is implementable this way because it records what it added with `filled` or `give` only in its final synchronous step, after which it does not wait, and because transports transfer bytes only within the poll that returns them, as scheduler socket readers and the TLS stream do.
- **Progress.** `size` is the number of bytes the read added, at most `limit`. A read adds at least one byte unless its limit is 0 or the body has ended. It never goes past the body's end and never waits once it has data. It may stop at a framing unit, a chunked-encoding chunk or an HTTP/2 or HTTP/3 data frame, and may add several units that are already queued. Empty units are skipped.
- **The last data.** A body that knows its data has ended returns its `End` from the read that adds the last data, so a writer can finish a message without another read, and an HTTP/2 or HTTP/3 writer set END_STREAM on the last data frame. A body that learns of its end only later reports it from a read that adds nothing.
- **Past the end.** After the end, a read returns `Read::ended()`, an end without trailers, and adds nothing: trailers are reported once. A `try_read` past the end returns the same, or `None` from a body that never takes data without waiting.
- **A limit of 0.** A read with a limit of 0 adds nothing and returns at once: the end when the body knows it has ended, and otherwise `Read { size: 0, end: None }`, without reading, parsing framing or waiting; `try_read` returns `None` unless the end is known.
- **A limit shorter than a unit.** A body holding a chunk or queued piece longer than the limit gives the front of it, a view of the same bytes, and gives the rest to later reads; a body reading a source reads at most the limit.
- **Between bodies.** The buffer is the caller's: it calls `clear` before reading another body into it. The limit is each read's own, so nothing about it is reset.
- **Read size.** A body reads into the own storage's room, so the buffer's owner chooses the read size; the limit caps a read, and never changes the read size or the storage.
- **Streams.** An adapter makes any readable body a `ReadableStream`, reading it into a buffer the adapter keeps with the caller's slice's length as the limit, copying into the slice and mapping its errors to `io::Error`. A body keeps its own error type.

### Writing

```rust
pub trait WritableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Accept all of the buffer's data, advancing the buffer as each part
    /// is accepted, and then, when `end` is given, finish the body with its
    /// trailers. A cancelled or dropped write leaves what it had not accepted
    /// in the buffer and does not finish the body.
    fn write(
        &mut self,
        buffer: &mut BodyBuffer,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deliver what was accepted, as `WritableStream::flush` does.
    fn flush(&mut self, cancellation: &Cancellation) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // write_all, close_write and abort.
}
```

- **Accepting all.** A write accepts all of the buffer's data before it returns, rather than as much as can be accepted at once, so that callers need no loop of their own; it advances the buffer as it goes, so a cancelled write still leaves unsent data in the buffer.
- **The end alongside the data.** The end and its trailers are an argument, taken by value, so a forwarding loop passes on the `end` its read returned, and a write of an empty buffer with an end finishes the body alone. A write that is cancelled or dropped before it finishes drops the trailers with it, so a caller that may retry keeps a clone of an `End` carrying trailers, which costs nothing without them; taking `&mut Option<End>` instead, so that a write could leave the end behind, would make every forwarding loop and every writable body manage an end that only a retry needs.
- **Taking storage.** A writable body that queues data, such as a channel's writer, takes the buffer's data a piece at a time through `take_front`. A taken `SharedBytes` is read as bytes, converted into a `Vec<u8>`, or given to another buffer.
- **Slices.** A producer holding only a slice writes it through a provided `write_all(&[u8])`, which copies it into a buffer.

### Bodies that hold their data

- **`BufferedBody`** gives its chunks as shared or static data, taken by their handle, so it rewinds. Owned chunks, such as the default `Vec<u8>`, are held as `SharedBytes` once, when the body is built, without a copy, and shared with each read, so that a rewindable response is written from where it is rather than cloned. A read with a limit shorter than the chunk gives the chunk's front and keeps an offset into it, so the next read gives the rest. It provides `try_read`, since its data is always ready. Once a read has reported its end, or the body was closed, reads keep returning the end and `write` refuses more chunks, until the body is rewound or cleared. `HeadBody` and `EmptyBody` return the end.
- **The channel**, `BodyReader` and `BodyWriter`, keeps a queue of the `SharedBytes` it took from buffers with `take_front`, and gives the front of it to the reader's buffer, splitting a piece longer than the read's limit and leaving the rest queued. A producer's given data moves without a copy; its own data is shared when a piece is large and copied when small, so a queued piece never keeps a whole block of the producer's storage alive, and a channel's memory stays near its size limit. Data is queued in pieces that fit the size limit, however the buffer holds it: a front segment that fits waits for room and is queued whole, and a longer one is taken in views of the same bytes, so the same data is never accepted or refused according to how the buffer stores it. The size limit counts data bytes and trailer name and value bytes, not the storage they keep; only trailers larger than the limit are refused.

### HTTP/1 bodies

`IncomingBody` and `LentBody`, which carry request bodies to servers and response bodies to clients, and raw input after a switch:

- With input in the connection's buffer, a read copies as much as the framing and the limit allow into the own storage's room and returns at once; with none, a read of at least the connection's read size, 16 KiB by default, reads the transport directly into the own storage's room, limited to the body's remaining framed length or the current chunk's remaining length and to the read's limit, or not by framing at all for raw input, so input after the body, such as a pipelined request, is never read into the buffer. A smaller read goes through the connection's buffer, so one system call also reads what follows, such as the next chunk's delimiter and size line.
- Chunked framing's sizes, delimiters and trailers are parsed from the connection's buffer. `try_read` parses them too when they are buffered, so a small chunked body is read without a read's future.
- At a limit of 0, a read returns the end when the body has ended or was closed, and otherwise `Read { size: 0, end: None }` without parsing framing; a switched exchange's body becomes raw input first.
- `LentBody`'s reads take the connection's input from its shared slot only for the length of a read, so the connection reclaims its input at once.

### Writers

- **HTTP/1's response and request writers** keep a head buffer, a `StreamBuffer`, and a body buffer, a `BodyBuffer`. Heads, chunk framing written as bytes, trailers and small writes go into the head buffer; the body is read into the body buffer after them, and the head buffer records where its bytes before the body end, so a trailer section written after the body's data goes after it. A batch is sent in one vectored write: the head's bytes before the body, the body's data as one chunk, its size line and closing CRLF slices beside its segments when chunked, the head's bytes after the body, and the chunked ending, the last chunk and final line without trailers, as a static slice. Successive reads that are ready, taken with `try_read`, collect in the body buffer and are one chunk, costing one size line. The batch is sent once it holds 16 KiB, before a read that may wait, so the peer has whole chunks while the body waits, or at the end. The writer reads with no limit: a body holding its data gives each chunk whole, without a copy, so a large static or cached response is one chunk sent from where it is, and a source reads at most the body buffer's read size. Both buffers keep their own storage across messages; a message's head and small body are sent in one write. A ready body of a known length of at most 1 KiB, which the body buffer copies whole as it is given, is read straight after the head, by lending the head's storage as the body buffer's own for that one read, so it is copied once.
- **HTTP/2's and HTTP/3's connection drivers**, when they come, read each stream's outgoing body with the stream's flow-control credit as the limit, so that they keep choosing which stream to send and how much. Credit for received data is released by the read that takes it, as the [HTTP/2 design](http2.md) already requires. A sketch in [`tests/http2_data.rs`](../tests/http2_data.rs) shows the interface fits: it reads a body with the window as the limit, takes the data with `take_front` into a `SharedBytesList` in pieces of at most the peer's frame size, without a copy, writes each 9-byte DATA header into a `StreamBuffer`, sets END_STREAM on the last DATA frame from the read's `End` when there are no trailers, or on an empty DATA frame when the end comes alone, and sends every frame of a turn in one vectored write.

### The client

- **Uploads.** The request's sink keeps the `BodyBuffer` being written and the `Option<End>` its last read returned. When the sink is idle, `call` reads the request body into the sink's buffer, with no limit, and starts the sink's write in the same step as the read's result, with no wait between them; reading and writing stay serial. Dropping the upload's future still loses nothing: the sink keeps a write in progress with its buffer and end, and the driver continues the upload from it. A body that holds its data gives it to the buffer, without a copy.
- **Imperative writes.** `RequestBodyWriter::write` sends from the caller's buffer, through one boxed write, as [erased bodies](#erased-bodies) describe, since the sink that owns the request writer hides its type. A write dropped before it returns abandons the exchange, so it needs no buffer of the sink's to survive in.
- **HTTP/1's direct writes.** A request's data is sent from where it is, every segment of the buffer, in one vectored write with a chunk's size line before it and its closing line after it, and, when the write ends the body without trailers, the last chunk and final line too. Nothing is added to the caller's buffer, so a write that fails leaves only its data there.
- **Responses.** The streaming response body is an erased object that reads the response head and then lets the body read the transport into the caller's buffer. The response body owns the connection's reader through the client's return handle, rather than borrowing it, with the body's framing detached from the reader, as `base-http1`'s `ResponseReader::read_response_detached` and `read_body` provide. Its type is erased, so a read that may wait is boxed, as [erased bodies](#erased-bodies) describe: `read` first takes input the connection has already buffered, as `try_read` does, without one. The erased object lives in a per-connection reused allocation.

### Erased bodies

A body read through a type that hides its own, such as the client's response body, which hides its transport, or a middleware's body of a type chosen at run time, cannot return its read's future, whose type is the hidden body's, and cannot keep it between calls, since it borrows the caller's buffer for one read. Recreating it at each poll and dropping it when pending is not an option: a dropped read loses no data, but the readiness wait it registered goes with it, so nothing wakes the task when input arrives. An erased body therefore boxes each read that may wait, keeping the read alive for the caller's whole `read`. Its `read` first takes what is already in memory with `try_read`, which needs no future: `try_read` performs no I/O, as its contract says, so a try that finds nothing costs little. When `try_read` has an answer, the erased read returns it; otherwise it performs the body's own read, boxed, at any limit, including 0, so erasing a body never changes its answer, even for a body that keeps the default `try_read`. `base-http` provides the object-safe form of `ReadableBody`, `DynReadableBody`, which every readable body implements, and `BoxedBody`, so that each erasing layer does not do this itself. `DynReadableBody`'s methods are named apart from `ReadableBody`'s, so that both traits can be in scope.

A write through a hidden type is boxed for the same reason, rather than copying the caller's buffer into a buffer of its own: the client's imperative request writes, whose sink hides the request writer, box each write from the caller's buffer.

### Contracts relied on

What the layers below guarantee, as this design uses it:

- **A dropped read keeps its data.** Dropping or cancelling a pending read on a scheduler socket or TLS stream transfers no bytes and loses none; an HTTP/1 body records a read's effect only when it returns.
- **A dropped read loses its wakeup.** base-scheduler's readiness waits own their wakers: dropping a pending wait removes its waker, on the selector and io_uring backends, so that an abandoned wait never wakes anyone. A caller that drops a pending read must poll another before it can be woken.
- **Waits are on readiness.** The io_uring backend waits for readiness and then receives synchronously into the caller's buffer, as the selector backend does, so dropping a pending read cancels no submitted receive.
- **`try_read_into` reaches the transport without waiting,** unlike polling a read once, and leaves nothing pending. A body's `try_read` does not use it: it takes only what is in memory.
- **Vectored writes.** `WritableStream::write_vectored`, from `base-endpoint` 0.4.3, accepts a prefix of several slices' bytes in one transfer, without advancing them; a socket takes up to 1024 slices at once, and TLS encrypts the slices as one write.
- **Buffers.** base-buffer's `StreamBuffer`, `SharedBytes` and `SharedBytesList`, whose unsafe code is checked under Miri there, and base-scheduler's `BufferLease::split_to` and `reclaim`, from 0.6.8, which pooled storage uses to share a slot's data.

### Other consumers

Content parsing, upload stores and the fixtures' `collect` keep buffers of their own, created per body where nothing longer-lived holds one, which costs what a body needs, since HTTP/1 bodies ask `spare_up_to` for their remaining length. A proxy forwards a body by reading it into a buffer and writing the buffer, with the end the read returned, to the outgoing body.

### The WebSocket decoder

The fourth step implemented this on 2026-12-15, with the [decisions](#the-decoders-reading-and-what-it-found) below. It requires base-buffer 0.2, for `adopt` and lazy shrinking, so base-buffer 0.2 is published first, its next release, planned as 0.1.1 until the user made it 0.2 on 2026-12-17, as it moves to base-scheduler 0.7 in the coordinated naming round; base-http's crates require base-buffer 0.2; until then base-http resolves it through a local path patch, which is not committed, and once it is published base-http's lockfiles, the workspace's, the WebSocket benchmark's and fuzz target's, are updated with `cargo update -p base-buffer`.

- **Input.** The decoder's input is a base-buffer `StreamBuffer` of its own, so the `wire` module depends on base-buffer, and not on base-http. A session reads its input body into the decoder's buffer and keeps the end each read returns, so the decoder learns of the input's end from the session. `input()` returns an append-only handle, [`Input`](#the-input-append-only-by-type), so no safe code outside the decoder reaches bytes it has checked. The input is the decoder's one way of being fed, so copying is explicit in the method called on it: reads fill it with `read_from` or `spare_up_to` and `filled`, `extend` copies borrowed bytes into it, and `adopt` takes an owned `Vec<u8>` as the input itself, without a copy, when nothing is unread, as when the last chunk ended with a frame, and copies it after unread input otherwise. Headers are parsed where they are, payloads are unmasked in place with `data_mut`, and a message the application keeps is taken with `take_payload`, which takes it with `take_front`, sharing a large message's storage and copying a small one, so a kept small message never holds the decoder's storage alive. An HTTP/1 body reads into a `BodyBuffer`, so the crate's `session::read` and `session::try_read` lend the input's storage to a body buffer as its own storage for one read, and return it with a drop guard however the read ends, so a read dropped while it waits loses nothing; data a body gives rather than reads, as a `BufferedBody` or a channel does, is copied into the input after what it held, in order, and once a body has given, its later reads go into a buffer of their own, so that each copies only what it adds. The session module depends on base-http; the `wire` module still does not. The [session benchmark](../benchmarks/websocket/readme.md#session) reads this way.
- **Reading.** `decode_message` and `decode_event` decode and return whether they found something, which `message` and `event` then borrow until the next call to decode, and `take_payload` takes; `next_message` and `next_event` do both in one call.
- **Growth.** The decoder reads a read size at a time, 16 KiB by default. While a message in one WebSocket frame, within the message limit, is read with `decode_message`, it reserves room past the input already received of at most a bounded step, 256 KiB, never the announced length at once, so that a header alone commits no memory, and it leaves the frame unread until it is whole, so that it is returned borrowed from the decoder's storage however large. The storage grows by at least doubling, so a large message moves a logarithmic number of times as it arrives.
- **Partial units.** An incomplete header, an incomplete character of text and a control frame between fragments wait in the input where they arrived and are parsed again when more arrives; the decoder has no fixed arrays.
- **Fragments.** A fragmented message is assembled in the input itself: each fragment's payload is moved back over the header, and any control frames, between it and the fragments before it, before it is unmasked, so that the move reads the bytes as they arrived rather than bytes just written, and the message is contiguous without an assembly buffer; its text is checked as it is unmasked, in the same pass. The consumed bytes between are released once the message is, or as soon as they are longer than both the message bytes held and the read size, by moving the held bytes forward over them, so empty continuations and control frames between fragments cannot grow the input without bound, and the bytes moved are at most those released.
- **Text.** Text is checked as it arrives, and not again when it is offered as `&str`, so that invalid text fails at once, and the end of a message checks only that no character is left incomplete. Masked text is unmasked and checked for ASCII in one pass, and bytes that are not all ASCII are then checked as UTF-8. A message in one frame that is whole in the input is checked once, as it is found. Text is checked in the call that unmasks it, and a message decoded within one call, one frame or all its fragments already in the input, is offered where it lies, as binary is: its `&str` borrows the decoder, so the input cannot be handed out while it lives. Outside code reaches the input only between calls, through `input()` or a session's read, and both first take out of it whatever checked text could outlive the call: text found and not yet read, and the checked part of a text message still incomplete, copied into the decoder's own vector when its frame is at most 2 KiB, and frozen where it lies with base-buffer's `share_front` otherwise, which the input never writes again while it is held; pieces of a message that lie one after another are joined with `SharedBytes::try_join`. Only an incomplete character stays in the input, and it is checked again with what completes it. So that the pieces of a large frame lie together, the decoder makes room for the rest of the frame, and a read after it, when its header arrives, as much as the step, twice the storage the input has, or the last message assembled took, whichever is largest; frozen text keeps the storage from being reused in place, so when a read needs more room than follows the input's data, the decoder copies the frozen text to its own vector first. Handing the input out also marks it, so that the next decode checks once that what the decoder counted is still there, rather than each message.
- **Compression.** With permessage-deflate, compressed frames never grow the input; they are read in read-size pieces and inflated into the assembly buffer, as the [WebSocket design](websocket.md#permessage-deflate) requires.
- **Cost.** The first large message on a connection pays for growing the decoder's buffer, which moves what has arrived. base-buffer 0.1.1 shrinks the storage lazily: it keeps grown storage while large messages keep arriving, and returns it to the read size after 16 emptyings in a row that did not need it, or at once above 4 MiB, bounding the memory each connection keeps. A message kept with `take_payload` takes the storage it arrived in, and the next moves to storage as large while it is needed, rather than growing from the read size.

### Efficiency

- A read through an HTTP/1 body allocates nothing, and copies at most once beyond the system call, only for input already buffered with a head or a previous read.
- A WebSocket message in one frame, read with `next_message` over HTTP/1, is copied once in all when it arrives after its header's read, once the decoder's buffer has grown.
- Data a body holds, owned, shared or static, given to a writer's body buffer, is written from where it is, at any size.
- A proxy forwarding a body over HTTP/1 copies each byte only in the two connections' system calls, when the incoming body reads the transport straight into the buffer the outgoing writer sends from.
- A body read as a `ReadableStream` is copied once, from the adapter's buffer into the caller's slice.

## Rationale

### One way to read, into a buffer the caller owns

A body read into a buffer its caller owns serves every kind of data with one method: data from a transport is read straight into the buffer, and data a body already holds is given to it. A read still consumes at once, so cancellation safety, the client's drop-safe hand-off and wrappers work as they did with owned chunks. An earlier version offered a body's own storage to borrow, `lend` and `consume`, beside reading into a caller's buffer; it needed two contracts, a peek that a separate call committed, rules for wrappers that forward one but not the other, and an adapter to keep the client's hand-off safe, all of which one caller-owned buffer removes.

### Given data apart from the own storage

A `StreamBuffer` is one contiguous region, so a parser never meets data split across segments; given data cannot join it without a copy. The body buffer keeps the two apart, given data first and own data after it, which is the order every body produces: a body that gives data holds all of its data, and a body that reads a source reads into the own storage. Moving own data into the given list before giving more keeps the order for the rare producer that mixes them, at the cost of `take_front` on its own data, which shares a large piece. A writer sends the given segments and the own data in one vectored write, and a parser that needs the data contiguous asks for it with `data_mut`, which gathers only when given data is present.

### base-buffer's buffers

A body's storage is not HTTP's: the WebSocket codec, an HTTP/2 framer and completion-based I/O need the same buffer, and base-buffer serves any sequential byte source above base-scheduler, whose read primitives and pool stay unopinionated. Bodies use base-buffer's types as they are, so base-http has no `unsafe` code, and the own storage can lend its room to an owned read. A buffer owns its storage and has no lifetime, and HTTP/1's writer sends a chunk's framing as slices beside its data, as its direct writes do, so buffers need neither borrowed storage nor room in front.

### A limit for each read

The limit belongs to the read, as a length belongs to a `read` system call, rather than to the buffer: a flow-controlled writer's credit changes with every read, a stream adapter's slice with every call, and a buffer that carried a limit had to be reset between bodies and by every wrapper that lowered it. As a parameter, it is checked where it is given, `size` is reported against it, and a limit of 0 asks only whether the end is known. Memory bodies honour it by giving the front of a chunk, a view of the same bytes, so a limit never costs a copy.

### Bodies pulled

Bodies stay pulled, as the [implementation notes](implementation.md#body-interfaces) decided when they removed earlier streaming body types in favour of one pull abstraction, and as HTTP/2's [connection driver](duplex.md#protocol-specific-progress-owners) needs, choosing among streams under flow control and priority. A version of this design had bodies that hold their data push it through `Streamable` on every message; review showed that it reversed both decisions, and giving data to a writer's buffer achieves the same single copy while pulled.

### Writing from a buffer

Writing from a buffer, as reading fills one, makes forwarding one loop, keeps unsent data with its owner across a cancelled write, and lets a channel take data a body gave without copying. A writable body that accepted slices, as `WritableStream` does, would need a second way for a channel to take owned data, and a slice producer pays one copy through `write_all`, which it would pay into a channel's queue anyway.

### The end and trailers returned with the read

The last data's end lets a writer finish without another read. Returning the end and the trailers from the read, rather than storing them in the buffer, keeps the buffer a byte container that any source can use, and makes the end impossible to leave behind: a buffer reused for another body carries no end to clear, and the trailers move to the caller once, by value. A wrapper that passes a read's result on forwards them, and a writer takes them alongside the data, so the last data and the end still travel together. `Read` reports the size beside the end, so a consumer knows what a read added without measuring the buffer, which holds what earlier reads left.

### The writer's head apart from the body

HTTP/1's writer once read the body into its batch after the head, in one buffer, so a large given segment after the head shared the head into a segment of its own first, which cost 8–11% for 64 KiB cached and static responses. With the head and framing in a buffer of their own and the body in a body buffer, the head is never shared or moved, the body's segments are sent as they are, and a trailer section written after the body's data is placed after it by recording where the head's bytes before the body end.

### Copying small pieces taken from the buffer

A piece of the buffer's own storage that is shared keeps the whole storage alive while it is held. For a large piece that costs nothing, and avoids a copy; for a small one, a channel holding sixteen 64-byte writes kept sixteen 16 KiB blocks alive, 263,600 bytes for a 1,024-byte limit. Copying a piece under a floor and a fraction of the storage bounds what a kept piece holds to about twice its own size, and costs a small copy where copying was cheap.

## Measurements

Prototypes were measured on hana, every input read from memory at most 256 KiB at a time, as [the prototype benchmark](../benchmarks/read-into/readme.md) records; the figures below are from one committed build, [`b8595f5`](../benchmarks/read-into/readme.md#results-one-build-b8595f5-hana-2026-12-10), with segments held as decided, except the WebSocket figures, from an earlier prototype.

- **HTTP/1 bodies.** At the same read size as today's chunks, 16 KiB, a frame reads a 64 MiB body in 30% less time with `Content-Length` and 20% less chunked, the copy and allocation per read alone, as a plain buffer does.
- **Forwarding** a body through a frame takes 24% less time than by chunks, a 64 KiB frame against 16 KiB chunks into memory, about 22% at equal sizes; the implementation measures it through the writer.
- **Small requests,** 1 KiB bodies, a condition of acceptance: read as the server reads them, through `LentBody`, into a reused frame with `try_read`, 4–5% less time than by chunks, also through a forwarding wrapper, with 4–5% fewer instructions; through `read` alone, 5% more. Through `IncomingBody`, `try_read` gains 3%. A frame created for each request, allocating what the body needs, costs 3–4% more than chunks with `try_read`, and 11–17% more read with `read` alone, as a consumer not using `try_read` would; the first implementation step measures it again.
- **Responses through the writer's frame as its batch buffer,** a head and then a body, against today's writer:
  - Built, shared and static bodies from 64 KiB to 16 MiB cost the same, within 4%, sent from where they are after the head, where reading into the writer's buffer instead cost 16–28% more.
  - Rewindable owned bodies, sharing their vectors, cost 24–60% less from 64 KiB up, where today's reads clone them; this, and part of the gains below, include reading `BufferedBody` synchronously, as `try_read` does.
  - Responses of 64 small pieces cost 7% more at 64 B, 7% less at 256 B, and 1% less at 1 KiB.
  - A small response of one piece, of 1 KiB, costs 12–17 ns more, 12% more built, 25% cached and 32% static in this model, of which about 9 ns is the frame's cost for each message, resetting it, adding the head and writing it, and the rest reading the body into it; a small rewindable owned response costs 2% more.
  - A chunked response, its first size line in a slot after the head, costs the same, 1–3% less, formatting the line without allocating, which today's encoder could also do.
- **A body read as a `ReadableStream`** through a frame borrowing the caller's slice: 40% less time than copying chunks into the slice, 8% more than a dedicated `read_into`. A cached body of shared chunks costs 3% more than copying each chunk from where it is, since both copy once.
- **A consumer keeping data,** as a parser holding a partial token: keeping a quarter of each 16 KiB read costs 10%, three quarters 28%, moving it to the front before each read; a parser expecting long tokens chooses a larger read size.
- **A frame after a large body was given to it** reads a transport at its read size, as a fresh frame does. **Gathering** a 1 MiB given segment into the own buffer costs about 0.6 ms, more than its copy, allocating and faulting in the larger buffer, which is why writers send given segments first.
- **WebSocket messages over HTTP/1,** read into storage the prototype decoder lent, which a frame is to provide in the same way, take 22–36% less time than by chunks from 4 KiB up, within 3% of fastwebsockets, where by chunks Base took 58% longer at 64 KiB and 32% longer at 1 MiB; at 64 bytes, already 2.1–2.3 times as fast as fastwebsockets, 5% faster. The prototype also showed that the decoder must leave a message in one frame unread until it is whole to gain at 1 MiB.

### Representations of segments

Held as `Bytes` holds them, address and length beside the owner, which was decided, responses of 64 B pieces cost 7% more than today, where kinds of an enum, matched at each access, cost 50% more; the frame's cost for each message is 9 ns more than today against the enum's 13 ns; elsewhere the two are within noise of each other. An enum also asks a shared owner for its bytes at each access, so an owner returning other bytes on each call would make one segment's data change. The [benchmark](../benchmarks/read-into/readme.md#results-one-build-b8595f5-hana-2026-12-10) records both.

### Measurements with the implementation

After the first body buffers round left small messages 5–21% slower than `main`, profiles on hana found the causes, and fixes brought them level with `main`, keeping the 4–8 KiB channel writes 14% faster; the [profiles](../benchmarks/bodies/profiles-body-buffers-20261215.md), the [bodies results](../benchmarks/bodies/readme.md#results-body-buffers-after-the-small-message-fixes-hana-2026-12-14-and-15) and the [proxy's](../benchmarks/client/proxy-body-buffers-20261215.md) record them, with what is open: 64 KiB responses 4–5% slower than `main`, and the first round's 1 MiB margin lost to where storage lies, not to work per message. A round on 64 KiB responses, which the user asked for on 2026-12-15, boxed an end's trailers, kept a list's first segment inline and built one-chunk bodies directly, bringing them to 1.1–1.9% more instructions than `main` ([results](../benchmarks/bodies/readme.md#results-body-buffers-after-the-64-kib-fixes-hana-2026-12-15)).

**Open observation: placement.** Where the buffers' storage lies relative to the bodies being copied moves responses by a few percent, with the same instructions, cycles and cache and TLB misses counted per response. A buffer's first storage at what its first use asks for makes 64 KiB responses 5.4–7.5% faster and 1 MiB responses 2.2–4.1% slower than at the read size, all apart; the user accepted 1 MiB responses as level with `main` on 2026-12-15, and the first storage stays at what its first use asks for. Owned 64 KiB responses cost 7.1% more than `main` after the other cases in the same process, apart, and the same as `main` measured alone. A round on 2026-12-15 isolated the mechanism for them ([profiles](../benchmarks/bodies/profiles-body-buffers-20261215.md#the-placement-and-pool-round)): the case run before decides it, either way, by where glibc places the benchmark's own 64 KiB body relative to the sink, which 4K aliasing in the sink's copy then slows; it is not the dynamic mmap threshold or trimming, and under jemalloc the two builds are level. The allocation is the application's, so the library has no principled fix; measured each in a process of its own, 64 KiB responses cost 0.5–2.6% more than `main`, overlapping. The same round gave a pool lease from which nothing was split a fast way to empty, without reclaiming its slot, which brought pooled 64-byte channel writes level with `main`.


The first step, both traits on frames, measured on hana against `main`, with its other services stopped, with [the bodies benchmark](../benchmarks/bodies/readme.md#results-the-first-step-hana-2026-12-11):

- **Reads** of 64 MiB request bodies take 21–36% less time at equal frame sizes, with as many transport reads, and chunked bodies of 8 KiB chunks 10–11% less; **forwarding** through the writer 13–21% less.
- **Responses** built for each response take 40–49% less from 64 KiB up, shared rather than cloned; cached and static responses cost the same, within 3%. At 1 KiB, responses cost 5–9% more, 23–42 ns, likely the writer reading each body through its frame and then copying it into its separate batch buffer, not measured apart, which the second step replaces.
- **Small requests** cost about the same with a frame kept, or 9% less chunked; a frame created for each `Content-Length` request costs 8% more, as decided.
- **The hello benchmark**, a recorded 10-round campaign of `http-closed` with a predeclared rule, has no variant regress: each median change in server CPU time per request and median service time is within the range between two builds of `main`. The epoll server's, +2.3% and +3.1%, were worse in 9 and 8 of 10 rounds, consistent with the small responses' cost. **The client benchmark's** requests per second changed −4.8% to +1.3%, each run's range overlapping `main`'s, against −1.0% to +0.6% for Hyper.

The second step, HTTP/1's writer reading bodies into its batch frame, measured on aiko against the first step and before body frames with [the bodies benchmark](../benchmarks/bodies/readme.md#results-the-second-step-aiko-2026-12-12), since hana was busy:

- **Responses** of 1 KiB cost 9–14% less than in the first step and 5–9% less than before body frames, so the first step's cost to small responses is recovered; 64 KiB responses 4–7% less than in the first step.
- **Forwarding** a chunked body costs 19–26% less than in the first step, in one write per read rather than two or three; a `Content-Length` body measures 3% more, with 5% fewer instructions, and its cycles depend on where the frame's data starts, from 13% below the first step to 8% above it for 0 to 64 bytes of room in front, with the writer's work unchanged: an alignment effect whose cause is not isolated.
- **The hello benchmark**, a recorded 10-round campaign of `http-closed` against the first step with the same predeclared rule, has no variant regress: the epoll and io_uring servers' CPU time per request and median service time fell 2.2–2.7%, better in all 10 rounds, about as much as before body frames' 1.4–2.2%; the server on Tokio's runtime fell 1.2–1.5%, and Hyper's, which no tree changes, 2.0–3.1%, so the differences between them are within the campaign's noise. **The client benchmark** changed −1.0% to +1.4% against the first step, as Hyper's −1.6% to +0.4%, and is 1.0–2.1% below before body frames until the third step changes the client.

The third step, the client reading responses into the caller's frame, measured on aiko against `main` with [the client benchmark](../benchmarks/client/response-frames-20261213.md), each case's five runs apart from `main`'s:

- **Responses** cost 17–20% less client CPU at 1 MiB and 7–10% less at 64 KiB over cleartext, consistent with removing the copy from the generator's owned frame; boxing the reads that wait costs less than that copy did. Over TLS, which copies regardless, they cost 3–6% less.
- **Responses of 11 bytes,** whose data comes with the head and is taken without a box, cost 4–8% less, consistent with removing the generator's owned frame for each response, not isolated.
- **Uploads,** measured on hana with [the client benchmark](../benchmarks/client/upload-frames-20261213.md):
  - Before vectored writes, chunked uploads through `WritableRequest::write` cost 31–46% less client CPU than on `main` over cleartext, and 13–17% less over TLS. Fixed-length uploads cost about the same.
  - Vectored writes, with imperative writes sent from the caller's frame, cut a further 2–10% for `base-open`. `base-call`'s uploads stay level, once a write with only one slice of data uses a plain `write`: a vectored send of one slice had cost 1–5% more over TCP.
- **Proxying**, between the client benchmark's client and its origin over cleartext, measured on hana with [a proxy on these crates](../benchmarks/client/proxy-20261213.md): the proxy's CPU per forwarded request is 7–17% lower than before the third step, in every case apart, for requests without bodies, 1 MiB responses, 1 MiB uploads with and without a declared length, and 64 KiB each way.

Frames on base-scheduler's buffer, with HTTP/1's writer framing each batch's chunk with slices beside it, measured on hana against `main` with [the bodies benchmark](../benchmarks/bodies/readme.md#results-frames-on-base-schedulers-buffer-hana-2026-12-13) and [the client benchmark's proxy role](../benchmarks/client/proxy-buffers-20261213.md), five runs of each:

- **Reading, forwarding, small requests and responses** cost the same as before, every case's runs overlapping but two, 64 KiB frames reading a `Content-Length` body, 3.8% less, and static 64 KiB responses, 1.7% more, with 1–7% fewer instructions in the cases counted.
- **Chunked forwarding of 8 KiB chunks** costs 6.4% less, consistent with one chunk per batch.
- **The channel** costs 5.1% less for 64-byte writes and 6.2% more for 16 KiB writes, where each shared storage is replaced by a new allocation and `Arc` rather than a copy into one new vector.
- **Room in front** of the writer's batch has no measurable effect on hana, 0.7–1.0% with overlapping runs.
- **The proxy's** CPU per forwarded request is the same as before in every case, within −3.0% to +2.3%, with overlapping runs.

Bodies read into base-scheduler's `StreamBuffer` and returning `Next`, with `take_front` copying small pieces, measured on hana against `main` with [the bodies benchmark](../benchmarks/bodies/readme.md#results-stream-buffers-hana-2026-12-13) and [the client benchmark's proxy role](../benchmarks/client/proxy-stream-buffers-20261213.md), five runs of each, with heap storage and with buffers the harness keeps pooled:

- **Reading, small requests and forwarding** cost the same as `main`, every case's runs overlapping, except 64 KiB reads of a `Content-Length` body, 3.7% less, and forwarding 8 KiB chunks, 4.6% less.
- **Responses** of 64 KiB given to the writer, cached or static, cost 8–11% more, with runs apart: a given segment after the head shares the batch's own data into a segment of its own first. Built 1 KiB responses cost 4.0% more, with 1% fewer instructions; the cause is not isolated.
- **The channel** costs the same as `main` with heap storage, −5.3% to +0.3%, with overlapping runs: copying small pieces leaves 64-byte writes level, where sharing them had cost 5.1% less, and 16 KiB writes, which had cost 6.2% more, cost 5.3% less. With pooled storage, 8 KiB and 16 KiB writes cost 11–12% less, with runs apart. Sixteen 64-byte writes keep 1,936 bytes alive in a channel limited to 1,024 bytes, where sharing kept 263,600.
- **The proxy's** CPU per forwarded request is the same as `main`'s in every case, within −1.4% to +2.9% with heap storage and −0.8% to +1.8% pooled, with overlapping runs.

After base-scheduler's `StreamBuffer` came to keep data given after its own data behind it without sharing the own data, and HTTP/1's writer to send a chunked body's last chunk with its batch, measured the same way against `main` at `0d1ec075` with [the bodies benchmark](../benchmarks/bodies/readme.md#results-given-data-after-own-data-hana-2026-12-14) and [the proxy role](../benchmarks/client/proxy-stream-buffers-20261214.md):

- **Responses** of 64 KiB given to the writer, cached or static, cost +3.0% and +0.7%, with overlapping runs, where they had cost 8–11% more with runs apart.
- **Built and static 1 KiB responses** measure the same as `main` in the timed runs, with overlapping runs, but take 5–7% more cycles per response in the counted runs, for the same instructions, with about twice `main`'s instruction-cache misses in the default build; with fat link-time optimization the misses are close and about 7% more cycles remain. The cause is not isolated, and this case remains open.
- **Everything else** in the bodies benchmark measures the same as `main`, with overlapping runs, except 64 KiB `Content-Length` reads, 6.0% less, and pooled 8 KiB channel writes, 14.1% less, both with runs apart.
- **The proxy's** CPU per forwarded request is the same as `main`'s, within −3.6% to +1.8% with overlapping runs, except 1 MiB chunked uploads, 2.2–4.5% more, with runs apart with pooled storage, and a 1 MiB upload at concurrency 32, 2.7% more, with runs apart. Chunked uploads cost the same as with the previous build, within ±1.4%, so they are the stream buffers' cost on that path, not this step's, and remain open.

After the final review round, which wrote the head with one branch per field, sent a chunked ending without trailers as a slice of its own and cut `write_response`'s future from 1,568 to 1,288 bytes, against `main`'s 1,352, measured the same way with [the bodies benchmark](../benchmarks/bodies/readme.md#results-the-final-review-round-hana-2026-12-14) and [the proxy role](../benchmarks/client/proxy-stream-buffers-final-20261214.md), in a noisier session:

- **1 KiB responses** cost +0.7% to +4.6%, with overlapping runs; static ones take the same cycles per response as `main`, built ones about 4% more for the same instructions, and the instruction-cache misses are `main`'s.
- **Responses of 64 KiB**, cached or static, cost +1.3% to +9.2%, with overlapping runs, the same cycles per response within ±5%.
- **Built 64 KiB responses** measured +5.9% with overlapping runs, then +13.3% with runs apart in ten more runs, and +1.7% with overlapping runs, the previous build +2.9%, when run again in the same way; the cause of the +13.3% is not isolated, and this case is open.
- **The proxy's** CPU per forwarded request is the same as `main`'s, within −3.9% to +2.6%, except 1 MiB chunked uploads at concurrency 32, +2.5% with heap storage and +1.3% pooled, with runs apart, which remain open; the 1 MiB upload at concurrency 32 is now the same as `main`'s.

Bodies read into base-http's `BodyBuffer` on base-buffer, with a limit for each read, measured on hana against `main` at `0d1ec075` and the reviewed `buffer-frames` branch with [the bodies benchmark](../benchmarks/bodies/readme.md#results-body-buffers-hana-2026-12-14) and [the client benchmark's proxy role](../benchmarks/client/proxy-body-buffers-20261214.md), five runs of each, with heap and pooled storage:

- **Faster:** channel writes of 4 KiB and 8 KiB, 12.5–21.8% less than `main` and 8.7–14.6% less than `buffer-frames`, apart, since a queued piece is given to the reader's buffer as it is; 1 MiB cached and static responses, 2.6–4.3% less than `main`, apart.
- **Slower, open:** small requests, 4.9–11.1% more than `main` and 4.2–6.6% more than `buffer-frames`; 1 KiB responses, 10.2–12.1% more than `main` and 6.9–7.5% more than `buffer-frames`, with 9% more instructions; 64 KiB responses, 5.3–13.0% more than `main`; 64-byte channel writes, 20.6% more; chunked reads of 8 KiB chunks, 4.3–4.4% more; all apart but the shared 64 KiB response. These are costs per message and per piece, not isolated, since neither host allows a sampling profile.
- **The proxy:** the same as `main` with heap storage, within −0.1% to +3.0%, apart only without bodies at concurrency 32, +2.9%; with pooled storage +1.0% to +5.1%, apart in four of ten cases. The 1 MiB chunked uploads that were open after the previous round cost the same as `main`, within +0.9% to +1.7%.

Each step of the implementation measures, as its exit evidence, the first step including a Miri job in CI and frames created per request for `Content-Length` and chunked bodies, since between chunks a body does not know what it needs and a new frame allocates its read size: reads over a loopback socket and over TLS; small requests read into a reused frame, which the prototype brought to chunks' cost with `try_read`; a channel producer feeding HTTP/1's writer; small requests per second, with the hello benchmark; tiny framing units, 1 KiB chunks; the decoder through its frame, its memory per connection under adversarial headers, and its first large message on a fresh connection; allocation counts; the client's `call`, uploads and responses; and a proxy forwarding between two HTTP/1 connections, with `Content-Length` and chunked output, counting system calls.

### Measurements of the fourth step

Measured on hana on 2026-12-16, after the fixes the user asked for on 2026-12-15, five runs alternating between `main` and the fourth step on base-buffer 0.1.1, each case in a process of its own, with the [session benchmark](../benchmarks/websocket/readme.md#session): a server reading a client's masked frames from an upgraded HTTP/1 connection's input body, into a pushed vector on `main` and into the decoder's input on the fourth step, with glibc's default allocator settings. hana's jump erratum moves hot loops by up to 20% between builds, so each build was measured as built and with branches kept within 32-byte boundaries. [Results](../benchmarks/websocket/readme.md#results-the-decoders-fourth-step-after-the-fixes-hana-2026-12-16).

- **Copies.** Each received byte is copied once beyond the transport, by the read, rather than twice, and a message spanning reads is not copied again to be assembled; a large kept message is shared rather than copied. Allocations fall from one per 16 KiB read to none.
- **Messages.** With branches aligned, every case costs less than on `main` but small kept messages: 13–31% for messages of one frame, read borrowed or kept from 1 KiB, 6–22% for fragmented ones, 33–42% for ASCII text and 12–27% for text beyond ASCII, all apart. As built, text beyond ASCII from 125 bytes measures 6–20% more, a layout effect of the erratum, with 1% fewer instructions.
- **Small kept messages** cost 7–10% more at 16 bytes, apart, and 1–4% more at 125 bytes, overlapping: 35 more instructions and 5 more loads blocked from store forwarding per message, from building the 64-byte `SharedBytes` and then moving it. They cost 36% and 17% more before the fixes.
- **Text.** Masked ASCII text is unmasked and checked in one pass, so checking is 16–21% of the time for ASCII messages of up to 125 bytes and 1–6% from 1 KiB; text beyond ASCII, checked by std's `str::from_utf8`, spends 79–90% of its time there from 125 bytes. The fused pass is set aside for 64 text frames after it finds text beyond ASCII, which it would only add work to.
- **Storage.** With lazy shrinking, repeated 1 MiB messages cost 26% less than on `main`, where they had cost 2.7 times as much when the storage returned to the read size after each and glibc mapped each regrown block afresh; kept, they cost 27% less, the next message moving to storage as large rather than growing it again.
- **Owned chunks.** The codec benchmark gives the decoder a stream cut every 64 KiB, as owned chunks, so a chunk almost never ends with a frame, and `adopt` copies it after the part of a frame the last left: frames of up to 64 bytes cost 3–19% less, but unmasked messages of 1 KiB to 64 KiB up to 2.7 times as much, where `main` copied only a frame spanning two chunks. Measured again on 2026-12-16 after base-buffer's compaction rule, 1 MiB messages cost 5% less masked and 2% more unmasked, where they had cost 30–57% more, and reading the stream into the input, the comparison with tungstenite and fastwebsockets, costs 8–23% less than `main` at every size. Sessions read into the input, and copy neither way. [Results](../benchmarks/websocket/readme.md#results-fed-only-through-the-input-hana-2026-12-16).
- **Bodies.** base-buffer 0.1.1 changes no bodies case: within ±2%, all overlapping, against 0.1.0.

## Decisions

- **Reading into the caller's storage.** Decided by the user on 2026-12-09: copying should not be the default, so a body is read into storage its caller owns, as a `read` system call is.
- **Aligned with streams.** Decided by the user on 2026-12-09: bodies align with Base's stream interfaces, owned data leaves the body traits, and the design is measured before it is accepted. Since the frame, reads and writes take frames rather than slices, and bodies meet streams through the adapter, which a borrowed frame makes free of copies of its own.
- **Pulled.** Decided by the user on 2026-12-09, after an independent review, over bodies that hold their data pushing it through `Streamable` on every message: bodies stay pulled, and streamables stay for switched exchanges.
- **The end and trailers in the read.** Decided by the user on 2026-12-09: each read reports the end, on the last data when known, and the trailers, rather than leaving them to a separate call.
- **Framing units.** Decided by the user on 2026-12-09: a read may stop at a framing unit, and may take several queued units, rather than never crossing one.
- **The decoder's growth.** Decided by the user on 2026-12-09: the decoder's input grows in bounded steps past the input received.
- **A frame the caller owns, `read(&mut Frame)`.** Decided by the user on 2026-12-09, after asking whether lending inverted the contract: the caller owns a frame and lends it to each read, which fills it by copying or by taking the body's data; the frame is a declared type whose storage is hidden; and `read` is the one read method. This supersedes four decisions made earlier the same day about a body lending its own storage: that `None` from `lend` meant nothing to lend at the moment, that `LentBody` would never lend, that `consume`'s default would panic, and that the client would move the request body with its upload; and it makes the decoder's mode, chosen when it is created, unnecessary, since `push` and reads both feed its frame.
- **`body::Frame`.** Decided by the user on 2026-12-09, for the read's result, as hyper's `http_body::Frame`; the frame the caller owns takes the name.
- **Shared and static storage.** Decided by the user on 2026-12-09, after the third review: a frame's storage includes shared handles and static slices, taken without copying, so cached and static responses stay free of copies and a rewindable body keeps its data, rather than copying them on every response.
- **The own buffer and read size.** Decided by the user on 2026-12-09: a frame keeps its own buffer apart from data given to it, returning to it once given data is drained, and has a read size, 16 KiB by default, that its spare room always offers, growing past it only when its owner reserves more.
- **The writer's frame as its batch buffer.** Decided by the user on 2026-12-09: the HTTP/1 writer's frame is also its batch buffer, and a frame copies given data below its threshold, the batch size, rather than always taking it.
- **Writing from a frame.** Decided by the user on 2026-12-09: a writable body takes data from a frame, `write(&mut Frame)`, with a channel taking data a body gave without copying and copying from the frame's own buffer, rather than accepting slices as `WritableStream` does.
- **Room in front.** Decided by the user on 2026-12-09: a frame's own buffer keeps room its owner declares in front of its data, through emptying, compacting and resetting, so a writer sends a chunk's size line with its data in one write.
- **Own data and one given segment.** Decided by the user on 2026-12-09, after the prototype showed that a frame holding a response head would otherwise copy a large body given after it: a frame's data is its own buffer's data followed by at most one given segment, read a segment at a time and gathered only by owners that need it contiguous, rather than the writer sending its batch before every read or copying the body.
- **Borrowed frames.** Decided by the user on 2026-12-09, after asking whether the frame could serve a body read as a stream without copying: a frame can borrow its caller's slice as its storage, so the stream adapter reads a body straight into the caller's slice, rather than adding a second read method, `read_into`, which the user had chosen a moment before.
- **Writers send given segments first, and the own buffer shrinks back.** Decided by the user on 2026-12-10, after the fourth review: HTTP/1's writers send a given segment before adding anything after it, and a frame's own buffer returns to its read size and room in front once it empties after growing past them, keeping only room its owner reserved.
- **A slot for the first chunk's size line.** Decided by the user on 2026-12-10: a chunked message's first chunk, after the head in the writer's frame, has its size line in a slot reserved after the head and filled once the size is known, moving the head to close the gap, rather than a size line with leading zeros or the head in a separate write.
- **Full frames.** Decided by the user on 2026-12-10: a frame reports `is_full`, true for a borrowed frame holding a given segment or with its slice filled, and a read adding several pieces stops when it is full.
- **The first allocation.** Decided by the user on 2026-12-10: `spare_up_to` takes the body's expected need, so a new frame allocates only what the body needs, up to the read size, rather than requiring owners to keep frames or pooling them.
- **Thresholds per owner.** Decided by the user on 2026-12-10: `with_threshold` is public, frames that hand data on use 0, so owned buffers move through channels and into the decoder without copies, and the threshold defaults to the read size, rather than a fixed 16 KiB.
- **Small requests as a condition of acceptance.** Decided by the user on 2026-12-10: small requests read into a reused frame must be shown no slower than by chunks before the design is accepted, with a synchronous `try_read` tried and profiles recorded.
- **Segment representation.** Decided by the user on 2026-12-10, after measuring both: a given segment keeps its address and length beside its owner, as `Bytes` does, which kept responses of 64 B pieces within 3% of today in the first measurement and 7% in the single build, rather than kinds of an enum, which cost 23% and 50% more, so `base-http` allows `unsafe` code in the frame's module alone, rather than forbidding it.
- **`try_read`.** Decided by the user on 2026-12-10, after it met the small-request condition: `ReadableBody` gains a provided, synchronous `try_read`, never ready by default, which consumers call before `read`, rather than relying on making `read` alone cheaper.
- **Frames per request.** Decided by the user on 2026-12-10, after the fifth review: a frame created for each request, as a handler parsing a body creates one, costing 3–4% more than chunks with `try_read`, is accepted and measured again in the first implementation step, rather than the server lending handlers a frame or extending the acceptance condition.
- **A read limit apart from the read size.** Decided by the user on 2026-12-10: a flow-controlled owner limits each read with `set_read_limit`, which leaves the read size, and so the own buffer, unchanged, rather than lowering the read size, which would shrink and regrow the buffer as credit changes.
- **The decoder's retained buffer.** Decided by the user on 2026-12-10: the WebSocket decoder retains its grown buffer up to a configurable cap, 1 MiB by default, through `retain`, rather than retaining up to the message limit or regrowing for every large message.
- **Guarding the `unsafe` code.** Decided by the user on 2026-12-10: a compile-time assertion that owners are `Send` and `Sync`, the invariant that no owner keeps its bytes inside itself in the safety comment, a Miri job in CI with adversarial cases, and the reason for not using `bytes::Bytes` recorded.
- **Slots tracked by the frame.** Decided by the user on 2026-12-10: the frame tracks its one open slot through compaction and `prepend`, with `slot(width)` and `fill_slot(bytes)`, rather than a token that `prepend` would invalidate.
- **Acceptance.** Decided by the user on 2026-12-10, after the sixth review found nothing blocking: the design is accepted as recorded here, and implemented in four measured steps, the first being `Frame` with cached segments, `read(&mut Frame)` and `try_read` across every body and consumer.
- **Both traits in the first step.** Decided by the user on 2026-12-11: the first step changes both body traits, `read(&mut Frame)` with `try_read` and `write(&mut Frame)`, with the channel and forwarding, so that the traits break once and nothing copies frames into owned chunks meanwhile, rather than changing reading first and writing with the writers; the HTTP/1 writers' batch frame, slots and giving are the second step, the client's sink frame and erased reader the third, and the decoder the fourth.
- **A public shared handle.** Decided by the user on 2026-12-11, after asking whether the frame was itself such a handle: the frame is the container its owner lends to reads and writes, and the given segment it holds is the content, an immutable handle cheap to clone, which becomes public as `body::Shared`, built without a copy from `Vec<u8>`, `&'static [u8]`, `Arc<[u8]>` or any `Arc` of bytes; `BufferedBody` and the channel store it and lose their type parameter, and the frame takes it through one `give_shared`, rather than keeping it private with constructors for each kind, or keeping `BufferedBody` generic over a trait for giving chunks.
- **An opaque segment.** Decided by the user on 2026-12-11, after an independent review noted that a public enum of owned and shared data showed how the frame stores its data: `Segment` is an opaque type, read as bytes, converted into a `Vec<u8>`, and built from a `Vec<u8>` or a `Shared`, so the frame can later hold pooled or kernel-provided buffers without a breaking change.
- **Small responses until the second step.** Decided by the user on 2026-12-11, after the first step measured 1 KiB responses 5–9% slower, 23–42 ns, with HTTP/1's writer reading each body through its frame into its separate batch buffer: the first step is merged as it is, the second step, making the frame the batch buffer, follows next, and no release is made between them, rather than adding a shortcut the second step would remove or merging both steps as one change.
- **Sending before a read that may wait.** Decided by the user on 2026-12-12, for the second step: a read into the writer's frame holds the frame while it waits, so the batch cannot be sent during it. The writer takes what `try_read` adds, and when it adds nothing, sends the batch, then starts the read and keeps it to its end, rather than dropping a read that waits to send the batch and reading again, which would cancel transport reads, or reading into a second frame, which would copy. A body batches only what its `try_read` reports, so bodies report there whatever is ready without waiting.
- **A batch sent once it reaches 16 KiB.** Decided by the user on 2026-12-12, for the second step: the writer sees a read's size only after it is in the frame, so the batch is sent once it holds 16 KiB, and a write passes that by at most one read, rather than limiting each read to the room left, which would make the first read after a head too small to read the transport directly.
- **No readiness hint.** Decided by the user on 2026-12-12, after the second step left `ReadableBody::is_ready` with no caller: the method is removed, so a body reports what it has ready in one way, by adding it in `try_read`, rather than keeping a hint that writers no longer consult and that could drift from what `try_read` does.
- **Uploads read into the sink's frame.** Decided by the user on 2026-12-12, for the third step: the client reads a request body into a frame the request's sink owns, and HTTP/1's request writer writes from it, rather than reading into the writer's batch frame through a new in-place interface. A proxy forwarding a request body then reads the downstream socket into the sink's frame and writes it to the upstream socket from there.
- **Writes sent from where they are.** Decided by the user on 2026-12-12, for the third step: HTTP/1's imperative `write` sends the caller's frame data from where it is, at any size, so that a proxied body is copied by no code of its own in either direction on a cleartext connection. As first decided, a chunk's size line went in the room in front of the frame and its closing line after the data; [vectored writes](#decisions) replaced both. Encryption, by TLS or QUIC, copies data regardless.
- **Dropping a pending read.** Noted on 2026-12-12: base-scheduler's io_uring stream reader waits for readiness and then receives synchronously into the caller's buffer, so dropping a pending read drops a readiness wait, whose registration stays active, rather than cancelling a submitted receive. The decision on sending before a read that may wait was taken believing otherwise; its other reason, keeping the started read, stands.
- **Erased bodies box their reads.** Decided by the user on 2026-12-13, after the third step found that a response read dropped when pending loses its wakeup, which the design for the client's responses had missed: a body whose type is erased boxes each read that may wait, through an object-safe form of `ReadableBody` in `base-http`, rather than base-scheduler keeping the wakers of dropped waits, which would change every backend's notifications and wake tasks that had stopped waiting, or the response body reading into the connection's buffer and copying from it.
- **One rule for erased types.** Decided by the user on 2026-12-13, after a review of the exceptions the third step had gathered: a write through a hidden type is boxed as a read is, so the client's imperative request writes send from the caller's frame rather than copying it into the sink's, and `try_read` takes only what is in memory, performing no I/O, so that every erased read tries it before boxing.
- **Vectored writes.** Decided by the user on 2026-12-13, replacing closing lines deferred across writes, decided earlier that day: `base-endpoint`'s `WritableStream` gains `write_vectored`, which base-scheduler's sockets already provide, and HTTP/1's direct writes send a chunk's size line, its data wherever it lives and its closing line in one transfer, as the writer's batch sends its own buffer and given segment. Every chunk is then sent whole, so no peer waits for a closing line; data given to a frame needs no copy to join its framing; and `Frame::for_writing` with its room in front, `prepend_contiguous` and the deferral, which had worked around the lack of a vectored write, are gone. HTTP/1's batch keeps its own room in front for a chunk read into it.

### Bodies on base-scheduler's `StreamBuffer`

Decided by the user on 2026-12-13, settling the proposed frame on base-scheduler's buffer: bodies are read into and written from base-scheduler's `StreamBuffer`, re-exported from `body` with `SharedBytes`, rather than a frame or storage of base-http's own, and base-http forbids `unsafe` code. It supersedes the decisions on own data and one given segment, the segment representation and `unsafe` code in base-http, the opaque segment, whose role `SharedBytes` takes, and the public shared handle, which is base-scheduler's.

### No borrowed storage

Decided by the user on 2026-12-13, settling the proposed removal of borrowed frames: a buffer always owns its storage, with no lifetime, no borrowed slice and no `is_full`, so a stream adapter copies once from its buffer into the caller's slice. It supersedes the decisions on borrowed frames and full frames.

### One chunk per batch, framed by slices

Decided by the user on 2026-12-13, settling the proposed removal of room in front and slots: HTTP/1's writer sends the data read into a batch as one chunk, whose size line and closing CRLF are slices beside its data in one vectored write, and a buffer has no room in front or slots. Ready reads batched together are one chunk. It supersedes the decisions on room in front, the slot for the first chunk's size line and slots tracked by the frame.

### The channel queues with `take_front`

Decided by the user on 2026-12-13, settling the proposed sharing of a producer's storage: `BodyWriter` queues a buffer's data with `take_front`, so given data moves without a copy, large pieces of the producer's own storage are shared, and small ones are copied, as `take_front` decides. The byte limit keeps counting data bytes, and trailer bytes, not the storage they hold; copying small pieces keeps that storage near the limit.

### The decoder's input is a `StreamBuffer`

Decided by the user on 2026-12-13, settling the proposed decoder input and dependency, the paused fourth-step decisions 4 and 5: the WebSocket decoder keeps its input in a `StreamBuffer` of its own, so its `wire` module depends on base-scheduler and not on base-http, a session reads its input body into that buffer, and a message the application keeps is taken with `take_front`, rather than keeping the input in a vector or in a base-http type.

### Reads return the end

Decided by the user on 2026-12-13: `Frame` is removed. `read` takes a `StreamBuffer` and returns `Next`, `More` or `End` with any trailers, `try_read` returns `Option<Next>`, and `WritableBody::write` takes the end alongside the buffer, by value. After the end, reads return `End(None)`, so trailers come once; at a read limit of 0, a read returns at once, `End` if the end is known without input and otherwise `More`, and `try_read` returns `None`; between bodies, the owner clears the buffer and resets its read limit. It supersedes the decision on the end and trailers in the read, in that a read returns them rather than recording them in a frame, the decision naming `body::Frame`, and the proposed dereferencing of frames to buffers, since there is no frame.

### Erased reads at a read limit of 0

Decided by the user on 2026-12-14: `ReadableBody::try_read` reports everything the body knows without waiting, including a known end, so a body that knows its end at a read limit of 0 returns it from `try_read`; and an erased read never changes a body's answer: it returns `try_read`'s answer when there is one and otherwise performs the body's own read, boxed, at any read limit, so it is correct for bodies that keep the default `try_read`. Answering `More` at a limit of 0 without the read, which saved the box, was declined, since a body that knows its end only in `read` would have reported more data.

### Buffers in base-buffer

Decided by the user on 2026-12-14, after reviewing base-scheduler's fused buffer: buffers move into a crate of their own, `base-buffer`, with `StreamBuffer` one contiguous region with a cursor, `SharedBytes` and `SharedBytesList`, and base-scheduler keeps only its read primitives and pool, gaining `BufferLease::split_to`, `is_unique` and `reclaim` so pooled storage can share a slot's data. It supersedes the decision on bodies on base-scheduler's `StreamBuffer`, in where the buffer lives and in its holding given segments, the decision on thresholds per owner, since given data is never copied, and the decision on the decoder's input, in that its `wire` module depends on base-buffer rather than base-scheduler.

### The body buffer

Decided by the user on 2026-12-14: bodies are read into and written from base-http's `BodyBuffer`, given data in a `SharedBytesList` followed by own data in a `StreamBuffer`. Giving moves own data into the given list first, `segments` yields the given data then the own data, `advance` crosses both, and reads from a source fill the own storage.

### A limit for each read, and `Read` and `End`

Decided by the user on 2026-12-14: `ReadableBody::read` takes the buffer and a limit and returns `Read { size, end: Option<End> }`, with `End { trailers: Option<Fields> }`; `try_read` takes the same and returns `Option<Read>`, reporting everything known in memory, including a known end; `WritableBody::write` and `BodyWriter::write` take `Option<End>`. A read adds nothing only when its limit is 0 or the body has ended, after the end reads return `Read { size: 0, end: Some(End { trailers: None }) }`, and a known end is reported even at a limit of 0. Buffers keep no read limit. It supersedes the decision on reads returning the end, in `Next` and in the read limit kept by the buffer, and the decision on a read limit apart from the read size, whose aim, leaving the read size unchanged, the parameter keeps.

### The writer's head and body buffers

Decided by the user on 2026-12-14: HTTP/1's writer keeps a `StreamBuffer` for heads, framing and trailers and a `BodyBuffer` for the body, and sends the head, the chunk's size line, the body's segments, its closing CRLF and the ending in one vectored write; batching ready reads into one chunk stays the writer's. The fixes of the final review round stay: the ending goes in the same write, a flush refuses poisoned output, and `write_response`'s future stays small. It supersedes the decision on the writer's frame as its batch buffer.

### Writers read without a limit

Decided by the user on 2026-12-14: HTTP/1's writer and the client's upload read bodies with no limit, `usize::MAX`, rather than the batch size. A body holding its data then gives each chunk whole, without a copy, so a large cached or static response is one chunk sent from where it is rather than many chunks of 16 KiB each with framing and a write of their own; a body reading a source still reads at most its buffer's read size, and the batch size still decides when a batch is sent. A body that reports other than it added, or adds nothing without ending, fails the message, since the writer measures what each read added rather than trusting the report.

### Copying small given data

Decided by the user on 2026-12-15, after profiling the small-message costs ([profiles](../benchmarks/bodies/profiles-body-buffers-20261215.md)): `BodyBuffer::give` copies data of at most 1 KiB, or of the read size when smaller, after the own data, rather than always keeping it as a segment of its own, moving the own data before it, and HTTP/1's writer sends a ready body of at most 1 KiB right after its head in one write; both thresholds stay internal. A segment costs its 64-byte handle moved into the list, a slice of the vectored write and a drop after it, more than copying 1 KiB; small pieces given one after another then gather in one region, and the order is kept, since own data comes last. With it, HTTP/1's writer reads a ready body of a known length of at most 1 KiB straight after the head, so it is copied once and the message goes out in one write. Measured on hana, five runs alternating, against the same build without either: 1 KiB responses cost 2.7–4.8% less, apart but the static one, 64-byte channel writes 10.1% less and 1 KiB writes 1.8% less, apart, and both bring those cases level with `main`; 4 KiB writes cost 4.5% more, overlapping, and 8 KiB writes 0.9% more, apart, both still 14–16% less than `main`. `BodyBuffer::from` keeps its one piece as given whatever its length, and a body giving a part of its chunk copies a small part by reference, without a handle. It supersedes the line of the 2026-12-14 body buffer design that there is no threshold below which giving copies.

### Each bodies case in a process of its own

Decided by the user on 2026-12-15, after the placement round: the bodies benchmark measures each case in a fresh process of its own, starting one for each selected case, and `BODIES_SAME_PROCESS` keeps the single process of earlier rounds. In one process, the cases before a case leave the heap in a state that decides where its data lands, which moved owned 64 KiB responses by up to 13.5% either way between `main` and `body-buffers` with the same work; a fresh process measures a case as an application starting fresh would, whichever cases ran before or are selected. Measured both ways once on hana ([results](../benchmarks/bodies/readme.md#results-each-case-in-a-fresh-process-against-one-process-hana-2026-12-15)): no case's work changes, but its placement does, moving cases by a few percent either way, 64 KiB static responses from +6.2% against `main` to +0.7%, 1 KiB responses from −1.1% to −2.9% to +0.4% to +3.4%, all overlapping; only `body-buffers`' 4–16 KiB channel writes stay apart, 7.3–15.3% faster. Rounds before the decision stay as recorded.

### The decoder's reading and what it found

Decided by the user on 2026-12-13, the fourth step's open decision 1: the decoder decodes with `decode_message` and `decode_event`, which return `Result<bool, ProtocolError>`, whether they found something, and the application reads what was found with `message(&self)` and `event(&self)`, borrowed until the next call to decode; `next_message` and `next_event` stay, as wrappers doing both in one call. What was found borrows the decoder immutably, so the application can look at it more than once, and can take it with `take_payload`, without holding a borrow that the next read into the input would conflict with.

### The decoder's partial units

Decided by the user on 2026-12-15, the fourth step's open decision 2, as proposed on 2026-12-14: the decoder keeps no partial units in fixed arrays of its own. With its input contiguous in a `StreamBuffer`, an incomplete header or character stays where it arrived and is parsed again when more arrives, with `Header::parse` and `utf8::split`, and a control frame between fragments is taken from the buffer like any frame, so fixed arrays would only copy what the buffer already holds.

### Checking text once, optionally

Decided by the user on 2026-12-15, the fourth step's open decision 3, extending the proposal of 2026-12-14: checking text is optional and on by default. When on, each byte is checked once, as it arrives, after it is unmasked in place, with a count of the bytes checked kept across fragments, a final check that no character is left incomplete, failure at the first byte that cannot be text, and text offered as `&str`; checking the whole message again would double the work for nothing the first pass missed. When off, text is offered only as bytes, never as `&str`, with no unchecked conversion, and the application, which checks it anyway, as a JSON parser does, must fail the connection with 1007 on text that is not UTF-8, to keep to RFC 6455's section 8.1. Unmasking and checking were fused where it pays, as the decision asked: masked text is unmasked and checked for ASCII in one pass, and only text that is not all ASCII is then checked as UTF-8; after the fused pass finds text beyond ASCII, the next 64 masked text frames are unmasked and checked in two passes, which such text needs anyway.

### Compaction and the decoder's input

The fourth step's open decisions 4 and 5 were decided by the user on 2026-12-13, as [the decoder's input is a `StreamBuffer`](#the-decoders-input-is-a-streambuffer) records, with the dependency moved to base-buffer on 2026-12-14 by [buffers in base-buffer](#buffers-in-base-buffer): compaction is the `StreamBuffer`'s, which moves its data to the front of its storage when it needs room, and the `wire` module owns a `StreamBuffer` for its input, depending on base-buffer and not on base-http's body types.

### The decoder's sizes

Decided by the user on 2026-12-15, the fourth step's open decision 6, as proposed on 2026-12-14: the decoder offers `with_read_size` only, passed to its `StreamBuffer`, and the 256 KiB step is a private constant, with no `with_retained`. base-buffer has no retained room: its storage returns to the read size once it empties, and the room reserved for a frame in progress keeps a large frame contiguous, so `with_retained` has nothing to set; an owner wanting larger storage kept sets a larger read size. It supersedes the decision of 2026-12-10 on the decoder's retained buffer.

### Unchecked text as a variant of its own

Decided by the user on 2026-12-15, as proposed that day for decision 3's option: text the decoder did not check is offered as new variants, `Message::UncheckedText(&[u8])` and `Payload::UncheckedText(&[u8])`, with the option named `with_text_validation(bool)` and read with `validates_text()`. A variant of its own keeps a text message's kind, so a session still answers text with text and knows to check it, and a `match` that handled `Text` cannot take unchecked bytes for checked text by mistake; `Binary` would lose the kind, and `Text` with bytes would change every reader of checked text. The name follows the builder's `with_message_size_limit` and `with_read_size`. Adding variants to the exhaustive enums breaks code matching them, which the crate, unpublished, can still do.

### One unsafe function for text checked once

Decided by the user on 2026-12-15, as proposed that day, since decision 3 conflicted with the [WebSocket design](websocket.md#packages-and-dependencies)'s requirement that the crate forbid `unsafe` code: the crate denies `unsafe` code and allows it in one private function, which makes a `&str` of text the decoder checked as it arrived with `str::from_utf8_unchecked`, guarded by a debug assertion that checks it again in debug builds, tests and fuzzing, with a safety comment stating that the decoder's check is the precondition. Miri runs the crate's tests under both aliasing models once. Safe code makes a `&str` only by checking the bytes again, which costs a second pass over every message's text: the first measurements put checking at 22–32% of the time to read an ASCII message and 77–91% for text with many characters beyond ASCII, from 125 bytes, and checking a second time cost 26–37% more for ASCII messages and 38–74% for mixed text, measured locally. The function asserts the text is UTF-8 in debug builds, which the fuzz target and the tests run, and its safety rests on one invariant, that text is offered only up to the bytes checked and that nothing changes them while they are held. The alternative was checking again, keeping `forbid(unsafe_code)`.

### Taking what was found

Decided by the user on 2026-12-15, as proposed that day, as the one way to keep a message beyond the next read: the decoder offers `take_payload(&mut self) -> Option<SharedBytes>`, which takes the payload of what the last decode found, a message, a piece or a control frame, and releases it, with its small-message costs fixed by profiling and the interface kept. It is the `take_front` the design asks for, without exposing where in the input the message lies, and it returns the base-buffer type the decoder's input already re-exports. A large message is shared where it arrived, without a copy; a small one, or a control frame's payload, is copied into a block of its own. Profiling showed what made that cost more than a vector's copy: the decoder's general path for each message, which a path for messages in one frame now skips, base-buffer's small copy calling out of line, now inlined, and the 64-byte handle returned through memory and then moved, which blocks store forwarding, now built where it is used; a benchmark that dropped each message at once, through `black_box`, had magnified the last.

### Lazy shrinking

Decided by the user on 2026-12-15, noting that shrinking is largely unnecessary with virtual memory but that shrinking lazily makes sense: in base-buffer 0.1.1, an emptied `StreamBuffer` keeps its grown storage while it keeps being needed and shrinks only after it has stayed small for a while, with a cap, by an internal rule. Repeated 1 MiB messages had been 2.7 times as slow as `main`'s with glibc mapping each regrown block afresh; the session benchmark now measures with glibc's defaults. Its values, storage kept until 16 emptyings in a row have not needed it and returned at once above 4 MiB, as internal constants, and base-buffer's `adopt(Vec<u8>)` with `From<Vec<u8>>`, were accepted by the user on 2026-12-16.

### Pushed vectors adopted

Superseded on 2026-12-16 by [feeding only through the input](#feeding-only-through-the-input). Decided by the user on 2026-12-15: `Decoder::push` adopts an owned `Vec<u8>` as the input's storage without copying when the input is empty, copying only when earlier input is unread, and copies byte slices, through base-buffer 0.1.1's `adopt`, restoring `main`'s pushes without a copy in the common case.

### Feeding only through the input

Decided by the user on 2026-12-16, in place of the proposal below: `Decoder::push` is removed, and the decoder is fed only through its input `StreamBuffer`, with base-buffer's methods, `read_from`, `spare_up_to` and `filled` for reads, `extend` for borrowed bytes and `adopt` for an owned vector, so that every base-buffer protocol decoder is fed one way and copying is explicit in the method. `push(vec)` becomes `input().adopt(vec)`, and `push(&bytes)` becomes `input().extend(&bytes)`.

### `push` taking `Into<Cow<[u8]>>` (not taken)

Not taken: the user removed `push` on 2026-12-16 instead. Proposed on 2026-12-15: should `push` take `impl Into<Cow<'a, [u8]>>`, so that `Vec<u8>` is adopted and `&[u8]` and `&Vec<u8>` are copied, through the standard conversions? Recommended: yes. One method keeps `main`'s `push(Vec<u8>)` calls compiling unchanged and accepts borrowed bytes without a trait of the crate's own; a second method, such as `push_slice`, would be the alternative, and a byte array needs a slice, `&array[..]`.

### An append-only input (superseded)

Superseded on 2026-12-17 by [freezing checked text](#freezing-checked-text-superseded). Decided by the user earlier on 2026-12-17, after a review showed that `input()` returning `&mut StreamBuffer` let safe code change text the decoder had checked, with `data_mut` after a whole text frame or `mem::swap` and `extend` during a fragment, and then receive it from the one `unsafe` function as a `&str` that is not UTF-8, in release builds: `input()` returns base-buffer 0.1.1's `StreamBufferAppender<'_>`, which offers only additions, `spare_up_to` and `filled`, `read_from` and `try_read_from`, `extend`, `adopt`, and `lend` and `restore`, with read-only queries, so that every base-buffer protocol decoder exposes its input alike. The appender is in base-buffer rather than this crate for that reason. The unsafe function's safety comment cites it as what enforces its precondition; the fused unmask-and-check and the one guarded conversion are unchanged.

### Reading a body into the input

Decided by the user on 2026-12-17, with the appender, and kept when [freezing checked text](#freezing-checked-text-superseded) replaced it: the session layer, in the crate's `session` module, which may depend on base-http, reads an HTTP body into the decoder's input with `session::read` and `session::try_read`. They lend the input's storage to a `BodyBuffer` as its own storage for one read and take it back in a drop guard, so a read dropped while it waits loses nothing, and they copy data a body gives, as a `BufferedBody` or a channel does, into the input after what it held, in order. This replaces the `mem::swap` of the input in and out of a body buffer that sessions and the session benchmark wrote by hand, which lost the input if the read was dropped between the swaps.

### Freezing checked text (superseded)

Superseded on 2026-12-18 by [checking in the decode that offers](#checking-in-the-decode-that-offers).


Decided by the user on 2026-12-17, after a second review found two more ways safe code could reach a `&str` that is not UTF-8, both through `session::read`: a body is handed the decoder's whole input as a `BodyBuffer`, whose `data_mut`, `advance`, `clear` and `own_mut` can change checked bytes, and a read future leaked while pending never returns the input, leaving the decoder's counts pointing at bytes that are gone. In place of the appender:

1. **Freezing.** In the same decoder call that unmasks and checks a stretch of text, the decoder takes it out of the input as `SharedBytes`, with base-buffer's `share_front`, so that the input's `StreamBuffer` never writes it again while it is held; adjacent pieces of one message are joined with `SharedBytes::try_join`. A message spanning storage is copied once into the decoder's own vector; room made for a frame when its header arrives makes that rare. The unsafe conversion applies only to text the decoder took out itself, so its precondition is local to the decoder. Binary data is not frozen. The fused unmask-and-check pass stays.
2. **No appenders.** `StreamBufferAppender` and `StreamBuffer::appender` are removed from base-buffer 0.1.1 before release, and `input()` returns `&mut StreamBuffer` again; bodies keep `&mut BodyBuffer`. Changing or consuming unread input, or leaking a read, can only make the decoder read other frames or fail with a protocol error: the decoder checks that the input still holds what it counted before each decode, and when reading what it found.
3. **The session helper.** `session::read` and `try_read` keep the drop guard; a leaked read leaves the decoder an empty input of its read size, so it loses what was unread and fails with a protocol error if it counted any. A body that gives is read, after its first giving read, into a buffer of its own, and only what each read adds is copied into the input; before, each read copied all the input held, 149 ms for a 16 MiB message given in 64 KiB pieces.
4. **base-buffer.** Its design note says 0.1.0 never had the unwind-safety traits, which 0.1.1 implements, and what moving storage preserves, the data's contents and order, not its address. `clear` returning grown storage and the bounded retention of adopted vectors stay.
5. **Validation.** Tests and a second fuzz target, `hostile`, feed the decoder through `session::read` from bodies that change, consume, clear or swap the input, leak reads, and give their data, and check every `&str` the decoder offers with `str::from_utf8`; the oracle's session mode compares bodies that give and read with the model.

### Proposed: base-buffer's `share_front`, `room`, `try_join` and `copy_from_slice` (withdrawn)

Withdrawn on 2026-12-18, with freezing: nothing uses them, and base-buffer 0.2 does not add them.


Proposed on 2026-12-17, recorded in base-buffer's [buffers design](https://github.com/base-rs/base-buffer/blob/main/design/buffers.md): freezing needs a way to take the input's front shared whatever its length, since `take_front` copies a piece under 512 bytes, to join pieces taken one after another, and to ask how much room follows the data, so that the decoder copies its frozen text rather than letting a read move the input to new storage, an allocation; a decoder keeping small frozen text copies it in one allocation. All four must be public, since the decoder is in another crate. Recommended: yes.

### Proposed: small text copied rather than frozen (moot)

Moot since 2026-12-18: nothing is frozen or copied out of the input.


Proposed on 2026-12-17: should checked text of a frame of at most 2 KiB be copied into the decoder's own vector, which nothing outside the decoder reaches, rather than frozen as `SharedBytes`? Recommended: yes. Either keeps the text out of reach of whatever is done with the input; freezing shares the storage, which takes a counted handle and two atomic operations per message, and keeps the storage from starting again at its front until released. Measured locally, a 16-byte text message took 14.7 ns frozen and 13.6 ns copied, against 9.4 ns before freezing, and a 1 KiB message 47.6 ns frozen and about 42 ns copied, against 33 ns; copying costs about as much as sharing at 2 KiB. Frames larger than that are frozen.

### Freezing only what outlives a call (superseded)

Superseded on 2026-12-18 by [checking in the decode that offers](#checking-in-the-decode-that-offers).


Decided by the user on 2026-12-17, after the freezing round measured text 4–18% slower than the previous round, and refining [freezing checked text](#freezing-checked-text-superseded), which it supersedes for messages decoded within one call:

1. **Freeze only what outlives a decoder call.** Outside code can touch checked bytes only between calls. A message decoded completely within one call, one frame or all its fragments already in the input, is checked and offered in that call, and the `&str` or `Message<'_>` borrows the decoder, so `input()` cannot be called while it lives: it is borrowed from the input, as before freezing, and `take_payload` shares or copies it from the input. Only text that outlives a call is taken out of the input, when the input is handed out: text found and not yet read, and the checked prefix of a text message still incomplete, copied into the decoder's own storage when its frame is at most 2 KiB, and frozen otherwise. The `checked` precondition becomes: the bytes were checked in this call and nothing outside the decoder ran since, or they are frozen or owned by the decoder. Hostile bodies, leaked reads and tampering between calls with partial text pending must still never yield a `&str` that is not UTF-8, which the tests and the fuzz targets check.
2. **Binary pays nothing for text.** The check that input the decoder counted was not consumed outside it runs once per call, when the input was handed out since the last, on a cold path, not per message; text bookkeeping stays on the text path.
3. **Small kept messages against `main`** are profiled, and their remaining cost explained by its cause.
4. **The floor.** The WebSocket session benchmark gains a floor, the least work any decoder must do on the same input over a plain buffer, and every case is reported against it, the previous round and `main`; each cost above it is classified as work the floor cannot avoid either, a cost the interface forces, which is proposed as a decision, or an implementation inefficiency, which is fixed.

### Measured against the floor

Measured on hana on 2026-12-18, against the floor the user asked for that day, the least work a decoder must do on the same input over a plain buffer, in the [WebSocket benchmark](../benchmarks/websocket/readme.md#results-the-floor-hana-2026-12-18). Implementation costs found and fixed: the consumed-input check per message, now once per call; the fast path's header parsed through `Header::parse`, whose large return took 20 instructions, now read in place, and `Header::parse` returns an `Option`, a length with its top bit set refused by `check_length`; the fused unmask inlined into a large caller, its accumulator kept on the stack, more than doubling the cycles of 1 KiB of text, now out of line for whole blocks; room kept after a text frame alone; and keeping copied text of 512 bytes to 16 KiB by taking the copy itself, an allocation for the next. Remaining costs above the floor, and what would remove them, are proposed below; one is an implementation cost not fixed this round: fragments that are whole go through the general path's per-frame bookkeeping, 1.45–2.16 times the floor for fragmented messages up to 1 KiB, which a fast path for whole continuation frames would remove.

### Proposed: decoding several messages per call (adopted)

Adopted by the user on 2026-12-20, in the closure form, as [`decode_messages`](#several-messages-per-call-and-lending-without-a-count).

Proposed on 2026-12-18: should the decoder offer a call that decodes every whole message the input holds, handing each to a closure, or as an iterator that borrows the decoder, keeping its cursor local and committing it to the input once? Recommended: yes, beside `decode_message` and `message`, which stay. Messages of up to 1 KiB cost 1.23–1.52 times the floor, about 60 instructions a message, which go to keeping what was found between `decode_message` and `message`, and to the input's cursor and fence checks in `data_mut` and `advance` for each message; a batch pays them once per read. The trade-off is a second way to read messages, and a closure or iterator that cannot hold a message across the next.

### Proposed: kept small messages as an owned box

Decided by the user on 2026-12-18: `take_payload` stays, no API is added, and its documentation recommends copying `message()` into the application's own reused vector for small messages. Measured before, measured on 2026-12-18 with a destination the application supplies, as its pipeline of buffers allocated ahead suggests: copying a message from `message()` into the application's own vector, reused, or into a vector taken from its pool, costs 17.4 and 19.6 ns for 16 bytes, against 32.5 ns for `take_payload` and 23.9 ns for a box, allocating nothing, and less than either up to 16 KiB, while `take_payload` costs least at 1 MiB, by sharing rather than copying. The current interface already allows the application's own destination, with `message()` and `extend_from_slice`; recommended: document that as the way to keep small messages, keep `take_payload` for large ones, and add nothing.

Proposed on 2026-12-18: should `take_payload` hand small messages out as an owned `Box<[u8]>`, or `SharedBytes` hold small bytes without a counted block? Recommended: measure the second first. Kept messages up to 1 KiB cost 1.32–1.65 times the floor, and kept 16-byte binary 2.1% more than `main`, from the `SharedBytes` handle, 32 bytes with an owner to match on drop, and its counted block header, against a 16-byte box; a box changes `take_payload`'s type for small messages only, while an inline small representation in base-buffer keeps one type at the cost of a larger handle.

### Proposed: checking text that spans reads when its frame is whole (adopted)

Adopted by the user on 2026-12-18, in [checking in the decode that offers](#checking-in-the-decode-that-offers).


Proposed on 2026-12-18: should the decoder leave a message's text frame unmasked and unchecked while it arrives across reads, and unmask and check it in one fused pass in the call that finds it whole, as the floor does? Recommended: yes. Nothing checked would then outlive a call, so no text would need taking out of the input, and text spanning reads, 2.5–7.9% slower than before freezing and 1.07–1.19 times the floor, would cost what the floor does. The trade-off is decision 3's failing at the first invalid byte: text that is not UTF-8 would fail when its frame is whole, after up to the message limit was buffered, as binary data is now; pieces read with `decode_event` would still be checked as they arrive.

### Checking in the decode that offers

Superseded on 2026-12-18 by [the input append-only by type](#the-input-append-only-by-type) for text, which is checked as it arrives again.


Decided by the user on 2026-12-18, after the floor round, superseding [freezing checked text](#freezing-checked-text-superseded) and [freezing only what outlives a call](#freezing-only-what-outlives-a-call-superseded):

1. **Principle.** Safety comes from types and borrows the compiler checks and compiles away, never from work at run time on hot paths. Safe interfaces are wanted, but not at a cost in performance. The intended pipeline is the floor's: buffers allocated ahead, read into from the network, decoded in place or into other allocated buffers, and consumed.
2. **Text checked when its message is whole.** `decode_message` waits until a data frame is whole, as the floor does, and unmasks and checks a text message in one fused pass, unmasking and checking ASCII together, with `str::from_utf8` only for text that is not all ASCII, in the decode that finds the message whole. Nothing checked outlives a decoder call, and nothing is frozen. The one `unsafe` conversion's precondition is that its bytes were checked in the decode that found them; the `&str` borrows the decoder, so the borrow checker enforces the rest, and handing the input out between `decode_message` and `message`, the one gap a borrow does not cover, releases what was found. Invalid UTF-8 is reported when its message completes rather than at its first invalid byte, and memory stays bounded by the message limit, as for binary. A fragmented message keeps its fragments masked, moved back over the headers between them, each one's length and key recorded, at most 32 records, and is unmasked and checked in one pass with each fragment's own key once whole: measured locally, one pass after the message is whole ran 9.4 k instructions for 16 KiB fragmented text and 441 k for 1 MiB, against 14.9 k and 901 k for unmasking each fragment as it arrives and checking at the end, since a message spanning reads is checked again after each hand-out. `decode_event` checks each piece as it arrives, since each piece is offered in the decode that checks it; an incomplete character's bytes stay in the input, as a piece is one `&str`, and are checked again with what completes them, as nothing checked is trusted after a hand-out.
3. **No freezing.** Copying and freezing text out of the input, the found text's bookkeeping and the check per call for consumed input are removed; the general path compares the input's length with what it holds once per call, so input consumed outside the decoder is a protocol error, never a panic. The hostile tests and fuzz target keep proving that a body changing, consuming or swapping the input, or a leaked read, yields only a protocol error or other frames, never a `&str` that is not UTF-8. base-buffer's `share_front`, `room`, `SharedBytes::try_join` and `SharedBytes::copy_from_slice` are removed before release, since nothing uses them.
4. **Implementation costs fixed.** Whole fragments are gathered by a loop that reads each header in place, without the general path's bookkeeping; whole frames are unmasked from the key's start without working out the key's rotation, small ones inline; the mask key is read with one bounds check; and a frame waited for is not parsed again for each read.
5. **Not yet.** Decoding several messages per call, and a cheaper form for kept messages, which now includes a destination the caller supplies, are pending the user's decision, below.

### Measured without freezing

Measured on hana on 2026-12-18, in the [WebSocket benchmark](../benchmarks/websocket/readme.md#results-no-freezing-hana-2026-12-18). Every case costs less than `main`. Against the previous round, every case up to 16 KiB costs less or the same, but mixed text, whose cost moved with the floor's in the same binary, and binary of every size costs the same or less; checked text of 64 KiB or more costs 1.6–11.7% more, and up to 16.4% more arriving in 16 KiB reads, from cache misses, since its fused pass runs once the message is whole, as decided. Binary waiting until whole, tried first, ran fewer instructions but cost 4–10% more for the same reason, and binary unmasks as it arrives again. A fast path for whole fragments brought fragmented messages up to 1 KiB from 1.45–2.16 times the floor to 1.16–1.54.

### Proposed: checked text handed out as it is read (moot)

Moot since 2026-12-18: with the input append-only, text is checked as it arrives and still offered whole.


Proposed on 2026-12-18, the alternative the user named should deferring cost locality: should `decode_message` hand out the pieces of a text message that spans reads, each checked within the call that reads it, as `decode_event` does, rather than assembling it and checking it once whole? Recommended: as an option the application chooses, `decode_event` itself or a reading mode that yields whole messages when they fit in what has arrived and pieces otherwise. Checked as it arrives, text is checked while in the cache, and nothing checked outlives the call, so nothing is frozen. The trade-off is that a message spanning reads arrives as pieces rather than one `&str`; an application needing it whole assembles it, a copy the in-place assembly avoids. Not measured on hana yet.

### Proposed: one comparison for the input's fence (not taken)

Not taken on 2026-12-18: measured, at best 2 instructions of 161.


Proposed on 2026-12-18, a base-buffer internal change: should `StreamBuffer` keep the offset before which its data must not be written, `split` or the end of a lent slot, in one field, so that `data_mut` tests one comparison rather than two and a match on the storage? Recommended: yes, measured first. Binary messages of 16 bytes cost 27 instructions more than the floor, of which `data_mut`'s fence takes about 8 and `advance`'s check and emptying test about 6; the rest is keeping what was found between `decode_message` and `message`, which decoding several messages per call would remove.

### The input append-only by type

Decided by the user on 2026-12-18, after the no-freezing round, superseding [checking in the decode that offers](#checking-in-the-decode-that-offers) for text spanning reads, which cost the cache, with safety from types that compile away:

1. **An append-only input.** No safe code outside the decoder can reach bytes the decoder has checked. `input()` returns `wire::Input<'_>`, proposed and taken as the minimal handle: `spare_up_to`, `spare`, `filled`, `read_from` and `try_read_from` write into the spare room, `extend` copies after the data, `adopt` takes a vector as the storage only when the input holds nothing and copies otherwise, and `data`, `len`, `is_empty`, `capacity` and `read_size` read; a `compile_fail` doctest shows `data_mut` out of reach. `session::read` and `try_read` lend a body only the input's spare room, as a base-buffer `StreamBuffer` built over a `StreamBufferLoan` of it, whose methods reach only that room: changing, consuming, clearing, swapping or adopting in it, compaction within it, and growth beyond it, which moves only the body's own data, never the input's. The decoder reserves room for a frame in progress before lending, as before. After the read the loan is taken back and restored in place, or what the body left is copied after the input's data, given data first; a read dropped commits what it read, and a read leaked keeps its loan and commits nothing, by construction. A body that gave reads into a buffer of its own afterwards, as before.
2. **Checking as it arrives again.** With checked bytes out of reach, checked state persists across calls: text is unmasked and checked in one fused pass as it arrives, as in the third step, and fails at the first invalid byte, while each message is still offered as one `&str` where it lies, with no freezing and no copy. Whole fragments are checked in the fragment loop's pass. The guarded conversion's precondition is that checked bytes are reachable only through the decoder, enforced by `Input`, the buffer over a loan, and the `&str` borrowing the decoder. `message()` and `event()` stay valid after `input()`, and the hand-out releases nothing.
3. **Hostile bodies.** The hostile tests and fuzz target check, after each read, that the input's data before it is a prefix of its data after, and that a leaked read adds nothing.
4. **One comparison for the fence (proposal 4).** Measured, at best 2 instructions of 161 for a 16-byte message; not taken, as base-buffer's design records.
5. **Each small fragment's record unmasked on its own.** Gone with the records; the fragment loop's key is read with one bounds check, bringing fragmented text of 16 bytes from 932 to 799 instructions a message, against the floor's 660.
6. **Kept forms (proposal 2).** `take_payload` stays and no API is added; its documentation says that applications wanting the cheapest small kept form copy `message()` into a vector of their own, reused. Decoding several messages per call (proposal 1) stays pending.

### Measured with the input append-only

Measured on hana on 2026-12-18, in the [WebSocket benchmark](../benchmarks/websocket/readme.md#results-the-input-append-only-hana-2026-12-18). Every case costs less than `main`; against the previous round, every case costs the same or less, but three of 64 KiB or 1 MiB, by 1.4–2.3%, and the cache gap of checking once whole is closed. Messages arriving over many small reads cost 1.7–5.9% more than the previous round, from lending the input's room for each read.

### Proposed: lending without a counted share (not taken)

Measured and not taken on 2026-12-20, as [decided](#several-messages-per-call-and-lending-without-a-count) that day.


Proposed on 2026-12-18: should base-buffer lend a decoder's room without a counted share of the storage, the lender instead marking its storage lent, and leaking rather than freeing storage it drops while a loan is out? Recommended: yes, as a lending of its own beside `lend`, if measured to remove the cost. Each read lends and takes back the input's room, about 180 instructions more than the previous round's swap of the whole input, two of them atomic operations on the storage's count, which keep a leaked loan's room alive; over reads of 4 KiB that costs 4.2–5.9%. A lender cannot be dropped while a session's read borrows the decoder, so storage dropped while lent belongs to a read that was leaked, for which leaking the storage too is what the counted share does now. The trade-off is that a loan outliving its lender by misuse, as a completion-based read abandoned after its buffer is dropped, leaks the storage rather than keeping it alive and freeing it later, which is why `lend` itself would keep its share.

### Several messages per call, and lending without a count

Decided by the user on 2026-12-20, after the append-only round:

1. **Lending without the atomic count, measured first.** A second lending path in base-buffer, `lend_pinned_up_to`, lent the room without a counted handle, the lender marking its storage lent and leaking it, rather than freeing it, when it moved, released or was dropped before the loan was restored in place, so that no safe caller could free storage a loan still reached. Measured on hana, at reads of 4 KiB it cost the same as the counted loan, within 2.4% either way, 14 instructions a read fewer of the 165 a read costs over the previous round's swap of the whole input: the two atomic operations are not that cost; building the body buffer over the loan and taking it back are. As decided for that case, the count is kept and the path removed before release.
2. **Several messages per call.** `Decoder::decode_messages(each)` decodes every whole message and control frame the input holds, calling `each` with each `Message<'_>`, borrowed for that call. Messages in one frame one after another are read in one pass over the input, with a cursor of its own, which the input advances past once, so the hand-over between `decode_message` and `message` and the input's checks are paid once per read; fragments and control frames among them are read as `decode_message` reads them. `each` returns `ControlFlow`: `Continue(())` reads on; `Break(value)` stops, returning `Ok(ControlFlow::Break(value))` and leaving the message it stopped at found, so `message` and `take_payload` read it, and the next call to decode reads on after it. The call returns `Ok(ControlFlow::Continue(()))` once the input holds no more whole messages, or after the close frame, which `each` sees as `Message::Close`. A violation of the protocol returns `Err`, after `each` has seen the messages before it, and fails the decoder, as `decode_message` does. The decoder is borrowed while `each` runs, so a message is kept by copying its bytes, or by stopping at it and calling `take_payload`. Measured on hana, a message of 16 bytes costs 0.59 times the floor for binary and 0.67 for text, against 1.21 and 1.14 with `decode_message`, 125 bytes about the floor, and 1 KiB 1.15–1.20 times. The oracle reads with it as a fourth way, and the hostile fuzz target with it when its first byte says.

### A read's cost: one body buffer, re-pointed

Decided by the user on 2026-12-20: the instructions a read spent building a `StreamBuffer` over the loan and taking it back are an implementation cost, to be cut while the input stays append-only by type, so that messages spanning reads cost no more than before the input was append-only (r5). Profiled with callgrind over 1 MiB of text read 4 KiB at a time, a read cost 161 instructions more than r5, and the loan accounted for all of it, spread over a dozen pieces of 4 to 27 instructions each: building the `BodyBuffer` and dropping it, lending, building the buffer over the loan and dropping the empty one it replaced, taking the loan back, which replaces and releases the storage, and restoring it, which matches the loan's owner with the input's storage. The two atomic operations were 14 of them, as lending without a count had shown. On binary, ours already ran fewer instructions than r5 and still took more cycles, from the same work.

So a read builds nothing. The decoder keeps the session's body buffer, with whether the last body gave, in a `Reads` the session layer owns; each read points that buffer's own storage at a new loan of the input's room in place, with base-buffer's `StreamBuffer::lend_to`, and takes it back in place with `restore_from`, which commits what the read added after the input's data, or refuses a buffer that no longer holds it at the loan's start, which the session then copies. The loan stays counted and owned, so the input is append-only by type as before: the body is lent only the room, a buffer it swaps, stashes or moves elsewhere keeps the storage alive and commits nothing in place, and a loan the input has moved on from is copied. A leaked read no longer leaks its loan, which stays in the decoder's buffer until the next read drops it with whatever the leaked read added, so the leak tests now run under Miri. A body that gives reads into the buffer's own storage, which is now kept between reads, at the read size, rather than allocated for each. The decoder grows from 304 bytes to 560.

Measured locally, a read costs about 280 instructions fewer: 615 k a message of 1 MiB of text at 4 KiB reads, against 687 k before and 638 k for r5. On hana, in [`results/reads-20261220`](../benchmarks/websocket/results/reads-20261220), every case over reads of 4 and 16 KiB costs 1.9–7.4% less than the previous round, apart, and is faster than r5 or within noise of it, 0.2% more at most; messages of 16 and 64 KiB at the default read size are within noise of r5 or faster. Every other case is the same or less, except messages of mixed text in the aligned build, 7–10% more, which is code placement: the instructions are the same as the previous round's, the floor in the same binary moved by as much, and the default build is 13–15% faster than r5.

### One message, kept with `into_owned`

Decided by the user on 2026-12-21, as a principle: the best interface does what it says, efficiently, and hides the implementation; if the interface is right, everything else follows. A caller says "I need this message for longer than this decode loop", and how, a copy or a share, is the implementation's. So, as `protocol-websocket`'s `Message` keeps a serialized form beside the deserialized one so that fan-out reuses it:

- **One `Message<'a>`**, handed out by `decode_message` and `message`, `decode_messages` and `next_message`, read the same way borrowed or owned: a data message's payload is `Bytes<'a>`, read as `&[u8]`, or `Text<'a>`, read as `&str`; a close frame's reason is `Text`. `take_payload` is removed.
- **`Message::into_owned(self) -> Message<'static>`** is the one call that keeps a message, made anywhere one is held: inside `decode_messages`' closure, after `decode_message`, or later. An owned message is `Send`, and cloned by sharing its payload again. Checked text stays checked, and unchecked text stays unchecked.
- **Behind it**, a payload of at least 512 bytes and half of the input's storage is shared where it arrived, and a smaller one copied into one block. A borrowed payload carries where it lies in the input, its slice and the input, so that `into_owned` can share it.
- **The encoder sends any message.** `Encoder::message` writes the header of any `Message`, and `session::write_message` writes one into a body buffer: an owned payload over 1 KiB is given as `SharedBytes`, without a copy, so that a body writer sends header and payload in one vectored write; a smaller or borrowed one is copied after the header, as `BodyBuffer::give` would copy it, and a client's is copied to mask it.
- **The header cached.** Measured, giving the header and an owned payload cost an allocation for each connection, 30 ns of 44, since a body buffer moves the header, its own data, into a block of its own before a given piece. So the decoder, when it finds a message in one frame large enough to share, writes the header a server sends it with over the end of the header it arrived with, which is never shorter, a masked header being four bytes longer at the same length's shortest form, and fences the two as one piece. A message kept from there holds that piece, and `write_message` gives it whole when the encoder's header for the message is that header, a server sending it whole, so that sending it to a connection costs a count: no copy, no allocation, no encoding. A client, or a message sent within a fragmented one, falls back to the header and the payload.

**Soundness of the sharing.** `into_owned` holds only a shared borrow of the decoder, so the input must never write a shared payload again, though the decoder writes the input after the borrow ends. It is decided where the input is written, with base-buffer's [`fence`](../../base-buffer/design/buffers.md#sharing-data-handed-out-by-reference): when a decode finds a message of at least 512 bytes, under the decoder's exclusive borrow, it fences the message, which, when the input's rule for sharing a piece agrees, moves the input's mark before which bytes may be held by others past it. The input writes before that mark only after reclaiming its storage, which needs it to hold the storage alone. `StreamBuffer::share(&self, bytes)` then shares any fenced bytes from the shared borrow with an atomic increment of the storage's count, made before the borrow ends and so before any reclaim can look, and declines anything else, which is copied. The next decode, read or `input()` advances past the message first, so the decoder's own writes, unmasking and moving fragments, are after the mark. Under Miri, the slices `decode_messages` hands out from its exclusive view of the input are never shared through the input's own pointer: its one pass takes only messages shorter than `fence_floor`, which the input never fences, and leaves the rest to `decode_message`, so `share` reaches only bytes no live exclusive borrow covers. The oracle keeps messages at random points, inside the closure and after it, holds them while it reads on, and checks that each still holds what it was found with and is received as it was when sent, as a server and masked as a client, borrowed and owned, under the oracle's tests, both fuzz targets and Miri's two models.

**Measured** on hana, aligned builds, in [`results/owned-20261221`](../benchmarks/websocket/results/owned-20261221), against the previous round, which kept with `take_payload` (`r12`), the floor and `main`:

- **Fan-out** is what was asked: a message of 64 KiB or 1 MiB sent to 1, 16 or 256 connections costs 46–51 ns a connection with no allocation, against 1.5–3.2 µs and 420 µs for encoding and copying it for each, ours or `main`'s, 97–100% less, apart. Small messages, copied either way, cost 12–30% more through `write_message` than encoding and copying them directly.
- **Large messages**, kept or not, of 16 KiB and over, cost as before, within 2.5%.
- **Small messages read borrowed after `decode_message` cost more**: 16 bytes 18.3 ns against 13.3, 38% more, 125 bytes 24% more, 1 KiB 11% more, still faster than `main`; through `decode_messages` they cost less than before, 10.8 ns against 13.3 for 16 bytes. Fragmented messages, assembled through the same path, cost 6–25% more up to 1 KiB.
- **Small messages kept** miss the target: through `decode_messages`, 16 bytes 36.2 ns against 31.3 with `take_payload` and 34.2 for `main`, 125 bytes 49.8 against 44.5 and 47.1; after `decode_message`, 42.8 and 56.7.

The cost is the type, not the decoder: with a payload able to own, its destructor and the `Option` around it keep a message the decoder hands out in memory, its variant decided again for reading and for dropping. Measured locally, reading pieces through `event` with the close frame's reason borrowed and its type `Copy` costs 155 instructions for 16 bytes, and with the reason a `Text` that may own, 188; a `Message` 194, against 160 when it was `Copy`, whatever its size, 72 bytes or 40, its tags explicit or not, its control frames out of line, or panics aborting. `decode_messages`, whose closure takes each message where it is made, does not pay it.

### Releasing the gap between fragments

Fixed on 2026-12-17, after review: the consumed headers and control frames between a held message's fragments were kept until the message was released, so a peer sending empty continuations or pings between fragments grew the input without bound. They are now released as soon as they are longer than both the held bytes and the read size, the held bytes moved forward over them first, which moves at most what is released, so copying stays proportional to what arrives. A test sends 2 MiB of empty continuations and pings between two fragments, by message and by piece, with a character split between them, and checks that the input stays within 256 KiB; the oracle checks the bound whenever the decoder needs input.

### Completing a frame from an owned chunk, not now

Decided by the user on 2026-12-16: not now, and recorded as a possible later base-buffer feature for transports that produce only owned chunks, in base-buffer's [buffers design](https://github.com/base-rs/base-buffer/blob/main/design/buffers.md). Proposed the same day: when an owned chunk is given while part of a frame is unread, should the decoder copy only what completes that frame, and adopt the rest of the chunk once the input empties, rather than copying the whole chunk? Recommended: not now. It would bring the codec benchmark's large messages back to `main`'s, copying only a frame that spans two chunks, but the decoder would hold a pending chunk beside its input, and every read into the input would first have to copy it; sessions read their bodies into the input and never push, and the user's rule, adopting only when nothing is unread, serves a transport that delivers whole messages. Worth doing if a caller pushing a stream cut arbitrarily appears.

### Compacting no more than is freed

Decided by the user on 2026-12-16, for base-buffer 0.1.1, as proposed that day: a stream buffer's heap block moves its data to the front only when the data is no longer than the room before it, and grows otherwise. Proposed: should a stream buffer that needs room move its data to the front of its storage only when the data is no longer than the room before it, and grow otherwise? Recommended: yes, in a later base-buffer release. A 1 MiB frame assembled from sixteen pushed 64 KiB chunks is now moved to the front each time it runs out of room, up to a megabyte at a time, which costs the codec benchmark's borrowed pushes 16% more at 1 MiB than `main`; moving at most what is freed bounds the copying to the data's length overall, as a deque's growth does, at the cost of storage up to twice the data while it accumulates.

## Scope

`ReadableBody`, `WritableBody`, `BodyBuffer`, `Read`, `End` and every body in `base-http`; `IncomingBody`, `LentBody`, raw input and the writers in `base-http1`; the server and client in `base-http-server` and `base-http-client`; `base-http-content`; the fixtures; the `wire` decoder in `base-http-websocket`; and the benchmarks above. `StreamBuffer`, `SharedBytes`, `SharedBytesList` and `StreamBufferLoan` are base-buffer's. Other design notes describe the body interfaces this replaces, and change with it: the [proposal](proposal.md#5-streaming-body-contract)'s streaming body contract and the [implementation notes](implementation.md#body-interfaces); [HTTP/2](http2.md) and [HTTP/3](http3.md), which name `BodyFrame`; [duplex](duplex.md)'s direct writable client; and the [WebSocket design](websocket.md#frame-codec)'s decoder, which takes ownership of received chunks until the fourth step.

## Validation

- **Buffers.** base-buffer's tests cover storage, sharing and copying in `take_front`, growth, shrinking, pooled storage, lending and retention, under Miri with both aliasing models. base-http's tests cover a buffer reused across bodies with `clear`, the order of given and own data, `advance` across them, gathering with `data_mut`, data kept beyond the buffer while it reads on, a body's shared chunks taken without a copy, pooled own storage, and `Read` and `End`.
- **Interface.** The fixtures' suite checks every body: that each read adds what it reports, within its limit, and adds data or ends; that reads at limits of one and three bytes produce the same data and trailers; that a read at a limit of 0 adds nothing, returns at once, and reports a known end; that trailers come once and later reads return the end again; that `try_read` returns `None` unless it added data or knows the end, and that wrappers forward it; that a dropped read loses nothing and leaves the buffer's data unchanged; and that faulty bodies, among them one reporting the wrong size and one ignoring its limit, fail it. A channel takes a buffer's given data without copying, splits a queued piece at a read's limit without copying, and keeps its memory near its size limit for small writes, counted by an allocator.
- **HTTP/1.** Tests over every framing, fixed, chunked with extensions and trailers, close-delimited and raw, at every split of input between buffered and unbuffered, with buffers of every read size and reads of every limit from one byte, checking that input after the body, a pipelined request or tunnel data, is never read into the buffer, and that reads through a scheduler socket and TLS are cancellation safe. The writer's chunks are checked under short writes of 1, 3 and 7 bytes. Coverage stays at 100%.
- **Client.** The upload's hand-off to the driver, dropped at every point, with the sink keeping the write in progress; the response body read through the erased reader, at limits of one byte and of 0, and closed early.
- **Decoder.** The fuzz target gains a decoder fed by reads into its buffer in arbitrary lengths, compared with the reference model exactly, including invalid text failing before its frame is whole; unit tests for growth in bounded steps, the limit and moving unread input; a test that a header announcing a large frame commits no more than the step; the allocation test for steady-state reads.
- **Measurements on hana.** Those [with the implementation](#measurements-with-the-implementation), the WebSocket codec comparison, and the hello and client benchmarks, which must not regress.

## What exists

The first three steps are implemented, on `base-endpoint` with `write_vectored`, base-buffer's buffers and base-http's `BodyBuffer`:

- `BodyBuffer` ([`src/body/buffer.rs`](../src/body/buffer.rs)), `Read` and `End` ([`src/body/read.rs`](../src/body/read.rs)); `StreamBuffer`, `SharedBytes` and `SharedBytesList` are base-buffer's, re-exported from `body`, and `base-http` forbids `unsafe` code. Both traits read into and write from body buffers, reads with a limit, with `try_read` ([`src/body/mod.rs`](../src/body/mod.rs)); `BufferedBody`, `HeadBody`, `EmptyBody` and the channel are written for them ([`src/body/buffered.rs`](../src/body/buffered.rs), [`src/body/writable.rs`](../src/body/writable.rs)).
- HTTP/1 bodies read into body buffers, directly from the transport for reads of at least the connection's read size, within each read's limit, with `try_read` for buffered input and chunk boundaries ([`crates/http1/src/input.rs`](../crates/http1/src/input.rs), [`lent.rs`](../crates/http1/src/lent.rs)). HTTP/1's writer keeps a head buffer and a body buffer, each batch's chunk framed by slices beside it, as [Writers](#writers) describes ([`crates/http1/src/output.rs`](../crates/http1/src/output.rs)).
- `DynReadableBody`, `BoxedBody` and `BoxedRead` ([`src/body/boxed.rs`](../src/body/boxed.rs)).
- HTTP/1's imperative `write` sends from the caller's buffer in one vectored write with its framing, and `ResponseReader::read_response_detached`, `read_body` and `try_read_body` read a response body detached from its reader ([`crates/http1/src/client.rs`](../crates/http1/src/client.rs), [`output.rs`](../crates/http1/src/output.rs)).
- The client's upload reads into its sink's buffer, which the sink sends from with the end the read returned ([`crates/client/src/call.rs`](../crates/client/src/call.rs), [`sink.rs`](../crates/client/src/sink.rs)); its imperative writes send from the caller's buffer through a boxed write, and its response body reads the transport into the caller's buffer through `DynReadableBody`, boxing each read that may wait ([`writable.rs`](../crates/client/src/writable.rs)).
- Content parsing keeps what the parser has not consumed in its buffer, parsing data where it is when the buffer holds one segment, and stops with `ReadErrorKind::BodyStalled`, 500, when a read adds nothing and does not end, rather than spin ([`crates/content/src/read_content.rs`](../crates/content/src/read_content.rs)).
- The WebSocket decoder took pushed vectors until the fourth step, which feeds it through its input buffer.
- The prototypes are on the local branch `read-into-prototype`: `Frame` with its own buffer, read size, room in front, slots, one given segment, owned, shared or static, in two representations, and borrowing, `BufferedBody::read_frame`, `IncomingBody::read_into`, `read_frame` and `try_read_frame`, the decoder's `spare` and `filled`, and `benchmarks/read-into`.
