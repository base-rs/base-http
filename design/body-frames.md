# Body frames

Proposed 2026-12-09, accepted by the user on 2026-12-10. The user asked on 2026-12-09 to revisit whether a body should be readable into storage the caller gives, as they had sometimes wondered whether `Body#read(buffer)` should exist in Ruby's `protocol-http`, after the [WebSocket codec's benchmark](../benchmarks/websocket/readme.md) showed fastwebsockets decoding large messages faster because it reads each frame into a buffer of the frame's length. Over the same day they had prototypes measured, had the design reviewed three times, and settled its shape: a body is read into a frame the caller owns, `read(&mut Frame)`, and written from one, `write(&mut Frame)`, and how a frame stores its bytes is its own business. The [decisions](#decisions) record each step. The prototype's [measurements](#measurements) are taken, and the user accepted the design on 2026-12-10, after six reviews; it is implemented in four measured steps, frames and the read side, the writers, the client and the decoder, before the WebSocket sessions.

In plain terms: today a body hands out data as owned chunks, and a consumer that wants the data in its own storage copies it there; over HTTP/1, every byte of a large WebSocket message is copied three times before an application sees it, where fastwebsockets copies once. Here the consumer keeps a `Frame`, a reusable container for a body's output, and lends it to each read, as Ruby's `IO#read(length, buffer)` takes a buffer. A body reading from a transport reads straight into the frame; a body that already holds its data, owned, shared or static, gives it to the frame, which takes it without copying. The frame also carries whether the data ended the body, and the trailers, so a read reports everything it reported before. A frame's storage may be its own buffer, data a body gave it, or a slice its caller lends it, and which it is stays hidden behind its methods, so that each copy is made once, where the data is used, and the frame's owner keeps the data's life cycle.

## Summary

- **A body is read into a frame the caller owns:** `read(&mut Frame)` adds the body's next data to the frame, or marks its end, with any trailers. It is the one way to read a body; `BodyFrame` and owned chunks go.
- **A body is written from a frame:** `write(&mut Frame)` takes data from the frame's front, so forwarding a body is reading into a frame and writing from it.
- **`Frame` is a declared type with hidden storage:** its own buffer, with a read size and room in front of its data, followed by at most one segment a body gave it, owned, shared or static, taken without copying; or a slice its caller lends it. Bodies fill it with `spare` and `filled` or by giving; consumers take from it with `data` and `advance`.
- **Transport data is read straight into the frame,** which removes a copy and an allocation from every HTTP/1 body read; **data a body holds is given to the frame,** so cached, static, rewindable and application-built responses are written from where they are, and a rewindable body keeps its data.
- **A read consumes at once,** as today, and the frame's owner holds what it read, so a dropped read loses nothing and a writer's frame keeps a write in progress: the client's hand-off of an upload to its driver stays as safe as today.
- **Bodies stay pulled.** Writers, and later HTTP/2's and HTTP/3's connection drivers, read each body into a frame of their own when they choose; the HTTP/1 writer's frame is also its batch buffer. Streamable bodies stay as accepted, for switched exchanges only.
- **A body is a `ReadableStream` without a copy of its own:** the adapter lends the stream caller's slice to the body as a frame.
- **The WebSocket decoder's input is a frame:** `push` gives it a buffer, and a body reads into it, growing in bounded steps, so a large message arrives contiguous and is read with one copy.
- **Measured on prototypes on hana:** at the same read size, HTTP/1 bodies take 20–30% less time read into a frame than by chunks; forwarding takes 24% less; built, cached and static responses given to a writer's frame are written as cheaply as today from 64 KiB up, within 4%, and rewindable ones 24–60% more cheaply, where reading them into the writer's buffer costs 16–28% more; small requests read with `try_read` take 4–5% less time than by chunks; a body read as a stream through a borrowed frame takes 40% less time than through chunks; and WebSocket messages over HTTP/1 read into the decoder's storage match fastwebsockets from 4 KiB up, where by chunks they took up to 58% longer.
- It is a breaking change for base-http's unreleased 0.5.0: both body traits, every body, every consumer and `Handler`'s body types, which lose their `Data` bounds.

## Requirement

### Frames

```rust
/// A body's output, which its owner lends to each read and write: data, then
/// whether it ended the body, and the trailers. How the data is stored is the
/// frame's own business.
pub struct Frame<'a> { /* private */ }

impl Frame<'static> {
    /// A frame with its own buffer, reading 16 KiB at a time.
    pub fn new() -> Self;
    pub fn with_read_size(read_size: usize) -> Self;
    /// Keep `front` bytes of room before the own buffer's data.
    pub fn with_front(self, front: usize) -> Self;
    /// Take given data of at least `threshold` bytes without a copy; the
    /// read size by default, and 0 for frames that hand data on.
    pub fn with_threshold(self, threshold: usize) -> Self;
}

impl<'a> Frame<'a> {
    /// A frame over the caller's slice, which bodies read into.
    pub fn borrowing(buffer: &'a mut [u8]) -> Self;

    // Filling, for bodies:
    /// Writable space after the data, of at least the read size, or what is
    /// left of a borrowed slice; empty when the frame is full.
    pub fn spare(&mut self) -> &mut [u8];
    /// As `spare`, for a body that needs at most `limit` bytes, so that a new
    /// frame allocates no more than that.
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8];
    /// Record that `n` bytes were written at the start of `spare`.
    pub fn filled(&mut self, n: usize);
    /// Add data the body holds: taken without a copy, after the own buffer's
    /// data, when it is at least the threshold and the frame holds no given
    /// data, and copied into the own buffer otherwise.
    pub fn give(&mut self, data: Vec<u8>);
    /// Add data shared with others, taken by its handle: a `Shared`, built
    /// without a copy from a `Vec<u8>`, a static slice, an `Arc<[u8]>` or any
    /// `Arc` of bytes.
    pub fn give_shared(&mut self, data: impl Into<Shared>);
    /// Give a segment taken from another frame.
    pub fn give_segment(&mut self, segment: Segment);
    /// Take the front segment whole: given data without a copy, and the own
    /// buffer's data copied into an owned segment, so the frame keeps its
    /// own buffer. A writable body that queues data takes it this way.
    pub fn take_segment(&mut self) -> Option<Segment>;
    /// Copy `bytes` into the frame, as `write_all` does; its owner may also
    /// after the end, as a writer adds a message's closing framing.
    pub fn extend(&mut self, bytes: &[u8]);
    /// Whether the frame can take no more in this read: a borrowed frame
    /// holding a given segment or with its slice filled. An owned frame is
    /// never full. Giving to a full frame panics.
    pub fn is_full(&self) -> bool;
    /// Mark the data as the body's last, with any trailers.
    pub fn end(&mut self, trailers: Option<Fields>);

    // Owning, for consumers:
    /// Keep room for at least `room` bytes after the data, past the read
    /// size, until `reset`, for an owner that needs data contiguous.
    pub fn reserve(&mut self, room: usize);
    /// Set the read size, which `spare` offers and the own buffer returns to.
    pub fn set_read_size(&mut self, read_size: usize);
    /// Limit what `spare` offers, as a flow-controlled writer limits a read
    /// to a stream's credit, without changing the read size; 0 means not to
    /// read. Given data is not limited, so the writer sends at most its
    /// credit and keeps the rest. The limit stays until it is set again.
    pub fn set_read_limit(&mut self, limit: usize);
    /// Keep up to `room` bytes of the own buffer when it shrinks, so that an
    /// owner such as the WebSocket decoder reuses what it grew.
    pub fn retain(&mut self, room: usize);
    /// The length of all the data, in both segments.
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    /// The front segment of the data: the own buffer's, or else the given.
    pub fn data(&self) -> &[u8];
    /// All the data, contiguous and mutable: gathered into the own buffer
    /// first when it is in two segments, or shared or static.
    pub fn data_mut(&mut self) -> &mut [u8];
    /// Drop `n` bytes from the front, as a writer does with what it sent.
    pub fn advance(&mut self, n: usize);
    /// Fill the room before the data with `bytes`, returning whether it fit.
    pub fn prepend(&mut self, bytes: &[u8]) -> bool;
    /// Reserve `width` bytes after the own buffer's data, to be filled once
    /// what follows is known, as a chunk's size line after a response head.
    /// The frame tracks its one open slot through compaction and `prepend`;
    /// the data may not be advanced while it is open.
    pub fn slot(&mut self, width: usize);
    /// Fill the open slot with `bytes`, at most its width, moving the data
    /// before it, such as a response head, to close the gap.
    pub fn fill_slot(&mut self, bytes: &[u8]);
    pub fn is_end(&self) -> bool;
    pub fn take_trailers(&mut self) -> Option<Fields>;
    /// Ready the frame for another body, keeping its own buffer.
    pub fn reset(&mut self);
}
```

- **Storage.** A frame's data is its own buffer's data followed by at most one given segment: a buffer a body gave it, data shared with others through an `Arc` of any owner, such as `Vec<u8>`, `[u8]`, `Bytes` or later `base-scheduler`'s pooled `FrozenBuffer`, or a static slice. A borrowed frame's own buffer is its caller's slice. Consumers take the data a segment at a time, as `bytes::Buf` chains are read, with `data` and `advance` until the frame is empty, and an owner that needs it contiguous, such as a parser or the WebSocket decoder, uses `data_mut`, which gathers the two segments into the own buffer only when both hold data. A given segment keeps its bytes' address and length beside its owner, as `Bytes` does, so that reading it does not depend on the owner's kind; this is the one place `base-http` allows `unsafe` code. Its safety rests on two invariants, stated in its comments and checked where they can be: no owner keeps its bytes inside itself, so moving the owner does not move them, and every owner is `Send` and `Sync`, which a compile-time assertion checks. Tests run under Miri in CI, under both its aliasing models, including segments moved across threads, owners returning other bytes on each call, and segments outliving their frame. `bytes::Bytes` would avoid `unsafe` code here, but its `from_owner` allocates on every give of an `Arc` owner.
- **The own buffer.** A frame keeps its own buffer through every body it reads. `spare` offers at least the read size, moving unread data to the front when the room after it is short. A new frame's first allocation is what `spare_up_to` asks for, up to the read size, so a frame created for a 1 KiB `Content-Length` body allocates 1 KiB; a chunked body knows its need only within a chunk. The buffer grows past the read size when its owner reserves room, which it keeps until `reset`, and when data must be gathered or copied past it. Once it empties, a buffer grown past twice its read size and its room in front, and past the room its owner retained, returns to them, so that no large buffer is left behind, and a batch that overflows a little does not reallocate at every message. A per-read limit, such as a stream's credit, caps what `spare` offers without changing the read size, so it never shrinks or grows the buffer. Data given to the frame is used until it is drained, and the frame then returns to its own buffer.
- **Room in front.** The own buffer keeps the room its owner declared before its data, through emptying, compacting and resetting, so that a writer can `prepend` a header, such as a chunk's size line, to a batch that started in an empty frame, and send it with the data in one write. Given, shared, static and borrowed storage has no such room. Where the data does not start the frame, as a body's first data after a response head, a writer reserves a `slot` for the header and fills it once the data is known, which moves the data before it, such as the head, to close the gap.
- **Giving.** A frame takes given data without a copy, as its given segment, when the data is at least its threshold and the frame holds no given data, even after data in its own buffer, such as a response head waiting to be sent. Smaller data is copied into the own buffer, as a writer batches small data. The threshold is the read size by default, and frames that hand data on, such as a channel producer's and the WebSocket decoder's input, use 0, so that owned buffers move through them without copies, as they do today. Shared and static data are taken by their handle, so the giving body keeps its data.
- **After a given segment.** Data added after a given segment, by `spare`, a second give or `extend`, gathers the segment into the own buffer, a copy; HTTP/1's writers therefore send a given segment before adding anything after it, so that a response never copies a given body.
- **A borrowed frame.** Over a caller's slice, `spare` offers what is left of the slice, and the frame neither grows nor keeps room in front. Given data that fits is copied into the slice; larger data is held as the given segment, which the stream adapter copies into the slice as far as it fits and keeps the rest of for the next read. Once it holds a given segment or its slice is filled, the frame is full: `spare` is empty, and a body adding several queued pieces in one read stops. The adapter returns 0 without reading for an empty slice.
- **Ending.** `end` marks the frame's data, possibly none, as the body's last. The trailers travel in the frame, so a wrapper passing the frame through forwards them by construction. Adding data to a frame already marked ended panics, so a frame reused without `reset` cannot make a new body look ended; a read that only marks the end again, as a body past its end does, is allowed, so a caller that reads once more after the end sees the end again rather than a panic.

### Reading

```rust
pub trait ReadableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Add the body's next data to `frame`, or mark its end, with any
    /// trailers. Returns once the frame has more data or is marked ended.
    fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Add data that is ready without waiting, returning whether any was
    /// added or the end marked; never ready by default.
    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, Self::Error> {
        Ok(false)
    }

    // length, is_empty, may_have_trailers, rewind, close and
    // take_streamable as today.
}
```

- **A synchronous path.** `try_read`, as `ReadableStream::try_read_into`, lets a consumer take input that is already buffered without creating a read's future; consumers call it before `read`, and wrappers forward it. It returns true only when it added data or marked the end, so it returns false for a full frame. A body that does not provide it is correct, and only slower.
- **Consumption.** The data a read adds is consumed from the body at once and belongs to the frame's owner.
- **Cancellation.** Pre-cancellation prevents consumption. A dropped or cancelled read loses nothing and leaves the frame's data as it was, though `spare` may have moved or grown its storage. A read is implementable this way because it records what it added with `filled`, `give` or `end` only in its final synchronous step, after which it does not wait, and because transports transfer bytes only within the poll that returns them, as scheduler socket readers and the TLS stream do.
- **Progress.** A read into a frame that is not full adds at least one byte or marks the end. It never goes past the body's end and never waits once it has data. It may stop at a framing unit, a chunked-encoding chunk or an HTTP/2 or HTTP/3 data frame, and may add several units that are already queued, while the frame is not full. Empty units are skipped.
- **The last data.** A body that knows its data has ended marks the frame in the same read that adds the last data, so a writer can finish a message without another read, and an HTTP/2 or HTTP/3 writer set END_STREAM on the last data frame.
- **Read size.** A body reads into the frame's spare room, so the frame's owner chooses the read size.
- **Streams.** An adapter makes any readable body a `ReadableStream`, lending the stream caller's slice to the body as a borrowed frame and mapping its errors to `io::Error`, so a body reading a transport reads it straight into the caller's slice. A body keeps its own error type.

### Writing

```rust
pub trait WritableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Accept all of the frame's data, advancing the frame as each part is
    /// accepted, and finish the body with the frame's trailers when it is
    /// ended. A cancelled or dropped write leaves what it had not accepted in
    /// the frame.
    fn write(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deliver what was accepted, as `WritableStream::flush` does.
    fn flush(&mut self, cancellation: &Cancellation) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // close_write and abort as today.
}
```

- **Accepting all.** A write accepts all of the frame's data before it returns, rather than as much as can be accepted at once, so that callers need no loop of their own; it advances the frame as it goes, so a cancelled write still leaves unsent data in the frame. The client's direct writer, until its third step, takes each piece from the frame before its sink accepts it, and a cancelled send there abandons the exchange instead.
- **Taking storage.** A writable body that queues data, such as a channel's writer, takes data a body gave the frame without copying, through `take_segment`, and copies data in the frame's own buffer, which stays with the frame. A `Segment` is opaque: it is read as bytes, converted into a `Vec<u8>`, or given to another frame, so the frame can later hold other storage without breaking its callers.
- **Slices.** A producer holding only a slice writes it through a provided `write_all(&[u8])`, which copies it into a frame.

### Bodies that hold their data

- **`BufferedBody`** gives its chunks as shared or static data, taken by their handle, so it rewinds as today. Owned chunks, such as the default `Vec<u8>`, are held in an `Arc` once, when the body is built, without a copy, and shared with each read, so that a rewindable response is written from where it is rather than cloned; `chunks()`, which returns the chunks as given, changes with it. It provides `try_read`, since its data is always ready. `HeadBody` and `EmptyBody` mark the end.
- **The channel**, `BodyReader` and `BodyWriter`, keeps a queue of the storage it took from frames, and gives the front of it to the reader's frame. A producer's frame has a threshold of 0, so its owned buffers move through the channel without copies, as today, and only the writer's batch copies small data. Data is queued in pieces that fit the channel's byte limit, however the frame holds it: given data larger than the limit is shared, an owned vector behind an `Arc`, and taken in views of the same bytes, without a copy, so the same data is never accepted or refused according to how the frame stores it. Only trailers larger than the limit are refused.

### HTTP/1 bodies

`IncomingBody` and `LentBody`, which carry request bodies to servers and response bodies to clients, and raw input after a switch:

- With input in the connection's buffer, a read copies as much as the framing allows into the frame's spare room and returns at once; with none, a read of at least the connection's read size, 16 KiB by default, reads the transport directly into the frame's spare room, limited to the body's remaining framed length or the current chunk's remaining length, or not at all for raw input, so input after the body, such as a pipelined request, is never read into the frame. A smaller read goes through the connection's buffer, so one system call also reads what follows, such as the next chunk's delimiter and size line, as many calls as before.
- Chunked framing's sizes, delimiters and trailers are parsed from the connection's buffer as today. `try_read` parses them too when they are buffered, so a small chunked body is read without a read's future.
- `LentBody`'s reads take the connection's input from its shared slot only for the length of a read, as today, so the connection reclaims its input at once.

### Writers

- **HTTP/1's response and request writers** keep a frame each, which is also their batch buffer, with room in front for a chunk's size line. The head is written into the frame, and the body read after it, so small data from the head and successive reads or gives collects there and is sent together, once the batch holds 16 KiB, before a read that may wait, or at the end. Large given data, held as the frame's given segment, is sent from where it is, after the own buffer's data, in one vectored write with it. A chunk read into an empty frame takes its size line in the room in front; a chunk read after batched data takes it in a slot opened before the read, which, once the size is known, closes by moving the shorter side, the data before it or the chunk. The CRLF closing a chunk goes in front of the next size line or the last chunk, so nothing is added after data that may be given, and a chunk read into the frame's own buffer is sent with its framing in one write; before a read that may wait, the writer closes the open chunk, so the peer has whole chunks while the body waits. A large given chunk goes with its framing, and the head before it, in that one vectored write.
- **HTTP/2's and HTTP/3's connection drivers**, when they come, read each stream's outgoing body into a frame whose read limit they set to the stream's flow-control credit, so that they keep choosing which stream to send and how much. Credit for received data is released by the read that takes it, as the [HTTP/2 design](http2.md) already requires.

### The client

- **Uploads.** The request's sink keeps the frame being written. When the sink is idle, `call` reads the request body into the sink's frame and starts the sink's write in the same step as the read's result, with no wait between them; reading and writing stay serial, as today. Dropping the upload's future still loses nothing: the sink keeps a write in progress in its frame, and the driver continues the upload from it. A body that holds its data gives it to the frame, without a copy.
- **Imperative writes.** `RequestBodyWriter::write` sends from the caller's frame, through one boxed write, as [erased bodies](#erased-bodies) describe, since the sink that owns the request writer hides its type. A write dropped before it returns abandons the exchange, so it needs no frame of the sink's to survive in.
- **HTTP/1's direct writes.** A request's data is sent from where it is, the own buffer's and the given segment's, in one vectored write with a chunk's size line before it and its closing line after it, and, when the frame ends the body without trailers, the last chunk and final line too. Nothing is added to the caller's frame, so a write that fails leaves only its data there.
- **Responses.** The streaming response body's input, before this step an erased generator yielding owned frames, is an erased object that reads the response head and then lets the body read the transport into the caller's frame. The response body owns the connection's reader through the client's return handle, rather than borrowing it, with the body's framing detached from the reader, as `base-http1`'s `ResponseReader::read_response_detached` and `read_body` provide. Its type is erased, so a read that may wait is boxed, as [erased bodies](#erased-bodies) describe: `read` first takes input the connection has already buffered, as `try_read` does, without one. The erased object lives in the per-connection reused allocation the generator had.

### Erased bodies

A body read through a type that hides its own, such as the client's response body, which hides its transport, or a middleware's body of a type chosen at run time, cannot return its read's future, whose type is the hidden body's, and cannot keep it between calls, since it borrows the caller's frame for one read. Recreating it at each poll and dropping it when pending is not an option: a dropped read loses no data, but the readiness wait it registered goes with it, so nothing wakes the task when input arrives. An erased body therefore boxes each read that may wait, keeping the read alive for the caller's whole `read`. Its `read` first takes what is already in memory with `try_read`, which needs no future: `try_read` performs no I/O, as its contract says, so a try that finds nothing costs little. `base-http` provides the object-safe form of `ReadableBody`, `DynReadableBody`, which every readable body implements, and `BoxedBody`, so that each erasing layer does not do this itself. `DynReadableBody`'s methods are named apart from `ReadableBody`'s, so that both traits can be in scope.

A write through a hidden type is boxed for the same reason, rather than copying the caller's frame into a frame of its own: the client's imperative request writes, whose sink hides the request writer, box each write from the caller's frame.

### Contracts relied on

What the layers below guarantee, as this design uses it:

- **A dropped read keeps its data.** Dropping or cancelling a pending read on a scheduler socket or TLS stream transfers no bytes and loses none; an HTTP/1 body records a read's effect only when it returns.
- **A dropped read loses its wakeup.** base-scheduler's readiness waits own their wakers: dropping a pending wait removes its waker, on the selector and io_uring backends, so that an abandoned wait never wakes anyone. A caller that drops a pending read must poll another before it can be woken.
- **Waits are on readiness.** The io_uring backend waits for readiness and then receives synchronously into the caller's buffer, as the selector backend does, so dropping a pending read cancels no submitted receive.
- **`try_read_into` reaches the transport without waiting,** unlike polling a read once, and leaves nothing pending. A body's `try_read` does not use it: it takes only what is in memory.
- **Vectored writes.** `WritableStream::write_vectored`, from `base-endpoint` 0.4.3, accepts a prefix of several slices' bytes in one transfer, without advancing them; a socket takes up to 1024 slices at once, and TLS encrypts the slices as one write.

### Other consumers

Content parsing, upload stores and the fixtures' `collect` keep frames of their own, created per body where nothing longer-lived holds one, which costs what a body needs, since HTTP/1 bodies ask `spare_up_to` for their remaining length. A proxy forwards a body by reading it into a frame and writing the frame to the outgoing body.

### The WebSocket decoder

- **Input.** The decoder's input is a frame of its own. `push` gives it a buffer, taken without a copy when the decoder has read all its input, as today, since the decoder's frame has a threshold of 0; a session reads its input body into the decoder's frame instead, through `input()`, which lends the frame. In both, a read returning `None` means that the decoder cannot progress without more input. Unmasking in place uses `data_mut`, which copies only when a pushed buffer arrived while input remained unread, gathering both into the own buffer, as today's decoder copies a pushed chunk after unread input.
- **Growth.** The decoder reads a read size at a time, 16 KiB by default. While a message in one frame, within the message limit, is read with `next_message`, it reserves room past the input already received of at most a bounded step, 256 KiB by default, never the announced length at once, so that a header alone commits no memory, and it leaves the frame unread until it is whole, so that it is returned borrowed from the decoder's storage however large.
- **Touched memory.** A frame grows as a vector does and initializes what it grows to, up to what it keeps when emptied; with a large `retain`, that is up to about twice the room asked for, touched rather than only reserved. The fourth step measures the decoder's memory per connection with this, and limits growth to the room asked for if it matters.
- **Text.** While it waits, the decoder checks the frame's text as it arrives, so that invalid text fails at once, as today.
- **Compression.** With permessage-deflate, compressed frames never grow the input; they are read in read-size pieces and inflated into the assembly buffer, as the [WebSocket design](websocket.md#permessage-deflate) requires.
- **Cost.** The first large message on a connection pays for growing the decoder's own buffer, which moves what has arrived. The decoder retains what it grew up to a cap, 1 MiB by default and configurable, so later messages up to the cap reuse it, and a larger message regrows the buffer and frees it once read, bounding the memory each connection keeps.

### Efficiency

- A read through an HTTP/1 body allocates nothing, and copies at most once beyond the system call, only for input already buffered with a head or a previous read.
- A WebSocket message in one frame, read with `next_message` over HTTP/1, is copied once in all when it arrives after its header's read, once the decoder's buffer has grown.
- Data a body holds, owned, shared or static, given to a writer's frame, is written from where it is when large, and batched when small, as chunks are today.
- A proxy forwarding a body over HTTP/1 copies each byte only in the two connections' system calls, when the incoming body reads the transport straight into the frame the outgoing writer sends from.
- A body read as a `ReadableStream` copies nothing beyond what the body itself copies.

## Rationale

### One way to read, into a frame the caller owns

A body read into a frame its caller owns serves every kind of data with one method: data from a transport is read straight into the frame, and data a body already holds is given to it. A read still consumes at once, as today, so cancellation safety, the client's drop-safe hand-off and wrappers work as they do now. An earlier version offered a body's own storage to borrow, `lend` and `consume`, beside reading into a caller's buffer; it needed two contracts, a peek that a separate call committed, rules for wrappers that forward one but not the other, and an adapter to keep the client's hand-off safe, all of which the frame removes.

### Storage hidden in the frame

Whether a frame copies or takes a body's data, holds it by a shared handle, compacts or grows, keeps room in front for framing, or reads into a caller's slice, are decisions about memory that bodies and consumers need not make. Keeping them in the frame means each copy is made once, where the data is used, and the frame can later hold pooled or kernel-provided buffers without changing any body. The life cycle of the data stays with the frame's owner, as it does with an owned chunk.

### Bodies pulled

Bodies stay pulled, as the [implementation notes](implementation.md#body-interfaces) decided when they removed earlier streaming body types in favour of one pull abstraction, and as HTTP/2's [connection driver](duplex.md#protocol-specific-progress-owners) needs, choosing among streams under flow control and priority. A version of this design had bodies that hold their data push it through `Streamable` on every message; review showed that it reversed both decisions, and giving data to a writer's frame achieves the same single copy while pulled.

### Writing from a frame

Writing from a frame, as reading fills one, makes forwarding one loop, keeps unsent data with its owner across a cancelled write, and lets a channel take data a body gave without copying. A writable body that accepted slices, as `WritableStream` does, would need a second way for a channel to take owned data, and a slice producer pays one copy through `write_all`, which it would pay into a channel's queue anyway.

### The end and trailers in the frame

The last data's end lets a writer finish without another read. Trailers in the frame reach every consumer through every wrapper that passes the frame on, where a separate call can be forgotten by a wrapper and silently dropped.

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

Each step of the implementation measures, as its exit evidence, the first step including a Miri job in CI and frames created per request for `Content-Length` and chunked bodies, since between chunks a body does not know what it needs and a new frame allocates its read size: reads over a loopback socket and over TLS; small requests read into a reused frame, which the prototype brought to chunks' cost with `try_read`; a channel producer feeding HTTP/1's writer; small requests per second, with the hello benchmark; tiny framing units, 1 KiB chunks; the decoder through its frame, its memory per connection under adversarial headers, and its first large message on a fresh connection; allocation counts; the client's `call`, uploads and responses; and a proxy forwarding between two HTTP/1 connections, with `Content-Length` and chunked output, counting system calls.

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

## Scope

`ReadableBody`, `WritableBody`, `Frame` and every body in `base-http`; `IncomingBody`, `LentBody`, raw input and the writers in `base-http1`; the server and client in `base-http-server` and `base-http-client`; `base-http-content`; the fixtures; the `wire` decoder in `base-http-websocket`; and the benchmarks above. Other design notes describe the body interfaces this replaces, and change with it: the [proposal](proposal.md#5-streaming-body-contract)'s streaming body contract and the [implementation notes](implementation.md#body-interfaces), which have owned frames and `Data: Chunk`; [HTTP/2](http2.md) and [HTTP/3](http3.md), which name `BodyFrame`; [duplex](duplex.md)'s direct writable client, which writes owned frames; and the [WebSocket design](websocket.md#frame-codec)'s decoder, which takes ownership of received chunks.

## Validation

- **Frames.** Tests of each kind of storage; data in two segments, read a segment at a time and gathered by `data_mut`; the cached segments under Miri in CI, with both aliasing models, across moves, threads and owners returning other bytes; the read limit, retained room and shrinking with its slack; slots through compaction and `prepend`; `spare` always offering the read size, compacting and growing only by `reserve`; returning to the own buffer once given data is drained; `give` above and below the threshold, into an empty frame and one holding data; `data_mut` copying shared and static data; room in front preserved through emptying, compacting and resetting, and `prepend`; a borrowed frame; `end`, trailers and `reset`; and a read into an ended frame reported.
- **Interface.** Tests that reads stop at the body's end and never wait once they have data; that `try_read` returns false unless it added data or marked the end, including for a full frame, and that wrappers forward it; that the end comes with the last data when known; that trailers come once; that a dropped read loses nothing and leaves the frame's data unchanged; that the stream adapter reads into the caller's slice and maps every case; and that a channel takes given data without copying and copies the own buffer.
- **HTTP/1.** Tests over every framing, fixed, chunked with extensions and trailers, close-delimited and raw, at every split of input between buffered and unbuffered, with frames of every read size from one byte, checking that input after the body, a pipelined request or tunnel data, is never read into the frame, and that reads through a scheduler socket and TLS are cancellation safe. Coverage stays at 100%.
- **Client.** The upload's hand-off to the driver, dropped at every point, with the sink's frame keeping the write in progress; the response body read through the erased reader, and closed early.
- **Decoder.** The fuzz target gains a decoder fed by reads into its frame in arbitrary lengths, compared with the reference model exactly, including invalid text failing before its frame is whole; unit tests for growth in bounded steps, the limit and moving unread input; a test that a header announcing a large frame commits no more than the step; the allocation test for steady-state reads.
- **Measurements on hana.** Those [with the implementation](#measurements-with-the-implementation), the WebSocket codec comparison, and the hello and client benchmarks, which must not regress.

## What exists

The first and second steps are implemented, and the third is in progress, on `base-endpoint` with `write_vectored`:

- `Frame`, `Shared` and `Segment` ([`src/body/frame.rs`](../src/body/frame.rs), [`shared.rs`](../src/body/frame/shared.rs)), the one place `base-http` allows `unsafe` code, checked under Miri in CI. Both traits read into and write from frames, with `try_read` ([`src/body/mod.rs`](../src/body/mod.rs)); `BufferedBody`, `HeadBody`, `EmptyBody` and the channel are rewritten for them.
- HTTP/1 bodies read into frames, directly from the transport for reads of at least the connection's read size, with `try_read` for buffered input and chunk boundaries ([`crates/http1/src/input.rs`](../crates/http1/src/input.rs), [`lent.rs`](../crates/http1/src/lent.rs)). HTTP/1's writer keeps one frame, which is its batch buffer: the head is written into it and the body read after it, as [Writers](#writers) describes ([`crates/http1/src/output.rs`](../crates/http1/src/output.rs)).
- `DynReadableBody`, `BoxedBody` and `BoxedRead` ([`src/body/boxed.rs`](../src/body/boxed.rs)); `Frame::segments`.
- HTTP/1's imperative `write` sends from the caller's frame in one vectored write with its framing, the writer's batch sends its two segments in one, and `ResponseReader::read_response_detached`, `read_body` and `try_read_body` read a response body detached from its reader ([`crates/http1/src/client.rs`](../crates/http1/src/client.rs), [`output.rs`](../crates/http1/src/output.rs)).
- The client's upload reads into its sink's frame, which the sink sends from ([`crates/client/src/call.rs`](../crates/client/src/call.rs), [`sink.rs`](../crates/client/src/sink.rs)); its imperative writes send from the caller's frame through a boxed write, and its response body reads the transport into the caller's frame through `DynReadableBody`, boxing each read that may wait ([`writable.rs`](../crates/client/src/writable.rs)).
- Content parsing keeps what the parser has not consumed in its frame, parsing data where it is when the frame holds one segment ([`crates/content/src/read_content.rs`](../crates/content/src/read_content.rs)).
- The WebSocket decoder still takes pushed vectors, until the fourth step.
- The prototypes are on the local branch `read-into-prototype`: `Frame` with its own buffer, read size, room in front, slots, one given segment, owned, shared or static, in two representations, and borrowing, `BufferedBody::read_frame`, `IncomingBody::read_into`, `read_frame` and `try_read_frame`, the decoder's `spare` and `filled`, and `benchmarks/read-into`.
