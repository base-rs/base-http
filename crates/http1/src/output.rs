// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Error, Exchange, wire};
use base_endpoint::stream::WritableStream;
use base_http::{
    InterimHandler, Response, ResponseMetadata, Status, Version,
    body::{Frame, ReadableBody},
};
use base_scheduler::{Cancellation, OperationResult};
use std::{
    future::{Future, poll_fn},
    io::{self, IoSlice},
    pin::pin,
    task::Poll,
};

async fn wait<F: Future>(future: F, cancellation: &Cancellation) -> Result<F::Output, Error> {
    if cancellation.is_never() {
        return Ok(future.await);
    }
    let mut future = pin!(future);
    let mut cancelled = pin!(cancellation.cancelled());
    poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Error::Cancelled));
        }
        future.as_mut().poll(cx).map(Ok)
    })
    .await
}

// Bound copied output independently of the number or size of body chunks.
// The writer's frame takes given data of this size or more without a copy, so
// a frame holding given data is always at least this full, and is sent before
// anything is added after it.
const OUTPUT_BATCH_LIMIT: usize = 16 * 1024;

// The room a message's head starts with.
const HEAD_ROOM: usize = 256;

// The longest chunk size line, with the CRLF closing the chunk before it, 16
// hexadecimal digits and its own CRLF, which the frame keeps room for in
// front of a chunk read into it.
const CHUNK_LINE: usize = 20;

// The size line of a chunk of `length` bytes in `line`, after the CRLF
// closing the chunk before it when `after` says one is open.
fn chunk_line(length: usize, after: bool, line: &mut [u8; CHUNK_LINE]) -> &[u8] {
    let mut start = CHUNK_LINE - 2;
    line[start..].copy_from_slice(b"\r\n");
    let mut value = length;
    loop {
        start -= 1;
        line[start] = b"0123456789abcdef"[value & 0xf];
        value >>= 4;
        if value == 0 {
            break;
        }
    }
    if after {
        start -= 2;
        line[start..start + 2].copy_from_slice(b"\r\n");
    }
    &line[start..]
}

// Write all of the slices' bytes, in order, in as few transfers as the
// transport takes them.
async fn send_vectored<W: WritableStream>(
    writer: &mut W,
    mut slices: &mut [IoSlice<'_>],
    cancellation: &Cancellation,
) -> Result<(), Error> {
    IoSlice::advance_slices(&mut slices, 0);
    while !slices.is_empty() {
        let n = progressed(write_slices(writer, slices, cancellation).await)?;
        IoSlice::advance_slices(&mut slices, n);
    }
    Ok(())
}

// Write a prefix of the slices' bytes: one vectored write when more than one
// holds data, and otherwise a plain write, which costs a socket less.
async fn write_slices<W: WritableStream>(
    writer: &mut W,
    slices: &[IoSlice<'_>],
    cancellation: &Cancellation,
) -> OperationResult<usize> {
    let mut data = slices.iter().filter(|slice| !slice.is_empty());
    match (data.next(), data.next()) {
        (Some(only), None) => writer.write(only, cancellation).await,
        _ => writer.write_vectored(slices, cancellation).await,
    }
}

// A write's count, which must show progress.
fn progressed(result: OperationResult<usize>) -> Result<usize, Error> {
    let n = result?;
    if n == 0 {
        return Err(
            io::Error::new(io::ErrorKind::WriteZero, "HTTP output made no progress").into(),
        );
    }
    Ok(n)
}

// Write some of `bytes`, at least one.
async fn send_some<W: WritableStream>(
    writer: &mut W,
    bytes: &[u8],
    cancellation: &Cancellation,
) -> Result<usize, Error> {
    progressed(writer.write(bytes, cancellation).await)
}

async fn send_all<W: WritableStream>(
    writer: &mut W,
    mut bytes: &[u8],
    cancellation: &Cancellation,
) -> Result<(), Error> {
    while !bytes.is_empty() {
        bytes = &bytes[send_some(writer, bytes, cancellation).await?..];
    }
    Ok(())
}

/// The response lane. A partially sent or abandoned response permanently
/// poisons admission. The owner must still await `close` to retire the backend.
pub struct ResponseWriter<W> {
    writer: W,
    // The batch: heads, framing and small data are written into it, and
    // bodies are read into it after them, so that a small message is sent in
    // one write. It keeps room in front for a chunk's size line.
    frame: Frame<'static>,
    usable: bool,
    // Whether every message begun has been written whole.
    complete: bool,
    continue_sent: bool,
}

impl<W: WritableStream> ResponseWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            frame: Frame::new()
                .with_threshold(OUTPUT_BATCH_LIMIT)
                .with_front(CHUNK_LINE),
            usable: true,
            complete: true,
            continue_sent: false,
        }
    }

    /// Whether every message begun has been written whole, so that ending the
    /// output now cannot make a message cut short look complete to the peer.
    pub fn is_complete(&self) -> bool {
        self.complete
    }
    /// Whether another message can be written. A failed write which leaves output usable wrote none of its message, so the owner can still send a different response.
    pub fn is_usable(&self) -> bool {
        self.usable
    }
    pub fn interim(&mut self, version: Version) -> InterimWriter<'_, W> {
        InterimWriter {
            output: self,
            version,
        }
    }

    /// Best-effort rejection for invalid input, followed by connection closure.
    pub async fn reject(
        &mut self,
        status: Status,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        cancellation.check()?;
        if !self.usable {
            return Err(Error::Invalid("response output is not reusable"));
        }
        self.usable = false;
        self.complete = false;
        self.write_start_line(status, Version::Http11);
        self.buffer(b"Content-Length: 0\r\nConnection: close\r\n\r\n");
        self.flush(cancellation).await?;
        self.complete = true;
        Ok(())
    }

    pub(crate) async fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        cancellation.check()?;
        if bytes.len() > OUTPUT_BATCH_LIMIT.saturating_sub(self.frame.len()) {
            self.send_pending(cancellation).await?;
        }
        if bytes.len() >= OUTPUT_BATCH_LIMIT {
            // Large chunks retain their existing owner and are not copied.
            return send_all(&mut self.writer, bytes, cancellation).await;
        }
        self.buffer(bytes);
        Ok(())
    }

    async fn send_pending(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        // The lane is already poisoned while sending. On error/cancellation the
        // retained prefix must never be retried by a subsequent message or close.
        // Both segments, the own buffer's, then any given, in one vectored
        // write, advancing past what each write accepts, so that it is never
        // sent again.
        while !self.frame.is_empty() {
            let [own, given] = self.frame.segments();
            let slices = [IoSlice::new(own), IoSlice::new(given)];
            let n = write_slices(&mut self.writer, &slices, cancellation).await;
            self.frame.advance(progressed(n)?);
        }
        Ok(())
    }

    #[inline]
    fn buffer(&mut self, bytes: &[u8]) {
        self.frame.extend(bytes);
    }

    // Copy `name: value` and its line end into the batch, finding room for
    // the field once, with the separators copied as constants.
    #[inline]
    fn buffer_field(&mut self, name: &[u8], value: &[u8]) {
        let size = name.len() + value.len() + 4;
        // An ended frame takes no reads, but a writer still adds trailers,
        // through the copies below; otherwise there is always room, since a
        // field is buffered only when it fits the batch and the frame grows.
        if !self.frame.is_end()
            && let Some(spare) = self.frame.spare_up_to(size).get_mut(..size)
        {
            let (name_part, rest) = spare.split_at_mut(name.len());
            name_part.copy_from_slice(name);
            let (separator, rest) = rest.split_at_mut(2);
            separator.copy_from_slice(b": ");
            let (value_part, end) = rest.split_at_mut(value.len());
            value_part.copy_from_slice(value);
            end.copy_from_slice(b"\r\n");
            self.frame.filled(size);
            return;
        }
        self.buffer(name);
        self.buffer(b": ");
        self.buffer(value);
        self.buffer(b"\r\n");
    }

    // Every message starts with an empty batch, since the previous message or interim head was flushed, so its start line always fits.
    fn write_start_line(&mut self, status: Status, version: Version) {
        // Room for a typical head at once, so that a connection's first
        // message does not grow the frame field by field.
        self.frame.reserve(HEAD_ROOM);
        if status == Status::OK && version == Version::Http11 {
            self.buffer(b"HTTP/1.1 200 OK\r\n");
            return;
        }
        let version = match version {
            Version::Http10 => b"HTTP/1.0 ",
            Version::Http11 => b"HTTP/1.1 ",
            _ => unreachable!("HTTP/1 exchanges and interim writers are HTTP/1.0 or HTTP/1.1"),
        };
        let status_code = status.as_u16();
        let code = [
            b'0' + (status_code / 100) as u8,
            b'0' + (status_code / 10 % 10) as u8,
            b'0' + (status_code % 10) as u8,
            b' ',
        ];
        let reason = status.description().unwrap_or("").as_bytes();
        self.buffer(version);
        self.buffer(&code);
        self.buffer(reason);
        self.buffer(b"\r\n");
    }

    async fn write_fields(
        &mut self,
        fields: &[base_http::Field],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        for field in fields {
            if !self.try_field(field.name(), field.value()) {
                self.write_field(field.name(), field.value(), cancellation)
                    .await?;
            }
        }
        Ok(())
    }

    // Copy a field into the batch when it fits, reporting whether it did.
    #[inline]
    fn try_field(&mut self, name: &str, value: &[u8]) -> bool {
        let size = name.len().saturating_add(value.len()).saturating_add(4);
        if size <= OUTPUT_BATCH_LIMIT.saturating_sub(self.frame.len()) {
            self.buffer_field(name.as_bytes(), value);
            return true;
        }
        false
    }

    // Write a field `try_field` found does not fit, sending the batch first
    // and the field in pieces; most fields fit, checked without a future.
    async fn write_field(
        &mut self,
        name: &str,
        value: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.write_all(name.as_bytes(), cancellation).await?;
        self.write_all(b": ", cancellation).await?;
        self.write_all(value, cancellation).await?;
        self.write_all(b"\r\n", cancellation).await
    }

    async fn write_plan(
        &mut self,
        plan: &Plan<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.write_start_line(plan.response.status, plan.version);
        for field in plan.response.fields.pairs() {
            if (plan.upgrade.is_some() && field.name().eq_ignore_ascii_case("upgrade"))
                || (matches!(plan.framing, Framing::Chunked(_))
                    && field.name().eq_ignore_ascii_case("content-length"))
            {
                continue;
            }
            if !self.try_field(field.name(), field.value()) {
                self.write_field(field.name(), field.value(), cancellation)
                    .await?;
            }
        }
        if let Some(protocol) = plan.upgrade
            && !self.try_field("Upgrade", protocol)
        {
            self.write_field("Upgrade", protocol, cancellation).await?;
        }
        if plan.connection_upgrade && !self.try_field("Connection", b"upgrade") {
            self.write_field("Connection", b"upgrade", cancellation)
                .await?;
        }
        if let Some(length) = plan.content_length {
            let mut digits = [0; 20];
            let bytes = decimal(length, &mut digits);
            if !self.try_field("Content-Length", bytes) {
                self.write_field("Content-Length", bytes, cancellation)
                    .await?;
            }
        }
        if plan.chunked && !self.try_field("Transfer-Encoding", b"chunked") {
            self.write_field("Transfer-Encoding", b"chunked", cancellation)
                .await?;
        }
        if let Some(option) = plan.connection
            && !self.try_field("Connection", option)
        {
            self.write_field("Connection", option, cancellation).await?;
        }
        if self.frame.len() < OUTPUT_BATCH_LIMIT - 1 {
            self.buffer(b"\r\n");
            return Ok(());
        }
        self.write_all(b"\r\n", cancellation).await
    }

    /// Write one final response. `true` means output permits persistence; the
    /// connection owner must also finish input and join concurrent work before
    /// admitting another request. Discarded input disables persistence.
    ///
    /// A response refused before any of it is written, such as one with an informational status, conflicting framing or a `Content-Length` field its body contradicts, leaves output usable.
    ///
    /// A response to an HTTP/1.0 request has no chunked framing, so any trailers its body produces are dropped.
    pub async fn write_response<B: ReadableBody>(
        &mut self,
        exchange: &Exchange,
        response: &mut Response<B>,
        cancellation: &Cancellation,
    ) -> Result<bool, Error> {
        let result = self
            .write_response_inner(exchange, response, cancellation)
            .await;
        response.body.close(None);
        result
    }

    async fn write_response_inner<B: ReadableBody>(
        &mut self,
        exchange: &Exchange,
        response: &mut Response<B>,
        cancellation: &Cancellation,
    ) -> Result<bool, Error> {
        cancellation.check()?;
        if !self.usable {
            return Err(Error::Invalid("response output is not reusable"));
        }
        let (framing, persistent, tunnel) = {
            let plan = plan(
                exchange,
                &response.metadata,
                response.body.length(),
                response.body.may_have_trailers(),
            )?;
            if plan.tunnel
                && response.metadata.status == Status::SWITCHING_PROTOCOLS
                && !self.continue_sent
                && exchange.expects_continue()
            {
                self.interim(Version::Http11)
                    .on_interim_response(ResponseMetadata::new(Status::CONTINUE), cancellation)
                    .await?;
            }
            self.usable = false;
            self.complete = false;
            self.write_plan(&plan, cancellation).await?;
            if plan.tunnel {
                // Commit the handshake before the first potentially blocking input read.
                self.flush(cancellation).await?;
                exchange.switch();
            }
            (plan.framing, plan.persistent, plan.tunnel)
        };
        let encoding = BodyEncoder::new(
            framing,
            !tunnel && response.metadata.status == Status::RESET_CONTENT,
        )
        .discard_trailers(!tunnel && exchange.version() == Version::Http10);
        self.write_body(&mut response.body, encoding, cancellation)
            .await?;
        self.usable = persistent;
        self.complete = true;
        self.continue_sent = false;
        Ok(persistent)
    }

    pub(crate) fn begin(&mut self) -> Result<(), Error> {
        if !self.usable {
            return Err(Error::Invalid("output is not reusable"));
        }
        self.usable = false;
        self.complete = false;
        Ok(())
    }

    pub(crate) fn completed(&mut self, persistent: bool) {
        self.usable = persistent;
        self.complete = true;
    }

    /// A failure that may have sent part of a message, which leaves the output
    /// neither reusable nor complete.
    pub(crate) fn failed(&mut self) {
        self.usable = false;
        self.complete = false;
    }

    pub(crate) async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.send_pending(cancellation).await?;
        Ok(self.writer.flush(cancellation).await?)
    }

    pub(crate) async fn write_body<B: ReadableBody>(
        &mut self,
        body: &mut B,
        mut encoding: BodyEncoder,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mut result = Ok(());
        if !matches!(encoding.framing, Framing::Absent) {
            result = self.read_body(body, &mut encoding, cancellation).await;
        }
        if result.is_ok() {
            result = self.flush(cancellation).await;
        }
        // The frame is ended, or holds what a failed message left, which the
        // poisoned lane never sends.
        self.frame.reset();
        result
    }

    // Read the body into the batch after what it holds, framing each read's
    // data where it is, and sending the batch when it is full or the body
    // has nothing ready.
    async fn read_body<B: ReadableBody>(
        &mut self,
        body: &mut B,
        encoding: &mut BodyEncoder,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let failed = |error: B::Error| {
            if cancellation.is_cancelled() {
                Error::Cancelled
            } else {
                Error::Body(Box::new(error))
            }
        };
        let chunked = matches!(encoding.framing, Framing::Chunked(_));
        loop {
            // A chunk's size line goes in a slot after what the batch holds,
            // or in the room in front of an empty batch.
            let mut slotted = chunked && !self.frame.is_empty();
            if slotted {
                self.frame.slot(CHUNK_LINE);
            }
            let mut before = self.frame.len();
            // What the body has ready is taken without a read's future.
            if !body.try_read(&mut self.frame).map_err(failed)? {
                // A read may wait, and holds the frame while it does, so the
                // batch is sent first; the read once started is kept.
                // The open chunk is closed first, so the peer has whole
                // chunks while the body waits; the batch holds no given data
                // here, so adding to it copies nothing.
                if !self.frame.is_empty() {
                    if slotted {
                        self.frame.fill_slot(b"");
                        slotted = false;
                    }
                    if encoding.open {
                        self.frame.extend(b"\r\n");
                        encoding.open = false;
                    }
                    self.send_pending(cancellation).await?;
                }
                before = 0;
                let mut read = pin!(wait(body.read(&mut self.frame, cancellation), cancellation));
                let ready = poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
                match ready {
                    Poll::Ready(result) => result,
                    // The transport flushes what it holds while the read
                    // waits, borrowing none of the frame.
                    Poll::Pending => {
                        if encoding.open {
                            send_all(&mut self.writer, b"\r\n", cancellation).await?;
                            encoding.open = false;
                        }
                        self.writer.flush(cancellation).await?;
                        read.await
                    }
                }?
                .map_err(failed)?;
            }
            let added = self.frame.len() - before;
            let last = encoding.frame_read(&mut self.frame, slotted, added)?;
            // Given data makes the batch full, so it is sent before anything
            // is added after it.
            if self.frame.len() >= OUTPUT_BATCH_LIMIT {
                self.send_pending(cancellation).await?;
            }
            if self.frame.is_end() {
                encoding.finish(self.frame.take_trailers())?;
                if encoding.end_requires_output() {
                    encoding.write_end(self, last, cancellation).await?;
                }
                return Ok(());
            }
        }
    }

    /// End the output, telling the peer no more follows while input keeps
    /// working, as [`WritableStream::finish`] does. Every message is sent when
    /// it is written, so output only remains pending after a failed write,
    /// which left its message incomplete; it is discarded, as by `close`. Check
    /// [`is_complete`](Self::is_complete) first, since ending output after an
    /// incomplete message can make it look complete. No further message can be
    /// written.
    pub async fn finish(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.usable = false;
        self.frame.reset();
        Ok(self.writer.finish(cancellation).await?)
    }

    pub async fn close(&mut self) -> io::Result<()> {
        self.usable = false;
        self.frame.reset();
        self.writer.close().await
    }
}

/// Statically dispatched interim-response hook borrowing the output lane.
pub struct InterimWriter<'a, W> {
    output: &'a mut ResponseWriter<W>,
    version: Version,
}

impl<W: WritableStream> InterimHandler for InterimWriter<'_, W> {
    type Error = Error;
    async fn on_interim_response(
        &mut self,
        response: ResponseMetadata,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        cancellation.check()?;
        if !self.output.usable {
            return Err(Error::Invalid("response output is not reusable"));
        }
        if !response.status.is_informational() || response.status == Status::SWITCHING_PROTOCOLS {
            return Err(Error::Invalid("invalid interim status"));
        }
        if self.version != Version::Http11 {
            return Err(Error::Invalid("HTTP/1.0 interim response"));
        }
        if response.fields.contains("content-length")
            || response.fields.contains("transfer-encoding")
            || response.content_length.is_some()
            || response.protocol.is_some()
        {
            return Err(Error::Invalid("invalid interim framing"));
        }
        wire::output_fields(response.fields.pairs())?;
        self.output.usable = false;
        self.output.complete = false;
        self.output.write_start_line(response.status, self.version);
        self.output
            .write_fields(response.fields.pairs(), cancellation)
            .await?;
        self.output.write_all(b"\r\n", cancellation).await?;
        self.output.flush(cancellation).await?;
        if response.status == Status::CONTINUE {
            self.output.continue_sent = true;
        }
        self.output.usable = true;
        self.output.complete = true;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Framing {
    Absent,
    Fixed(u64),
    Chunked(Option<u64>),
    Raw,
}
/// Incremental body framing shared by pull and imperative output. The owner
/// poisons its lane before entering this state and restores reuse only at EOF.
pub(crate) struct BodyEncoder {
    framing: Framing,
    total: u64,
    // Whether a chunk read into the writer's frame awaits its closing CRLF,
    // which goes in front of what follows, so nothing is added after data
    // that may be sent from where it is.
    open: bool,
    trailers: Option<base_http::Fields>,
    forbid_content: bool,
    discard_trailers: bool,
}
impl BodyEncoder {
    pub(crate) fn end_requires_output(&self) -> bool {
        matches!(self.framing, Framing::Chunked(_))
    }
    pub(crate) fn new(framing: Framing, forbid_content: bool) -> Self {
        Self {
            framing,
            total: 0,
            open: false,
            trailers: None,
            forbid_content,
            discard_trailers: false,
        }
    }
    /// Accept trailers that the framing cannot carry and drop them. HTTP/1.0 has no chunked framing, and HTTP semantics permit a recipient to discard trailers, so its fixed-length and close-delimited bodies validate and then omit them.
    pub(crate) fn discard_trailers(mut self, discard: bool) -> Self {
        self.discard_trailers = discard;
        self
    }
    // Count `added` bytes of data, failing when the framing cannot carry
    // them.
    fn count(&mut self, added: usize) -> Result<(), Error> {
        // No transport carries `u64::MAX` bytes, so saturation only guards the arithmetic.
        self.total = self.total.saturating_add(added as u64);
        if self.forbid_content {
            return Err(Error::Invalid("content on 205"));
        }
        if let Framing::Fixed(limit) | Framing::Chunked(Some(limit)) = self.framing
            && self.total > limit
        {
            return Err(Error::LengthMismatch);
        }
        Ok(())
    }

    /// Write all of the frame's data, advancing it, and finish the body when
    /// the frame is ended, with its trailers. The data is sent from where it
    /// is, in one vectored write with anything batched before it, a chunk's
    /// framing around it, and the body's end after it unless it has
    /// trailers. A write that fails leaves the frame's data in it.
    pub(crate) async fn write<W: WritableStream>(
        &mut self,
        output: &mut ResponseWriter<W>,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let length = frame.len();
        if length != 0 {
            self.count(length)?;
        }
        let end = frame.is_end();
        if end {
            self.finish(frame.take_trailers())?;
        }
        let chunked = self.end_requires_output();
        let mut line = [0; CHUNK_LINE];
        let prefix = if chunked && length != 0 {
            chunk_line(length, false, &mut line)
        } else {
            b""
        };
        // The chunk's closing line, then the last chunk and, without
        // trailers, the final line.
        let suffix: &[u8] = match (chunked, length != 0, end, self.trailers.is_some()) {
            (false, ..) | (true, false, false, _) => b"",
            (true, true, false, _) => b"\r\n",
            (true, true, true, false) => b"\r\n0\r\n\r\n",
            (true, true, true, true) => b"\r\n0\r\n",
            (true, false, true, false) => b"0\r\n\r\n",
            (true, false, true, true) => b"0\r\n",
        };
        let [batched, batched_given] = output.frame.segments();
        let [own, given] = frame.segments();
        let mut slices = [
            IoSlice::new(batched),
            IoSlice::new(batched_given),
            IoSlice::new(prefix),
            IoSlice::new(own),
            IoSlice::new(given),
            IoSlice::new(suffix),
        ];
        let sent = send_vectored(&mut output.writer, &mut slices, cancellation).await;
        // What was batched is sent, or, after a failure, never sent again.
        output.frame.advance(output.frame.len());
        sent?;
        frame.advance(length);
        if chunked && end && self.trailers.is_some() {
            // The trailers are batched, and sent by the flush that follows.
            self.write_end(output, true, cancellation).await?;
        }
        Ok(())
    }

    // Frame the `added` bytes a read put at the end of the writer's own
    // frame, with the size line in its open slot when `slotted`, or else in
    // the room in front, returning whether the slot took the last chunk.
    fn frame_read(
        &mut self,
        frame: &mut Frame<'_>,
        slotted: bool,
        added: usize,
    ) -> Result<bool, Error> {
        let chunked = matches!(self.framing, Framing::Chunked(_));
        // The last chunk goes in an unused slot.
        let last = slotted && added == 0 && frame.is_end() && chunked;
        if added != 0 {
            self.count(added)?;
            if chunked {
                let mut line = [0; CHUNK_LINE];
                let line = chunk_line(added, self.open, &mut line);
                self.open = true;
                if slotted {
                    frame.fill_slot(line);
                } else {
                    let fits = frame.prepend(line);
                    debug_assert!(fits, "the frame keeps room in front for a size line");
                }
            }
        } else if slotted {
            frame.fill_slot(match (last, self.open) {
                (false, _) => b"",
                (true, false) => b"0\r\n",
                (true, true) => b"\r\n0\r\n",
            });
        }
        Ok(last)
    }

    // Check the end of the body, with `trailers`, against the framing,
    // keeping trailers a chunked body sends.
    fn finish(&mut self, trailers: Option<base_http::Fields>) -> Result<(), Error> {
        if let Some(trailers) = trailers {
            if !matches!(self.framing, Framing::Chunked(_)) && !self.discard_trailers {
                return Err(Error::Invalid("trailers require chunked framing"));
            }
            validate_trailer_fields(trailers.pairs())?;
            wire::output_fields(trailers.pairs())?;
            self.trailers = Some(trailers);
        }
        if let Framing::Fixed(limit) | Framing::Chunked(Some(limit)) = self.framing
            && self.total != limit
        {
            return Err(Error::LengthMismatch);
        }
        Ok(())
    }

    // Write the end of a chunked body: the last chunk, unless `last` says it
    // is written, the trailers and the final line.
    async fn write_end<W: WritableStream>(
        &mut self,
        output: &mut ResponseWriter<W>,
        last: bool,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if !last {
            let line: &[u8] = if self.open { b"\r\n0\r\n" } else { b"0\r\n" };
            output.write_all(line, cancellation).await?;
        }
        self.open = false;
        if let Some(trailers) = &self.trailers {
            output.write_fields(trailers.pairs(), cancellation).await?;
        }
        output.write_all(b"\r\n", cancellation).await
    }
}

// Borrow semantic fields and describe only the framing additions. This avoids
// constructing/cloning a second semantic message just to serialize a wire head.
struct Plan<'a> {
    response: &'a ResponseMetadata,
    version: Version,
    framing: Framing,
    persistent: bool,
    tunnel: bool,
    content_length: Option<u64>,
    chunked: bool,
    upgrade: Option<&'a [u8]>,
    connection_upgrade: bool,
    connection: Option<&'static [u8]>,
}

fn plan<'a>(
    exchange: &Exchange,
    response: &'a ResponseMetadata,
    length: Option<u64>,
    may_have_trailers: bool,
) -> Result<Plan<'a>, Error> {
    if !response.status.is_final() {
        return Err(Error::Invalid("final response required"));
    }
    let fields = &response.fields;
    wire::output_fields(fields.pairs())?;
    let version = exchange.version();
    if response.version.is_some_and(|v| v != version) {
        return Err(Error::Invalid("response version differs from request"));
    }
    // Derive framing and connection facts together from the initial section.
    let facts = wire::response_framing(fields)?;
    let connect = exchange.is_connect() && response.status.is_success();
    let upgrade = response.status == Status::SWITCHING_PROTOCOLS;
    let tunnel = connect || upgrade;
    let status_bodyless =
        response.status == Status::NO_CONTENT || response.status == Status::NOT_MODIFIED;
    let absent = !tunnel && (exchange.is_head() || status_bodyless);
    // Raw controls are written deliberately, so they stay strict: no declared length may accompany a raw Transfer-Encoding, and the body must agree with a raw Content-Length.
    if facts.chunked && (response.content_length.is_some() || facts.length.is_some()) {
        return Err(Error::Invalid("content-length with transfer-encoding"));
    }
    // A body of known length describes the data a response sends, so a typed declaration it contradicts is ignored; a response without data or framing is described by its declaration.
    let typed = if tunnel || absent {
        response.content_length
    } else {
        response.declared_length(length)
    };
    let declared = wire::declared_length(typed, facts.length)?;
    let chunked = facts.chunked;
    let mut persistent = exchange.is_persistent()
        && !exchange.is_abandoned()
        && response.persistent != Some(false)
        && !facts.close
        && !tunnel;
    let mut content_length = typed.filter(|_| facts.length.is_none());
    let mut generated_chunked = false;
    let mut selected_upgrade = None;
    let mut connection_upgrade = false;
    let mut connection = None;
    let framing;
    if tunnel {
        if !exchange.is_complete() {
            return Err(Error::Invalid("switch with unread request body"));
        }
        if declared.is_some() || chunked {
            return Err(Error::Invalid("framing fields on tunnel response"));
        }
        if upgrade {
            if version != Version::Http11 || !exchange.has_upgrade() {
                return Err(Error::Invalid("unsolicited upgrade"));
            }
            if facts.duplicate_upgrade {
                return Err(Error::Invalid("duplicate singleton field"));
            }
            let selected = response
                .protocol
                .as_ref()
                .map(|p| p.as_str().as_bytes())
                .or(facts.upgrade)
                .ok_or(Error::Invalid("missing selected protocol"))?;
            if !wire::token(selected) || !exchange.accepts_upgrade(selected) {
                return Err(Error::Invalid("upgrade protocol was not offered"));
            }
            selected_upgrade = Some(selected);
            connection_upgrade = !facts.connection_upgrade;
        } else if response.protocol.is_some() {
            return Err(Error::Invalid("protocol on traditional CONNECT"));
        }
        framing = Framing::Raw;
    } else {
        if response.protocol.is_some() {
            return Err(Error::Invalid("protocol without upgrade status"));
        }
        if facts.upgrade.is_some() {
            connection_upgrade = !facts.connection_upgrade;
        }
        if chunked && version != Version::Http11 {
            return Err(Error::Invalid("HTTP/1.0 transfer-encoding"));
        }
        if absent {
            if chunked {
                return Err(Error::Invalid(
                    "trailers or transfer-encoding on bodyless response",
                ));
            }
            if response.status == Status::NO_CONTENT {
                if declared.is_some() {
                    return Err(Error::Invalid("content-length on 204"));
                }
            } else if declared.is_none() {
                content_length = length;
            }
            framing = Framing::Absent;
        } else {
            if let (Some(actual), Some(declared)) = (length, declared)
                && actual != declared
            {
                return Err(Error::LengthMismatch);
            }
            if response.status == Status::RESET_CONTENT
                && (length.is_some_and(|n| n != 0) || declared.is_some_and(|n| n != 0))
            {
                return Err(Error::Invalid("content on 205"));
            }
            // Only HTTP/1.1 can frame trailers; HTTP/1.0 drops them. A Trailer field is only a hint, so the body alone decides.
            let trailers = may_have_trailers && version == Version::Http11;
            if response.status == Status::RESET_CONTENT
                && declared.is_none()
                && !chunked
                && !trailers
            {
                content_length = Some(0);
                framing = Framing::Fixed(0);
            } else if chunked || trailers {
                content_length = None;
                generated_chunked = !chunked;
                framing = Framing::Chunked(declared.or(length));
            } else if let Some(length) = declared.or(length) {
                if declared.is_none() {
                    content_length = Some(length);
                }
                framing = Framing::Fixed(length);
            } else if version == Version::Http11 {
                generated_chunked = true;
                framing = Framing::Chunked(declared.or(length));
            } else {
                persistent = false;
                framing = Framing::Raw;
            }
        }
        if !persistent {
            if !facts.close {
                connection = Some(&b"close"[..]);
            }
        } else if version == Version::Http10 && !facts.keep_alive {
            connection = Some(&b"keep-alive"[..]);
        }
    }
    Ok(Plan {
        response,
        version,
        framing,
        persistent,
        tunnel,
        content_length,
        chunked: generated_chunked,
        upgrade: selected_upgrade,
        connection_upgrade,
        connection,
    })
}

pub(crate) fn decimal(mut value: u64, digits: &mut [u8; 20]) -> &[u8] {
    let mut start = digits.len();
    loop {
        start -= 1;
        digits[start] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            return &digits[start..];
        }
    }
}

pub(crate) fn validate_trailer_fields(fields: &[base_http::Field]) -> Result<(), Error> {
    let policy = base_http::headers::Policy::default();
    for field in fields {
        if !policy.get(field.name()).trailer
            || ["keep-alive", "proxy-connection"]
                .iter()
                .any(|name| field.name().eq_ignore_ascii_case(name))
        {
            return Err(base_http::FieldError::InvalidTrailer(field.name().to_owned()).into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, RequestReader};
    use base_endpoint::stream::ReadableStream;
    use base_http::{Fields, Protocol, body::BufferedBody};
    use futures_lite::future::block_on;

    struct Bytes(&'static [u8]);
    impl ReadableStream for Bytes {
        async fn read_into(
            &mut self,
            buffer: &mut [u8],
            _: &Cancellation,
        ) -> OperationResult<usize> {
            self.try_read_into(buffer).map_err(Into::into)
        }
        fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let n = self.0.len().min(buffer.len());
            buffer[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
        async fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // Accepts no bytes, so the first transport write fails and reveals where a batch boundary fell.
    struct Refusing;
    impl WritableStream for Refusing {
        async fn write(&mut self, _: &[u8], _: &Cancellation) -> OperationResult<usize> {
            Err(io::Error::from(io::ErrorKind::BrokenPipe).into())
        }
        async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
            Ok(())
        }
        async fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn exchange(bytes: &'static [u8]) -> Exchange {
        let mut input = RequestReader::new(Bytes(bytes), Options::default()).unwrap();
        let exchange = block_on(input.read_request(&Cancellation::never()))
            .unwrap()
            .unwrap()
            .1;
        block_on(input.close()).unwrap();
        exchange
    }

    // A field occupying exactly `size` bytes of the batch.
    fn filler(size: usize) -> (&'static str, Vec<u8>) {
        ("x", vec![b'v'; size - 5])
    }

    fn is_broken_pipe(result: Result<impl Sized, Error>) -> bool {
        matches!(result, Err(Error::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe)
    }

    #[test]
    fn a_head_field_crossing_the_batch_limit_sends_the_batch_first() {
        const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
        const UPGRADE: &[u8] =
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n";
        const OK: usize = b"HTTP/1.1 200 OK\r\n".len();
        const SWITCHING: usize = b"HTTP/1.1 101 Switching Protocols\r\n".len();
        // Each response leaves one free byte in the batch before the generated field.
        let full = |start: usize| filler(OUTPUT_BATCH_LIMIT - 1 - start);
        type Case = (&'static [u8], Response<BufferedBody>);
        let mut cases: Vec<Case> = Vec::new();

        let mut upgrade = Response::new(Status::SWITCHING_PROTOCOLS, BufferedBody::default());
        upgrade.protocol = Some(Protocol::new("echo").unwrap());
        let (name, value) = full(SWITCHING);
        upgrade.fields.add(name, value).unwrap();
        cases.push((UPGRADE, upgrade));

        let mut advertised = Response::new(Status::OK, BufferedBody::default());
        advertised.fields.add("Upgrade", "h2c").unwrap();
        let (name, value) = full(OK + "Upgrade: h2c\r\n".len());
        advertised.fields.add(name, value).unwrap();
        cases.push((GET, advertised));

        let mut length = Response::new(Status::OK, BufferedBody::from(b"hi".to_vec()));
        let (name, value) = full(OK);
        length.fields.add(name, value).unwrap();
        cases.push((GET, length));

        let mut close = Response::new(Status::OK, BufferedBody::default());
        close.persistent = Some(false);
        close.fields.add("Content-Length", "0").unwrap();
        let (name, value) = full(OK + "Content-Length: 0\r\n".len());
        close.fields.add(name, value).unwrap();
        cases.push((GET, close));

        // A large value, a name filling the batch, and a name leaving no room for its separator.
        let mut value = Response::new(Status::OK, BufferedBody::default());
        value
            .fields
            .add("x", vec![b'v'; OUTPUT_BATCH_LIMIT + 1])
            .unwrap();
        cases.push((GET, value));
        let mut name = Response::new(Status::OK, BufferedBody::default());
        name.fields
            .add("x".repeat(OUTPUT_BATCH_LIMIT), "v")
            .unwrap();
        cases.push((GET, name));
        let mut separator = Response::new(Status::OK, BufferedBody::default());
        separator
            .fields
            .add("x".repeat(OUTPUT_BATCH_LIMIT - 1 - OK), "v")
            .unwrap();
        cases.push((GET, separator));
        // A head one byte short of the batch, so that its last line is sent
        // after it.
        let mut last = Response::new(Status::OK, BufferedBody::default());
        last.fields.add("Content-Length", "0").unwrap();
        let (name, value) = filler(OUTPUT_BATCH_LIMIT - 1 - OK - "Content-Length: 0\r\n".len());
        last.fields.add(name, value).unwrap();
        cases.push((GET, last));

        for (index, (request, mut response)) in cases.into_iter().enumerate() {
            let mut output = ResponseWriter::new(Refusing);
            let result = block_on(output.write_response(
                &exchange(request),
                &mut response,
                &Cancellation::never(),
            ));
            assert!(is_broken_pipe(result), "case {index}");
            assert!(!output.is_usable());
        }

        // A body that may have trailers generates chunked framing.
        let (body, _writer) = base_http::body::BodyReader::bounded(1, 1);
        let mut chunked = Response::new(Status::OK, body);
        let (name, value) = full(OK);
        chunked.fields.add(name, value).unwrap();
        let mut output = ResponseWriter::new(Refusing);
        let result =
            block_on(output.write_response(&exchange(GET), &mut chunked, &Cancellation::never()));
        assert!(is_broken_pipe(result));
        assert!(!output.is_usable());
    }

    #[test]
    fn interim_heads_crossing_the_batch_limit_send_the_batch_first() {
        const EARLY_HINTS: usize = b"HTTP/1.1 103 Early Hints\r\n".len();
        let large = ("link", vec![b'v'; OUTPUT_BATCH_LIMIT + 1]);
        let full = filler(OUTPUT_BATCH_LIMIT - 1 - EARLY_HINTS);
        for (name, value) in [large, full] {
            let mut output = ResponseWriter::new(Refusing);
            let mut response = ResponseMetadata::new(Status::new(103).unwrap());
            response.fields.add(name, value).unwrap();
            let result = block_on(
                output
                    .interim(Version::Http11)
                    .on_interim_response(response, &Cancellation::never()),
            );
            assert!(is_broken_pipe(result));
            assert!(!output.is_usable());
        }
    }

    // An ended frame holding `data` and `trailers`.
    fn ended(data: &[u8], trailers: Option<Fields>) -> Frame<'static> {
        let mut frame = Frame::from(data.to_vec());
        frame.end(trailers);
        frame
    }

    #[test]
    fn body_frames_crossing_the_batch_limit_send_the_batch_first() {
        let data = |bytes: &[u8]| Frame::from(bytes.to_vec());
        let mut trailers = Fields::new();
        trailers
            .add("x-digest", vec![b'v'; OUTPUT_BATCH_LIMIT + 1])
            .unwrap();
        let large = vec![b'v'; OUTPUT_BATCH_LIMIT];
        // Each case batches `pending` bytes from earlier frames before writing its frame.
        let cases = [
            (Framing::Chunked(None), OUTPUT_BATCH_LIMIT - 2, data(b"abc")),
            (Framing::Chunked(None), 1, data(&large)),
            (Framing::Chunked(None), OUTPUT_BATCH_LIMIT - 7, data(b"abc")),
            (Framing::Fixed(OUTPUT_BATCH_LIMIT as u64), 1, data(&large)),
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_LIMIT - 2,
                ended(b"", None),
            ),
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_LIMIT - 4,
                ended(b"", None),
            ),
            (Framing::Chunked(None), 1, ended(b"", Some(trailers))),
        ];
        for (index, (framing, pending, mut frame)) in cases.into_iter().enumerate() {
            let never = Cancellation::never();
            let mut output = ResponseWriter::new(Refusing);
            block_on(output.write_all(&vec![b'.'; pending], &never)).unwrap();
            let mut encoder = BodyEncoder::new(framing, false);
            let result = block_on(encoder.write(&mut output, &mut frame, &never));
            assert!(is_broken_pipe(result), "case {index}");
        }
    }

    #[test]
    fn a_failed_end_of_a_chunked_body_fails_the_response() {
        const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
        let never = Cancellation::never();
        let (body, mut writer) = base_http::body::BodyReader::bounded(1 << 20, 4);
        let mut trailers = Fields::new();
        trailers
            .add("x-digest", vec![b'v'; OUTPUT_BATCH_LIMIT + 1])
            .unwrap();
        let mut end = Frame::new();
        end.end(Some(trailers));
        block_on(writer.write(&mut end, &never)).unwrap();
        let mut response = Response::new(Status::OK, body);
        let mut output = ResponseWriter::new(Refusing);
        let result = block_on(output.write_response(&exchange(GET), &mut response, &never));
        assert!(is_broken_pipe(result));
        assert!(!output.is_usable());
    }

    #[test]
    fn a_cancelled_write_writes_nothing() {
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let mut output = ResponseWriter::new(Refusing);
        let result = block_on(output.write_all(b"x", &cancelled));
        assert!(matches!(result, Err(Error::Cancelled)));
    }

    #[test]
    fn a_last_chunk_that_cannot_be_sent_fails() {
        let never = Cancellation::never();
        let mut output = ResponseWriter::new(Refusing);
        block_on(output.write_all(&vec![b'.'; OUTPUT_BATCH_LIMIT - 1], &never)).unwrap();
        let mut encoder = BodyEncoder::new(Framing::Chunked(None), false);
        let result = block_on(encoder.write_end(&mut output, false, &never));
        assert!(is_broken_pipe(result));
    }

    #[test]
    fn empty_fixed_data_needs_no_transport_write() {
        let never = Cancellation::never();
        let mut output = ResponseWriter::new(Refusing);
        let mut encoder = BodyEncoder::new(Framing::Fixed(0), false);
        let mut frame = ended(b"", None);
        block_on(encoder.write(&mut output, &mut frame, &never)).unwrap();
        block_on(output.flush(&never)).unwrap();
        block_on(output.close()).unwrap();
    }
}
