// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Error, Exchange, wire};
use base_endpoint::stream::WritableStream;
use base_http::{
    InterimHandler, Response, ResponseMetadata, Status, Version,
    body::{BufferList, End, Read, ReadableBody, StreamBuffer},
};
use base_scheduler::{Cancellation, OperationResult};
use smallvec::SmallVec;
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

// Bound batched output independently of the number or size of body chunks:
// a batch is sent before the next body read once it holds this much. Reads
// have no limit, so a body holding its data gives each chunk whole.
const OUTPUT_BATCH_SIZE_LIMIT: usize = 16 * 1024;

// A read of at most this much, of a body not sent as chunks, into a body
// buffer holding nothing earlier, is copied into the head's batch: a small
// message then goes out in one contiguous write, and small pieces gather in
// one region rather than a slice each, which costs more than the copy.
const COPIED_BODY: usize = 2 * 1024;

// A body of a known length of at most this much is read straight after the
// head when it is ready: the body buffer copies any data given to it with
// `give` of up to this length, so all of it lands there, but for segments a
// body pushes, which stay shared and are sent in order.
const DIRECT_BODY: u64 = 1024;

// Check a read's report against what it `added`, count its data and finish
// the body at its end, returning whether it ended. A body that misreports
// what it added, or adds nothing without ending, which would make a reader's
// loop spin, breaks its contract, and its data cannot be framed with
// confidence. The end is taken out of the read here, before anything is
// awaited, so that its trailers are not kept in a future across the writes.
#[inline]
fn checked_read(
    read: Read,
    added: Option<usize>,
    encoding: &mut BodyEncoder,
) -> Result<bool, Error> {
    if added != Some(read.size) {
        return Err(Error::Invalid("body read reported other than it added"));
    }
    if read.size == 0 && read.end.is_none() {
        return Err(Error::Invalid("body read added nothing and did not end"));
    }
    if read.size != 0 {
        encoding.count(read.size)?;
    }
    match read.end {
        None => Ok(false),
        Some(end) => {
            let trailers = end.into_trailers();
            encoding.finish(trailers)?;
            Ok(true)
        }
    }
}

// The room a message's head starts with.
const HEAD_ROOM: usize = 256;

// The longest chunk size line: 16 hexadecimal digits and its CRLF.
const CHUNK_LINE: usize = 18;

// The size line of a chunk of `length` bytes, in `line`.
fn chunk_line(length: usize, line: &mut [u8; CHUNK_LINE]) -> &[u8] {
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
    &line[start..]
}

// The slices of one vectored write, on the stack for a typical message.
type Slices<'a> = SmallVec<[IoSlice<'a>; 6]>;

// Push the batch: the head's bytes before the body, the body's data, as one
// chunk with its size line and closing CRLF when it is chunked, the head's
// bytes after the body, such as a trailer section, and the body's ending, if
// any; no empty slice is pushed.
#[allow(clippy::too_many_arguments)]
fn batch_slices<'a>(
    slices: &mut Slices<'a>,
    head: &'a StreamBuffer,
    split: usize,
    body: &'a BufferList,
    chunked: bool,
    line: &'a mut [u8; CHUNK_LINE],
    ending: &'static [u8],
) {
    let (before, after) = head.data().split_at(split.min(head.len()));
    push(slices, before);
    if !body.is_empty() {
        if chunked {
            slices.push(IoSlice::new(chunk_line(body.len(), line)));
        }
        // Usually one segment, pushed without walking the segments.
        if let Some(front) = body.front()
            && front.len() == body.len()
        {
            slices.push(IoSlice::new(front));
        } else {
            for segment in body.segments() {
                slices.push(IoSlice::new(segment));
            }
        }
        if chunked {
            slices.push(IoSlice::new(b"\r\n"));
        }
    }
    push(slices, after);
    push(slices, ending);
}

// Push `bytes` unless empty.
#[inline]
fn push<'a>(slices: &mut Slices<'a>, bytes: &'a [u8]) {
    if !bytes.is_empty() {
        slices.push(IoSlice::new(bytes));
    }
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
    // Heads, framing and trailers are written into the head buffer, and the
    // body is read into the body buffer, so that a small message is sent in
    // one write.
    head: StreamBuffer,
    body: BufferList,
    // The head's bytes before this are sent before the body's data, and the
    // rest, such as a trailer section, after it.
    split: usize,
    // Whether the body's data is sent as a chunk.
    chunked: bool,
    // The size line of that chunk, while the batch is sent.
    line: [u8; CHUNK_LINE],
    // A chunked body's last chunk and final line, without trailers, sent
    // after the batch as a slice of its own rather than added to it, which
    // would share the batch's own data when a given segment ends it.
    ending: &'static [u8],
    usable: bool,
    // Whether every message begun has been written whole.
    complete: bool,
    continue_sent: bool,
    // Whether a switched exchange's output failed or was closed with an
    // error, so that the connection ends abruptly after it.
    switch_failed: bool,
    // Whether the output has been ended, as `finish` does once.
    finished: bool,
}

impl<W: WritableStream> ResponseWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            head: StreamBuffer::new(),
            body: BufferList::new(),
            split: 0,
            chunked: false,
            line: [0; CHUNK_LINE],
            ending: b"",
            usable: true,
            complete: true,
            continue_sent: false,
            switch_failed: false,
            finished: false,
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
        if bytes.len() > OUTPUT_BATCH_SIZE_LIMIT.saturating_sub(self.pending()) {
            self.send_pending(cancellation).await?;
        }
        if bytes.len() >= OUTPUT_BATCH_SIZE_LIMIT {
            // Large chunks retain their existing owner and are not copied.
            return send_all(&mut self.writer, bytes, cancellation).await;
        }
        self.buffer(bytes);
        Ok(())
    }

    async fn send_pending(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        // The lane is already poisoned while sending. On error/cancellation the
        // retained prefix must never be retried by a subsequent message or close.
        // Every segment, with a chunk's framing, in one vectored write where
        // the transport takes it.
        if self.body.is_empty() && self.ending.is_empty() {
            // The head alone, as a small message or a batch of trailers is,
            // in plain writes, advancing past what each takes so that it is
            // never sent again; nothing is split from a body.
            while !self.head.is_empty() {
                match progressed(self.writer.write(self.head.data(), cancellation).await) {
                    Ok(n) => self.head.advance(n),
                    Err(error) => {
                        self.discard_batch();
                        return Err(error);
                    }
                }
            }
            return Ok(());
        }
        let mut slices = Slices::new();
        batch_slices(
            &mut slices,
            &self.head,
            self.split,
            &self.body,
            self.chunked,
            &mut self.line,
            self.ending,
        );
        let sent = send_vectored(&mut self.writer, &mut slices, cancellation).await;
        drop(slices);
        // What was batched is sent, or, after a failure, never sent again.
        self.discard_batch();
        sent
    }

    fn discard_batch(&mut self) {
        let length = self.head.len();
        if length != 0 {
            self.head.advance(length);
        }
        let length = self.body.len();
        if length != 0 {
            self.body.advance(length);
        }
        self.split = 0;
        self.chunked = false;
        self.ending = b"";
    }

    // The bytes batched, head and body.
    #[inline]
    fn pending(&self) -> usize {
        self.head.len() + self.body.len()
    }

    #[inline]
    fn buffer(&mut self, bytes: &[u8]) {
        self.head.extend(bytes);
    }

    // Copy `name: value` and its line end into the batch, finding room for
    // the field once, with the separators copied as constants.
    #[inline]
    fn buffer_field(&mut self, name: &[u8], value: &[u8]) {
        let size = name.len() + value.len() + 4;
        // A field is buffered only when it fits the batch, so it is no longer
        // than the batch's read size, which `spare_up_to` always offers.
        let spare = &mut self.head.spare_up_to(size)[..size];
        let (name_part, rest) = spare.split_at_mut(name.len());
        name_part.copy_from_slice(name);
        let (separator, rest) = rest.split_at_mut(2);
        separator.copy_from_slice(b": ");
        let (value_part, end) = rest.split_at_mut(value.len());
        value_part.copy_from_slice(value);
        end.copy_from_slice(b"\r\n");
        self.head.filled(size);
    }

    // Every message starts with an empty batch, since the previous message or interim head was flushed, so its start line always fits.
    fn write_start_line(&mut self, status: Status, version: Version) {
        // Room for a typical head at once, so that a connection's first
        // message does not grow the batch field by field.
        self.head.reserve(HEAD_ROOM);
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
        if size <= OUTPUT_BATCH_SIZE_LIMIT.saturating_sub(self.pending()) {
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
        if self.pending() < OUTPUT_BATCH_SIZE_LIMIT - 1 {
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

    /// Whether `response` switches `exchange`'s connection to another
    /// protocol: a 101, or a 2xx to CONNECT. Its head is written with
    /// [`write_switch`](Self::write_switch) when its body streams itself.
    pub fn switches(exchange: &Exchange, response: &ResponseMetadata) -> bool {
        response.status == Status::SWITCHING_PROTOCOLS
            || (exchange.is_connect() && response.status.is_success())
    }

    /// Write and flush the head of a switching response, as
    /// [`write_response`](Self::write_response) does, then switch the
    /// exchange and lend the output raw, for a body that streams itself to
    /// write the switched protocol's bytes. The output is never reused: the
    /// connection ends after the switched exchange, cleanly, as
    /// [`finish`](Self::finish) ends it, only when the lent output was ended
    /// without an error.
    ///
    /// A response that does not switch is refused before any of it is
    /// written, leaving output usable.
    pub async fn write_switch(
        &mut self,
        exchange: &Exchange,
        response: &ResponseMetadata,
        cancellation: &Cancellation,
    ) -> Result<SwitchedOutput<'_, W>, Error> {
        let plan = self.switch_plan(exchange, response, cancellation)?;
        if response.status == Status::SWITCHING_PROTOCOLS
            && !self.continue_sent
            && exchange.expects_continue()
        {
            self.interim(Version::Http11)
                .on_interim_response(ResponseMetadata::new(Status::CONTINUE), cancellation)
                .await?;
        }
        self.usable = false;
        self.complete = false;
        self.continue_sent = false;
        let written = async {
            self.write_plan(&plan, cancellation).await?;
            self.flush(cancellation).await
        }
        .await;
        if written.is_err() {
            self.discard_batch();
        }
        written?;
        exchange.switch();
        self.switch_failed = false;
        Ok(SwitchedOutput {
            output: self,
            ended: false,
        })
    }

    /// Whether [`write_switch`](Self::write_switch) would write `response`,
    /// returning the error it would refuse it with otherwise, having written
    /// nothing, as for a response over an unread request body.
    pub fn check_switch(
        &self,
        exchange: &Exchange,
        response: &ResponseMetadata,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.switch_plan(exchange, response, cancellation).map(drop)
    }

    fn switch_plan<'a>(
        &self,
        exchange: &Exchange,
        response: &'a ResponseMetadata,
        cancellation: &Cancellation,
    ) -> Result<Plan<'a>, Error> {
        cancellation.check()?;
        if !self.usable {
            return Err(Error::Invalid("response output is not reusable"));
        }
        let plan = plan(exchange, response, None, false)?;
        if !plan.tunnel {
            return Err(Error::Invalid(
                "streamed body on a response that does not switch",
            ));
        }
        Ok(plan)
    }

    /// End a switched exchange whose streaming body finished: cleanly, so
    /// that [`finish`](Self::finish) may end the output, unless its output
    /// failed or was closed with an error.
    pub fn end_switch(&mut self) {
        self.complete = !self.switch_failed;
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
        // A sent batch is empty; a failed message's is never sent by the
        // poisoned lane.
        if result.is_err() {
            self.discard_batch();
        }
        result
    }

    // Read the body into the batch after what it holds, the data of each
    // send going out as one chunk when chunked, and sending the batch when it
    // is full or the body has nothing ready. Each read takes what the body
    // gives: memory is given whole, without a copy, and a source is read a
    // buffer's read size at a time.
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
        // Whether the next read tries the body without waiting first; not
        // when the direct read below just found nothing ready.
        let mut try_first = true;
        // A body whose length is short enough that the buffer copies all it
        // is given, and that is ready, is read straight after the head: it is
        // copied once, and the message goes out in one contiguous write.
        if matches!(encoding.framing, Framing::Fixed(length) if length <= DIRECT_BODY)
            && self.body.is_empty()
        {
            let before = self.head.len();
            std::mem::swap(&mut self.head, self.body.own_mut());
            let read = body.try_read(&mut self.body, usize::MAX);
            std::mem::swap(&mut self.head, self.body.own_mut());
            // Shared data the buffer did not copy, which a body pushing
            // segments or giving more than its length leaves, is in the body
            // buffer, with the head's bytes written before it moved in front
            // of it as the swap back settles the list, so the head's bytes
            // left go after it.
            self.split = 0;
            let added = (self.head.len() + self.body.len()).checked_sub(before);
            match read.map_err(failed)? {
                Some(read) => {
                    if checked_read(read, added, encoding)? {
                        return Ok(());
                    }
                }
                None if added != Some(0) => {
                    return Err(Error::Invalid("body read reported other than it added"));
                }
                None => try_first = false,
            }
        }
        loop {
            // The body's data so far, so that what a read added is measured
            // rather than taken from what it reports.
            let mut before = self.body.len();
            // What the body has ready is taken without a read's future.
            let tried = if try_first {
                body.try_read(&mut self.body, usize::MAX).map_err(failed)?
            } else {
                None
            };
            try_first = true;
            let read = match tried {
                Some(read) => read,
                // Data added by a read reporting nothing ready would be sent
                // uncounted.
                None if self.body.len() != before => {
                    return Err(Error::Invalid("body read reported other than it added"));
                }
                None => {
                    // A read may wait, and holds the batch while it does, so
                    // the batch is sent first, with whole chunks, so the peer
                    // has them while the body waits; the read once started is
                    // kept.
                    self.send_pending(cancellation).await?;
                    before = self.body.len();
                    let mut pending = pin!(wait(
                        body.read(&mut self.body, usize::MAX, cancellation),
                        cancellation
                    ));
                    let ready = poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx))).await;
                    match ready {
                        Poll::Ready(result) => result,
                        // The transport flushes what it holds while the read
                        // waits, borrowing none of the batch.
                        Poll::Pending => {
                            self.writer.flush(cancellation).await?;
                            pending.await
                        }
                    }?
                    .map_err(failed)?
                }
            };
            let size = read.size;
            let ended = checked_read(read, self.body.len().checked_sub(before), encoding)?;
            if size != 0 && before == 0 {
                if !chunked && size <= COPIED_BODY {
                    // Nothing of the body precedes it, so after the head's
                    // bytes is its place.
                    for segment in self.body.segments() {
                        self.head.extend(segment);
                    }
                    self.body.advance(size);
                } else {
                    // The batch's first body data: the head's bytes so far go
                    // before it.
                    self.split = self.head.len();
                    self.chunked = chunked;
                }
            }
            if ended {
                if chunked {
                    encoding.write_end(self, false, cancellation).await?;
                }
                return Ok(());
            }
            // A full batch is sent before the next read, so that it holds no
            // more than a batch's worth of data at a time.
            if self.pending() >= OUTPUT_BATCH_SIZE_LIMIT {
                self.send_pending(cancellation).await?;
            }
        }
    }

    /// End the output, telling the peer no more follows while input keeps
    /// working, as [`WritableStream::finish`] does. Every message is sent when
    /// it is written, so output only remains pending after a failed write,
    /// which left its message incomplete; it is discarded, as by `close`. Check
    /// [`is_complete`](Self::is_complete) first, since ending output after an
    /// incomplete message can make it look complete. No further message can be
    /// written. Once it has succeeded, later calls do nothing, as when a
    /// switched exchange's body ended the output itself.
    pub async fn finish(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.usable = false;
        self.discard_batch();
        if !self.finished {
            self.writer.finish(cancellation).await?;
            self.finished = true;
        }
        Ok(())
    }

    pub async fn close(&mut self) -> io::Result<()> {
        self.usable = false;
        self.discard_batch();
        self.writer.close().await
    }
}

/// A switched exchange's output, lent raw by
/// [`ResponseWriter::write_switch`] to a body that streams itself: each write
/// sends its buffer's segments as they are, one segment in a plain write and
/// more in vectored writes, with no framing.
///
/// A write with an end ends the output at once, as
/// [`ResponseWriter::finish`] does: the peer is told that no more follows
/// while the body may still read, as a switched protocol lingering for its
/// peer needs; a stream that cannot end its output alone ends it as the
/// connection closes. Otherwise the connection ends its output once the switched
/// exchange is over, as [`ResponseWriter::end_switch`] decides: cleanly,
/// unless a write failed or the output was closed with an error or aborted,
/// when it ends abruptly. Ending it, by a write with an end or by
/// [`close_write`](base_http::body::WritableBody::close_write), refuses later writes.
pub struct SwitchedOutput<'a, W> {
    output: &'a mut ResponseWriter<W>,
    ended: bool,
}

impl<W> std::fmt::Debug for SwitchedOutput<'_, W> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SwitchedOutput")
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

// The slices of one vectored write of a switched output's buffer, on the
// stack; a buffer with more segments is written in turns.
const SWITCHED_SLICES: usize = 16;

impl<W: WritableStream> base_http::body::WritableBody for SwitchedOutput<'_, W> {
    type Error = Error;

    /// Send all of the buffer's data, advancing the buffer past what each
    /// transfer takes, so that a write cancelled or dropped leaves only what
    /// was not sent, then, with an end, end the output. An end carrying
    /// trailers is refused, since a switched protocol has none.
    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.ended {
            return Err(Error::Invalid("switched output has ended"));
        }
        if end.as_ref().is_some_and(|end| end.trailers().is_some()) {
            return Err(Error::Invalid("trailers on a switched exchange"));
        }
        while !buffer.is_empty() {
            let written = match buffer.front() {
                // One segment, as a frame often is, is written as it is,
                // without gathering slices.
                Some(front) if front.len() == buffer.len() => {
                    self.output.writer.write(front, cancellation).await
                }
                _ => {
                    let mut slices = [IoSlice::new(&[]); SWITCHED_SLICES];
                    let filled = buffer.fill_io_slices(&mut slices);
                    write_slices(&mut self.output.writer, &slices[..filled], cancellation).await
                }
            };
            match progressed(written) {
                Ok(n) => buffer.advance(n),
                Err(error) => {
                    self.close_write(Some(Error::Invalid("switched output failed")));
                    return Err(error);
                }
            }
        }
        if end.is_some() {
            match self.output.finish(cancellation).await {
                Ok(()) => {}
                // A stream that cannot end its output alone ends it as the
                // connection closes.
                Err(Error::Io(error)) if error.kind() == io::ErrorKind::Unsupported => {}
                Err(error) => {
                    self.close_write(Some(Error::Invalid("switched output failed")));
                    return Err(error);
                }
            }
            self.close_write(None);
        }
        Ok(())
    }

    /// Deliver what was written; an output ended has delivered it all.
    async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.output.finished {
            return Ok(());
        }
        Ok(self.output.writer.flush(cancellation).await?)
    }

    fn close_write(&mut self, error: Option<Error>) {
        if !self.ended {
            self.ended = true;
            self.output.switch_failed = error.is_some();
        }
    }

    /// End the output abruptly: the connection closes without ending its
    /// output cleanly.
    fn abort(&mut self) {
        self.close_write(Some(Error::Invalid("switched output aborted")));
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

    /// Write all of the buffer's data, advancing it, and finish the body when
    /// `end` is given, with its trailers. The data is sent from where it
    /// is, in one vectored write with anything batched before it, a chunk's
    /// framing around it, and the body's end after it unless it has
    /// trailers. A write that fails leaves the buffer's data in it.
    pub(crate) async fn write<W: WritableStream>(
        &mut self,
        output: &mut ResponseWriter<W>,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let length = buffer.len();
        if length != 0 {
            self.count(length)?;
        }
        let end = match end {
            None => false,
            Some(end) => {
                let trailers = end.into_trailers();
                self.finish(trailers)?;
                true
            }
        };
        let chunked = self.end_requires_output();
        let mut line = [0; CHUNK_LINE];
        let prefix = if chunked && length != 0 {
            chunk_line(length, &mut line)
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
        let mut slices = Slices::new();
        batch_slices(
            &mut slices,
            &output.head,
            output.split,
            &output.body,
            output.chunked,
            &mut output.line,
            output.ending,
        );
        push(&mut slices, prefix);
        for segment in buffer.segments() {
            slices.push(IoSlice::new(segment));
        }
        push(&mut slices, suffix);
        let sent = send_vectored(&mut output.writer, &mut slices, cancellation).await;
        drop(slices);
        // What was batched is sent, or, after a failure, never sent again.
        output.discard_batch();
        sent?;
        buffer.advance(length);
        if chunked && end && self.trailers.is_some() {
            // The trailers are batched, and sent by the flush that follows.
            self.write_end(output, true, cancellation).await?;
        }
        Ok(())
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
        // The last chunk and trailers follow the batch, however full, and go
        // out in the same write as its data; only a field too large for a
        // batch of its own is written apart. Without trailers, the ending is
        // a slice after the batch.
        // `last` is true only from a direct write ending with trailers.
        let Some(trailers) = &self.trailers else {
            output.ending = b"0\r\n\r\n";
            return Ok(());
        };
        if !last {
            output.buffer(b"0\r\n");
        }
        for field in trailers.pairs() {
            let (name, value) = (field.name(), field.value());
            if name.len().saturating_add(value.len()).saturating_add(4) <= OUTPUT_BATCH_SIZE_LIMIT {
                output.buffer_field(name.as_bytes(), value);
            } else {
                // Boxed, as such a field is rare, so that every write's
                // future does not hold room for writing one apart.
                Box::pin(output.write_field(name, value, cancellation)).await?;
            }
        }
        output.buffer(b"\r\n");
        Ok(())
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
        let full = |start: usize| filler(OUTPUT_BATCH_SIZE_LIMIT - 1 - start);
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
            .add("x", vec![b'v'; OUTPUT_BATCH_SIZE_LIMIT + 1])
            .unwrap();
        cases.push((GET, value));
        let mut name = Response::new(Status::OK, BufferedBody::default());
        name.fields
            .add("x".repeat(OUTPUT_BATCH_SIZE_LIMIT), "v")
            .unwrap();
        cases.push((GET, name));
        let mut separator = Response::new(Status::OK, BufferedBody::default());
        separator
            .fields
            .add("x".repeat(OUTPUT_BATCH_SIZE_LIMIT - 1 - OK), "v")
            .unwrap();
        cases.push((GET, separator));
        // A head one byte short of the batch, so that its last line is sent
        // after it.
        let mut last = Response::new(Status::OK, BufferedBody::default());
        last.fields.add("Content-Length", "0").unwrap();
        let (name, value) =
            filler(OUTPUT_BATCH_SIZE_LIMIT - 1 - OK - "Content-Length: 0\r\n".len());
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
        let large = ("link", vec![b'v'; OUTPUT_BATCH_SIZE_LIMIT + 1]);
        let full = filler(OUTPUT_BATCH_SIZE_LIMIT - 1 - EARLY_HINTS);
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

    // A buffer holding `data`, and the end with `trailers`.
    fn ended(data: &[u8], trailers: Option<Fields>) -> (BufferList, Option<End>) {
        (
            BufferList::from(data.to_vec()),
            Some(End::from_trailers(trailers)),
        )
    }

    #[test]
    fn body_writes_crossing_the_batch_limit_send_the_batch_first() {
        let data = |bytes: &[u8]| (BufferList::from(bytes.to_vec()), None);
        let mut trailers = Fields::new();
        trailers
            .add("x-digest", vec![b'v'; OUTPUT_BATCH_SIZE_LIMIT + 1])
            .unwrap();
        let large = vec![b'v'; OUTPUT_BATCH_SIZE_LIMIT];
        // Each case batches `pending` bytes from earlier writes before writing its data.
        let cases = [
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_SIZE_LIMIT - 2,
                data(b"abc"),
            ),
            (Framing::Chunked(None), 1, data(&large)),
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_SIZE_LIMIT - 7,
                data(b"abc"),
            ),
            (
                Framing::Fixed(OUTPUT_BATCH_SIZE_LIMIT as u64),
                1,
                data(&large),
            ),
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_SIZE_LIMIT - 2,
                ended(b"", None),
            ),
            (
                Framing::Chunked(None),
                OUTPUT_BATCH_SIZE_LIMIT - 4,
                ended(b"", None),
            ),
            (Framing::Chunked(None), 1, ended(b"", Some(trailers))),
        ];
        for (index, (framing, pending, (mut buffer, next))) in cases.into_iter().enumerate() {
            let never = Cancellation::never();
            let mut output = ResponseWriter::new(Refusing);
            block_on(output.write_all(&vec![b'.'; pending], &never)).unwrap();
            let mut encoder = BodyEncoder::new(framing, false);
            let result = block_on(encoder.write(&mut output, &mut buffer, next, &never));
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
            .add("x-digest", vec![b'v'; OUTPUT_BATCH_SIZE_LIMIT + 1])
            .unwrap();
        block_on(writer.write(
            &mut BufferList::new(),
            Some(End::with_trailers(trailers)),
            &never,
        ))
        .unwrap();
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
        block_on(output.write_all(&vec![b'.'; OUTPUT_BATCH_SIZE_LIMIT - 1], &never)).unwrap();
        let mut encoder = BodyEncoder::new(Framing::Chunked(None), false);
        block_on(encoder.write_end(&mut output, false, &never)).unwrap();
        assert!(is_broken_pipe(block_on(output.flush(&never))));
    }

    #[test]
    fn empty_fixed_data_needs_no_transport_write() {
        let never = Cancellation::never();
        let mut output = ResponseWriter::new(Refusing);
        let mut encoder = BodyEncoder::new(Framing::Fixed(0), false);
        let (mut buffer, next) = ended(b"", None);
        block_on(encoder.write(&mut output, &mut buffer, next, &never)).unwrap();
        block_on(output.flush(&never)).unwrap();
        block_on(output.close()).unwrap();
    }
}
