// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    DetachedBody, Error, Exchange, IncomingBody, Options, RequestReader, ResponseWriter, input,
    output, wire,
};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    InterimHandler, InterimResponses, Method, Protocol, Request, RequestMetadata, Response,
    ResponseMetadata, Status, Version,
    body::{BufferList, End, Read, ReadableBody},
};
use base_scheduler::Cancellation;
use std::io;

/// Sequential client output. Drive this lane concurrently with `ResponseReader`
/// so an upstream response can arrive before request production completes.
/// No dialing, pooling, detached task or Expect/Continue wait policy is hidden.
pub struct RequestWriter<W> {
    output: ResponseWriter<W>,
    body: Option<output::BodyEncoder>,
    persistent: bool,
    buffer: Vec<u8>,
}

impl<W: WritableStream> RequestWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            output: ResponseWriter::new(writer),
            body: None,
            persistent: false,
            buffer: Vec::new(),
        }
    }
    /// Whether this output lane permits another request. This does not check
    /// completion of the independent response lane.
    pub fn is_reusable(&self) -> bool {
        self.output.is_usable()
    }

    /// Send one request. `true` permits another output message; the owner must
    /// also finish the matching response before reusing the HTTP/1 connection.
    /// The body is closed on return, including error and cancellation.
    ///
    /// A body of known length is sent with `Content-Length`, and any trailers it produces are validated and dropped. On HTTP/1.1 a body of unknown length is chunked and keeps its trailers; HTTP/1.0 has no chunked framing, so it refuses such a body.
    pub async fn write_request<B: ReadableBody>(
        &mut self,
        request: &mut Request<B>,
        cancellation: &Cancellation,
    ) -> Result<bool, Error> {
        let result = self.write_inner(request, cancellation).await;
        request.body.close(None);
        result
    }

    async fn write_inner<B: ReadableBody>(
        &mut self,
        request: &mut Request<B>,
        cancellation: &Cancellation,
    ) -> Result<bool, Error> {
        cancellation.check()?;
        let (framing, persistent) =
            request_plan(&mut self.buffer, &request.metadata, request.body.length())?;
        self.output.begin()?;
        self.output.write_all(&self.buffer, cancellation).await?;
        self.output.flush(cancellation).await?;
        let encoding = request_encoder(framing);
        self.output
            .write_body(&mut request.body, encoding, cancellation)
            .await?;
        self.output.completed(persistent);
        Ok(persistent)
    }

    /// Begin imperative output. A missing content length uses chunked HTTP/1.1
    /// framing; declared fixed lengths are checked at every write and at EOF,
    /// and trailers written under them are validated and dropped.
    /// After failure or cancellation this lane must be retired.
    pub async fn begin_request(
        &mut self,
        metadata: &RequestMetadata,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        cancellation.check()?;
        let (framing, persistent) =
            request_plan(&mut self.buffer, metadata, metadata.content_length)?;
        self.output.begin()?;
        self.output.write_all(&self.buffer, cancellation).await?;
        self.output.flush(cancellation).await?;
        // Activate the body only once the whole head is sent, so body data cannot follow a failed or dropped head.
        self.persistent = persistent;
        self.body = Some(request_encoder(framing));
        Ok(())
    }

    /// Directly encode and flush all of the buffer's data, advancing it, and
    /// finish the request when `end` is given, with its trailers. Taking
    /// the encoder before awaiting makes a dropped, partially completed write
    /// permanently non-resumable. The buffer's data is sent from where it is,
    /// with its chunk's framing in the same vectored write, and nothing is
    /// added to the buffer. A write that fails or is dropped may have sent
    /// part of the data the buffer still holds, so write such data nowhere
    /// else.
    pub async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        cancellation.check()?;
        let mut body = self
            .body
            .take()
            .ok_or(Error::Invalid("request output is not active"))?;
        let ends = end.is_some();
        let flush = !buffer.is_empty() || (ends && body.end_requires_output());
        body.write(&mut self.output, buffer, end, cancellation)
            .await?;
        if flush {
            self.output.flush(cancellation).await?;
        }
        if ends {
            self.output.completed(self.persistent);
        } else {
            self.body = Some(body);
        }
        Ok(())
    }

    /// Flush pending transport output. A failure retires the lane; accepted
    /// bytes must not be replayed after an interrupted flush. After a write
    /// that failed or was dropped before it finished, the output is poisoned
    /// and a flush fails, sending nothing of what the write left behind.
    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        // No request is open, yet the last one did not complete.
        if self.body.is_none() && !self.output.is_complete() {
            return Err(Error::Invalid("request output was interrupted"));
        }
        let result = self.output.flush(cancellation).await;
        if result.is_err() {
            // The flush may have sent part of the request, so the output is
            // neither reusable nor complete.
            self.body = None;
            self.output.failed();
        }
        result
    }

    /// Whether every request begun has been written whole, so that ending the
    /// output now cannot cut one short.
    pub fn is_complete(&self) -> bool {
        self.output.is_complete()
    }

    /// End the output, telling the peer no more follows while the response
    /// lane keeps working, as [`WritableStream::finish`] does. Output with a
    /// request cut short, which ending it could make look complete, is refused
    /// and left as it is; see [`is_complete`](Self::is_complete). No further
    /// request can be written.
    pub async fn finish(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if !self.output.is_complete() {
            return Err(Error::Invalid("request output is incomplete"));
        }
        self.output.finish(cancellation).await
    }

    /// Stop sending the request being written and end the output, telling
    /// the peer no more follows while the response lane keeps working, as
    /// [`WritableStream::finish`] does, for a server that answered that it
    /// wants none of the rest and closes the connection (RFC 9112 §9.5).
    /// What an interrupted write left unsent is discarded. Unlike a response,
    /// a request is never delimited by the end of the output, so one cut
    /// short still looks incomplete to the server. The output counts as
    /// incomplete afterwards, even if its request was whole, so that closing
    /// the stream neither ends it again nor, over TLS, sends `close_notify`
    /// again. No further request can be written.
    pub async fn cease(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.body = None;
        self.output.failed();
        self.output.finish(cancellation).await
    }

    pub async fn close(&mut self) -> io::Result<()> {
        self.output.close().await
    }
}

// A request of known length is sent with Content-Length, so trailers it produces are dropped rather than refused.
fn request_encoder(framing: output::Framing) -> output::BodyEncoder {
    let chunked = matches!(framing, output::Framing::Chunked(_));
    output::BodyEncoder::new(framing, false).discard_trailers(!chunked)
}

fn request_plan(
    bytes: &mut Vec<u8>,
    head: &RequestMetadata,
    length: Option<u64>,
) -> Result<(output::Framing, bool), Error> {
    let version = head.version.unwrap_or(Version::Http11);
    let label = match version {
        Version::Http10 => "HTTP/1.0",
        Version::Http11 => "HTTP/1.1",
        _ => return Err(Error::Invalid("unsupported request version")),
    };
    let fields = &head.fields;
    let host = wire::singleton(fields, "host")?;
    if let Some(host) = host {
        wire::authority(
            std::str::from_utf8(host).map_err(|_| Error::Invalid("invalid host"))?,
            false,
        )?;
    }
    let add_host = if let Some(authority) = &head.authority {
        wire::authority(authority, false)?;
        if let Some(host) = host {
            if !host.eq_ignore_ascii_case(authority.as_bytes()) {
                return Err(Error::Invalid("authority differs from Host"));
            }
            None
        } else {
            Some(authority.as_str())
        }
    } else {
        None
    };
    if version == Version::Http11 && host.is_none() && add_host.is_none() {
        return Err(Error::Invalid("missing host"));
    }
    let upgrade = if let Some(protocol) = &head.protocol {
        if version != Version::Http11 {
            return Err(Error::Invalid("upgrade requires HTTP/1.1"));
        }
        if let Some(offer) = wire::singleton(fields, "upgrade")? {
            if !offer.eq_ignore_ascii_case(protocol.as_str().as_bytes()) {
                return Err(Error::Invalid("conflicting upgrade protocol"));
            }
            None
        } else {
            Some(protocol.as_str())
        }
    } else {
        None
    };
    wire::connection_options(fields)?;
    let add_upgrade = head.protocol.is_some() && !wire::has_token(fields, "connection", b"upgrade");
    if version == Version::Http11
        && (add_upgrade || wire::has_token(fields, "connection", b"upgrade"))
        && !fields.contains("upgrade")
        && upgrade.is_none()
    {
        return Err(Error::Invalid("missing upgrade protocol"));
    }
    let connection = head
        .persistent
        .map(|p| if p { "keep-alive" } else { "close" })
        .filter(|value| !wire::has_token(fields, "connection", value.as_bytes()));
    let target = if head.method == Method::CONNECT {
        if head.path.is_some() {
            return Err(Error::Invalid("CONNECT cannot have a path"));
        }
        head.authority
            .as_deref()
            .ok_or(Error::Invalid("CONNECT requires authority"))?
    } else {
        head.path.as_deref().unwrap_or("/")
    };
    wire::request_target(&head.method, target)?;
    let (raw_length, raw_chunked) = wire::framing(fields)?;
    // Raw controls are written deliberately, so they stay strict: no declared length may accompany a raw Transfer-Encoding, and the body must agree with a raw Content-Length.
    if raw_chunked && (head.content_length.is_some() || raw_length.is_some()) {
        return Err(Error::Invalid("content-length with transfer-encoding"));
    }
    // A body of known length describes the data a request sends, so a typed declaration it contradicts is ignored.
    let declared = wire::declared_length(head.declared_length(length), raw_length)?;
    if raw_chunked && version != Version::Http11 {
        return Err(Error::Invalid("HTTP/1.0 transfer-encoding"));
    }
    if let (Some(length), Some(declared)) = (length, declared)
        && length != declared
    {
        return Err(Error::LengthMismatch);
    }
    // A request that opens a tunnel, a CONNECT or an upgrade, has no body: what the client writes after its head is the tunnel's, sent raw once the response has switched (RFC 9110 §9.3.6, §7.8), and the connection is never reused.
    let tunnel = head.protocol.is_some() || head.method == Method::CONNECT;
    if tunnel
        && (raw_chunked
            || declared.is_some_and(|declared| declared != 0)
            || length.is_some_and(|length| length != 0))
    {
        return Err(Error::Invalid("a tunnel request has no body"));
    }
    // Request trailers are rare and a client cannot assume the server accepts chunked uploads (RFC 9112 §6.1), so a known length always selects Content-Length and any trailers are dropped. A Trailer field is only a hint and never affects framing.
    let framing = if tunnel {
        output::Framing::Raw
    } else if raw_chunked {
        output::Framing::Chunked(length)
    } else if let Some(length) = declared.or(length) {
        output::Framing::Fixed(length)
    } else if version == Version::Http11 {
        output::Framing::Chunked(None)
    } else {
        return Err(Error::Invalid("HTTP/1.0 request requires a body length"));
    };
    let chunked = matches!(framing, output::Framing::Chunked(_));
    let persistent = !tunnel
        && head.persistent != Some(false)
        && !wire::has_token(fields, "connection", b"close")
        && (version == Version::Http11
            || head.persistent == Some(true)
            || wire::has_token(fields, "connection", b"keep-alive"));
    wire::output_fields(fields.pairs())?;
    // Validate first, then encode directly into the connection's reusable
    // buffer, appending bytes as the response writer does rather than formatting.
    bytes.clear();
    let method = head.method.as_str();
    for part in [method, " ", target, " ", label, "\r\n"] {
        bytes.extend_from_slice(part.as_bytes());
    }
    // Chunked framing comes only from a raw Transfer-Encoding, which refuses Content-Length, or from an unknown length, so every field is written as given.
    for field in fields.pairs() {
        push_field(bytes, field.name(), field.value());
    }
    for (name, value) in [
        ("Host", add_host),
        ("Upgrade", upgrade),
        ("Connection", add_upgrade.then_some("upgrade")),
        ("Connection", connection),
        (
            "Transfer-Encoding",
            (chunked && !raw_chunked).then_some("chunked"),
        ),
    ] {
        if let Some(value) = value {
            push_field(bytes, name, value.as_bytes());
        }
    }
    if let output::Framing::Fixed(length) = framing
        && raw_length.is_none()
        && (declared.is_some() || length != 0 || matches!(method, "POST" | "PUT" | "PATCH"))
    {
        let mut digits = [0; 20];
        push_field(
            bytes,
            "Content-Length",
            output::decimal(length, &mut digits),
        );
    }
    bytes.extend_from_slice(b"\r\n");
    Ok((framing, persistent))
}

fn push_field(bytes: &mut Vec<u8>, name: &str, value: &[u8]) {
    bytes.extend_from_slice(name.as_bytes());
    bytes.extend_from_slice(b": ");
    bytes.extend_from_slice(value);
    bytes.extend_from_slice(b"\r\n");
}

/// Sequential client input sharing the native request body's chunk decoder.
/// The matching request head supplies HEAD/CONNECT semantics. This reader does
/// not queue outstanding requests; the owner pairs each response in wire order.
/// Switch responses expose raw input only; coordinating the outgoing switch
/// and managed bidirectional client bodies is not implemented here.
pub struct ResponseReader<R> {
    input: RequestReader<R>,
    persistent: bool,
    /// Whether the last response said its server closes the connection.
    closes: bool,
}

impl<R: ReadableStream> ResponseReader<R> {
    pub fn new(reader: R, options: Options) -> Result<Self, Error> {
        Ok(Self {
            input: RequestReader::new(reader, options)?,
            persistent: true,
            closes: false,
        })
    }
    /// Whether the last final response said that its server closes the
    /// connection after it, with the `close` connection option or as HTTP/1.0
    /// without `keep-alive` (RFC 9112 §9.3), although its request would have
    /// kept it, and so wants none of the rest of a request body still being
    /// sent (§9.5). A response that switches its connection to a tunnel, or
    /// one to a request that closes the connection itself, says nothing of
    /// the kind.
    pub fn closes(&self) -> bool {
        self.closes
    }
    pub fn is_reusable(&self) -> bool {
        self.persistent && self.input.is_reusable()
    }

    /// Check an idle connection before reusing it, by attempting one
    /// immediate read with `ReadableStream::try_read_into`. Unread input, EOF
    /// or a read error (including a TLS close notification) ends reuse
    /// permanently. A reader that has not yet
    /// read a response is not probed and reports `true`. A TLS stream
    /// consumes records with no plaintext, such as key updates or session
    /// tickets, during the read. This narrows the window for reusing a
    /// connection the server closed, but cannot remove it: a close the
    /// transport has not yet observed, or one arriving later, still fails
    /// the next exchange.
    pub fn probe_viable(&mut self) -> bool {
        self.persistent && self.input.probe_idle()
    }

    /// Deliver interim heads in order, then return the final response. `101`
    /// and successful CONNECT yield raw input and permanently end HTTP reuse.
    /// The connection owner supervises the independent request-writing lane.
    pub async fn read_response<I: InterimHandler>(
        &mut self,
        request: &RequestMetadata,
        interim: &mut InterimResponses<I>,
        cancellation: &Cancellation,
    ) -> Result<Response<IncomingBody<'_, R>>, Error> {
        cancellation.check()?;
        if !self.is_reusable() {
            return Err(Error::Invalid("response input is not reusable"));
        }
        let field_count_limit = self.input.options.field_count_limit;
        let (head, controls) = loop {
            self.input.poisoned = true;
            let (head, controls) = self
                .input
                .read_section(cancellation, "message head", |bytes| {
                    wire::response(bytes, field_count_limit)
                        .map(|parsed| parsed.map(|(head, controls, end)| ((head, controls), end)))
                })
                .await?
                .ok_or(Error::Truncated)?;
            if head.status.is_final() {
                interim.finish();
                break (head, controls);
            }
            if controls.has_framing() || head.version != Some(Version::Http11) {
                return Err(Error::Invalid("invalid interim framing"));
            }
            controls.trailer_options()?;
            interim
                .send_interim_response(head, cancellation)
                .await
                .map_err(|error| {
                    if cancellation.is_cancelled() {
                        Error::Cancelled
                    } else {
                        Error::Body(Box::new(error))
                    }
                })?;
        };
        self.response_body(request, head, controls)
    }

    fn response_body(
        &mut self,
        request: &RequestMetadata,
        mut head: ResponseMetadata,
        controls: wire::ResponseControls,
    ) -> Result<Response<IncomingBody<'_, R>>, Error> {
        let connect = request.method == Method::CONNECT && head.status.is_success();
        let upgrade = head.status == Status::SWITCHING_PROTOCOLS;
        let tunnel = connect || upgrade;
        // CONNECT framing fields are ignored by recipients (RFC 9112 6.3).
        let (length, chunked) = if connect {
            (None, false)
        } else {
            controls.framing()?
        };
        if chunked && head.version != Some(Version::Http11) {
            return Err(Error::Invalid("HTTP/1.0 transfer-encoding"));
        }
        if upgrade {
            if length.is_some() || chunked || !controls.connection_upgrade {
                return Err(Error::Invalid("invalid upgrade response"));
            }
            let selected = controls
                .upgrade()?
                .ok_or(Error::Invalid("missing selected protocol"))?;
            let selected = std::str::from_utf8(selected)
                .map_err(|_| Error::Invalid("invalid selected protocol"))?;
            let offered = request
                .protocol
                .as_ref()
                .is_some_and(|p| p.as_str().eq_ignore_ascii_case(selected))
                || (wire::has_token(&request.fields, "connection", b"upgrade")
                    && wire::has_token(&request.fields, "upgrade", selected.as_bytes()));
            if !offered {
                return Err(Error::Invalid("upgrade protocol was not offered"));
            }
            head.protocol = Some(
                Protocol::new(selected)
                    .map_err(|_| Error::Invalid("unsupported selected protocol"))?,
            );
        }
        let absent = !tunnel
            && (request.method == Method::HEAD
                || head.status == Status::NO_CONTENT
                || head.status == Status::NOT_MODIFIED);
        if head.status == Status::NO_CONTENT && !connect && (length.is_some() || chunked) {
            return Err(Error::Invalid("framing fields on 204"));
        }
        let raw = tunnel || (!absent && !chunked && length.is_none());
        let framing = if absent || raw {
            input::Framing::Fixed(0)
        } else if chunked {
            input::Framing::CHUNKED
        } else {
            input::Framing::Fixed(length.unwrap())
        };
        let body_length = if raw {
            None
        } else if absent && head.status == Status::NO_CONTENT {
            Some(0)
        } else {
            length
        };
        let response_persistent =
            !controls.close && (head.version == Some(Version::Http11) || controls.keep_alive);
        head.content_length = length;
        let trailer_options = controls.trailer_options()?;
        let exchange = Exchange::new(request, trailer_options);
        let request_persistent = exchange.is_persistent();
        self.persistent = request_persistent && response_persistent && !raw;
        // A close that only answers the request's own is no sign of what
        // the server wants of its body.
        self.closes = request_persistent && !response_persistent && !tunnel;
        if tunnel {
            exchange.switch();
        }
        self.input.previous = Some(exchange.clone());
        self.input.poisoned = false;
        let forbid_content = head.status == Status::RESET_CONTENT && !tunnel;
        let body = IncomingBody::new(
            &mut self.input,
            exchange,
            framing,
            body_length,
            raw,
            forbid_content,
        );
        Ok(Response::from_parts(head, body))
    }

    /// As [`read_response`](Self::read_response), with the body detached from
    /// this reader, so that its owner can hold the reader elsewhere between
    /// reads and read the body with [`read_body`](Self::read_body).
    pub async fn read_response_detached<I: InterimHandler>(
        &mut self,
        request: &RequestMetadata,
        interim: &mut InterimResponses<I>,
        cancellation: &Cancellation,
    ) -> Result<(ResponseMetadata, DetachedBody), Error> {
        let (metadata, body) = self
            .read_response(request, interim, cancellation)
            .await?
            .into_parts();
        Ok((metadata, body.detach()))
    }

    /// Read `body`, detached from this reader's latest response, into
    /// `buffer`, at most `limit` bytes, as its [`IncomingBody`] would,
    /// returning what it read; reads
    /// are likewise cancellation safe, so a pending read can be dropped and
    /// made again.
    pub async fn read_body(
        &mut self,
        body: &mut DetachedBody,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        self.check_follows(body);
        cancellation.check()?;
        body.state
            .read(&mut self.input, buffer, limit, cancellation)
            .await
    }

    // A detached body frames this reader's input only after its own head.
    fn check_follows(&self, body: &DetachedBody) {
        debug_assert!(
            body.follows(self.input.previous.as_ref()),
            "a detached body is read with the reader it came from"
        );
    }

    /// Add what `body`, detached from this reader's latest response, has ready
    /// without waiting, as its [`IncomingBody`]'s `try_read` would.
    pub fn try_read_body(
        &mut self,
        body: &mut DetachedBody,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Error> {
        self.check_follows(body);
        body.state.try_read(&mut self.input, buffer, limit)
    }

    pub async fn close(&mut self) -> io::Result<()> {
        self.input.close().await
    }
}
