// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{Error, Options, wire};
use base_endpoint::stream::ReadableStream;
use base_http::{
    Fields, Method, Request, RequestMetadata, Version,
    body::{BufferList, Read, ReadableBody},
};
use base_scheduler::Cancellation;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Default)]
struct ExchangeState {
    upgrade: Option<Box<[u8]>>,
    trailer_options: Vec<Vec<u8>>,
    complete: AtomicBool,
    tunnel: AtomicBool,
    abandoned: AtomicBool,
}

#[derive(Clone, Copy)]
struct ExchangeFacts {
    version: Version,
    head: bool,
    connect: bool,
    persistent: bool,
    expect_continue: bool,
}

/// Captured framing facts and, when input can still change, shared state. A successful switch changes incoming body reads to raw data without releasing transport.
#[derive(Clone)]
pub struct Exchange {
    facts: ExchangeFacts,
    state: Option<Arc<ExchangeState>>,
}

pub(crate) fn request_persistent(head: &RequestMetadata) -> bool {
    head.persistent != Some(false)
        && !wire::has_token(&head.fields, "connection", b"close")
        && (head.version.unwrap_or(Version::Http11) == Version::Http11
            || head.persistent == Some(true)
            || wire::has_token(&head.fields, "connection", b"keep-alive"))
}

impl Exchange {
    pub(crate) fn new(head: &RequestMetadata, trailer_options: Vec<Vec<u8>>) -> Self {
        // Retain only protocol decisions. Ordinary fields and target strings belong solely to the application request; mutations cannot change already established framing. Trailer exclusions retain only the bytes needed for later protocol processing. The client selects upgrades from its own request, so its exchange retains no upgrade offers.
        Self {
            facts: ExchangeFacts {
                version: head.version.unwrap_or(Version::Http11),
                head: head.method == Method::HEAD,
                connect: head.method == Method::CONNECT,
                persistent: request_persistent(head),
                expect_continue: wire::has_token(&head.fields, "expect", b"100-continue"),
            },
            // Client response completion depends on incoming response framing,
            // independently of the matching outgoing request's body length.
            state: Some(Arc::new(ExchangeState {
                trailer_options,
                ..Default::default()
            })),
        }
    }
    fn from_request(head: &RequestMetadata, framing: wire::RequestFraming) -> Self {
        let facts = ExchangeFacts {
            version: head.version.unwrap_or(Version::Http11),
            head: head.method == Method::HEAD,
            connect: head.method == Method::CONNECT,
            persistent: framing.persistent,
            expect_continue: framing.expect_continue,
        };
        // Completed ordinary server input cannot become active or abandoned.
        // CONNECT and offered upgrades can become raw even when initially empty.
        let mutable = facts.connect
            || framing.upgrade.is_some()
            || framing.chunked
            || framing.length.is_some_and(|n| n != 0);
        Self {
            facts,
            state: mutable.then(|| {
                Arc::new(ExchangeState {
                    upgrade: framing.upgrade,
                    trailer_options: framing.trailer_options,
                    ..Default::default()
                })
            }),
        }
    }

    fn filter_trailers(&self, fields: &mut Fields) {
        let state = self
            .state
            .as_ref()
            .expect("chunked input retains shared state");
        fields.retain(|field| {
            !state
                .trailer_options
                .iter()
                .any(|option| field.name().as_bytes().eq_ignore_ascii_case(option))
        });
    }

    pub fn version(&self) -> Version {
        self.facts.version
    }
    pub fn is_head(&self) -> bool {
        self.facts.head
    }
    pub fn is_connect(&self) -> bool {
        self.facts.connect
    }
    pub fn expects_continue(&self) -> bool {
        self.facts.expect_continue
    }
    pub(crate) fn has_upgrade(&self) -> bool {
        self.state
            .as_ref()
            .is_some_and(|state| state.upgrade.is_some())
    }
    pub(crate) fn accepts_upgrade(&self, protocol: &[u8]) -> bool {
        self.state
            .as_ref()
            .and_then(|state| state.upgrade.as_ref())
            .is_some_and(|offers| {
                offers
                    .split(|byte| *byte == b',')
                    .any(|offer| wire::trim(offer).eq_ignore_ascii_case(protocol))
            })
    }
    /// Whether the input is complete and can never change: no body, no CONNECT
    /// and no offered upgrade, so nothing can read, abandon or switch it.
    pub(crate) fn is_settled(&self) -> bool {
        self.state.is_none()
    }
    pub fn is_complete(&self) -> bool {
        self.state
            .as_ref()
            .is_none_or(|state| state.complete.load(Ordering::Acquire))
    }
    pub fn is_tunnel(&self) -> bool {
        self.state
            .as_ref()
            .is_some_and(|state| state.tunnel.load(Ordering::Acquire))
    }
    /// Whether the application discarded input before reaching its boundary.
    pub fn is_abandoned(&self) -> bool {
        self.state
            .as_ref()
            .is_some_and(|state| state.abandoned.load(Ordering::Acquire))
    }
    pub fn is_persistent(&self) -> bool {
        self.facts.persistent
    }
    pub(crate) fn switch(&self) {
        self.state
            .as_ref()
            .expect("switches retain shared state")
            .tunnel
            .store(true, Ordering::Release);
    }
    fn set_complete(&self, complete: bool) {
        if let Some(state) = &self.state {
            state.complete.store(complete, Ordering::Release);
        }
    }
    fn abandon(&self) {
        // Input without shared state is complete from the start, so it is never abandoned.
        self.state
            .as_ref()
            .expect("incomplete input retains shared state")
            .abandoned
            .store(true, Ordering::Release);
    }
}

/// Sequential request admission. Input read-ahead survives body completion and
/// protocol switches. Failed reads and dropped head reads prohibit further
/// admission; a dropped or cancelled body read loses no input.
pub struct RequestReader<R> {
    reader: R,
    buffer: Vec<u8>,
    start: usize,
    end: usize,
    pub(crate) options: Options,
    pub(crate) poisoned: bool,
    pub(crate) previous: Option<Exchange>,
    // Whether a read has returned the end of the input.
    ended: bool,
}

impl<R: ReadableStream> RequestReader<R> {
    pub fn new(reader: R, options: Options) -> Result<Self, Error> {
        options.validate()?;
        Ok(Self {
            reader,
            buffer: vec![0; options.read_size],
            start: 0,
            end: 0,
            options,
            poisoned: false,
            previous: None,
            ended: false,
        })
    }

    /// A reader whose input begins with `input`, bytes already read from
    /// `reader`, such as those a server inspected to detect the protocol.
    pub fn with_input(reader: R, options: Options, input: &[u8]) -> Result<Self, Error> {
        let mut this = Self::new(reader, options)?;
        if this.buffer.len() < input.len() {
            this.buffer.resize(input.len(), 0);
        }
        this.buffer[..input.len()].copy_from_slice(input);
        this.end = input.len();
        Ok(this)
    }

    /// Whether a read has returned the end of the input: the peer has ended
    /// its output, so nothing it sends can be left unread.
    pub fn has_ended(&self) -> bool {
        self.ended
    }

    /// Whether the last exchange switched protocols, so the input belongs to
    /// the switched protocol.
    pub fn is_switched(&self) -> bool {
        self.previous.as_ref().is_some_and(Exchange::is_tunnel)
    }

    /// Read and discard input, including input already buffered, until it
    /// ends. The caller bounds the wait, with its cancellation or a timeout. A
    /// server lingering before it closes calls this, so that input it never
    /// reads cannot make the transport reset the connection and discard its
    /// last response. The input cannot be reused afterwards.
    pub async fn discard(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.poisoned = true;
        loop {
            self.start = self.end;
            if self.ended {
                return Ok(());
            }
            self.fill(cancellation).await?;
        }
    }

    /// Whether a started head read failed or was dropped, a body read failed other than by cancellation, or the input was closed. The input position is then unknown and the input cannot be reused. A dropped or cancelled body read, or a body left unread, does not poison input, so after a request is admitted this reports a failed read, usually of a malformed or truncated request.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn is_reusable(&self) -> bool {
        !self.poisoned
            && self
                .previous
                .as_ref()
                .is_none_or(|x| x.is_complete() && !x.is_tunnel() && !x.is_abandoned())
    }

    pub(crate) fn available(&self) -> &[u8] {
        &self.buffer[self.start..self.end]
    }

    // Give back the buffer when it holds nothing. A switched protocol
    // reading into room of at least the read size reads around it; a
    // smaller read allocates it again through `spare`, and keeps it.
    pub(crate) fn release_drained(&mut self) {
        if self.start == self.end {
            self.buffer = Vec::new();
            self.start = 0;
            self.end = 0;
        }
    }

    async fn fill(&mut self, cancellation: &Cancellation) -> Result<bool, Error> {
        let spare = self.spare();
        let n = self
            .reader
            .read_into(&mut self.buffer[spare], cancellation)
            .await?;
        self.end += n;
        self.ended |= n == 0;
        Ok(n != 0)
    }

    // Take input the transport already holds without waiting, reporting
    // whether any arrived. EOF, an error or `WouldBlock` all report none.
    fn try_fill(&mut self) -> bool {
        let spare = self.spare();
        match self.reader.try_read_into(&mut self.buffer[spare]) {
            Ok(n) => {
                self.end += n;
                self.ended |= n == 0;
                n != 0
            }
            Err(_) => false,
        }
    }

    // Compact unread input to the front and return the initialized spare
    // storage for one read. Only a successful read count advances `end`.
    fn spare(&mut self) -> std::ops::Range<usize> {
        if self.start != 0 {
            self.buffer.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        // Neither the buffer nor its initial `read_size` allocation can exceed `isize::MAX`, so this cannot overflow.
        let limit = self.end + self.options.read_size;
        if self.buffer.len() < limit {
            // Keep initialized spare capacity across reads. A pending/cancelled
            // read never publishes it: only a successful count advances end.
            self.buffer.resize(limit, 0);
        }
        self.end..limit
    }

    /// Whether idle input can still begin a message. Read-ahead, or an
    /// immediate read that yields data, EOF or an error, means the peer sent
    /// or closed outside an exchange, and prohibits admission. The immediate
    /// read reaches the transport, so it observes a close already queued
    /// there; `WouldBlock` loses no input, so input stays usable. Input
    /// that has not yet completed an exchange is not read: probing a fresh
    /// connection could retire every replacement for a peer that writes or
    /// closes on accept, without bound.
    pub(crate) fn probe_idle(&mut self) -> bool {
        if !self.is_reusable() {
            return false;
        }
        if self.previous.is_none() {
            return true;
        }
        if self.available().is_empty() {
            let spare = self.spare();
            match self.reader.try_read_into(&mut self.buffer[spare]) {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return true,
                Ok(n) => self.end += n,
                Err(_) => {}
            }
        }
        self.poisoned = true;
        false
    }

    // Add up to `limit` bytes of body data to `buffer`: buffered input is
    // copied, and with none, the transport is read straight into `buffer`,
    // never past `limit`. A read smaller than the connection's read size goes
    // through the connection's buffer instead, so that it reads what follows
    // in the same system call, such as a chunk's delimiter and size line or
    // the next request, and the copy costs less than another call. Each read
    // records what it took before returning, so a dropped read loses nothing.
    async fn copy_or_read(
        &mut self,
        buffer: &mut [u8],
        limit: u64,
        cancellation: &Cancellation,
    ) -> Result<usize, Error> {
        let wanted = usize::try_from(limit).map_or(buffer.len(), |limit| limit.min(buffer.len()));
        // Callers offer room and want at least a byte, since no byte read
        // here means the input ended.
        debug_assert!(wanted > 0);
        if self.available().is_empty() {
            if wanted >= self.options.read_size {
                let n = self
                    .reader
                    .read_into(&mut buffer[..wanted], cancellation)
                    .await?;
                self.ended |= n == 0;
                return Ok(n);
            }
            if !self.fill(cancellation).await? {
                return Ok(0);
            }
        }
        Ok(self.copy(buffer, wanted))
    }

    // Copy up to `wanted` bytes of buffered input into `buffer`, as far as
    // it has room.
    fn copy(&mut self, buffer: &mut [u8], wanted: usize) -> usize {
        let available = self.available();
        let n = wanted.min(available.len()).min(buffer.len());
        buffer[..n].copy_from_slice(&available[..n]);
        self.start += n;
        n
    }

    /// Parse a response head or trailer section with `parse`, which returns
    /// the section's length once it is complete. As for requests, the first
    /// read is parsed directly, and an incomplete section is parsed again only
    /// once its end arrives. `Ok(None)` means the input ended cleanly first.
    pub(crate) async fn read_section<T>(
        &mut self,
        cancellation: &Cancellation,
        limit: &'static str,
        parse: impl Fn(&[u8]) -> Result<Option<(T, usize)>, Error>,
    ) -> Result<Option<T>, Error> {
        let head_size_limit = self.options.head_size_limit;
        let mut scanned = None;
        loop {
            let available = self.available();
            let window = &available[..available.len().min(head_size_limit)];
            // A trailer section can be only the empty line.
            let terminated = window.starts_with(b"\r\n")
                || scanned.is_none_or(|scanned: usize| {
                    window[scanned..].windows(4).any(|w| w == b"\r\n\r\n")
                });
            if terminated
                && !window.is_empty()
                && let Some((section, n)) = parse(window)?
            {
                self.start += n;
                return Ok(Some(section));
            }
            if available.len() >= head_size_limit {
                return Err(Error::Limit(limit));
            }
            if !available.is_empty() {
                scanned = Some(available.len().saturating_sub(3));
            }
            if !self.fill(cancellation).await? {
                if self.available().is_empty() {
                    return Ok(None);
                }
                return Err(Error::Truncated);
            }
        }
    }

    /// Clean EOF between requests returns `None`; partial heads are errors.
    pub async fn read_request(
        &mut self,
        cancellation: &Cancellation,
    ) -> Result<Option<(Request<IncomingBody<'_, R>>, Exchange)>, Error> {
        let Some((head, exchange, framing, length)) =
            self.read_request_head(cancellation, cancellation).await?
        else {
            return Ok(None);
        };
        let body = IncomingBody::new(self, exchange.clone(), framing, length, false, false);
        Ok(Some((Request::from_parts(head, body), exchange)))
    }

    /// Read and validate one request head, recording its exchange. Returns
    /// the head, its exchange, the body framing and the known body length.
    /// `idle` governs only the wait for the head's first byte: once any of it
    /// is buffered, `cancellation` governs the rest.
    pub(crate) async fn read_request_head(
        &mut self,
        idle: &Cancellation,
        cancellation: &Cancellation,
    ) -> Result<Option<(RequestMetadata, Exchange, Framing, Option<u64>)>, Error> {
        cancellation.check()?;
        if !self.is_reusable() {
            return Err(Error::Invalid("request input is not reusable"));
        }
        // A request already in the transport when a stop arrives is not idle,
        // so take what is there without waiting before giving up.
        if self.available().is_empty() && idle.is_cancelled() && !self.try_fill() {
            return Err(Error::Cancelled);
        }
        // Parse the first input available, which is usually a complete head.
        // A head that is still incomplete is parsed again only once its
        // terminator arrives, so fragmented input costs linear work. The loop stays in this function so the parsed metadata
        // is not moved through another future's output.
        self.poisoned = true;
        let head_size_limit = self.options.head_size_limit;
        let mut scanned = None;
        let (head, facts) = loop {
            let available = self.available();
            let window = &available[..available.len().min(head_size_limit)];
            let terminated = scanned.is_none_or(|scanned: usize| {
                window[scanned..].windows(4).any(|w| w == b"\r\n\r\n")
            });
            if terminated
                && !window.is_empty()
                && let Some((head, facts, n)) =
                    wire::request(window, self.options.field_count_limit)?
            {
                self.start += n;
                break (head, facts);
            }
            if available.len() >= head_size_limit {
                return Err(Error::Limit("message head"));
            }
            if !available.is_empty() {
                scanned = Some(available.len().saturating_sub(3));
            }
            let filled = if available.is_empty() {
                match self.fill(idle).await {
                    // As on entry, a stop arriving during the wait still lets a
                    // request already in the transport be read.
                    Err(Error::Cancelled) if !cancellation.is_cancelled() && self.try_fill() => {
                        true
                    }
                    filled => filled?,
                }
            } else {
                self.fill(cancellation).await?
            };
            if !filled {
                if self.available().is_empty() {
                    self.poisoned = false;
                    return Ok(None);
                }
                return Err(Error::Truncated);
            }
        };
        let length = facts.length;
        let chunked = facts.chunked;
        if chunked && head.version != Some(Version::Http11) {
            return Err(Error::Invalid("HTTP/1.0 transfer-encoding"));
        }
        let framing = if chunked {
            Framing::CHUNKED
        } else {
            Framing::Fixed(length.unwrap_or(0))
        };
        let exchange = Exchange::from_request(&head, facts);
        self.previous = Some(exchange.clone());
        self.poisoned = false;
        let length = if chunked {
            None
        } else {
            Some(length.unwrap_or(0))
        };
        Ok(Some((head, exchange, framing, length)))
    }

    /// Establish backend retirement even after cancellation or parse failure.
    pub async fn close(&mut self) -> io::Result<()> {
        self.poisoned = true;
        self.reader.close().await
    }

    // The length of the next line, with its CRLF, which stays buffered.
    async fn line(&mut self, limit: usize, cancellation: &Cancellation) -> Result<usize, Error> {
        loop {
            if let Some(end) = self.available().windows(2).position(|w| w == b"\r\n") {
                if end + 2 > limit {
                    return Err(Error::Limit("line length"));
                }
                return Ok(end + 2);
            }
            if self.available().len() >= limit {
                return Err(Error::Limit("line length"));
            }
            if !self.fill(cancellation).await? {
                return Err(Error::Truncated);
            }
        }
    }

    async fn trailers(&mut self, cancellation: &Cancellation) -> Result<Fields, Error> {
        let field_count_limit = self.options.field_count_limit;
        let fields = self
            .read_section(cancellation, "trailer section", |bytes| {
                wire::trailers(bytes, field_count_limit)
            })
            .await?
            .ok_or(Error::Truncated)?;
        crate::output::validate_trailer_fields(fields.pairs())?;
        Ok(fields)
    }
}

pub(crate) enum Framing {
    Fixed(u64),
    /// Chunked input position: the unread data of the current chunk, whether
    /// its CRLF delimiter remains unread, and whether the last-chunk line has
    /// been read so that only the trailer section remains.
    Chunked {
        remaining: u64,
        delimiter: bool,
        trailers: bool,
    },
}

impl Framing {
    pub(crate) const CHUNKED: Self = Self::Chunked {
        remaining: 0,
        delimiter: false,
        trailers: false,
    };
}

/// A pull body borrowing the connection's input lane. Returning it as the
/// response body provides streaming echo and managed duplex tunnels without
/// boxing, queueing, spawning, or transferring socket ownership.
/// [`LentBody`](crate::LentBody) is the same body borrowing its input for one
/// read at a time, so it can outlive the exchange.
///
/// Reads are cancellation safe: dropping a pending read, or cancelling its
/// wait, loses no input, and a later read resumes at the same position. This
/// relies on `R` transferring bytes only within a `read_into` poll that returns
/// them, as scheduler socket readers and the TLS stream do.
pub struct IncomingBody<'a, R> {
    input: &'a mut RequestReader<R>,
    state: BodyState,
}

#[cfg(test)]
impl<R> IncomingBody<'_, R> {
    // The capacity of the input's buffer.
    pub(crate) fn buffer_capacity(&self) -> usize {
        self.input.buffer.capacity()
    }
}

pub(crate) struct BodyState {
    exchange: Exchange,
    framing: Framing,
    length: Option<u64>,
    complete: bool,
    closed: bool,
    raw: bool,
    forbid_content: bool,
}

impl<R> IncomingBody<'_, R> {
    /// The body's framing state, apart from its input, which it no longer
    /// abandons when dropped; the detached body does.
    pub(crate) fn detach(mut self) -> DetachedBody {
        // A finished placeholder, which dropping `self` leaves alone.
        let finished = BodyState {
            exchange: self.state.exchange.clone(),
            framing: Framing::Fixed(0),
            length: None,
            complete: true,
            closed: true,
            raw: false,
            forbid_content: false,
        };
        DetachedBody {
            state: std::mem::replace(&mut self.state, finished),
        }
    }
}

/// A response body apart from the [`ResponseReader`](crate::ResponseReader)
/// whose head it follows, so that its owner keeps the reader elsewhere and
/// reads the body with [`ResponseReader::read_body`](crate::ResponseReader::read_body),
/// one borrow of the reader at a time, as a client's streaming response body
/// does. It frames input as [`IncomingBody`] does, and is read only with the
/// reader it came from. Dropping it unfinished abandons its exchange, as
/// dropping an `IncomingBody` does.
pub struct DetachedBody {
    pub(crate) state: BodyState,
}

impl DetachedBody {
    /// Whether this body follows the head of `latest`, its reader's latest
    /// exchange.
    pub(crate) fn follows(&self, latest: Option<&Exchange>) -> bool {
        latest
            .and_then(|latest| latest.state.as_ref())
            .map(Arc::as_ptr)
            == self.state.exchange.state.as_ref().map(Arc::as_ptr)
    }
    pub fn length(&self) -> Option<u64> {
        self.state.length()
    }
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }
    pub fn may_have_trailers(&self) -> bool {
        self.state.may_have_trailers()
    }
    /// Stop reading: later reads end the body, and an unfinished exchange is
    /// not reused.
    pub fn close(&mut self) {
        self.state.close();
    }
}

impl Drop for DetachedBody {
    fn drop(&mut self) {
        self.state.abandon_unfinished();
    }
}

impl<'a, R: ReadableStream> IncomingBody<'a, R> {
    pub(crate) fn new(
        input: &'a mut RequestReader<R>,
        exchange: Exchange,
        framing: Framing,
        length: Option<u64>,
        raw: bool,
        forbid_content: bool,
    ) -> Self {
        Self {
            input,
            state: BodyState::new(exchange, framing, length, raw, forbid_content),
        }
    }
}

impl BodyState {
    pub(crate) fn new(
        exchange: Exchange,
        framing: Framing,
        length: Option<u64>,
        raw: bool,
        forbid_content: bool,
    ) -> Self {
        let complete = !raw && matches!(framing, Framing::Fixed(0));
        exchange.set_complete(complete);
        Self {
            exchange,
            framing,
            length,
            complete,
            closed: false,
            raw,
            forbid_content,
        }
    }

    pub(crate) fn may_have_trailers(&self) -> bool {
        !self.raw && !self.exchange.is_tunnel() && matches!(self.framing, Framing::Chunked { .. })
    }

    pub(crate) fn is_empty(&self) -> bool {
        (self.complete && !self.exchange.is_tunnel()) || self.closed
    }

    pub(crate) fn length(&self) -> Option<u64> {
        if self.exchange.is_tunnel() {
            None
        } else {
            self.length
        }
    }

    /// Stop reading; unfinished input is abandoned, which prevents reuse.
    pub(crate) fn close(&mut self) {
        self.abandon_unfinished();
        self.closed = true;
    }

    pub(crate) fn abandon_unfinished(&self) {
        if !self.complete {
            self.exchange.abandon();
        }
    }

    /// Whether a read can return without input: the body ended or was closed,
    /// and no protocol switch has since turned it into raw input.
    pub(crate) fn is_finished(&self) -> bool {
        self.closed || (self.complete && (self.raw || !self.exchange.is_tunnel()))
    }

    /// Add the body's next data to `buffer`, at most `limit` bytes,
    /// returning what it read. The buffer records what was read only once the read returns, so a dropped
    /// read leaves its data as it was.
    pub(crate) async fn read<R: ReadableStream>(
        &mut self,
        input: &mut RequestReader<R>,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        if input.poisoned {
            return Err(Error::Invalid("previous body read failed"));
        }
        // Raw input with nothing buffered, as a switched protocol's, a
        // tunnel's or a body to the connection's close is, and room for a
        // whole read: the one read the general path below would
        // make, awaited here rather than through its framing's futures.
        if self.raw
            && !self.complete
            && !self.closed
            && !self.forbid_content
            && limit != 0
            && input.available().is_empty()
        {
            let spare = buffer.spare_up_to(limit);
            if spare.len() >= input.options.read_size {
                let n = match input.reader.read_into(spare, cancellation).await {
                    Ok(n) => n,
                    Err(error) => {
                        let error = Error::from(error);
                        if !matches!(error, Error::Cancelled) {
                            input.poisoned = true;
                        }
                        return Err(error);
                    }
                };
                input.ended |= n == 0;
                let read = if n == 0 {
                    self.complete = true;
                    Progress::End(None)
                } else {
                    Progress::Data(n, false)
                };
                self.exchange.set_complete(self.complete);
                return Ok(read.apply(buffer));
            }
        }
        // `read_inner` records each consumption before its next wait, so a
        // dropped read or a cancelled wait loses nothing and a later read
        // resumes. Any other failure leaves the input position unknown.
        let result = self
            .read_inner(input, buffer, limit, cancellation)
            .await
            .and_then(|read| {
                if self.forbid_content && matches!(read, Progress::Data(n, _) if n != 0) {
                    Err(Error::Invalid("content on 205"))
                } else {
                    Ok(read)
                }
            });
        match result {
            Ok(read) => {
                self.exchange.set_complete(self.complete);
                Ok(read.apply(buffer))
            }
            Err(Error::Cancelled) => Err(Error::Cancelled),
            Err(error) => {
                input.poisoned = true;
                Err(error)
            }
        }
    }

    /// Add input already buffered to `buffer` without waiting, at most
    /// `limit` bytes, within fixed framing, a chunk or raw input, returning
    /// what it read, or `None` when it added nothing and the end is not
    /// known, as with a limit of 0.
    pub(crate) fn try_read<R: ReadableStream>(
        &mut self,
        input: &mut RequestReader<R>,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Error> {
        if input.poisoned {
            return Err(Error::Invalid("previous body read failed"));
        }
        if self.exchange.is_tunnel() && !self.raw {
            return Ok(None);
        }
        if self.complete || self.closed {
            return Ok(Some(Read::ended()));
        }
        // A limit of 0 takes no input, parsing no framing.
        if limit == 0 {
            return Ok(None);
        }
        let fixed = matches!(self.framing, Framing::Fixed(_));
        let remaining = match &mut self.framing {
            _ if self.raw => None,
            Framing::Fixed(remaining) => Some(remaining),
            Framing::Chunked {
                remaining,
                delimiter,
                trailers,
            } => {
                // Between chunks, a delimiter, size line or trailer section
                // already buffered is parsed without waiting.
                if *remaining == 0 {
                    match try_boundary(input, delimiter, trailers) {
                        Err(error) => {
                            input.poisoned = true;
                            return Err(error);
                        }
                        Ok(Boundary::Pending) => return Ok(None),
                        Ok(Boundary::Chunk(size)) => *remaining = size,
                        Ok(Boundary::End(mut fields)) => {
                            self.exchange.filter_trailers(&mut fields);
                            self.complete = true;
                            self.exchange.set_complete(true);
                            return Ok(Some(Read::last(0, Some(fields))));
                        }
                    }
                }
                Some(remaining)
            }
        };
        if input.available().is_empty() {
            return Ok(None);
        }
        let wanted = remaining
            .as_ref()
            .map_or(usize::MAX, |remaining| {
                usize::try_from(**remaining).unwrap_or(usize::MAX)
            })
            .min(limit);
        let spare = buffer.spare_up_to(wanted.min(input.available().len()));
        if self.forbid_content {
            input.poisoned = true;
            return Err(Error::Invalid("content on 205"));
        }
        let n = input.copy(spare, wanted);
        let mut end = false;
        if let Some(remaining) = remaining {
            *remaining -= n as u64;
            if *remaining == 0 && fixed {
                self.complete = true;
                end = true;
            }
        }
        self.exchange.set_complete(self.complete);
        Ok(Some(Progress::Data(n, end).apply(buffer)))
    }

    async fn read_inner<R: ReadableStream>(
        &mut self,
        input: &mut RequestReader<R>,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Progress, Error> {
        if self.exchange.is_tunnel() && !self.raw {
            self.raw = true;
            self.complete = false;
        }
        if self.complete || self.closed {
            return Ok(Progress::End(None));
        }
        // A limit of 0 takes no input, parsing no framing and waiting for
        // nothing.
        if limit == 0 {
            return Ok(Progress::Data(0, false));
        }
        loop {
            if self.raw {
                let spare = buffer.spare_up_to(limit);
                let n = input.copy_or_read(spare, u64::MAX, cancellation).await?;
                if n == 0 {
                    self.complete = true;
                    return Ok(Progress::End(None));
                }
                return Ok(Progress::Data(n, false));
            }
            match &mut self.framing {
                Framing::Fixed(remaining) => {
                    let spare = buffer
                        .spare_up_to(usize::try_from(*remaining).unwrap_or(usize::MAX).min(limit));
                    let n = input.copy_or_read(spare, *remaining, cancellation).await?;
                    if n == 0 {
                        return Err(Error::Truncated);
                    }
                    *remaining -= n as u64;
                    if *remaining == 0 {
                        self.complete = true;
                    }
                    return Ok(Progress::Data(n, self.complete));
                }
                Framing::Chunked {
                    remaining,
                    delimiter,
                    trailers,
                } => {
                    if *remaining != 0 {
                        let spare = buffer.spare_up_to(
                            usize::try_from(*remaining).unwrap_or(usize::MAX).min(limit),
                        );
                        let n = input.copy_or_read(spare, *remaining, cancellation).await?;
                        if n == 0 {
                            return Err(Error::Truncated);
                        }
                        *remaining -= n as u64;
                        return Ok(Progress::Data(n, false));
                    }
                    // Each wait below consumes no input, and consumption is
                    // recorded before the next wait, so a dropped read resumes
                    // at the same position.
                    if !*trailers {
                        if *delimiter {
                            while input.available().len() < 2 {
                                if !input.fill(cancellation).await? {
                                    return Err(Error::Truncated);
                                }
                            }
                            if !input.available().starts_with(b"\r\n") {
                                return Err(Error::Invalid("missing chunk delimiter"));
                            }
                            input.start += 2;
                            *delimiter = false;
                        }
                        let limit = input.options.chunk_line_length_limit;
                        let line = input.line(limit, cancellation).await?;
                        let size = chunk_size(&input.available()[..line])?;
                        input.start += line;
                        if size != 0 {
                            *remaining = size;
                            *delimiter = true;
                            continue;
                        }
                        *trailers = true;
                    }
                    let mut fields = input.trailers(cancellation).await?;
                    self.exchange.filter_trailers(&mut fields);
                    self.complete = true;
                    return Ok(Progress::End(Some(fields)));
                }
            }
        }
    }
}

/// What chunked input between chunks holds, parsed without waiting.
enum Boundary {
    /// More input is needed.
    Pending,
    /// The next chunk's size, which is not zero.
    Chunk(u64),
    /// The last chunk and the trailer section, which end the body.
    End(Fields),
}

// Parse a delimiter, size line and trailer section from buffered input,
// recording each in `delimiter` and `trailers` as it is consumed, as the
// waiting path does, so that the waiting path resumes after any of them.
fn try_boundary<R: ReadableStream>(
    input: &mut RequestReader<R>,
    delimiter: &mut bool,
    trailers: &mut bool,
) -> Result<Boundary, Error> {
    if !*trailers {
        if *delimiter {
            let available = input.available();
            if available.len() < 2 {
                return Ok(Boundary::Pending);
            }
            if !available.starts_with(b"\r\n") {
                return Err(Error::Invalid("missing chunk delimiter"));
            }
            input.start += 2;
            *delimiter = false;
        }
        let limit = input.options.chunk_line_length_limit;
        let available = input.available();
        let Some(end) = available.windows(2).position(|w| w == b"\r\n") else {
            return Ok(Boundary::Pending);
        };
        if end + 2 > limit {
            return Err(Error::Limit("line length"));
        }
        let size = chunk_size(&available[..end + 2])?;
        input.start += end + 2;
        if size != 0 {
            *delimiter = true;
            return Ok(Boundary::Chunk(size));
        }
        *trailers = true;
    }
    // A trailer section not yet complete is left to the waiting path, which
    // enforces its limits.
    let available = input.available();
    let window = &available[..available.len().min(input.options.head_size_limit)];
    let Some((fields, n)) = wire::trailers(window, input.options.field_count_limit)? else {
        return Ok(Boundary::Pending);
    };
    crate::output::validate_trailer_fields(fields.pairs())?;
    input.start += n;
    Ok(Boundary::End(fields))
}

/// What a body read added to its buffer's spare room, recorded in the
/// buffer only once the read returns.
pub(crate) enum Progress {
    /// Bytes written at the start of the spare room, and whether they end
    /// the body.
    Data(usize, bool),
    End(Option<Fields>),
}

impl Progress {
    /// Record the read in `buffer`, returning what it read.
    pub(crate) fn apply(self, buffer: &mut BufferList) -> Read {
        match self {
            Self::Data(n, end) => {
                buffer.filled(n);
                if end {
                    Read::last(n, None)
                } else {
                    Read::more(n)
                }
            }
            Self::End(trailers) => Read::last(0, trailers),
        }
    }
}

impl<R: ReadableStream + Send> ReadableBody for IncomingBody<'_, R> {
    type Error = Error;
    fn may_have_trailers(&self) -> bool {
        self.state.may_have_trailers()
    }
    fn is_empty(&self) -> bool {
        self.state.is_empty()
    }
    fn length(&self) -> Option<u64> {
        self.state.length()
    }
    fn close(&mut self, _: Option<Error>) {
        self.state.close();
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        cancellation.check()?;
        self.state
            .read(self.input, buffer, limit, cancellation)
            .await
    }
    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, Error> {
        self.state.try_read(self.input, buffer, limit)
    }
}

impl<R> Drop for IncomingBody<'_, R> {
    fn drop(&mut self) {
        self.state.abandon_unfinished();
    }
}

// Validate extension grammar rather than trusting ignored bytes after ';'.
// A line ends at its first CRLF, and this grammar rejects any other CR or LF.
fn chunk_size(line: &[u8]) -> Result<u64, Error> {
    let bytes = &line[..line.len() - 2];
    let end = bytes
        .iter()
        .position(|b| !b.is_ascii_hexdigit())
        .unwrap_or(bytes.len());
    if end == 0 {
        return Err(Error::Invalid("invalid chunk size"));
    }
    let size = u64::from_str_radix(std::str::from_utf8(&bytes[..end]).unwrap(), 16)
        .map_err(|_| Error::Invalid("chunk size overflow"))?;
    let mut rest = &bytes[end..];
    while !rest.is_empty() {
        rest = wire::trim(rest);
        if rest.first() != Some(&b';') {
            return Err(Error::Invalid("invalid chunk extension"));
        }
        rest = &rest[1..];
        rest = wire::trim(rest);
        let end = rest
            .iter()
            .position(|b| !wire::token(&[*b]))
            .unwrap_or(rest.len());
        if end == 0 {
            return Err(Error::Invalid("missing chunk extension name"));
        }
        rest = wire::trim(&rest[end..]);
        if rest.first() == Some(&b'=') {
            rest = wire::trim(&rest[1..]);
            if rest.first() == Some(&b'"') {
                rest = &rest[1..];
                loop {
                    let b = *rest
                        .first()
                        .ok_or(Error::Invalid("unterminated chunk extension"))?;
                    rest = &rest[1..];
                    if b == b'"' {
                        break;
                    }
                    if b == b'\\' {
                        let b = *rest
                            .first()
                            .ok_or(Error::Invalid("invalid quoted escape"))?;
                        rest = &rest[1..];
                        if b < 32 && b != b'\t' || b == 127 {
                            return Err(Error::Invalid("invalid quoted escape"));
                        }
                    } else if b < 32 && b != b'\t' || b == 127 {
                        return Err(Error::Invalid("invalid chunk extension"));
                    }
                }
            } else {
                let end = rest
                    .iter()
                    .position(|b| !wire::token(&[*b]))
                    .unwrap_or(rest.len());
                if end == 0 {
                    return Err(Error::Invalid("missing chunk extension value"));
                }
                rest = &rest[end..];
            }
        }
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::chunk_size;

    #[test]
    fn chunk_lines_reject_stray_line_controls() {
        assert_eq!(chunk_size(b"1a;name=\"v\\\"\";flag\r\n").unwrap(), 26);
        for line in [
            &b"1\r;x\r\n"[..],
            b"1\n\r\n",
            b"1;x\r\r\n",
            b"1;x=\r\r\n",
            b"1;x=\"\r\"\r\n",
            b"1;x=\"\\\n\"\r\n",
            b"1;x\0\r\n",
        ] {
            assert!(chunk_size(line).is_err(), "{line:?}");
        }
    }

    #[test]
    fn chunk_lines_accept_token_extension_values_and_reject_malformed_ones() {
        assert_eq!(chunk_size(b"ff ; name = value ; flag\r\n").unwrap(), 255);
        for (line, reason) in [
            (&b"11111111111111111\r\n"[..], "chunk size overflow"),
            (b"1;x=\"open\r\n", "unterminated chunk extension"),
            (b"1;x=\"\\\r\n", "invalid quoted escape"),
        ] {
            assert!(
                matches!(chunk_size(line), Err(crate::Error::Invalid(r)) if r == reason),
                "{line:?}"
            );
        }
    }
}
