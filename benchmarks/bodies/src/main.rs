// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Body reading and writing through the HTTP/1 codec, from and to memory, as
//! [body buffers](../../design/body-frames.md) measure each step against the
//! previous release:
//!
//! - `read`: a 64 MiB request body with `Content-Length`, and chunked in 8 KiB
//!   and 64 KiB chunks, read 16 KiB and 64 KiB at a time.
//! - `forward`: the same body echoed as a response through `ResponseWriter`,
//!   as a proxy forwards it.
//! - `small`: 1,024 requests of 1 KiB on one connection, read as the server
//!   reads them, through `LentInput`, by one reader kept across requests and by
//!   a reader created for each, with `Content-Length` and chunked.
//! - `respond`: responses written through `ResponseWriter`, each answering a
//!   request, with a body the application builds for it, a cached body shared
//!   by every response, and a static body, of 1 KiB, 64 KiB, 1 MiB and
//!   16 MiB, each body built in the timed region.
//! - `channel`: a 64 MiB response body written by a producer through a
//!   `BodyWriter`, 64 bytes, 1 KiB, 4 KiB, 8 KiB or 16 KiB at a time into a
//!   buffer it keeps, and written by `ResponseWriter` from the `BodyReader`.
//!
//! With `BODIES_POOL` set, the buffers the harness keeps, the readers' and the
//! channel producer's, take their storage from a `HeapBufferPool` of 64 slots
//! of their read size.
//!
//! Every input comes from memory, at most 256 KiB per read, as a socket's
//! receive buffer would hold, and every output is copied into memory, as a
//! `write` system call would copy it. Transport reads and writes are counted,
//! as system calls would be. Each case prints one JSON line. Run it
//! pinned to one CPU:
//! `taskset -c 3 target/release/base-http-bodies-benchmark [SECONDS [FILTER]]`.
//!
//! Each case runs in a process of its own, which the benchmark starts for
//! every case whose name and size, such as `respond-owned/65536`, contain the
//! filter, so that no case runs after another has left the heap in a state
//! that decides where its data lands. `BODIES_CASE` names the one case a
//! process measures; with `BODIES_SAME_PROCESS` set, every selected case runs
//! in this process, one after another, as earlier rounds did.

mod reads;

use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Response, Status,
    body::{BodyReader, BufferList, BufferedBody, End, ReadableBody, StreamBuffer},
};
use base_http1::{LentInput, Options, RequestReader, ResponseWriter};
use base_scheduler::{Cancellation, HeapBufferPool, OperationResult};
use futures_lite::future::block_on;
use reads::Reader;
use std::{
    hint::black_box,
    io,
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

// Transport reads, as system calls would be counted.
static READS: AtomicU64 = AtomicU64::new(0);
// Transport writes, counted as `READS` is.
static WRITES: AtomicU64 = AtomicU64::new(0);

const STEP: usize = 256 * 1024;

// Input read from memory, at most `STEP` bytes per read.
struct Memory<'a>(&'a [u8]);

impl ReadableStream for Memory<'_> {
    async fn read_into(&mut self, buffer: &mut [u8], _: &Cancellation) -> OperationResult<usize> {
        Ok(self.try_read_into(buffer)?)
    }

    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        READS.fetch_add(1, Ordering::Relaxed);
        let n = self.0.len().min(buffer.len()).min(STEP);
        buffer[..n].copy_from_slice(&self.0[..n]);
        self.0 = &self.0[n..];
        Ok(n)
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// An output that copies what it is given into a scratch buffer it reuses, as
// a `write` system call would, counting the writes.
struct Sink {
    scratch: Vec<u8>,
    written: usize,
    writes: usize,
}

impl Sink {
    fn new() -> Self {
        Self {
            scratch: vec![0; STEP],
            written: 0,
            writes: 0,
        }
    }

    fn copy(&mut self, bytes: &[u8]) -> usize {
        let n = bytes.len().min(self.scratch.len());
        self.scratch[..n].copy_from_slice(&bytes[..n]);
        black_box(&self.scratch);
        self.written += n;
        self.writes += 1;
        WRITES.fetch_add(1, Ordering::Relaxed);
        n
    }

    // Copy a prefix of the slices' bytes, as one `writev` would.
    fn copy_vectored(&mut self, slices: &[std::io::IoSlice<'_>]) -> usize {
        let mut n = 0;
        for slice in slices {
            let take = slice.len().min(self.scratch.len() - n);
            self.scratch[n..n + take].copy_from_slice(&slice[..take]);
            n += take;
        }
        black_box(&self.scratch);
        self.written += n;
        self.writes += 1;
        WRITES.fetch_add(1, Ordering::Relaxed);
        n
    }
}

impl WritableStream for &mut Sink {
    async fn write(&mut self, bytes: &[u8], _: &Cancellation) -> OperationResult<usize> {
        Ok(self.copy(bytes))
    }

    async fn write_vectored(
        &mut self,
        slices: &[std::io::IoSlice<'_>],
        _: &Cancellation,
    ) -> OperationResult<usize> {
        Ok(self.copy_vectored(slices))
    }

    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// The cases' parameters, which the measurements and the list of cases share.
const READ_FRAMINGS: [(&str, Option<usize>); 3] = [
    ("length", None),
    ("chunked-8k", Some(8 * 1024)),
    ("chunked-64k", Some(64 * 1024)),
];
const READ_SIZES: [usize; 2] = [16 * 1024, 64 * 1024];
const FORWARD_FRAMINGS: [(&str, Option<usize>); 3] = [
    ("length", None),
    ("chunked", Some(64 * 1024)),
    ("chunked-8k", Some(8 * 1024)),
];
const SMALL_FRAMINGS: [(&str, Option<usize>); 2] = [("length", None), ("chunked", Some(1024))];
const RESPOND_SIZES: [usize; 4] = [1024, 64 * 1024, 1 << 20, 16 << 20];
const RESPOND_KINDS: [&str; 3] = ["respond-owned", "respond-shared", "respond-static"];
const CHANNEL_PIECES: [usize; 5] = [64, 1024, 4 * 1024, 8 * 1024, 16 * 1024];

// Every case, as its name and size, in the order they run.
fn cases() -> Vec<String> {
    let mut cases = Vec::new();
    for (framing, _) in READ_FRAMINGS {
        for size in READ_SIZES {
            cases.push(format!("read-{framing}/{size}"));
        }
    }
    for (framing, _) in FORWARD_FRAMINGS {
        cases.push(format!("forward-{framing}/0"));
    }
    for (framing, _) in SMALL_FRAMINGS {
        for kept in ["kept", "each"] {
            cases.push(format!("small-{framing}-{kept}/1024"));
        }
    }
    for size in RESPOND_SIZES {
        for kind in RESPOND_KINDS {
            cases.push(format!("{kind}/{size}"));
        }
    }
    for piece in CHANNEL_PIECES {
        cases.push(format!("channel-{piece}/{piece}"));
    }
    cases
}

// The one case this process measures, when it was started for it.
fn only_case() -> Option<&'static str> {
    static CASE: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    CASE.get_or_init(|| std::env::var("BODIES_CASE").ok())
        .as_deref()
}

// Whether the case named `case`, as its name and size, is measured here.
fn selected(case: &str) -> bool {
    match only_case() {
        Some(only) => only == case,
        None => case.contains(&std::env::args().nth(2).unwrap_or_default()),
    }
}

// Whether a case whose name begins with `prefix` may be measured here, so
// that a process started for one case prepares no other.
fn wanted(prefix: &str) -> bool {
    only_case().is_none_or(|only| only.starts_with(prefix))
}

// Measure every selected case, each in a process of its own, this program
// started with the same arguments for it.
fn run_each_in_a_process() {
    let filter = std::env::args().nth(2).unwrap_or_default();
    let program = std::env::current_exe().expect("this program");
    for case in cases().into_iter().filter(|case| case.contains(&filter)) {
        let status = std::process::Command::new(&program)
            .args(std::env::args().skip(1))
            .env("BODIES_CASE", &case)
            .status()
            .expect("start a process for the case");
        assert!(status.success(), "{case} failed: {status}");
    }
}

// Run `round` until `budget` passes, each returning units and bytes, and
// print one JSON line.
fn measure(case: &str, size: usize, budget: Duration, mut round: impl FnMut() -> (u64, u64)) {
    if !selected(&format!("{case}/{size}")) {
        return;
    }
    let (mut units, mut bytes, mut elapsed) = (0, 0, Duration::ZERO);
    READS.store(0, Ordering::Relaxed);
    WRITES.store(0, Ordering::Relaxed);
    while elapsed < budget {
        let start = Instant::now();
        let (u, b) = round();
        elapsed += start.elapsed();
        units += u;
        bytes += b;
    }
    let seconds = elapsed.as_secs_f64();
    println!(
        "{{\"case\":\"{case}\",\"size\":{size},\"units\":{units},\"ns_per_unit\":{:.2},\"gib_per_second\":{:.3},\"reads_per_unit\":{:.2},\"writes_per_unit\":{:.2}}}",
        seconds * 1e9 / units as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
        READS.load(Ordering::Relaxed) as f64 / units as f64,
        WRITES.load(Ordering::Relaxed) as f64 / units as f64,
    );
}

// A request carrying `body`, with `Content-Length` or in chunks of `chunk`.
fn request(body: &[u8], chunk: Option<usize>) -> Vec<u8> {
    let mut input = b"POST / HTTP/1.1\r\nhost: example\r\n".to_vec();
    match chunk {
        None => {
            input.extend(format!("content-length: {}\r\n\r\n", body.len()).as_bytes());
            input.extend(body);
        }
        Some(size) => {
            input.extend(b"transfer-encoding: chunked\r\n\r\n");
            for piece in body.chunks(size) {
                input.extend(format!("{:x}\r\n", piece.len()).as_bytes());
                input.extend(piece);
                input.extend(b"\r\n");
            }
            input.extend(b"0\r\n\r\n");
        }
    }
    input
}

fn read(budget: Duration) {
    if !wanted("read-") {
        return;
    }
    let body = vec![7u8; 64 << 20];
    let bytes = body.len() as u64;
    for (framing, chunk) in READ_FRAMINGS {
        if !wanted(&format!("read-{framing}/")) {
            continue;
        }
        let input = request(&body, chunk);
        for size in READ_SIZES {
            let mut reader = Reader::new(size);
            measure(&format!("read-{framing}"), size, budget, || {
                block_on(async {
                    let never = Cancellation::never();
                    let mut requests =
                        RequestReader::new(Memory(&input), Options::default()).unwrap();
                    let (mut request, _) = requests.read_request(&never).await.unwrap().unwrap();
                    let mut read = 0;
                    reader
                        .drain(&mut request.body, |data| {
                            black_box(data);
                            read += data.len();
                        })
                        .await;
                    assert_eq!(read as u64, bytes);
                });
                (1, bytes)
            });
        }
    }
}

fn forward(budget: Duration) {
    if !wanted("forward-") {
        return;
    }
    let body = vec![7u8; 64 << 20];
    let bytes = body.len() as u64;
    for (framing, chunk) in FORWARD_FRAMINGS {
        if !wanted(&format!("forward-{framing}/")) {
            continue;
        }
        let input = request(&body, chunk);
        let mut sink = Sink::new();
        measure(&format!("forward-{framing}"), 0, budget, || {
            sink.written = 0;
            block_on(async {
                let never = Cancellation::never();
                let mut requests = RequestReader::new(Memory(&input), Options::default()).unwrap();
                let (request, exchange) = requests.read_request(&never).await.unwrap().unwrap();
                // The request body is the response body, as an echo or a
                // proxy forwards it.
                let mut response = Response::new(Status::OK, request.body);
                let mut writer = ResponseWriter::new(&mut sink);
                writer
                    .write_response(&exchange, &mut response, &never)
                    .await
                    .unwrap();
            });
            assert!(sink.written as u64 >= bytes);
            (1, bytes)
        });
    }
}

fn small(budget: Duration) {
    let body = vec![7u8; 1024];
    let count = 1024;
    let bytes = (count * body.len()) as u64;
    for (framing, chunk) in SMALL_FRAMINGS {
        if !wanted(&format!("small-{framing}-")) {
            continue;
        }
        let input = request(&body, chunk).repeat(count);
        for kept in [true, false] {
            let case = format!("small-{framing}-{}", if kept { "kept" } else { "each" });
            let mut reader = Reader::new(16 * 1024);
            measure(&case, 1024, budget, || {
                block_on(async {
                    let never = Cancellation::never();
                    let mut lent = LentInput::new(
                        RequestReader::new(Memory(&input), Options::default()).unwrap(),
                    );
                    let mut read = 0;
                    while let Some((request, _)) = lent.read_request(&never).await.unwrap() {
                        let mut body = request.body;
                        let mut fresh;
                        let reader = if kept {
                            &mut reader
                        } else {
                            fresh = Reader::new(16 * 1024);
                            &mut fresh
                        };
                        reader
                            .drain(&mut body, |data| {
                                black_box(data);
                                read += data.len();
                            })
                            .await;
                    }
                    assert_eq!(read as u64, bytes);
                });
                (count as u64, bytes)
            });
        }
    }
}

const GET: &[u8] = b"GET / HTTP/1.1\r\nhost: example\r\n\r\n";

fn respond(budget: Duration) {
    for size in RESPOND_SIZES {
        if !RESPOND_KINDS
            .iter()
            .any(|kind| wanted(&format!("{kind}/{size}")))
        {
            continue;
        }
        let cached: Arc<[u8]> = Arc::from(vec![7u8; size]);
        let fixed: &'static [u8] = Vec::leak(vec![7u8; size]);
        // Built by the application for each response.
        respond_with("respond-owned", size, budget, || {
            BufferedBody::from(vec![7u8; size])
        });
        // Cached, shared by every response.
        respond_with("respond-shared", size, budget, || {
            BufferedBody::new([cached.clone()])
        });
        respond_with("respond-static", size, budget, || BufferedBody::from(fixed));
    }
}

// Write responses with bodies from `make`, each answering a request.
fn respond_with<B: ReadableBody>(case: &str, size: usize, budget: Duration, make: impl Fn() -> B) {
    // The filter may name a size too, as `respond-static/1024`.
    if !selected(&format!("{case}/{size}")) {
        return;
    }
    let count = ((64usize << 20) / size).clamp(1, 4096);
    let input = GET.repeat(count);
    let (mut units, mut total, mut writes, mut elapsed) = (0, 0, 0, Duration::ZERO);
    let mut sink = Sink::new();
    while elapsed < budget {
        sink.written = 0;
        sink.writes = 0;
        // Each response's body is built and dropped in the timed region, as
        // an application's would be.
        let start = Instant::now();
        block_on(async {
            let never = Cancellation::never();
            let mut requests = RequestReader::new(Memory(&input), Options::default()).unwrap();
            let mut writer = ResponseWriter::new(&mut sink);
            for _ in 0..count {
                let (_, exchange) = requests.read_request(&never).await.unwrap().unwrap();
                let mut response = Response::new(Status::OK, make());
                writer
                    .write_response(&exchange, &mut response, &never)
                    .await
                    .unwrap();
            }
        });
        elapsed += start.elapsed();
        assert!(sink.written >= count * size);
        units += count as u64;
        total += (count * size) as u64;
        writes += sink.writes as u64;
    }
    let seconds = elapsed.as_secs_f64();
    println!(
        "{{\"case\":\"{case}\",\"size\":{size},\"units\":{units},\"ns_per_unit\":{:.2},\"gib_per_second\":{:.3},\"writes_per_unit\":{:.2}}}",
        seconds * 1e9 / units as f64,
        total as f64 / seconds / (1u64 << 30) as f64,
        writes as f64 / units as f64,
    );
}

// A buffer of `read_size` that the harness keeps, from a pool when
// `BODIES_POOL` is set, which is read once, so that a buffer created for each
// request costs what it would without the harness.
pub fn kept_buffer(read_size: usize) -> BufferList {
    static POOLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let buffer = BufferList::with_read_size(read_size);
    match *POOLED.get_or_init(|| std::env::var_os("BODIES_POOL").is_some()) {
        true => buffer.with_provider(HeapBufferPool::new(64, read_size).expect("a pool")),
        false => buffer,
    }
}

fn channel(budget: Duration) {
    let bytes = 64u64 << 20;
    for piece in CHANNEL_PIECES {
        if !wanted(&format!("channel-{piece}/")) {
            continue;
        }
        let input = GET.to_vec();
        let mut sink = Sink::new();
        let mut buffer = kept_buffer(StreamBuffer::READ_SIZE);
        measure(&format!("channel-{piece}"), piece, budget, || {
            sink.written = 0;
            block_on(async {
                let never = Cancellation::never();
                let mut requests = RequestReader::new(Memory(&input), Options::default()).unwrap();
                let (_, exchange) = requests.read_request(&never).await.unwrap().unwrap();
                let (body, mut writer) = BodyReader::with_length(64 * 1024, 16, bytes);
                let mut response = Response::new(Status::OK, body);
                let mut output = ResponseWriter::new(&mut sink);
                let produce = async {
                    buffer.clear();
                    let mut written = 0;
                    while written < bytes {
                        // The producer fills its buffer as a read would.
                        let spare = buffer.spare_up_to(piece);
                        let n = spare.len().min(piece);
                        spare[..n].fill(7);
                        buffer.filled(n);
                        written += n as u64;
                        let end = (written == bytes).then(End::default);
                        writer.write(&mut buffer, end, &never).await.unwrap();
                    }
                };
                let consume = output.write_response(&exchange, &mut response, &never);
                let ((), written) = futures_lite::future::zip(produce, consume).await;
                written.unwrap();
            });
            assert!(sink.written as u64 >= bytes);
            (1, bytes)
        });
    }
}

fn main() {
    // Freed buffers would otherwise return memory to the system mid-measurement.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: mallopt only sets an allocator parameter, before any thread starts.
    unsafe {
        libc::mallopt(libc::M_TRIM_THRESHOLD, i32::MAX);
    }
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    let budget = Duration::from_secs_f64(seconds);
    if only_case().is_none() && std::env::var_os("BODIES_SAME_PROCESS").is_none() {
        run_each_in_a_process();
        return;
    }
    read(budget);
    forward(budget);
    small(budget);
    respond(budget);
    channel(budget);
}
