// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket session's reading, as the decoder's fourth step changes it: a
//! server reads a client's masked frames from an upgraded HTTP/1
//! connection's input body, from memory, into the decoder, as
//! [`via`](via.rs) does with this build's decoder. Each round answers an
//! upgrade request with 101 and reads 32 MiB of frames, messages of 16 bytes
//! to 1 MiB, in cases:
//!
//! - `binary`: binary messages in one frame each, read borrowed.
//! - `binary-kept`: the same, each kept beyond the next read, as an
//!   application that queues or forwards it does, and dropped then.
//! - `text` and `text-unchecked`: text of ASCII, with the decoder checking it
//!   and not; `text-mixed` and `text-mixed-unchecked`: text of which about
//!   half the characters take two or three bytes.
//! - `fragmented`: binary messages in four frames each.
//! - `text-kept` and `fragmented-text`: ASCII text kept as `binary-kept` keeps
//!   binary, and in four frames each.
//!
//! Input comes at most 256 KiB per read, as a socket's receive buffer would
//! hold it, or at most `SESSION_READ_LIMIT` bytes, as a slower peer's would
//! arrive, and the body is read 16 KiB and 16 bytes at a time, the session's
//! default, or more where the decoder offers a large frame room. Each case
//! prints one JSON line with nanoseconds and allocations per message and GiB
//! per second of payload. Run it pinned to one CPU:
//! `taskset -c 3 target/release/session [SECONDS [FILTER]]`, where the filter
//! selects cases by a part of their name and size, such as `text/1024`. Each
//! case runs in a process of its own, as the bodies benchmark's do;
//! `SESSION_CASE` names the one case a process measures. With
//! `SESSION_DECODER=floor`, it measures [`floor`](floor.rs) instead: the
//! least work any decoder must do on the same input, over a plain buffer,
//! against which this build's session is compared.

mod floor;
mod via;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    io,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{Protocol, Response, Status};
use base_http_websocket::wire::{Encoder, MessageKind, Role, apply_mask};
use base_http1::{Options, RequestReader, ResponseWriter};
use base_scheduler::{Cancellation, OperationResult};
use futures_lite::future::block_on;
use via::Session;

// Allocations, counted for each message.
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards to the system allocator, counting.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the caller's layout, as `GlobalAlloc::alloc` requires.
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the caller's block, as `GlobalAlloc::realloc` requires.
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller's block, as `GlobalAlloc::dealloc` requires.
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

// The most a transport read returns, as a socket's receive buffer holds.
const STEP: usize = 256 * 1024;
const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
const SIZES: [usize; 6] = [16, 125, 1024, 16 * 1024, 64 * 1024, 1 << 20];
const KINDS: [&str; 9] = [
    "binary",
    "binary-kept",
    "text",
    "text-unchecked",
    "text-mixed",
    "text-mixed-unchecked",
    "fragmented",
    "text-kept",
    "fragmented-text",
];
const UPGRADE: &[u8] = b"GET /chat HTTP/1.1\r\nHost: example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

// The most a read returns: `STEP`, or `SESSION_READ_LIMIT`.
fn read_limit() -> usize {
    std::env::var("SESSION_READ_LIMIT")
        .ok()
        .map_or(STEP, |limit| limit.parse().expect("a read limit"))
}

// Input read from memory, at most `read_limit()` bytes per read.
struct Memory<'a>(&'a [u8]);

impl ReadableStream for Memory<'_> {
    async fn read_into(&mut self, buffer: &mut [u8], _: &Cancellation) -> OperationResult<usize> {
        Ok(self.try_read_into(buffer)?)
    }

    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        let n = self
            .0
            .len()
            .min(buffer.len())
            .min(*LIMIT.get_or_init(read_limit));
        buffer[..n].copy_from_slice(&self.0[..n]);
        self.0 = &self.0[n..];
        Ok(n)
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Output discarded: the only response is the 101.
struct Discard;

impl WritableStream for Discard {
    async fn write(&mut self, bytes: &[u8], _: &Cancellation) -> OperationResult<usize> {
        Ok(bytes.len())
    }

    async fn write_vectored(
        &mut self,
        slices: &[io::IoSlice<'_>],
        _: &Cancellation,
    ) -> OperationResult<usize> {
        Ok(slices.iter().map(|slice| slice.len()).sum())
    }

    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// A message's payload of `size` bytes: binary, ASCII text, or text of which
// about half the characters take more than a byte.
fn payload(kind: &str, size: usize) -> (MessageKind, Vec<u8>) {
    if kind.starts_with("text-mixed") {
        let pattern = "a é b € c ü d ∑ ".as_bytes();
        let mut text: Vec<u8> = pattern.iter().copied().cycle().take(size).collect();
        // End on a whole character, padding with ASCII.
        while std::str::from_utf8(&text).is_err() {
            text.pop();
        }
        text.resize(size, b'.');
        (MessageKind::Text, text)
    } else if kind.starts_with("text") || kind == "fragmented-text" {
        let pattern = br#"{"type":"update","id":12345,"value":"abcdefgh"},"#;
        let text = pattern.iter().copied().cycle().take(size).collect();
        (MessageKind::Text, text)
    } else {
        (MessageKind::Binary, (0..size).map(|i| i as u8).collect())
    }
}

// A message of `kind` as a client sends it: masked, in four frames when
// fragmented.
fn message(kind: &str, size: usize) -> Vec<u8> {
    let (message_kind, payload) = payload(kind, size);
    let fragments = if kind.starts_with("fragmented") { 4 } else { 1 };
    let mut encoder = Encoder::new(Role::Client);
    let mut wire = Vec::new();
    let pieces: Vec<&[u8]> = payload.chunks(size.div_ceil(fragments)).collect();
    for (index, piece) in pieces.iter().enumerate() {
        let last = index + 1 == pieces.len();
        let header = encoder.data(message_kind, last, piece.len(), Some(KEY));
        wire.extend(header.as_ref());
        let start = wire.len();
        wire.extend(*piece);
        apply_mask(&mut wire[start..], KEY, 0);
    }
    wire
}

// Every case, as its name and size, in the order they run.
fn cases() -> Vec<String> {
    let mut cases = Vec::new();
    for kind in KINDS {
        for size in SIZES {
            cases.push(format!("{kind}/{size}"));
        }
    }
    cases
}

// Measure every selected case, each in a process of its own, this program
// started with the same arguments for it.
fn run_each_in_a_process() {
    let filter = std::env::args().nth(2).unwrap_or_default();
    let program = std::env::current_exe().expect("this program");
    for case in cases().into_iter().filter(|case| case.contains(&filter)) {
        let status = std::process::Command::new(&program)
            .args(std::env::args().skip(1))
            .env("SESSION_CASE", &case)
            .status()
            .expect("start a process for the case");
        assert!(status.success(), "{case} failed: {status}");
    }
}

// Read rounds of the case's input until `budget` passes, and print one JSON
// line.
fn measure(case: &str, budget: Duration) {
    let (kind, size) = case.split_once('/').expect("kind/size");
    let size: usize = size.parse().expect("a size");
    let validate = !kind.ends_with("-unchecked");
    if !validate && !via::UNCHECKED {
        // This build's decoder always checks text.
        return;
    }
    let keep = kind.ends_with("-kept");
    let one = message(kind, size);
    let count = (32usize << 20).div_ceil(one.len());
    let mut input = UPGRADE.to_vec();
    input.extend(one.repeat(count));
    let mut session = Session::new(64 << 20, validate);
    let mut floor = floor::Floor::new(64 << 20, validate).with_read_limit(read_limit());
    let measure_floor = std::env::var("SESSION_DECODER").as_deref() == Ok("floor");
    let (mut messages, mut bytes, mut elapsed) = (0u64, 0u64, Duration::ZERO);
    let mut allocations = 0;
    while elapsed < budget {
        let before = ALLOCATIONS.load(Ordering::Relaxed);
        let start = Instant::now();
        let (read, payload) = if measure_floor {
            floor
                .drain(&input[UPGRADE.len()..], keep, |_| {})
                .expect("valid input")
        } else {
            block_on(async {
                let never = Cancellation::never();
                let mut requests = RequestReader::new(Memory(&input), Options::default()).unwrap();
                let (mut request, exchange) = requests.read_request(&never).await.unwrap().unwrap();
                let mut response = Response::empty(Status::SWITCHING_PROTOCOLS);
                response.protocol = Some(Protocol::new("websocket").unwrap());
                let mut writer = ResponseWriter::new(Discard);
                writer
                    .write_response(&exchange, &mut response, &never)
                    .await
                    .unwrap();
                session.drain(&mut request.body, keep).await
            })
        };
        elapsed += start.elapsed();
        allocations += ALLOCATIONS.load(Ordering::Relaxed) - before;
        assert_eq!(read, count as u64, "{case} read every message");
        assert_eq!(payload, (count * size) as u64);
        messages += read;
        bytes += payload;
    }
    let seconds = elapsed.as_secs_f64();
    println!(
        "{{\"case\":\"{kind}\",\"size\":{size},\"messages\":{messages},\"ns_per_message\":{:.2},\"gib_per_second\":{:.3},\"allocations_per_message\":{:.4}}}",
        seconds * 1e9 / messages as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
        allocations as f64 / messages as f64,
    );
}

fn main() {
    // The allocator keeps glibc's defaults, as an application's would: its
    // mmap threshold rises once it frees a large block, so later ones come
    // from the heap.
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    match std::env::var("SESSION_CASE") {
        Ok(case) => measure(&case, Duration::from_secs_f64(seconds)),
        Err(_) => run_each_in_a_process(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The floor delivers every message of every case, as the input carries
    // them, and so does this build's session.
    #[test]
    fn the_floor_and_the_session_read_every_message() {
        for kind in KINDS {
            for size in [16, 1024, 70_000] {
                let validate = !kind.ends_with("-unchecked");
                let keep = kind.ends_with("-kept");
                let one = message(kind, size);
                let count = 5;
                let wire = one.repeat(count);
                let (_, expected) = payload(kind, size);
                let mut seen = Vec::new();
                let mut floor = floor::Floor::new(64 << 20, validate);
                let read = floor
                    .drain(&wire, keep, |message| seen.push(message.to_vec()))
                    .unwrap();
                assert_eq!(read, (count as u64, (count * size) as u64), "{kind}/{size}");
                assert!(
                    seen.iter().all(|message| *message == expected),
                    "{kind}/{size}"
                );
                if validate || via::UNCHECKED {
                    let mut input = UPGRADE.to_vec();
                    input.extend(&wire);
                    let mut session = Session::new(64 << 20, validate);
                    let read = block_on(async {
                        let never = Cancellation::never();
                        let mut requests =
                            RequestReader::new(Memory(&input), Options::default()).unwrap();
                        let (mut request, exchange) =
                            requests.read_request(&never).await.unwrap().unwrap();
                        let mut response = Response::empty(Status::SWITCHING_PROTOCOLS);
                        response.protocol = Some(Protocol::new("websocket").unwrap());
                        let mut writer = ResponseWriter::new(Discard);
                        writer
                            .write_response(&exchange, &mut response, &never)
                            .await
                            .unwrap();
                        session.drain(&mut request.body, keep).await
                    });
                    assert_eq!(read, (count as u64, (count * size) as u64), "{kind}/{size}");
                }
            }
        }
    }

    // The floor checks what the decoder checks.
    #[test]
    fn the_floor_fails_what_the_decoder_fails() {
        let mut invalid = message("text", 64);
        // A byte that cannot be UTF-8, masked as the client masks it.
        let at = invalid.len() - 10;
        invalid[at] ^= 0xff ^ b'"';
        let unmasked = [0x82, 0x01, 0x00];
        let fragmented_invalid = message("fragmented-text", 4096);
        let mut fragmented_invalid = fragmented_invalid.clone();
        let at = fragmented_invalid.len() - 1;
        fragmented_invalid[at] ^= 0x80;
        for (wire, failure) in [
            (&invalid[..], floor::Failure::InvalidText),
            (&unmasked[..], floor::Failure::Protocol),
            (&fragmented_invalid[..], floor::Failure::InvalidText),
        ] {
            let mut floor = floor::Floor::new(64 << 20, true);
            assert_eq!(floor.drain(wire, false, |_| {}), Err(failure));
        }
        let mut floor = floor::Floor::new(10, true);
        assert_eq!(
            floor.drain(&message("binary", 64), false, |_| {}),
            Err(floor::Failure::TooBig)
        );
    }
}
