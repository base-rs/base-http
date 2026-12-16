// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `wire` codec's microbenchmark: decoding throughput per frame size,
//! masked and not, read as pieces and as messages, given owned chunks, which
//! the decoder's input adopts when nothing is unread and copies otherwise;
//! decoding masked messages as a server, against tungstenite and
//! fastwebsockets, each reading its input from a stream, which copies it once,
//! as Base reads into its input; encoding headers; and unmasking against
//! fastwebsockets' and a byte-at-a-time loop.
//!
//! Each case prints one JSON line. Run it pinned to one CPU:
//! `taskset -c 3 target/release/codec [SECONDS_PER_CASE [FILTER]]`, where
//! the filter selects cases by a part of their name, size and masking, as
//! `"decode-message 64 masked"`.
use std::{
    hint::black_box,
    io::{self, Read, Write},
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use base_http_websocket::wire::{Decoder, Encoder, Event, Message, MessageKind, Role, apply_mask};

const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
// A transport read, as the chunks a session receives.
const CHUNK: usize = 64 * 1024;
const SIZES: [usize; 8] = [2, 16, 64, 125, 1024, 4096, 65536, 1 << 20];

// One frame as a client (masked) or a server sends it.
fn frame(size: usize, masked: bool) -> Vec<u8> {
    let mut encoder = Encoder::new(if masked { Role::Client } else { Role::Server });
    let payload: Vec<u8> = (0..size).map(|index| index as u8).collect();
    let header = encoder.data(MessageKind::Binary, true, size, masked.then_some(KEY));
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend(payload);
    if masked {
        apply_mask(&mut frame[start..], KEY, 0);
    }
    frame
}

// Enough frames, cut into transport-sized chunks, that a round takes a while.
fn chunks(frame: &[u8], bytes: usize) -> Vec<Vec<u8>> {
    let count = bytes.div_ceil(frame.len());
    let stream: Vec<u8> = frame.repeat(count);
    stream.chunks(CHUNK).map(<[u8]>::to_vec).collect()
}

// Run a case only when its name, size and masking contain the filter, as
// `decode-message 64 masked`.
fn selected(case: &str, size: usize, masked: bool) -> bool {
    let filter = std::env::args().nth(2).unwrap_or_default();
    let masking = if masked { "masked" } else { "unmasked" };
    format!("{case} {size} {masking}").contains(&filter)
}

fn report(case: &str, size: usize, masked: bool, frames: u64, bytes: u64, elapsed: Duration) {
    let seconds = elapsed.as_secs_f64();
    println!(
        "{{\"case\":\"{case}\",\"size\":{size},\"masked\":{masked},\"ns_per_frame\":{:.2},\"gib_per_second\":{:.3}}}",
        seconds * 1e9 / frames as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
    );
}

// Decode rounds of `input` until `budget` passes, by pieces or by messages.
fn decode(size: usize, masked: bool, by_message: bool, budget: Duration) {
    let case = if by_message {
        "decode-message"
    } else {
        "decode-event"
    };
    if !selected(case, size, masked) {
        return;
    }
    let frame = frame(size, masked);
    let input = chunks(&frame, 32 << 20);
    let role = if masked { Role::Server } else { Role::Client };
    let (mut frames, mut bytes, mut elapsed) = (0u64, 0u64, Duration::ZERO);
    while elapsed < budget {
        // Copying the input is not timed: a transport gives fresh chunks.
        let round = input.clone();
        let mut decoder = Decoder::new(role);
        let start = Instant::now();
        for chunk in round {
            // Owned, as a transport gives chunks: adopted when nothing is
            // unread, and copied after unread input otherwise.
            decoder.input().adopt(chunk);
            if by_message {
                while let Some(message) = decoder.next_message().unwrap() {
                    if let Message::Binary(payload) = message {
                        black_box(payload);
                        frames += 1;
                    }
                }
            } else {
                while let Some(event) = decoder.next_event().unwrap() {
                    if let Event::Data(data) = event {
                        black_box(data.payload);
                        frames += u64::from(data.frame_end);
                    }
                }
            }
        }
        elapsed += start.elapsed();
        bytes += (input.len() * CHUNK) as u64;
    }
    report(case, size, masked, frames, bytes, elapsed);
}

// Input read from memory, for the decoders that read from a stream: each
// read copies, as a socket's would. What they write is discarded.
struct Memory<'a>(&'a [u8]);

impl Read for Memory<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.0.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.0.read(buffer)
    }
}

impl Write for Memory<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Never pending: at the end it reports the end of input, which ends the loop.
impl tokio::io::AsyncRead for Memory<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let length = self.0.len().min(buffer.remaining());
        buffer.put_slice(&self.0[..length]);
        self.0 = &self.0[length..];
        Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncWrite for Memory<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

// Decode masked messages as a server, the whole input each round, with each
// implementation, counting the messages to check that they agree.
fn compare(size: usize, budget: Duration) {
    let frame = frame(size, true);
    let input = frame.repeat((32usize << 20).div_ceil(frame.len()));
    let count = (input.len() / frame.len()) as u64;
    type Decode<'a> = &'a dyn Fn(&[u8]) -> u64;
    let implementations: [(&str, Decode); 4] = [
        ("compare-base", &|input| {
            // Read into the decoder's input, a chunk at a time, as a session
            // reads its body: each read copies, as a socket's would, and the
            // input offers a large frame room for more of it.
            let mut decoder = Decoder::new(Role::Server).with_read_size(CHUNK);
            let mut messages = 0;
            let mut rest = input;
            while !rest.is_empty() {
                let mut buffer = decoder.input();
                let spare = buffer.spare_up_to(rest.len());
                let n = spare.len();
                spare.copy_from_slice(&rest[..n]);
                buffer.filled(n);
                rest = &rest[n..];
                while let Some(message) = decoder.next_message().unwrap() {
                    black_box(message);
                    messages += 1;
                }
            }
            messages
        }),
        ("compare-base-extend", &|input| {
            // Each chunk borrowed, copied after the unread input.
            let mut decoder = Decoder::new(Role::Server);
            let mut messages = 0;
            for chunk in input.chunks(CHUNK) {
                decoder.input().extend(chunk);
                while let Some(message) = decoder.next_message().unwrap() {
                    black_box(message);
                    messages += 1;
                }
            }
            messages
        }),
        ("compare-tungstenite", &|input| {
            let config = tungstenite::protocol::WebSocketConfig::default()
                .max_message_size(Some(64 << 20))
                .max_frame_size(Some(64 << 20));
            let mut socket = tungstenite::WebSocket::from_raw_socket(
                Memory(input),
                tungstenite::protocol::Role::Server,
                Some(config),
            );
            let mut messages = 0;
            while let Ok(message) = socket.read() {
                black_box(message);
                messages += 1;
            }
            messages
        }),
        ("compare-fastwebsockets", &|input| {
            let mut socket = fastwebsockets::WebSocket::after_handshake(
                Memory(input),
                fastwebsockets::Role::Server,
            );
            socket.set_max_message_size(64 << 20);
            futures_lite::future::block_on(async {
                let mut messages = 0;
                while let Ok(frame) = socket.read_frame().await {
                    black_box(frame.payload);
                    messages += 1;
                }
                messages
            })
        }),
    ];
    for (case, decode) in implementations {
        if !selected(case, size, true) {
            continue;
        }
        let (mut frames, mut elapsed) = (0u64, Duration::ZERO);
        while elapsed < budget {
            let start = Instant::now();
            let messages = decode(&input);
            elapsed += start.elapsed();
            assert_eq!(messages, count, "{case} read every message");
            frames += messages;
        }
        let bytes = frames * frame.len() as u64;
        report(case, size, true, frames, bytes, elapsed);
    }
}

fn encode(budget: Duration) {
    if !selected("encode-header", 0, true) {
        return;
    }
    let mut encoder = Encoder::new(Role::Client);
    let (mut frames, mut elapsed) = (0u64, Duration::ZERO);
    while elapsed < budget {
        let start = Instant::now();
        for size in 0..100_000usize {
            black_box(encoder.data(MessageKind::Binary, true, black_box(size), Some(KEY)));
        }
        elapsed += start.elapsed();
        frames += 100_000;
    }
    report("encode-header", 0, true, frames, 0, elapsed);
}

fn unmask(size: usize, budget: Duration) {
    let mut buffer = vec![0u8; size];
    let byte_loop = |buffer: &mut [u8]| {
        for (index, byte) in buffer.iter_mut().enumerate() {
            *byte ^= KEY[index % 4];
        }
    };
    type Unmask<'a> = &'a dyn Fn(&mut [u8]);
    let cases: [(&str, Unmask); 3] = [
        ("unmask-base", &|buffer| apply_mask(buffer, KEY, 0)),
        ("unmask-fastwebsockets", &|buffer| {
            fastwebsockets::unmask(buffer, KEY)
        }),
        ("unmask-byte-loop", &byte_loop),
    ];
    for (case, unmask) in cases {
        if !selected(case, size, true) {
            continue;
        }
        let (mut rounds, mut elapsed) = (0u64, Duration::ZERO);
        while elapsed < budget {
            let start = Instant::now();
            for _ in 0..1000 {
                unmask(black_box(&mut buffer));
            }
            elapsed += start.elapsed();
            rounds += 1000;
        }
        report(case, size, true, rounds, rounds * size as u64, elapsed);
    }
}

fn main() {
    // Decoding frees each chunk as the next is given, inside the timed
    // region. glibc returns memory to the system when the top of its heap is
    // free beyond a threshold, which made a case run alone 40 times slower
    // than within a full run; never trimming makes freeing a chunk cost the
    // same in both.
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
    for size in SIZES {
        for masked in [true, false] {
            for by_message in [false, true] {
                decode(size, masked, by_message, budget);
            }
        }
    }
    for size in [2, 64, 125, 1024, 4096, 65536, 1 << 20] {
        compare(size, budget);
    }
    encode(budget);
    for size in [64, 4096, 65536] {
        unmask(size, budget);
    }
}
