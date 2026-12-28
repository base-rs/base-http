// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! `send` measures a client session's sending, which copies each payload
//! into the output's buffer and masks the copy in place, as RFC 6455 §5.3
//! requires of a client: binary messages of 125 bytes, the most a frame's header holds in
//! one byte, 16 KiB and 1 MiB, borrowed, each sent whole to an output that
//! takes whatever it is given at once.
//!
//! - **unsplit**: with the session's `send`.
//! - **duplex**: with a duplex run's sender, which queues each frame for the
//!   run to write.
//!
//! `SEND_CASE=mode/size` names one case; without it, every case runs, each
//! in a process of its own. Each prints one JSON line with nanoseconds per
//! message and GiB per second of payload. With `SEND_MESSAGES=n`, a case
//! sends exactly `n` messages instead of running for the given seconds, so
//! that two counts of a profiler's, such as `perf stat -e instructions:u`,
//! give the cost of the messages between them.

use std::{
    future::pending,
    time::{Duration, Instant},
};

use base_http::body::{BufferList, End, Read, ReadableBody, WritableBody};
use base_http_websocket::{Options, WebSocket, wire::Message, wire::Role};
use base_scheduler::Cancellation;
use base_scheduler_native::NativeScheduler;
use futures_lite::future::block_on;

const MODES: [&str; 2] = ["unsplit", "duplex"];
const SIZES: [usize; 3] = [125, 16 * 1024, 1024 * 1024];

// An input that never yields, as a peer that sends nothing.
struct Silent;

impl ReadableBody for Silent {
    type Error = std::io::Error;

    fn close(&mut self, _: Option<std::io::Error>) {}

    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> std::io::Result<Read> {
        pending().await
    }
}

// An output that takes whatever it is given at once.
struct Sink;

impl WritableBody for Sink {
    type Error = std::io::Error;

    async fn write(
        &mut self,
        buffer: &mut BufferList,
        _: Option<End>,
        _: &Cancellation,
    ) -> std::io::Result<()> {
        std::hint::black_box(buffer.len());
        buffer.clear();
        Ok(())
    }

    async fn flush(&mut self, _: &Cancellation) -> std::io::Result<()> {
        Ok(())
    }

    fn close_write(&mut self, _: Option<std::io::Error>) {}

    fn abort(&mut self) {}
}

fn main() {
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    match std::env::var("SEND_CASE") {
        Ok(case) => measure(&case, Duration::from_secs_f64(seconds)),
        Err(_) => {
            let filter = std::env::args().nth(2).unwrap_or_default();
            let program = std::env::current_exe().expect("this program");
            for mode in MODES {
                for size in SIZES {
                    let case = format!("{mode}/{size}");
                    if !case.contains(&filter) {
                        continue;
                    }
                    let status = std::process::Command::new(&program)
                        .args(std::env::args().skip(1))
                        .env("SEND_CASE", &case)
                        .status()
                        .expect("start a process for the case");
                    assert!(status.success(), "{case} failed: {status}");
                }
            }
        }
    }
}

// Whether to send another message, the `sent`th: until `budget` passes, or
// `SEND_MESSAGES` messages.
struct Rounds {
    started: Instant,
    budget: Duration,
    messages: Option<u64>,
}

impl Rounds {
    fn more(&self, sent: u64) -> bool {
        match self.messages {
            Some(messages) => sent < messages,
            // Read the clock every 64 messages.
            None => !sent.is_multiple_of(64) || self.started.elapsed() < self.budget,
        }
    }
}

// Send messages of the case until its rounds end, and print one JSON line.
fn measure(case: &str, budget: Duration) {
    let (mode, size) = case.split_once('/').expect("mode/size");
    let size: usize = size.parse().expect("a size");
    let payload: Vec<u8> = (0..size).map(|index| index as u8).collect();
    let message = Message::Binary((&payload[..]).into());
    let scheduler = NativeScheduler::new().expect("a scheduler");
    let never = Cancellation::never();
    let mut websocket = WebSocket::new(Role::Client, Silent, Sink, &scheduler, Options::default());
    let messages = std::env::var("SEND_MESSAGES")
        .ok()
        .map(|messages| messages.parse().expect("a count of messages"));
    // Warm the session's buffers up before timing.
    let warm = Rounds {
        started: Instant::now(),
        budget: Duration::ZERO,
        messages: Some(64),
    };
    let warmed = run(mode, &mut websocket, &message, &warm, &never);
    let rounds = Rounds {
        started: Instant::now(),
        budget,
        messages,
    };
    let sent = run(mode, &mut websocket, &message, &rounds, &never);
    let elapsed = rounds.started.elapsed();
    let nanoseconds = elapsed.as_nanos() as f64 / sent as f64;
    let gib = (sent as f64 * size as f64) / elapsed.as_secs_f64() / (1u64 << 30) as f64;
    println!(
        "{{\"case\":\"{case}\",\"messages\":{sent},\"warm\":{warmed},\"ns_per_message\":{nanoseconds:.1},\"gib_per_second\":{gib:.3}}}"
    );
}

// Send `message` while `rounds` asks for more, returning how many were sent.
fn run(
    mode: &str,
    websocket: &mut WebSocket<'_, Silent, Sink, NativeScheduler>,
    message: &Message<'_>,
    rounds: &Rounds,
    never: &Cancellation,
) -> u64 {
    block_on(async {
        match mode {
            "unsplit" => {
                let mut sent = 0;
                while rounds.more(sent) {
                    websocket.send(message, never).await.expect("sent");
                    sent += 1;
                }
                sent
            }
            "duplex" => websocket
                .duplex(
                    async |_, sender| {
                        let mut sent = 0;
                        while rounds.more(sent) {
                            sender.send(message, never).await?;
                            sent += 1;
                        }
                        Ok(sent)
                    },
                    never,
                )
                .await
                .expect("sent"),
            _ => panic!("unknown mode {mode}"),
        }
    })
}
