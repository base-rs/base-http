// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The echo benchmark's client, the same for every server: `CONNECTIONS`
//! connections, each sending one masked binary message of `SIZE` bytes and
//! waiting for its echo before the next, a closed loop, spread over
//! `THREADS` threads of tokio's current-thread runtime. Frames are made by
//! hand, masked once with a fixed key, so that the client costs the same
//! for every server, and every echo is compared with what was sent.
//!
//! `echo-load ADDRESS SIZE CONNECTIONS SECONDS [THREADS [WARMUP]]` prints
//! one JSON line: messages per second, and the median and 99th percentile
//! round trip in microseconds, measured after a warmup of one second by
//! default.
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];

// A client's masked binary frame of `payload`.
fn frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0x82];
    match payload.len() {
        length @ 0..=125 => frame.push(0x80 | length as u8),
        length @ 126..=65_535 => {
            frame.push(0x80 | 126);
            frame.extend((length as u16).to_be_bytes());
        }
        length => {
            frame.push(0x80 | 127);
            frame.extend((length as u64).to_be_bytes());
        }
    }
    frame.extend(KEY);
    frame.extend(
        payload
            .iter()
            .enumerate()
            .map(|(index, byte)| byte ^ KEY[index % 4]),
    );
    frame
}

async fn open(address: SocketAddr) -> std::io::Result<TcpStream> {
    let mut stream = TcpStream::connect(address).await?;
    stream.set_nodelay(true)?;
    stream
        .write_all(
            format!(
                "GET / HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
            )
            .as_bytes(),
        )
        .await?;
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    assert!(
        head.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    Ok(stream)
}

// Read one unmasked binary frame's payload into `payload`.
async fn receive(stream: &mut TcpStream, payload: &mut Vec<u8>) -> std::io::Result<()> {
    let mut header = [0; 2];
    stream.read_exact(&mut header).await?;
    assert_eq!(header[0], 0x82, "a final binary frame");
    let length = match header[1] {
        126 => {
            let mut length = [0; 2];
            stream.read_exact(&mut length).await?;
            usize::from(u16::from_be_bytes(length))
        }
        127 => {
            let mut length = [0; 8];
            stream.read_exact(&mut length).await?;
            u64::from_be_bytes(length) as usize
        }
        length => usize::from(length),
    };
    payload.resize(length, 0);
    stream.read_exact(payload).await?;
    Ok(())
}

struct Counts {
    messages: u64,
    latencies: Vec<u32>,
}

async fn connection(
    address: SocketAddr,
    size: usize,
    measuring: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> Counts {
    let payload: Vec<u8> = (0..size).map(|index| (index * 7) as u8).collect();
    let frame = frame(&payload);
    let mut stream = open(address).await.expect("a connection");
    let mut echo = Vec::with_capacity(size);
    let mut counts = Counts {
        messages: 0,
        latencies: Vec::new(),
    };
    while !stop.load(Ordering::Relaxed) {
        let start = Instant::now();
        stream.write_all(&frame).await.expect("a write");
        receive(&mut stream, &mut echo).await.expect("an echo");
        assert!(echo == payload, "the echo is what was sent");
        if measuring.load(Ordering::Relaxed) {
            counts.messages += 1;
            counts
                .latencies
                .push(start.elapsed().as_micros().min(u128::from(u32::MAX)) as u32);
        }
    }
    // Close, and wait for the server to end the connection.
    let _ = stream
        .write_all(&[0x88, 0x82, KEY[0], KEY[1], 0x03 ^ KEY[0], 0xe8 ^ KEY[1]])
        .await;
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut rest)).await;
    counts
}

fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let address: SocketAddr = arguments[0].parse().expect("an address");
    let size: usize = arguments[1].parse().expect("a size");
    let connections: usize = arguments[2].parse().expect("a connection count");
    let seconds: f64 = arguments[3].parse().expect("seconds");
    let threads: usize = arguments
        .get(4)
        .map_or(1, |threads| threads.parse().unwrap());
    let warmup: f64 = arguments
        .get(5)
        .map_or(1.0, |warmup| warmup.parse().unwrap());
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let workers: Vec<_> = (0..threads)
        .map(|thread| {
            let count = connections / threads + usize::from(thread < connections % threads);
            let measuring = Arc::clone(&measuring);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    let tasks: Vec<_> = (0..count)
                        .map(|_| {
                            tokio::spawn(connection(
                                address,
                                size,
                                Arc::clone(&measuring),
                                Arc::clone(&stop),
                            ))
                        })
                        .collect();
                    let mut all = Vec::new();
                    for task in tasks {
                        all.push(task.await.unwrap());
                    }
                    all
                })
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs_f64(warmup));
    measuring.store(true, Ordering::Relaxed);
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs_f64(seconds));
    measuring.store(false, Ordering::Relaxed);
    let elapsed = start.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let mut messages = 0;
    let mut latencies = Vec::new();
    for worker in workers {
        for counts in worker.join().unwrap() {
            messages += counts.messages;
            latencies.extend(counts.latencies);
        }
    }
    latencies.sort_unstable();
    let percentile = |fraction: f64| {
        latencies
            .get(
                ((latencies.len() as f64 * fraction) as usize)
                    .min(latencies.len().saturating_sub(1)),
            )
            .copied()
            .unwrap_or(0)
    };
    println!(
        "{{\"size\":{size},\"connections\":{connections},\"messages_per_second\":{:.0},\"p50_us\":{},\"p99_us\":{}}}",
        messages as f64 / elapsed,
        percentile(0.5),
        percentile(0.99)
    );
}
