// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! `fanout` measures sending one message to many connections, as a server
//! broadcasting what one client sent does: for each message, every
//! connection's encoder writes the frame into that connection's buffer,
//! which is then gathered for one vectored write, as a body writer sends it,
//! and cleared.
//!
//! - **shared**: the message is owned, as `Message::into_owned` keeps it,
//!   and each connection is given its payload without a copy, after a
//!   header of its own, with `session::write_message`.
//! - **assembled**: as **shared**, for a message the server received in
//!   four fragments with nothing before them in its input, which the
//!   decoder gathers at its front.
//! - **built**: as **shared**, for a message the server made itself, from
//!   its own bytes, kept with `Message::into_owned`, as a broadcast is.
//! - **adopted**: as **built**, for one made from a vector the server owns
//!   with `OwnedMessage::binary`, which adopts it without a copy.
//! - **direct**: each connection encodes a header and copies the owned
//!   message's payload, read from it, into its buffer, as an application
//!   would without `write_message`, which it costs no less than.
//! - **copy**: each connection encodes a header and copies the payload into
//!   its buffer, as an application does with `main`'s encoder, which writes
//!   headers only; [`main.patch`](../main.patch) builds this case alone
//!   against `main`, into a vector for each connection.
//!
//! `FANOUT_CASE=mode/size/recipients` names one case; without it, every case
//! runs, each in a process of its own. With `FANOUT_WRITE=1`, each
//! connection's frame is written to `/dev/null` with `writev`, so that the
//! kernel's part is measured too. With `FANOUT_VIA=http1` or
//! `http1-chunked`, each connection's frame is sent through base-http1's
//! body writer instead, with fixed or chunked framing, and the writes'
//! slices are counted. With `FANOUT_SHIFT=n`, n bytes of the heap are taken
//! before the connections' storage, so that a case is measured with its
//! buffers elsewhere in memory. It prints nanoseconds and allocations per
//! message sent to one connection.

mod fanout_http1;
mod fanout_via;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use fanout_via::Connections;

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

const MODES: [&str; 6] = ["shared", "assembled", "built", "adopted", "direct", "copy"];
// 2049 and 2050 bytes, either side of where #130 stopped sending an
// assembled message whole in a block of its own.
const SIZES: [usize; 8] = [16, 125, 1024, 2049, 2050, 16384, 65536, 1048576];
const RECIPIENTS: [usize; 3] = [1, 16, 256];

fn main() {
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    match std::env::var("FANOUT_CASE") {
        Ok(case) => measure(&case, Duration::from_secs_f64(seconds)),
        Err(_) => {
            let filter = std::env::args().nth(2).unwrap_or_default();
            let program = std::env::current_exe().expect("this program");
            for mode in MODES {
                for size in SIZES {
                    for recipients in RECIPIENTS {
                        let case = format!("{mode}/{size}/{recipients}");
                        if !case.contains(&filter) || !fanout_via::supports(mode) {
                            continue;
                        }
                        let status = std::process::Command::new(&program)
                            .args(std::env::args().skip(1))
                            .env("FANOUT_CASE", &case)
                            .status()
                            .expect("start a process for the case");
                        assert!(status.success(), "{case} failed: {status}");
                    }
                }
            }
        }
    }
}

// Send messages of the case to its connections until `budget` passes, and
// print one JSON line.
fn measure(case: &str, budget: Duration) {
    let mut parts = case.split('/');
    let mode = parts.next().expect("a mode");
    let size: usize = parts
        .next()
        .and_then(|size| size.parse().ok())
        .expect("a size");
    let recipients: usize = parts
        .next()
        .and_then(|recipients| recipients.parse().ok())
        .expect("a number of recipients");
    if !fanout_via::supports(mode) {
        return;
    }
    let write = std::env::var("FANOUT_WRITE").as_deref() == Ok("1");
    let payload: Vec<u8> = (0..size).map(|index| index as u8).collect();
    let mut connections = Connections::new(recipients, write);
    // Enough messages a round for about 64 MiB sent, and at least one.
    let rounds = ((64usize << 20) / (size * recipients)).max(1);
    let (mut sent, mut bytes, mut elapsed, mut allocations) = (0u64, 0u64, Duration::ZERO, 0);
    while elapsed < budget {
        let before = ALLOCATIONS.load(Ordering::Relaxed);
        let start = Instant::now();
        for _ in 0..rounds {
            bytes += connections.send(mode, &payload) as u64;
        }
        elapsed += start.elapsed();
        allocations += ALLOCATIONS.load(Ordering::Relaxed) - before;
        sent += (rounds * recipients) as u64;
    }
    let seconds = elapsed.as_secs_f64();
    let via = fanout_http1::via();
    let writes = fanout_http1::WRITES.load(Ordering::Relaxed);
    // A build whose connections ignore `FANOUT_VIA`, as `main.patch`'s does,
    // would be measured as gathered under another name.
    assert!(
        via == "gathered" || writes > 0,
        "this build does not send through {via}"
    );
    println!(
        "{{\"case\":\"{mode}\",\"size\":{size},\"recipients\":{recipients},\"write\":{write},\"via\":\"{via}\",\"sent\":{sent},\"ns_per_send\":{:.2},\"gib_per_second\":{:.3},\"allocations_per_send\":{:.4},\"slices_per_write\":{:.3},\"most_slices\":{},\"spills_per_write\":{:.4}}}",
        seconds * 1e9 / sent as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
        allocations as f64 / sent as f64,
        fanout_http1::SLICES.load(Ordering::Relaxed) as f64 / writes.max(1) as f64,
        fanout_http1::MOST_SLICES.load(Ordering::Relaxed),
        fanout_http1::SPILLS.load(Ordering::Relaxed) as f64 / writes.max(1) as f64,
    );
}
