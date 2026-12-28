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
//! slices are counted.
//!
//! Each case is measured at 8 places in the heap, each in a process of its
//! own with the case's full time, and so a run of every case takes 8 times
//! as long. It is measured so because where a connection's storage lies
//! moves a small send's time by more than most changes to the code do: a
//! 125-byte frame that crosses a page takes from a quarter to three quarters
//! longer, by processor. Where the heap puts it by default moves with what
//! is allocated before, as the program's path and environment are. With
//! `FANOUT_PREALLOC=n`, 64 KiB and n bytes are allocated and kept before the
//! connections are built, which puts the blocks then taken from the heap's
//! end n bytes further on than at 0, as a connection's buffer and a kept
//! message's payload are. The placements are n = 0, 512, … 3584, a page in
//! eighths, run from one that turns with the case. A small block taken from
//! those freed before, as a shared message's header-only buffer or an
//! assembled or built message's 16-byte payload is, and storage the
//! allocator maps on its own, as it does a 1 MiB buffer's, stay where they
//! are.
//!
//! A case's line gives the median over the placements, with the fastest and
//! the slowest, and each placement's time, pre-allocation, the page offset
//! at which its first connection's buffer puts a frame's first byte, after
//! the run, and that of the kept message's payload, null for `copy`, which
//! for messages of 1 KiB or less and for `direct` is where the payload is
//! copied from, as their frames hold a copy after the header; a buffer that
//! shrinks and grows again on every send, as a 64 KiB copy's does, may start
//! elsewhere between sends. Only the median compares across builds and
//! hosts, as a placement's page offsets move with them.
//! `FANOUT_PLACEMENTS=1` measures a case once, where the heap puts it, with
//! a `prealloc` of null, and `FANOUT_PREALLOC=n` measures it once at n. It
//! prints nanoseconds and allocations per message sent to one connection.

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
// Heap placements a case is measured at, unless `FANOUT_PLACEMENTS` says.
const PLACEMENTS: usize = 8;
const PAGE: usize = 4096;

fn main() {
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    assert!(seconds > 0.0, "a positive number of seconds per case");
    match std::env::var("FANOUT_CASE") {
        Ok(case) if std::env::var_os("FANOUT_PREALLOC").is_some() || placements() == 1 => {
            measure(&case, Duration::from_secs_f64(seconds))
        }
        Ok(case) => place(&case),
        Err(_) => {
            let filter = std::env::args().nth(2).unwrap_or_default();
            for mode in MODES {
                for size in SIZES {
                    for recipients in RECIPIENTS {
                        let case = format!("{mode}/{size}/{recipients}");
                        if !case.contains(&filter) || !fanout_via::supports(mode) {
                            continue;
                        }
                        // The seconds alone, not the filter, so that the
                        // case's heap is that of the case run by hand.
                        let status = child()
                            .args(std::env::args().skip(1).take(1))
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

// A process of this program, given the name this one was, as `env::args`
// allocates it before the connections are built, so that a child's
// placement is that of the same command run by hand.
fn child() -> std::process::Command {
    let mut command = std::process::Command::new(std::env::current_exe().expect("this program"));
    #[cfg(unix)]
    if let Some(name) = std::env::args_os().next() {
        std::os::unix::process::CommandExt::arg0(&mut command, name);
    }
    command
}

// The number of placements, `FANOUT_PLACEMENTS` or 8.
fn placements() -> usize {
    std::env::var("FANOUT_PLACEMENTS").map_or(PLACEMENTS, |placements| {
        placements
            .parse()
            .ok()
            .filter(|placements| (1..=PAGE / 16).contains(placements))
            .expect("FANOUT_PLACEMENTS, from 1 to 256")
    })
}

// Measure the case at each placement, each in a process of its own with the
// whole budget, and print one JSON line: the median, fastest and slowest
// time a send, the medians of the other measures, and each placement's.
fn place(case: &str) {
    let placements = placements();
    // The placements run from one that turns with the case, so that a drift
    // over a case's runs falls on a different placement from case to case.
    let start = case.bytes().map(usize::from).sum::<usize>() % placements;
    let mut lines = vec![String::new(); placements];
    for turn in 0..placements {
        let placement = (start + turn) % placements;
        lines[placement] = {
            let prealloc = placement * PAGE / placements / 16 * 16;
            let output = child()
                .args(std::env::args().skip(1))
                .env("FANOUT_PREALLOC", prealloc.to_string())
                .stderr(std::process::Stdio::inherit())
                .output()
                .expect("start a process for the placement");
            assert!(
                output.status.success(),
                "{case} at {prealloc} failed: {}",
                output.status
            );
            let line = String::from_utf8(output.stdout).expect("a JSON line");
            line.trim().to_owned()
        };
    }
    // A build that does not measure the mode prints nothing.
    if lines.iter().all(String::is_empty) {
        return;
    }
    let column = |name: &str| -> Vec<f64> { lines.iter().map(|line| field(line, name)).collect() };
    let median = |name: &str| median(column(name));
    let list = |name: &str, precision: usize| {
        column(name)
            .iter()
            .map(|value| format!("{value:.precision$}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    let times = column("ns_per_send");
    let first = &lines[0];
    let head = &first[..first.find(",\"sent\"").expect("a sent field")];
    println!(
        "{head},\"placements\":{placements},\"sent\":{},\"ns_per_send\":{:.2},\"ns_min\":{:.2},\"ns_max\":{:.2},\"gib_per_second\":{:.3},\"allocations_per_send\":{:.4},\"slices_per_write\":{:.3},\"most_slices\":{},\"spills_per_write\":{:.4},\"placement_ns\":[{}],\"prealloc\":[{}],\"frame_page_offset\":[{}],\"payload_page_offset\":[{}]}}",
        column("sent").iter().sum::<f64>(),
        median("ns_per_send"),
        times.iter().copied().fold(f64::INFINITY, f64::min),
        times.iter().copied().fold(0.0, f64::max),
        median("gib_per_second"),
        median("allocations_per_send"),
        median("slices_per_write"),
        column("most_slices").iter().copied().fold(0.0, f64::max),
        median("spills_per_write"),
        list("ns_per_send", 2),
        list("prealloc", 0),
        list("frame_page_offset", 0),
        lines
            .iter()
            .map(|line| raw(line, "payload_page_offset"))
            .collect::<Vec<_>>()
            .join(","),
    );
}

// A field of one of `measure`'s JSON lines, as written.
fn raw<'a>(line: &'a str, name: &str) -> &'a str {
    let key = format!("\"{name}\":");
    let start = line.find(&key).expect("the field") + key.len();
    let rest = &line[start..];
    &rest[..rest.find([',', '}']).expect("the field's end")]
}

// A number field of one of `measure`'s JSON lines.
fn field(line: &str, name: &str) -> f64 {
    raw(line, name).parse().expect("a number")
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len() % 2 == 1 {
        values[middle]
    } else {
        (values[middle - 1] + values[middle]) / 2.0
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
    let prealloc = std::env::var("FANOUT_PREALLOC").map_or("null".to_owned(), |bytes| {
        bytes.parse::<usize>().expect("bytes").to_string()
    });
    let (frame, kept) = connections.frame_addresses();
    let frame = frame % PAGE;
    let kept = kept.map_or("null".to_owned(), |address| (address % PAGE).to_string());
    let writes = fanout_http1::WRITES.load(Ordering::Relaxed);
    // A build whose connections ignore `FANOUT_VIA`, as `main.patch`'s does,
    // would be measured as gathered under another name.
    assert!(
        via == "gathered" || writes > 0,
        "this build does not send through {via}"
    );
    println!(
        "{{\"case\":\"{mode}\",\"size\":{size},\"recipients\":{recipients},\"write\":{write},\"via\":\"{via}\",\"sent\":{sent},\"ns_per_send\":{:.2},\"gib_per_second\":{:.3},\"allocations_per_send\":{:.4},\"slices_per_write\":{:.3},\"most_slices\":{},\"spills_per_write\":{:.4},\"prealloc\":{prealloc},\"frame_page_offset\":{frame},\"payload_page_offset\":{kept}}}",
        seconds * 1e9 / sent as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
        allocations as f64 / sent as f64,
        fanout_http1::SLICES.load(Ordering::Relaxed) as f64 / writes.max(1) as f64,
        fanout_http1::MOST_SLICES.load(Ordering::Relaxed),
        fanout_http1::SPILLS.load(Ordering::Relaxed) as f64 / writes.max(1) as f64,
    );
}
