// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Responses of many shapes, written through short transfers and decoded from
//! the wire: each body arrives whole with its trailers and nothing after it,
//! and everything a body's reads added is on the wire before a read that may
//! wait. Adapted from an independent review's checker.

use crate::support::exchange;
use base_endpoint::stream::WritableStream;
use base_http::{
    Fields, Response, Status,
    body::{BufferList, Read, ReadableBody, SharedBuffer},
};
use base_http1::ResponseWriter;
use base_scheduler::{Cancellation, Cancelled, OperationResult};
use futures_lite::future::block_on;
use std::{
    collections::VecDeque,
    io,
    sync::{Arc, Mutex},
};

const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
const GET_10: &[u8] = b"GET / HTTP/1.0\r\nHost: x\r\n\r\n";
const HEAD: &[u8] = b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n";
const K: usize = 16 * 1024;

// Takes at most `step` bytes a transfer.
struct Short {
    bytes: Arc<Mutex<Vec<u8>>>,
    step: usize,
}

impl WritableStream for Short {
    async fn write(&mut self, bytes: &[u8], _: &Cancellation) -> OperationResult<usize> {
        let n = bytes.len().min(self.step);
        self.bytes.lock().unwrap().extend_from_slice(&bytes[..n]);
        Ok(n)
    }
    async fn write_vectored(
        &mut self,
        slices: &[io::IoSlice<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        // Only the bytes one transfer takes, so that short transfers of large
        // batches stay linear.
        let bytes: Vec<u8> = slices
            .iter()
            .flat_map(|slice| slice.iter().copied())
            .take(self.step)
            .collect();
        self.write(&bytes, cancellation).await
    }
    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }
    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Piece {
    Given(usize),
    Own(usize),
}

// One read: its pieces, whether it ends the body, and whether `try_read`
// finds it ready, rather than only `read`.
#[derive(Clone, Debug)]
struct Step {
    pieces: Vec<Piece>,
    end: bool,
    ready: bool,
}

// A scripted body, recording before each read that may wait how much was on
// the wire and how much it had produced.
struct Script {
    steps: VecDeque<Step>,
    trailers: Option<Fields>,
    may_have_trailers: bool,
    length: Option<u64>,
    produced: Vec<u8>,
    counter: u8,
    ended: bool,
    sent: Arc<Mutex<Vec<u8>>>,
    waits: Vec<(usize, usize)>,
}

impl Script {
    fn fill(&mut self, buffer: &mut BufferList) -> Read {
        if self.ended {
            return Read::ended();
        }
        let step = self.steps.pop_front().unwrap();
        let mut size = 0;
        for piece in step.pieces {
            let (n, given) = match piece {
                Piece::Given(n) => (n, true),
                Piece::Own(n) => (n, false),
            };
            let data: Vec<u8> = (0..n)
                .map(|_| {
                    self.counter = self.counter.wrapping_add(1);
                    b'a' + self.counter % 26
                })
                .collect();
            self.produced.extend_from_slice(&data);
            size += n;
            if given {
                buffer.give(SharedBuffer::from(data));
            } else {
                buffer.extend(&data);
            }
        }
        if step.end || self.steps.is_empty() {
            self.ended = true;
            return Read::last(size, self.trailers.take());
        }
        Read::more(size)
    }
}

impl ReadableBody for Script {
    type Error = Cancelled;
    fn length(&self) -> Option<u64> {
        self.length
    }
    fn may_have_trailers(&self) -> bool {
        self.may_have_trailers
    }
    fn close(&mut self, _: Option<Cancelled>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Cancelled> {
        if !self.ended {
            let sent = self.sent.lock().unwrap().len();
            self.waits.push((sent, self.produced.len()));
        }
        Ok(self.fill(buffer))
    }
    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, Cancelled> {
        if self.ended {
            return Ok(Some(Read::ended()));
        }
        if !self.steps.front().unwrap().ready {
            return Ok(None);
        }
        Ok(Some(self.fill(buffer)))
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

// Decode one response: its head, body, trailer section and end, recording
// where on the wire each body byte is.
fn decode(
    wire: &[u8],
    head_only: bool,
    at_wire: &mut Vec<usize>,
) -> (String, Vec<u8>, Vec<u8>, usize) {
    let end = find(wire, b"\r\n\r\n").expect("the head's end") + 4;
    let head = String::from_utf8_lossy(&wire[..end]).to_ascii_lowercase();
    let mut at = end;
    if head_only {
        return (head, vec![], vec![], at);
    }
    if head.contains("transfer-encoding: chunked") {
        let mut body = vec![];
        loop {
            let line = find(&wire[at..], b"\r\n").expect("a size line") + at;
            let size = usize::from_str_radix(std::str::from_utf8(&wire[at..line]).unwrap(), 16)
                .expect("a hexadecimal size");
            at = line + 2;
            if size == 0 {
                break;
            }
            body.extend_from_slice(&wire[at..at + size]);
            at_wire.extend(at..at + size);
            at += size;
            assert_eq!(&wire[at..at + 2], b"\r\n", "a chunk's delimiter");
            at += 2;
        }
        let mut trailers = vec![];
        if find(&wire[at..], b"\r\n") == Some(0) {
            at += 2;
        } else {
            let section = find(&wire[at..], b"\r\n\r\n").expect("the trailers' end") + at;
            trailers = wire[at..section + 2].to_vec();
            at = section + 4;
        }
        (head, body, trailers, at)
    } else if let Some(position) = head.find("content-length: ") {
        let rest = &head[position + 16..];
        let length: usize = rest[..rest.find('\r').unwrap()].parse().unwrap();
        at_wire.extend(end..end + length);
        (head, wire[end..end + length].to_vec(), vec![], end + length)
    } else {
        at_wire.extend(end..wire.len());
        (head, wire[end..].to_vec(), vec![], wire.len())
    }
}

struct Case {
    request: &'static [u8],
    trailers: Option<Fields>,
    may_have_trailers: bool,
    length: bool,
}

fn check(case: &Case, steps: &[Step], step: usize) {
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let total: usize = steps
        .iter()
        .flat_map(|step| &step.pieces)
        .map(|piece| match piece {
            Piece::Given(n) | Piece::Own(n) => *n,
        })
        .sum();
    let body = Script {
        steps: steps.iter().cloned().collect(),
        trailers: case.trailers.clone(),
        may_have_trailers: case.may_have_trailers,
        length: case.length.then_some(total as u64),
        produced: vec![],
        counter: 0,
        ended: false,
        sent: bytes.clone(),
        waits: vec![],
    };
    let mut writer = ResponseWriter::new(Short {
        bytes: bytes.clone(),
        step,
    });
    let mut response = Response::new(Status::OK, body);
    let shape = || format!("{steps:?} step {step}");
    block_on(writer.write_response(
        &exchange(case.request),
        &mut response,
        &Cancellation::never(),
    ))
    .unwrap_or_else(|error| panic!("{error}: {}", shape()));
    let wire = bytes.lock().unwrap().clone();
    let head_only = case.request.starts_with(b"HEAD");
    let mut at_wire = vec![];
    let (head, body, trailers, used) = decode(&wire, head_only, &mut at_wire);
    let produced = &response.body.produced;
    let expected: &[u8] = if head_only { b"" } else { produced };
    assert!(
        body == expected,
        "body {} of {}: {}",
        body.len(),
        expected.len(),
        shape()
    );
    let delimited = head.contains("connection: close")
        && !head.contains("content-length")
        && !head.contains("chunked");
    assert!(
        used == wire.len() || delimited,
        "bytes after the body: {}",
        shape()
    );
    if head.contains("chunked")
        && let Some(fields) = &case.trailers
    {
        let section: Vec<u8> = fields
            .pairs()
            .iter()
            .flat_map(|field| [field.name().as_bytes(), b": ", field.value(), b"\r\n"].concat())
            .collect();
        assert!(trailers == section, "trailers: {}", shape());
    }
    // Everything read before a read that may wait is on the wire.
    if !head_only {
        for &(sent, produced) in &response.body.waits {
            assert!(
                produced == 0 || at_wire[produced - 1] < sent,
                "{produced} bytes read, {sent} sent, before a waiting read: {}",
                shape()
            );
        }
    }
}

#[test]
fn every_shape_of_body_arrives_whole_and_is_sent_before_a_waiting_read() {
    let mut trailers = Fields::new();
    trailers.add("x-digest", "abc").unwrap();
    let mut large = Fields::new();
    large.add("x-a", "1").unwrap();
    large.add("x-digest", vec![b'v'; K + 3]).unwrap();
    let mut shapes: Vec<Vec<Step>> = vec![];
    // First reads around the short body read straight after the head, 1 KiB,
    // and the body copied after the head, 2 KiB, and around the batch size;
    // second reads that bring the total to either side of them.
    for first in [
        1,
        5,
        1000,
        1023,
        1024,
        1025,
        2047,
        2048,
        2049,
        K - 1,
        K + 1,
        3 * K + 7,
    ] {
        for second in [0, 1, 21, 1021, 1022, 2045, K] {
            for ready in [(true, true), (true, false), (false, true), (false, false)] {
                for mix in 0..4 {
                    let piece = |n, i: usize| match (mix >> i) & 1 {
                        1 => Piece::Given(n),
                        _ => Piece::Own(n),
                    };
                    let one: Vec<Piece> =
                        (first != 0).then(|| piece(first, 0)).into_iter().collect();
                    let two: Vec<Piece> = if second == 0 {
                        vec![]
                    } else {
                        vec![piece(second, 1), piece(3, 0)]
                    };
                    // Reads that add nothing come only with the end.
                    if one.is_empty() {
                        continue;
                    }
                    shapes.push(vec![
                        Step {
                            pieces: one.clone(),
                            end: false,
                            ready: ready.0,
                        },
                        Step {
                            pieces: two.clone(),
                            end: true,
                            ready: ready.1,
                        },
                    ]);
                    if !two.is_empty() {
                        shapes.push(vec![
                            Step {
                                pieces: one,
                                end: false,
                                ready: ready.0,
                            },
                            Step {
                                pieces: two,
                                end: false,
                                ready: ready.1,
                            },
                            Step {
                                pieces: vec![],
                                end: true,
                                ready: ready.0,
                            },
                        ]);
                    }
                }
            }
        }
    }
    // Many small reads crossing the batch size, some waiting.
    for n in [1, 4095, 5461] {
        let mut steps: Vec<Step> = (0..3 * K / n + 2)
            .map(|i| Step {
                pieces: vec![if i % 2 == 0 {
                    Piece::Given(n)
                } else {
                    Piece::Own(n)
                }],
                end: false,
                ready: i % 7 != 3,
            })
            .collect();
        steps.push(Step {
            pieces: vec![],
            end: true,
            ready: true,
        });
        shapes.push(steps);
    }
    let cases = [
        Case {
            request: GET,
            trailers: None,
            may_have_trailers: true,
            length: false,
        },
        Case {
            request: GET,
            trailers: Some(trailers.clone()),
            may_have_trailers: true,
            length: false,
        },
        Case {
            request: GET,
            trailers: Some(large),
            may_have_trailers: true,
            length: false,
        },
        Case {
            request: GET,
            trailers: Some(trailers.clone()),
            may_have_trailers: true,
            length: true,
        },
        Case {
            request: GET,
            trailers: None,
            may_have_trailers: false,
            length: true,
        },
        Case {
            request: GET_10,
            trailers: Some(trailers),
            may_have_trailers: true,
            length: false,
        },
        Case {
            request: GET_10,
            trailers: None,
            may_have_trailers: false,
            length: true,
        },
        // Without a length or trailers, as close-delimited output.
        Case {
            request: GET,
            trailers: None,
            may_have_trailers: false,
            length: false,
        },
        Case {
            request: HEAD,
            trailers: None,
            may_have_trailers: true,
            length: true,
        },
    ];
    // The shapes are independent, so they are checked on every core.
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let per_thread = shapes.len().div_ceil(threads);
    std::thread::scope(|scope| {
        for part in shapes.chunks(per_thread) {
            let cases = &cases;
            scope.spawn(move || {
                for shape in part {
                    for case in cases {
                        for step in [usize::MAX, 7, 1024, K + 1] {
                            check(case, shape, step);
                        }
                    }
                }
            });
        }
    });
}
