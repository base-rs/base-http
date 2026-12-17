// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A sketch of an HTTP/2 DATA-frame writer on the body interface, to show it
//! fits: a stream's body is read with the flow-control window as the limit,
//! its data framed as DATA frames of at most the peer's frame size, with each
//! 9-byte frame header written into a `StreamBuffer` and each payload kept in
//! a `SharedBytesList` without a copy, the last DATA frame carrying
//! END_STREAM from the read's `End` when there are no trailers, and every
//! frame sent in one vectored write. Payloads move without a copy from 1 KiB
//! up: the body buffer copies given pieces of at most 1 KiB into its own
//! storage, and `take_front` copies pieces under 512 bytes again, which a
//! real writer would gather into its frames rather than keep.

use base_http::{
    Fields,
    body::{
        BodyBuffer, BodyReader, BufferedBody, ReadableBody, SharedBytes, SharedBytesList,
        StreamBuffer,
    },
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::io::IoSlice;

const DATA: u8 = 0x0;
const END_STREAM: u8 = 0x1;
const HEADER: usize = 9;

// Frames queued for one write: headers in order in `headers`, and the
// payload of each in `payloads`, an empty payload being an empty segment.
struct Frames {
    headers: StreamBuffer,
    payloads: Vec<SharedBytes>,
}

// One stream's outgoing DATA frames.
struct DataWriter {
    stream: u32,
    frame_size_limit: usize,
    buffer: BodyBuffer,
    // Payload read but not yet framed, which a window too small left behind.
    pending: SharedBytesList,
    ended: bool,
    trailers: Option<Fields>,
    // Whether END_STREAM was sent.
    finished: bool,
}

impl DataWriter {
    fn new(stream: u32, frame_size_limit: usize) -> Self {
        Self {
            stream,
            frame_size_limit,
            buffer: BodyBuffer::new(),
            pending: SharedBytesList::new(),
            ended: false,
            trailers: None,
            finished: false,
        }
    }

    // Read what the body has ready, at most `window` bytes, and frame it,
    // taking the bytes sent from `window`. Returns the frames for one write,
    // or `None` when there is nothing to send; a body's failure is returned.
    fn produce<B: ReadableBody>(
        &mut self,
        body: &mut B,
        window: &mut usize,
    ) -> Result<Option<Frames>, B::Error> {
        let mut frames = Frames {
            headers: StreamBuffer::with_read_size(HEADER * 8),
            payloads: Vec::new(),
        };
        let mut sent_end = false;
        while !self.ended && self.pending.len() < *window {
            let limit = *window - self.pending.len();
            let Some(read) = body.try_read(&mut self.buffer, limit)? else {
                break;
            };
            assert!(read.size <= limit);
            while let Some(piece) = self.buffer.take_front(usize::MAX) {
                self.pending.push(piece);
            }
            if let Some(end) = read.end {
                self.ended = true;
                self.trailers = end.into_trailers();
            }
            if read.size == 0 {
                break;
            }
        }
        while !self.pending.is_empty() && *window > 0 {
            let piece = self
                .pending
                .take_front(self.frame_size_limit.min(*window))
                .expect("pending data");
            *window -= piece.len();
            let last = self.ended && self.pending.is_empty() && self.trailers.is_none();
            self.header(&mut frames, piece.len(), last);
            frames.payloads.push(piece);
            sent_end |= last;
        }
        // An end with no data left and no trailers is an empty DATA frame
        // with END_STREAM; trailers would end the stream in a HEADERS frame.
        if self.ended
            && !self.finished
            && !sent_end
            && self.pending.is_empty()
            && self.trailers.is_none()
        {
            self.header(&mut frames, 0, true);
            frames.payloads.push(SharedBytes::default());
            sent_end = true;
        }
        self.finished |= sent_end;
        Ok((!frames.payloads.is_empty()).then_some(frames))
    }

    fn header(&self, frames: &mut Frames, length: usize, end: bool) {
        let length = u32::try_from(length).unwrap().to_be_bytes();
        let mut header = [0; HEADER];
        header[..3].copy_from_slice(&length[1..]);
        header[3] = DATA;
        header[4] = if end { END_STREAM } else { 0 };
        header[5..].copy_from_slice(&self.stream.to_be_bytes());
        frames.headers.extend(&header);
    }
}

// The frames' slices, headers interleaved with payloads, for one vectored
// write.
fn slices(frames: &Frames) -> Vec<IoSlice<'_>> {
    let headers = frames.headers.data();
    let mut slices = Vec::with_capacity(frames.payloads.len() * 2);
    for (index, payload) in frames.payloads.iter().enumerate() {
        slices.push(IoSlice::new(&headers[index * HEADER..(index + 1) * HEADER]));
        if !payload.is_empty() {
            slices.push(IoSlice::new(payload));
        }
    }
    slices
}

// Parse DATA frames from the wire: each payload and whether it ended the
// stream.
fn parse(mut wire: &[u8], stream: u32) -> Vec<(Vec<u8>, bool)> {
    let mut frames = Vec::new();
    while !wire.is_empty() {
        let length = usize::from(wire[0]) << 16 | usize::from(wire[1]) << 8 | usize::from(wire[2]);
        assert_eq!(wire[3], DATA);
        assert_eq!(u32::from_be_bytes(wire[5..9].try_into().unwrap()), stream);
        frames.push((
            wire[HEADER..HEADER + length].to_vec(),
            wire[4] & END_STREAM != 0,
        ));
        wire = &wire[HEADER + length..];
    }
    frames
}

// Send `body` under flow control: each round grants `grant` bytes of window
// and writes what was framed in one vectored write.
fn send<B: ReadableBody>(
    mut body: B,
    frame_size_limit: usize,
    grant: usize,
) -> (Vec<(Vec<u8>, bool)>, usize) {
    let mut writer = DataWriter::new(3, frame_size_limit);
    let mut wire = Vec::new();
    let mut writes = 0;
    let mut window = 0;
    for _ in 0..10_000 {
        window += grant;
        let before = window;
        let Some(frames) = writer
            .produce(&mut body, &mut window)
            .expect("the body reads")
        else {
            if writer.finished || writer.trailers.is_some() && writer.pending.is_empty() {
                break;
            }
            continue;
        };
        let slices = slices(&frames);
        let payload: usize = frames.payloads.iter().map(|payload| payload.len()).sum();
        assert!(
            payload <= before,
            "framed {payload} bytes with a window of {before}"
        );
        // One vectored write takes every frame.
        for slice in &slices {
            wire.extend_from_slice(slice);
        }
        writes += 1;
    }
    (parse(&wire, 3), writes)
}

fn bytes(length: usize) -> Vec<u8> {
    (0..length).map(|i| (i % 251) as u8).collect()
}

#[test]
fn data_frames_follow_the_window_and_end_the_stream_with_the_last() {
    let data = bytes(100_000);
    for (frame_size_limit, grant) in [
        (16_384, 65_535),
        (16_384, 1000),
        (100, 70),
        (16_384, 1 << 20),
    ] {
        let body = BufferedBody::new([data[..60_000].to_vec(), data[60_000..].to_vec()]);
        let (frames, writes) = send(body, frame_size_limit, grant);
        let received: Vec<u8> = frames
            .iter()
            .flat_map(|(payload, _)| payload.clone())
            .collect();
        assert!(
            received == data,
            "frame {frame_size_limit}, grant {grant}: {} of {} bytes",
            received.len(),
            data.len()
        );
        assert!(
            frames
                .iter()
                .all(|(payload, _)| payload.len() <= frame_size_limit)
        );
        // Only the last DATA frame ends the stream.
        let ends: Vec<bool> = frames.iter().map(|(_, end)| *end).collect();
        assert_eq!(ends.iter().filter(|end| **end).count(), 1);
        assert!(*ends.last().unwrap());
        assert!(!frames.last().unwrap().0.is_empty());
        // Each grant's frames go out in one write.
        assert!(writes <= data.len().div_ceil(grant.min(data.len())) + 1);
    }
}

#[test]
fn payloads_are_sent_from_where_the_body_holds_them() {
    let data: SharedBytes = bytes(40_000).into();
    let mut body = BufferedBody::from(data.clone());
    let mut writer = DataWriter::new(1, 16_384);
    let mut window = 65_535;
    let frames = writer.produce(&mut body, &mut window).unwrap().unwrap();
    // Three DATA frames, views of the body's own bytes, the last ending the
    // stream.
    assert_eq!(frames.payloads.len(), 3);
    assert_eq!(frames.payloads[0].as_ptr(), data.as_ptr());
    assert_eq!(
        frames.payloads[2].as_ptr(),
        data.as_ptr().wrapping_add(32_768)
    );
    assert_eq!(frames.headers.len(), 3 * HEADER);
    assert_eq!(frames.headers.data()[2 * HEADER + 4], END_STREAM);
    assert_eq!(window, 65_535 - 40_000);
}

#[test]
fn an_end_alone_or_with_trailers_frames_as_http2_does() {
    // An empty body is one empty DATA frame with END_STREAM.
    let (frames, _) = send(BufferedBody::default(), 16_384, 100);
    assert_eq!(frames, [(Vec::new(), true)]);
    // With trailers, no DATA frame ends the stream; HEADERS would.
    let (body, mut producer) = BodyReader::bounded(1 << 20, 8);
    let trailers = Fields::try_from_pairs([("x-digest", "1")]).unwrap();
    block_on(producer.write(
        &mut BodyBuffer::from(bytes(10)),
        Some(base_http::body::End::with_trailers(trailers.clone())),
        &Cancellation::never(),
    ))
    .unwrap();
    let mut writer = DataWriter::new(5, 16_384);
    let mut body = body;
    let mut window = 4;
    let first = writer.produce(&mut body, &mut window).unwrap().unwrap();
    assert_eq!(first.headers.data()[4], 0);
    assert_eq!(first.payloads[0].len(), 4);
    window = 100;
    let rest = writer.produce(&mut body, &mut window).unwrap().unwrap();
    assert_eq!(rest.payloads[0].len(), 6);
    assert_eq!(rest.headers.data()[4], 0);
    assert_eq!(writer.trailers, Some(trailers));
}
