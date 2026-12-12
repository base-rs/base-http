// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Trait forwarding and full frames, through the public interface.

use base_http::body::{BodyError, BodyReader, BufferedBody, Frame, ReadableBody, WritableBody};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;

// A writable body providing only `write`, so the trait's `write_all` is used.
#[derive(Default)]
struct Recorder {
    written: Vec<u8>,
}

impl WritableBody for Recorder {
    type Error = BodyError;

    async fn write(&mut self, frame: &mut Frame<'_>, _: &Cancellation) -> Result<(), BodyError> {
        while !frame.is_empty() {
            let data = frame.data();
            self.written.extend_from_slice(data);
            frame.advance(data.len());
        }
        Ok(())
    }

    async fn flush(&mut self, _: &Cancellation) -> Result<(), BodyError> {
        Ok(())
    }

    fn close_write(&mut self, _: Option<BodyError>) {}

    fn abort(&mut self) {}
}

#[test]
fn the_provided_write_all_writes_a_copy() {
    let mut recorder = Recorder::default();
    block_on(recorder.write_all(b"copied", &Cancellation::never())).unwrap();
    assert_eq!(recorder.written, b"copied");
}

// Whether `body` is empty, asked through the trait, as a generic consumer does.
fn is_empty<B: ReadableBody>(body: &B) -> bool {
    body.is_empty()
}

// Whether `body` is ready, asked through the trait.
fn is_ready<B: ReadableBody>(body: &B) -> bool {
    body.is_ready()
}

#[test]
fn borrowed_bodies_forward_emptiness() {
    let mut body = BufferedBody::from(b"data");
    assert!(is_ready(&&mut body));
    assert!(!is_empty(&&mut body));
    body.close(None);
    assert!(is_empty(&&mut body));
}

#[test]
fn buffered_bodies_add_nothing_to_a_full_frame() {
    let mut body = BufferedBody::new([&b"ab"[..], &b"cd"[..]]);
    let mut slice = [0u8; 1];
    let mut frame = Frame::borrowing(&mut slice);
    // The first chunk does not fit, so the frame holds it and is full.
    assert!(body.try_read(&mut frame).unwrap());
    assert!(frame.is_full());
    assert!(!body.try_read(&mut frame).unwrap());
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    assert_eq!(frame.len(), 2);
    assert!(!frame.is_end());
}

#[test]
fn buffered_bodies_take_arrays() {
    let mut body = BufferedBody::from(b"array");
    let mut frame = Frame::new();
    assert!(body.try_read(&mut frame).unwrap());
    assert_eq!(frame.data(), b"array");
    assert!(frame.is_end());
}

#[test]
fn channels_add_nothing_to_a_full_frame() {
    let cancel = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    block_on(writer.write_all(b"one", &cancel)).unwrap();
    block_on(writer.write_all(b"two", &cancel)).unwrap();
    let mut slice = [0u8; 2];
    let mut frame = Frame::borrowing(&mut slice);
    assert!(body.try_read(&mut frame).unwrap());
    assert!(frame.is_full());
    assert!(!body.try_read(&mut frame).unwrap());
    // A read into a full frame returns at once, adding nothing.
    block_on(body.read(&mut frame, &cancel)).unwrap();
    assert_eq!(frame.len(), 3);
}

#[test]
fn an_empty_write_to_an_abandoned_channel_fails() {
    let cancel = Cancellation::never();
    let (body, mut writer) = BodyReader::bounded(64, 4);
    drop(body);
    let error = block_on(writer.write(&mut Frame::new(), &cancel)).unwrap_err();
    assert!(matches!(error, BodyError::Abandoned));
}

#[test]
fn a_write_waiting_for_room_fails_when_the_reader_is_dropped() {
    block_on(async {
        let cancel = Cancellation::never();
        let (body, mut writer) = BodyReader::bounded(4, 1);
        writer.write_all(b"full", &cancel).await.unwrap();
        let mut frame = Frame::new();
        frame.extend(b"more");
        let mut pending = Box::pin(writer.write(&mut frame, &cancel));
        assert!(
            futures_lite::future::poll_once(&mut pending)
                .await
                .is_none()
        );
        drop(body);
        assert!(matches!(pending.await, Err(BodyError::Abandoned)));
    });
}

#[test]
fn segments_are_equal_when_their_bytes_are() {
    use base_http::body::{Segment, Shared};
    let owned = Segment::from(b"abc".to_vec());
    let shared = Segment::from(Shared::from(b"abc".to_vec()));
    assert_eq!(owned, shared);
    assert_ne!(owned, Segment::from(b"abd".to_vec()));
}

#[test]
fn a_closed_reader_ends_its_body() {
    let cancel = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    body.close(None);
    let mut frame = Frame::new();
    assert!(body.try_read(&mut frame).unwrap());
    assert!(frame.is_end() && frame.is_empty());
    // The writer learns that nothing reads what it writes.
    assert!(matches!(
        block_on(writer.write_all(b"late", &cancel)),
        Err(BodyError::Abandoned)
    ));
    let mut late = Frame::from(b"late".to_vec());
    assert!(matches!(
        block_on(writer.write(&mut late, &cancel)),
        Err(BodyError::Abandoned)
    ));
    assert_eq!(late.len(), 4);
}
