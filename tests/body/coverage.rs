// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Trait forwarding, through the public interface.

use base_http::body::{
    BodyError, BodyReader, BufferList, BufferedBody, End, Read, ReadableBody, WritableBody,
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;

// A writable body providing only `write`, so the trait's `write_all` is used.
#[derive(Default)]
struct Recorder {
    written: Vec<u8>,
}

impl WritableBody for Recorder {
    type Error = BodyError;

    async fn write(
        &mut self,
        buffer: &mut BufferList,
        _: Option<End>,
        _: &Cancellation,
    ) -> Result<(), BodyError> {
        while !buffer.is_empty() {
            let data = buffer.front().unwrap_or_default();
            self.written.extend_from_slice(data);
            let n = data.len();
            buffer.advance(n);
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

#[test]
fn borrowed_bodies_forward_emptiness() {
    let mut body = BufferedBody::from(b"data");
    assert!(!is_empty(&&mut body));
    body.close(None);
    assert!(is_empty(&&mut body));
}

#[test]
fn buffered_bodies_take_arrays() {
    let mut body = BufferedBody::from(b"array");
    let mut buffer = BufferList::new();
    let next = body.try_read(&mut buffer, usize::MAX).unwrap();
    assert_eq!(buffer.front().unwrap_or_default(), b"array");
    assert_eq!(next, Some(Read::last(5, None)));
}

#[test]
fn an_empty_write_to_an_abandoned_channel_fails() {
    let cancel = Cancellation::never();
    let (body, mut writer) = BodyReader::bounded(64, 4);
    drop(body);
    let error = block_on(writer.write(&mut BufferList::new(), None, &cancel)).unwrap_err();
    assert!(matches!(error, BodyError::Abandoned));
}

#[test]
fn a_write_waiting_for_room_fails_when_the_reader_is_dropped() {
    block_on(async {
        let cancel = Cancellation::never();
        let (body, mut writer) = BodyReader::bounded(4, 1);
        writer.write_all(b"full", &cancel).await.unwrap();
        let mut buffer = BufferList::new();
        buffer.extend(b"more");
        let mut pending = Box::pin(writer.write(&mut buffer, None, &cancel));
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
fn a_closed_reader_ends_its_body() {
    let cancel = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    body.close(None);
    let mut buffer = BufferList::new();
    assert_eq!(
        body.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::ended())
    );
    assert!(buffer.is_empty());
    // The writer learns that nothing reads what it writes.
    assert!(matches!(
        block_on(writer.write_all(b"late", &cancel)),
        Err(BodyError::Abandoned)
    ));
    let mut late = BufferList::from(b"late".to_vec());
    assert!(matches!(
        block_on(writer.write(&mut late, None, &cancel)),
        Err(BodyError::Abandoned)
    ));
    assert_eq!(late.len(), 4);
}
