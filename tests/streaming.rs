// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::body::{BodyError, BodyReader, Frame, ReadableBody};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct WakeCount(AtomicUsize);
impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn poll<F: Future>(future: Pin<&mut F>, wakes: &Arc<WakeCount>) -> Poll<F::Output> {
    let waker = Waker::from(Arc::clone(wakes));
    future.poll(&mut Context::from_waker(&waker))
}
fn require_send<T: Send>(value: T) -> T {
    value
}

// Read the body's next data into a fresh frame, returning it as a vector and
// whether the read marked the end.
async fn next_chunk<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<(Vec<u8>, bool), B::Error> {
    let mut frame = Frame::new();
    body.read(&mut frame, cancellation).await?;
    let mut data = Vec::new();
    while !frame.is_empty() {
        let chunk = frame.data();
        data.extend_from_slice(chunk);
        frame.advance(chunk.len());
    }
    Ok((data, frame.is_end()))
}

#[test]
fn writable_preserves_data_and_declared_representation_length() {
    block_on(async {
        let cancellation = Cancellation::never();
        let (mut body, mut writer) = BodyReader::with_length(8, 3, 5);
        assert!(!body.is_ready());
        assert!(!body.is_empty());
        // Empty data queues nothing, so the body is still not ready.
        writer.write_all(b"", &cancellation).await.unwrap();
        assert!(!body.is_ready());
        writer.write_all(b"hello", &cancellation).await.unwrap();
        assert!(body.is_ready());
        writer.close_write(None);
        drop(writer);
        // The writer has finished, so the last data's read marks the end.
        let (data, end) = next_chunk(&mut body, &cancellation).await.unwrap();
        assert_eq!(data, b"hello");
        assert!(end);
        assert!(body.is_ready());
        assert!(body.is_empty());
        let (data, end) = next_chunk(&mut body, &cancellation).await.unwrap();
        assert!(data.is_empty());
        assert!(end);
        assert_eq!(body.length(), Some(5));
    });
}

#[test]
fn byte_capacity_blocks_until_a_consumer_releases_space() {
    let cancellation = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(4, 8);
    block_on(writer.write_all(b"abc", &cancellation)).unwrap();
    let wakes = Arc::new(WakeCount::default());
    // One byte fits; the rest waits for the reader to release space.
    let mut write = pin!(require_send(writer.write_all(b"de", &cancellation)));
    assert!(poll(write.as_mut(), &wakes).is_pending());
    let (data, _) = block_on(next_chunk(&mut body, &cancellation)).unwrap();
    assert_eq!(data, b"abc");
    assert!(wakes.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(poll(write.as_mut(), &wakes), Poll::Ready(Ok(()))));
    let (first, _) = block_on(next_chunk(&mut body, &cancellation)).unwrap();
    assert_eq!(first, b"d");
    let (second, end) = block_on(next_chunk(&mut body, &cancellation)).unwrap();
    assert_eq!(second, b"e");
    assert!(!end);
}

#[test]
fn chunk_capacity_bounds_the_pieces_a_writer_queues() {
    let cancellation = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(32, 1);
    // One 4-byte piece fills the chunk limit.
    block_on(writer.write_all(b"abcd", &cancellation)).unwrap();
    let wakes = Arc::new(WakeCount::default());
    // A second piece must wait for the reader to take the first.
    let mut write = pin!(writer.write_all(b"efgh", &cancellation));
    assert!(poll(write.as_mut(), &wakes).is_pending());
    let (data, _) = block_on(next_chunk(&mut body, &cancellation)).unwrap();
    assert_eq!(data, b"abcd");
    assert!(matches!(poll(write.as_mut(), &wakes), Poll::Ready(Ok(()))));
    let (data, _) = block_on(next_chunk(&mut body, &cancellation)).unwrap();
    assert_eq!(data, b"efgh");
}

#[test]
fn data_larger_than_the_byte_limit_is_queued_in_pieces_that_fit() {
    block_on(async {
        let cancellation = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(2, 1);
        let producer = async {
            writer.write_all(&[1, 2, 3], &cancellation).await.unwrap();
            writer.close_write(None);
        };
        let consumer = async {
            let mut pieces = Vec::new();
            loop {
                let (data, end) = next_chunk(&mut body, &cancellation).await.unwrap();
                if !data.is_empty() {
                    pieces.push(data);
                }
                if end {
                    return pieces;
                }
            }
        };
        let ((), pieces) = futures_lite::future::zip(producer, consumer).await;
        assert_eq!(pieces, [vec![1, 2], vec![3]]);
    });
}

#[test]
fn cancellation_wakes_a_pending_read_without_consuming_or_closing_input() {
    let cancellation = Cancellation::new();
    let (mut body, mut writer) = BodyReader::bounded(8, 1);
    let wakes = Arc::new(WakeCount::default());
    {
        let mut read = pin!(require_send(next_chunk(&mut body, &cancellation)));
        assert!(poll(read.as_mut(), &wakes).is_pending());
        cancellation.cancel();
        assert!(wakes.0.load(Ordering::SeqCst) > 0);
        assert!(matches!(
            poll(read.as_mut(), &wakes),
            Poll::Ready(Err(BodyError::Cancelled))
        ));
    }
    block_on(writer.write_all(b"still ok", &Cancellation::never())).unwrap();
    let (data, _) = block_on(next_chunk(&mut body, &Cancellation::never())).unwrap();
    assert_eq!(data, b"still ok");
}

#[test]
fn cancelled_and_dropped_writes_never_enqueue_their_pending_chunk() {
    let cancellation = Cancellation::new();
    let (mut body, mut writer) = BodyReader::bounded(8, 1);
    block_on(writer.write_all(&[1], &Cancellation::never())).unwrap();
    let wakes = Arc::new(WakeCount::default());
    {
        let mut write = pin!(writer.write_all(&[2], &cancellation));
        assert!(poll(write.as_mut(), &wakes).is_pending());
        cancellation.cancel();
        assert!(matches!(
            poll(write.as_mut(), &wakes),
            Poll::Ready(Err(BodyError::Cancelled))
        ));
    }
    drop(writer.write_all(&[3], &Cancellation::never()));
    let (data, _) = block_on(next_chunk(&mut body, &Cancellation::never())).unwrap();
    assert_eq!(data, [1]);
    writer.close_write(None);
    let (data, end) = block_on(next_chunk(&mut body, &Cancellation::never())).unwrap();
    assert!(data.is_empty());
    assert!(end);
}

#[test]
fn precancelled_reads_preserve_already_queued_data() {
    let cancellation = Cancellation::new();
    cancellation.cancel();
    let (mut body, mut writer) = BodyReader::bounded(8, 1);
    block_on(writer.write_all(&[1], &Cancellation::never())).unwrap();
    assert!(matches!(
        block_on(next_chunk(&mut body, &cancellation)),
        Err(BodyError::Cancelled)
    ));
    let (data, _) = block_on(next_chunk(&mut body, &Cancellation::never())).unwrap();
    assert_eq!(data, [1]);
}

#[test]
fn unfinished_writer_drop_wakes_input_and_reports_failure() {
    let (mut body, writer) = BodyReader::bounded(8, 1);
    let cancellation = Cancellation::never();
    let wakes = Arc::new(WakeCount::default());
    let mut read = pin!(next_chunk(&mut body, &cancellation));
    assert!(poll(read.as_mut(), &wakes).is_pending());
    drop(writer);
    assert!(wakes.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        poll(read.as_mut(), &wakes),
        Poll::Ready(Err(BodyError::Abandoned))
    ));
}

#[test]
fn reader_abandonment_wakes_a_blocked_writer() {
    for drop_reader in [false, true] {
        let cancellation = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8, 1);
        block_on(writer.write_all(&[1], &cancellation)).unwrap();
        let wakes = Arc::new(WakeCount::default());
        let mut write = pin!(writer.write_all(&[2], &cancellation));
        assert!(poll(write.as_mut(), &wakes).is_pending());
        if drop_reader {
            drop(body);
        } else {
            body.close(None);
        }
        assert!(wakes.0.load(Ordering::SeqCst) > 0);
        assert!(matches!(
            poll(write.as_mut(), &wakes),
            Poll::Ready(Err(BodyError::Abandoned))
        ));
    }
}

#[test]
fn explicit_failures_discard_queued_data_and_preserve_the_cause() {
    use std::{error::Error as _, io};
    let (mut body, mut writer) = BodyReader::bounded(8, 2);
    block_on(writer.write_all(&[1], &Cancellation::never())).unwrap();
    writer.close_write(Some(BodyError::new(io::Error::other("producer failed"))));
    writer.close_write(None);
    drop(writer);
    assert!(body.is_ready());
    let error = block_on(next_chunk(&mut body, &Cancellation::never())).unwrap_err();
    assert_eq!(error.source().unwrap().to_string(), "producer failed");
    assert!(matches!(
        block_on(next_chunk(&mut body, &Cancellation::never())),
        Err(BodyError::Failed(_))
    ));
}

#[test]
fn independent_threads_make_progress_under_both_queue_limits() {
    let (mut body, mut writer) = BodyReader::bounded(2, 1);
    let producer = std::thread::spawn(move || {
        block_on(async {
            for n in 0..500u16 {
                writer
                    .write_all(&n.to_be_bytes(), &Cancellation::never())
                    .await
                    .unwrap();
            }
            writer.close_write(None);
        })
    });
    block_on(async {
        for n in 0..500u16 {
            let (data, _) = next_chunk(&mut body, &Cancellation::never()).await.unwrap();
            assert_eq!(data, n.to_be_bytes());
        }
        let (data, end) = next_chunk(&mut body, &Cancellation::never()).await.unwrap();
        assert!(data.is_empty());
        assert!(end);
    });
    producer.join().unwrap();
}
