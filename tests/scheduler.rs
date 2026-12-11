// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A borrowed bound reader exercises bodies against the released scheduler API.
//! The caller owns reader retirement and exclusive file closure.
use base_http::body::{Frame, ReadableBody};
use base_scheduler::{
    Cancellation, FileClose, FileOpen, FileOptions, FileReader, FileReading, OperationError,
};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::io;

struct FileBody<'a, R> {
    reader: &'a mut R,
    finished: bool,
    reading: bool,
}

impl<R: FileReader> ReadableBody for FileBody<'_, R> {
    type Error = OperationError;

    fn is_empty(&self) -> bool {
        self.finished
    }

    fn close(&mut self, _error: Option<Self::Error>) {
        self.finished = true;
    }
    async fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        cancellation.check()?;
        if self.reading {
            return Err(io::Error::other("previous body read was abandoned").into());
        }
        if self.finished {
            frame.end(None);
            return Ok(());
        }
        self.reading = true;
        let (result, mut buffer) = self.reader.read(vec![0; 3], cancellation).await;
        self.reading = false;
        let count = result?;
        if count == 0 {
            self.finished = true;
            frame.end(None);
        } else {
            buffer.truncate(count);
            frame.extend(&buffer);
        }
        Ok(())
    }
}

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
fn file_body_uses_a_bound_reader_with_separate_async_cleanup() {
    fn require_send<T: Send>(future: T) -> T {
        future
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("body");
    std::fs::write(&path, b"abcdefgh").unwrap();
    let scheduler = NativeScheduler::with_options(NativeOptions {
        workers: 2,
        threads: 1,
        capacity: 2,
        ..Default::default()
    })
    .unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(async {
            let never = Cancellation::never();
            let file = scheduler
                .file_open(&path, FileOptions::READ, &never)
                .await
                .unwrap();
            let mut reader = scheduler.file_reader(&file).unwrap();
            {
                let mut body = FileBody {
                    reader: &mut reader,
                    finished: false,
                    reading: false,
                };
                drop(next_chunk(&mut body, &never));
                let (data, end) = require_send(next_chunk(&mut body, &never)).await.unwrap();
                assert_eq!(data, b"abc");
                assert!(!end);
                let cancelled = Cancellation::new();
                cancelled.cancel();
                assert!(matches!(
                    next_chunk(&mut body, &cancelled).await,
                    Err(OperationError::Cancelled(_))
                ));
                let (data, end) = next_chunk(&mut body, &never).await.unwrap();
                assert_eq!(data, b"def");
                assert!(!end);
                let (data, end) = next_chunk(&mut body, &never).await.unwrap();
                assert_eq!(data, b"gh");
                assert!(!end);
                let (data, end) = next_chunk(&mut body, &never).await.unwrap();
                assert!(data.is_empty());
                assert!(end);
                assert!(body.is_empty());
                body.close(None);
            }
            reader.close().await.unwrap();
            drop(reader);
            scheduler.file_close(file).await.unwrap();
        });
    }));
    block_on(scheduler.shutdown());
    drop(directory);
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}
