// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A switching response written for a body that streams itself, and the
//! switched output it lends: raw bytes, the end, failures and abort.

use super::*;
use base_buffer::OwnedBuffer;
use base_endpoint::stream::WritableStream;
use base_http::body::WritableBody;

const UPGRADE: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n";

fn switching() -> ResponseMetadata {
    let mut response = ResponseMetadata::new(Status::SWITCHING_PROTOCOLS);
    response.protocol = Some(base_http::Protocol::new("echo").unwrap());
    response
}

fn failing(step: usize, limit: usize) -> (ResponseWriter<Output>, Arc<Mutex<Vec<u8>>>) {
    let bytes = Arc::new(Mutex::new(Vec::new()));
    (
        ResponseWriter::new(Output {
            bytes: bytes.clone(),
            step,
            events: None,
            fail_after: Some(limit),
            released_read: None,
        }),
        bytes,
    )
}

#[test]
fn switching_responses_are_101s_and_2xx_to_connect() {
    let connect =
        crate::support::exchange(b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\n");
    assert!(ResponseWriter::<Output>::switches(
        &crate::support::exchange(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"),
        &switching()
    ));
    assert!(ResponseWriter::<Output>::switches(
        &connect,
        &ResponseMetadata::new(Status::OK)
    ));
    assert!(!ResponseWriter::<Output>::switches(
        &crate::support::exchange(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"),
        &ResponseMetadata::new(Status::OK)
    ));
    assert!(!ResponseWriter::<Output>::switches(
        &connect,
        &ResponseMetadata::new(Status::FORBIDDEN)
    ));
}

#[test]
fn a_switched_output_sends_raw_bytes_in_turns_and_ends_cleanly() {
    block_on(async {
        let never = Cancellation::never();
        let exchange = crate::support::exchange(UPGRADE);
        let (mut output, bytes) = output(7);
        {
            let mut switched = output
                .write_switch(&exchange, &switching(), &never)
                .await
                .unwrap();
            assert!(format!("{switched:?}").contains("SwitchedOutput"));
            // More segments than one vectored write takes.
            let mut buffer = BufferList::new();
            for index in 0..40u8 {
                let mut segment = OwnedBuffer::with_capacity(2);
                segment.tail_mut()[..2].copy_from_slice(&[b'a' + index % 26, b'.']);
                segment.filled(2);
                buffer.push(segment.share());
            }
            switched.write(&mut buffer, None, &never).await.unwrap();
            assert!(buffer.is_empty());
            switched.flush(&never).await.unwrap();
            // A flush cancelled fails as the stream's does.
            let cancelled = Cancellation::new();
            cancelled.cancel();
            assert!(switched.flush(&cancelled).await.is_err());
            let mut last = BufferList::new();
            last.extend(b"!");
            switched
                .write(&mut last, Some(End::default()), &never)
                .await
                .unwrap();
            // Ended, it refuses more.
            let mut more = BufferList::new();
            more.extend(b"x");
            assert!(matches!(
                switched.write(&mut more, None, &never).await,
                Err(Error::Invalid("switched output has ended"))
            ));
        }
        assert!(exchange.is_tunnel());
        assert!(!output.is_usable());
        output.end_switch();
        assert!(output.is_complete());
        let bytes = bytes.lock().unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        assert!(
            head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
            "{head}"
        );
        assert_eq!(body.len(), 81);
        assert!(
            body.starts_with("a.b.c.") && body.ends_with("n.!"),
            "{body}"
        );
    });
}

#[test]
fn a_switched_output_that_fails_or_aborts_ends_abruptly() {
    block_on(async {
        let never = Cancellation::never();
        // Trailers are refused: a switched protocol has none.
        let exchange = crate::support::exchange(UPGRADE);
        let (mut output, _) = output(64);
        {
            let mut switched = output
                .write_switch(&exchange, &switching(), &never)
                .await
                .unwrap();
            let mut trailers = Fields::new();
            trailers.add("x", "y").unwrap();
            assert!(matches!(
                switched
                    .write(
                        &mut BufferList::new(),
                        Some(End::with_trailers(trailers)),
                        &never
                    )
                    .await,
                Err(Error::Invalid("trailers on a switched exchange"))
            ));
            switched.abort();
            // Closing again changes nothing.
            switched.close_write(None);
        }
        output.end_switch();
        assert!(!output.is_complete());

        // A head that fails to send fails the exchange.
        let exchange = crate::support::exchange(UPGRADE);
        let (mut output, _) = failing(64, 0);
        let switched = output.write_switch(&exchange, &switching(), &never).await;
        assert!(switched.is_err());
        assert!(!output.is_usable());
        // Whether a field larger than a batch is sent as the head is
        // written, or the 100 Continue a request expects.
        let mut large = switching();
        large.fields.add("x-large", "x".repeat(100_000)).unwrap();
        let (mut output, _) = failing(64, 0);
        assert!(
            output
                .write_switch(&exchange, &large, &never)
                .await
                .is_err()
        );
        let expecting = crate::support::exchange(
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\nExpect: 100-continue\r\n\r\n",
        );
        let (mut output, _) = failing(64, 0);
        assert!(
            output
                .write_switch(&expecting, &switching(), &never)
                .await
                .is_err()
        );

        // So does a failed write of the switched protocol's bytes.
        let exchange = crate::support::exchange(UPGRADE);
        let (mut output, _) = failing(64, 80);
        {
            let mut switched = output
                .write_switch(&exchange, &switching(), &never)
                .await
                .unwrap();
            let mut buffer = BufferList::new();
            buffer.extend(&[0; 200]);
            assert!(matches!(
                switched.write(&mut buffer, None, &never).await,
                Err(Error::Io(_))
            ));
            // What was sent is gone from the buffer; the rest stays.
            assert!(!buffer.is_empty() && buffer.len() < 200);
            let mut more = BufferList::new();
            more.extend(b"x");
            assert!(switched.write(&mut more, None, &never).await.is_err());
        }
        output.end_switch();
        assert!(!output.is_complete());
    });
}

#[test]
fn only_a_usable_output_switches_and_only_for_a_switching_response() {
    block_on(async {
        let never = Cancellation::never();
        let exchange = crate::support::exchange(UPGRADE);
        let (mut output, bytes) = output(64);
        // Cancelled before anything is written.
        let cancelled = Cancellation::new();
        cancelled.cancel();
        assert!(
            output
                .write_switch(&exchange, &switching(), &cancelled)
                .await
                .is_err()
        );
        // Refused before any of it is written, leaving the output usable.
        assert!(matches!(
            output
                .write_switch(&exchange, &ResponseMetadata::new(Status::OK), &never)
                .await,
            Err(Error::Invalid(
                "streamed body on a response that does not switch"
            ))
        ));
        assert!(bytes.lock().unwrap().is_empty());
        assert!(output.is_usable());
        // An invalid head is refused too.
        let mut invalid = switching();
        invalid.fields.add("Content-Length", "1").unwrap();
        assert!(
            output
                .write_switch(&exchange, &invalid, &never)
                .await
                .is_err()
        );
        assert!(output.is_usable());
        output
            .write_switch(&exchange, &switching(), &never)
            .await
            .unwrap();
        // A switched output is never reused.
        assert!(matches!(
            output.write_switch(&exchange, &switching(), &never).await,
            Err(Error::Invalid("response output is not reusable"))
        ));
    });
}

#[test]
fn a_switch_answering_expect_sends_continue_before_101() {
    block_on(async {
        let never = Cancellation::never();
        let exchange = crate::support::exchange(
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\nExpect: 100-continue\r\n\r\n",
        );
        let (mut output, bytes) = output(64);
        output
            .write_switch(&exchange, &switching(), &never)
            .await
            .unwrap();
        assert!(
            bytes
                .lock()
                .unwrap()
                .starts_with(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 101 Switching Protocols\r\n")
        );
    });
}

// A stream that can end its output alone, counting how often it is asked
// to, and failing to when `fails`.
struct Finishing {
    finished: Arc<Mutex<usize>>,
    fails: bool,
}

impl WritableStream for Finishing {
    async fn write(&mut self, bytes: &[u8], _: &Cancellation) -> OperationResult<usize> {
        Ok(bytes.len())
    }

    async fn write_vectored(
        &mut self,
        slices: &[IoSlice<'_>],
        _: &Cancellation,
    ) -> OperationResult<usize> {
        Ok(slices.iter().map(|slice| slice.len()).sum())
    }

    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }

    async fn finish(&mut self, _: &Cancellation) -> OperationResult<()> {
        *self.finished.lock().unwrap() += 1;
        if self.fails {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_switched_output_ends_the_stream_when_written_with_an_end() {
    block_on(async {
        let never = Cancellation::never();
        for fails in [false, true] {
            let exchange = crate::support::exchange(UPGRADE);
            let finished = Arc::new(Mutex::new(0));
            let mut output = ResponseWriter::new(Finishing {
                finished: finished.clone(),
                fails,
            });
            {
                let mut switched = output
                    .write_switch(&exchange, &switching(), &never)
                    .await
                    .unwrap();
                let mut last = BufferList::new();
                last.extend(b"bye");
                let written = switched
                    .write(&mut last, Some(End::default()), &never)
                    .await;
                // At once, so that the peer reads the end while the body
                // still reads.
                assert_eq!(*finished.lock().unwrap(), 1);
                if fails {
                    assert!(matches!(written, Err(Error::Io(_))), "{written:?}");
                } else {
                    written.unwrap();
                    // Everything was delivered with the end.
                    switched.flush(&never).await.unwrap();
                }
            }
            output.end_switch();
            // A failure to end ends the connection abruptly.
            assert_eq!(output.is_complete(), !fails);
            if !fails {
                // The connection's own finish does not end it again.
                output.finish(&never).await.unwrap();
                assert_eq!(*finished.lock().unwrap(), 1);
            }
        }
    });
}
