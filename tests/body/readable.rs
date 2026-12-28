// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::body::{
    Available, BufferList, BufferedBody, EmptyBody, HeadBody, Read, ReadableBody,
};
use base_scheduler::{Cancellation, Cancelled};
use futures_lite::future::block_on;

// A minimal body that relies on every provided observation.
#[derive(Default)]
struct Minimal {
    reads: usize,
    closed: Option<Option<Cancelled>>,
}

impl ReadableBody for Minimal {
    type Error = Cancelled;

    fn close(&mut self, error: Option<Cancelled>) {
        self.closed = Some(error);
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Cancelled> {
        cancellation.check()?;
        self.reads += 1;
        let _ = buffer;
        Ok(Read::ended())
    }
}

#[test]
fn provided_observations_are_conservative() {
    let mut body = Minimal::default();
    assert!(!body.is_empty());
    assert_eq!(body.length(), None);
    assert!(body.may_have_trailers());
    assert!(!body.is_rewindable());
    assert!(!body.rewind());
    assert_eq!(body.available(), Available::UNKNOWN);
    let mut buffer = BufferList::new();
    let next = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert!(buffer.is_empty() && next.is_end());
    assert_eq!(body.reads, 1);
}

// Generic code receives a `&mut` borrow as its own body type.
async fn read_rewind_and_close<B: ReadableBody>(
    mut body: B,
    cancellation: &Cancellation,
    error: Option<B::Error>,
) -> (bool, Result<Read, B::Error>, bool, BufferList) {
    let rewindable = body.is_rewindable();
    let mut buffer = BufferList::new();
    let read = body.read(&mut buffer, usize::MAX, cancellation).await;
    let rewound = body.rewind();
    body.close(error);
    (rewindable, read, rewound, buffer)
}

#[test]
fn borrowed_bodies_forward_reads_rewinding_and_closure() {
    block_on(async {
        let never = Cancellation::never();
        let mut buffered = BufferedBody::new([b"one".to_vec(), b"two".to_vec()]);
        let (rewindable, read, rewound, buffer) =
            read_rewind_and_close(&mut buffered, &never, None).await;
        assert!(rewindable && rewound);
        assert_eq!(read, Ok(Read::more(3)));
        assert_eq!(buffer.front().unwrap_or_default(), b"one");
        assert!(buffered.is_empty());
        assert!(buffered.rewind());
        assert_eq!(
            buffered.read_chunk().map(|chunk| chunk.to_vec()),
            Some(b"one".to_vec())
        );

        let mut minimal = Minimal::default();
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let (rewindable, read, rewound, buffer) =
            read_rewind_and_close(&mut minimal, &cancelled, Some(Cancelled)).await;
        assert!(!rewindable && !rewound);
        assert!(matches!(read, Err(Cancelled)));
        assert!(buffer.is_empty());
        assert_eq!(minimal.reads, 0);
        assert!(matches!(minimal.closed, Some(Some(Cancelled))));
    });
}

#[test]
fn static_bodies_reject_precancelled_reads() {
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let mut buffer = BufferList::new();
    assert!(matches!(
        block_on(EmptyBody.read(&mut buffer, usize::MAX, &cancelled)),
        Err(Cancelled)
    ));
    let mut head = HeadBody::new(Some(5));
    let mut buffer = BufferList::new();
    assert!(matches!(
        block_on(head.read(&mut buffer, usize::MAX, &cancelled)),
        Err(Cancelled)
    ));
    let mut buffer = BufferList::new();
    let next = block_on(head.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert!(buffer.is_empty() && next == Read::ended());
}

#[test]
fn closing_a_head_body_preserves_its_length_and_completion() {
    let mut head = HeadBody::new(Some(5));
    head.close(Some(Cancelled));
    assert_eq!(head.length(), Some(5));
    assert!(head.is_empty());
    let mut buffer = BufferList::new();
    let next = block_on(head.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert!(buffer.is_empty() && next.is_end());
}
