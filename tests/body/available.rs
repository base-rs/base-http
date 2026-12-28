// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::body::{
    Available, BufferList, BufferedBody, EmptyBody, HeadBody, Read, ReadableBody,
};

// Check `available` against what the next `try_read` does at every limit,
// on a copy of `body`, by the rule `Available` states.
fn check<B: ReadableBody + Clone>(body: &B)
where
    B::Error: std::fmt::Debug,
{
    let available = body.available();
    for limit in [0, 1, 2, 3, 4, 5, 6, 100, usize::MAX] {
        let mut copy = body.clone();
        let mut buffer = BufferList::new();
        buffer.extend(b"before");
        let read = copy.try_read(&mut buffer, limit).unwrap();
        if !available.is_known() {
            continue;
        }
        let read = read.expect("a promised read");
        let size = available.size.min(limit);
        assert_eq!((read.size, buffer.len() - 6), (size, size), "at {limit}");
        if available.end && limit >= available.size {
            assert_eq!(read, Read::last(size, None), "at {limit}");
        } else if limit < available.size {
            assert!(!read.is_end(), "at {limit}");
        }
    }
}

#[test]
fn a_buffered_body_promises_the_rest_of_its_next_chunk() {
    let mut body = BufferedBody::new([
        b"".to_vec(),
        b"hello".to_vec(),
        b"".to_vec(),
        b"world".to_vec(),
        b"".to_vec(),
    ]);
    assert_eq!(body.available(), Available::more(5));
    let mut buffer = BufferList::new();
    let mut promised = Vec::new();
    loop {
        check(&body);
        promised.push(body.available());
        let read = body.try_read(&mut buffer, 3).unwrap().unwrap();
        if read.is_end() {
            break;
        }
    }
    assert_eq!(
        promised,
        [
            Available::more(5),
            Available::more(2),
            Available::last(5),
            Available::last(2),
        ]
    );
    // After the end, and once closed, the end again.
    assert_eq!(body.available(), Available::last(0));
    check(&body);
    assert!(body.rewind());
    body.close(None);
    assert_eq!(body.available(), Available::last(0));
    check(&body);
}

#[test]
fn a_buffered_body_with_no_data_promises_its_end() {
    for body in [BufferedBody::default(), BufferedBody::new([b"".to_vec()])] {
        assert_eq!(body.available(), Available::last(0));
        check(&body);
    }
}

#[test]
fn empty_and_head_bodies_promise_their_end() {
    assert_eq!(EmptyBody.available(), Available::last(0));
    check(&EmptyBody);
    let head = HeadBody::new(Some(10));
    assert_eq!(head.available(), Available::last(0));
    check(&head);
}

#[test]
fn availability_is_unknown_by_default_and_forwarded_by_reference() {
    assert_eq!(Available::default(), Available::UNKNOWN);
    assert!(!Available::UNKNOWN.is_known());
    assert!(Available::last(0).is_known() && Available::more(1).is_known());
    let mut body = BufferedBody::from("hello");
    assert_eq!(ReadableBody::available(&&mut body), Available::last(5));
}
