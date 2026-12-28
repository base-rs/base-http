// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Decode frames from arbitrary input: the decoder must never panic, must
//! take no more than it was given, and must decide a frame's fate the same
//! way whether its bytes arrive at once or one more at a time.

#![no_main]

use base_http2::frame::{self, FrameHeader, HEADER_SIZE};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| {
    let Some((&limit, mut input)) = input.split_first() else {
        return;
    };
    // Limits from the smallest a peer may advertise to well past most frames
    // here.
    let limit = *frame::FRAME_SIZE_LIMIT_RANGE.start() + u32::from(limit) * 64;
    loop {
        match frame::decode(input, limit) {
            Ok(Some((_, size))) => {
                assert!(size >= HEADER_SIZE && size <= input.len());
                let header = FrameHeader::parse(input[..HEADER_SIZE].try_into().unwrap());
                assert_eq!(size, HEADER_SIZE + header.payload_size as usize);
                // Every shorter prefix waits for more.
                for end in [0, HEADER_SIZE - 1, size - 1] {
                    if end < size {
                        assert!(matches!(frame::decode(&input[..end], limit), Ok(None)));
                    }
                }
                input = &input[size..];
            }
            Ok(None) => return,
            Err(_) => {
                // An error is found once the frame is whole, or from its header.
                assert!(input.len() >= HEADER_SIZE);
                return;
            }
        }
    }
});
