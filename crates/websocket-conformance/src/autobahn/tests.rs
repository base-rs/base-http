// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Script, Writes, fragments};
use crate::model::frame::opcode;
use crate::model::{Bytes, Frame};
use base_conformance::{Role, Split, Step};
use std::num::NonZeroUsize;

/// How each of `steps` that sends is split.
fn splits(steps: &[Step<crate::WebSocket>]) -> Vec<Split> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Send(transmission) => Some(transmission.split.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn chops_each_frame_in_a_transmission_of_its_own() {
    let frames = [
        Frame::text("ab"),
        Frame::binary(Bytes::repeat(b"x", 126)),
        Frame::CloseReply("close"),
    ];
    let steps = Script::new(Role::Server)
        .chop(frames, 100)
        .steps([])
        .wait(std::time::Duration::ZERO)
        .into_steps();
    let every = Split::Every(NonZeroUsize::new(100).unwrap());
    assert_eq!(splits(&steps), [every.clone(), every.clone(), every]);
}

#[test]
fn writes_as_a_case_says() {
    let frames = || [Frame::text("a"), Frame::text("b")];
    let count = |writes| {
        splits(
            &Script::new(Role::Server)
                .write(frames(), writes)
                .into_steps(),
        )
        .len()
    };
    assert_eq!(
        [
            count(Writes::Together),
            count(Writes::Each),
            count(Writes::Bytes)
        ],
        [1, 2, 2]
    );
}

#[test]
fn fragments_messages() {
    let frames = fragments(opcode::TEXT, "abcde", 2);
    assert_eq!(
        frames,
        [
            Frame::text("ab").fin(false),
            Frame::continuation("cd").fin(false),
            Frame::continuation("e")
        ]
    );
    assert_eq!(fragments(opcode::BINARY, "", 2), [Frame::binary("")]);
    // A payload no longer than a fragment is sent whole; one that fragments fill exactly is followed by an empty last frame, as Autobahn's `sendMessage` sends it.
    assert_eq!(fragments(opcode::TEXT, "ab", 2), [Frame::text("ab")]);
    assert_eq!(
        fragments(opcode::TEXT, "abcd", 2),
        [
            Frame::text("ab").fin(false),
            Frame::continuation("cd").fin(false),
            Frame::continuation("")
        ]
    );
}
