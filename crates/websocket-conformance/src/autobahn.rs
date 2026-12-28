// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Autobahn|Testsuite's case vocabulary in the suite's steps: how its fuzzer sends frames, and how it judges what it receives and how the connection closes.
//!
//! Autobahn records every message, ping and pong it receives, and compares the list with each of the case's expected lists when the connection is lost; its `expectedClose` says who closes the connection, with which codes, and whether the closing handshake must be clean. The steps here judge the same as they arrive:
//!
//! - When the fuzzer closes (`closedByMe`), the records must arrive in the case's time, after which the fuzzer sends a close with the first code, and the implementation must reply within Autobahn's closing handshake timeout of 1 s.
//! - When the implementation fails the connection, a close with one of the codes, or with none, must follow the records in the case's time, or, when the case does not require a clean close, the transport closing. The fuzzer replies with the code it received.
//! - A server must then close the TCP connection within Autobahn's server connection drop timeout of 1 s ([RFC 6455 §7.1.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.1.1)).
//!
//! Autobahn grades a failure as `FAILED`, `WRONG CODE`, `UNCLEAN` or `FAILED BY CLIENT`; the suite fails each, naming Autobahn's grade in the reason.

use crate::model::frame::opcode;
use crate::model::{Bytes, Frame, encode};
use crate::{Offer, Pattern, Record, WebSocket};
use base_conformance::{
    Alternative, Case, Expected, Flow, Level, Origin, Reason, Role, Section, Session, Step, Then,
    Transmission, Verdict, connect, earn, end, expect_nothing_for, on, on_closed, open, proceed,
    send, send_bytes, transmit, wait, within,
};
use std::time::Duration;

/// Autobahn's closing handshake timeout, and its server connection drop timeout.
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The name under which the implementation's close code is captured, for the peer's reply.
const CLOSE: &str = "close";

/// `CLOSE_STATUS_CODE_NORMAL`.
pub const NORMAL: u16 = 1000;
/// `CLOSE_STATUS_CODE_PROTOCOL_ERROR`.
pub const PROTOCOL_ERROR: u16 = 1002;
/// `CLOSE_STATUS_CODE_INVALID_PAYLOAD`.
pub const INVALID_PAYLOAD: u16 = 1007;

/// A case ported from Autobahn's case `autobahn`, for the implementation in `role`, checking `text` of RFC 6455's section `section` at `level`.
pub fn case(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    section: &'static str,
    level: Level,
    text: &'static str,
) -> Case<WebSocket> {
    informational(role, identifier, autobahn).reference(
        Section::new("RFC 6455", section),
        level,
        text,
    )
}

/// An informational case ported from Autobahn's case `autobahn`, whose behaviour no requirement states.
///
/// Autobahn runs each case against servers and clients, and a case is named by its role and identifier, so the server's case and the client's share `identifier`.
pub fn informational(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
) -> Case<WebSocket> {
    Case::new(identifier, role).origin(Origin::upstream("Autobahn", autobahn))
}

/// One of a case's expected lists of records, with the verdict it earns: Autobahn's `expected[Case.OK]` or `expected[Case.NON_STRICT]`.
#[derive(Clone, Debug)]
pub struct Outcome {
    verdict: Verdict,
    records: Vec<Record>,
}

/// Records that pass.
pub fn ok(records: impl IntoIterator<Item = Record>) -> Outcome {
    Outcome {
        verdict: Verdict::Pass,
        records: records.into_iter().collect(),
    }
}

/// Records that conform, but not in the preferred way, for `reason`.
pub fn non_strict(records: impl IntoIterator<Item = Record>, reason: &'static str) -> Outcome {
    Outcome {
        verdict: Verdict::non_strict(reason),
        records: records.into_iter().collect(),
    }
}

/// A text message.
pub fn text(payload: impl Into<Bytes>) -> Record {
    Record::Text(payload.into())
}

/// A binary message.
pub fn binary(payload: impl Into<Bytes>) -> Record {
    Record::Binary(payload.into())
}

/// A pong.
pub fn pong(payload: impl Into<Bytes>) -> Record {
    Record::Pong(payload.into())
}

/// The frames of a message of `opcode`, in fragments of at most `size` bytes, as Autobahn's `sendMessage` with `fragmentSize` sends it: with an empty last frame when `size` divides a payload longer than it.
pub fn fragments(opcode: u8, payload: impl Into<Bytes>, size: usize) -> Vec<Frame> {
    let payload = payload.into();
    let ranges = crate::model::frame::fragments(payload.len(), size);
    let last = ranges.len() - 1;
    ranges
        .into_iter()
        .enumerate()
        .map(|(index, range)| {
            let code = if index == 0 {
                opcode
            } else {
                opcode::CONTINUATION
            };
            Frame::new(code, payload.slice(range.start, range.end)).fin(index == last)
        })
        .collect()
}

/// How the peer writes a case's frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Writes {
    /// Together, in one write, as frames sent in one turn of the fuzzer's reactor leave.
    Together,
    /// Each in a write of its own, as `sync = True` does.
    Each,
    /// A byte at a time, as `chopsize = 1` does.
    Bytes,
}

/// What the peer does in a case, built as Autobahn's fuzzer does it, for the implementation in a role.
pub struct Script {
    role: Role,
    steps: Vec<Step<WebSocket>>,
}

impl Script {
    /// A script that opens the connection.
    pub fn new(role: Role) -> Self {
        Self::opened(role, Offer::None)
    }

    /// A script that opens the connection with `offer`.
    pub fn opened(role: Role, offer: Offer) -> Self {
        Self {
            role,
            steps: vec![open(offer)],
        }
    }

    /// A script that opens the transport and runs `handshake`, the case's own opening handshake, in place of the suite's.
    pub fn connected(role: Role, handshake: impl IntoIterator<Item = Step<WebSocket>>) -> Self {
        let mut steps = vec![connect()];
        steps.extend(handshake);
        Self { role, steps }
    }

    /// Sends `frames` in one write, as the fuzzer's frames sent in one turn of its reactor leave together.
    pub fn send(mut self, frames: impl IntoIterator<Item = Frame>) -> Self {
        let transmission = frames
            .into_iter()
            .fold(Transmission::new(), Transmission::frame);
        self.steps.push(transmit(transmission));
        self
    }

    /// Sends each of `frames` in a write of its own, as `sync = True` does.
    pub fn sync(mut self, frames: impl IntoIterator<Item = Frame>) -> Self {
        self.steps.extend(frames.into_iter().map(send));
        self
    }

    /// Sends each of `frames` in writes of at most `size` bytes, as `chopsize` does: it chops each frame on its own, so each is a transmission of its own, as `split_every` splits a transmission's bytes across its frames.
    pub fn chop(mut self, frames: impl IntoIterator<Item = Frame>, size: usize) -> Self {
        self.steps.extend(
            frames
                .into_iter()
                .map(|frame| transmit(Transmission::new().frame(frame).split_every(size))),
        );
        self
    }

    /// Sends `frames` as `writes` says.
    pub fn write(self, frames: impl IntoIterator<Item = Frame>, writes: Writes) -> Self {
        match writes {
            Writes::Together => self.send(frames),
            Writes::Each => self.sync(frames),
            Writes::Bytes => self.chop(frames, 1),
        }
    }

    /// Waits, as `continueLater` does.
    pub fn wait(mut self, duration: Duration) -> Self {
        self.steps.push(wait(duration));
        self
    }

    /// Adds `steps` as they are.
    pub fn steps(mut self, steps: impl IntoIterator<Item = Step<WebSocket>>) -> Self {
        self.steps.extend(steps);
        self
    }

    /// The fuzzer closes: `records` must arrive within `time`, the case's `killAfter` or `closeAfter`, after which the peer sends a close with `NORMAL`, which the implementation must answer with one of `codes`.
    pub fn closed_by_peer(
        mut self,
        time: Duration,
        records: impl IntoIterator<Item = Record>,
        codes: &[u16],
    ) -> Vec<Step<WebSocket>> {
        let records: Vec<Record> = records.into_iter().collect();
        assert!(
            !records.is_empty(),
            "a case whose fuzzer closes after nothing sends its own close, with `closed_after_sending`"
        );
        self.steps
            .push(within(time, [on(Pattern::Records(records), proceed())]));
        self.steps.push(send(Frame::close(codes[0], "")));
        self.closing(CLOSE_TIMEOUT, &[ok([])], codes, true, false)
    }

    /// The fuzzer has sent its own close among the frames, as a case with `suppressClose` does: one of `outcomes` must arrive within `time`, followed by a close with one of `codes`, or, unless `clean`, by the transport closing.
    pub fn closed_after_sending(
        self,
        time: Duration,
        outcomes: &[Outcome],
        codes: &[u16],
        clean: bool,
    ) -> Vec<Step<WebSocket>> {
        self.closing(time, outcomes, codes, clean, false)
    }

    /// The implementation must fail the connection: one of `outcomes` must arrive within `time`, followed by a close with one of `codes`, or with none, or, unless `clean`, by the transport closing; the peer replies to a close.
    pub fn failed(
        self,
        time: Duration,
        outcomes: &[Outcome],
        codes: &[u16],
        clean: bool,
    ) -> Vec<Step<WebSocket>> {
        self.closing(time, outcomes, codes, clean, true)
    }

    /// The case's steps, as they are so far, for a case that ends otherwise than Autobahn's do.
    pub fn into_steps(self) -> Vec<Step<WebSocket>> {
        self.steps
    }

    fn closing(
        mut self,
        time: Duration,
        outcomes: &[Outcome],
        codes: &[u16],
        clean: bool,
        reply: bool,
    ) -> Vec<Step<WebSocket>> {
        let continued = |outcome: &Outcome| earn(outcome.verdict.clone());
        self.steps.push(within(
            time,
            alternatives(outcomes, codes, clean, continued),
        ));
        if reply {
            self.steps.push(send(Frame::CloseReply(CLOSE)));
        }
        self.steps.extend(dropped_by_server(self.role));
        self.steps
    }
}

/// The alternatives of the expectation that ends a case: each outcome's records followed by a close with one of `codes`, capturing its code and then doing `then`, and, unless `clean`, followed by the transport closing, which ends the case with the outcome's verdict.
fn alternatives(
    outcomes: &[Outcome],
    codes: &[u16],
    clean: bool,
    then: impl Fn(&Outcome) -> Then,
) -> Vec<Alternative<WebSocket>> {
    // A case may list its code beside 1000, which may be 1000 itself.
    let mut unique = Vec::new();
    for code in codes {
        if !unique.contains(code) {
            unique.push(*code);
        }
    }
    let codes = &unique;
    let mut alternatives = Vec::new();
    for outcome in outcomes {
        alternatives.push(Alternative {
            expected: Expected::Pattern(Pattern::Closing {
                records: outcome.records.clone(),
                codes: codes.to_vec(),
            }),
            then: then(outcome),
            capture: Some(CLOSE),
        });
        if !clean {
            alternatives.push(on(
                Pattern::Dropped(outcome.records.clone()),
                end(outcome.verdict.clone()),
            ));
        }
    }
    alternatives
}

/// A server must close the TCP connection once the closing handshake is done; Autobahn's fuzzing client waits 1 s for it, and otherwise closes it itself, grading the case `FAILED BY CLIENT`.
fn dropped_by_server(role: Role) -> Option<Step<WebSocket>> {
    (role == Role::Server).then(|| {
        within(CLOSE_TIMEOUT, [on_closed(proceed())]).or_end(Verdict::Fail(
            Reason::new("the server closing the TCP connection")
                .with_expected(
                    "within 1 s of the closing handshake, as RFC 6455 §7.1.1 says it should",
                )
                .with_observed("it stayed open")
                .with_upstream_grade("FAILED BY CLIENT"),
        ))
    })
}

/// Autobahn's cases 6.4.1 to 6.4.4: a text message whose payload becomes invalid UTF-8 in its second part, sent a second after its first, with the third part a second later. The implementation must not fail the connection after the valid first part, should fail it within a second of the invalid part, and must have failed it within a second of the last part.
///
/// The case is a function because its continuation depends on when the implementation fails: after the second part, it closes the connection; after the third, it earns non-strict. An alternative of the case model either continues or ends the case, and cannot choose the steps that follow.
pub fn fail_fast(case: Case<WebSocket>, parts: [Part; 3]) -> Case<WebSocket> {
    let role = case.metadata().role;
    case.function("its continuation depends on when the implementation fails the connection, which an alternative cannot choose", move |session| {
        let [first, second, third] = parts.clone().map(|part| part.into_step(role));
        let opened = session.run_steps("step", &[open(Offer::None), first, expect_nothing_for(Duration::from_secs(1)), second]);
        if let Flow::End(verdict) = opened {
            return verdict;
        }
        let codes = [INVALID_PAYLOAD];
        let early = within(Duration::from_secs(1), alternatives(&[ok([])], &codes, false, |_| end(Verdict::Pass))).or_continue();
        match session.run_steps("fail-fast step", &[early]) {
            Flow::End(Verdict::Pass) if session.captures().get(CLOSE).is_some() => finish(session, role, Verdict::Pass),
            Flow::End(verdict) => verdict,
            Flow::Continue(_) => {
                let late = non_strict([], "the implementation failed the connection only once the message's last part arrived, not as soon as its payload became invalid UTF-8");
                let flow = session.run_steps("late step", &[third, within(Duration::from_secs(1), alternatives(&[late], &codes, false, |outcome| end(outcome.verdict.clone())))]);
                match flow {
                    Flow::End(verdict @ Verdict::NonStrict(_)) if session.captures().get(CLOSE).is_some() => finish(session, role, verdict),
                    Flow::Continue(verdict) | Flow::End(verdict) => verdict,
                }
            }
        }
    })
}

/// Autobahn's cases that write a valid text message and then invalid frames a byte at a time, 3.4, 4.1.5 and 4.2.5, in lockstep: the pieces of `message`, then its `echo`, awaited for `time`, and only then the pieces of `invalid`, after which the implementation must fail the connection within `time`, with a close with one of `codes` or with none, or by closing the transport.
///
/// Autobahn writes every piece without waiting for anything from the implementation, so whether the echo comes before the failure depends on how the implementation's reads fall, and the suite's back-to-back writes make the failure likelier still. A fixed pause would only make the order likely; the echo, the only thing the peer can observe of the implementation's handling, decides it. Autobahn's expectations are kept: a connection failed after the echo passes, as does one failed after a late echo; one failed without it earns `unechoed`'s verdict, whether it was failed after the invalid frames or before them, on the message alone, which Autobahn cannot tell apart. The cases writing the same frames together or each in a write of its own still allow either outcome as the reads fall.
///
/// The case is a function because the outcomes after the invalid frames depend on whether the echo arrived, which an alternative cannot choose.
pub fn lockstep(
    case: Case<WebSocket>,
    message: Frame,
    echo: Record,
    invalid: Vec<Frame>,
    time: Duration,
    unechoed: Outcome,
    codes: &'static [u16],
) -> Case<WebSocket> {
    let role = case.metadata().role;
    case.function("the outcomes after the invalid frames depend on whether the echo of the valid message arrived before them, which an alternative cannot choose", move |session| {
        // The echo, or a failure without it, as Autobahn grades one failed before the invalid frames arrive.
        let mut echoed = vec![on(Pattern::Records(vec![echo.clone()]), end(Verdict::Pass))];
        echoed.extend(alternatives(std::slice::from_ref(&unechoed), codes, false, |outcome| end(outcome.verdict.clone())));
        let message = Script::new(role).chop([message.clone()], 1).steps([within(time, echoed).or_continue()]).into_steps();
        let outcomes = match session.run_steps("step", &message) {
            Flow::End(Verdict::Pass) => vec![ok([])],
            Flow::End(verdict) if session.captures().get(CLOSE).is_some() => return finish(session, role, verdict),
            Flow::End(verdict) => return verdict,
            // The opening, offering nothing, earns nothing but a pass.
            Flow::Continue(_) => vec![ok([echo.clone()]), unechoed.clone()],
        };
        let invalid = Script { role, steps: Vec::new() }.chop(invalid.clone(), 1).failed(time, &outcomes, codes, false);
        match session.run_steps("step after the message", &invalid) {
            Flow::Continue(verdict) | Flow::End(verdict) => verdict,
        }
    })
}

/// Replies to the implementation's close and waits for a server to close the TCP connection, keeping `verdict` unless that fails.
fn finish(session: &mut Session<'_, WebSocket>, role: Role, verdict: Verdict) -> Verdict {
    let mut steps = vec![send(Frame::CloseReply(CLOSE))];
    steps.extend(dropped_by_server(role));
    match session.run_steps("closing step", &steps) {
        Flow::Continue(Verdict::Pass) => verdict,
        Flow::Continue(worse) | Flow::End(worse) => worse,
    }
}

/// A part of a fail-fast case's message: a frame, or a piece of one frame's bytes.
#[derive(Clone, Debug)]
pub enum Part {
    /// A whole frame.
    Frame(Frame),
    /// The bytes of a final text frame of `payload` that carry `range` of the payload, with the frame's header when the range starts it, as Autobahn's `sendMessageFrameData` sends a frame in pieces.
    Piece {
        payload: Bytes,
        range: std::ops::Range<usize>,
    },
}

impl Part {
    fn into_step(self, role: Role) -> Step<WebSocket> {
        match self {
            Self::Frame(frame) => send(frame),
            Self::Piece { payload, range } => {
                let bytes = encode(&Frame::text(payload.clone()), role);
                let header = bytes.len() - payload.len();
                let start = if range.start == 0 {
                    0
                } else {
                    header + range.start
                };
                send_bytes(bytes[start..header + range.end].to_vec())
            }
        }
    }
}

#[cfg(test)]
mod tests;
