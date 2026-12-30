// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Senders waiting for room in the connection's output, in the order they
//! came. When the writer takes the output, the senders at the front are
//! woken, as many as the room it made admits, each expected to take a
//! frame of it; one that takes its turn, or gives it up, admits the next
//! while room is left, and one that finds the output full again keeps its
//! place at the front. A sender that comes while others wait, or while the
//! room left is held for those woken, goes to the back. So the room is
//! shared round-robin, and a turn wakes the few senders that can use it,
//! rather than every sender for each.
//!
//! A stream has one sender waiting for room at a time, as it has one for
//! credit: its place and its waker are the stream's, and a second sender
//! would take the first's waker.
//!
//! A sender woken for its turn is to be polled, or dropped: until it is, the
//! room it was woken for is held for it, until the writer next takes the
//! output, and while those woken and unpolled hold all the room left and the
//! writer has nothing else to take, the senders behind them wait. The
//! server's responses are polled by base-http, but an application drives a
//! switched stream's `StreamOutput` and a client's upload through
//! `WritableBody`, whose documentation, and that of the public sends that
//! wait here, `Driver::send`, `Driver::send_response` and `StreamOutput`,
//! says so.

use super::{Driver, OUTPUT_SIZE_LIMIT, State, send::output_is_full};
use crate::frame::StreamId;
use std::{
    collections::VecDeque,
    task::{Context, Poll},
};

/// A stream's place among the senders waiting for room.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Room {
    /// Not waiting for room.
    #[default]
    Clear,
    /// Waiting in the queue, to send data, or only for room, as a flush does.
    Queued(Wait),
    /// Woken for its turn and not yet polled: expected to take `share` of the
    /// room the writer made in `round`.
    Woken { share: usize, round: usize },
}

/// What a sender waits for room to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wait {
    /// Send data, which needs credit too.
    Send,
    /// Nothing more than see room, as a switched stream's flush.
    Flush,
}

/// The senders waiting for room, and what those woken are expected to take.
#[derive(Debug, Default)]
pub(super) struct Queue {
    waiting: VecDeque<StreamId>,
    // The room the senders woken in this round, and not yet polled, are
    // expected to take.
    reserved: usize,
    // The writer's turns, so that a turn's reservations end with it: a woken
    // sender that is neither polled nor dropped holds its share until the
    // writer next takes the output, which on a connection with nothing else
    // to send is never, so the senders behind it wait for it (the module's
    // contract).
    round: usize,
    // The woken senders that found the output full again since the last
    // wake, back at the front of the queue in the order they came back.
    returned_count: usize,
    // The streams queued or woken, so that while there are none, as with a
    // single sender, a sender finding room checks no entry.
    entered_count: usize,
}

impl Queue {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.waiting.len()
    }

    /// The streams waiting, first first.
    #[cfg(test)]
    pub(super) fn order(&self) -> Vec<StreamId> {
        self.waiting.iter().copied().collect()
    }
}

impl State {
    /// Whether the output has room that no sender waits for, which any
    /// sender may take at once.
    #[inline(always)]
    pub(super) fn has_free_room(&mut self) -> bool {
        self.room.entered_count == 0 && !output_is_full(self)
    }

    /// Wait for room in the output for `id`, which may send its data, or
    /// only flush, once the output is below its limit: ready once it is and
    /// it is `id`'s turn. `id` must have an entry.
    #[inline(always)]
    pub(super) fn poll_room(
        &mut self,
        id: StreamId,
        wait: Wait,
        context: &Context<'_>,
    ) -> Poll<()> {
        let full = output_is_full(self);
        if !full && self.room.entered_count == 0 {
            return Poll::Ready(());
        }
        self.poll_queued_room(id, wait, full, context)
    }

    // Wait for room while other senders wait for it too, or the output is
    // full.
    fn poll_queued_room(
        &mut self,
        id: StreamId,
        wait: Wait,
        full: bool,
        context: &Context<'_>,
    ) -> Poll<()> {
        let entry = self
            .streams
            .get_mut(&id)
            .expect("a sender waiting for room has its entry");
        match entry.room {
            // Its turn has not come: those woken before it are expected to
            // take the room there is.
            Room::Queued(_) => {
                entry.room_waker.clone_from(context.waker());
                Poll::Pending
            }
            Room::Woken { share, round } if full => {
                // The room went to others: it keeps its turn, first in line.
                entry.room = Room::Queued(wait);
                entry.room_waker.clone_from(context.waker());
                self.room.release(share, round);
                self.room.waiting.insert(self.room.returned_count, id);
                self.room.returned_count += 1;
                Poll::Pending
            }
            // A newcomer goes after those waiting, and leaves the room the
            // woken are expected to take to them.
            Room::Clear
                if !full
                    && self.room.waiting.is_empty()
                    && self.room.reserved < OUTPUT_SIZE_LIMIT - self.connection.output().len() =>
            {
                Poll::Ready(())
            }
            Room::Clear => {
                entry.room = Room::Queued(wait);
                entry.room_waker.clone_from(context.waker());
                self.room.waiting.push_back(id);
                self.room.entered_count += 1;
                Poll::Pending
            }
            Room::Woken { share, round } => {
                entry.room = Room::Clear;
                self.room.entered_count -= 1;
                self.room.release(share, round);
                self.admit();
                Poll::Ready(())
            }
        }
    }

    /// `id` no longer waits for room: it took its turn, or gave it up. A
    /// turn it was woken for and did not take passes to the next sender.
    #[inline(always)]
    pub(super) fn leave_room(&mut self, id: StreamId) {
        if self.room.entered_count != 0 {
            self.clear_room(id, false);
        }
    }

    /// Take `id` out of the queue for a reason of its stream's, as a reset,
    /// waking it to see the reason.
    pub(super) fn interrupt_room(&mut self, id: StreamId) {
        self.clear_room(id, true);
    }

    fn clear_room(&mut self, id: StreamId, wake: bool) {
        if self.room.entered_count == 0 {
            return;
        }
        let Some(entry) = self.streams.get_mut(&id) else {
            return;
        };
        let room = std::mem::take(&mut entry.room);
        if room != Room::Clear {
            self.room.entered_count -= 1;
        }
        match room {
            Room::Clear => {}
            Room::Queued(_) => {
                if wake {
                    entry.room_waker.wake_by_ref();
                }
                // Rare: a queued sender leaves through a reset, a loss of
                // credit or a wait given up, not through its turn.
                let position = self
                    .room
                    .waiting
                    .iter()
                    .position(|queued| *queued == id)
                    .expect("a queued sender is in the queue");
                self.room.waiting.remove(position);
                if position < self.room.returned_count {
                    self.room.returned_count -= 1;
                }
            }
            // A woken sender is polled already, or is gone.
            Room::Woken { share, round } => {
                self.room.release(share, round);
                self.admit();
            }
        }
    }

    /// The writer took the output, making room: a new round begins, which
    /// wakes those whose turn it is.
    #[inline(always)]
    pub(super) fn made_room(&mut self) {
        self.room.round = self.room.round.wrapping_add(1);
        self.room.reserved = 0;
        if !self.room.waiting.is_empty() {
            self.admit();
        }
    }

    /// The connection ended: every waiting sender is woken to learn it.
    pub(super) fn end_room(&mut self) {
        for entry in self.streams.values_mut() {
            if std::mem::take(&mut entry.room) != Room::Clear {
                entry.room_waker.wake_by_ref();
            }
        }
        self.room.waiting.clear();
        self.room.reserved = 0;
        self.room.returned_count = 0;
        self.room.entered_count = 0;
    }

    // Wake the senders at the front, in order, while the output's room is
    // more than those already woken are expected to take: a frame each, or
    // the stream's credit when that is less. A sender of data whose stream
    // has no credit now waits for credit instead, as it would find on its
    // poll, without a wake.
    fn admit(&mut self) {
        let room = OUTPUT_SIZE_LIMIT.saturating_sub(self.connection.output().len());
        let frame_size = self.connection.remote_settings().frame_size_limit as usize;
        while self.room.reserved < room
            && let Some(id) = self.room.waiting.pop_front()
        {
            self.room.returned_count = self.room.returned_count.saturating_sub(1);
            let capacity = self.connection.send_capacity(id);
            let entry = self
                .streams
                .get_mut(&id)
                .expect("a queued sender's stream has its entry");
            match entry.room {
                Room::Queued(Wait::Send) if capacity == 0 => {
                    entry.room = Room::Clear;
                    self.room.entered_count -= 1;
                    entry.sender = Some(entry.room_waker.clone());
                }
                Room::Queued(wait) => {
                    let share = match wait {
                        Wait::Send => capacity.min(frame_size),
                        Wait::Flush => frame_size,
                    };
                    entry.room = Room::Woken {
                        share,
                        round: self.room.round,
                    };
                    self.room.reserved += share;
                    entry.room_waker.wake_by_ref();
                }
                Room::Clear | Room::Woken { .. } => {
                    unreachable!("only a queued sender is in the queue")
                }
            }
        }
    }
}

impl Queue {
    // A woken sender's turn ended: its share returns, if its round has not.
    fn release(&mut self, share: usize, round: usize) {
        if round == self.round {
            self.reserved -= share;
        }
    }
}

/// A wait for room for `id`, which, dropped while it waits, as when it is
/// cancelled, leaves the queue, passing on a turn it was woken for.
pub(super) struct RoomWait<'d> {
    driver: &'d Driver,
    id: StreamId,
    waiting: bool,
}

impl<'d> RoomWait<'d> {
    pub(super) fn new(driver: &'d Driver, id: StreamId) -> Self {
        Self {
            driver,
            id,
            waiting: false,
        }
    }

    /// Note how the wait's poll ended: one pending may have queued it.
    pub(super) fn polled<T>(&mut self, poll: Poll<T>) -> Poll<T> {
        self.waiting = poll.is_pending();
        poll
    }
}

impl Drop for RoomWait<'_> {
    fn drop(&mut self) {
        if self.waiting {
            self.driver.lock().leave_room(self.id);
        }
    }
}
