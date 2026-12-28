// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Streams by identifier, without hashing.
//!
//! A peer chooses the identifiers of the streams it opens, so a hashed map
//! is open to flooding with colliding identifiers. Identifiers only increase
//! instead (RFC 9113 §5.1.1): a server's streams are the client's, accepted
//! only above the last (`last_remote`); a client's are its own, from
//! `next_local`; and push, which would add the other parity, is refused.
//! So a stream is found by binary search over the identifiers in order,
//! guessed first from the oldest's, and a new one goes at the end.
//!
//! Removing a stream marks its place, keeping its identifier, so the order
//! stays sorted without shifting the rest: a peer closing its oldest stream
//! first, with as many open as it is allowed, shifts nothing. Marks at either
//! end are dropped at once, and the rest are compacted when they outnumber
//! the streams.
//!
//! With `n` streams present, whatever their identifiers or the order they
//! are removed in:
//! - a lookup costs O(log n) comparisons, and O(1) for the stream found last
//!   or one whose identifier the guess finds;
//! - inserting above every identifier present costs O(1) amortised, and
//!   below one O(n), which neither initiator's streams do;
//! - removing costs O(1) amortised;
//! - the order holds at most `2n + 1` places, and the values at most as many
//!   as were ever present at once.

use crate::frame::StreamId;
use std::sync::atomic::{AtomicU64, Ordering};

// A place whose stream was removed.
const REMOVED: u32 = u32::MAX;

// No stream found last: stream 0, which is never present.
const NOTHING: u64 = 0;

pub(crate) struct StreamMap<V> {
    // Identifiers in increasing order, each with its value's slot or
    // `REMOVED`, from `start`: the places before it were removed.
    order: Vec<(StreamId, u32)>,
    start: usize,
    // The places from `start` on that were removed.
    removed: usize,
    // The values, by slot. Identifiers are 31 bits, so there are fewer slots
    // than `REMOVED`.
    slots: Vec<Option<(StreamId, V)>>,
    free: Vec<u32>,
    // The stream found last, and its slot: an atomic with relaxed ordering,
    // which costs what a `Cell` does but leaves the map `Sync`.
    last: AtomicU64,
}

impl<V> Default for StreamMap<V> {
    fn default() -> Self {
        Self {
            order: Vec::new(),
            start: 0,
            removed: 0,
            slots: Vec::new(),
            free: Vec::new(),
            last: AtomicU64::new(NOTHING),
        }
    }
}

impl<V> StreamMap<V> {
    fn places(&self) -> &[(StreamId, u32)] {
        &self.order[self.start..]
    }

    // Where `id` is, or would go, from `start`.
    #[inline]
    fn position(&self, id: StreamId) -> Result<usize, usize> {
        let places = self.places();
        if let Some(&(first, _)) = places.first() {
            // Consecutive streams of one initiator are 2 apart, and removed
            // ones keep their places.
            let guess = (id.get().wrapping_sub(first.get()) / 2) as usize;
            if places.get(guess).is_some_and(|&(at, _)| at == id) {
                return Ok(guess);
            }
        }
        places.binary_search_by_key(&id, |&(id, _)| id)
    }

    #[inline]
    fn find(&self, id: StreamId) -> Option<usize> {
        let last = self.last.load(Ordering::Relaxed);
        if (last >> 32) as u32 == id.get() {
            return Some(last as u32 as usize);
        }
        let slot = self.places()[self.position(id).ok()?].1;
        if slot == REMOVED {
            return None;
        }
        self.remember(id, slot);
        Some(slot as usize)
    }

    fn remember(&self, id: StreamId, slot: u32) {
        self.last.store(
            u64::from(id.get()) << 32 | u64::from(slot),
            Ordering::Relaxed,
        );
    }

    pub(crate) fn len(&self) -> usize {
        self.order.len() - self.start - self.removed
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn get(&self, id: &StreamId) -> Option<&V> {
        let slot = self.find(*id)?;
        self.slots[slot].as_ref().map(|(_, value)| value)
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, id: &StreamId) -> Option<&mut V> {
        let slot = self.find(*id)?;
        self.slots[slot].as_mut().map(|(_, value)| value)
    }

    /// Insert `value` as `id`'s, returning the value it replaces.
    #[inline]
    pub(crate) fn insert(&mut self, id: StreamId, value: V) -> Option<V> {
        self.put(id, || value).1
    }

    /// Insert the value `make` makes as `id`'s, making it where it is kept,
    /// and return it there; a value it replaces is dropped.
    #[inline]
    pub(crate) fn insert_with(&mut self, id: StreamId, make: impl FnOnce() -> V) -> &mut V {
        let (slot, _) = self.put(id, make);
        match &mut self.slots[slot as usize] {
            Some((_, value)) => value,
            None => unreachable!("the slot was just filled"),
        }
    }

    // Insert the value `make` makes as `id`'s, returning its slot and the
    // value it replaces.
    #[inline]
    fn put(&mut self, id: StreamId, make: impl FnOnce() -> V) -> (u32, Option<V>) {
        let start = self.start;
        let place = match self.order.last() {
            // Places remain when the last does: removing every stream
            // compacts the order to nothing.
            Some(&(last, _)) if last >= id => match self.position(id) {
                Ok(index) => {
                    let slot = self.order[start + index].1;
                    if slot != REMOVED {
                        let previous = self.slots[slot as usize].replace((id, make()));
                        return (slot, previous.map(|(_, value)| value));
                    }
                    Ok(start + index)
                }
                Err(index) => Err(start + index),
            },
            _ => Err(self.order.len()),
        };
        // Nothing changes until `make` returns, so that a panic in it leaves
        // the map as it was.
        let slot = match self.free.last() {
            Some(&slot) => {
                self.slots[slot as usize] = Some((id, make()));
                self.free.pop();
                slot
            }
            None => {
                self.slots.push(Some((id, make())));
                (self.slots.len() - 1) as u32
            }
        };
        match place {
            Ok(index) => {
                self.removed -= 1;
                self.order[index].1 = slot;
            }
            Err(index) => self.order.insert(index, (id, slot)),
        }
        self.remember(id, slot);
        (slot, None)
    }

    #[inline]
    pub(crate) fn remove(&mut self, id: &StreamId) -> Option<V> {
        let slot = self.vacate(*id)?;
        self.slots[slot as usize].take().map(|(_, value)| value)
    }

    /// Remove `id`'s value, dropping it where it is rather than moving it
    /// out.
    #[inline]
    pub(crate) fn discard(&mut self, id: &StreamId) {
        if let Some(slot) = self.vacate(*id) {
            self.slots[slot as usize] = None;
        }
    }

    // Remove `id`'s place, returning the slot that holds its value.
    #[inline]
    fn vacate(&mut self, id: StreamId) -> Option<u32> {
        let index = self.start + self.position(id).ok()?;
        let slot = std::mem::replace(&mut self.order[index].1, REMOVED);
        if slot == REMOVED {
            return None;
        }
        self.removed += 1;
        self.free.push(slot);
        if (self.last.load(Ordering::Relaxed) >> 32) as u32 == id.get() {
            self.last.store(NOTHING, Ordering::Relaxed);
        }
        while self
            .order
            .get(self.start)
            .is_some_and(|&(_, slot)| slot == REMOVED)
        {
            self.start += 1;
            self.removed -= 1;
        }
        while self.order.len() > self.start
            && self.order.last().is_some_and(|&(_, slot)| slot == REMOVED)
        {
            self.order.pop();
            self.removed -= 1;
        }
        // Compact once the places removed outnumber the streams: after `n`
        // more removals at most, each paying for one place moved.
        if self.start + self.removed > self.len() {
            self.order.drain(..self.start);
            self.order.retain(|&(_, slot)| slot != REMOVED);
            self.start = 0;
            self.removed = 0;
        }
        Some(slot)
    }

    /// The identifiers, in increasing order.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &StreamId> {
        self.places()
            .iter()
            .filter(|&&(_, slot)| slot != REMOVED)
            .map(|(id, _)| id)
    }

    /// The streams, in no particular order.
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (StreamId, &mut V)> {
        self.slots
            .iter_mut()
            .filter_map(|entry| entry.as_mut().map(|(id, value)| (*id, value)))
    }

    /// The values, in no particular order.
    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.iter_mut().map(|(_, value)| value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn id(value: u32) -> StreamId {
        StreamId::new(value)
    }

    // A xorshift generator, so each run is the same.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: u32) -> u32 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % u64::from(bound)) as u32
        }
    }

    fn check(map: &StreamMap<u32>, model: &BTreeMap<StreamId, u32>) {
        assert_eq!(map.len(), model.len());
        assert_eq!(map.is_empty(), model.is_empty());
        assert!(map.keys().eq(model.keys()));
        assert!(map.order.len() <= 2 * map.len() + 1);
        assert!(map.slots.len() - map.free.len() == map.len());
    }

    // Against an ordered map, with streams opened in order, sometimes
    // skipping identifiers, and closed in any order, now and then out of
    // order or twice.
    #[test]
    fn behaves_as_an_ordered_map() {
        for seed in 1..=8 {
            let mut random = Random(0x9e37_79b9_7f4a_7c15 ^ seed);
            let mut map = StreamMap::default();
            let mut model = BTreeMap::new();
            let mut next = 1;
            for step in 0..20_000 {
                let open = random.below(64) + 1;
                match random.below(16) {
                    0..=6 if model.len() < open as usize => {
                        next += 2 * (1 + random.below(4) * random.below(2) * random.below(64));
                        assert_eq!(map.insert(id(next), step), None);
                        model.insert(id(next), step);
                    }
                    0..=10 => {
                        let target = if model.is_empty() || random.below(8) == 0 {
                            id(random.below(next + 3) | 1)
                        } else {
                            // The oldest, mostly: as a flood closes them.
                            let index = if random.below(2) == 0 {
                                0
                            } else {
                                random.below(model.len() as u32) as usize
                            };
                            *model.keys().nth(index).unwrap()
                        };
                        // Half the removals discard the value instead.
                        if random.below(2) == 0 {
                            assert_eq!(map.remove(&target), model.remove(&target));
                        } else {
                            map.discard(&target);
                            model.remove(&target);
                        }
                    }
                    11 => {
                        // Below the last: replacing, or filling a place
                        // removed, or between two.
                        let target = id(random.below(next + 1) | 1);
                        assert_eq!(map.insert(target, step), model.insert(target, step));
                    }
                    _ => {
                        let target = id(random.below(next + 3) | 1);
                        assert_eq!(map.get(&target), model.get(&target));
                        if let Some(value) = map.get_mut(&target) {
                            *value += 1;
                            *model.get_mut(&target).unwrap() += 1;
                        }
                    }
                }
                check(&map, &model);
            }
            let mut values: Vec<_> = map.iter_mut().map(|(id, value)| (id, *value)).collect();
            values.sort_unstable();
            assert!(
                values
                    .into_iter()
                    .eq(model.iter().map(|(&id, &value)| (id, value)))
            );
            map.values_mut().for_each(|value| *value = 0);
            assert!(map.iter_mut().all(|(_, value)| *value == 0));
        }
    }

    // A peer at the limit that closes its oldest stream first moves no
    // place but on compaction, once every `n` removals.
    #[test]
    fn removing_the_oldest_first_moves_nothing_until_compacted() {
        let mut map = StreamMap::default();
        for stream in 0..1000 {
            map.insert(id(2 * stream + 1), stream);
        }
        let mut compactions = 0;
        for stream in 0..3000 {
            let start = map.start;
            assert_eq!(map.remove(&id(2 * stream + 1)), Some(stream));
            if map.start < start {
                compactions += 1;
            } else {
                assert_eq!(map.start, start + 1);
            }
            map.insert(id(2 * (stream + 1000) + 1), stream + 1000);
            assert_eq!(map.len(), 1000);
            assert!(map.order.len() <= 2001);
        }
        assert_eq!(compactions, 3);
    }

    #[test]
    fn is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<StreamMap<u32>>();
    }

    #[test]
    fn the_stream_found_last_is_forgotten_when_removed() {
        let mut map = StreamMap::default();
        map.insert(id(1), 1);
        map.insert(id(3), 3);
        assert_eq!(map.get(&id(3)), Some(&3));
        assert_eq!(map.remove(&id(3)), Some(3));
        assert_eq!(map.get(&id(3)), None);
        assert_eq!(map.remove(&id(3)), None);
        // Removed within: its place is kept, found as removed.
        map.insert(id(5), 5);
        map.insert(id(7), 7);
        assert_eq!(map.remove(&id(5)), Some(5));
        assert_eq!(map.get(&id(5)), None);
        assert_eq!(map.remove(&id(5)), None);
        assert_eq!(map.get(&id(7)), Some(&7));
        // Inserting it again fills its place.
        assert_eq!(map.insert(id(5), 50), None);
        assert_eq!((map.removed, map.get(&id(5))), (0, Some(&50)));
        assert!(map.keys().eq(&[id(1), id(5), id(7)]));
    }

    // A value made in place, whose making panics, leaves the map as it was,
    // whether it would have filled a removed place, a free slot or a new
    // one.
    #[test]
    fn a_panic_making_a_value_changes_nothing() {
        let mut map = StreamMap::default();
        let mut model = BTreeMap::new();
        for stream in [1, 3, 5, 7] {
            map.insert_with(id(stream), || stream);
            model.insert(id(stream), stream);
        }
        map.remove(&id(3));
        model.remove(&id(3));
        fn panic_making(map: &mut StreamMap<u32>, model: &BTreeMap<StreamId, u32>, target: u32) {
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                map.insert_with(id(target), || panic!("making {target}"));
            }));
            assert!(panicked.is_err());
            check(map, model);
        }
        // A removed place, and a free slot.
        panic_making(&mut map, &model, 3);
        panic_making(&mut map, &model, 9);
        // The free slot left by stream 3 is still reused.
        assert_eq!(*map.insert_with(id(3), || 30), 30);
        model.insert(id(3), 30);
        check(&map, &model);
        assert_eq!(map.slots.len(), 4);
        // A new slot.
        panic_making(&mut map, &model, 9);
        assert_eq!(map.slots.len(), 4);
    }

    // Discarding drops the value where it is, once.
    #[test]
    fn discarding_drops_the_value() {
        let value = std::rc::Rc::new(());
        let mut map = StreamMap::default();
        map.insert(id(1), value.clone());
        map.insert(id(3), value.clone());
        assert_eq!(std::rc::Rc::strong_count(&value), 3);
        map.discard(&id(1));
        map.discard(&id(1));
        assert_eq!(std::rc::Rc::strong_count(&value), 2);
        assert!(map.get(&id(1)).is_none());
        assert!(map.keys().eq(&[id(3)]));
    }
}
