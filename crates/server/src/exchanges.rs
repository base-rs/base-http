// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A connection's exchanges, run by workers that each live as long as the
//! connection: a worker accepts a stream, runs its exchange, and accepts the
//! next. A worker's future is made once, in a slot of its own, so an exchange
//! costs no allocation and no move of its state, where `FuturesUnordered`
//! allocates a task for each and a slot reused per exchange copies the new
//! exchange in. There are as many workers as exchanges were ever running at
//! once, and one more, which waits to accept: the first is made at the
//! connection's first poll, whether or not a request comes.
//!
//! An idle worker waits to accept with a waker its idle peers share, so that
//! registering it again costs no clone. When that waker is woken, idle
//! workers, or a new one, are polled until one is left waiting. A worker's
//! own waker is woken only by its exchange.
//!
//! The workers woken are a bit each, in words of 64 bits that the connection
//! and the wakers of the workers in each share. A wake sets its worker's bit,
//! and wakes the connection only if no bit of its word was set, since the
//! wake that set the first has woken it already; the connection takes a word
//! whole, clearing it, and polls the workers whose bits were set, in order.
//! A word, once made, never moves, so a wake takes no lock. A worker woken
//! while the connection polls is polled in this call if its word is yet to
//! be taken, and otherwise in the next, even if it was polled in this one.

use futures_util::task::AtomicWaker;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

// The bits of 64 workers, set when each is woken.
type Word = Arc<AtomicU64>;

const WORD_SIZE: usize = u64::BITS as usize;

struct Slot<F> {
    // Boxed and pinned once, so a worker never moves.
    future: Pin<Box<F>>,
    waker: Waker,
    wake: Arc<SlotWake>,
}

struct SlotWake {
    // The word holding the slot's bit, and the bit, set while the slot is
    // queued to be polled, so that a wake queues it once.
    word: Word,
    bit: u64,
    // Whether the worker waits to accept. It is written only within the
    // worker's poll and read only after it, on the connection's thread.
    idle: AtomicBool,
    woken: Arc<Woken>,
}

// What wakes the connection: whether idle workers should accept, and its
// waker; and whether accepting has ended, which only the connection's thread
// reads and writes. The slots woken are in their words.
#[derive(Default)]
struct Woken {
    accept: AtomicBool,
    ended: AtomicBool,
    waker: AtomicWaker,
}

impl Wake for SlotWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // A word with a bit set has woken the connection since it last took
        // the word.
        if self.word.fetch_or(self.bit, Ordering::AcqRel) == 0 {
            self.woken.waker.wake();
        }
    }
}

// The waker the idle workers share.
struct AcceptWake(Arc<Woken>);

impl Wake for AcceptWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.0.accept.swap(true, Ordering::AcqRel) {
            self.0.waker.wake();
        }
    }
}

/// A worker's view of its slot, given to the future that runs it.
pub(crate) struct Worker {
    wake: Arc<SlotWake>,
    accept: Waker,
}

impl Worker {
    /// Accept the next input with `accept`, which waits with the waker the
    /// idle workers share.
    ///
    /// The worker must end when this returns `None`, which it does once any
    /// worker's `accept` has. When this returns `Pending`, the worker must
    /// return `Pending` without waiting on anything else: an idle worker is
    /// polled only to accept, never through its own waker.
    pub(crate) fn poll_accept<T>(
        &self,
        accept: impl FnOnce(&mut Context<'_>) -> Poll<Option<T>>,
    ) -> Poll<Option<T>> {
        if self.wake.woken.ended.load(Ordering::Relaxed) {
            return Poll::Ready(None);
        }
        let result = accept(&mut Context::from_waker(&self.accept));
        self.wake.idle.store(result.is_pending(), Ordering::Relaxed);
        result
    }
}

enum Polled {
    Idle,
    Busy,
    Ended,
}

pub(crate) struct Exchanges<F> {
    slots: Vec<Slot<F>>,
    // The idle workers, which wait to accept.
    idle: Vec<usize>,
    woken: Arc<Woken>,
    accept: Waker,
    // The slots' words, one for each 64 slots.
    words: Vec<Word>,
    // The workers running an exchange.
    busy_count: usize,
}

impl<F: Future<Output = ()>> Exchanges<F> {
    pub(crate) fn new() -> Self {
        let woken = Arc::new(Woken::default());
        // The first poll accepts.
        woken.accept.store(true, Ordering::Relaxed);
        Self {
            slots: Vec::new(),
            idle: Vec::new(),
            accept: Waker::from(Arc::new(AcceptWake(woken.clone()))),
            woken,
            words: Vec::new(),
            busy_count: 0,
        }
    }

    /// Whether no worker is running an exchange.
    pub(crate) fn is_empty(&self) -> bool {
        self.busy_count == 0
    }

    /// Poll the workers woken and, when accepting may progress, the idle
    /// ones, adding workers that `make` makes while none is idle.
    pub(crate) fn poll(&mut self, context: &mut Context<'_>, mut make: impl FnMut(Worker) -> F) {
        // Registered before taking what was woken, so that a wake after
        // either is taken now or wakes the connection.
        self.woken.waker.register(context.waker());
        if self.woken.accept.load(Ordering::Relaxed)
            && self.woken.accept.swap(false, Ordering::AcqRel)
        {
            self.accept(&mut make);
        }
        for position in 0..self.words.len() {
            // A word whose bits this does not see yet has woken, or will
            // wake, the connection after the registration above.
            let word = &self.words[position];
            if word.load(Ordering::Relaxed) == 0 {
                continue;
            }
            // Read-modify-write, so that what the exchanges read in their
            // polls is ordered after this, and a wake one misses sets its bit
            // again, to be polled in the next call: as does a wake, from a
            // slot polled before it, of a slot this has taken and is yet to
            // poll, which is polled once more.
            let mut bits = word.swap(0, Ordering::AcqRel);
            while bits != 0 {
                let index = position * WORD_SIZE + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                // An idle worker waits only to accept, so a wake from its last
                // exchange, or one after the worker ended, polls nothing.
                if self.slots[index].wake.idle.load(Ordering::Relaxed) {
                    continue;
                }
                match self.poll_slot(index) {
                    Polled::Busy => {}
                    Polled::Idle => {
                        self.busy_count -= 1;
                        self.idle.push(index);
                    }
                    Polled::Ended => {
                        self.busy_count -= 1;
                        self.end();
                    }
                }
            }
        }
    }

    // Poll idle workers, or new ones, until one waits to accept or
    // accepting ends.
    fn accept(&mut self, make: &mut impl FnMut(Worker) -> F) {
        while !self.woken.ended.load(Ordering::Relaxed) {
            let index = match self.idle.pop() {
                Some(index) => index,
                None => self.add_worker(make),
            };
            match self.poll_slot(index) {
                Polled::Idle => {
                    self.idle.push(index);
                    return;
                }
                Polled::Busy => self.busy_count += 1,
                Polled::Ended => self.end(),
            }
        }
    }

    // Accepting has ended. The idle workers end too, since their
    // `poll_accept` now returns `None`.
    fn end(&mut self) {
        self.woken.ended.store(true, Ordering::Relaxed);
        for index in std::mem::take(&mut self.idle) {
            self.poll_slot(index);
        }
    }

    fn add_worker(&mut self, make: &mut impl FnMut(Worker) -> F) -> usize {
        let index = self.slots.len();
        if index.is_multiple_of(WORD_SIZE) {
            self.words.push(Word::default());
        }
        let wake = Arc::new(SlotWake {
            word: self.words[index / WORD_SIZE].clone(),
            bit: 1 << (index % WORD_SIZE),
            idle: AtomicBool::new(true),
            woken: self.woken.clone(),
        });
        let future = make(Worker {
            wake: wake.clone(),
            accept: self.accept.clone(),
        });
        self.slots.push(Slot {
            future: Box::pin(future),
            waker: Waker::from(wake.clone()),
            wake,
        });
        index
    }

    fn poll_slot(&mut self, index: usize) -> Polled {
        let slot = &mut self.slots[index];
        match slot
            .future
            .as_mut()
            .poll(&mut Context::from_waker(&slot.waker))
        {
            Poll::Ready(()) => {
                // An ended worker is never polled again.
                slot.wake.idle.store(true, Ordering::Relaxed);
                Polled::Ended
            }
            Poll::Pending if slot.wake.idle.load(Ordering::Relaxed) => Polled::Idle,
            Poll::Pending => Polled::Busy,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        future::poll_fn,
        sync::{Mutex, atomic::AtomicUsize},
    };

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    // An exchange that waits until `open`, keeping its waker in `waker`.
    #[derive(Default)]
    struct Gate {
        output: u32,
        open: AtomicBool,
        waker: Mutex<Option<Waker>>,
    }

    impl Gate {
        fn new(output: u32) -> Arc<Self> {
            Arc::new(Self {
                output,
                ..Self::default()
            })
        }

        fn open(&self) {
            self.open.store(true, Ordering::SeqCst);
            self.waker.lock().unwrap().take().unwrap().wake();
        }
    }

    // What a driver accepts from: gates, until ended. Whether each waker it
    // was given again would wake the one it held.
    #[derive(Default)]
    struct Source {
        queue: Mutex<VecDeque<Arc<Gate>>>,
        ended: AtomicBool,
        waker: Mutex<Option<Waker>>,
        reregistered: Mutex<Vec<bool>>,
        poll_count: AtomicUsize,
        done: Mutex<Vec<u32>>,
    }

    impl Source {
        fn poll_accept(&self, context: &mut Context<'_>) -> Poll<Option<Arc<Gate>>> {
            if let Some(gate) = self.queue.lock().unwrap().pop_front() {
                return Poll::Ready(Some(gate));
            }
            if self.ended.load(Ordering::SeqCst) {
                return Poll::Ready(None);
            }
            let mut waker = self.waker.lock().unwrap();
            if let Some(held) = &*waker {
                let same = held.will_wake(context.waker());
                self.reregistered.lock().unwrap().push(same);
            }
            *waker = Some(context.waker().clone());
            Poll::Pending
        }

        fn wake(&self) {
            if let Some(waker) = self.waker.lock().unwrap().take() {
                waker.wake();
            }
        }

        fn send(&self, gate: Arc<Gate>) {
            self.queue.lock().unwrap().push_back(gate);
            self.wake();
        }

        fn end(&self) {
            self.ended.store(true, Ordering::SeqCst);
            self.wake();
        }
    }

    async fn work(worker: Worker, source: &Source) {
        while let Some(gate) =
            poll_fn(|_| worker.poll_accept(|context| source.poll_accept(context))).await
        {
            poll_fn(|context| {
                source.poll_count.fetch_add(1, Ordering::SeqCst);
                *gate.waker.lock().unwrap() = Some(context.waker().clone());
                if gate.open.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            source.done.lock().unwrap().push(gate.output);
        }
    }

    #[test]
    fn workers_accept_run_exchanges_and_are_reused() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);

        // The first poll makes a worker, which waits to accept.
        exchanges.poll(&mut context, make);
        assert!(exchanges.is_empty());
        assert_eq!(exchanges.slots.len(), 1);

        // Each stream accepted makes a worker busy, and another waits.
        let gates: Vec<Arc<Gate>> = (0..3).map(Gate::new).collect();
        source.send(gates[0].clone());
        source.send(gates[1].clone());
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        exchanges.poll(&mut context, make);
        assert!(!exchanges.is_empty());
        assert_eq!(exchanges.busy_count, 2);
        assert_eq!(exchanges.slots.len(), 3);

        // A finished exchange's worker accepts again, and waits idle.
        gates[1].open();
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [1]);
        assert_eq!(exchanges.busy_count, 1);
        assert_eq!(exchanges.idle.len(), 2);

        // A wake from its last exchange polls an idle worker not at all.
        let poll_count = source.poll_count.load(Ordering::SeqCst);
        gates[1].waker.lock().unwrap().take().unwrap().wake();
        exchanges.poll(&mut context, make);
        assert_eq!(source.poll_count.load(Ordering::SeqCst), poll_count);

        // An idle worker takes the next stream: no worker is made.
        source.send(gates[2].clone());
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.busy_count, 2);
        assert_eq!(exchanges.slots.len(), 3);
        // Those woken are polled in their slots' order, not their wakes'.
        gates[2].open();
        gates[0].open();
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [1, 0, 2]);
        assert!(exchanges.is_empty());

        // Idle workers wait with one waker, registered again without a clone.
        let reregistered = source.reregistered.lock().unwrap();
        assert!(!reregistered.is_empty());
        assert!(reregistered.iter().all(|same| *same));
    }

    #[test]
    fn accepting_wakes_the_connection_once_until_it_polls() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        exchanges.poll(&mut context, make);
        let accept = source.waker.lock().unwrap().clone().unwrap();
        accept.wake_by_ref();
        accept.wake_by_ref();
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        // Nothing to accept: the idle worker waits again.
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.slots.len(), 1);
        accept.wake();
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn workers_end_with_accepting_and_none_is_made_after() {
        let (_, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        let gates: Vec<Arc<Gate>> = (0..2).map(Gate::new).collect();
        source.send(gates[0].clone());
        source.send(gates[1].clone());
        exchanges.poll(&mut context, make);
        gates[0].open();
        exchanges.poll(&mut context, make);
        assert_eq!((exchanges.busy_count, exchanges.idle.len()), (1, 2));

        // The idle workers end; the busy one runs on.
        source.end();
        exchanges.poll(&mut context, make);
        assert!(exchanges.woken.ended.load(Ordering::Relaxed));
        assert!(exchanges.idle.is_empty());
        assert!(!exchanges.is_empty());

        // Once its exchange is done, the busy worker ends too, and a wake
        // after polls nothing.
        let last = gates[1].waker.lock().unwrap().clone().unwrap();
        gates[1].open();
        exchanges.poll(&mut context, make);
        assert!(exchanges.is_empty());
        assert_eq!(*source.done.lock().unwrap(), [0, 1]);
        let poll_count = source.poll_count.load(Ordering::SeqCst);
        last.wake();
        exchanges.poll(&mut context, make);
        assert_eq!(source.poll_count.load(Ordering::SeqCst), poll_count);
        assert_eq!(exchanges.slots.len(), 3);
    }

    fn counting_waker() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        (count, waker)
    }

    // A worker whose exchange completes on its first poll accepts again
    // within it, and a source that ends with streams queued has them run
    // first.
    #[test]
    fn exchanges_done_at_once_accept_again_and_queued_streams_run_before_the_end() {
        let (_, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        let gates: Vec<Arc<Gate>> = (0..3).map(Gate::new).collect();
        gates[0].open.store(true, Ordering::SeqCst);
        gates[1].open.store(true, Ordering::SeqCst);
        for gate in &gates {
            source.send(gate.clone());
        }
        source.end();
        exchanges.poll(&mut context, make);
        // One worker ran the first two, and waits on the third; the second
        // found accepting ended.
        assert_eq!(*source.done.lock().unwrap(), [0, 1]);
        assert_eq!(exchanges.busy_count, 1);
        assert_eq!(exchanges.slots.len(), 2);
        assert!(exchanges.woken.ended.load(Ordering::Relaxed));
        gates[2].open();
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [0, 1, 2]);
        assert!(exchanges.is_empty());
    }

    // A stale wake from a worker's earlier exchange, once it runs another,
    // polls it once however often it comes: harmless.
    #[test]
    fn a_stale_wake_of_a_busy_worker_polls_it_once() {
        let (_, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        exchanges.poll(&mut context, make);
        let gates: Vec<Arc<Gate>> = (0..2).map(Gate::new).collect();
        source.send(gates[0].clone());
        exchanges.poll(&mut context, make);
        let stale = gates[0].waker.lock().unwrap().clone().unwrap();
        gates[0].open();
        exchanges.poll(&mut context, make);
        // The first worker, idle last, takes the next stream.
        source.send(gates[1].clone());
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.busy_count, 1);
        assert!(
            gates[1]
                .waker
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .will_wake(&stale)
        );
        let poll_count = source.poll_count.load(Ordering::SeqCst);
        stale.wake_by_ref();
        stale.wake_by_ref();
        exchanges.poll(&mut context, make);
        assert_eq!(source.poll_count.load(Ordering::SeqCst), poll_count + 1);
        assert_eq!(exchanges.busy_count, 1);
        assert_eq!(*source.done.lock().unwrap(), [0]);
    }

    // An exchange that wakes itself as it polls is polled at most once more
    // in the same call, from the slots woken before it, and the connection
    // is woken to poll it again.
    #[test]
    fn an_exchange_woken_in_its_own_poll_is_polled_on_the_next_call() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker: Worker| {
            let source = &source;
            async move {
                while let Some(gate) =
                    poll_fn(|_| worker.poll_accept(|context| source.poll_accept(context))).await
                {
                    let mut poll_count = 0;
                    poll_fn(|context| {
                        poll_count += 1;
                        if poll_count == 3 {
                            return Poll::Ready(());
                        }
                        context.waker().wake_by_ref();
                        Poll::Pending
                    })
                    .await;
                    source.done.lock().unwrap().push(gate.output);
                }
            }
        };
        exchanges.poll(&mut context, make);
        source.send(Gate::new(7));
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        // It is polled when accepted, and again from the slots woken.
        exchanges.poll(&mut context, make);
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
        assert!(!exchanges.is_empty());
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [7]);
        assert!(exchanges.is_empty());
        source.end();
        exchanges.poll(&mut context, make);
        assert!(exchanges.idle.is_empty());
    }

    // A busy worker that finds accepting ended ends the idle ones, while
    // others still wait to be polled in the same call.
    #[test]
    fn busy_workers_end_one_after_another_in_one_call() {
        let (_, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        let gates: Vec<Arc<Gate>> = (0..2).map(Gate::new).collect();
        source.send(gates[0].clone());
        source.send(gates[1].clone());
        exchanges.poll(&mut context, make);
        assert_eq!((exchanges.busy_count, exchanges.idle.len()), (2, 1));
        // The source ends without waking the idle worker.
        source.ended.store(true, Ordering::SeqCst);
        gates[0].open();
        gates[1].open();
        exchanges.poll(&mut context, make);
        assert!(exchanges.is_empty());
        assert!(exchanges.idle.is_empty());
        assert_eq!(*source.done.lock().unwrap(), [0, 1]);
    }

    // A stream sent from another thread wakes the connection, and an idle
    // worker takes it. The thread is joined first: this tests the wake's
    // thread, not a race with the poll.
    #[test]
    fn a_stream_sent_from_another_thread_is_accepted() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        exchanges.poll(&mut context, make);
        std::thread::scope(|scope| {
            scope.spawn(|| source.send(Gate::new(9)));
        });
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.busy_count, 1);
        assert_eq!(exchanges.slots.len(), 2);
    }

    // A worker whose exchange completes on its first poll, with nothing more
    // to accept, is left idle without ever counting as busy.
    #[test]
    fn an_exchange_done_at_once_leaves_its_worker_idle() {
        let (_, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        exchanges.poll(&mut context, make);
        let gate = Gate::new(4);
        gate.open.store(true, Ordering::SeqCst);
        source.send(gate);
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [4]);
        assert!(exchanges.is_empty());
        assert_eq!((exchanges.slots.len(), exchanges.idle.len()), (1, 1));
    }

    // Workers past a word's 64 are woken and polled as the first are, each
    // wake setting its worker's bit in its word until the connection takes
    // the word, and only a word's first wake waking the connection.
    #[test]
    fn workers_in_any_word_are_woken_and_a_word_wakes_once() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        let gates: Vec<Arc<Gate>> = (0..70).map(Gate::new).collect();
        for gate in &gates {
            source.send(gate.clone());
        }
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.busy_count, 70);
        assert_eq!(exchanges.words.len(), 2);
        let before = count.0.load(Ordering::SeqCst);
        gates[3].open();
        assert_eq!(count.0.load(Ordering::SeqCst), before + 1);
        // The connection's waker is registered again, as a poll would, so
        // that each wake that wakes it is counted.
        exchanges.woken.waker.register(&waker);
        gates[1].open();
        assert_eq!(count.0.load(Ordering::SeqCst), before + 1);
        gates[69].open();
        assert_eq!(count.0.load(Ordering::SeqCst), before + 2);
        assert_eq!(exchanges.words[0].load(Ordering::SeqCst), 0b1010);
        assert_eq!(exchanges.words[1].load(Ordering::SeqCst), 1 << 5);
        exchanges.poll(&mut context, make);
        assert_eq!(*source.done.lock().unwrap(), [1, 3, 69]);
        assert_eq!(exchanges.busy_count, 67);
        assert!(
            exchanges
                .words
                .iter()
                .all(|word| word.load(Ordering::SeqCst) == 0)
        );
    }

    // Wakes from another thread racing the connection's polls are none of
    // them lost: polled only when woken, every exchange finishes.
    #[test]
    fn wakes_from_another_thread_racing_polls_are_not_lost() {
        let (count, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        let source = Source::default();
        let mut exchanges = Exchanges::new();
        let make = |worker| work(worker, &source);
        let gates: Vec<Arc<Gate>> = (0..64).map(Gate::new).collect();
        for gate in &gates {
            source.send(gate.clone());
        }
        exchanges.poll(&mut context, make);
        assert_eq!(exchanges.busy_count, 64);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for gate in &gates {
                    gate.open();
                }
            });
            while !exchanges.is_empty() {
                let seen = count.0.load(Ordering::SeqCst);
                exchanges.poll(&mut context, make);
                while !exchanges.is_empty() && count.0.load(Ordering::SeqCst) == seen {
                    assert!(std::time::Instant::now() < deadline, "a wake was lost");
                    std::hint::spin_loop();
                }
            }
        });
        assert_eq!(source.done.lock().unwrap().len(), 64);
    }
}
