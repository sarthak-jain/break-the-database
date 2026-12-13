//! A single-threaded, deterministic network simulator.
//!
//! The one rule that makes this work: **nothing in here reads the real clock,
//! spawns a thread, or uses an unseeded random number.** Time is a `u64` we
//! advance ourselves, and every "random" choice comes from one seeded RNG.
//!
//! Same seed + same fault clicks => byte-for-byte the same run. That is what
//! makes the shareable replay link in the browser UI possible, and it is the
//! same technique FoundationDB, TigerBeetle and AWS's Shuttle use to make
//! distributed bugs reproducible.

use rand::{Rng, SeedableRng};
// ChaCha8Rng instead of `rand::rng()`: the default thread RNG is seeded from
// the OS, so runs would differ. ChaCha8 is portable, meaning the same seed
// gives the same byte sequence natively AND when compiled to wasm32.
use rand_chacha::ChaCha8Rng;
use serde::Serialize;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};

pub type NodeId = usize;
/// Virtual milliseconds. Never wall-clock milliseconds.
pub type Time = u64;

/// A state machine the simulator drives.
///
/// No sockets, no threads, no clocks: the simulator calls it, it updates its
/// own state and fills an [`Outbox`]. Associated types rather than generic
/// parameters keep `Sim<N>` to a single type parameter at every use site.
pub trait Node {
    /// The wire format between nodes.
    type Msg;
    /// Facts this node wants recorded for the outside world (see
    /// [`crate::history`]). Replicas emit nothing; the client emits its
    /// operation history.
    type Obs;

    fn on_message(
        &mut self,
        now: Time,
        from: NodeId,
        msg: Self::Msg,
        out: &mut Outbox<Self::Msg, Self::Obs>,
    );

    fn on_tick(&mut self, now: Time, out: &mut Outbox<Self::Msg, Self::Obs>);
}

/// Everything a node wants to happen as a result of one callback.
///
/// Why an outbox instead of giving the node `&mut Sim`? Because the `Sim`
/// owns the nodes (`Vec<N>`). Handing node 3 a `&mut Sim` while we hold
/// `&mut self.nodes[3]` would be two mutable borrows of the same data, which
/// the borrow checker rejects. Returning plain data ("please send these")
/// sidesteps that and also keeps nodes pure and trivial to unit-test.
pub struct Outbox<M, O> {
    pub sends: Vec<(NodeId, M)>,
    pub observed: Vec<O>,
}

impl<M, O> Outbox<M, O> {
    pub fn new() -> Self {
        Outbox {
            sends: Vec::new(),
            observed: Vec::new(),
        }
    }

    pub fn send(&mut self, to: NodeId, msg: M) {
        self.sends.push((to, msg));
    }

    pub fn observe(&mut self, obs: O) {
        self.observed.push(obs);
    }
}

impl<M, O> Default for Outbox<M, O> {
    fn default() -> Self {
        Self::new()
    }
}

enum EventKind<M> {
    Deliver { from: NodeId, to: NodeId, msg: M },
    Tick(NodeId),
}

struct Event<M> {
    at: Time,
    /// Tie-breaker for events at the same virtual time. Without it,
    /// `BinaryHeap` order for equal keys is unspecified and determinism dies.
    seq: u64,
    kind: EventKind<M>,
}

// Ordering is written by hand (instead of `#[derive]`) so the message type `M`
// does NOT need to implement `Ord`. Only `(at, seq)` matter. `BinaryHeap` is a
// max-heap, so the comparison is reversed to pop the EARLIEST event first.
impl<M> Ord for Event<M> {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.seq).cmp(&(self.at, self.seq))
    }
}
impl<M> PartialOrd for Event<M> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<M> PartialEq for Event<M> {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}
impl<M> Eq for Event<M> {}

/// The fault buttons in the UI just flip fields in here.
///
/// `crashed` means "stopped and unreachable, durable state preserved" — the
/// node resumes with its log intact, which is what a process restart on the
/// same disk looks like. `paused` means the process is frozen but the kernel
/// still buffers its packets, which is what a long GC or a VM migration looks
/// like, and it is the more interesting of the two.
#[derive(Default, Clone, Debug)]
pub struct Faults {
    pub crashed: HashSet<NodeId>,
    pub paused: HashSet<NodeId>,
    /// Directed link `a -> b` is down. Cut both directions for a partition.
    pub cut: HashSet<(NodeId, NodeId)>,
    /// e.g. 0.3 for "drop 30% of packets".
    pub drop_prob: f64,
    /// Extra one-way delay in ms added to every message, on top of the base
    /// 1-20ms. The "slow link" button.
    pub extra_delay: Time,
}

impl Faults {
    pub fn is_down(&self, id: NodeId) -> bool {
        self.crashed.contains(&id) || self.paused.contains(&id)
    }

    /// Cut both directions between `a` and `b`.
    pub fn partition(&mut self, a: NodeId, b: NodeId) {
        self.cut.insert((a, b));
        self.cut.insert((b, a));
    }

    pub fn reconnect(&mut self, a: NodeId, b: NodeId) {
        self.cut.remove(&(a, b));
        self.cut.remove(&(b, a));
    }

    /// Split the cluster into two groups that cannot talk to each other.
    /// `everyone` must list every participant, including the client.
    pub fn split(&mut self, left: &[NodeId], right: &[NodeId]) {
        for &a in left {
            for &b in right {
                self.partition(a, b);
            }
        }
    }

    pub fn heal_all(&mut self) {
        self.crashed.clear();
        self.paused.clear();
        self.cut.clear();
        self.drop_prob = 0.0;
        self.extra_delay = 0;
    }

    /// Repair the network and end every pause, but **leave crashed nodes
    /// crashed**.
    ///
    /// This is the right way to settle a cluster before asking "did my data
    /// survive?". A pause always ends and a partition always heals, but a
    /// machine that died may never come back — and "did the survivors keep
    /// the write?" is the question that matters. Reviving the dead node
    /// instead lets it re-replicate the data it was holding all along, which
    /// papers over exactly the data loss we are hunting.
    pub fn heal_network(&mut self) {
        self.paused.clear();
        self.cut.clear();
        self.drop_prob = 0.0;
        self.extra_delay = 0;
    }
}

/// What the browser needs in order to animate one step.
#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Trace {
    Delivered {
        at: Time,
        from: NodeId,
        to: NodeId,
    },
    Dropped {
        at: Time,
        from: NodeId,
        to: NodeId,
        why: DropCause,
    },
    Ticked {
        at: Time,
        node: NodeId,
    },
    Buffered {
        at: Time,
        from: NodeId,
        to: NodeId,
    },
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum DropCause {
    TargetCrashed,
    LinkCut,
    RandomLoss,
}

pub struct Sim<N: Node> {
    pub now: Time,
    seq: u64,
    queue: BinaryHeap<Event<N::Msg>>,
    pub nodes: Vec<N>,
    pub faults: Faults,
    /// Everything the client has observed, in order. The checker reads this.
    pub observed: Vec<N::Obs>,
    rng: ChaCha8Rng,
    tick_every: Time,
    /// Messages delivered, for the stats panel.
    pub delivered: u64,
    pub dropped: u64,
}

impl<N: Node> Sim<N> {
    pub fn new(seed: u64, nodes: Vec<N>, tick_every: Time) -> Self {
        let mut sim = Sim {
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes,
            faults: Faults::default(),
            observed: Vec::new(),
            rng: ChaCha8Rng::seed_from_u64(seed),
            tick_every,
            delivered: 0,
            dropped: 0,
        };
        // Stagger the first tick per node so they don't all fire in lockstep
        // forever; real clocks are not synchronised and lockstep hides bugs.
        for id in 0..sim.nodes.len() {
            let jitter = sim.rng.random_range(0..tick_every.max(1));
            sim.schedule(tick_every + jitter, EventKind::Tick(id));
        }
        sim
    }

    fn schedule(&mut self, delay: Time, kind: EventKind<N::Msg>) {
        self.seq += 1;
        self.queue.push(Event {
            at: self.now + delay,
            seq: self.seq,
            kind,
        });
    }

    /// Queue a node's outgoing messages with a seeded network delay.
    ///
    /// `from` is passed in and `out` is taken by value: it was filled while we
    /// were borrowing a node, and that borrow has already ended.
    fn flush(&mut self, from: NodeId, out: Outbox<N::Msg, N::Obs>) {
        for (to, msg) in out.sends {
            let delay = self.rng.random_range(1..=20) + self.faults.extra_delay;
            self.schedule(delay, EventKind::Deliver { from, to, msg });
        }
        self.observed.extend(out.observed);
    }

    /// Run exactly one event. `None` means the queue is empty, which should
    /// never happen while ticks keep rescheduling themselves.
    ///
    /// One event per call, always. An earlier version looped (and before
    /// that, recursed) because a message to a paused node was silently
    /// re-queued and the step had to try again. Reporting that re-queue as
    /// `Buffered` is better for the animation *and* simpler: every path out
    /// of here produces a trace, so there is nothing to retry. It also rules
    /// out the recursion, which could blow the wasm stack when a node sat
    /// paused for a long time.
    pub fn step(&mut self) -> Option<Trace> {
        let ev = self.queue.pop()?;
        self.now = ev.at;
        let at = self.now;

        match ev.kind {
            EventKind::Tick(id) => {
                // Ticks keep being rescheduled even for down nodes, so a node
                // resumes on schedule once the fault is healed.
                self.schedule(self.tick_every, EventKind::Tick(id));
                if !self.faults.is_down(id) {
                    let mut out = Outbox::new();
                    // This &mut borrow of one node ends at the semicolon, so
                    // calling self.flush on the next line is allowed.
                    self.nodes[id].on_tick(at, &mut out);
                    self.flush(id, out);
                }
                Some(Trace::Ticked { at, node: id })
            }

            EventKind::Deliver { from, to, msg } => {
                let lost = if self.faults.crashed.contains(&to) {
                    Some(DropCause::TargetCrashed)
                } else if self.faults.cut.contains(&(from, to)) {
                    Some(DropCause::LinkCut)
                } else if self.faults.drop_prob > 0.0 && self.rng.random_bool(self.faults.drop_prob)
                {
                    Some(DropCause::RandomLoss)
                } else {
                    None
                };

                if let Some(why) = lost {
                    self.dropped += 1;
                    return Some(Trace::Dropped { at, from, to, why });
                }

                if self.faults.paused.contains(&to) {
                    // A paused process does not lose packets; they pile up in
                    // its socket buffer and all land at once when it thaws.
                    // `msg` is MOVED back into the queue, never cloned.
                    self.schedule(self.tick_every, EventKind::Deliver { from, to, msg });
                    return Some(Trace::Buffered { at, from, to });
                }

                let mut out = Outbox::new();
                self.nodes[to].on_message(at, from, msg, &mut out);
                self.flush(to, out);
                self.delivered += 1;
                Some(Trace::Delivered { at, from, to })
            }
        }
    }

    /// Step until virtual time reaches `until`, or `max_steps` runs out.
    /// Returns the number of steps actually taken.
    pub fn run_until(&mut self, until: Time, max_steps: usize) -> usize {
        let mut taken = 0;
        while self.now < until && taken < max_steps {
            if self.step().is_none() {
                break;
            }
            taken += 1;
        }
        taken
    }

    /// Step `n` times, or until the queue empties.
    pub fn run_steps(&mut self, n: usize) -> usize {
        let mut taken = 0;
        for _ in 0..n {
            if self.step().is_none() {
                break;
            }
            taken += 1;
        }
        taken
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node that does nothing but ping its neighbour, used to test the
    /// scheduler itself without dragging replication into it.
    struct Pinger {
        id: NodeId,
        peers: usize,
        seen: Vec<(Time, NodeId)>,
    }

    impl Node for Pinger {
        type Msg = u64;
        type Obs = (Time, NodeId, u64);

        fn on_message(
            &mut self,
            now: Time,
            from: NodeId,
            msg: u64,
            out: &mut Outbox<u64, Self::Obs>,
        ) {
            self.seen.push((now, from));
            out.observe((now, self.id, msg));
            if msg < 3 {
                out.send((self.id + 1) % self.peers, msg + 1);
            }
        }

        fn on_tick(&mut self, _now: Time, out: &mut Outbox<u64, Self::Obs>) {
            if self.id == 0 {
                out.send(1, 0);
            }
        }
    }

    fn pingers(seed: u64) -> Sim<Pinger> {
        let nodes = (0..3)
            .map(|id| Pinger {
                id,
                peers: 3,
                seen: vec![],
            })
            .collect();
        Sim::new(seed, nodes, 50)
    }

    #[test]
    fn same_seed_same_run() {
        let mut a = pingers(42);
        let mut b = pingers(42);
        let ta: Vec<_> = (0..500).filter_map(|_| a.step()).collect();
        let tb: Vec<_> = (0..500).filter_map(|_| b.step()).collect();
        assert_eq!(ta, tb, "two runs with the same seed must be identical");
        assert_eq!(a.observed, b.observed);
        assert_eq!(a.now, b.now);
    }

    #[test]
    fn different_seed_different_run() {
        let mut a = pingers(1);
        let mut b = pingers(2);
        let ta: Vec<_> = (0..500).filter_map(|_| a.step()).collect();
        let tb: Vec<_> = (0..500).filter_map(|_| b.step()).collect();
        assert_ne!(ta, tb, "different seeds should diverge");
    }

    #[test]
    fn events_come_out_in_time_order() {
        let mut sim = pingers(7);
        let mut last = 0;
        for _ in 0..1000 {
            let Some(t) = sim.step() else { break };
            let at = match t {
                Trace::Delivered { at, .. }
                | Trace::Dropped { at, .. }
                | Trace::Ticked { at, .. }
                | Trace::Buffered { at, .. } => at,
            };
            assert!(at >= last, "time went backwards: {at} after {last}");
            last = at;
        }
    }

    #[test]
    fn cut_link_drops_messages() {
        let mut sim = pingers(3);
        sim.faults.partition(0, 1);
        for _ in 0..200 {
            sim.step();
        }
        assert!(sim.dropped > 0, "a cut link should have dropped something");
        assert!(
            sim.nodes[1].seen.iter().all(|&(_, from)| from != 0),
            "node 1 must not hear from node 0 across a cut link"
        );
    }

    #[test]
    fn paused_node_buffers_then_catches_up() {
        let mut sim = pingers(9);
        sim.faults.paused.insert(1);
        sim.run_steps(100);
        assert!(
            sim.nodes[1].seen.is_empty(),
            "paused node processes nothing"
        );
        sim.faults.paused.remove(&1);
        sim.run_steps(100);
        assert!(
            !sim.nodes[1].seen.is_empty(),
            "buffered packets must be delivered once the pause ends"
        );
    }
}
