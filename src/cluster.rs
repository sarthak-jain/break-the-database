//! The world: five replicas, one client, one checker, one mode switch.
//!
//! `Peer` is an enum rather than `Box<dyn Node>` on purpose. It keeps a
//! single owner for everything (`World` owns `Sim` owns `Vec<Peer>` owns the
//! replicas), so there is no `Rc`, no `RefCell` and no interior mutability
//! anywhere in this project — which is also why it is impossible for it to be
//! non-deterministic by accident.
//!
//! `World` is the only type the browser and the tests both talk to. Anything
//! the UI can do, a test can do identically, which is the property that makes
//! a stranger's bug report reproducible from a URL.

use crate::client::{Client, COUNTER};
use crate::history::{Checker, Event, Violation};
use crate::kv::{majority, Mode, Msg, Role, Store, Value};
use crate::replication::{primary_backup, quorum};
use crate::sim::{Node, NodeId, Outbox, Sim, Time, Trace};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

pub const CLUSTER: usize = 5;
/// The client sits at the end of the node list, so replicas are `0..CLUSTER`
/// and the client is `CLUSTER`. Partitioning the client away from the cluster
/// is therefore just another link cut.
pub const CLIENT: NodeId = CLUSTER;

/// How many traces to keep for the animation. The UI only ever draws the
/// last handful; keeping all of them would grow without bound in a tab left
/// open overnight.
const TRACE_WINDOW: usize = 64;

// A `quorum::Replica` is a good deal bigger than a `Client`, so every `Peer`
// is as big as the largest. Boxing the variants would fix that and is the
// right call in a collection of any size — here the whole program allocates
// exactly six of them, once, at startup. A few hundred bytes of slack is
// worth more as a pointer-chase saved on every message delivery.
#[allow(clippy::large_enum_variant)]
pub enum Peer {
    PrimaryBackup(primary_backup::Replica),
    Quorum(quorum::Replica),
    Client(Client),
}

impl Node for Peer {
    type Msg = Msg;
    type Obs = Event;

    fn on_message(&mut self, now: Time, from: NodeId, msg: Msg, out: &mut Outbox<Msg, Event>) {
        match self {
            Peer::PrimaryBackup(r) => r.on_message(now, from, msg, out),
            Peer::Quorum(r) => r.on_message(now, from, msg, out),
            Peer::Client(c) => c.on_message(now, from, msg, out),
        }
    }

    fn on_tick(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        match self {
            Peer::PrimaryBackup(r) => r.on_tick(now, out),
            Peer::Quorum(r) => r.on_tick(now, out),
            Peer::Client(c) => c.on_tick(now, out),
        }
    }
}

impl Peer {
    fn store(&self) -> Option<&Store> {
        match self {
            Peer::PrimaryBackup(r) => Some(&r.store),
            Peer::Quorum(r) => Some(&r.store),
            Peer::Client(_) => None,
        }
    }

    fn role(&self) -> Option<Role> {
        match self {
            Peer::PrimaryBackup(r) => Some(r.role),
            Peer::Quorum(r) => Some(r.role),
            Peer::Client(_) => None,
        }
    }
}

/// Every fault the UI can inject, in a form that serialises into a URL.
/// A replay link is `(seed, mode, Vec<(Time, Fault)>)` and nothing else,
/// because the simulator is deterministic.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
#[serde(tag = "f", rename_all = "camelCase")]
pub enum Fault {
    Kill {
        node: NodeId,
    },
    Revive {
        node: NodeId,
    },
    Pause {
        node: NodeId,
    },
    Resume {
        node: NodeId,
    },
    Cut {
        a: NodeId,
        b: NodeId,
    },
    Reconnect {
        a: NodeId,
        b: NodeId,
    },
    /// Cut every link between `{0..=at}` and `{at+1..}`, client included on
    /// the left side. The "split the cluster" button.
    Split {
        at: NodeId,
    },
    DropProb {
        p: f64,
    },
    SlowLinks {
        extra_ms: Time,
    },
    /// Repair everything, dead nodes included. The UI's "Heal everything".
    HealAll,
    /// Repair the network and end pauses, but leave crashed nodes crashed.
    /// What "Settle & check" uses. See [`crate::sim::Faults::heal_network`].
    HealNetwork,
    /// Stop the client starting new operations. Part of settling, and in the
    /// script so that a link shared after "Settle & check" replays exactly.
    HushClient,
}

/// One press of a fault button, timestamped the only way that reproduces.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Click {
    /// How many simulator steps had run when the button was pressed.
    ///
    /// **This, and not the virtual clock, is what a replay keys on.** Many
    /// events share one virtual millisecond, so "inject once `now >= at`"
    /// fires on a different event than the original did, and from there the
    /// two runs diverge completely. That cost an afternoon: the share link
    /// produced a run that was *plausible* but not the one the reporter saw,
    /// which is the single worst failure mode a bug-report link can have.
    pub step: u64,
    /// Virtual time it happened. Display only — never used to schedule.
    pub at: Time,
    pub fault: Fault,
}

/// Everything needed to reproduce a run exactly. This is what the share link
/// encodes, and what a bug report consists of.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Replay {
    pub seed: u64,
    pub mode: Mode,
    /// Button presses in order.
    pub script: Vec<Click>,
    /// Steps taken, so a replay stops where the original did.
    pub steps: u64,
    /// Whether the original run finished with "Settle & check".
    ///
    /// It has to be carried, because the convergence check is an *assertion*
    /// and not a fault: replaying the clicks reproduces the history exactly
    /// but would not re-run the comparison, so a bug found with that button
    /// would reproduce as a run with no red banner. Which is worse than not
    /// sharing it at all.
    #[serde(default)]
    pub settled: bool,
}

pub struct World {
    pub sim: Sim<Peer>,
    pub checker: Checker,
    pub mode: Mode,
    pub seed: u64,
    pub steps: u64,
    pub script: Vec<Click>,
    pub settled: bool,
    recent: VecDeque<Trace>,
}

impl World {
    pub fn new(mode: Mode, seed: u64) -> Self {
        let mut nodes: Vec<Peer> = (0..CLUSTER)
            .map(|id| match mode {
                Mode::PrimaryBackup => {
                    Peer::PrimaryBackup(primary_backup::Replica::new(id, CLUSTER))
                }
                Mode::Quorum => Peer::Quorum(quorum::Replica::new(id, CLUSTER, seed)),
            })
            .collect();
        nodes.push(Peer::Client(Client::new(CLIENT, CLUSTER)));
        World {
            sim: Sim::new(seed, nodes, 20),
            checker: Checker::new(),
            mode,
            seed,
            steps: 0,
            script: Vec::new(),
            settled: false,
            recent: VecDeque::with_capacity(TRACE_WINDOW),
        }
    }

    /// Rebuild a run from a share link.
    ///
    /// Faults go in at the exact step count they went in originally, which is
    /// what makes the replay land on the same bug instead of a nearby one.
    /// See [`Click::step`] for why virtual time is not good enough.
    pub fn replay(r: &Replay) -> Self {
        let mut w = World::new(r.mode, r.seed);
        let mut pending = r.script.iter().copied().peekable();
        loop {
            // Drain every click due at or before this step before stepping,
            // so a click recorded at step 0 is applied before the first event.
            while let Some(c) = pending.peek() {
                if c.step <= w.steps {
                    w.inject(c.fault);
                    pending.next();
                } else {
                    break;
                }
            }
            if w.steps >= r.steps || w.step().is_none() {
                break;
            }
        }
        // Re-run the assertion the original ended on, so a bug found with
        // "Settle & check" shows up in the replay too.
        if r.settled {
            w.settled = true;
            let stores = w.live_stores();
            let at = w.sim.now;
            w.checker.check_converged(at, &stores);
        }
        w
    }

    pub fn to_replay(&self) -> Replay {
        Replay {
            seed: self.seed,
            mode: self.mode,
            script: self.script.clone(),
            steps: self.steps,
            settled: self.settled,
        }
    }

    /// Switch protocol. Starts a fresh run: comparing two protocols on the
    /// same half-finished state would compare nothing meaningful.
    pub fn set_mode(&mut self, mode: Mode) {
        *self = World::new(mode, self.seed);
    }

    pub fn step(&mut self) -> Option<Trace> {
        let t = self.sim.step()?;
        self.steps += 1;
        if self.recent.len() == TRACE_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(t.clone());
        // Incremental: only the history entries added since last time.
        self.checker.feed(&self.sim.observed);
        Some(t)
    }

    pub fn run_steps(&mut self, n: usize) -> usize {
        (0..n).take_while(|_| self.step().is_some()).count()
    }

    pub fn run_until(&mut self, until: Time, max_steps: usize) -> usize {
        let mut taken = 0;
        while self.sim.now < until && taken < max_steps && self.step().is_some() {
            taken += 1;
        }
        taken
    }

    pub fn inject(&mut self, f: Fault) {
        self.script.push(Click {
            step: self.steps,
            at: self.sim.now,
            fault: f,
        });
        // Handled before the `faults` borrow below, because it reaches into
        // the nodes rather than the fault set.
        if let Fault::HushClient = f {
            if let Peer::Client(c) = &mut self.sim.nodes[CLIENT] {
                c.hushed = true;
            }
            return;
        }
        let faults = &mut self.sim.faults;
        match f {
            Fault::Kill { node } => {
                faults.crashed.insert(node);
            }
            Fault::Revive { node } => {
                faults.crashed.remove(&node);
            }
            Fault::Pause { node } => {
                faults.paused.insert(node);
            }
            Fault::Resume { node } => {
                faults.paused.remove(&node);
            }
            Fault::Cut { a, b } => faults.partition(a, b),
            Fault::Reconnect { a, b } => faults.reconnect(a, b),
            Fault::Split { at } => {
                let left: Vec<NodeId> = (0..=at).chain(std::iter::once(CLIENT)).collect();
                let right: Vec<NodeId> = (at + 1..CLUSTER).collect();
                faults.split(&left, &right);
            }
            Fault::DropProb { p } => faults.drop_prob = p.clamp(0.0, 1.0),
            Fault::SlowLinks { extra_ms } => faults.extra_delay = extra_ms,
            Fault::HealAll => faults.heal_all(),
            Fault::HealNetwork => faults.heal_network(),
            Fault::HushClient => unreachable!("handled above"),
        }
    }

    pub fn broken(&self) -> bool {
        self.checker.broken()
    }

    pub fn violations(&self) -> &[Violation] {
        &self.checker.violations
    }

    /// Replicas that are still running, with their committed state. A crashed
    /// node is excluded: it is a dead machine, and what it happens to have on
    /// its disk is not an answer to "did the cluster keep my data?".
    fn live_stores(&self) -> Vec<(NodeId, Store)> {
        self.sim
            .nodes
            .iter()
            .enumerate()
            .filter(|(id, _)| !self.sim.faults.crashed.contains(id))
            .filter_map(|(id, p)| p.store().map(|s| (id, s.clone())))
            .collect()
    }

    /// Settle the cluster, then check that no acknowledged write went
    /// missing. This is what catches a *silent* loss, where the client never
    /// happens to read the value back.
    ///
    /// Getting this right took two attempts, and the first one was worse than
    /// useless because it reported losses that had not happened:
    ///
    /// - It healed **everything**, which revived the crashed primary. In mode
    ///   A a crash preserves the log, so the zombie came back and
    ///   re-replicated the very write we were trying to catch it losing. The
    ///   check passed on a cluster that had genuinely lost data mid-run.
    /// - It settled for a **fixed amount of virtual time**. A follower learns
    ///   the new commit index on the leader's *next* heartbeat, so for a few
    ///   milliseconds after every single acknowledged write the followers are
    ///   legitimately one entry behind. Comparing then reports four
    ///   violations against a perfectly healthy quorum cluster.
    ///
    /// So: repair the network but leave the dead dead, stop the client adding
    /// new work, and then wait for the live replicas to actually agree rather
    /// than for a clock to run out.
    ///
    /// Returns the number of steps the settling took.
    pub fn quiesce_and_check(&mut self, max_steps: usize) -> usize {
        self.inject(Fault::HealNetwork);
        self.inject(Fault::HushClient);

        const CHUNK: usize = 500;
        /// Chunks of no change at all before we call it settled.
        const STILL: usize = 4;

        let mut taken = 0;
        let mut unchanged = 0;
        let mut last: Option<Vec<(NodeId, Store)>> = None;
        while taken < max_steps {
            let ran = self.run_steps(CHUNK.min(max_steps - taken));
            taken += ran;
            if ran == 0 {
                break;
            }
            let stores = self.live_stores();
            // Stopping early needs two things to be true, and the second one
            // cost a 100,000-seed sweep to discover.
            //
            // "Stores stopped changing" is not enough. A cluster in the
            // middle of an election storm also has unchanging state, because
            // nothing commits without a leader — and seed 89898 is exactly
            // that: node 4 stuck as a candidate on a short log while node 1
            // held the complete one. Declaring it settled there reported a
            // replica as having lost data when the election simply had not
            // finished handing it over yet.
            //
            // So: stop once state is still AND the cluster has either agreed
            // or given up electing. A live candidate means there is still
            // work in flight, whatever the stores say.
            //
            // The "or no candidate" half is what keeps this fast: mode A has
            // no candidates at all (it promotes on a timer), so a permanent
            // mode A divergence stops after a few chunks instead of burning
            // the whole budget on a cluster that will never back-fill.
            if last.as_ref() == Some(&stores) {
                unchanged += 1;
                let agreed = stores.windows(2).all(|w| w[0].1 == w[1].1);
                if unchanged >= STILL && (agreed || !self.live_candidate_exists()) {
                    break;
                }
            } else {
                unchanged = 0;
            }
            last = Some(stores);
        }

        self.settled = true;
        let stores = self.live_stores();
        let at = self.sim.now;

        // Only hold the cluster to "every survivor has the write" while a
        // majority is still running.
        //
        // This is a statement about what quorum replication actually
        // promises, and getting it wrong made the sweep report a false
        // failure on seed 47, which kills three of five nodes. The two
        // survivors are a minority: they cannot elect a leader, so there is
        // nobody with the authority to tell them about a committed entry, and
        // one of them legitimately does not have it. Nothing is lost — the
        // entry is on the dead machines' disks and on one survivor's — the
        // cluster simply cannot serve it until a majority is back. A 5-node
        // quorum promises to survive 2 failures, not 3, and a test that
        // demands more is testing a claim nobody made.
        //
        // Mode A gets no free pass from this: killing one primary leaves four
        // of five running, so the check still runs and still catches it.
        if stores.len() >= majority(CLUSTER) {
            self.checker.check_converged(at, &stores);
        }
        taken
    }

    /// Is any running replica still trying to win an election? If so the
    /// cluster has unfinished business, however quiet its stored state looks.
    fn live_candidate_exists(&self) -> bool {
        (0..CLUSTER)
            .filter(|id| !self.sim.faults.crashed.contains(id))
            .any(|id| self.sim.nodes[id].role() == Some(Role::Candidate))
    }

    /// Replicas still running. Below [`majority`] of the cluster the system
    /// is past what it promises, and the UI says so rather than claiming a
    /// clean bill of health.
    pub fn live_count(&self) -> usize {
        (0..CLUSTER)
            .filter(|id| !self.sim.faults.crashed.contains(id))
            .count()
    }

    pub fn snapshot(&self) -> Snapshot {
        let nodes = (0..CLUSTER)
            .map(|id| {
                let f = &self.sim.faults;
                let (role, term, log_len, commit, value, leader) = match &self.sim.nodes[id] {
                    Peer::PrimaryBackup(r) => (
                        r.role,
                        0,
                        r.applied,
                        r.applied,
                        r.store.get(&COUNTER).copied(),
                        r.primary,
                    ),
                    Peer::Quorum(r) => (
                        r.role,
                        r.term,
                        r.log.len() as u64,
                        r.commit,
                        r.store.get(&COUNTER).copied(),
                        r.leader,
                    ),
                    Peer::Client(_) => unreachable!("client is not in 0..CLUSTER"),
                };
                NodeView {
                    id,
                    role,
                    term,
                    log_len,
                    commit,
                    value,
                    leader,
                    crashed: f.crashed.contains(&id),
                    paused: f.paused.contains(&id),
                    cut_from_client: f.cut.contains(&(CLIENT, id)),
                }
            })
            .collect();

        let client = match &self.sim.nodes[CLIENT] {
            Peer::Client(c) => ClientView {
                id: CLIENT,
                waiting: c.is_waiting(),
                completed: c.completed(),
                timeouts: c.timeouts,
                leader_hint: c.leader_hint,
            },
            _ => unreachable!("CLIENT slot must hold the client"),
        };

        Snapshot {
            now: self.sim.now,
            steps: self.steps,
            mode: self.mode,
            seed: self.seed,
            cluster: CLUSTER,
            key: COUNTER,
            should_be: self.checker.acked(COUNTER),
            nodes,
            client,
            stats: Stats {
                delivered: self.sim.delivered,
                dropped: self.sim.dropped,
                acked_writes: self.checker.acked_writes,
                acked_reads: self.checker.acked_reads,
                unknown: self.checker.unknown,
            },
            broken: self.checker.broken(),
            violations: self.checker.violations.clone(),
            recent: self.recent.iter().cloned().collect(),
        }
    }
}

#[derive(Serialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct NodeView {
    pub id: NodeId,
    pub role: Role,
    pub term: u64,
    pub log_len: u64,
    pub commit: u64,
    /// This replica's own idea of the counter's value.
    pub value: Option<Value>,
    pub leader: Option<NodeId>,
    pub crashed: bool,
    pub paused: bool,
    pub cut_from_client: bool,
}

#[derive(Serialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ClientView {
    pub id: NodeId,
    pub waiting: bool,
    pub completed: u64,
    pub timeouts: u64,
    pub leader_hint: Option<NodeId>,
}

#[derive(Serialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    pub delivered: u64,
    pub dropped: u64,
    pub acked_writes: u64,
    pub acked_reads: u64,
    pub unknown: u64,
}

#[derive(Serialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub now: Time,
    pub steps: u64,
    pub mode: Mode,
    pub seed: u64,
    pub cluster: usize,
    pub key: u32,
    /// The last acknowledged value: what every replica *should* hold.
    pub should_be: Option<Value>,
    pub nodes: Vec<NodeView>,
    pub client: ClientView,
    pub stats: Stats,
    pub broken: bool,
    pub violations: Vec<Violation>,
    pub recent: Vec<Trace>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_modes_make_progress_with_no_faults() {
        for mode in [Mode::PrimaryBackup, Mode::Quorum] {
            let mut w = World::new(mode, 7);
            w.run_steps(20_000);
            let s = w.snapshot();
            assert!(
                s.stats.acked_writes > 5,
                "{} acked only {} writes",
                mode.label(),
                s.stats.acked_writes
            );
            assert!(!w.broken(), "{}: {:?}", mode.label(), w.violations());
        }
    }

    #[test]
    fn a_replay_link_reproduces_the_run_exactly() {
        let mut original = World::new(Mode::PrimaryBackup, 1234);
        original.run_steps(2_000);
        original.inject(Fault::Kill { node: 0 });
        original.run_steps(3_000);
        original.inject(Fault::Split { at: 1 });
        original.run_steps(5_000);

        let link = original.to_replay();
        let replayed = World::replay(&link);

        assert_eq!(replayed.sim.now, original.sim.now);
        assert_eq!(replayed.steps, original.steps);
        assert_eq!(
            replayed.sim.observed, original.sim.observed,
            "a replay must land on the same history, or a bug report is worthless"
        );
        assert_eq!(replayed.violations(), original.violations());
    }

    #[test]
    fn snapshot_serialises_for_the_browser() {
        let mut w = World::new(Mode::Quorum, 5);
        w.run_steps(5_000);
        let json = serde_json::to_string(&w.snapshot()).expect("snapshot must serialise");
        assert!(json.contains("\"shouldBe\""), "camelCase for JS: {json}");
        assert!(json.contains("\"mode\":\"quorum\""));
    }
}
