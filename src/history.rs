//! The history recorder and the safety checker.
//!
//! The checker answers one question: **did the cluster ever tell the client
//! something that no correct single-node database could have said?**
//!
//! It gets to be much simpler than a general linearizability checker
//! (Porcupine, Knossos) because the client here is *sequential*: one
//! operation outstanding at a time. A sequential history over a register has
//! exactly one candidate linearization — the order the client issued things
//! in — so there is no search, no exponential blow-up, and the check is O(n).
//! That is a deliberate trade: concurrent clients would need the real
//! algorithm, and that is a stretch goal.
//!
//! The one piece of genuine subtlety is **timeouts are not failures**. When a
//! client's write times out, the write may still be sitting in a queue and
//! may be applied later — possibly *after* operations the client issued
//! afterwards. So a timed-out value joins a per-key `maybe` set and stays
//! there for the rest of the run. That makes the checker *sound* (it never
//! reports a violation that isn't one) at the cost of being slightly weak.
//! For a demo that calls strangers' bluffs in public, soundness is the side
//! to err on.

use crate::kv::{Key, OpId, Store, Value};
use crate::sim::{NodeId, Time};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// What the client asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "call", rename_all = "camelCase")]
pub enum Call {
    Write { key: Key, value: Value },
    Read { key: Key },
}

/// What the client got back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "reply", rename_all = "camelCase")]
pub enum Reply {
    WriteOk,
    ReadOk { key: Key, value: Option<Value> },
}

/// One line of the history. This is the only thing the checker reads, which
/// is why the checker can be tested on hand-written histories with no
/// simulator at all (see the tests at the bottom).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "what", rename_all = "camelCase")]
pub enum Event {
    /// Client sent the request to `node`.
    Invoke {
        at: Time,
        op: OpId,
        node: NodeId,
        call: Call,
    },
    /// Client got a successful reply. This is the moment a write becomes
    /// *acknowledged*, and therefore the moment losing it becomes a bug.
    Ok {
        at: Time,
        op: OpId,
        node: NodeId,
        reply: Reply,
    },
    /// Client gave up waiting. The operation's outcome is **unknown**: it may
    /// have happened, may yet happen, may never happen.
    Info { at: Time, op: OpId, node: NodeId },
}

impl Event {
    pub fn at(&self) -> Time {
        match *self {
            Event::Invoke { at, .. } | Event::Ok { at, .. } | Event::Info { at, .. } => at,
        }
    }
    pub fn op(&self) -> OpId {
        match *self {
            Event::Invoke { op, .. } | Event::Ok { op, .. } | Event::Info { op, .. } => op,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ViolationKind {
    /// A write was acknowledged, and then a read did not see it (and no
    /// later write could explain the value that came back). This is the
    /// headline bug: the database said "saved" and then lost it.
    LostAckedWrite,
    /// A read returned an older value than the last acknowledged write.
    /// Usually a deposed primary still answering reads.
    StaleRead,
    /// A read returned a value nobody ever wrote. Means the log diverged or
    /// an entry was corrupted, not just reordered.
    PhantomValue,
    /// After every fault was healed and the cluster went quiet, a replica's
    /// committed state still disagreed with the last acknowledged write.
    /// Catches losses even when the client never read afterwards.
    DivergedAfterHealing,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Violation {
    pub at: Time,
    pub op: OpId,
    pub kind: ViolationKind,
    /// Human-readable, shown verbatim in the red banner in the browser.
    pub detail: String,
}

#[derive(Clone, Debug, Default)]
struct KeyState {
    /// Value of the most recent *acknowledged* write to this key.
    acked: Option<Value>,
    /// Values whose writes timed out. Any of these may legitimately turn up
    /// in a later read, forever.
    maybe: BTreeSet<Value>,
    /// Everything ever sent as a write, used to tell a stale value apart
    /// from a value out of thin air.
    ever: BTreeSet<Value>,
}

/// Replays a history and collects violations.
#[derive(Clone, Debug, Default)]
pub struct Checker {
    keys: BTreeMap<Key, KeyState>,
    /// op -> what the client asked for, so a reply can be interpreted.
    inflight: BTreeMap<OpId, (Call, NodeId)>,
    pub violations: Vec<Violation>,
    pub acked_writes: u64,
    pub acked_reads: u64,
    pub unknown: u64,
    /// How far through the history we have already read, so the browser can
    /// call `feed` every frame without re-checking everything.
    cursor: usize,
}

impl Checker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn broken(&self) -> bool {
        !self.violations.is_empty()
    }

    /// Consume any history entries we have not seen yet.
    pub fn feed(&mut self, history: &[Event]) {
        while self.cursor < history.len() {
            let ev = history[self.cursor];
            self.cursor += 1;
            self.apply(ev);
        }
    }

    /// Check a whole history from scratch. Used by the native tests.
    pub fn check(history: &[Event]) -> Self {
        let mut c = Checker::new();
        c.feed(history);
        c
    }

    fn apply(&mut self, ev: Event) {
        match ev {
            Event::Invoke { op, node, call, .. } => {
                if let Call::Write { key, value } = call {
                    self.keys.entry(key).or_default().ever.insert(value);
                }
                self.inflight.insert(op, (call, node));
            }
            Event::Info { op, .. } => {
                self.unknown += 1;
                // A timed-out write might still land. Remember the value as
                // permanently possible rather than pretending it failed.
                if let Some((Call::Write { key, value }, _)) = self.inflight.remove(&op) {
                    self.keys.entry(key).or_default().maybe.insert(value);
                }
            }
            Event::Ok {
                at,
                op,
                node,
                reply,
            } => {
                let Some((call, _)) = self.inflight.remove(&op) else {
                    // A reply with no matching invoke. Possible if the client
                    // already timed the op out; not a database bug.
                    return;
                };
                match (call, reply) {
                    (Call::Write { key, value }, Reply::WriteOk) => {
                        self.acked_writes += 1;
                        let st = self.keys.entry(key).or_default();
                        st.acked = Some(value);
                        // NOTE: `maybe` is deliberately not cleared. See the
                        // module docs: a write that timed out earlier can
                        // still be applied after this one.
                    }
                    (Call::Read { key }, Reply::ReadOk { value: got, .. }) => {
                        self.acked_reads += 1;
                        self.judge_read(at, op, node, key, got);
                    }
                    // Reply shape did not match the call. The node answered a
                    // different question than the one it was asked.
                    (call, reply) => self.violations.push(Violation {
                        at,
                        op,
                        kind: ViolationKind::PhantomValue,
                        detail: format!("node {node} answered {reply:?} to {call:?} (op {op})"),
                    }),
                }
            }
        }
    }

    fn judge_read(&mut self, at: Time, op: OpId, node: NodeId, key: Key, got: Option<Value>) {
        let st = self.keys.entry(key).or_default();
        match got {
            None => {
                if let Some(acked) = st.acked {
                    self.violations.push(Violation {
                        at,
                        op,
                        kind: ViolationKind::LostAckedWrite,
                        detail: format!(
                            "node {node} said key {key} is empty, but write({key}={acked}) \
                             was acknowledged earlier. That write is gone."
                        ),
                    });
                }
            }
            Some(v) => {
                let allowed = st.acked == Some(v) || st.maybe.contains(&v);
                if allowed {
                    return;
                }
                let kind = if !st.ever.contains(&v) {
                    ViolationKind::PhantomValue
                } else if st.acked.is_some() {
                    ViolationKind::StaleRead
                } else {
                    // Nothing acked yet, but a value came back that was only
                    // ever written by an operation that has not finished.
                    // Still a read of something no client was promised.
                    ViolationKind::StaleRead
                };
                let detail = match st.acked {
                    Some(acked) => format!(
                        "node {node} returned key {key}={v}, but the last acknowledged \
                         write was {key}={acked}."
                    ),
                    None => format!(
                        "node {node} returned key {key}={v}, but no write to key {key} \
                         has been acknowledged."
                    ),
                };
                self.violations.push(Violation {
                    at,
                    op,
                    kind,
                    detail,
                });
            }
        }
    }

    /// The last acknowledged value of a key, for the UI's "should be" readout.
    pub fn acked(&self, key: Key) -> Option<Value> {
        self.keys.get(&key).and_then(|s| s.acked)
    }

    /// Run after healing every fault and letting the cluster go quiet: every
    /// replica's committed state must agree with what was acknowledged.
    ///
    /// This is the check that catches a silent loss — mode A dropping an
    /// acknowledged write when the client never happens to read again.
    pub fn check_converged(&mut self, at: Time, replicas: &[(NodeId, Store)]) {
        for (&key, st) in &self.keys {
            let Some(acked) = st.acked else { continue };
            for (id, store) in replicas {
                let have = store.get(&key).copied();
                if have == Some(acked) || have.is_some_and(|v| st.maybe.contains(&v)) {
                    continue;
                }
                self.violations.push(Violation {
                    at,
                    op: 0,
                    kind: ViolationKind::DivergedAfterHealing,
                    detail: format!(
                        "after healing, replica {id} has key {key}={have:?} but \
                         {key}={acked} was acknowledged to the client"
                    ),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(at: Time, op: OpId, value: Value) -> Event {
        Event::Invoke {
            at,
            op,
            node: 0,
            call: Call::Write { key: 1, value },
        }
    }
    fn r(at: Time, op: OpId) -> Event {
        Event::Invoke {
            at,
            op,
            node: 0,
            call: Call::Read { key: 1 },
        }
    }
    fn ok_w(at: Time, op: OpId) -> Event {
        Event::Ok {
            at,
            op,
            node: 0,
            reply: Reply::WriteOk,
        }
    }
    fn ok_r(at: Time, op: OpId, value: Option<Value>) -> Event {
        Event::Ok {
            at,
            op,
            node: 0,
            reply: Reply::ReadOk { key: 1, value },
        }
    }
    fn info(at: Time, op: OpId) -> Event {
        Event::Info { at, op, node: 0 }
    }

    #[test]
    fn a_clean_history_is_clean() {
        let h = vec![w(0, 1, 7), ok_w(5, 1), r(6, 2), ok_r(9, 2, Some(7))];
        let c = Checker::check(&h);
        assert!(!c.broken(), "{:?}", c.violations);
        assert_eq!(c.acked_writes, 1);
        assert_eq!(c.acked_reads, 1);
    }

    #[test]
    fn reading_nothing_after_an_acked_write_is_a_lost_write() {
        let h = vec![w(0, 1, 7), ok_w(5, 1), r(6, 2), ok_r(9, 2, None)];
        let c = Checker::check(&h);
        assert_eq!(c.violations.len(), 1);
        assert_eq!(c.violations[0].kind, ViolationKind::LostAckedWrite);
    }

    #[test]
    fn reading_an_older_value_is_a_stale_read() {
        let h = vec![
            w(0, 1, 6),
            ok_w(2, 1),
            w(3, 2, 7),
            ok_w(5, 2),
            r(6, 3),
            ok_r(9, 3, Some(6)),
        ];
        let c = Checker::check(&h);
        assert_eq!(c.violations.len(), 1);
        assert_eq!(c.violations[0].kind, ViolationKind::StaleRead);
    }

    #[test]
    fn a_value_nobody_wrote_is_a_phantom() {
        let h = vec![w(0, 1, 7), ok_w(5, 1), r(6, 2), ok_r(9, 2, Some(99))];
        let c = Checker::check(&h);
        assert_eq!(c.violations.len(), 1);
        assert_eq!(c.violations[0].kind, ViolationKind::PhantomValue);
    }

    #[test]
    fn a_timed_out_write_may_appear_later() {
        // The crux of "timeouts are unknown". op 1 timed out, op 2 was acked,
        // and then a read returns op 1's value. That is allowed: op 1's
        // message could have been stuck in a queue the whole time.
        let h = vec![
            w(0, 1, 6),
            info(100, 1),
            w(101, 2, 7),
            ok_w(105, 2),
            r(106, 3),
            ok_r(109, 3, Some(6)),
        ];
        let c = Checker::check(&h);
        assert!(!c.broken(), "{:?}", c.violations);
        assert_eq!(c.unknown, 1);
    }

    #[test]
    fn feeding_incrementally_matches_checking_at_once() {
        let h = vec![w(0, 1, 6), ok_w(2, 1), r(3, 2), ok_r(4, 2, Some(5))];
        let mut incr = Checker::new();
        for i in 1..=h.len() {
            incr.feed(&h[..i]);
        }
        assert_eq!(incr.violations, Checker::check(&h).violations);
    }

    #[test]
    fn divergence_after_healing_is_caught_without_a_read() {
        let h = vec![w(0, 1, 7), ok_w(5, 1)];
        let mut c = Checker::check(&h);
        let stores = vec![
            (0, Store::from([(1, 7)])),
            (1, Store::from([(1, 6)])), // never got the acked write
        ];
        c.check_converged(500, &stores);
        assert_eq!(c.violations.len(), 1);
        assert_eq!(c.violations[0].kind, ViolationKind::DivergedAfterHealing);
    }
}
