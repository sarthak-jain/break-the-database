//! The client: a closed-loop, sequential workload generator that doubles as
//! the history recorder.
//!
//! Sequential — one operation outstanding at a time — is a design decision,
//! not a shortcut. It is what lets the checker in [`crate::history`] be O(n)
//! and exact instead of an exponential search, and it is what makes the
//! browser's "you broke it" banner trustworthy enough to show a stranger.
//!
//! The client is a [`Node`] like any replica, so it lives inside the
//! simulator and is subject to the same faults: you can partition the client
//! away from the cluster, which is its own interesting failure mode.

use crate::history::{Call, Event, Reply};
use crate::kv::{Key, Msg, OpId, Value};
use crate::sim::{Node, NodeId, Outbox, Time};

/// The key every operation touches. One register keeps the UI legible: a
/// single number on screen that should only ever go up.
pub const COUNTER: Key = 1;

#[derive(Clone, Debug)]
struct Inflight {
    op: OpId,
    call: Call,
    sent_to: NodeId,
    deadline: Time,
}

#[derive(Clone, Debug)]
pub struct Client {
    pub id: NodeId,
    /// Replica ids, `0..cluster`.
    cluster: usize,
    /// Best guess at the current leader. Updated from `Redirect`.
    pub leader_hint: Option<NodeId>,
    next_op: OpId,
    /// Value for the next write. Monotonically increasing, so a read that
    /// goes *backwards* is visibly wrong on screen.
    next_value: Value,
    inflight: Option<Inflight>,
    /// Virtual ms to wait before declaring an operation's outcome unknown.
    pub timeout: Time,
    /// Virtual ms to wait between finishing one operation and starting the
    /// next, so the event log is readable at animation speed.
    pub think_time: Time,
    ready_at: Time,
    /// Round-robin cursor used when there is no leader hint.
    probe: usize,
    pub timeouts: u64,
    /// Stop starting new operations, but finish or time out the current one.
    /// Set while settling the cluster: you cannot tell whether replication
    /// has caught up if the client keeps piling on new writes.
    pub hushed: bool,
}

impl Client {
    pub fn new(id: NodeId, cluster: usize) -> Self {
        Client {
            id,
            cluster,
            leader_hint: Some(0),
            next_op: 1,
            next_value: 1,
            inflight: None,
            timeout: 600,
            think_time: 40,
            ready_at: 0,
            probe: 0,
            timeouts: 0,
            hushed: false,
        }
    }

    /// Every 4th operation is a read. Reads are what expose a stale replica,
    /// writes are what create something to lose.
    fn next_call(&mut self) -> Call {
        if self.next_op.is_multiple_of(4) {
            Call::Read { key: COUNTER }
        } else {
            let value = self.next_value;
            self.next_value += 1;
            Call::Write {
                key: COUNTER,
                value,
            }
        }
    }

    fn target(&mut self) -> NodeId {
        match self.leader_hint {
            Some(n) if n < self.cluster => n,
            _ => {
                let n = self.probe % self.cluster;
                self.probe += 1;
                n
            }
        }
    }

    fn issue(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        let call = self.next_call();
        let op = self.next_op;
        self.next_op += 1;
        let to = self.target();
        let msg = match call {
            Call::Write { key, value } => Msg::Write { op, key, value },
            Call::Read { key } => Msg::Read { op, key },
        };
        self.inflight = Some(Inflight {
            op,
            call,
            sent_to: to,
            deadline: now + self.timeout,
        });
        out.observe(Event::Invoke {
            at: now,
            op,
            node: to,
            call,
        });
        out.send(to, msg);
    }

    /// Resend the current operation to a new node after a redirect. No new
    /// history event: from the client's point of view this is still the same
    /// in-flight operation, which is exactly how a real driver's retry
    /// behaves and exactly why duplicate delivery has to be safe.
    fn retry(&mut self, now: Time, to: NodeId, out: &mut Outbox<Msg, Event>) {
        let Some(f) = self.inflight.as_mut() else {
            return;
        };
        f.sent_to = to;
        let msg = match f.call {
            Call::Write { key, value } => Msg::Write {
                op: f.op,
                key,
                value,
            },
            Call::Read { key } => Msg::Read { op: f.op, key },
        };
        // Give the retry a fresh share of the budget, but never extend past
        // twice the original timeout: a client that retries forever never
        // records the "unknown" outcome that makes the history interesting.
        f.deadline = f.deadline.max(now + self.timeout / 2);
        out.send(to, msg);
    }

    /// Operations the client has finished, successfully or not.
    pub fn completed(&self) -> OpId {
        self.next_op - 1 - u64::from(self.inflight.is_some())
    }

    pub fn is_waiting(&self) -> bool {
        self.inflight.is_some()
    }
}

impl Node for Client {
    type Msg = Msg;
    type Obs = Event;

    fn on_message(&mut self, now: Time, from: NodeId, msg: Msg, out: &mut Outbox<Msg, Event>) {
        match msg {
            Msg::WriteOk { op } => {
                if self.inflight.as_ref().is_some_and(|f| f.op == op) {
                    self.inflight = None;
                    self.ready_at = now + self.think_time;
                    out.observe(Event::Ok {
                        at: now,
                        op,
                        node: from,
                        reply: Reply::WriteOk,
                    });
                }
            }
            Msg::ReadOk { op, key, value } => {
                if self.inflight.as_ref().is_some_and(|f| f.op == op) {
                    self.inflight = None;
                    self.ready_at = now + self.think_time;
                    out.observe(Event::Ok {
                        at: now,
                        op,
                        node: from,
                        reply: Reply::ReadOk { key, value },
                    });
                }
            }
            Msg::Redirect { op, leader } if self.inflight.as_ref().is_some_and(|f| f.op == op) => {
                {
                    // Trust the hint, but if it points back at the node that
                    // just redirected us, or at nobody, probe instead.
                    let next = match leader {
                        Some(l) if l != from && l < self.cluster => {
                            self.leader_hint = Some(l);
                            l
                        }
                        _ => {
                            self.leader_hint = None;
                            self.target()
                        }
                    };
                    self.retry(now, next, out);
                }
            }
            _ => {} // replication traffic is none of the client's business
        }
    }

    fn on_tick(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        if let Some(f) = self.inflight.clone() {
            if now >= f.deadline {
                // THE important line in this file. A timeout is not a
                // failure: the write may have happened, may happen later, or
                // may never happen. Recording it as `Info` rather than a
                // failure is what keeps the checker honest.
                self.inflight = None;
                self.timeouts += 1;
                self.ready_at = now + self.think_time;
                // The node we were talking to is evidently not useful.
                if self.leader_hint == Some(f.sent_to) {
                    self.leader_hint = None;
                }
                out.observe(Event::Info {
                    at: now,
                    op: f.op,
                    node: f.sent_to,
                });
            }
            return;
        }
        if !self.hushed && now >= self.ready_at {
            self.issue(now, out);
        }
    }
}
