//! Mode A: asynchronous primary-backup. The one that breaks.
//!
//! This is not a straw man. It is roughly what you get from MySQL with
//! `rpl_semi_sync` off, from Redis with Sentinel and the default
//! configuration, and from any system whose failover is "the node that stops
//! hearing heartbeats takes over". It is fast, it is simple, and it loses
//! acknowledged writes. The three omissions that do it, each marked below:
//!
//! 1. **Ack before replicating.** The primary answers the client out of its
//!    own memory. Anything not yet shipped dies with the primary.
//! 2. **No term on anything.** A primary that was deposed while paused comes
//!    back and keeps issuing writes, and backups have no way to tell that its
//!    instructions are from the past.
//! 3. **Failover on a timeout alone.** A node that cannot hear the primary
//!    concludes the primary is dead. On a network partition, both sides
//!    conclude it, and now there are two primaries.

use crate::history::Event;
use crate::kv::{majority, Key, Msg, Role, Store, Value};
use crate::sim::{Node, NodeId, Outbox, Time};

#[derive(Clone, Debug)]
pub struct Replica {
    pub id: NodeId,
    pub cluster: usize,
    pub role: Role,
    pub primary: Option<NodeId>,
    pub store: Store,
    /// Last time we heard from someone claiming to be primary.
    last_heard: Time,
    /// How long to wait before declaring the primary dead and promoting.
    pub failover_after: Time,
    pub heartbeat_every: Time,
    last_beat: Time,
    /// Count of writes this node has applied, shown in the UI as "log length"
    /// so the two modes have a comparable number on screen.
    pub applied: u64,
    /// Peers that have answered a heartbeat recently. Mode A does not use
    /// this to make decisions — that is the point — but the UI shows it, and
    /// it is what mode B turns into a quorum.
    pub seen_alive: Vec<bool>,
    /// Writes this primary has already acknowledged but not yet shipped to
    /// anybody. **This queue is the bug.** Its depth is how much
    /// acknowledged data dies with the machine.
    unreplicated: Vec<(Key, Value)>,
}

impl Replica {
    pub fn new(id: NodeId, cluster: usize) -> Self {
        Replica {
            id,
            cluster,
            // Node 0 starts as primary. Nothing elected it; it was configured.
            role: if id == 0 {
                Role::Leader
            } else {
                Role::Follower
            },
            primary: Some(0),
            store: Store::new(),
            last_heard: 0,
            failover_after: 400,
            heartbeat_every: 100,
            last_beat: 0,
            applied: 0,
            seen_alive: vec![false; cluster],
            unreplicated: Vec::new(),
        }
    }

    /// How many acknowledged writes would die with this node right now. The
    /// UI could show it as a little bar; mostly it exists so the tests can
    /// assert that the window is real.
    pub fn at_risk(&self) -> usize {
        self.unreplicated.len()
    }

    pub fn is_primary(&self) -> bool {
        self.role == Role::Leader
    }

    /// Reported in the UI next to mode B's real quorum, to make the contrast
    /// visible: mode A has the information and ignores it.
    pub fn live_peers(&self) -> usize {
        1 + self.seen_alive.iter().filter(|&&b| b).count()
    }

    pub fn has_majority_contact(&self) -> bool {
        self.live_peers() >= majority(self.cluster)
    }

    fn apply(&mut self, key: Key, value: Value) {
        self.store.insert(key, value);
        self.applied += 1;
    }
}

impl Node for Replica {
    type Msg = Msg;
    type Obs = Event;

    fn on_message(&mut self, now: Time, from: NodeId, msg: Msg, out: &mut Outbox<Msg, Event>) {
        match msg {
            Msg::Write { op, key, value } => {
                if !self.is_primary() {
                    out.send(
                        from,
                        Msg::Redirect {
                            op,
                            leader: self.primary,
                        },
                    );
                    return;
                }
                self.apply(key, value);
                // (1) ACK FIRST, SHIP LATER. The write goes into local
                // memory, the client is told "saved", and the data is queued
                // for the next heartbeat. That queue is what "asynchronous
                // replication" means, and its depth — up to
                // `heartbeat_every` worth of writes — is the amount of
                // acknowledged data that dies if this machine does.
                //
                // Shipping to the backups on this same line instead would
                // close the window to almost nothing and mode A would look
                // deceptively safe. It took a failing test to notice that:
                // the first version of this file replicated immediately and
                // killing the primary lost nothing across 200 seeds, because
                // the packets were already in flight before the kill landed.
                self.unreplicated.push((key, value));
                out.send(from, Msg::WriteOk { op });
            }
            Msg::Read { op, key } => {
                if !self.is_primary() {
                    out.send(
                        from,
                        Msg::Redirect {
                            op,
                            leader: self.primary,
                        },
                    );
                    return;
                }
                // Answered from local memory with no check that this node is
                // still the primary. A node that was partitioned away four
                // seconds ago will cheerfully serve a four-second-old value.
                let value = self.store.get(&key).copied();
                out.send(from, Msg::ReadOk { op, key, value });
            }
            Msg::Replicate { key, value } => {
                // (2) NO TERM. There is nothing in this message that says
                // which primary sent it or when, so there is no way to
                // reject an order from a primary that was deposed while it
                // was paused. Compare mode B's first branch on `Append`.
                self.apply(key, value);
                self.last_heard = now;
                self.primary = Some(from);
                if self.is_primary() && from < self.id {
                    // Two primaries noticed each other; the lower id wins.
                    // This heals split brain *eventually*, after both sides
                    // have already acknowledged writes to clients.
                    self.role = Role::Follower;
                }
            }
            Msg::Ping { leader } => {
                self.last_heard = now;
                self.primary = Some(leader);
                self.seen_alive[leader] = true;
                if self.is_primary() && leader < self.id {
                    self.role = Role::Follower;
                }
            }
            _ => {}
        }
    }

    fn on_tick(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        if self.is_primary() {
            if now >= self.last_beat + self.heartbeat_every {
                self.last_beat = now;
                // Take the backlog of already-acknowledged writes, then
                // heartbeat. `mem::take` swaps in an empty Vec and hands us
                // the full one: the values move, nothing is cloned, and the
                // queue is left empty.
                let batch: Vec<(Key, Value)> = std::mem::take(&mut self.unreplicated);
                for peer in (0..self.cluster).filter(|&p| p != self.id) {
                    for &(key, value) in &batch {
                        out.send(peer, Msg::Replicate { key, value });
                    }
                    out.send(peer, Msg::Ping { leader: self.id });
                }
            }
            return;
        }
        // (3) FAILOVER ON A TIMEOUT ALONE. No vote, no quorum, no check that
        // this node's copy of the data is the most complete one. Partition
        // the cluster 2/3 and both sides promote within half a second.
        if now >= self.last_heard + self.failover_after {
            self.role = Role::Leader;
            self.primary = Some(self.id);
            self.last_heard = now;
            self.last_beat = 0;
            self.seen_alive = vec![false; self.cluster];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outbox() -> Outbox<Msg, Event> {
        Outbox::new()
    }

    #[test]
    fn primary_acks_before_anyone_else_has_the_write() {
        let mut p = Replica::new(0, 5);
        let mut out = outbox();
        p.on_message(
            0,
            5,
            Msg::Write {
                op: 1,
                key: 1,
                value: 7,
            },
            &mut out,
        );

        assert!(
            out.sends
                .iter()
                .any(|(to, m)| *to == 5 && matches!(m, Msg::WriteOk { op: 1 })),
            "mode A acks immediately — that is its defining flaw"
        );
        assert!(
            !out.sends
                .iter()
                .any(|(_, m)| matches!(m, Msg::Replicate { .. })),
            "and ships nothing at all yet"
        );
        assert_eq!(p.at_risk(), 1, "one acknowledged write exists only here");
    }

    #[test]
    fn acknowledged_writes_sit_in_a_queue_until_the_next_heartbeat() {
        // The window, measured. Everything acknowledged between two
        // heartbeats is held on one machine and nowhere else.
        let mut p = Replica::new(0, 5);
        let mut out = outbox();
        for op in 1..=3 {
            p.on_message(
                op,
                5,
                Msg::Write {
                    op,
                    key: 1,
                    value: op,
                },
                &mut out,
            );
        }
        assert_eq!(p.at_risk(), 3, "three acknowledged writes, zero copies");

        out.sends.clear();
        p.on_tick(p.heartbeat_every + 1, &mut out);
        assert_eq!(p.at_risk(), 0, "the heartbeat drains the backlog");
        assert_eq!(
            out.sends
                .iter()
                .filter(|(_, m)| matches!(m, Msg::Replicate { .. }))
                .count(),
            12,
            "3 writes to each of 4 backups"
        );
    }

    #[test]
    fn backup_redirects_instead_of_answering() {
        let mut b = Replica::new(3, 5);
        let mut out = outbox();
        b.on_message(0, 5, Msg::Read { op: 1, key: 1 }, &mut out);
        assert!(matches!(
            out.sends.as_slice(),
            [(
                5,
                Msg::Redirect {
                    op: 1,
                    leader: Some(0)
                }
            )]
        ));
    }

    #[test]
    fn a_lonely_backup_promotes_itself_with_no_vote() {
        let mut b = Replica::new(3, 5);
        let mut out = outbox();
        b.on_tick(b.failover_after + 1, &mut out);
        assert!(
            b.is_primary(),
            "no quorum, no vote, no log check: just a clock"
        );
        assert!(!b.has_majority_contact(), "and it knows it is alone");
    }

    #[test]
    fn a_backup_takes_orders_from_a_deposed_primary() {
        // Node 1 has been promoted and node 2 follows it. Node 0, which was
        // paused through the whole failover, wakes up and replicates. Node 2
        // applies it, because there is no term to compare against.
        let mut n2 = Replica::new(2, 5);
        let mut out = outbox();
        n2.on_message(100, 1, Msg::Replicate { key: 1, value: 50 }, &mut out);
        assert_eq!(n2.store.get(&1), Some(&50));
        n2.on_message(101, 0, Msg::Replicate { key: 1, value: 9 }, &mut out);
        assert_eq!(
            n2.store.get(&1),
            Some(&9),
            "the stale primary's write won; mode B rejects this on term"
        );
    }
}
