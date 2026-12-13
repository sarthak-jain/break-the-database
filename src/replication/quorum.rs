//! Mode B: majority quorum with terms. The one that should not break.
//!
//! This is Raft's safety core: terms, a log-completeness check on votes,
//! commit-on-majority, and a no-op entry at the start of each term. Log
//! compaction, membership changes, pre-vote and the read fast path are left
//! out; none of them affect the safety claim the demo makes, and leaving
//! them out keeps this file short enough to read in one sitting.
//!
//! Four lines carry the entire safety argument. Each is marked `SAFETY` and
//! each one, deleted, produces a *different* data-loss bug that the 100,000
//! seed sweep in `tests/mode_b_is_safe.rs` catches. That is the exercise:
//! delete one, watch which test fails, and you will remember why it is there
//! for the rest of your career.
//!
//! 1. Reject anything from an older term.
//! 2. Only grant a vote to a candidate whose log is at least as complete.
//! 3. Only commit an index once a majority has it **and** it was created in
//!    the current term.
//! 4. Only answer the client from a committed, current-term entry.

use crate::history::Event;
use crate::kv::{majority, Command, Entry, Index, Msg, Role, Store, Term};
use crate::sim::{Node, NodeId, Outbox, Time};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub struct Replica {
    pub id: NodeId,
    pub cluster: usize,

    // ---- state that would be on disk ----
    pub term: Term,
    pub voted_for: Option<NodeId>,
    /// 1-based: entry at index `i` is `log[i - 1]`.
    pub log: Vec<Entry>,

    // ---- volatile state ----
    pub role: Role,
    pub leader: Option<NodeId>,
    pub commit: Index,
    pub applied: Index,
    pub store: Store,

    // ---- leader-only bookkeeping ----
    /// Next index to send to each peer.
    next_index: Vec<Index>,
    /// Highest index known to be replicated on each peer.
    match_index: Vec<Index>,

    // ---- candidate-only bookkeeping ----
    votes: BTreeSet<NodeId>,

    // ---- timers ----
    pub heartbeat_every: Time,
    pub election_base: Time,
    pub election_jitter: Time,
    election_deadline: Time,
    last_beat: Time,

    /// Per-node RNG, seeded from (run seed, node id). Election timeouts have
    /// to be randomised or two candidates split the vote forever â€” but they
    /// must also be *reproducible*, so this is a seeded stream per node and
    /// never the OS entropy source.
    rng: ChaCha8Rng,
}

impl Replica {
    pub fn new(id: NodeId, cluster: usize, seed: u64) -> Self {
        let mut r = Replica {
            id,
            cluster,
            term: 0,
            voted_for: None,
            log: Vec::new(),
            role: Role::Follower,
            leader: None,
            commit: 0,
            applied: 0,
            store: Store::new(),
            next_index: vec![1; cluster],
            match_index: vec![0; cluster],
            votes: BTreeSet::new(),
            heartbeat_every: 60,
            election_base: 300,
            election_jitter: 300,
            election_deadline: 0,
            last_beat: 0,
            rng: ChaCha8Rng::seed_from_u64(seed ^ ((id as u64 + 1) << 32)),
        };
        r.reset_election_timer(0);
        r
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn last_index(&self) -> Index {
        self.log.len() as Index
    }

    pub fn last_term(&self) -> Term {
        self.log.last().map_or(0, |e| e.term)
    }

    fn term_at(&self, index: Index) -> Term {
        if index == 0 {
            0
        } else {
            self.log.get(index as usize - 1).map_or(0, |e| e.term)
        }
    }

    fn majority(&self) -> usize {
        majority(self.cluster)
    }

    fn reset_election_timer(&mut self, now: Time) {
        let jitter = if self.election_jitter == 0 {
            0
        } else {
            self.rng.random_range(0..self.election_jitter)
        };
        self.election_deadline = now + self.election_base + jitter;
    }

    /// Anything that moves us to a newer term puts us back to being a plain
    /// follower with no vote cast. Forgetting the `voted_for = None` here is
    /// a classic Raft bug: the node refuses to vote in the new term.
    fn step_down(&mut self, now: Time, term: Term) {
        self.term = term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.leader = None;
        self.votes.clear();
        self.reset_election_timer(now);
    }

    fn start_election(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        self.term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.votes.clear();
        self.votes.insert(self.id);
        self.leader = None;
        self.reset_election_timer(now);

        if self.votes.len() >= self.majority() {
            self.become_leader(now, out);
            return;
        }
        for peer in (0..self.cluster).filter(|&p| p != self.id) {
            out.send(
                peer,
                Msg::RequestVote {
                    term: self.term,
                    candidate: self.id,
                    last_index: self.last_index(),
                    last_term: self.last_term(),
                },
            );
        }
    }

    fn become_leader(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.votes.clear();
        let end = self.last_index();
        self.next_index = vec![end + 1; self.cluster];
        self.match_index = vec![0; self.cluster];
        self.match_index[self.id] = end;

        // Raft's no-op. Without it, a fresh leader holding entries from an
        // older term can never commit them (SAFETY 3 forbids committing an
        // old-term entry on its own), and those entries would hang around
        // uncommitted forever. Appending a current-term entry and committing
        // *that* carries everything before it over the line.
        self.log.push(Entry {
            term: self.term,
            cmd: Command::Noop,
            op: 0,
            client: self.id,
        });
        self.match_index[self.id] = self.last_index();

        self.last_beat = now;
        self.broadcast(out);
        self.advance_commit(out);
    }

    fn broadcast(&mut self, out: &mut Outbox<Msg, Event>) {
        // `me` and `n` are copied out before the loop on purpose. Writing
        // `(0..self.cluster).filter(|&p| p != self.id)` makes the closure
        // hold an immutable borrow of `*self` for the whole loop, and
        // `send_append` needs `&mut self` inside it — E0502. Copying two
        // `usize`s out first ends that borrow before the loop body runs.
        // This is rule 1 from the project notes in miniature: take the data
        // you need out of the thing you are about to mutate.
        let (me, n) = (self.id, self.cluster);
        for peer in (0..n).filter(|&p| p != me) {
            self.send_append(peer, out);
        }
    }

    /// One entry per round trip. Batching is an optimisation, not a safety
    /// property, and one entry at a time makes the animation readable.
    fn send_append(&mut self, peer: NodeId, out: &mut Outbox<Msg, Event>) {
        let next = self.next_index[peer].max(1);
        let prev_index = next - 1;
        let msg = Msg::Append {
            term: self.term,
            leader: self.id,
            prev_index,
            prev_term: self.term_at(prev_index),
            entry: self.log.get(next as usize - 1).copied(),
            leader_commit: self.commit,
        };
        out.send(peer, msg);
    }

    fn append_from_client(
        &mut self,
        cmd: Command,
        op: u64,
        client: NodeId,
        out: &mut Outbox<Msg, Event>,
    ) {
        self.log.push(Entry {
            term: self.term,
            cmd,
            op,
            client,
        });
        self.match_index[self.id] = self.last_index();
        self.broadcast(out);
        // A single-node cluster commits immediately; for 5 nodes this is a
        // no-op until the first AppendOk arrives.
        self.advance_commit(out);
    }

    fn advance_commit(&mut self, out: &mut Outbox<Msg, Event>) {
        if !self.is_leader() {
            return;
        }
        let mut new_commit = self.commit;
        for n in (self.commit + 1)..=self.last_index() {
            let stored = (0..self.cluster)
                .filter(|&p| self.match_index[p] >= n)
                .count();
            // SAFETY 3. Two conditions, and dropping either one loses data.
            //
            // `stored >= majority` is quorum intersection: any future
            // leader needs votes from a majority, and two majorities of the
            // same cluster always share a member, so at least one voter has
            // this entry â€” and SAFETY 2 means the candidate with the shorter
            // log cannot win.
            //
            // `term_at(n) == self.term` is Raft's figure-8 rule. An entry
            // replicated to a majority is still not safe if it was created
            // in an *older* term: a different leader from a later term can
            // still overwrite it. Only committing current-term entries (and,
            // through them, everything before) closes that hole.
            if stored >= self.majority() && self.term_at(n) == self.term {
                new_commit = n;
            }
        }
        if new_commit > self.commit {
            self.commit = new_commit;
            self.apply_committed(out);
        }
    }

    fn apply_committed(&mut self, out: &mut Outbox<Msg, Event>) {
        while self.applied < self.commit {
            self.applied += 1;
            let entry = self.log[self.applied as usize - 1];
            // SAFETY 4. Answer the client only if we are the leader *of the
            // term that created this entry*. A follower applying the same
            // entry must stay silent, and a new leader must not answer for
            // its predecessor's requests: it has no idea whether the old
            // leader already answered, and the client would see a reply to
            // an operation it has already given up on.
            let mine = self.is_leader() && entry.term == self.term;
            match entry.cmd {
                Command::Write { key, value } => {
                    self.store.insert(key, value);
                    if mine {
                        out.send(entry.client, Msg::WriteOk { op: entry.op });
                    }
                }
                Command::Read { key } => {
                    let value = self.store.get(&key).copied();
                    if mine {
                        out.send(
                            entry.client,
                            Msg::ReadOk {
                                op: entry.op,
                                key,
                                value,
                            },
                        );
                    }
                }
                Command::Noop => {}
            }
        }
    }

    /// Does `(last_term, last_index)` describe a log at least as complete as
    /// ours? Lexicographic on (term, index) â€” term first, which is the part
    /// people get wrong.
    fn log_is_behind(&self, last_term: Term, last_index: Index) -> bool {
        (last_term, last_index) < (self.last_term(), self.last_index())
    }
}

impl Node for Replica {
    type Msg = Msg;
    type Obs = Event;

    fn on_message(&mut self, now: Time, from: NodeId, msg: Msg, out: &mut Outbox<Msg, Event>) {
        match msg {
            // ---------------- client traffic ----------------
            Msg::Write { op, key, value } => {
                if !self.is_leader() {
                    out.send(
                        from,
                        Msg::Redirect {
                            op,
                            leader: self.leader,
                        },
                    );
                    return;
                }
                self.append_from_client(Command::Write { key, value }, op, from, out);
            }
            Msg::Read { op, key } => {
                if !self.is_leader() {
                    out.send(
                        from,
                        Msg::Redirect {
                            op,
                            leader: self.leader,
                        },
                    );
                    return;
                }
                // The read goes through the log. A leader that has been
                // deposed cannot commit, so it cannot answer â€” which is
                // precisely why mode B has no stale reads and mode A does.
                self.append_from_client(Command::Read { key }, op, from, out);
            }

            // ---------------- replication ----------------
            Msg::Append {
                term,
                leader,
                prev_index,
                prev_term,
                entry,
                leader_commit,
            } => {
                // SAFETY 1. A message from an older term comes from a leader
                // that has been deposed and has not noticed â€” a node that
                // was paused through an election, say. Accepting it is how
                // split-brain writes get in. This is the single line that
                // mode A has no way to write, because mode A has no terms.
                if term < self.term {
                    out.send(
                        from,
                        Msg::AppendNo {
                            term: self.term,
                            log_end: self.last_index(),
                        },
                    );
                    return;
                }
                if term > self.term {
                    self.step_down(now, term);
                }
                self.role = Role::Follower;
                self.leader = Some(leader);
                self.reset_election_timer(now);

                // The log-matching property: refuse the append unless the
                // entry *before* it agrees with the leader's. The leader then
                // backs up, using `log_end` to do it in one round trip
                // instead of one index at a time.
                if prev_index > 0
                    && (prev_index > self.last_index() || self.term_at(prev_index) != prev_term)
                {
                    out.send(
                        from,
                        Msg::AppendNo {
                            term: self.term,
                            log_end: self.last_index(),
                        },
                    );
                    return;
                }

                if let Some(e) = entry {
                    let at = prev_index + 1;
                    if self.last_index() >= at {
                        if self.term_at(at) != e.term {
                            // Conflict: drop this entry and everything after
                            // it. Those entries were never committed, or
                            // SAFETY 2 and 3 would not have let this leader
                            // win the election.
                            self.log.truncate(at as usize - 1);
                            self.log.push(e);
                        }
                        // Same term at the same index means the same entry â€”
                        // a duplicate delivery. Leave the log alone, which is
                        // what makes retries harmless.
                    } else {
                        self.log.push(e);
                    }
                }

                // Never trust a commit index past the end of our own log.
                let safe_commit = leader_commit.min(self.last_index());
                if safe_commit > self.commit {
                    self.commit = safe_commit;
                    self.apply_committed(out);
                }
                out.send(
                    from,
                    Msg::AppendOk {
                        term: self.term,
                        match_index: self.last_index(),
                    },
                );
            }
            Msg::AppendOk { term, match_index } => {
                if term > self.term {
                    self.step_down(now, term);
                    return;
                }
                if !self.is_leader() || term != self.term {
                    return; // a reply from an earlier term we no longer own
                }
                self.match_index[from] = self.match_index[from].max(match_index);
                self.next_index[from] = self.match_index[from] + 1;
                self.advance_commit(out);
                // Keep streaming while this peer is behind, rather than
                // waiting for the next heartbeat.
                if self.next_index[from] <= self.last_index() {
                    self.send_append(from, out);
                }
            }
            Msg::AppendNo { term, log_end } => {
                if term > self.term {
                    self.step_down(now, term);
                    return;
                }
                if !self.is_leader() || term != self.term {
                    return;
                }
                let back_to = (log_end + 1).min(self.next_index[from].saturating_sub(1));
                self.next_index[from] = back_to.max(1);
                self.send_append(from, out);
            }

            // ---------------- election ----------------
            Msg::RequestVote {
                term,
                candidate,
                last_index,
                last_term,
            } => {
                if term < self.term {
                    out.send(
                        from,
                        Msg::Vote {
                            term: self.term,
                            granted: false,
                        },
                    );
                    return;
                }
                if term > self.term {
                    self.step_down(now, term);
                }
                // SAFETY 2. Refuse a candidate whose log is shorter or from
                // an older term. Together with SAFETY 3 this is the leader
                // completeness property: a node missing a committed entry can
                // never win, so a committed entry can never be lost. Delete
                // the `&& !self.log_is_behind(..)` and the sweep finds a
                // seed where a stale node wins and rolls back a committed
                // write within a few thousand steps.
                let free_vote = self.voted_for.is_none() || self.voted_for == Some(candidate);
                let granted = free_vote && !self.log_is_behind(last_term, last_index);
                if granted {
                    self.voted_for = Some(candidate);
                    // Do not start our own election while someone we have
                    // endorsed is still trying.
                    self.reset_election_timer(now);
                }
                out.send(
                    from,
                    Msg::Vote {
                        term: self.term,
                        granted,
                    },
                );
            }
            Msg::Vote { term, granted } => {
                if term > self.term {
                    self.step_down(now, term);
                    return;
                }
                if self.role != Role::Candidate || term != self.term {
                    return;
                }
                if granted {
                    self.votes.insert(from);
                    if self.votes.len() >= self.majority() {
                        self.become_leader(now, out);
                    }
                }
            }

            // Mode A's wire messages. A quorum node must never act on them.
            Msg::Replicate { .. } | Msg::Ping { .. } => {}
            Msg::WriteOk { .. } | Msg::ReadOk { .. } | Msg::Redirect { .. } => {}
        }
    }

    fn on_tick(&mut self, now: Time, out: &mut Outbox<Msg, Event>) {
        if self.is_leader() {
            if now >= self.last_beat + self.heartbeat_every {
                self.last_beat = now;
                self.broadcast(out);
            }
            return;
        }
        if now >= self.election_deadline {
            self.start_election(now, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leader(id: NodeId, cluster: usize) -> (Replica, Outbox<Msg, Event>) {
        let mut r = Replica::new(id, cluster, 1);
        let mut out = Outbox::new();
        // Hand it the term and the votes rather than simulating an election;
        // the election itself is covered by the integration tests.
        r.term = 5;
        r.become_leader(0, &mut out);
        out.sends.clear();
        (r, out)
    }

    #[test]
    fn a_write_is_not_acked_before_a_majority_has_it() {
        let (mut r, mut out) = leader(0, 5);
        r.on_message(
            10,
            9,
            Msg::Write {
                op: 1,
                key: 1,
                value: 7,
            },
            &mut out,
        );
        assert!(
            !out.sends
                .iter()
                .any(|(_, m)| matches!(m, Msg::WriteOk { .. })),
            "the whole difference from mode A: no ack yet"
        );
        let index = r.last_index();
        // Two followers is not a majority of five... with the leader, it is.
        out.sends.clear();
        r.on_message(
            20,
            1,
            Msg::AppendOk {
                term: 5,
                match_index: index,
            },
            &mut out,
        );
        assert!(!out
            .sends
            .iter()
            .any(|(_, m)| matches!(m, Msg::WriteOk { .. })));
        r.on_message(
            21,
            2,
            Msg::AppendOk {
                term: 5,
                match_index: index,
            },
            &mut out,
        );
        assert!(
            out.sends
                .iter()
                .any(|(to, m)| *to == 9 && matches!(m, Msg::WriteOk { op: 1 })),
            "3 of 5 have it, so now it is safe to answer"
        );
    }

    #[test]
    fn a_deposed_leaders_append_is_rejected_on_term() {
        // The mirror image of the mode A test: node 2 is in term 7 and node 0
        // arrives with term 5 orders. Mode A applied them. Mode B does not.
        let mut n2 = Replica::new(2, 5, 1);
        n2.term = 7;
        let mut out = Outbox::new();
        n2.on_message(
            100,
            0,
            Msg::Append {
                term: 5,
                leader: 0,
                prev_index: 0,
                prev_term: 0,
                entry: Some(Entry {
                    term: 5,
                    cmd: Command::Write { key: 1, value: 9 },
                    op: 1,
                    client: 9,
                }),
                leader_commit: 1,
            },
            &mut out,
        );
        assert!(n2.log.is_empty(), "stale leader's entry must not be stored");
        assert_eq!(n2.store.get(&1), None);
        assert!(matches!(
            out.sends.as_slice(),
            [(0, Msg::AppendNo { term: 7, .. })]
        ));
    }

    #[test]
    fn a_node_with_a_shorter_log_cannot_win() {
        let mut voter = Replica::new(1, 5, 1);
        voter.term = 4;
        voter.log = vec![
            Entry {
                term: 4,
                cmd: Command::Noop,
                op: 0,
                client: 0,
            },
            Entry {
                term: 4,
                cmd: Command::Write { key: 1, value: 1 },
                op: 1,
                client: 9,
            },
        ];
        let mut out = Outbox::new();
        voter.on_message(
            10,
            3,
            Msg::RequestVote {
                term: 5,
                candidate: 3,
                last_index: 1,
                last_term: 4,
            },
            &mut out,
        );
        assert!(matches!(
            out.sends.as_slice(),
            [(3, Msg::Vote { granted: false, .. })]
        ));

        // Same candidate, now with a complete log: granted.
        let mut out = Outbox::new();
        voter.voted_for = None;
        voter.on_message(
            11,
            3,
            Msg::RequestVote {
                term: 6,
                candidate: 3,
                last_index: 2,
                last_term: 4,
            },
            &mut out,
        );
        assert!(matches!(
            out.sends.as_slice(),
            [(3, Msg::Vote { granted: true, .. })]
        ));
    }

    #[test]
    fn one_vote_per_term() {
        let mut voter = Replica::new(1, 5, 1);
        let mut out = Outbox::new();
        voter.on_message(
            1,
            2,
            Msg::RequestVote {
                term: 3,
                candidate: 2,
                last_index: 0,
                last_term: 0,
            },
            &mut out,
        );
        voter.on_message(
            2,
            3,
            Msg::RequestVote {
                term: 3,
                candidate: 3,
                last_index: 0,
                last_term: 0,
            },
            &mut out,
        );
        let granted: Vec<bool> = out
            .sends
            .iter()
            .filter_map(|(_, m)| match m {
                Msg::Vote { granted, .. } => Some(*granted),
                _ => None,
            })
            .collect();
        assert_eq!(
            granted,
            vec![true, false],
            "two leaders in one term otherwise"
        );
    }

    #[test]
    fn a_duplicate_append_is_harmless() {
        let mut f = Replica::new(1, 5, 1);
        let entry = Entry {
            term: 2,
            cmd: Command::Write { key: 1, value: 7 },
            op: 1,
            client: 9,
        };
        let append = Msg::Append {
            term: 2,
            leader: 0,
            prev_index: 0,
            prev_term: 0,
            entry: Some(entry),
            leader_commit: 0,
        };
        let mut out = Outbox::new();
        f.on_message(1, 0, append.clone(), &mut out);
        f.on_message(2, 0, append, &mut out);
        assert_eq!(f.log.len(), 1, "retries must not duplicate log entries");
    }

    #[test]
    fn an_old_term_entry_is_not_committed_on_its_own() {
        // Raft's figure 8. Node 0 is leader in term 5 and carries one
        // uncommitted entry from term 4. Even once a majority stores that
        // entry, it must not be committed as a term-4 entry; only the
        // term-5 no-op can carry it over.
        let mut r = Replica::new(0, 5, 1);
        r.term = 5;
        r.log = vec![Entry {
            term: 4,
            cmd: Command::Write { key: 1, value: 7 },
            op: 1,
            client: 9,
        }];
        let mut out = Outbox::new();
        r.role = Role::Leader;
        r.leader = Some(0);
        r.next_index = vec![2; 5];
        r.match_index = vec![0; 5];
        r.match_index[0] = 1;
        r.match_index[1] = 1;
        r.match_index[2] = 1;
        r.advance_commit(&mut out);
        assert_eq!(
            r.commit, 0,
            "a term-4 entry on a majority is still not safe"
        );

        // Now append the term-5 no-op and replicate it.
        r.log.push(Entry {
            term: 5,
            cmd: Command::Noop,
            op: 0,
            client: 0,
        });
        r.match_index[0] = 2;
        r.match_index[1] = 2;
        r.match_index[2] = 2;
        r.advance_commit(&mut out);
        assert_eq!(r.commit, 2, "the no-op carries the old entry over the line");
        assert_eq!(r.store.get(&1), Some(&7));
    }
}
