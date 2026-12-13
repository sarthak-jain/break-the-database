//! The domain: what the database stores, and the wire format between nodes.
//!
//! Both replication modes speak the same `Msg` enum. That is deliberate: the
//! only thing that changes between "async primary-backup" and "majority
//! quorum with terms" is *when a node decides it is safe to answer the
//! client*, and sharing the wire format makes that the only difference you
//! can see in a diff.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type Term = u64;
/// 1-based log index. Index 0 means "before the beginning".
pub type Index = u64;
/// Client operation id, unique per client, monotonically increasing.
pub type OpId = u64;
pub type Key = u32;
pub type Value = u64;

use crate::sim::NodeId;

/// The replicated state machine. `BTreeMap`, not `HashMap`: iteration order of
/// a `HashMap` is randomised per process, and anything that leaks that order
/// into behaviour destroys determinism. This is the single most common way a
/// "deterministic" simulator stops being deterministic.
pub type Store = BTreeMap<Key, Value>;

/// One command in the replicated log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum Command {
    Write {
        key: Key,
        value: Value,
    },
    /// Reads go through the log too in quorum mode. That is slower than a
    /// leader-lease fast path, but it is linearizable by construction: a read
    /// cannot be answered by a leader that has already been deposed, because
    /// a deposed leader cannot commit anything. The fast path (Raft's
    /// read-index, or a leader lease) is a stretch goal, not a correctness
    /// requirement.
    Read {
        key: Key,
    },
    /// Raft's no-op: a new leader appends one so that entries from previous
    /// terms can be committed safely under the current term.
    Noop,
}

/// A log entry. `op` and `client` are carried so that the node which applies
/// the entry knows who to answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Entry {
    pub term: Term,
    pub cmd: Command,
    pub op: OpId,
    pub client: NodeId,
}

/// Everything that can travel over the simulated network.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Msg {
    // ---- client <-> cluster ----
    Write {
        op: OpId,
        key: Key,
        value: Value,
    },
    Read {
        op: OpId,
        key: Key,
    },
    WriteOk {
        op: OpId,
    },
    ReadOk {
        op: OpId,
        key: Key,
        value: Option<Value>,
    },
    /// "I am not the leader." Carries the sender's best guess so the client
    /// does not have to poll every node.
    Redirect {
        op: OpId,
        leader: Option<NodeId>,
    },

    // ---- replication (both modes) ----
    /// Mode A. No term, no previous-entry check, no commit index: the backup
    /// is told to take the value and it takes it. Every one of those three
    /// omissions is a separate way to lose or resurrect data.
    Replicate {
        key: Key,
        value: Value,
    },

    /// Mode B. Raft's AppendEntries, one entry at a time for legibility.
    /// `entry: None` is a heartbeat.
    Append {
        term: Term,
        leader: NodeId,
        prev_index: Index,
        prev_term: Term,
        entry: Option<Entry>,
        leader_commit: Index,
    },
    AppendOk {
        term: Term,
        /// Highest index the follower now has.
        match_index: Index,
    },
    AppendNo {
        term: Term,
        /// Where the follower's log actually ends, so the leader can back up
        /// in one round trip instead of one index at a time.
        log_end: Index,
    },

    // ---- failure detection / election ----
    /// Mode A's heartbeat. Note what it does not have: a term.
    Ping {
        leader: NodeId,
    },
    RequestVote {
        term: Term,
        candidate: NodeId,
        last_index: Index,
        last_term: Term,
    },
    Vote {
        term: Term,
        granted: bool,
    },
}

/// Which replication protocol the cluster is running.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// Async primary-backup. Acks the client before anyone else has the data.
    /// Designed to be breakable; it is the half of the demo that is fun.
    PrimaryBackup,
    /// Majority quorum with terms. Should be unbreakable. Prove otherwise.
    Quorum,
}

impl Mode {
    pub fn label(self) -> &'static str {
        match self {
            Mode::PrimaryBackup => "async primary-backup",
            Mode::Quorum => "majority quorum + terms",
        }
    }
}

/// What a node currently thinks it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// `n / 2 + 1`. Written once so the off-by-one lives in exactly one place.
pub const fn majority(cluster: usize) -> usize {
    cluster / 2 + 1
}

#[cfg(test)]
mod tests {
    use super::majority;

    #[test]
    fn majorities_of_small_clusters() {
        assert_eq!(majority(1), 1);
        assert_eq!(majority(3), 2);
        assert_eq!(majority(5), 3);
        assert_eq!(majority(7), 4);
    }

    #[test]
    fn any_two_majorities_intersect() {
        // The whole reason quorum replication is safe: there is no way to pick
        // two majorities of the same cluster that share no member, so a new
        // leader's voters always include someone who stored the last commit.
        for n in [3usize, 5, 7, 9] {
            let m = majority(n);
            assert!(2 * m > n, "two majorities of {n} could be disjoint");
        }
    }
}
