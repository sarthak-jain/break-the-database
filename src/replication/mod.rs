//! The two replication protocols.
//!
//! They share the simulator, the wire format, the client and the checker.
//! The *only* thing that differs is when a node decides it is safe to answer
//! the client — which is the entire lesson of this project.
//!
//! | | [`primary_backup`] (mode A) | [`quorum`] (mode B) |
//! |---|---|---|
//! | acks a write | the moment the primary has it in memory | after a majority has it in their log |
//! | answers a read | from whichever node thinks it is primary | only through a committed log entry |
//! | failover | heartbeat timeout, promote yourself | election with terms and a log-completeness check |
//! | rejects a deposed leader | it cannot: there is no term to compare | `if term < self.term { reject }` |
//! | loses acknowledged writes | yes, in a few clicks | it should not, and that is the claim under test |

pub mod primary_backup;
pub mod quorum;
