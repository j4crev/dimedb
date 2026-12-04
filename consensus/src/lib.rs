//! Consensus-based RPO=0 replication and unattended automatic failover for dimeDB.
//!
//! Built as an optional layer outside the core `dimedb` crate so that core
//! remains purely local, embedded, and zero-networking.
//!
//! - [`raft`]: Sans-I/O Raft state machine (PreVote, fast log backtracking,
//!   `ReadIndex`, `TimeoutNow` leadership transfer, `InstallSnapshot`).
//! - [`raft_log`]: Durable, CRC32C-checked, truncatable Raft log + `HardState`
//!   backed by `dimedb::disk::Dir`.
//! - [`transport`]: Framed, CRC32C-checked TCP peer transport with constant-time
//!   `auth_token` authentication.
//! - [`node::ConsensusNode`]: Live multi-threaded consensus node with warm
//!   in-memory `Follower <-> Leader` transitions, background housekeeping on
//!   every node, and cluster-wide atomic Wasm rule hot-swap.

pub mod node;
pub mod raft;
pub mod raft_log;
pub mod snapshot;
pub mod transport;

pub use crate::node::{
    AppBlobHandler, AppSnapshotExporter, AppSnapshotInstaller, CallError, ClusterConfig,
    ConsensusNode, ConsensusPending, ReadConsistency, RuleCompiler, SnapshotInstalledHandler,
};
pub use crate::raft::{Message, RaftConfig, RaftCore, Ready, Role, SnapshotData};
pub use crate::raft_log::{HardState, LogEntry, NodeId, RaftPayload, RaftStorage};
pub use crate::transport::{TcpTransport, TransportConfig};
