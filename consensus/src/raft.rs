//! Sans-I/O Raft state machine with PreVote, fast log backtracking, ReadIndex
//! linearizable reads, TimeoutNow leadership transfer, and InstallSnapshot.
//!
//! All disk I/O goes through [`RaftStorage<D>`] (generic over `dimedb::disk::Dir`)
//! and all network I/O is returned as [`Ready`] actions, allowing both real TCP
//! clusters and deterministic fault-injection simulation to drive the exact
//! same state machine.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use dimedb::disk::Dir;
use dimedb::wire::{Reader, put_u32, put_u64};

use crate::raft_log::{LogEntry, NodeId, RaftPayload, RaftStorage};

/// Role of a node in the Raft cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// Configuration for [`RaftCore`].
#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This node's unique ID (must be non-zero).
    pub id: NodeId,
    /// IDs of all *other* voting peers in the cluster.
    pub peers: Vec<NodeId>,
    /// Base election timeout in ticks (randomized in `[base, 2 * base)`).
    pub election_timeout_ticks: u64,
    /// Heartbeat interval in ticks (must be `< election_timeout_ticks`).
    pub heartbeat_interval_ticks: u64,
    /// Maximum serialized bytes of log entries per `AppendEntriesReq`.
    pub max_append_bytes: usize,
}

impl RaftConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        RaftConfig {
            id,
            peers,
            election_timeout_ticks: 15,
            heartbeat_interval_ticks: 3,
            max_append_bytes: 2 * 1024 * 1024,
        }
    }

    pub fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    pub fn quorum(&self) -> usize {
        self.cluster_size() / 2 + 1
    }
}

/// Wire-serializable Raft RPC messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    PreVoteReq {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        term: u64,
        from: NodeId,
        granted: bool,
    },
    VoteReq {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        /// Set on `TimeoutNow` leadership transfer to bypass leader-lease check.
        is_transfer: bool,
    },
    VoteResp {
        term: u64,
        from: NodeId,
        granted: bool,
    },
    AppendEntriesReq {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
        /// Monotonic heartbeat/read-index round tag echoed back in `AppendEntriesResp`.
        round: u64,
    },
    AppendEntriesResp {
        term: u64,
        from: NodeId,
        success: bool,
        match_index: u64,
        conflict_term: u64,
        conflict_index: u64,
        round: u64,
    },
    TimeoutNow {
        term: u64,
        from: NodeId,
    },
    InstallSnapshotReq {
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        last_included_seq: u64,
        data: Vec<u8>,
    },
    InstallSnapshotResp {
        term: u64,
        from: NodeId,
        last_included_index: u64,
        success: bool,
    },
}

impl Message {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Message::PreVoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                out.push(1);
                put_u64(out, *term);
                put_u64(out, *candidate_id);
                put_u64(out, *last_log_index);
                put_u64(out, *last_log_term);
            }
            Message::PreVoteResp {
                term,
                from,
                granted,
            } => {
                out.push(2);
                put_u64(out, *term);
                put_u64(out, *from);
                out.push(u8::from(*granted));
            }
            Message::VoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                is_transfer,
            } => {
                out.push(3);
                put_u64(out, *term);
                put_u64(out, *candidate_id);
                put_u64(out, *last_log_index);
                put_u64(out, *last_log_term);
                out.push(u8::from(*is_transfer));
            }
            Message::VoteResp {
                term,
                from,
                granted,
            } => {
                out.push(4);
                put_u64(out, *term);
                put_u64(out, *from);
                out.push(u8::from(*granted));
            }
            Message::AppendEntriesReq {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                round,
            } => {
                out.push(5);
                put_u64(out, *term);
                put_u64(out, *leader_id);
                put_u64(out, *prev_log_index);
                put_u64(out, *prev_log_term);
                put_u64(out, *leader_commit);
                put_u64(out, *round);
                put_u32(out, entries.len() as u32);
                for e in entries {
                    e.encode(out);
                }
            }
            Message::AppendEntriesResp {
                term,
                from,
                success,
                match_index,
                conflict_term,
                conflict_index,
                round,
            } => {
                out.push(6);
                put_u64(out, *term);
                put_u64(out, *from);
                out.push(u8::from(*success));
                put_u64(out, *match_index);
                put_u64(out, *conflict_term);
                put_u64(out, *conflict_index);
                put_u64(out, *round);
            }
            Message::TimeoutNow { term, from } => {
                out.push(7);
                put_u64(out, *term);
                put_u64(out, *from);
            }
            Message::InstallSnapshotReq {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                last_included_seq,
                data,
            } => {
                out.push(8);
                put_u64(out, *term);
                put_u64(out, *leader_id);
                put_u64(out, *last_included_index);
                put_u64(out, *last_included_term);
                put_u64(out, *last_included_seq);
                put_u32(out, data.len() as u32);
                out.extend_from_slice(data);
            }
            Message::InstallSnapshotResp {
                term,
                from,
                last_included_index,
                success,
            } => {
                out.push(9);
                put_u64(out, *term);
                put_u64(out, *from);
                put_u64(out, *last_included_index);
                out.push(u8::from(*success));
            }
        }
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut r = Reader::new(bytes);
        let tag = r.u8()?;
        let msg = match tag {
            1 => Message::PreVoteReq {
                term: r.u64()?,
                candidate_id: r.u64()?,
                last_log_index: r.u64()?,
                last_log_term: r.u64()?,
            },
            2 => Message::PreVoteResp {
                term: r.u64()?,
                from: r.u64()?,
                granted: r.u8()? != 0,
            },
            3 => Message::VoteReq {
                term: r.u64()?,
                candidate_id: r.u64()?,
                last_log_index: r.u64()?,
                last_log_term: r.u64()?,
                is_transfer: r.u8()? != 0,
            },
            4 => Message::VoteResp {
                term: r.u64()?,
                from: r.u64()?,
                granted: r.u8()? != 0,
            },
            5 => {
                let term = r.u64()?;
                let leader_id = r.u64()?;
                let prev_log_index = r.u64()?;
                let prev_log_term = r.u64()?;
                let leader_commit = r.u64()?;
                let round = r.u64()?;
                let count = r.u32()? as usize;
                let mut entries = Vec::with_capacity(count.min(4096));
                for _ in 0..count {
                    entries.push(LogEntry::decode(&mut r)?);
                }
                Message::AppendEntriesReq {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    round,
                }
            }
            6 => Message::AppendEntriesResp {
                term: r.u64()?,
                from: r.u64()?,
                success: r.u8()? != 0,
                match_index: r.u64()?,
                conflict_term: r.u64()?,
                conflict_index: r.u64()?,
                round: r.u64()?,
            },
            7 => Message::TimeoutNow {
                term: r.u64()?,
                from: r.u64()?,
            },
            8 => {
                let term = r.u64()?;
                let leader_id = r.u64()?;
                let last_included_index = r.u64()?;
                let last_included_term = r.u64()?;
                let last_included_seq = r.u64()?;
                let len = r.u32()? as usize;
                let data = r.take(len)?.to_vec();
                Message::InstallSnapshotReq {
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    last_included_seq,
                    data,
                }
            }
            9 => Message::InstallSnapshotResp {
                term: r.u64()?,
                from: r.u64()?,
                last_included_index: r.u64()?,
                success: r.u8()? != 0,
            },
            _ => return None,
        };
        if !r.is_empty() {
            return None;
        }
        Some(msg)
    }
}

/// Snapshot received by a follower to install into its local `dimedb` store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotData {
    pub leader_id: NodeId,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub last_included_seq: u64,
    pub data: Vec<u8>,
}

/// Actions emitted by [`RaftCore`] after `tick`, `step`, `propose`, or `read_index`.
#[derive(Debug, Default)]
pub struct Ready {
    /// Outbound RPCs to send `(dest_node_id, message)`.
    pub messages: Vec<(NodeId, Message)>,
    /// Newly committed log entries in strict index order.
    pub committed: Vec<LogEntry>,
    /// Linearizable `ReadIndex` request IDs that are now safe to serve.
    pub read_ready: Vec<u64>,
    /// `ReadIndex` request IDs that failed because this node lost leadership.
    pub read_failed: Vec<u64>,
    /// Emitted whenever role or known leader changes.
    pub role_changed: Option<(Role, Option<NodeId>)>,
    /// Peers that fell behind `snapshot_index` and need an `InstallSnapshotReq`.
    pub need_snapshot_for: Vec<NodeId>,
    /// Snapshot received from the leader that the follower must install now.
    pub install_snapshot: Option<SnapshotData>,
}

impl Ready {
    pub fn merge(&mut self, mut other: Ready) {
        self.messages.append(&mut other.messages);
        self.committed.append(&mut other.committed);
        self.read_ready.append(&mut other.read_ready);
        self.read_failed.append(&mut other.read_failed);
        if other.role_changed.is_some() {
            self.role_changed = other.role_changed;
        }
        for p in other.need_snapshot_for {
            if !self.need_snapshot_for.contains(&p) {
                self.need_snapshot_for.push(p);
            }
        }
        if other.install_snapshot.is_some() {
            self.install_snapshot = other.install_snapshot;
        }
    }
}

struct PendingRead {
    id: u64,
    required_round: u64,
    required_commit: u64,
}

/// Pure sans-I/O Raft consensus state machine.
pub struct RaftCore<D: Dir> {
    cfg: RaftConfig,
    storage: RaftStorage<D>,
    role: Role,
    leader_id: Option<NodeId>,
    commit_index: u64,
    last_applied: u64,
    /// Index of the current leader's Noop entry (must be committed before ReadIndex).
    leader_noop_index: u64,
    /// Deterministic PRNG state for randomized election timeouts.
    rng: u64,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    /// Tracks whether we are in PreVote phase and for which target term.
    pre_voting: bool,
    pre_vote_term: u64,
    pre_votes_granted: BTreeSet<NodeId>,
    votes_granted: BTreeSet<NodeId>,
    /// Leader replication tracking.
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    /// Followers currently receiving a snapshot -> ticks remaining before retry.
    snapshot_inflight: BTreeMap<NodeId, u64>,
    /// Monotonic heartbeat/read-index round counter on leader.
    round: u64,
    peer_round_ack: BTreeMap<NodeId, u64>,
    pending_reads: Vec<PendingRead>,
    /// Active leadership transfer target and elapsed ticks since initiated.
    transfer_target: Option<NodeId>,
    transfer_elapsed: u64,
}

impl<D: Dir> RaftCore<D> {
    pub fn open(dir: D, cfg: RaftConfig, rng_seed: u64) -> io::Result<Self> {
        assert!(cfg.id != 0, "Raft NodeId must be non-zero");
        let storage = RaftStorage::open(dir)?;
        let snap_idx = storage.snapshot_index();
        let mut core = RaftCore {
            cfg,
            storage,
            role: Role::Follower,
            leader_id: None,
            commit_index: snap_idx,
            last_applied: snap_idx,
            leader_noop_index: 0,
            rng: rng_seed ^ 0x9e37_79b9_7f4a_7c15,
            election_elapsed: 0,
            election_timeout: 15,
            heartbeat_elapsed: 0,
            pre_voting: false,
            pre_vote_term: 0,
            pre_votes_granted: BTreeSet::new(),
            votes_granted: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            snapshot_inflight: BTreeMap::new(),
            round: 0,
            peer_round_ack: BTreeMap::new(),
            pending_reads: Vec::new(),
            transfer_target: None,
            transfer_elapsed: 0,
        };
        core.reset_election_timeout();
        Ok(core)
    }

    pub fn id(&self) -> NodeId {
        self.cfg.id
    }

    pub fn peers(&self) -> &[NodeId] {
        &self.cfg.peers
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn current_term(&self) -> u64 {
        self.storage.hard_state().current_term
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn last_index(&self) -> u64 {
        self.storage.last_index()
    }

    pub fn last_term(&self) -> u64 {
        self.storage.last_term()
    }

    pub fn snapshot_index(&self) -> u64 {
        self.storage.snapshot_index()
    }

    pub fn snapshot_term(&self) -> u64 {
        self.storage.snapshot_term()
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        self.storage.term_at(index)
    }

    pub fn is_transferring(&self) -> bool {
        self.transfer_target.is_some()
    }

    pub fn leader_noop_index(&self) -> u64 {
        self.leader_noop_index
    }

    /// Compacts committed log entries `<= index` once persisted in `dimedb`.
    pub fn compact_log(&mut self, index: u64, seq: u64) -> io::Result<()> {
        let clamped = index.min(self.commit_index);
        if clamped <= self.storage.snapshot_index() {
            return Ok(());
        }
        if let Some(term) = self.storage.term_at(clamped) {
            self.storage.compact_to(clamped, term, seq)?;
        }
        Ok(())
    }

    /// Advances logical time by 1 tick.
    pub fn tick(&mut self) -> io::Result<Ready> {
        let mut ready = Ready::default();
        match self.role {
            Role::Leader => {
                // Abort an unfinished leadership transfer after one election timeout
                // (Raft dissertation §3.10) so a dead target or dropped TimeoutNow
                // never wedges cluster writes permanently.
                if self.transfer_target.is_some() {
                    self.transfer_elapsed += 1;
                    if self.transfer_elapsed >= self.cfg.election_timeout_ticks.max(2) {
                        self.transfer_target = None;
                        self.transfer_elapsed = 0;
                    }
                }
                // Expire timed-out in-flight snapshots so offline peers retry on reconnect.
                self.snapshot_inflight.retain(|_, rem| {
                    if *rem > 1 {
                        *rem -= 1;
                        true
                    } else {
                        false
                    }
                });
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_interval_ticks {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append(&mut ready);
                }
            }
            Role::Follower | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    self.election_elapsed = 0;
                    if self.cfg.peers.is_empty() {
                        // Single-node cluster: become leader immediately.
                        self.start_election(false, &mut ready)?;
                    } else if self.role == Role::Follower && !self.pre_voting {
                        self.start_pre_vote(&mut ready);
                    } else {
                        // PreVote timed out or Candidate election timed out: retry PreVote.
                        self.start_pre_vote(&mut ready);
                    }
                }
            }
        }
        Ok(ready)
    }

    /// Proposes a new entry on the leader. Returns `Ok(Some(raft_index))` if
    /// accepted, or `Ok(None)` if this node is not leader or is transferring
    /// leadership.
    pub fn propose(&mut self, payload: RaftPayload) -> io::Result<(Option<u64>, Ready)> {
        let mut ready = Ready::default();
        if self.role != Role::Leader || self.transfer_target.is_some() {
            return Ok((None, ready));
        }
        let index = self.storage.last_index() + 1;
        let term = self.current_term();
        let entry = LogEntry {
            index,
            term,
            payload,
        };
        self.storage.append(&[entry])?;
        if self.cfg.peers.is_empty() {
            self.advance_commit(&mut ready);
        } else {
            self.heartbeat_elapsed = 0;
            self.broadcast_append(&mut ready);
        }
        Ok((Some(index), ready))
    }

    /// Requests a linearizable `ReadIndex` barrier on the leader.
    /// Returns `true` if accepted (will complete via `Ready::read_ready` or
    /// `Ready::read_failed`), or `false` if not leader.
    pub fn read_index(&mut self, read_id: u64) -> (bool, Ready) {
        let mut ready = Ready::default();
        if self.role != Role::Leader {
            return (false, ready);
        }
        if self.cfg.peers.is_empty() {
            ready.read_ready.push(read_id);
            return (true, ready);
        }
        self.round += 1;
        let req_round = self.round;
        let required_commit = self.commit_index.max(self.leader_noop_index);
        self.pending_reads.push(PendingRead {
            id: read_id,
            required_round: req_round,
            required_commit,
        });
        self.heartbeat_elapsed = 0;
        self.broadcast_append(&mut ready);
        (true, ready)
    }

    /// Initiates a graceful leadership transfer to the most caught-up peer
    /// (or `target` if specified).
    pub fn transfer_leadership(&mut self, target: Option<NodeId>) -> Ready {
        let mut ready = Ready::default();
        if self.role != Role::Leader || self.cfg.peers.is_empty() {
            return ready;
        }
        let chosen = target.or_else(|| {
            self.cfg
                .peers
                .iter()
                .copied()
                .max_by_key(|p| self.match_index.get(p).copied().unwrap_or(0))
        });
        let Some(peer) = chosen else {
            return ready;
        };
        if !self.cfg.peers.contains(&peer) {
            return ready;
        }
        self.transfer_target = Some(peer);
        self.transfer_elapsed = 0;
        let peer_match = self.match_index.get(&peer).copied().unwrap_or(0);
        if peer_match >= self.storage.last_index() {
            ready.messages.push((
                peer,
                Message::TimeoutNow {
                    term: self.current_term(),
                    from: self.cfg.id,
                },
            ));
        } else {
            self.send_append_to(peer, &mut ready);
        }
        ready
    }

    /// Sends a prepared snapshot bundle to `peer` (called by the host after
    /// `Ready::need_snapshot_for`).
    pub fn send_snapshot(
        &mut self,
        peer: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        last_included_seq: u64,
        data: Vec<u8>,
    ) -> Ready {
        let mut ready = Ready::default();
        if self.role != Role::Leader {
            return ready;
        }
        ready.messages.push((
            peer,
            Message::InstallSnapshotReq {
                term: self.current_term(),
                leader_id: self.cfg.id,
                last_included_index,
                last_included_term,
                last_included_seq,
                data,
            },
        ));
        ready
    }

    /// Completes (or aborts) a follower snapshot installation initiated by
    /// `Ready::install_snapshot` *after* the state machine snapshot is durably
    /// unpacked on disk, then emits the `InstallSnapshotResp`.
    pub fn finish_install_snapshot(
        &mut self,
        snap: &SnapshotData,
        success: bool,
    ) -> io::Result<Ready> {
        let mut ready = Ready::default();
        if success && snap.last_included_index > self.storage.snapshot_index() {
            self.storage.reset_to_snapshot(
                snap.last_included_index,
                snap.last_included_term,
                snap.last_included_seq,
            )?;
            self.commit_index = self.commit_index.max(snap.last_included_index);
            self.last_applied = self.last_applied.max(snap.last_included_index);
        }
        ready.messages.push((
            snap.leader_id,
            Message::InstallSnapshotResp {
                term: self.current_term(),
                from: self.cfg.id,
                last_included_index: if success {
                    self.commit_index
                } else {
                    self.storage.snapshot_index()
                },
                success,
            },
        ));
        Ok(ready)
    }

    /// Processes one inbound RPC message.
    pub fn step(&mut self, msg: Message) -> io::Result<Ready> {
        let mut ready = Ready::default();
        match msg {
            Message::PreVoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                // Reject PreVote if we have an active leader and haven't timed out,
                // or if candidate's term/log is behind ours.
                let cur_term = self.current_term();
                let hs = self.storage.hard_state();
                let leader_active = self.role == Role::Leader
                    || (self.leader_id.is_some()
                        && self.election_elapsed < self.cfg.election_timeout_ticks);
                let term_ok = term > cur_term
                    || (term == cur_term
                        && (hs.voted_for.is_none() || hs.voted_for == Some(candidate_id)));
                let granted = !leader_active
                    && term_ok
                    && self.is_log_up_to_date(last_log_index, last_log_term);
                let resp_term = if granted { term } else { cur_term };
                ready.messages.push((
                    candidate_id,
                    Message::PreVoteResp {
                        term: resp_term,
                        from: self.cfg.id,
                        granted,
                    },
                ));
            }
            Message::PreVoteResp {
                term,
                from,
                granted,
            } => {
                if term > self.current_term() && !granted {
                    self.become_follower(term, None, &mut ready)?;
                } else if self.pre_voting
                    && self.role == Role::Follower
                    && term == self.pre_vote_term
                    && granted
                {
                    self.pre_votes_granted.insert(from);
                    if self.pre_votes_granted.len() >= self.cfg.quorum() {
                        self.start_election(false, &mut ready)?;
                    }
                }
            }
            Message::VoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                is_transfer,
            } => {
                let cur_term = self.current_term();
                // Ignore disruptive VoteReq from a partitioned node while a healthy
                // leader is sending heartbeats (unless this is a TimeoutNow transfer).
                if !is_transfer
                    && self.role != Role::Candidate
                    && self.leader_id.is_some()
                    && self.leader_id != Some(candidate_id)
                    && self.election_elapsed < self.cfg.election_timeout_ticks
                {
                    ready.messages.push((
                        candidate_id,
                        Message::VoteResp {
                            term: cur_term,
                            from: self.cfg.id,
                            granted: false,
                        },
                    ));
                    return Ok(ready);
                }
                if term > cur_term {
                    self.become_follower(term, None, &mut ready)?;
                }
                let hs = self.storage.hard_state();
                let can_vote = term == hs.current_term
                    && (hs.voted_for.is_none() || hs.voted_for == Some(candidate_id))
                    && self.is_log_up_to_date(last_log_index, last_log_term);
                if can_vote {
                    let mut next_hs = hs;
                    next_hs.voted_for = Some(candidate_id);
                    self.storage.save_hard_state(next_hs)?;
                    self.election_elapsed = 0;
                }
                ready.messages.push((
                    candidate_id,
                    Message::VoteResp {
                        term: self.current_term(),
                        from: self.cfg.id,
                        granted: can_vote,
                    },
                ));
            }
            Message::VoteResp {
                term,
                from,
                granted,
            } => {
                if term > self.current_term() {
                    self.become_follower(term, None, &mut ready)?;
                } else if self.role == Role::Candidate && term == self.current_term() && granted {
                    self.votes_granted.insert(from);
                    if self.votes_granted.len() >= self.cfg.quorum() {
                        self.become_leader(&mut ready)?;
                    }
                }
            }
            Message::AppendEntriesReq {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                round,
            } => {
                let cur_term = self.current_term();
                if term < cur_term {
                    ready.messages.push((
                        leader_id,
                        Message::AppendEntriesResp {
                            term: cur_term,
                            from: self.cfg.id,
                            success: false,
                            match_index: 0,
                            conflict_term: 0,
                            conflict_index: 0,
                            round,
                        },
                    ));
                    return Ok(ready);
                }
                if term > cur_term
                    || self.role != Role::Follower
                    || self.leader_id != Some(leader_id)
                {
                    self.become_follower(term, Some(leader_id), &mut ready)?;
                }
                self.election_elapsed = 0;
                self.pre_voting = false;

                // Check prev_log_index / prev_log_term match.
                if prev_log_index > self.storage.last_index() {
                    ready.messages.push((
                        leader_id,
                        Message::AppendEntriesResp {
                            term: self.current_term(),
                            from: self.cfg.id,
                            success: false,
                            match_index: 0,
                            conflict_term: 0,
                            conflict_index: self.storage.last_index() + 1,
                            round,
                        },
                    ));
                    return Ok(ready);
                }
                if prev_log_index >= self.storage.snapshot_index() {
                    let local_term = self.storage.term_at(prev_log_index).unwrap_or(0);
                    if local_term != prev_log_term {
                        // Fast backtracking: find first index with `local_term`.
                        let mut conflict_index = prev_log_index;
                        while conflict_index > self.storage.snapshot_index() + 1
                            && self.storage.term_at(conflict_index - 1) == Some(local_term)
                        {
                            conflict_index -= 1;
                        }
                        ready.messages.push((
                            leader_id,
                            Message::AppendEntriesResp {
                                term: self.current_term(),
                                from: self.cfg.id,
                                success: false,
                                match_index: 0,
                                conflict_term: local_term,
                                conflict_index,
                                round,
                            },
                        ));
                        return Ok(ready);
                    }
                }

                // Reconcile entries: skip already-matching prefix, truncate on first conflict.
                let mut first_new = None;
                for (i, e) in entries.iter().enumerate() {
                    if e.index <= self.storage.snapshot_index() {
                        continue;
                    }
                    match self.storage.term_at(e.index) {
                        Some(t) if t == e.term => continue,
                        _ => {
                            first_new = Some(i);
                            break;
                        }
                    }
                }
                if let Some(i) = first_new {
                    let from_idx = entries[i].index;
                    self.storage.truncate_and_append(from_idx, &entries[i..])?;
                }

                let new_match = entries
                    .last()
                    .map_or(prev_log_index, |e| e.index)
                    .min(self.storage.last_index());
                if leader_commit > self.commit_index {
                    let target = leader_commit.min(self.storage.last_index());
                    if target > self.commit_index {
                        self.commit_index = target;
                        self.drain_committed(&mut ready);
                    }
                }
                ready.messages.push((
                    leader_id,
                    Message::AppendEntriesResp {
                        term: self.current_term(),
                        from: self.cfg.id,
                        success: true,
                        match_index: new_match,
                        conflict_term: 0,
                        conflict_index: 0,
                        round,
                    },
                ));
            }
            Message::AppendEntriesResp {
                term,
                from,
                success,
                match_index,
                conflict_term,
                conflict_index,
                round,
            } => {
                if term > self.current_term() {
                    self.become_follower(term, None, &mut ready)?;
                    return Ok(ready);
                }
                if self.role != Role::Leader || term != self.current_term() {
                    return Ok(ready);
                }
                let prev_round = self.peer_round_ack.entry(from).or_insert(0);
                if round > *prev_round {
                    *prev_round = round;
                }
                if success {
                    let cur_match = self.match_index.entry(from).or_insert(0);
                    if match_index > *cur_match {
                        *cur_match = match_index;
                    }
                    let next = self.next_index.entry(from).or_insert(1);
                    if match_index + 1 > *next {
                        *next = match_index + 1;
                    }
                    self.advance_commit(&mut ready);
                    self.complete_reads(&mut ready);
                    if self.transfer_target == Some(from)
                        && *self.match_index.get(&from).unwrap_or(&0) >= self.storage.last_index()
                    {
                        ready.messages.push((
                            from,
                            Message::TimeoutNow {
                                term: self.current_term(),
                                from: self.cfg.id,
                            },
                        ));
                    } else if *self.next_index.get(&from).unwrap_or(&1) <= self.storage.last_index()
                    {
                        // Pipeline remaining catch-up entries immediately.
                        self.send_append_to(from, &mut ready);
                    }
                } else {
                    // Backtrack next_index using conflict hints.
                    let next = if conflict_term > 0 {
                        // Look for last entry in our log with `conflict_term`.
                        let mut found = None;
                        let mut idx = self.storage.last_index();
                        while idx > self.storage.snapshot_index() {
                            if self.storage.term_at(idx) == Some(conflict_term) {
                                found = Some(idx + 1);
                                break;
                            }
                            idx -= 1;
                        }
                        found.unwrap_or(conflict_index.max(1))
                    } else {
                        conflict_index.max(1)
                    };
                    self.next_index.insert(from, next);
                    self.send_append_to(from, &mut ready);
                }
            }
            Message::TimeoutNow { term, from: _ } => {
                if term >= self.current_term() {
                    if term > self.current_term() {
                        self.become_follower(term, None, &mut ready)?;
                    }
                    // Immediately start a real election (bypassing PreVote).
                    self.start_election(true, &mut ready)?;
                }
            }
            Message::InstallSnapshotReq {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                last_included_seq,
                data,
            } => {
                let cur_term = self.current_term();
                if term < cur_term {
                    ready.messages.push((
                        leader_id,
                        Message::InstallSnapshotResp {
                            term: cur_term,
                            from: self.cfg.id,
                            last_included_index: self.storage.snapshot_index(),
                            success: false,
                        },
                    ));
                    return Ok(ready);
                }
                if term > cur_term
                    || self.role != Role::Follower
                    || self.leader_id != Some(leader_id)
                {
                    self.become_follower(term, Some(leader_id), &mut ready)?;
                }
                self.election_elapsed = 0;
                self.pre_voting = false;

                if last_included_index <= self.commit_index
                    || last_included_index <= self.storage.snapshot_index()
                {
                    ready.messages.push((
                        leader_id,
                        Message::InstallSnapshotResp {
                            term: self.current_term(),
                            from: self.cfg.id,
                            last_included_index: self
                                .commit_index
                                .max(self.storage.snapshot_index()),
                            success: true,
                        },
                    ));
                } else if self.storage.term_at(last_included_index) == Some(last_included_term) {
                    // Raft §7 Rule 6: our log already contains `(last_included_index,
                    // last_included_term)` (for example after a restart where volatile
                    // `commit_index` started at `snapshot_index`, while `raft_log` and
                    // `dimedb` already hold entries past `last_included_index`). Advance
                    // `commit_index`, drain any unapplied prefix, and compact up to
                    // `last_included_index` while retaining all subsequent log entries!
                    if last_included_index > self.commit_index {
                        self.commit_index = last_included_index;
                        self.drain_committed(&mut ready);
                    }
                    self.storage.compact_to(
                        last_included_index,
                        last_included_term,
                        last_included_seq,
                    )?;
                    ready.messages.push((
                        leader_id,
                        Message::InstallSnapshotResp {
                            term: self.current_term(),
                            from: self.cfg.id,
                            last_included_index: self.commit_index,
                            success: true,
                        },
                    ));
                } else {
                    // Defer `reset_to_snapshot` and `InstallSnapshotResp` until the host
                    // durably unpacks `data` on disk via `finish_install_snapshot`.
                    ready.install_snapshot = Some(SnapshotData {
                        leader_id,
                        last_included_index,
                        last_included_term,
                        last_included_seq,
                        data,
                    });
                }
            }
            Message::InstallSnapshotResp {
                term,
                from,
                last_included_index,
                success,
            } => {
                self.snapshot_inflight.remove(&from);
                if term > self.current_term() {
                    self.become_follower(term, None, &mut ready)?;
                    return Ok(ready);
                }
                if self.role != Role::Leader || term != self.current_term() {
                    return Ok(ready);
                }
                if success {
                    let cur = self.match_index.entry(from).or_insert(0);
                    if last_included_index > *cur {
                        *cur = last_included_index;
                    }
                    self.next_index.insert(from, (*cur) + 1);
                    self.advance_commit(&mut ready);
                    if self.transfer_target == Some(from)
                        && *self.match_index.get(&from).unwrap_or(&0) >= self.storage.last_index()
                    {
                        ready.messages.push((
                            from,
                            Message::TimeoutNow {
                                term: self.current_term(),
                                from: self.cfg.id,
                            },
                        ));
                    } else {
                        self.send_append_to(from, &mut ready);
                    }
                }
            }
        }
        Ok(ready)
    }

    fn is_log_up_to_date(&self, last_index: u64, last_term: u64) -> bool {
        let my_term = self.storage.last_term();
        let my_index = self.storage.last_index();
        last_term > my_term || (last_term == my_term && last_index >= my_index)
    }

    fn start_pre_vote(&mut self, ready: &mut Ready) {
        if self.role != Role::Follower || self.leader_id.is_some() {
            self.role = Role::Follower;
            self.leader_id = None;
            ready.role_changed = Some((Role::Follower, None));
        }
        let next_term = self.current_term() + 1;
        self.pre_voting = true;
        self.pre_vote_term = next_term;
        self.pre_votes_granted.clear();
        self.pre_votes_granted.insert(self.cfg.id);
        self.reset_election_timeout();
        let last_log_index = self.storage.last_index();
        let last_log_term = self.storage.last_term();
        for &peer in &self.cfg.peers {
            ready.messages.push((
                peer,
                Message::PreVoteReq {
                    term: next_term,
                    candidate_id: self.cfg.id,
                    last_log_index,
                    last_log_term,
                },
            ));
        }
    }

    fn start_election(&mut self, is_transfer: bool, ready: &mut Ready) -> io::Result<()> {
        let new_term = self.current_term() + 1;
        let mut hs = self.storage.hard_state();
        hs.current_term = new_term;
        hs.voted_for = Some(self.cfg.id);
        self.storage.save_hard_state(hs)?;

        let old_role = self.role;
        let old_leader = self.leader_id;
        self.role = Role::Candidate;
        self.leader_id = None;
        self.pre_voting = false;
        self.pre_vote_term = 0;
        self.transfer_target = None;
        self.transfer_elapsed = 0;
        self.votes_granted.clear();
        self.votes_granted.insert(self.cfg.id);
        self.reset_election_timeout();
        self.fail_pending_reads(ready);
        if old_role != Role::Candidate || old_leader.is_some() {
            ready.role_changed = Some((Role::Candidate, None));
        }

        if self.votes_granted.len() >= self.cfg.quorum() {
            self.become_leader(ready)?;
            return Ok(());
        }

        let last_log_index = self.storage.last_index();
        let last_log_term = self.storage.last_term();
        for &peer in &self.cfg.peers {
            ready.messages.push((
                peer,
                Message::VoteReq {
                    term: new_term,
                    candidate_id: self.cfg.id,
                    last_log_index,
                    last_log_term,
                    is_transfer,
                },
            ));
        }
        Ok(())
    }

    fn become_follower(
        &mut self,
        term: u64,
        leader: Option<NodeId>,
        ready: &mut Ready,
    ) -> io::Result<()> {
        let mut hs = self.storage.hard_state();
        if term > hs.current_term {
            hs.current_term = term;
            hs.voted_for = None;
            self.storage.save_hard_state(hs)?;
        }
        let changed = self.role != Role::Follower || self.leader_id != leader;
        self.role = Role::Follower;
        self.leader_id = leader;
        self.pre_voting = false;
        self.pre_vote_term = 0;
        self.transfer_target = None;
        self.transfer_elapsed = 0;
        self.snapshot_inflight.clear();
        self.fail_pending_reads(ready);
        self.reset_election_timeout();
        if changed {
            ready.role_changed = Some((Role::Follower, leader));
        }
        Ok(())
    }

    fn become_leader(&mut self, ready: &mut Ready) -> io::Result<()> {
        self.role = Role::Leader;
        self.leader_id = Some(self.cfg.id);
        self.pre_voting = false;
        self.pre_vote_term = 0;
        self.transfer_target = None;
        self.transfer_elapsed = 0;
        self.heartbeat_elapsed = 0;
        self.snapshot_inflight.clear();
        self.peer_round_ack.clear();
        let next = self.storage.last_index() + 1;
        for &peer in &self.cfg.peers {
            self.next_index.insert(peer, next);
            self.match_index.insert(peer, 0);
        }
        // Append leader Noop entry (Raft §5.4.2) so previous-term entries can commit.
        let noop_index = self.storage.last_index() + 1;
        let noop = LogEntry {
            index: noop_index,
            term: self.current_term(),
            payload: RaftPayload::Noop,
        };
        self.storage.append(&[noop])?;
        self.leader_noop_index = noop_index;
        ready.role_changed = Some((Role::Leader, Some(self.cfg.id)));

        if self.cfg.peers.is_empty() {
            self.advance_commit(ready);
        } else {
            self.broadcast_append(ready);
        }
        Ok(())
    }

    fn broadcast_append(&mut self, ready: &mut Ready) {
        self.round += 1;
        let peers = self.cfg.peers.clone();
        for peer in peers {
            self.send_append_to(peer, ready);
        }
    }

    fn send_append_to(&mut self, peer: NodeId, ready: &mut Ready) {
        let next = self.next_index.get(&peer).copied().unwrap_or(1);
        if next <= self.storage.snapshot_index() {
            if !self.snapshot_inflight.contains_key(&peer) {
                self.snapshot_inflight
                    .insert(peer, self.cfg.election_timeout_ticks.max(4));
                ready.need_snapshot_for.push(peer);
            }
            return;
        }
        let prev_log_index = next - 1;
        let Some(prev_log_term) = self.storage.term_at(prev_log_index) else {
            if !self.snapshot_inflight.contains_key(&peer) {
                self.snapshot_inflight
                    .insert(peer, self.cfg.election_timeout_ticks.max(4));
                ready.need_snapshot_for.push(peer);
            }
            return;
        };
        let entries = self.storage.slice_from(next, self.cfg.max_append_bytes);
        ready.messages.push((
            peer,
            Message::AppendEntriesReq {
                term: self.current_term(),
                leader_id: self.cfg.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                round: self.round,
            },
        ));
    }

    fn advance_commit(&mut self, ready: &mut Ready) {
        let mut indices = Vec::with_capacity(self.cfg.cluster_size());
        indices.push(self.storage.last_index());
        for &peer in &self.cfg.peers {
            indices.push(self.match_index.get(&peer).copied().unwrap_or(0));
        }
        indices.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_idx = indices[self.cfg.quorum() - 1];
        // Raft §5.4.2: only commit entries from the current term directly.
        if quorum_idx > self.commit_index
            && self.storage.term_at(quorum_idx) == Some(self.current_term())
        {
            self.commit_index = quorum_idx;
            self.drain_committed(ready);
            self.complete_reads(ready);
        }
    }

    fn drain_committed(&mut self, ready: &mut Ready) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if let Some(entry) = self.storage.entry_at(self.last_applied) {
                ready.committed.push(entry.clone());
            }
        }
    }

    fn complete_reads(&mut self, ready: &mut Ready) {
        if self.pending_reads.is_empty() {
            return;
        }
        let mut rounds = Vec::with_capacity(self.cfg.cluster_size());
        rounds.push(self.round);
        for &peer in &self.cfg.peers {
            rounds.push(self.peer_round_ack.get(&peer).copied().unwrap_or(0));
        }
        rounds.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_round = rounds[self.cfg.quorum() - 1];

        let commit = self.commit_index;
        let mut remaining = Vec::new();
        for pr in self.pending_reads.drain(..) {
            if quorum_round >= pr.required_round && commit >= pr.required_commit {
                ready.read_ready.push(pr.id);
            } else {
                remaining.push(pr);
            }
        }
        self.pending_reads = remaining;
    }

    fn fail_pending_reads(&mut self, ready: &mut Ready) {
        for pr in self.pending_reads.drain(..) {
            ready.read_failed.push(pr.id);
        }
    }

    fn reset_election_timeout(&mut self) {
        self.election_elapsed = 0;
        let base = self.cfg.election_timeout_ticks.max(2);
        // xorshift64*
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        let val = self.rng.wrapping_mul(0x2545_f491_4f6c_dd1d);
        self.election_timeout = base + (val % base);
    }
}
