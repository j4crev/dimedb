//! Deterministic network-partition, message-drop, message-reorder, snapshot,
//! and power-loss crash simulator for `dimedb-consensus`'s sans-I/O `RaftCore`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::sync::{Arc, Mutex};

use dimedb::ShipBatch;
use dimedb::disk::{Dir, Disk};
use dimedb_consensus::{Message, NodeId, RaftConfig, RaftCore, RaftPayload, Role};

// ---------------------------------------------------------------------------
// In-memory power-loss-accurate Dir for deterministic simulation
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MemFsState {
    /// Live working tree visible to ongoing reads/writes before power loss.
    live_dir: BTreeMap<String, u64>,
    /// File buffers indexed by inode: `(unflushed_bytes, flushed_bytes)`.
    inodes: BTreeMap<u64, (Vec<u8>, Vec<u8>)>,
    /// Directory namespace as of the most recent `Dir::sync()`.
    synced_dir: BTreeMap<String, u64>,
    next_inode: u64,
    next_id: u64,
}

#[derive(Clone, Default)]
struct MemDir {
    state: Arc<Mutex<MemFsState>>,
}

impl MemDir {
    /// Simulates sudden power loss: discards all `write_at` bytes not followed
    /// by `Disk::flush()` AND reverts directory entries (`create`, `rename`,
    /// `remove`) not followed by `Dir::sync()`.
    fn crash_power_loss(&self) {
        let mut s = self.state.lock().unwrap();
        s.live_dir = s.synced_dir.clone();
        let referenced: BTreeSet<u64> = s.synced_dir.values().copied().collect();
        s.inodes.retain(|ino, _| referenced.contains(ino));
        for (_ino, (live, flushed)) in s.inodes.iter_mut() {
            *live = flushed.clone();
        }
    }

    fn read_live(&self, name: &str) -> Option<Vec<u8>> {
        let s = self.state.lock().unwrap();
        let ino = *s.live_dir.get(name)?;
        Some(s.inodes.get(&ino)?.0.clone())
    }

    fn write_live_raw(&self, name: &str, bytes: Vec<u8>) {
        let mut s = self.state.lock().unwrap();
        let ino = if let Some(&ino) = s.live_dir.get(name) {
            ino
        } else {
            s.next_inode += 1;
            let ino = s.next_inode;
            s.live_dir.insert(name.to_string(), ino);
            s.synced_dir.insert(name.to_string(), ino);
            ino
        };
        s.inodes.insert(ino, (bytes.clone(), bytes));
    }
}

struct MemDisk {
    state: Arc<Mutex<MemFsState>>,
    ino: u64,
}

impl Disk for MemDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let s = self.state.lock().unwrap();
        let (live, _) = s
            .inodes
            .get(&self.ino)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem inode"))?;
        let start = offset as usize;
        let end = start + buf.len();
        if end > live.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        buf.copy_from_slice(&live[start..end]);
        Ok(())
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        let (live, _) = s
            .inodes
            .get_mut(&self.ino)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem inode"))?;
        let end = offset as usize + buf.len();
        if live.len() < end {
            live.resize(end, 0);
        }
        live[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        let (live, flushed) = s
            .inodes
            .get_mut(&self.ino)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem inode"))?;
        *flushed = live.clone();
        Ok(())
    }

    fn len(&mut self) -> io::Result<u64> {
        let s = self.state.lock().unwrap();
        let (live, _) = s
            .inodes
            .get(&self.ino)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem inode"))?;
        Ok(live.len() as u64)
    }
}

impl Dir for MemDir {
    type File = MemDisk;

    fn create(&self, name: &str) -> io::Result<MemDisk> {
        let mut s = self.state.lock().unwrap();
        s.next_inode += 1;
        let ino = s.next_inode;
        s.inodes.insert(ino, (Vec::new(), Vec::new()));
        s.live_dir.insert(name.to_string(), ino);
        Ok(MemDisk {
            state: self.state.clone(),
            ino,
        })
    }

    fn open(&self, name: &str) -> io::Result<MemDisk> {
        let s = self.state.lock().unwrap();
        let &ino = s
            .live_dir
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem file"))?;
        Ok(MemDisk {
            state: self.state.clone(),
            ino,
        })
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        let ino = s
            .live_dir
            .remove(from)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing rename src"))?;
        s.live_dir.insert(to.to_string(), ino);
        Ok(())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        s.live_dir.remove(name);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let s = self.state.lock().unwrap();
        Ok(s.live_dir.keys().cloned().collect())
    }

    fn sync(&self) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        s.synced_dir = s.live_dir.clone();
        Ok(())
    }

    fn new_id(&self) -> io::Result<u64> {
        let mut s = self.state.lock().unwrap();
        s.next_id += 1;
        Ok(s.next_id)
    }
}

// ---------------------------------------------------------------------------
// Deterministic PRNG + simulated network
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn range(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn pct(&mut self, p: u64) -> bool {
        self.range(100) < p
    }
}

struct Envelope {
    deliver_at: u64,
    from: NodeId,
    to: NodeId,
    msg: Message,
}

struct SimCluster {
    nodes: BTreeMap<NodeId, Option<RaftCore<MemDir>>>,
    dirs: BTreeMap<NodeId, MemDir>,
    applied: BTreeMap<NodeId, BTreeMap<u64, RaftPayload>>,
    /// Global committed log oracle: index -> payload (must never disagree across nodes).
    committed_oracle: BTreeMap<u64, RaftPayload>,
    /// Election safety oracle: term -> leader NodeId (at most one leader per term).
    leaders_by_term: BTreeMap<u64, NodeId>,
    /// Partitioned nodes cannot send or receive messages.
    isolated: BTreeSet<NodeId>,
    inflight: Vec<Envelope>,
    tick: u64,
    rng: Rng,
    drop_pct: u64,
    max_delay: u64,
}

impl SimCluster {
    fn new(n: u64, seed: u64, drop_pct: u64, max_delay: u64) -> Self {
        let mut nodes = BTreeMap::new();
        let mut dirs = BTreeMap::new();
        let mut applied = BTreeMap::new();
        let ids: Vec<NodeId> = (1..=n).collect();
        for &id in &ids {
            let dir = MemDir::default();
            let peers: Vec<NodeId> = ids.iter().copied().filter(|&p| p != id).collect();
            let cfg = RaftConfig::new(id, peers);
            let core = RaftCore::open(dir.clone(), cfg, seed ^ id.wrapping_mul(997)).unwrap();
            nodes.insert(id, Some(core));
            dirs.insert(id, dir);
            applied.insert(id, BTreeMap::new());
        }
        SimCluster {
            nodes,
            dirs,
            applied,
            committed_oracle: BTreeMap::new(),
            leaders_by_term: BTreeMap::new(),
            isolated: BTreeSet::new(),
            inflight: Vec::new(),
            tick: 0,
            rng: Rng(seed ^ 0xdead_beef_cafe_babe),
            drop_pct,
            max_delay,
        }
    }

    fn encode_sim_snapshot(entries: &BTreeMap<u64, RaftPayload>, up_to: u64) -> Vec<u8> {
        use dimedb::wire::put_u64;
        let subset: Vec<(&u64, &RaftPayload)> = entries.range(..=up_to).collect();
        let mut out = Vec::new();
        put_u64(&mut out, subset.len() as u64);
        for (&idx, payload) in subset {
            let entry = dimedb_consensus::LogEntry {
                index: idx,
                term: 0,
                payload: payload.clone(),
            };
            entry.encode(&mut out);
        }
        out
    }

    fn decode_sim_snapshot(bytes: &[u8]) -> BTreeMap<u64, RaftPayload> {
        use dimedb::wire::Reader;
        let mut r = Reader::new(bytes);
        let count = r.u64().unwrap() as usize;
        let mut map = BTreeMap::new();
        for _ in 0..count {
            let entry = dimedb_consensus::LogEntry::decode(&mut r).unwrap();
            map.insert(entry.index, entry.payload);
        }
        assert!(r.is_empty());
        map
    }

    fn handle_ready(&mut self, from: NodeId, ready: dimedb_consensus::Ready) {
        if let Some((Role::Leader, Some(lid))) = ready.role_changed {
            let term = self.nodes[&from].as_ref().unwrap().current_term();
            if let Some(&prev) = self.leaders_by_term.get(&term) {
                assert_eq!(
                    prev, lid,
                    "ELECTION SAFETY VIOLATION: two leaders ({prev} and {lid}) in term {term}"
                );
            } else {
                self.leaders_by_term.insert(term, lid);
            }
        }

        let mut extra_messages = Vec::new();

        if let Some(snap) = ready.install_snapshot {
            let snap_map = Self::decode_sim_snapshot(&snap.data);
            for (&idx, payload) in &snap_map {
                if let Some(expected) = self.committed_oracle.get(&idx) {
                    assert_eq!(
                        expected, payload,
                        "SNAPSHOT SAFETY VIOLATION at index {idx} on node {from}"
                    );
                }
            }
            let node_applied = self.applied.get_mut(&from).unwrap();
            let max_local = node_applied.keys().next_back().copied().unwrap_or(0);
            // Only replace state machine if snapshot actually advances beyond durable state!
            if snap.last_included_index > max_local {
                *node_applied = snap_map;
            }
            let finish_ready = self
                .nodes
                .get_mut(&from)
                .and_then(Option::as_mut)
                .unwrap()
                .finish_install_snapshot(&snap, true)
                .unwrap();
            extra_messages.extend(finish_ready.messages);
        }

        for entry in ready.committed {
            // Verify Log Matching / State Machine Safety across all nodes!
            if let Some(expected) = self.committed_oracle.get(&entry.index) {
                assert_eq!(
                    expected, &entry.payload,
                    "STATE MACHINE SAFETY VIOLATION at index {} on node {}",
                    entry.index, from
                );
            } else {
                self.committed_oracle
                    .insert(entry.index, entry.payload.clone());
            }
            self.applied
                .get_mut(&from)
                .unwrap()
                .insert(entry.index, entry.payload);
        }

        if !ready.need_snapshot_for.is_empty() {
            let (snap_idx, snap_term) = {
                let core = self.nodes[&from].as_ref().unwrap();
                (core.snapshot_index(), core.snapshot_term())
            };
            if snap_idx > 0 {
                let data = Self::encode_sim_snapshot(&self.applied[&from], snap_idx);
                let core = self.nodes.get_mut(&from).and_then(Option::as_mut).unwrap();
                for peer in ready.need_snapshot_for {
                    let sr = core.send_snapshot(peer, snap_idx, snap_term, snap_idx, data.clone());
                    extra_messages.extend(sr.messages);
                }
            }
        }

        for (to, msg) in ready.messages.into_iter().chain(extra_messages) {
            if self.isolated.contains(&from) || self.isolated.contains(&to) {
                continue;
            }
            if self.drop_pct > 0 && self.rng.pct(self.drop_pct) {
                continue;
            }
            let delay = if self.max_delay == 0 {
                1
            } else {
                1 + self.rng.range(self.max_delay)
            };
            self.inflight.push(Envelope {
                deliver_at: self.tick + delay,
                from,
                to,
                msg,
            });
        }
    }

    fn step_tick(&mut self) {
        self.tick += 1;
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            let ready = {
                let Some(core) = self.nodes.get_mut(&id).and_then(Option::as_mut) else {
                    continue;
                };
                core.tick().unwrap()
            };
            self.handle_ready(id, ready);
        }
        // Deliver due messages in randomized order.
        let mut due = Vec::new();
        let mut keep = Vec::new();
        for env in self.inflight.drain(..) {
            if env.deliver_at <= self.tick {
                due.push(env);
            } else {
                keep.push(env);
            }
        }
        self.inflight = keep;
        // Shuffle due messages deterministically.
        for i in (1..due.len()).rev() {
            let j = self.rng.range((i + 1) as u64) as usize;
            due.swap(i, j);
        }
        for env in due {
            if self.isolated.contains(&env.from) || self.isolated.contains(&env.to) {
                continue;
            }
            let ready = {
                let Some(core) = self.nodes.get_mut(&env.to).and_then(Option::as_mut) else {
                    continue;
                };
                core.step(env.msg).unwrap()
            };
            self.handle_ready(env.to, ready);
        }
    }

    fn leader(&self) -> Option<NodeId> {
        let mut best: Option<(u64, NodeId)> = None;
        for (&id, core) in &self.nodes {
            if let Some(c) = core
                && c.role() == Role::Leader
                && !self.isolated.contains(&id)
            {
                let term = c.current_term();
                if best.is_none_or(|(t, _)| term > t) {
                    best = Some((term, id));
                }
            }
        }
        best.map(|(_, id)| id)
    }

    fn crash_power_loss(&mut self, id: NodeId) {
        self.nodes.insert(id, None);
        self.dirs[&id].crash_power_loss();
    }

    fn restart(&mut self, id: NodeId) {
        let dir = self.dirs[&id].clone();
        let peers: Vec<NodeId> = self.nodes.keys().copied().filter(|&p| p != id).collect();
        let cfg = RaftConfig::new(id, peers);
        let seed = self.rng.next();
        let core = RaftCore::open(dir, cfg, seed).unwrap();
        self.nodes.insert(id, Some(core));
    }

    fn propose_on_leader(&mut self, seq: u64, payload: Vec<u8>) -> Option<u64> {
        let lid = self.leader()?;
        let batch = ShipBatch {
            first_seq: seq,
            count: 1,
            time_ms: 1_700_000_000_000 + seq,
            payload,
        };
        let (idx, ready) = self
            .nodes
            .get_mut(&lid)
            .and_then(Option::as_mut)
            .unwrap()
            .propose(RaftPayload::Batch(batch))
            .unwrap();
        self.handle_ready(lid, ready);
        idx
    }
}

#[test]
fn sim_election_and_failover_under_faults() {
    for seed in 1u64..=40 {
        let mut sim = SimCluster::new(5, seed, 8, 4);
        let mut next_seq = 1u64;
        let mut acked_indices: HashMap<u64, RaftPayload> = HashMap::new();

        for step in 0..400 {
            sim.step_tick();

            // Periodically propose a batch on the current leader.
            if step % 7 == 0 {
                let seq = next_seq;
                if let Some(idx) = sim.propose_on_leader(seq, format!("tx-{seq}").into_bytes()) {
                    next_seq += 1;
                    if let Some(p) = sim.committed_oracle.get(&idx) {
                        acked_indices.insert(idx, p.clone());
                    }
                }
            }

            // Periodically compact committed entries on online nodes so snapshot paths run.
            if step % 45 == 0 {
                for id in 1..=5 {
                    if let Some(core) = sim.nodes.get_mut(&id).and_then(Option::as_mut) {
                        let ci = core.commit_index();
                        if ci > core.snapshot_index() + 4 {
                            let target = ci - 2;
                            core.compact_log(target, target).unwrap();
                        }
                    }
                }
            }

            // Inject network partitions & power-loss crashes (keeping majority alive).
            if step == 80 {
                if let Some(lid) = sim.leader() {
                    sim.isolated.insert(lid);
                }
            }
            if step == 140 {
                sim.isolated.clear();
            }
            if step == 200 {
                if let Some(lid) = sim.leader() {
                    sim.crash_power_loss(lid);
                }
            }
            if step == 270 {
                for id in 1..=5 {
                    if sim.nodes[&id].is_none() {
                        sim.restart(id);
                    }
                }
            }
        }

        // Heal all faults and let every node converge.
        sim.isolated.clear();
        sim.drop_pct = 0;
        for id in 1..=5 {
            if sim.nodes[&id].is_none() {
                sim.restart(id);
            }
        }
        for _ in 0..240 {
            sim.step_tick();
        }

        // Verify a leader exists and every node converged on the exact same committed log.
        assert!(sim.leader().is_some(), "seed {seed}: no leader after heal");
        assert!(
            !sim.committed_oracle.is_empty(),
            "seed {seed}: no entries committed"
        );
        let max_idx = *sim.committed_oracle.keys().max().unwrap();
        for id in 1..=5 {
            let core = sim.nodes[&id].as_ref().unwrap();
            assert_eq!(
                core.commit_index(),
                max_idx,
                "seed {seed}: node {id} did not converge to commit_index {max_idx}"
            );
            assert_eq!(
                &sim.applied[&id], &sim.committed_oracle,
                "seed {seed}: node {id} state machine diverged from oracle"
            );
        }
        // RPO=0: every entry ever observed committed is still in committed_oracle.
        for (idx, payload) in acked_indices {
            assert_eq!(sim.committed_oracle.get(&idx), Some(&payload));
        }
    }
}

#[test]
fn sim_read_index_and_leadership_transfer() {
    let mut sim = SimCluster::new(3, 42, 0, 2);
    for _ in 0..80 {
        sim.step_tick();
    }
    let old_leader = sim.leader().expect("leader elected");

    // Propose a batch and wait for commit.
    let idx = sim.propose_on_leader(1, b"hello".to_vec()).unwrap();
    for _ in 0..30 {
        sim.step_tick();
    }
    assert!(sim.committed_oracle.contains_key(&idx));

    // Request a linearizable ReadIndex on the leader.
    let (ok, ready) = sim
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .as_mut()
        .unwrap()
        .read_index(99);
    assert!(ok);
    sim.handle_ready(old_leader, ready);
    let mut read_confirmed = false;
    for _ in 0..30 {
        sim.tick += 1;
        let ids: Vec<NodeId> = sim.nodes.keys().copied().collect();
        for id in ids {
            let r = sim
                .nodes
                .get_mut(&id)
                .unwrap()
                .as_mut()
                .unwrap()
                .tick()
                .unwrap();
            if r.read_ready.contains(&99) {
                read_confirmed = true;
            }
            sim.handle_ready(id, r);
        }
        let envs: Vec<_> = sim.inflight.drain(..).collect();
        for env in envs {
            let r = sim
                .nodes
                .get_mut(&env.to)
                .unwrap()
                .as_mut()
                .unwrap()
                .step(env.msg)
                .unwrap();
            if r.read_ready.contains(&99) {
                read_confirmed = true;
            }
            sim.handle_ready(env.to, r);
        }
        if read_confirmed {
            break;
        }
    }
    assert!(read_confirmed, "ReadIndex did not confirm on leader");

    // Initiate graceful TimeoutNow leadership transfer to another peer.
    let target = (1..=3).find(|&id| id != old_leader).unwrap();
    let ready = sim
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .as_mut()
        .unwrap()
        .transfer_leadership(Some(target));
    sim.handle_ready(old_leader, ready);
    for _ in 0..30 {
        sim.step_tick();
    }
    assert_eq!(
        sim.leader(),
        Some(target),
        "leadership transfer did not promote target node {target}"
    );
}

#[test]
fn sim_aborted_leadership_transfer_resumes_writes_h2() {
    let mut sim = SimCluster::new(3, 99, 0, 1);
    for _ in 0..60 {
        sim.step_tick();
    }
    let leader_id = sim.leader().expect("leader elected");
    let dead_target = (1..=3).find(|&id| id != leader_id).unwrap();

    // Isolate the transfer target so TimeoutNow / catch-up cannot reach it.
    sim.isolated.insert(dead_target);

    let ready = sim
        .nodes
        .get_mut(&leader_id)
        .unwrap()
        .as_mut()
        .unwrap()
        .transfer_leadership(Some(dead_target));
    sim.handle_ready(leader_id, ready);

    // While transfer is active, proposals are rejected (`None`).
    assert!(sim.nodes[&leader_id].as_ref().unwrap().is_transferring());
    assert_eq!(sim.propose_on_leader(1, b"blocked".to_vec()), None);

    // After `election_timeout_ticks` (15 ticks), transfer must automatically abort
    // so writes resume on the remaining healthy quorum!
    for _ in 0..20 {
        sim.step_tick();
    }
    assert!(!sim.nodes[&leader_id].as_ref().unwrap().is_transferring());
    let idx = sim
        .propose_on_leader(2, b"resumed".to_vec())
        .expect("writes must resume after transfer timeout");
    for _ in 0..20 {
        sim.step_tick();
    }
    assert!(sim.committed_oracle.contains_key(&idx));
}

#[test]
fn sim_crash_mid_compaction_and_mid_log_corruption_c1() {
    let dir = MemDir::default();
    let mut storage = dimedb_consensus::RaftStorage::open(dir.clone()).unwrap();

    let mut hs = storage.hard_state();
    hs.current_term = 1;
    storage.save_hard_state(hs).unwrap();

    let entries: Vec<dimedb_consensus::LogEntry> = (1u64..=6)
        .map(|i| dimedb_consensus::LogEntry {
            index: i,
            term: 1,
            payload: RaftPayload::Noop,
        })
        .collect();
    storage.append(&entries).unwrap();

    // Snapshot `raft_log` bytes BEFORE compaction (`1..=6`), then compact to 3,
    // then restore the uncompacted `raft_log` while keeping `hard_state` (`snapshot_index = 3`)!
    // This simulates an exact power loss AFTER `save_hard_state` and BEFORE `rewrite_log` rename!
    let pre_compact_log = dir.read_live("raft_log").unwrap();
    storage.compact_to(3, 1, 3).unwrap();
    drop(storage);
    dir.write_live_raw("raft_log", pre_compact_log);

    // Reopening must skip prefix entries `1..=3` cleanly and retain `4..=6` (RPO=0)!
    let reopened = dimedb_consensus::RaftStorage::open(dir.clone()).unwrap();
    assert_eq!(reopened.snapshot_index(), 3);
    assert_eq!(reopened.last_index(), 6);
    assert!(reopened.entry_at(3).is_none());
    assert!(reopened.entry_at(4).is_some());
    assert!(reopened.entry_at(6).is_some());
    drop(reopened);

    // Now corrupt a byte inside the FIRST post-snapshot frame (entry 4) while entries 5..=6
    // remain valid later in `raft_log`: opening MUST fail with InvalidData instead of
    // silently truncating committed entries 4..=6!
    let mut raw = dir.read_live("raft_log").unwrap();
    raw[12] ^= 0xff; // flip byte in frame 0's body (entry 4)
    dir.write_live_raw("raft_log", raw);
    let err = match dimedb_consensus::RaftStorage::open(dir.clone()) {
        Ok(_) => panic!("mid-file raft_log corruption must be rejected"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn sim_stale_or_prefix_install_snapshot_preserves_suffix_c2() {
    let dir = MemDir::default();
    let cfg = RaftConfig::new(2, vec![1, 3]);
    let mut follower = RaftCore::open(dir.clone(), cfg.clone(), 7).unwrap();

    // Leader 1 in term 1 replicates entries 1..=8 to follower 2 and commits them.
    let entries: Vec<dimedb_consensus::LogEntry> = (1u64..=8)
        .map(|i| dimedb_consensus::LogEntry {
            index: i,
            term: 1,
            payload: RaftPayload::Noop,
        })
        .collect();
    let r = follower
        .step(Message::AppendEntriesReq {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries,
            leader_commit: 8,
            round: 1,
        })
        .unwrap();
    assert_eq!(r.committed.len(), 8);
    assert_eq!(follower.last_index(), 8);
    drop(follower);

    // Follower 2 restarts: `raft_log` has entries 1..=8, `snapshot_index == 0`,
    // and volatile `commit_index` starts at `0`.
    let mut restarted = RaftCore::open(dir.clone(), cfg, 8).unwrap();
    assert_eq!(restarted.commit_index(), 0);
    assert_eq!(restarted.last_index(), 8);

    // A new leader in term 2 sends an older `InstallSnapshotReq` at `(index=4, term=1)`
    // before sending entries `5..=8`. By Raft §7 Rule 6, follower 2 MUST NOT wipe
    // entries `5..=8` or overwrite its state machine!
    let snap_ready = restarted
        .step(Message::InstallSnapshotReq {
            term: 2,
            leader_id: 3,
            last_included_index: 4,
            last_included_term: 1,
            last_included_seq: 4,
            data: b"unused-older-snapshot".to_vec(),
        })
        .unwrap();
    assert!(
        snap_ready.install_snapshot.is_none(),
        "prefix-matching snapshot must compact in-place without wiping state machine"
    );
    assert_eq!(restarted.snapshot_index(), 4);
    assert_eq!(restarted.commit_index(), 4);
    assert_eq!(
        restarted.last_index(),
        8,
        "entries 5..=8 must be preserved in raft_log!"
    );
}

#[test]
fn sim_clock_barrier_monotonicity_across_failover() {
    let mut sim = SimCluster::new(3, 1337, 0, 2);
    for _ in 0..80 {
        sim.step_tick();
    }
    let old_leader = sim.leader().expect("leader elected");

    // Leader 1 refuses an expired key at high clock T_high and replicates a
    // count == 0 clock-barrier ShipBatch through Raft before replying KeyExpired.
    let t_high = 2_000_000_000_000u64;
    let barrier = ShipBatch {
        first_seq: 1,
        count: 0,
        time_ms: t_high,
        payload: Vec::new(),
    };
    let (barrier_idx, ready) = sim
        .nodes
        .get_mut(&old_leader)
        .unwrap()
        .as_mut()
        .unwrap()
        .propose(RaftPayload::Batch(barrier.clone()))
        .unwrap();
    let barrier_idx = barrier_idx.expect("proposed clock barrier");
    sim.handle_ready(old_leader, ready);
    for _ in 0..40 {
        sim.step_tick();
    }
    assert_eq!(
        sim.committed_oracle.get(&barrier_idx),
        Some(&RaftPayload::Batch(barrier.clone())),
        "clock barrier must commit before KeyExpired reply"
    );

    // Crash old leader; surviving nodes elect a new leader.
    sim.crash_power_loss(old_leader);
    for _ in 0..100 {
        sim.step_tick();
    }
    let new_leader = sim.leader().expect("new leader elected after crash");
    assert_ne!(new_leader, old_leader);

    // The new leader MUST have applied the count == 0 clock barrier so even if
    // its local OS clock lags behind `t_high`, its monotonic floor is >= `t_high`.
    let applied_on_new = sim.applied[&new_leader].get(&barrier_idx);
    assert_eq!(
        applied_on_new,
        Some(&RaftPayload::Batch(barrier)),
        "new leader must preserve committed clock barrier across failover"
    );
}

#[test]
fn sim_transfer_leadership_sends_timeout_now_on_install_snapshot_resp() {
    let dir = MemDir::default();
    let cfg = RaftConfig::new(1, vec![2, 3]);
    let mut leader = RaftCore::open(dir, cfg, 42).unwrap();

    // Elect node 1 as leader in term 1 (appends Noop at index 1).
    for _ in 0..40 {
        let r = leader.tick().unwrap();
        for (_, msg) in r.messages {
            if let Message::PreVoteReq { term, .. } = msg {
                let r2 = leader
                    .step(Message::PreVoteResp {
                        term,
                        from: 2,
                        granted: true,
                    })
                    .unwrap();
                for (_, m2) in r2.messages {
                    if let Message::VoteReq { term: vterm, .. } = m2 {
                        let _ = leader
                            .step(Message::VoteResp {
                                term: vterm,
                                from: 2,
                                granted: true,
                            })
                            .unwrap();
                    }
                }
            }
        }
        if leader.role() == Role::Leader {
            break;
        }
    }
    assert_eq!(leader.role(), Role::Leader);
    let term = leader.current_term();
    let last_idx = leader.last_index();

    // Initiate leadership transfer to lagging peer 3 before its InstallSnapshotResp arrives.
    let transfer_ready = leader.transfer_leadership(Some(3));
    assert!(
        !transfer_ready
            .messages
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::TimeoutNow { .. })),
        "leader must not send TimeoutNow before peer 3 catches up"
    );

    // Once peer 3 acks InstallSnapshotResp up to `last_idx`, leader must emit TimeoutNow immediately.
    let resp_ready = leader
        .step(Message::InstallSnapshotResp {
            term,
            from: 3,
            last_included_index: last_idx,
            success: true,
        })
        .unwrap();
    assert!(
        resp_ready
            .messages
            .iter()
            .any(|(to, m)| *to == 3
                && matches!(m, Message::TimeoutNow { term: t, .. } if *t == term)),
        "leader must emit TimeoutNow immediately on catching-up InstallSnapshotResp"
    );
}
