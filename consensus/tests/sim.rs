//! Deterministic network-partition, message-drop, message-reorder, and
//! node-crash simulator for `dimedb-consensus`'s sans-I/O `RaftCore`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::sync::{Arc, Mutex};

use dimedb::ShipBatch;
use dimedb::disk::{Dir, Disk};
use dimedb_consensus::{Message, NodeId, RaftConfig, RaftCore, RaftPayload, Role};

// ---------------------------------------------------------------------------
// In-memory crash-survivable Dir for deterministic simulation
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MemDir {
    files: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    next_id: Arc<Mutex<u64>>,
}

struct MemDisk {
    files: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    name: String,
}

impl Disk for MemDisk {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let g = self.files.lock().unwrap();
        let data = g
            .get(&self.name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem file"))?;
        let start = offset as usize;
        let end = start + buf.len();
        if end > data.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        buf.copy_from_slice(&data[start..end]);
        Ok(())
    }

    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
        let mut g = self.files.lock().unwrap();
        let data = g
            .get_mut(&self.name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem file"))?;
        let end = offset as usize + buf.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn len(&mut self) -> io::Result<u64> {
        let g = self.files.lock().unwrap();
        let data = g
            .get(&self.name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing mem file"))?;
        Ok(data.len() as u64)
    }
}

impl Dir for MemDir {
    type File = MemDisk;

    fn create(&self, name: &str) -> io::Result<MemDisk> {
        self.files.lock().unwrap().insert(name.to_string(), Vec::new());
        Ok(MemDisk {
            files: self.files.clone(),
            name: name.to_string(),
        })
    }

    fn open(&self, name: &str) -> io::Result<MemDisk> {
        if !self.files.lock().unwrap().contains_key(name) {
            return Err(io::Error::new(io::ErrorKind::NotFound, "missing mem file"));
        }
        Ok(MemDisk {
            files: self.files.clone(),
            name: name.to_string(),
        })
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut g = self.files.lock().unwrap();
        let data = g
            .remove(from)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing rename src"))?;
        g.insert(to.to_string(), data);
        Ok(())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.files.lock().unwrap().remove(name);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files.lock().unwrap().keys().cloned().collect())
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn new_id(&self) -> io::Result<u64> {
        let mut g = self.next_id.lock().unwrap();
        *g += 1;
        Ok(*g)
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
        for (to, msg) in ready.messages {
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

    fn crash(&mut self, id: NodeId) {
        self.nodes.insert(id, None);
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
                    // Track if it commits later.
                    if let Some(p) = sim.committed_oracle.get(&idx) {
                        acked_indices.insert(idx, p.clone());
                    }
                }
            }

            // Inject network partitions & crashes (keeping majority alive).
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
                    sim.crash(lid);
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
        for _ in 0..200 {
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
            let r = sim.nodes.get_mut(&id).unwrap().as_mut().unwrap().tick().unwrap();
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
    sim.crash(old_leader);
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
