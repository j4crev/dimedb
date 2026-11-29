//! Integration tests for live 3-node TCP `ConsensusNode<App>` clusters:
//! election, RPO=0 writes, linearizable reads, automatic failover on leader
//! crash, idempotent retries after failover, graceful leadership transfer,
//! and InstallSnapshot catch-up.

use std::collections::HashMap;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dimedb::app::{App, Command, Reply};
use dimedb::{Lookup, Outcome};
use dimedb_consensus::{CallError, ClusterConfig, ConsensusNode, NodeId, ReadConsistency};

static DIR_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!(
        "dimedb-consensus-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct TestCluster {
    dirs: HashMap<NodeId, PathBuf>,
    addrs: HashMap<NodeId, String>,
    nodes: HashMap<NodeId, ConsensusNode<App>>,
}

impl TestCluster {
    fn start(label: &str, compact_threshold: u64) -> Self {
        let mut dirs = HashMap::new();
        let mut addrs = HashMap::new();
        for id in 1u64..=3 {
            dirs.insert(id, temp_dir(&format!("{label}-n{id}")));
            addrs.insert(id, format!("127.0.0.1:{}", free_port()));
        }
        let mut nodes = HashMap::new();
        for id in 1u64..=3 {
            let peers: HashMap<NodeId, String> = addrs
                .iter()
                .filter(|&(&k, _)| k != id)
                .map(|(&k, v)| (k, v.clone()))
                .collect();
            let mut cfg = ClusterConfig::<App>::new(id, addrs[&id].clone(), peers);
            cfg.options.log_size = 64 * 1024;
            cfg.compact_threshold = compact_threshold;
            cfg.tick_interval = Duration::from_millis(15);
            cfg.election_timeout_ticks = 12;
            cfg.heartbeat_interval_ticks = 3;
            let node = ConsensusNode::open(&dirs[&id], cfg).unwrap();
            nodes.insert(id, node);
        }
        TestCluster { dirs, addrs, nodes }
    }

    fn wait_for_leader(&self, timeout: Duration) -> NodeId {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            for (&id, node) in &self.nodes {
                if node.is_leader() {
                    return id;
                }
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        panic!("no leader elected within {timeout:?}");
    }

    fn restart_node(&mut self, id: NodeId, compact_threshold: u64) {
        let peers: HashMap<NodeId, String> = self
            .addrs
            .iter()
            .filter(|&(&k, _)| k != id)
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        let mut cfg = ClusterConfig::<App>::new(id, self.addrs[&id].clone(), peers);
        cfg.options.log_size = 64 * 1024;
        cfg.compact_threshold = compact_threshold;
        cfg.tick_interval = Duration::from_millis(15);
        cfg.election_timeout_ticks = 12;
        cfg.heartbeat_interval_ticks = 3;
        let node = ConsensusNode::open(&self.dirs[&id], cfg).unwrap();
        self.nodes.insert(id, node);
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.nodes.clear();
        for dir in self.dirs.values() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

#[test]
fn three_node_rpo_zero_automatic_failover_and_idempotent_retry() {
    let mut cluster = TestCluster::start("failover", 1024);
    let leader_id = cluster.wait_for_leader(Duration::from_secs(5));

    // Writes on follower must return NotLeader with leader hint.
    let follower_id = (1u64..=3).find(|&id| id != leader_id).unwrap();
    let err = cluster.nodes[&follower_id]
        .call(1, Command::CreateAccount { account: 1, balance: 100 })
        .unwrap_err();
    assert!(matches!(err, CallError::NotLeader(_)));

    // Commit writes on leader.
    let leader = &cluster.nodes[&leader_id];
    assert_eq!(
        leader
            .call(101, Command::CreateAccount { account: 7, balance: 100 })
            .unwrap(),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        leader
            .call(102, Command::Debit { account: 7, amount: 30 })
            .unwrap(),
        Outcome::Done(Reply::Balance(70))
    );

    // Linearizable read on leader.
    let bal = leader
        .read_with(ReadConsistency::Linearizable, |s| s.accounts[&7].balance)
        .unwrap();
    assert_eq!(bal, 70);

    // Kill the leader abruptly (drop without waiting) -> automatic failover!
    cluster.nodes.remove(&leader_id);

    let new_leader_id = cluster.wait_for_leader(Duration::from_secs(5));
    assert_ne!(new_leader_id, leader_id);
    let new_leader = &cluster.nodes[&new_leader_id];

    // RPO=0: all previously acknowledged writes are present on the new leader!
    let bal_after = new_leader.read(|s| s.accounts[&7].balance).unwrap();
    assert_eq!(bal_after, 70);

    // Idempotent retry of request_id=102 on the new leader must NOT double-debit!
    assert_eq!(
        new_leader
            .call(102, Command::Debit { account: 7, amount: 30 })
            .unwrap(),
        Outcome::Done(Reply::Balance(70))
    );
    assert_eq!(new_leader.read(|s| s.accounts[&7].balance).unwrap(), 70);

    // Lookup of request_id=102 on the new leader returns Done(Balance(70)).
    assert_eq!(new_leader.lookup(102).unwrap(), Lookup::Done(Reply::Balance(70)));

    // New writes succeed on the new leader.
    assert_eq!(
        new_leader
            .call(103, Command::Debit { account: 7, amount: 20 })
            .unwrap(),
        Outcome::Done(Reply::Balance(50))
    );

    // Old leader rejoins and catches up automatically!
    cluster.restart_node(leader_id, 1024);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while cluster.nodes[&leader_id].applied_seq() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "rejoined old leader did not catch up"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let old_bal = cluster.nodes[&leader_id].read_local(|s| s.accounts[&7].balance);
    assert_eq!(old_bal, 50);
}

#[test]
fn graceful_leadership_transfer() {
    let cluster = TestCluster::start("transfer", 1024);
    let leader_id = cluster.wait_for_leader(Duration::from_secs(5));
    let target_id = (1u64..=3).find(|&id| id != leader_id).unwrap();

    cluster.nodes[&leader_id]
        .call(1, Command::CreateAccount { account: 1, balance: 500 })
        .unwrap();

    cluster.nodes[&leader_id].transfer_leadership(Some(target_id));

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !cluster.nodes[&target_id].is_leader() {
        assert!(
            std::time::Instant::now() < deadline,
            "target node {target_id} did not become leader after transfer"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    assert_eq!(
        cluster.nodes[&target_id]
            .call(2, Command::Debit { account: 1, amount: 50 })
            .unwrap(),
        Outcome::Done(Reply::Balance(450))
    );
}

#[test]
fn install_snapshot_catches_up_lagging_follower() {
    // Use a very small compact_threshold (5) so Raft compacts quickly while node 3 is down.
    let mut cluster = TestCluster::start("snapshot", 5);
    let leader_id = cluster.wait_for_leader(Duration::from_secs(5));
    let lagging_id = (1u64..=3).find(|&id| id != leader_id).unwrap();

    // Stop the lagging follower.
    cluster.nodes.remove(&lagging_id);

    // Commit 25 writes on the remaining 2-node quorum so leader compacts past index 20.
    let leader = &cluster.nodes[&leader_id];
    leader
        .call(1, Command::CreateAccount { account: 42, balance: 1000 })
        .unwrap();
    for i in 2u128..=25 {
        leader
            .call(i, Command::Debit { account: 42, amount: 10 })
            .unwrap();
    }
    assert_eq!(leader.read(|s| s.accounts[&42].balance).unwrap(), 760);

    // Bring the lagging follower back online; leader must send InstallSnapshot.
    cluster.restart_node(lagging_id, 5);
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while cluster.nodes[&lagging_id].applied_seq() < 25 {
        assert!(
            std::time::Instant::now() < deadline,
            "lagging follower did not catch up via InstallSnapshot (at seq {})",
            cluster.nodes[&lagging_id].applied_seq()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let bal = cluster.nodes[&lagging_id].read_local(|s| s.accounts[&42].balance);
    assert_eq!(bal, 760);
}

#[test]
fn cluster_wide_rule_swap_survives_failover() {
    use std::sync::Arc;
    use dimedb::{Program, Verdict};

    // Rule compiler: bytes [1] => default App::check, bytes [2] => reject all Debits with Invalid.
    let compiler: dimedb_consensus::RuleCompiler<App> = Arc::new(|bytes: &[u8]| match bytes {
        [1] => Ok(Box::new(|state, cmd, now| App::check(state, cmd, now))),
        [2] => Ok(Box::new(|state, cmd, now| match cmd {
            Command::Debit { .. } => Verdict::Reject(Reply::Invalid),
            _ => App::check(state, cmd, now),
        })),
        _ => Err("unknown rule bundle".into()),
    });

    let mut dirs = HashMap::new();
    let mut addrs = HashMap::new();
    for id in 1u64..=3 {
        dirs.insert(id, temp_dir(&format!("ruleswap-n{id}")));
        addrs.insert(id, format!("127.0.0.1:{}", free_port()));
    }
    let mut nodes = HashMap::new();
    for id in 1u64..=3 {
        let peers: HashMap<NodeId, String> = addrs
            .iter()
            .filter(|&(&k, _)| k != id)
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        let mut cfg = ClusterConfig::<App>::new(id, addrs[&id].clone(), peers);
        cfg.options.log_size = 64 * 1024;
        cfg.tick_interval = Duration::from_millis(15);
        cfg.election_timeout_ticks = 12;
        cfg.heartbeat_interval_ticks = 3;
        cfg.rule_compiler = Some(compiler.clone());
        cfg.initial_rules_wasm = Some(vec![1]);
        nodes.insert(id, ConsensusNode::open(&dirs[&id], cfg).unwrap());
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let leader_id = loop {
        if let Some(&id) = nodes.iter().find(|(_, n)| n.is_leader()).map(|(id, _)| id) {
            break id;
        }
        assert!(std::time::Instant::now() < deadline, "no leader elected");
        std::thread::sleep(Duration::from_millis(15));
    };

    // With rule v1, CreateAccount and Debit both succeed.
    assert_eq!(
        nodes[&leader_id]
            .call(1, Command::CreateAccount { account: 9, balance: 100 })
            .unwrap(),
        Outcome::Done(Reply::Ok)
    );
    assert_eq!(
        nodes[&leader_id]
            .call(2, Command::Debit { account: 9, amount: 10 })
            .unwrap(),
        Outcome::Done(Reply::Balance(90))
    );

    // Replicate rule v2 atomically across the cluster.
    nodes[&leader_id].swap_rules(vec![2]).unwrap();
    assert_eq!(
        nodes[&leader_id]
            .call(3, Command::Debit { account: 9, amount: 10 })
            .unwrap(),
        Outcome::Rejected(Reply::Invalid)
    );

    // Kill the leader -> automatic failover -> new leader MUST enforce rule v2!
    nodes.remove(&leader_id);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let new_leader_id = loop {
        if let Some(&id) = nodes.iter().find(|(_, n)| n.is_leader()).map(|(id, _)| id) {
            break id;
        }
        assert!(std::time::Instant::now() < deadline, "no new leader elected");
        std::thread::sleep(Duration::from_millis(15));
    };
    assert_ne!(new_leader_id, leader_id);
    assert_eq!(
        nodes[&new_leader_id]
            .call(4, Command::Debit { account: 9, amount: 10 })
            .unwrap(),
        Outcome::Rejected(Reply::Invalid)
    );

    nodes.clear();
    for dir in dirs.values() {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn concurrent_writes_and_reads_on_three_node_cluster() {
    use std::sync::Arc;

    let cluster = TestCluster::start("concurrent", 1024);
    let leader_id = cluster.wait_for_leader(Duration::from_secs(5));
    let leader = Arc::new(cluster);

    let workers = 16usize;
    let ops_per_worker = 50usize;
    let total_ops = workers * ops_per_worker;

    // Seed one account per worker.
    for w in 0..workers {
        let account = (w + 1) as u64;
        let req_id = (w + 1) as u128;
        assert_eq!(
            leader.nodes[&leader_id]
                .call(
                    req_id,
                    Command::CreateAccount {
                        account,
                        balance: (ops_per_worker as u64) * 10,
                    },
                )
                .unwrap(),
            Outcome::Done(Reply::Ok)
        );
    }

    // Fire concurrent writes and concurrent linearizable reads simultaneously.
    std::thread::scope(|s| {
        for w in 0..workers {
            let cluster = Arc::clone(&leader);
            s.spawn(move || {
                let account = (w + 1) as u64;
                let node = &cluster.nodes[&leader_id];
                for i in 0..ops_per_worker {
                    let req_id = 1_000 + (w * ops_per_worker + i) as u128;
                    let out = node
                        .call(req_id, Command::Debit { account, amount: 10 })
                        .unwrap();
                    assert!(
                        matches!(out, Outcome::Done(Reply::Balance(_))),
                        "unexpected outcome for worker {w} op {i}: {out:?}"
                    );
                }
            });
        }
        // Concurrent linearizable reads (tests that ReadIndex events are never dropped
        // while Propose events are being drained).
        for _ in 0..4 {
            let cluster = Arc::clone(&leader);
            s.spawn(move || {
                let node = &cluster.nodes[&leader_id];
                for _ in 0..25 {
                    let _ = node.read(|s| s.accounts.len()).unwrap();
                }
            });
        }
    });

    // Verify leader and all followers converged to the exact expected state with no gaps.
    let expected_seq = (workers + total_ops) as u64;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    for (&id, node) in &leader.nodes {
        while node.applied_seq() < expected_seq {
            assert!(
                !node.is_stopped(),
                "node {id} stopped unexpectedly at seq {}",
                node.applied_seq()
            );
            assert!(
                std::time::Instant::now() < deadline,
                "node {id} did not reach seq {expected_seq} (at {})",
                node.applied_seq()
            );
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(node.applied_seq(), expected_seq);
        node.read_local(|s| {
            for w in 0..workers {
                let account = (w + 1) as u64;
                assert_eq!(
                    s.accounts[&account].balance, 0,
                    "node {id} account {account} balance mismatch"
                );
            }
        });
    }
}
