//! Live multi-threaded [`ConsensusNode<P>`] combining Raft consensus, TCP
//! transport, warm in-memory `dimedb` state + `Ids`, instant `Follower <-> Leader`
//! role transitions, background housekeeping on every node, linearizable
//! `ReadIndex` reads, `InstallSnapshot`, and cluster-wide Wasm rule hot-swap.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::task::{Context, Poll, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dimedb::core::{Checker, Faults, Outcome, Publisher, Writer, key_time};
use dimedb::disk::FileDir;
use dimedb::engine::{Lookup, LookupError, Options};
use dimedb::log::{self, OpenError};
use dimedb::program::Program;
use dimedb::store::{self, IdFileCache, Ids, Recorded, Slicer, Store, Times};
use dimedb::wire::Reader;
use dimedb::ShipBatch;

use crate::raft::{Message, RaftConfig, RaftCore, Ready, Role};
use crate::raft_log::{NodeId, RaftPayload};
use crate::snapshot;
use crate::transport::{TcpTransport, TransportConfig};

/// Read consistency mode for [`ConsensusNode::read_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadConsistency {
    /// Confirmed linearizable via Raft `ReadIndex` quorum heartbeat on the leader.
    #[default]
    Linearizable,
    /// Fast local read of the node's committed `Publisher` state (may lag by a
    /// few milliseconds on followers or during a partition).
    Local,
}

/// Error returned when a consensus operation cannot complete on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// This node is not currently the leader. Contains the best-known leader ID,
    /// if any, so the caller or proxy can forward/redirect.
    NotLeader(Option<NodeId>),
    /// The node is shutting down or stopped after a fatal storage error.
    Stopped,
    /// The rule-swap compiler rejected the Wasm module.
    InvalidRules(String),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::NotLeader(Some(id)) => write!(f, "not leader (current leader is node {id})"),
            CallError::NotLeader(None) => write!(f, "not leader (no leader currently elected)"),
            CallError::Stopped => write!(f, "consensus node has stopped"),
            CallError::InvalidRules(e) => write!(f, "invalid rules: {e}"),
        }
    }
}

impl std::error::Error for CallError {}

/// Callback that compiles a replicated Wasm rules bundle into a [`Checker<P>`].
pub type RuleCompiler<P> =
    Arc<dyn Fn(&[u8]) -> Result<Checker<P>, String> + Send + Sync>;

/// Configuration for [`ConsensusNode::open`].
#[derive(Clone)]
pub struct ClusterConfig<P: Program> {
    pub node_id: NodeId,
    /// TCP bind address for Raft peer traffic (e.g. `"127.0.0.1:9101"`).
    pub listen_addr: String,
    /// Map of other cluster peer IDs to their Raft TCP addresses.
    pub peers: HashMap<NodeId, String>,
    /// Pre-shared authentication token (required for non-loopback `listen_addr`).
    pub auth_token: Option<String>,
    /// Logical Raft tick interval. Default: 20 ms (election timeout 300–600 ms).
    pub tick_interval: Duration,
    /// Election timeout in ticks (randomized in `[t, 2*t)`). Default: 15.
    pub election_timeout_ticks: u64,
    /// Heartbeat interval in ticks. Default: 3.
    pub heartbeat_interval_ticks: u64,
    /// Compact the Raft log once this many committed entries accumulate past
    /// the last snapshot/compaction point. Default: 1024.
    pub compact_threshold: u64,
    /// Underlying `dimedb` engine options (log size, retry/lookup windows, limits).
    pub options: Options,
    /// Optional compiler for cluster-replicated `RuleSwap` Wasm bundles.
    pub rule_compiler: Option<RuleCompiler<P>>,
    /// Optional initial checker (e.g. initial Wasm rules) to install on startup
    /// if no persisted `raft/rules.wasm` exists yet.
    pub initial_rules_wasm: Option<Vec<u8>>,
}

impl<P: Program> ClusterConfig<P> {
    pub fn new(
        node_id: NodeId,
        listen_addr: impl Into<String>,
        peers: HashMap<NodeId, String>,
    ) -> Self {
        ClusterConfig {
            node_id,
            listen_addr: listen_addr.into(),
            peers,
            auth_token: None,
            tick_interval: Duration::from_millis(20),
            election_timeout_ticks: 15,
            heartbeat_interval_ticks: 3,
            compact_threshold: 1024,
            options: Options::default(),
            rule_compiler: None,
            initial_rules_wasm: None,
        }
    }
}

/// Async future resolved once a Raft operation finishes (runtime-agnostic).
pub struct ConsensusPending<T>(Arc<Slot<T>>);

struct Slot<T>(Mutex<(Option<T>, Option<Waker>)>);

impl<T> Slot<T> {
    fn new() -> Arc<Self> {
        Arc::new(Slot(Mutex::new((None, None))))
    }

    fn resolve(&self, val: T) {
        let waker = {
            let mut g = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            g.0 = Some(val);
            g.1.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

impl<T> Future for ConsensusPending<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut g = self.0.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(v) = g.0.take() {
            Poll::Ready(v)
        } else {
            g.1 = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

enum ReplyTarget<T> {
    Sync(Sender<T>),
    Async(Arc<Slot<T>>),
}

impl<T> ReplyTarget<T> {
    fn send(self, val: T) {
        match self {
            ReplyTarget::Sync(tx) => {
                let _ = tx.send(val);
            }
            ReplyTarget::Async(slot) => slot.resolve(val),
        }
    }
}

enum RaftEvent<P: Program> {
    Inbound(Message),
    Propose {
        request_id: u128,
        command: P::Command,
        reply: ReplyTarget<Result<Outcome<P::Reply>, CallError>>,
    },
    Lookup {
        request_id: u128,
        reply: ReplyTarget<Result<Lookup<P::Reply>, LookupError>>,
    },
    ReadIndex {
        reply: ReplyTarget<Result<(), CallError>>,
    },
    SwapRules {
        wasm_bytes: Vec<u8>,
        reply: ReplyTarget<Result<(), CallError>>,
    },
    TransferLeadership {
        target: Option<NodeId>,
    },
    Shutdown,
}

struct HouseState {
    generation: u64,
    handled: u64,
    paused: bool,
    shutdown: bool,
}

struct SharedState<P: Program> {
    node_id: NodeId,
    dir_path: PathBuf,
    file_dir: FileDir,
    published: RwLock<Publisher<P>>,
    applied_seq: AtomicU64,
    role: AtomicU64, // 0 = Follower, 1 = Candidate, 2 = Leader
    leader_id: AtomicU64, // 0 = None
    stopped: AtomicBool,
    kept_from: AtomicU64,
    now_ms: AtomicU64,
    horizon: AtomicU64,
    house: Mutex<HouseState>,
    house_cv: Condvar,
    house_idle_cv: Condvar,
}

impl<P: Program> SharedState<P> {
    fn set_role(&self, role: Role, leader: Option<NodeId>) {
        let code = match role {
            Role::Follower => 0,
            Role::Candidate => 1,
            Role::Leader => 2,
        };
        self.role.store(code, Ordering::Release);
        self.leader_id.store(leader.unwrap_or(0), Ordering::Release);
    }

    fn role(&self) -> Role {
        match self.role.load(Ordering::Acquire) {
            1 => Role::Candidate,
            2 => Role::Leader,
            _ => Role::Follower,
        }
    }

    fn leader_id(&self) -> Option<NodeId> {
        let id = self.leader_id.load(Ordering::Acquire);
        if id == 0 { None } else { Some(id) }
    }
}

/// Live consensus-replicated dimeDB node with automatic RPO=0 failover.
pub struct ConsensusNode<P: Program> {
    shared: Arc<SharedState<P>>,
    tx: Sender<RaftEvent<P>>,
    transport: Option<TcpTransport>,
    raft_thread: Option<JoinHandle<()>>,
    house_thread: Option<JoinHandle<()>>,
}

impl<P: Program> ConsensusNode<P> {
    /// Opens or creates a consensus-replicated dimeDB node in `dir`.
    pub fn open(dir: &Path, cfg: ClusterConfig<P>) -> Result<Self, OpenError> {
        std::fs::create_dir_all(dir)?;
        let raft_dir_path = dir.join("raft");
        std::fs::create_dir_all(&raft_dir_path)?;

        let file_dir = FileDir::open(dir)?;
        let cs = store::open_for_consensus::<P, FileDir>(
            file_dir.clone(),
            cfg.options.log_size,
            cfg.options.limits.retry_window_ms,
        )?;
        let initial_gen = cs.store.generation();
        let initial_kept = cs.store.kept_from();
        let initial_horizon = cs.ids.horizon();
        let publisher = Publisher::from_state(cs.state, cs.seq);

        let raft_dir = FileDir::open(&raft_dir_path)?;
        let mut peer_ids: Vec<NodeId> = cfg.peers.keys().copied().collect();
        peer_ids.sort_unstable();
        let mut raft_cfg = RaftConfig::new(cfg.node_id, peer_ids);
        raft_cfg.election_timeout_ticks = cfg.election_timeout_ticks;
        raft_cfg.heartbeat_interval_ticks = cfg.heartbeat_interval_ticks;
        let seed = cfg
            .node_id
            .wrapping_mul(0x517c_c1b7_2722_0a95)
            ^ now_ms();
        let raft = RaftCore::open(raft_dir, raft_cfg, seed)?;

        let shared = Arc::new(SharedState {
            node_id: cfg.node_id,
            dir_path: dir.to_path_buf(),
            file_dir: file_dir.clone(),
            published: RwLock::new(publisher),
            applied_seq: AtomicU64::new(cs.seq),
            role: AtomicU64::new(0),
            leader_id: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            kept_from: AtomicU64::new(initial_kept),
            now_ms: AtomicU64::new(cs.now_ms),
            horizon: AtomicU64::new(initial_horizon),
            house: Mutex::new(HouseState {
                generation: initial_gen,
                handled: initial_gen,
                paused: false,
                shutdown: false,
            }),
            house_cv: Condvar::new(),
            house_idle_cv: Condvar::new(),
        });

        let (tx, rx) = mpsc::channel::<RaftEvent<P>>();

        // Start TCP transport delivering inbound Raft RPCs into the Raft loop.
        let mut tcfg = TransportConfig::new(&cfg.listen_addr, cfg.peers.clone());
        tcfg.auth_token = cfg.auth_token.clone();
        let tx_in = tx.clone();
        let transport = TcpTransport::start(
            tcfg,
            Arc::new(move |msg| {
                let _ = tx_in.send(RaftEvent::Inbound(msg));
            }),
        )?;

        // Load persisted Wasm rules if present, otherwise initial_rules_wasm.
        let rules_file = raft_dir_path.join("rules.wasm");
        let active_wasm = if rules_file.exists() {
            std::fs::read(&rules_file).ok()
        } else {
            cfg.initial_rules_wasm.clone()
        };

        // Start background housekeeper (runs on BOTH leaders and followers!).
        let house_thread = {
            let shared = shared.clone();
            let options = cfg.options;
            thread::Builder::new()
                .name(format!("dimedb-house-{}", cfg.node_id))
                .spawn(move || house_loop::<P>(file_dir, shared, options))?
        };

        // Start Raft + state machine loop.
        let outbound = transport_handle(&transport);
        let raft_thread = {
            let shared = shared.clone();
            let options = cfg.options;
            let tick_interval = cfg.tick_interval;
            let compact_threshold = cfg.compact_threshold;
            let rule_compiler = cfg.rule_compiler.clone();
            let raft_dir_path = raft_dir_path.clone();
            thread::Builder::new()
                .name(format!("dimedb-raft-{}", cfg.node_id))
                .spawn(move || {
                    raft_loop(
                        raft,
                        cs.store,
                        cs.ids,
                        cs.seq,
                        cs.now_ms,
                        active_wasm,
                        rule_compiler,
                        raft_dir_path,
                        options,
                        tick_interval,
                        compact_threshold,
                        shared,
                        rx,
                        outbound,
                    );
                })?
        };

        Ok(ConsensusNode {
            shared,
            tx,
            transport: Some(transport),
            raft_thread: Some(raft_thread),
            house_thread: Some(house_thread),
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.shared.node_id
    }

    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        self.transport.as_ref().map(TcpTransport::local_addr)
    }

    pub fn role(&self) -> Role {
        self.shared.role()
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.shared.leader_id()
    }

    pub fn is_leader(&self) -> bool {
        self.role() == Role::Leader
    }

    pub fn applied_seq(&self) -> u64 {
        self.shared.applied_seq.load(Ordering::Acquire)
    }

    pub fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::Acquire)
    }

    /// Waits until a leader is known (or `timeout` elapses), returning its ID.
    pub fn wait_for_leader(&self, timeout: Duration) -> Option<NodeId> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(id) = self.leader_id() {
                return Some(id);
            }
            if std::time::Instant::now() >= deadline || self.is_stopped() {
                return None;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Submits a command through Raft consensus and waits for quorum commit (RPO=0).
    pub fn call(
        &self,
        request_id: u128,
        command: P::Command,
    ) -> Result<Outcome<P::Reply>, CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(RaftEvent::Propose {
                request_id,
                command,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)?
    }

    /// Async version of [`ConsensusNode::call`], usable on any async runtime.
    pub fn call_async(
        &self,
        request_id: u128,
        command: P::Command,
    ) -> ConsensusPending<Result<Outcome<P::Reply>, CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .tx
            .send(RaftEvent::Propose {
                request_id,
                command,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(CallError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Reads the locally committed `Publisher` state without network coordination.
    pub fn read_local<R>(&self, f: impl FnOnce(&P::State) -> R) -> R {
        let guard = self.shared.published.read().expect("published poisoned");
        f(guard.state())
    }

    /// Linearizable read via Raft `ReadIndex` on the leader.
    pub fn read<R>(&self, f: impl FnOnce(&P::State) -> R) -> Result<R, CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(RaftEvent::ReadIndex {
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)??;
        Ok(self.read_local(f))
    }

    /// Async linearizable `ReadIndex` barrier; once resolved, [`Self::read_local`]
    /// reflects all commits prior to the call.
    pub fn read_index_async(&self) -> ConsensusPending<Result<(), CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .tx
            .send(RaftEvent::ReadIndex {
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(CallError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Reads with the requested [`ReadConsistency`].
    pub fn read_with<R>(
        &self,
        consistency: ReadConsistency,
        f: impl FnOnce(&P::State) -> R,
    ) -> Result<R, CallError> {
        match consistency {
            ReadConsistency::Linearizable => self.read(f),
            ReadConsistency::Local => Ok(self.read_local(f)),
        }
    }

    /// Looks up what became of `request_id` (with Raft clock barrier if expired).
    pub fn lookup(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        if self.is_stopped() {
            return Err(LookupError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(RaftEvent::Lookup {
                request_id,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| LookupError::Stopped)?;
        rx.recv().map_err(|_| LookupError::Stopped)?
    }

    /// Async version of [`ConsensusNode::lookup`].
    pub fn lookup_async(
        &self,
        request_id: u128,
    ) -> ConsensusPending<Result<Lookup<P::Reply>, LookupError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(LookupError::Stopped));
        } else if self
            .tx
            .send(RaftEvent::Lookup {
                request_id,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(LookupError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Replicates a new WebAssembly rules module across the cluster atomically.
    pub fn swap_rules(&self, wasm_bytes: Vec<u8>) -> Result<(), CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(RaftEvent::SwapRules {
                wasm_bytes,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)?
    }

    /// Async version of [`ConsensusNode::swap_rules`].
    pub fn swap_rules_async(
        &self,
        wasm_bytes: Vec<u8>,
    ) -> ConsensusPending<Result<(), CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .tx
            .send(RaftEvent::SwapRules {
                wasm_bytes,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(CallError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Initiates a graceful leadership transfer to a caught-up follower (e.g.
    /// before shutdown or rolling deploy).
    pub fn transfer_leadership(&self, target: Option<NodeId>) {
        let _ = self.tx.send(RaftEvent::TransferLeadership { target });
    }

    /// Gracefully transfers leadership (if leader), stops the node, and joins
    /// background threads.
    pub fn close(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        if self.is_leader() {
            self.transfer_leadership(None);
            thread::sleep(Duration::from_millis(50));
        }
        self.shared.stopped.store(true, Ordering::Release);
        let _ = self.tx.send(RaftEvent::Shutdown);
        if let Some(t) = self.raft_thread.take() {
            let _ = t.join();
        }
        if let Some(mut tr) = self.transport.take() {
            tr.stop();
        }
        {
            let mut h = self
                .shared
                .house
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            h.shutdown = true;
            h.paused = false;
        }
        self.shared.house_cv.notify_all();
        if let Some(t) = self.house_thread.take() {
            let _ = t.join();
        }
    }
}

impl<P: Program> Drop for ConsensusNode<P> {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

/// Lightweight cloneable sender to dispatch outbound messages to [`TcpTransport`].
struct Outbound {
    senders: HashMap<NodeId, mpsc::SyncSender<Message>>,
}

impl Outbound {
    fn send(&self, peer: NodeId, msg: Message) {
        if let Some(tx) = self.senders.get(&peer) {
            let _ = tx.try_send(msg);
        }
    }
}

fn transport_handle(t: &TcpTransport) -> Outbound {
    // We expose a small helper on TcpTransport via a closure? Even simpler:
    // TcpTransport holds senders; let's use a helper method on TcpTransport.
    Outbound {
        senders: t.clone_senders(),
    }
}

enum PendingProposal<P: Program> {
    Batch {
        waiters: Vec<(
            ReplyTarget<Result<Outcome<P::Reply>, CallError>>,
            Outcome<P::Reply>,
        )>,
        lookups: Vec<(
            u128,
            ReplyTarget<Result<Lookup<P::Reply>, LookupError>>,
            Outcome<P::Reply>,
        )>,
    },
    RuleSwap {
        reply: ReplyTarget<Result<(), CallError>>,
    },
}

fn latest_pending_batch<P: Program>(
    pending: &mut HashMap<u64, PendingProposal<P>>,
) -> Option<&mut PendingProposal<P>> {
    let max_idx = pending
        .iter()
        .filter_map(|(&idx, p)| matches!(p, PendingProposal::Batch { .. }).then_some(idx))
        .max()?;
    pending.get_mut(&max_idx)
}

#[allow(clippy::too_many_arguments)]
fn raft_loop<P: Program>(
    mut raft: RaftCore<FileDir>,
    mut store: Store<FileDir>,
    mut ids: Ids<P::Reply>,
    mut applied_seq: u64,
    mut now_ms_floor: u64,
    mut active_wasm: Option<Vec<u8>>,
    rule_compiler: Option<RuleCompiler<P>>,
    raft_dir_path: PathBuf,
    options: Options,
    tick_interval: Duration,
    compact_threshold: u64,
    shared: Arc<SharedState<P>>,
    rx: Receiver<RaftEvent<P>>,
    outbound: Outbound,
) {
    let mut writer: Option<Writer<P, usize>> = None;
    let mut pending_event: Option<RaftEvent<P>> = None;
    let mut deferred_proposes: Vec<(
        u128,
        P::Command,
        ReplyTarget<Result<Outcome<P::Reply>, CallError>>,
    )> = Vec::new();
    let mut pending_proposals: HashMap<u64, PendingProposal<P>> = HashMap::new();
    let mut pending_reads: HashMap<u64, ReplyTarget<Result<(), CallError>>> = HashMap::new();
    let mut next_read_id = 1u64;
    let mut last_applied_index = raft.snapshot_index();
    let mut last_applied_term = raft.snapshot_term();
    let mut last_compacted_index = raft.snapshot_index();
    let mut last_tick = std::time::Instant::now();

    let process_ready = |ready: Ready,
                             raft: &mut RaftCore<FileDir>,
                             store: &mut Store<FileDir>,
                             ids: &mut Ids<P::Reply>,
                             writer: &mut Option<Writer<P, usize>>,
                             applied_seq: &mut u64,
                             now_ms_floor: &mut u64,
                             last_applied_index: &mut u64,
                             last_applied_term: &mut u64,
                             last_compacted_index: &mut u64,
                             active_wasm: &mut Option<Vec<u8>>,
                             pending_proposals: &mut HashMap<u64, PendingProposal<P>>,
                             pending_reads: &mut HashMap<u64, ReplyTarget<Result<(), CallError>>>|
     -> bool {
        // 1. Send outbound RPCs first.
        for (peer, msg) in ready.messages {
            outbound.send(peer, msg);
        }

        // 2. Handle snapshot installation (follower caught up via InstallSnapshot).
        if let Some(snap) = ready.install_snapshot {
            // Drop writer, pause housekeeper, drop store, unpack snapshot, reopen store.
            *writer = None;
            pause_housekeeper(&shared, true);
            // Temporarily replace store by unpacking into dir_path after closing lock.
            // We reopen via FileDir::open after unpacking.
            // Note: we can unpack safely because `unpack_into_dir` preserves `LOCK` and `raft/`.
            if let Err(e) = snapshot::unpack_into_dir(&snap.data, &shared.dir_path) {
                eprintln!("dimedb-consensus: failed to unpack snapshot: {e}");
                shared.stopped.store(true, Ordering::Release);
                pause_housekeeper(&shared, false);
                return false;
            }
            match store::open_for_consensus::<P, FileDir>(
                shared.file_dir.clone(),
                options.log_size,
                options.limits.retry_window_ms,
            ) {
                Ok(cs) => {
                    *store = cs.store;
                    *ids = cs.ids;
                    *applied_seq = cs.seq;
                    *now_ms_floor = cs.now_ms;
                    *last_applied_index = snap.last_included_index;
                    *last_applied_term = snap.last_included_term;
                    *last_compacted_index = snap.last_included_index;
                    {
                        let mut pub_g = shared.published.write().expect("published poisoned");
                        *pub_g = Publisher::from_state(cs.state, cs.seq);
                    }
                    shared.applied_seq.store(cs.seq, Ordering::Release);
                    shared.now_ms.store(cs.now_ms, Ordering::Release);
                    shared.horizon.store(ids.horizon(), Ordering::Release);
                    shared
                        .kept_from
                        .store(store.kept_from(), Ordering::Release);
                    {
                        let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
                        h.generation = store.generation();
                        h.handled = store.generation();
                    }
                }
                Err(e) => {
                    eprintln!("dimedb-consensus: failed to reopen after snapshot: {e}");
                    shared.stopped.store(true, Ordering::Release);
                    pause_housekeeper(&shared, false);
                    return false;
                }
            }
            pause_housekeeper(&shared, false);
        }

        // 3. Apply newly committed Raft log entries in strict index order.
        for entry in ready.committed {
            *last_applied_index = entry.index;
            *last_applied_term = entry.term;
            match entry.payload {
                RaftPayload::Noop => {}
                RaftPayload::Batch(batch) => {
                    if let Err(e) = apply_committed_batch::<P>(
                        store,
                        ids,
                        applied_seq,
                        now_ms_floor,
                        &shared,
                        options.limits.retry_window_ms,
                        &batch,
                    ) {
                        eprintln!("dimedb-consensus: fatal error applying committed batch: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                }
                RaftPayload::RuleSwap(wasm_bytes) => {
                    // Persist rules.wasm atomically so restarts keep committed rules.
                    let tmp = raft_dir_path.join("rules.wasm.tmp");
                    let dest = raft_dir_path.join("rules.wasm");
                    let _ = std::fs::write(&tmp, &wasm_bytes)
                        .and_then(|_| std::fs::rename(&tmp, &dest));
                    *active_wasm = Some(wasm_bytes.clone());
                    if let (Some(w), Some(compiler)) = (writer.as_mut(), rule_compiler.as_ref())
                        && let Ok(checker) = compiler(&wasm_bytes)
                    {
                        w.set_checker(Some(checker));
                    }
                }
            }

            if let Some(pending) = pending_proposals.remove(&entry.index) {
                match pending {
                    PendingProposal::Batch { waiters, lookups } => {
                        for (target, outcome) in waiters {
                            target.send(Ok(outcome));
                        }
                        for (req_id, target, outcome) in lookups {
                            let ans = conclude_lookup::<P>(&shared, req_id, outcome);
                            target.send(ans);
                        }
                    }
                    PendingProposal::RuleSwap { reply } => {
                        reply.send(Ok(()));
                    }
                }
            }
        }

        // 4. Compact Raft log once enough committed entries are safely in dimedb.
        if *last_applied_index >= last_compacted_index.saturating_add(compact_threshold) {
            if raft.compact_log(*last_applied_index, *applied_seq).is_ok() {
                *last_compacted_index = *last_applied_index;
            }
        }

        // 5. Handle ReadIndex completions & failures.
        for rid in ready.read_ready {
            if let Some(reply) = pending_reads.remove(&rid) {
                reply.send(Ok(()));
            }
        }
        for rid in ready.read_failed {
            if let Some(reply) = pending_reads.remove(&rid) {
                reply.send(Err(CallError::NotLeader(raft.leader_id())));
            }
        }

        // 6. Handle role changes (instant in-memory Follower <-> Leader transition!).
        if let Some((new_role, new_leader)) = ready.role_changed {
            shared.set_role(new_role, new_leader);
            if new_role != Role::Leader {
                // Step-down: drop speculative Writer and fail in-flight proposals.
                *writer = None;
                for (_, pending) in pending_proposals.drain() {
                    match pending {
                        PendingProposal::Batch { waiters, lookups } => {
                            for (target, _) in waiters {
                                target.send(Ok(Outcome::Unknown));
                            }
                            for (_, target, _) in lookups {
                                target.send(Err(LookupError::Stopped));
                            }
                        }
                        PendingProposal::RuleSwap { reply } => {
                            reply.send(Err(CallError::NotLeader(new_leader)));
                        }
                    }
                }
            }
        }

        // Initialize Writer only once the leader's Noop entry has committed and
        // all prior-term entries have been applied to `published` and `ids`.
        if raft.role() == Role::Leader
            && writer.is_none()
            && *last_applied_index >= raft.leader_noop_index()
        {
            let state = shared
                .published
                .read()
                .expect("published poisoned")
                .state()
                .clone();
            let mut w = Writer::from_parts(
                state,
                ids.clone(),
                *applied_seq,
                *now_ms_floor,
                store.max_batch(),
                options.limits,
            );
            if let (Some(wasm), Some(compiler)) = (active_wasm.as_ref(), rule_compiler.as_ref())
                && let Ok(checker) = compiler(wasm)
            {
                w.set_checker(Some(checker));
            }
            *writer = Some(w);
        }

        // 7. Handle InstallSnapshot requests for lagging followers.
        for peer in ready.need_snapshot_for {
            if let Ok(bundle) =
                create_snapshot_bundle(&shared.dir_path, &shared.file_dir, store, *applied_seq)
            {
                let snap_ready = raft.send_snapshot(
                    peer,
                    *last_applied_index,
                    *last_applied_term,
                    *applied_seq,
                    bundle,
                );
                for (dst, msg) in snap_ready.messages {
                    outbound.send(dst, msg);
                }
            }
        }

        true
    };

    loop {
        // Drain any proposals buffered while waiting for the new leader's Noop to commit
        // or spilled from a full batch.
        if !deferred_proposes.is_empty() {
            if raft.role() != Role::Leader {
                for (_, _, reply) in deferred_proposes.drain(..) {
                    reply.send(Err(CallError::NotLeader(raft.leader_id())));
                }
            } else if let Some(w) = writer.as_mut() {
                let now = now_ms();
                let mut batch_replies: Vec<
                    Option<ReplyTarget<Result<Outcome<P::Reply>, CallError>>>,
                > = Vec::new();
                let queued = std::mem::take(&mut deferred_proposes);
                for (req_id, cmd, rep) in queued {
                    let idx = batch_replies.len();
                    batch_replies.push(Some(rep));
                    match w.submit_with_flushed(idx, req_id, &cmd, now, applied_seq) {
                        Ok(None) => {}
                        Ok(Some((i, outcome))) => {
                            if let Some(target) = batch_replies[i].take() {
                                target.send(Ok(outcome));
                            }
                        }
                        Err(i) => {
                            if let Some(target) = batch_replies[i].take() {
                                deferred_proposes.push((req_id, cmd, target));
                            }
                        }
                    }
                }
                if let Some(batch) = w.take_batch() {
                    let parts = batch.into_parts();
                    let need_clock = parts.refused_ms > store.stored_ms();
                    let mut waiters = Vec::with_capacity(parts.waiters.len());
                    for (i, outcome) in parts.waiters {
                        if let Some(target) = batch_replies[i].take() {
                            waiters.push((target, outcome));
                        }
                    }
                    if parts.count == 0 && !need_clock {
                        if let Some(PendingProposal::Batch {
                            waiters: in_flight, ..
                        }) = latest_pending_batch(&mut pending_proposals)
                        {
                            in_flight.extend(waiters);
                        } else {
                            for (target, outcome) in waiters {
                                target.send(Ok(outcome));
                            }
                        }
                    } else {
                        let ship = ShipBatch {
                            first_seq: parts.first_seq,
                            count: parts.count,
                            time_ms: parts.time_ms.max(parts.refused_ms),
                            payload: parts.payload,
                        };
                        match raft.propose(RaftPayload::Batch(ship)) {
                            Ok((Some(raft_idx), ready)) => {
                                pending_proposals.insert(
                                    raft_idx,
                                    PendingProposal::Batch {
                                        waiters,
                                        lookups: Vec::new(),
                                    },
                                );
                                if !process_ready(
                                    ready,
                                    &mut raft,
                                    &mut store,
                                    &mut ids,
                                    &mut writer,
                                    &mut applied_seq,
                                    &mut now_ms_floor,
                                    &mut last_applied_index,
                                    &mut last_applied_term,
                                    &mut last_compacted_index,
                                    &mut active_wasm,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                ) {
                                    return;
                                }
                            }
                            _ => {
                                for (target, _) in waiters {
                                    target.send(Err(CallError::NotLeader(raft.leader_id())));
                                }
                            }
                        }
                    }
                }
            }
        }
        let ev = if let Some(ev) = pending_event.take() {
            Some(ev)
        } else if !deferred_proposes.is_empty() && writer.is_some() {
            match rx.try_recv() {
                Ok(ev) => Some(ev),
                Err(mpsc::TryRecvError::Empty) => None,
                Err(mpsc::TryRecvError::Disconnected) => return,
            }
        } else {
            let elapsed = last_tick.elapsed();
            let wait = tick_interval.saturating_sub(elapsed);
            match rx.recv_timeout(wait) {
                Ok(ev) => Some(ev),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
            }
        };

        if let Some(ev) = ev {
            match ev {
                RaftEvent::Shutdown => return,
                RaftEvent::Inbound(msg) => {
                    match raft.step(msg) {
                        Ok(ready) => {
                            if !process_ready(
                                ready,
                                &mut raft,
                                &mut store,
                                &mut ids,
                                &mut writer,
                                &mut applied_seq,
                                &mut now_ms_floor,
                                &mut last_applied_index,
                                &mut last_applied_term,
                                &mut last_compacted_index,
                                &mut active_wasm,
                                &mut pending_proposals,
                                &mut pending_reads,
                            ) {
                                return;
                            }
                        }
                        Err(e) => {
                            eprintln!("dimedb-consensus: raft step error: {e}");
                            shared.stopped.store(true, Ordering::Release);
                            return;
                        }
                    }
                }
                RaftEvent::Propose {
                    request_id,
                    command,
                    reply,
                } => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        reply.send(Err(CallError::NotLeader(raft.leader_id())));
                        continue;
                    }
                    if writer.is_none() {
                        // Leader's Noop is still committing (~1 RTT); buffer briefly.
                        deferred_proposes.push((request_id, command, reply));
                        continue;
                    }
                    let Some(w) = writer.as_mut() else {
                        reply.send(Err(CallError::NotLeader(raft.leader_id())));
                        continue;
                    };
                    // Group-commit: collect this proposal + any queued proposals!
                    let mut batch_replies: Vec<Option<ReplyTarget<Result<Outcome<P::Reply>, CallError>>>> =
                        Vec::new();
                    let mut queued = vec![(request_id, command, reply)];
                    while queued.len() < 1024 {
                        match rx.try_recv() {
                            Ok(RaftEvent::Propose {
                                request_id,
                                command,
                                reply,
                            }) => queued.push((request_id, command, reply)),
                            Ok(RaftEvent::Shutdown) => {
                                for (_, _, r) in queued {
                                    r.send(Err(CallError::Stopped));
                                }
                                return;
                            }
                            Ok(other) => {
                                // Preserve non-propose events for the next loop iteration so
                                // Inbound Raft RPCs run full `process_ready` and reads/lookups/
                                // rule-swaps are never dropped.
                                pending_event = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }

                    let now = now_ms();
                    for (req_id, cmd, rep) in queued {
                        let idx = batch_replies.len();
                        batch_replies.push(Some(rep));
                        match w.submit_with_flushed(idx, req_id, &cmd, now, applied_seq) {
                            Ok(None) => {}
                            Ok(Some((i, outcome))) => {
                                if let Some(target) = batch_replies[i].take() {
                                    target.send(Ok(outcome));
                                }
                            }
                            Err(i) => {
                                if let Some(target) = batch_replies[i].take() {
                                    deferred_proposes.push((req_id, cmd, target));
                                }
                            }
                        }
                    }

                    if let Some(batch) = w.take_batch() {
                        let parts = batch.into_parts();
                        let need_clock_barrier = parts.refused_ms > store.stored_ms();
                        let mut waiters = Vec::with_capacity(parts.waiters.len());
                        for (i, outcome) in parts.waiters {
                            if let Some(target) = batch_replies[i].take() {
                                waiters.push((target, outcome));
                            }
                        }
                        if parts.count == 0 && !need_clock_barrier {
                            if let Some(PendingProposal::Batch {
                                waiters: in_flight, ..
                            }) = latest_pending_batch(&mut pending_proposals)
                            {
                                in_flight.extend(waiters);
                            } else {
                                for (target, outcome) in waiters {
                                    target.send(Ok(outcome));
                                }
                            }
                        } else {
                            let ship = ShipBatch {
                                first_seq: parts.first_seq,
                                count: parts.count,
                                time_ms: parts.time_ms.max(parts.refused_ms),
                                payload: parts.payload,
                            };
                            match raft.propose(RaftPayload::Batch(ship)) {
                                Ok((Some(raft_idx), ready)) => {
                                    pending_proposals.insert(
                                        raft_idx,
                                        PendingProposal::Batch {
                                            waiters,
                                            lookups: Vec::new(),
                                        },
                                    );
                                    if !process_ready(
                                        ready,
                                        &mut raft,
                                        &mut store,
                                        &mut ids,
                                        &mut writer,
                                        &mut applied_seq,
                                        &mut now_ms_floor,
                                        &mut last_applied_index,
                                        &mut last_applied_term,
                                        &mut last_compacted_index,
                                        &mut active_wasm,
                                        &mut pending_proposals,
                                        &mut pending_reads,
                                    ) {
                                        return;
                                    }
                                }
                                Ok((None, _)) => {
                                    for (target, _) in waiters {
                                        target.send(Err(CallError::NotLeader(raft.leader_id())));
                                    }
                                }
                                Err(e) => {
                                    eprintln!("dimedb-consensus: propose error: {e}");
                                    for (target, _) in waiters {
                                        target.send(Ok(Outcome::Unknown));
                                    }
                                    shared.stopped.store(true, Ordering::Release);
                                    return;
                                }
                            }
                        }
                    }
                }
                RaftEvent::Lookup { request_id, reply } => {
                    if let Some(w) = writer.as_mut() {
                        let now = now_ms();
                        match w.find_with_flushed(0, request_id, now, applied_seq) {
                            Ok(dimedb::core::FindResult::Flushed(_, r)) => {
                                reply.send(Ok(Lookup::Done(r)));
                            }
                            Ok(dimedb::core::FindResult::NotYet(_)) => {
                                reply.send(Ok(Lookup::NotYet));
                            }
                            Ok(dimedb::core::FindResult::Queued) => {
                                if let Some(batch) = w.take_batch() {
                                    let parts = batch.into_parts();
                                    let outcome = parts
                                        .waiters
                                        .into_iter()
                                        .next()
                                        .map_or(Outcome::Unknown, |(_, o)| o);
                                    let need_clock = parts.refused_ms > store.stored_ms();
                                    if parts.count == 0 && !need_clock {
                                        if let Some(PendingProposal::Batch {
                                            lookups: in_flight, ..
                                        }) = latest_pending_batch(&mut pending_proposals)
                                        {
                                            in_flight.push((request_id, reply, outcome));
                                        } else {
                                            let ans =
                                                conclude_lookup::<P>(&shared, request_id, outcome);
                                            reply.send(ans);
                                        }
                                    } else {
                                        let ship = ShipBatch {
                                            first_seq: parts.first_seq,
                                            count: parts.count,
                                            time_ms: parts.time_ms.max(parts.refused_ms),
                                            payload: parts.payload,
                                        };
                                        match raft.propose(RaftPayload::Batch(ship)) {
                                            Ok((Some(raft_idx), ready)) => {
                                                pending_proposals.insert(
                                                    raft_idx,
                                                    PendingProposal::Batch {
                                                        waiters: Vec::new(),
                                                        lookups: vec![(request_id, reply, outcome)],
                                                    },
                                                );
                                                if !process_ready(
                                                    ready,
                                                    &mut raft,
                                                    &mut store,
                                                    &mut ids,
                                                    &mut writer,
                                                    &mut applied_seq,
                                                    &mut now_ms_floor,
                                                    &mut last_applied_index,
                                                    &mut last_applied_term,
                                                    &mut last_compacted_index,
                                                    &mut active_wasm,
                                                    &mut pending_proposals,
                                                    &mut pending_reads,
                                                ) {
                                                    return;
                                                }
                                            }
                                            _ => reply.send(Err(LookupError::Stopped)),
                                        }
                                    }
                                }
                            }
                            Err(_) => reply.send(Err(LookupError::Stopped)),
                        }
                    } else {
                        // Follower local lookup against committed warm Ids + disk.
                        if let Some(seen) = ids.get(request_id) {
                            reply.send(Ok(Lookup::Done(seen.reply.clone())));
                        } else {
                            let now = now_ms().max(now_ms_floor);
                            let expired = options.limits.retry_window_ms.is_some_and(|w| {
                                key_time(request_id) < now.saturating_sub(w).max(ids.horizon())
                            });
                            if expired {
                                let ans = conclude_lookup::<P>(
                                    &shared,
                                    request_id,
                                    Outcome::KeyExpired,
                                );
                                reply.send(ans);
                            } else {
                                reply.send(Ok(Lookup::NotYet));
                            }
                        }
                    }
                }
                RaftEvent::ReadIndex { reply } => {
                    let rid = next_read_id;
                    next_read_id += 1;
                    let (ok, ready) = raft.read_index(rid);
                    if !ok {
                        reply.send(Err(CallError::NotLeader(raft.leader_id())));
                    } else {
                        pending_reads.insert(rid, reply);
                        if !process_ready(
                            ready,
                            &mut raft,
                            &mut store,
                            &mut ids,
                            &mut writer,
                            &mut applied_seq,
                            &mut now_ms_floor,
                            &mut last_applied_index,
                            &mut last_applied_term,
                            &mut last_compacted_index,
                            &mut active_wasm,
                            &mut pending_proposals,
                            &mut pending_reads,
                        ) {
                            return;
                        }
                    }
                }
                RaftEvent::SwapRules { wasm_bytes, reply } => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        reply.send(Err(CallError::NotLeader(raft.leader_id())));
                        continue;
                    }
                    // Validate compilation before proposing to Raft!
                    if let Some(compiler) = rule_compiler.as_ref()
                        && let Err(e) = compiler(&wasm_bytes)
                    {
                        reply.send(Err(CallError::InvalidRules(e)));
                        continue;
                    }
                    match raft.propose(RaftPayload::RuleSwap(wasm_bytes)) {
                        Ok((Some(raft_idx), ready)) => {
                            pending_proposals.insert(raft_idx, PendingProposal::RuleSwap { reply });
                            if !process_ready(
                                ready,
                                &mut raft,
                                &mut store,
                                &mut ids,
                                &mut writer,
                                &mut applied_seq,
                                &mut now_ms_floor,
                                &mut last_applied_index,
                                &mut last_applied_term,
                                &mut last_compacted_index,
                                &mut active_wasm,
                                &mut pending_proposals,
                                &mut pending_reads,
                            ) {
                                return;
                            }
                        }
                        Ok((None, _)) => reply.send(Err(CallError::NotLeader(raft.leader_id()))),
                        Err(_) => reply.send(Err(CallError::Stopped)),
                    }
                }
                RaftEvent::TransferLeadership { target } => {
                    let ready = raft.transfer_leadership(target);
                    if !process_ready(
                        ready,
                        &mut raft,
                        &mut store,
                        &mut ids,
                        &mut writer,
                        &mut applied_seq,
                        &mut now_ms_floor,
                        &mut last_applied_index,
                        &mut last_applied_term,
                        &mut last_compacted_index,
                        &mut active_wasm,
                        &mut pending_proposals,
                        &mut pending_reads,
                    ) {
                        return;
                    }
                }
            }
        }

        if last_tick.elapsed() >= tick_interval {
            last_tick = std::time::Instant::now();
            match raft.tick() {
                Ok(ready) => {
                    if !process_ready(
                        ready,
                        &mut raft,
                        &mut store,
                        &mut ids,
                        &mut writer,
                        &mut applied_seq,
                        &mut now_ms_floor,
                        &mut last_applied_index,
                        &mut last_applied_term,
                        &mut last_compacted_index,
                        &mut active_wasm,
                        &mut pending_proposals,
                        &mut pending_reads,
                    ) {
                        return;
                    }
                }
                Err(e) => {
                    eprintln!("dimedb-consensus: raft tick error: {e}");
                    shared.stopped.store(true, Ordering::Release);
                    return;
                }
            }
        }
    }
}

fn apply_committed_batch<P: Program>(
    store: &mut Store<FileDir>,
    ids: &mut Ids<P::Reply>,
    applied_seq: &mut u64,
    now_ms_floor: &mut u64,
    shared: &SharedState<P>,
    retry_window_ms: Option<u64>,
    batch: &ShipBatch,
) -> Result<(), OpenError> {
    if batch.count == 0 {
        // Clock barrier (`refused_ms`) frame: persist time_ms so restarts/failovers
        // never move the clock floor backward.
        if batch.time_ms > store.stored_ms() {
            store.append(*applied_seq + 1, 0, &[], batch.time_ms)?;
        }
        *now_ms_floor = (*now_ms_floor).max(batch.time_ms);
        if let Some(w) = retry_window_ms {
            ids.forget_before(now_ms_floor.saturating_sub(w));
        }
        shared.now_ms.store(*now_ms_floor, Ordering::Release);
        shared.horizon.store(ids.horizon(), Ordering::Release);
        notify_housekeeper(shared, store.generation());
        return Ok(());
    }

    let last_seq = batch.last_seq();
    if last_seq <= *applied_seq {
        return Ok(());
    }
    if batch.first_seq != *applied_seq + 1 {
        return Err(OpenError::Corrupt(format!(
            "consensus batch gap: applied_seq {}, received first_seq {}",
            *applied_seq, batch.first_seq
        )));
    }

    let mut r = Reader::new(&batch.payload);
    let mut changes = Vec::new();
    let mut decoded_ids = Vec::with_capacity(batch.count as usize);
    for expected_seq in (batch.first_seq..).take(batch.count as usize) {
        let entry = log::decode_entry::<P>(&mut r).ok_or_else(|| {
            OpenError::Corrupt(format!(
                "unreadable committed entry at seq {expected_seq}"
            ))
        })?;
        if entry.seq != expected_seq {
            return Err(OpenError::Corrupt(format!(
                "committed entry seq mismatch: expected {expected_seq}, got {}",
                entry.seq
            )));
        }
        decoded_ids.push((
            entry.request_id,
            Recorded {
                command_hash: entry.command_hash,
                seq: entry.seq,
                reply: entry.reply,
            },
        ));
        changes.extend(entry.changes);
    }
    if !r.is_empty() {
        return Err(OpenError::Corrupt(
            "committed batch has trailing bytes".into(),
        ));
    }

    store.append(batch.first_seq, batch.count, &batch.payload, batch.time_ms)?;
    *now_ms_floor = (*now_ms_floor).max(batch.time_ms);
    if let Some(w) = retry_window_ms {
        ids.forget_before(now_ms_floor.saturating_sub(w));
    }
    for (req_id, rec) in decoded_ids {
        ids.insert(req_id, rec);
    }
    {
        let mut pub_g = shared.published.write().expect("published poisoned");
        pub_g.publish(&changes, last_seq);
    }
    *applied_seq = last_seq;
    shared.applied_seq.store(last_seq, Ordering::Release);
    shared.now_ms.store(*now_ms_floor, Ordering::Release);
    shared.horizon.store(ids.horizon(), Ordering::Release);
    notify_housekeeper(shared, store.generation());
    Ok(())
}

fn conclude_lookup<P: Program>(
    shared: &SharedState<P>,
    request_id: u128,
    outcome: Outcome<P::Reply>,
) -> Result<Lookup<P::Reply>, LookupError> {
    match outcome {
        Outcome::Done(r) => Ok(Lookup::Done(r)),
        Outcome::KeyExpired => {
            if let Some((_, reply)) =
                store::find::<P, FileDir>(&shared.file_dir, request_id, Faults::default())
                    .map_err(LookupError::Files)?
            {
                return Ok(Lookup::Done(reply));
            }
            let kept_from = shared.kept_from.load(Ordering::SeqCst);
            Ok(if key_time(request_id) >= kept_from {
                Lookup::Never
            } else {
                Lookup::Forgotten
            })
        }
        _ => Err(LookupError::Stopped),
    }
}

fn create_snapshot_bundle(
    dir_path: &Path,
    src: &FileDir,
    store: &mut Store<FileDir>,
    applied_seq: u64,
) -> io::Result<Vec<u8>> {
    // Rotate so all committed batches in the active log are closed and copied by backup().
    store.rotate(applied_seq + 1)?;
    let tmp_dir = dir_path.join("raft").join("snap_export.tmp");
    if tmp_dir.exists() {
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
    let dst = FileDir::open(&tmp_dir)?;
    let res = store::backup(src, &dst, store.generation(), Faults::default());
    drop(dst);
    let packed = match res {
        Ok(_) => snapshot::pack_dir(&tmp_dir),
        Err(e) => Err(io::Error::other(e.to_string())),
    };
    let _ = std::fs::remove_dir_all(&tmp_dir);
    packed
}

fn notify_housekeeper<P: Program>(shared: &SharedState<P>, generation: u64) {
    let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
    if generation > h.generation {
        h.generation = generation;
        shared.house_cv.notify_one();
    }
}

fn pause_housekeeper<P: Program>(shared: &SharedState<P>, paused: bool) {
    let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
    h.paused = paused;
    shared.house_cv.notify_all();
    while paused && h.handled != h.generation && !h.shutdown {
        h = shared
            .house_idle_cv
            .wait(h)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

fn house_loop<P: Program>(dir: FileDir, shared: Arc<SharedState<P>>, options: Options) {
    let mut id_cache = IdFileCache::default();
    loop {
        let generation = {
            let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if h.shutdown {
                    return;
                }
                if h.paused {
                    shared.house_idle_cv.notify_all();
                    h = shared
                        .house_cv
                        .wait(h)
                        .unwrap_or_else(PoisonError::into_inner);
                    continue;
                }
                if h.handled < h.generation {
                    break h.generation;
                }
                shared.house_idle_cv.notify_all();
                h = shared
                    .house_cv
                    .wait(h)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };

        let _ = store::ensure_spare(&dir, options.log_size);
        if let Ok(Some(mut slicer)) = Slicer::<P>::start(
            &dir,
            generation,
            options.snapshots,
            false,
            Faults::default(),
        ) {
            loop {
                let pub_g = shared.published.read().expect("published poisoned");
                let done = slicer.step(pub_g.state(), pub_g.seq());
                drop(pub_g);
                if done {
                    break;
                }
            }
            let times = Times {
                now_ms: shared.now_ms.load(Ordering::Acquire),
                horizon: shared.horizon.load(Ordering::Acquire),
            };
            let _ = slicer.finish_with_cache(&dir, &options.limits, times, Some(&mut id_cache));
        }
        let _ = store::prune(&dir, Faults::default(), &mut |kept_from| {
            shared.kept_from.fetch_max(kept_from, Ordering::SeqCst);
        });

        let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
        h.handled = h.handled.max(generation);
        shared.house_idle_cv.notify_all();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
