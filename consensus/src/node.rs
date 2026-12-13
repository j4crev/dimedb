//! Live multi-threaded [`ConsensusNode<P>`] combining Raft consensus, TCP
//! transport, warm in-memory `dimedb` state + `Ids`, instant `Follower <-> Leader`
//! role transitions, background housekeeping on every node, linearizable
//! `ReadIndex` reads, `InstallSnapshot`, and cluster-wide Wasm rule hot-swap.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::{DirBuilder, File, OpenOptions};
use std::future::Future;
use std::io::{self, Write as _};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dimedb::ShipBatch;
use dimedb::core::{AtomicPublisher, Checker, Faults, Outcome, Writer, key_time};
use dimedb::disk::{Dir, FileDir};
use dimedb::engine::{Lookup, LookupError, Options};
use dimedb::log::{self, OpenError};
use dimedb::program::Program;
use dimedb::store::{self, IdFileCache, Ids, Recorded, Slicer, Store, Times};
use dimedb::wire::Reader;

use crate::raft::{Message, RaftConfig, RaftCore, Ready, Role};
use crate::raft_log::{NodeId, RaftPayload};
use crate::snapshot;
use crate::transport::{TcpTransport, TransportConfig};

const MAX_INBOUND_QUEUE: usize = 512;
const MAX_CLIENT_QUEUE: usize = 4096;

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
pub type RuleCompiler<P> = Arc<dyn Fn(&[u8]) -> Result<Checker<P>, String> + Send + Sync>;

/// Callback invoked on every node when a [`RaftPayload::AppBlob`] entry commits at `raft_index`.
pub type AppBlobHandler = Arc<dyn Fn(u64, &[u8]) + Send + Sync>;

/// Callback invoked on the leader at snapshot time to export a companion
/// state-machine snapshot (e.g. a `rodedb` CoW snapshot in Single-Cluster Mode).
pub type AppSnapshotExporter = Arc<dyn Fn() -> Result<Vec<u8>, String> + Send + Sync>;

/// Callback invoked on a lagging follower during Raft `InstallSnapshot` to
/// atomically install the companion state-machine snapshot before advancing Raft state.
pub type AppSnapshotInstaller = Arc<dyn Fn(&[u8]) -> Result<(), String> + Send + Sync>;

/// Callback invoked on a follower immediately after a Raft `InstallSnapshot`
/// finishes replacing local `dimedb` state at `new_seq` (e.g. so hosts can
/// invalidate derived caches).
pub type SnapshotInstalledHandler = Arc<dyn Fn(u64) + Send + Sync>;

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
    /// Encrypt inter-node Raft TCP traffic with X25519 + PSK + ChaCha20-Poly1305
    /// whenever `auth_token` is set. Default: `true`.
    pub encrypt_transport: bool,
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
    /// Optional handler invoked atomically on every node when a `RaftPayload::AppBlob` commits.
    pub on_app_blob: Option<AppBlobHandler>,
    /// Optional callback exporting companion application state (e.g. `rodedb`) into `InstallSnapshot`.
    pub on_export_app_snapshot: Option<AppSnapshotExporter>,
    /// Optional callback installing companion application state (e.g. `rodedb`) on `InstallSnapshot`.
    pub on_install_app_snapshot: Option<AppSnapshotInstaller>,
    /// Optional callback invoked after `InstallSnapshot` replaces local `dimedb` state.
    pub on_snapshot_installed: Option<SnapshotInstalledHandler>,
    /// Optional initial checker (e.g. initial Wasm rules) to install on startup
    /// if no persisted `raft/rules.wasm` exists yet.
    pub initial_rules_wasm: Option<Vec<u8>>,
    /// Optional per-thread schema scope for dynamic engines (`DynamicClusterNode`).
    #[doc(hidden)]
    pub scope: Option<store::ScopeEnter>,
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
            encrypt_transport: true,
            tick_interval: Duration::from_millis(20),
            election_timeout_ticks: 15,
            heartbeat_interval_ticks: 3,
            compact_threshold: 1024,
            options: Options::default(),
            rule_compiler: None,
            on_app_blob: None,
            on_export_app_snapshot: None,
            on_install_app_snapshot: None,
            on_snapshot_installed: None,
            initial_rules_wasm: None,
            scope: None,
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

enum ClientReq<P: Program> {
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
    ProposeAppBlob {
        bytes: Vec<u8>,
        reply: ReplyTarget<Result<u64, CallError>>,
    },
    ProposeMultiCommit {
        request_id: u128,
        command: P::Command,
        app_blob: Vec<u8>,
        reply: MultiCommitReply<P::Reply>,
    },
}

type MultiCommitReply<R> = ReplyTarget<Result<(u64, Outcome<R>), CallError>>;

enum ControlEvent {
    TransferLeadership {
        target: Option<NodeId>,
    },
    SnapshotBuilt {
        last_included_index: u64,
        last_included_term: u64,
        last_included_seq: u64,
        result: io::Result<Vec<u8>>,
    },
    Wake,
    Shutdown,
}

enum NextEvent<P: Program> {
    Control(ControlEvent),
    Inbound(Message),
    Client(ClientReq<P>),
}

struct Queues<P: Program> {
    closed: bool,
    control: VecDeque<ControlEvent>,
    inbound: VecDeque<Message>,
    client: VecDeque<ClientReq<P>>,
}

struct EventQueue<P: Program> {
    inner: Mutex<Queues<P>>,
    wake_cv: Condvar,
    space_cv: Condvar,
}

impl<P: Program> EventQueue<P> {
    fn new() -> Arc<Self> {
        Arc::new(EventQueue {
            inner: Mutex::new(Queues {
                closed: false,
                control: VecDeque::new(),
                inbound: VecDeque::new(),
                client: VecDeque::new(),
            }),
            wake_cv: Condvar::new(),
            space_cv: Condvar::new(),
        })
    }

    fn push_inbound(&self, msg: Message) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.closed || g.inbound.len() >= MAX_INBOUND_QUEUE {
            // Bounded: Raft safely retries dropped RPCs on the next tick/heartbeat.
            return;
        }
        g.inbound.push_back(msg);
        drop(g);
        self.wake_cv.notify_one();
    }

    fn push_control(&self, ev: ControlEvent) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(ev, ControlEvent::Shutdown) {
            g.closed = true;
            g.control.push_front(ev);
            drop(g);
            self.wake_cv.notify_all();
            self.space_cv.notify_all();
            return;
        }
        if g.closed {
            return;
        }
        g.control.push_back(ev);
        drop(g);
        self.wake_cv.notify_one();
    }

    fn push_client_blocking(&self, req: ClientReq<P>) -> Result<(), ClientReq<P>> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        while !g.closed && g.client.len() >= MAX_CLIENT_QUEUE {
            g = self
                .space_cv
                .wait(g)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if g.closed {
            return Err(req);
        }
        g.client.push_back(req);
        drop(g);
        self.wake_cv.notify_one();
        Ok(())
    }

    fn try_push_client(&self, req: ClientReq<P>) -> Result<(), ClientReq<P>> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.closed || g.client.len() >= MAX_CLIENT_QUEUE {
            return Err(req);
        }
        g.client.push_back(req);
        drop(g);
        self.wake_cv.notify_one();
        Ok(())
    }

    fn pop_next(&self, wait: Duration, poll_only: bool) -> Option<NextEvent<P>> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(c) = g.control.pop_front() {
                return Some(NextEvent::Control(c));
            }
            // Prioritize inbound Raft RPCs over client requests so heartbeats and
            // elections are never starved by heavy client traffic.
            if let Some(m) = g.inbound.pop_front() {
                return Some(NextEvent::Inbound(m));
            }
            if let Some(req) = g.client.pop_front() {
                self.space_cv.notify_one();
                return Some(NextEvent::Client(req));
            }
            if g.closed || poll_only || wait.is_zero() {
                return None;
            }
            let (next_g, res) = self
                .wake_cv
                .wait_timeout(g, wait)
                .unwrap_or_else(PoisonError::into_inner);
            g = next_g;
            if res.timed_out() {
                return None;
            }
        }
    }

    /// Drains up to `limit` additional `Propose` requests currently at the front
    /// of the client queue for group-commit without overtaking `ReadIndex`,
    /// `Lookup`, or `SwapRules` barriers.
    fn drain_batch_proposes(
        &self,
        out: &mut Vec<(
            u128,
            P::Command,
            ReplyTarget<Result<Outcome<P::Reply>, CallError>>,
        )>,
        limit: usize,
    ) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut popped = 0usize;
        while out.len() < limit {
            let is_propose = matches!(g.client.front(), Some(ClientReq::Propose { .. }));
            if !is_propose {
                break;
            }
            if let Some(ClientReq::Propose {
                request_id,
                command,
                reply,
            }) = g.client.pop_front()
            {
                out.push((request_id, command, reply));
                popped += 1;
            }
        }
        drop(g);
        if popped > 0 {
            self.space_cv.notify_all();
        }
    }

    fn close_and_fail_all(&self, leader: Option<NodeId>) {
        let (clients, _) = {
            let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            g.closed = true;
            let clients: Vec<_> = g.client.drain(..).collect();
            let inbound: Vec<_> = g.inbound.drain(..).collect();
            (clients, inbound)
        };
        self.wake_cv.notify_all();
        self.space_cv.notify_all();
        for req in clients {
            match req {
                ClientReq::Propose { reply, .. } => reply.send(Err(CallError::Stopped)),
                ClientReq::Lookup { reply, .. } => reply.send(Err(LookupError::Stopped)),
                ClientReq::ReadIndex { reply } => {
                    let _ = leader;
                    reply.send(Err(CallError::Stopped));
                }
                ClientReq::SwapRules { reply, .. } => reply.send(Err(CallError::Stopped)),
                ClientReq::ProposeAppBlob { reply, .. } => reply.send(Err(CallError::Stopped)),
                ClientReq::ProposeMultiCommit { reply, .. } => reply.send(Err(CallError::Stopped)),
            }
        }
    }
}

struct HouseState {
    generation: u64,
    handled: Option<u64>,
    building: bool,
    paused: bool,
    shutdown: bool,
}

struct LookupJob<P: Program> {
    request_id: u128,
    reply: ReplyTarget<Result<Lookup<P::Reply>, LookupError>>,
}

struct LookupPool<P: Program> {
    max_workers: usize,
    max_queue: usize,
    workers: usize,
    idle_workers: usize,
    closed: bool,
    queue: VecDeque<LookupJob<P>>,
}

struct SharedState<P: Program> {
    node_id: NodeId,
    dir_path: PathBuf,
    file_dir: FileDir,
    published: AtomicPublisher<P>,
    applied_seq: AtomicU64,
    role: AtomicU64,      // 0 = Follower, 1 = Candidate, 2 = Leader
    leader_id: AtomicU64, // 0 = None
    stopped: AtomicBool,
    full: AtomicBool,
    slice_bytes: AtomicU64,
    kept_from: AtomicU64,
    now_ms: AtomicU64,
    horizon: AtomicU64,
    durable_horizon: AtomicU64,
    house: Mutex<HouseState>,
    house_cv: Condvar,
    house_idle_cv: Condvar,
    lookup_pool: Mutex<LookupPool<P>>,
    lookup_cv: Condvar,
    events: Arc<EventQueue<P>>,
    scope: Option<store::ScopeEnter>,
    feed_subs: Mutex<Vec<mpsc::SyncSender<Arc<ShipBatch>>>>,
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

    fn handled_generation(&self) -> u64 {
        self.house
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .handled
            .unwrap_or(0)
    }
}

fn create_dir_private(path: &Path) -> io::Result<()> {
    if path.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
        }
        return Ok(());
    }
    let mut b = DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    b.mode(0o700);
    b.create(path)
}

fn write_rules_wasm_durable(raft_dir_path: &Path, wasm_bytes: &[u8]) -> io::Result<()> {
    let tmp = raft_dir_path.join("rules.wasm.tmp");
    let dest = raft_dir_path.join("rules.wasm");
    if tmp.exists() {
        let _ = std::fs::remove_file(&tmp);
    }
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut f = opts.open(&tmp)?;
    if !wasm_bytes.is_empty() {
        f.write_all(wasm_bytes)?;
    }
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, &dest)?;
    File::open(raft_dir_path)?.sync_all()
}

fn compute_disk_full<D: Dir>(
    dir: &D,
    options: &Options,
    last_slice_bytes: u64,
) -> io::Result<bool> {
    let Some(limit) = options.disk_limit else {
        return Ok(false);
    };
    let used = store::disk_use(dir)?;
    let headroom = options
        .log_size
        .saturating_add(last_slice_bytes.saturating_mul(2));
    Ok(used.saturating_add(headroom) > limit)
}

/// Live consensus-replicated dimeDB node with automatic RPO=0 failover.
pub struct ConsensusNode<P: Program> {
    shared: Arc<SharedState<P>>,
    transport: Option<TcpTransport>,
    raft_thread: Option<JoinHandle<()>>,
    house_thread: Option<JoinHandle<()>>,
}

impl<P: Program> ConsensusNode<P> {
    /// Opens or creates a consensus-replicated dimeDB node in `dir`.
    pub fn open(dir: &Path, cfg: ClusterConfig<P>) -> Result<Self, OpenError> {
        let _open_scope = cfg.scope.as_ref().map(|f| f());
        create_dir_private(dir)?;
        let raft_dir_path = dir.join("raft");
        create_dir_private(&raft_dir_path)?;

        let file_dir = FileDir::open(dir)?;
        let cs = store::open_for_consensus::<P, FileDir>(
            file_dir.clone(),
            cfg.options.log_size,
            cfg.options.limits.retry_window_ms,
        )?;
        let initial_gen = cs.store.generation();
        let initial_kept = cs.store.kept_from();
        let initial_horizon = cs.ids.horizon();
        let initial_full = compute_disk_full(&file_dir, &cfg.options, 0)?;
        let publisher = AtomicPublisher::from_state(cs.state, cs.seq);

        let raft_dir = FileDir::open(&raft_dir_path)?;
        let mut peer_ids: Vec<NodeId> = cfg.peers.keys().copied().collect();
        peer_ids.sort_unstable();
        let mut raft_cfg = RaftConfig::new(cfg.node_id, peer_ids);
        raft_cfg.election_timeout_ticks = cfg.election_timeout_ticks;
        raft_cfg.heartbeat_interval_ticks = cfg.heartbeat_interval_ticks;
        let seed = cfg.node_id.wrapping_mul(0x517c_c1b7_2722_0a95) ^ now_ms();
        let raft = RaftCore::open(raft_dir, raft_cfg, seed)?;

        let events = EventQueue::new();
        let max_lookup_queue = cfg.options.limits.max_waiters.max(64);
        let shared = Arc::new(SharedState {
            node_id: cfg.node_id,
            dir_path: dir.to_path_buf(),
            file_dir: file_dir.clone(),
            published: publisher,
            applied_seq: AtomicU64::new(cs.seq),
            role: AtomicU64::new(0),
            leader_id: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            full: AtomicBool::new(initial_full),
            slice_bytes: AtomicU64::new(0),
            kept_from: AtomicU64::new(initial_kept),
            now_ms: AtomicU64::new(cs.now_ms),
            horizon: AtomicU64::new(initial_horizon),
            durable_horizon: AtomicU64::new(initial_horizon),
            house: Mutex::new(HouseState {
                generation: initial_gen,
                handled: None,
                building: false,
                paused: false,
                shutdown: false,
            }),
            house_cv: Condvar::new(),
            house_idle_cv: Condvar::new(),
            lookup_pool: Mutex::new(LookupPool {
                max_workers: cfg.options.max_concurrent_lookups.max(1),
                max_queue: max_lookup_queue,
                workers: 0,
                idle_workers: 0,
                closed: false,
                queue: VecDeque::new(),
            }),
            lookup_cv: Condvar::new(),
            events: events.clone(),
            scope: cfg.scope.clone(),
            feed_subs: Mutex::new(Vec::new()),
        });

        // Start TCP transport delivering inbound Raft RPCs into the bounded inbound queue.
        let mut tcfg = TransportConfig::new(&cfg.listen_addr, cfg.peers.clone());
        tcfg.auth_token = cfg.auth_token.clone();
        tcfg.encrypt_transport = cfg.encrypt_transport;
        let events_in = events.clone();
        let transport = TcpTransport::start(
            tcfg,
            Arc::new(move |msg| {
                events_in.push_inbound(msg);
            }),
        )?;

        // Load persisted Wasm rules if present, otherwise initial_rules_wasm.
        let rules_file = raft_dir_path.join("rules.wasm");
        let active_wasm = if rules_file.exists() {
            Some(std::fs::read(&rules_file)?)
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
            let on_app_blob = cfg.on_app_blob.clone();
            let on_export_app_snapshot = cfg.on_export_app_snapshot.clone();
            let on_install_app_snapshot = cfg.on_install_app_snapshot.clone();
            let on_snapshot_installed = cfg.on_snapshot_installed.clone();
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
                        on_app_blob,
                        on_export_app_snapshot,
                        on_install_app_snapshot,
                        on_snapshot_installed,
                        raft_dir_path,
                        options,
                        tick_interval,
                        compact_threshold,
                        shared,
                        outbound,
                    );
                })?
        };

        Ok(ConsensusNode {
            shared,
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
        self.shared
            .events
            .push_client_blocking(ClientReq::Propose {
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
            .shared
            .events
            .try_push_client(ClientReq::Propose {
                request_id,
                command,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            // Fall back to blocking bounded enqueue only if not stopped; if stopped, resolve Err.
            if self.is_stopped() {
                slot.resolve(Err(CallError::Stopped));
            } else {
                slot.resolve(Ok(Outcome::Unknown));
            }
        }
        ConsensusPending(slot)
    }

    /// Reads the locally committed `Publisher` state without network coordination (lock-free).
    pub fn read_local<R>(&self, f: impl FnOnce(&P::State) -> R) -> R {
        let guard = self.shared.published.load();
        f(&guard.state)
    }

    /// Captures a wait-free immutable point-in-time snapshot of the locally
    /// committed state (for node-local Copy-on-Write branching).
    pub fn snapshot_local(&self) -> Arc<dimedb::core::Snapshot<P>> {
        self.shared.published.snapshot()
    }

    /// Subscribes to live committed WAL batches as this node applies them
    /// (fires on BOTH leaders and followers in strict Raft commit order).
    pub fn subscribe(&self) -> dimedb::feed::FeedSubscription<P> {
        let (tx, sub) = dimedb::feed::FeedSubscription::channel();
        let mut subs = self
            .shared
            .feed_subs
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        subs.push(tx);
        sub
    }

    /// Subscribes to the committed change feed starting at `from_seq`,
    /// backfilling any committed events still in local log files before
    /// streaming live events.
    pub fn subscribe_from(
        &self,
        from_seq: u64,
    ) -> Result<dimedb::feed::FeedSubscription<P>, OpenError> {
        let sub = self.subscribe();
        let _g = self.shared.scope.as_ref().map(|f| f());
        let backlog = dimedb::feed::read_feed::<P, FileDir>(&self.shared.file_dir, from_seq)?;
        Ok(sub.with_backlog(backlog))
    }

    /// Linearizable read via Raft `ReadIndex` on the leader.
    pub fn read<R>(&self, f: impl FnOnce(&P::State) -> R) -> Result<R, CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.shared
            .events
            .push_client_blocking(ClientReq::ReadIndex {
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
            .shared
            .events
            .try_push_client(ClientReq::ReadIndex {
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
        self.shared
            .events
            .push_client_blocking(ClientReq::Lookup {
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
            .shared
            .events
            .try_push_client(ClientReq::Lookup {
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
        self.shared
            .events
            .push_client_blocking(ClientReq::SwapRules {
                wasm_bytes,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)?
    }

    /// Async version of [`ConsensusNode::swap_rules`].
    pub fn swap_rules_async(&self, wasm_bytes: Vec<u8>) -> ConsensusPending<Result<(), CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .shared
            .events
            .try_push_client(ClientReq::SwapRules {
                wasm_bytes,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(CallError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Replicates a generic application blob across the cluster atomically via Raft,
    /// returning the committed Raft log index.
    pub fn propose_app_blob(&self, bytes: Vec<u8>) -> Result<u64, CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.shared
            .events
            .push_client_blocking(ClientReq::ProposeAppBlob {
                bytes,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)?
    }

    /// Async counterpart to [`Self::propose_app_blob`].
    pub fn propose_app_blob_async(
        &self,
        bytes: Vec<u8>,
    ) -> ConsensusPending<Result<u64, CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .shared
            .events
            .try_push_client(ClientReq::ProposeAppBlob {
                bytes,
                reply: ReplyTarget::Async(slot.clone()),
            })
            .is_err()
        {
            slot.resolve(Err(CallError::Stopped));
        }
        ConsensusPending(slot)
    }

    /// Single-Cluster Mode atomic multi-engine commit: judges `(request_id, command)`
    /// against `dimedb` and, if accepted, commits BOTH the `dimedb` batch AND `app_blob`
    /// (e.g. a `rodedb` `ReplicationFrame`) inside a single `RaftPayload::MultiCommit` entry.
    pub fn propose_multi_commit(
        &self,
        request_id: u128,
        command: P::Command,
        app_blob: Vec<u8>,
    ) -> Result<(u64, Outcome<P::Reply>), CallError> {
        if self.is_stopped() {
            return Err(CallError::Stopped);
        }
        let (tx, rx) = mpsc::channel();
        self.shared
            .events
            .push_client_blocking(ClientReq::ProposeMultiCommit {
                request_id,
                command,
                app_blob,
                reply: ReplyTarget::Sync(tx),
            })
            .map_err(|_| CallError::Stopped)?;
        rx.recv().map_err(|_| CallError::Stopped)?
    }

    /// Async counterpart to [`Self::propose_multi_commit`].
    pub fn propose_multi_commit_async(
        &self,
        request_id: u128,
        command: P::Command,
        app_blob: Vec<u8>,
    ) -> ConsensusPending<Result<(u64, Outcome<P::Reply>), CallError>> {
        let slot = Slot::new();
        if self.is_stopped() {
            slot.resolve(Err(CallError::Stopped));
        } else if self
            .shared
            .events
            .try_push_client(ClientReq::ProposeMultiCommit {
                request_id,
                command,
                app_blob,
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
        self.shared
            .events
            .push_control(ControlEvent::TransferLeadership { target });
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
        self.shared.events.push_control(ControlEvent::Shutdown);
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
        close_lookup_pool(&self.shared);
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
    AppBlob {
        reply: ReplyTarget<Result<u64, CallError>>,
    },
    MultiCommit {
        outcome: Outcome<P::Reply>,
        reply: MultiCommitReply<P::Reply>,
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

struct HousePauseGuard<'a, P: Program>(&'a SharedState<P>);

impl<P: Program> Drop for HousePauseGuard<'_, P> {
    fn drop(&mut self) {
        pause_housekeeper(self.0, false);
    }
}

fn dispatch_expired_lookup<P: Program>(
    shared: &Arc<SharedState<P>>,
    request_id: u128,
    outcome: Outcome<P::Reply>,
    reply: ReplyTarget<Result<Lookup<P::Reply>, LookupError>>,
) {
    match outcome {
        Outcome::Done(r) => {
            reply.send(Ok(Lookup::Done(r)));
            return;
        }
        Outcome::KeyExpired => {}
        _ => {
            reply.send(Err(LookupError::Stopped));
            return;
        }
    }

    let mut pool = shared
        .lookup_pool
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if pool.closed || pool.queue.len() >= pool.max_queue {
        drop(pool);
        reply.send(Err(LookupError::Stopped));
        return;
    }
    pool.queue.push_back(LookupJob { request_id, reply });
    if pool.idle_workers == 0 && pool.workers < pool.max_workers {
        pool.workers += 1;
        let shared_w = shared.clone();
        if thread::Builder::new()
            .name(format!("dimedb-clookup-{}", shared.node_id))
            .spawn(move || lookup_worker_loop(shared_w))
            .is_err()
        {
            pool.workers -= 1;
            if pool.workers == 0 {
                if let Some(job) = pool.queue.pop_back() {
                    drop(pool);
                    job.reply.send(Err(LookupError::Stopped));
                    return;
                }
            }
        }
    }
    drop(pool);
    shared.lookup_cv.notify_one();
}

struct LookupWorkerGuard<P: Program>(Arc<SharedState<P>>);

impl<P: Program> Drop for LookupWorkerGuard<P> {
    fn drop(&mut self) {
        let mut pool = self
            .0
            .lookup_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pool.workers = pool.workers.saturating_sub(1);
    }
}

fn lookup_worker_loop<P: Program>(shared: Arc<SharedState<P>>) {
    let _scope = shared.scope.as_ref().map(|f| f());
    let _guard = LookupWorkerGuard(shared.clone());
    loop {
        let job = {
            let mut pool = shared
                .lookup_pool
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = pool.queue.pop_front() {
                    break job;
                }
                if pool.closed {
                    return;
                }
                pool.idle_workers += 1;
                let (next_pool, wait) = shared
                    .lookup_cv
                    .wait_timeout(pool, Duration::from_secs(5))
                    .unwrap_or_else(PoisonError::into_inner);
                pool = next_pool;
                pool.idle_workers = pool.idle_workers.saturating_sub(1);
                if wait.timed_out() && pool.queue.is_empty() {
                    return;
                }
            }
        };
        let ans = conclude_expired_lookup::<P>(&shared, job.request_id);
        job.reply.send(ans);
    }
}

fn close_lookup_pool<P: Program>(shared: &SharedState<P>) {
    let drained: Vec<_> = {
        let mut pool = shared
            .lookup_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pool.closed = true;
        pool.queue.drain(..).collect()
    };
    shared.lookup_cv.notify_all();
    for job in drained {
        job.reply.send(Err(LookupError::Stopped));
    }
}

struct RaftLoopExitGuard<'a, P: Program> {
    shared: &'a SharedState<P>,
    leader_id: Option<NodeId>,
    pending_proposals: &'a mut HashMap<u64, PendingProposal<P>>,
    pending_reads: &'a mut HashMap<u64, ReplyTarget<Result<(), CallError>>>,
    deferred_proposes: &'a mut Vec<(
        u128,
        P::Command,
        ReplyTarget<Result<Outcome<P::Reply>, CallError>>,
    )>,
}

impl<P: Program> Drop for RaftLoopExitGuard<'_, P> {
    fn drop(&mut self) {
        self.shared.stopped.store(true, Ordering::Release);
        self.shared
            .feed_subs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.shared.events.close_and_fail_all(self.leader_id);
        for (_, pending) in self.pending_proposals.drain() {
            match pending {
                PendingProposal::Batch { waiters, lookups } => {
                    for (target, _) in waiters {
                        target.send(Ok(Outcome::Unknown));
                    }
                    for (_, target, _) in lookups {
                        target.send(Err(LookupError::Stopped));
                    }
                }
                PendingProposal::RuleSwap { reply } => reply.send(Err(CallError::Stopped)),
                PendingProposal::AppBlob { reply } => reply.send(Err(CallError::Stopped)),
                PendingProposal::MultiCommit { reply, .. } => reply.send(Err(CallError::Stopped)),
            }
        }
        for (_, reply) in self.pending_reads.drain() {
            reply.send(Err(CallError::Stopped));
        }
        for (_, _, reply) in self.deferred_proposes.drain(..) {
            reply.send(Err(CallError::Stopped));
        }
    }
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
    on_app_blob: Option<AppBlobHandler>,
    on_export_app_snapshot: Option<AppSnapshotExporter>,
    on_install_app_snapshot: Option<AppSnapshotInstaller>,
    on_snapshot_installed: Option<SnapshotInstalledHandler>,
    raft_dir_path: PathBuf,
    options: Options,
    tick_interval: Duration,
    compact_threshold: u64,
    shared: Arc<SharedState<P>>,
    outbound: Outbound,
) {
    let _scope = shared.scope.as_ref().map(|f| f());
    let mut writer: Option<Writer<P, usize>> = None;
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
    let mut snapshot_building = false;
    let mut pending_snap_peers: Vec<NodeId> = Vec::new();
    let mut last_tick = std::time::Instant::now();

    let house_overloaded = |store: &Store<FileDir>| -> bool {
        options.max_pending_logs.is_some_and(|limit| {
            store
                .generation()
                .saturating_sub(shared.handled_generation())
                > limit
        })
    };

    #[allow(clippy::too_many_arguments)]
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
                         snapshot_building: &mut bool,
                         pending_snap_peers: &mut Vec<NodeId>,
                         pending_proposals: &mut HashMap<u64, PendingProposal<P>>,
                         pending_reads: &mut HashMap<u64, ReplyTarget<Result<(), CallError>>>|
     -> bool {
        // 1. Send outbound RPCs first.
        for (peer, msg) in ready.messages {
            outbound.send(peer, msg);
        }

        // 2. Handle snapshot installation (follower caught up via InstallSnapshot).
        if let Some(snap) = ready.install_snapshot {
            // Never overwrite a local store that already applied further committed state!
            if snap.last_included_seq < *applied_seq {
                if let Ok(fin) = raft.finish_install_snapshot(&snap, false) {
                    for (dst, msg) in fin.messages {
                        outbound.send(dst, msg);
                    }
                }
            } else {
                *writer = None;
                pause_housekeeper(&shared, true);
                let _pause_guard = HousePauseGuard(&shared);

                let unpacked = snapshot::unpack_into_dir_with_extras(&snap.data, &shared.dir_path);
                let (unpacked_wasm, unpacked_app_snap) = match unpacked {
                    Ok(pair) => pair,
                    Err(e) => {
                        eprintln!("dimedb-consensus: failed to unpack snapshot: {e}");
                        if let Ok(fin) = raft.finish_install_snapshot(&snap, false) {
                            for (dst, msg) in fin.messages {
                                outbound.send(dst, msg);
                            }
                        }
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                };
                if let (Some(app_snap), Some(installer)) = (
                    unpacked_app_snap.as_deref(),
                    on_install_app_snapshot.as_ref(),
                ) && let Err(e) = installer(app_snap)
                {
                    eprintln!("dimedb-consensus: failed to install companion app snapshot: {e}");
                    if let Ok(fin) = raft.finish_install_snapshot(&snap, false) {
                        for (dst, msg) in fin.messages {
                            outbound.send(dst, msg);
                        }
                    }
                    shared.stopped.store(true, Ordering::Release);
                    return false;
                }
                let new_seq = match store::open_for_consensus::<P, FileDir>(
                    shared.file_dir.clone(),
                    options.log_size,
                    options.limits.retry_window_ms,
                ) {
                    Ok(cs) => {
                        let seq = cs.seq;
                        *store = cs.store;
                        *ids = cs.ids;
                        *applied_seq = seq;
                        *now_ms_floor = cs.now_ms;
                        *active_wasm = unpacked_wasm;
                        *last_applied_index = snap.last_included_index;
                        *last_applied_term = snap.last_included_term;
                        *last_compacted_index = snap.last_included_index;
                        shared.published.publish_snapshot(cs.state, seq);
                        shared.now_ms.store(cs.now_ms, Ordering::Release);
                        shared.horizon.store(ids.horizon(), Ordering::Release);
                        shared
                            .durable_horizon
                            .store(ids.horizon(), Ordering::Release);
                        shared.kept_from.store(store.kept_from(), Ordering::Release);
                        if let Ok(full) = compute_disk_full(
                            &shared.file_dir,
                            &options,
                            shared.slice_bytes.load(Ordering::Relaxed),
                        ) {
                            shared.full.store(full, Ordering::Release);
                        }
                        {
                            let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
                            h.generation = store.generation();
                            h.handled = Some(store.generation());
                        }
                        seq
                    }
                    Err(e) => {
                        eprintln!("dimedb-consensus: failed to reopen after snapshot: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                };
                drop(_pause_guard);

                // Only persist `reset_to_snapshot` in RaftStorage, ack leader,
                // and expose `applied_seq` AFTER `dimedb` snapshot is durably
                // installed and Raft state is finalized!
                match raft.finish_install_snapshot(&snap, true) {
                    Ok(fin) => {
                        for (dst, msg) in fin.messages {
                            outbound.send(dst, msg);
                        }
                        shared.applied_seq.store(new_seq, Ordering::Release);
                        if let Some(cb) = on_snapshot_installed.as_ref() {
                            cb(new_seq);
                        }
                    }
                    Err(e) => {
                        eprintln!("dimedb-consensus: failed to finalize snapshot state: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                }
            }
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
                    if let Some(w) = writer.as_mut() {
                        w.set_stored_ms(store.stored_ms());
                        w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                    }
                }
                RaftPayload::RuleSwap(wasm_bytes) => {
                    if let Err(e) = write_rules_wasm_durable(&raft_dir_path, &wasm_bytes) {
                        eprintln!("dimedb-consensus: failed to persist rules.wasm: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                    *active_wasm = Some(wasm_bytes.clone());
                    if let (Some(w), Some(compiler)) = (writer.as_mut(), rule_compiler.as_ref())
                        && let Ok(checker) = compiler(&wasm_bytes)
                    {
                        w.set_checker(Some(checker));
                    }
                }
                RaftPayload::AppBlob(bytes) => {
                    if let Some(handler) = on_app_blob.as_ref() {
                        handler(entry.index, &bytes);
                    }
                }
                RaftPayload::MultiCommit { batch, app_blob } => {
                    if let Err(e) = apply_committed_batch::<P>(
                        store,
                        ids,
                        applied_seq,
                        now_ms_floor,
                        &shared,
                        options.limits.retry_window_ms,
                        &batch,
                    ) {
                        eprintln!("dimedb-consensus: fatal error applying MultiCommit batch: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        return false;
                    }
                    if let Some(w) = writer.as_mut() {
                        w.set_stored_ms(store.stored_ms());
                        w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                    }
                    if !app_blob.is_empty()
                        && let Some(handler) = on_app_blob.as_ref()
                    {
                        handler(entry.index, &app_blob);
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
                            dispatch_expired_lookup(&shared, req_id, outcome, target);
                        }
                    }
                    PendingProposal::RuleSwap { reply } => {
                        reply.send(Ok(()));
                    }
                    PendingProposal::AppBlob { reply } => {
                        reply.send(Ok(entry.index));
                    }
                    PendingProposal::MultiCommit { outcome, reply } => {
                        reply.send(Ok((entry.index, outcome)));
                    }
                }
            }
        }

        // 4. Compact Raft log once enough committed entries are safely in dimedb.
        if *last_applied_index >= last_compacted_index.saturating_add(compact_threshold) {
            if let Err(e) = raft.compact_log(*last_applied_index, *applied_seq) {
                eprintln!("dimedb-consensus: failed to compact raft log: {e}");
                shared.stopped.store(true, Ordering::Release);
                return false;
            }
            *last_compacted_index = *last_applied_index;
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
                *writer = None;
                if !pending_snap_peers.is_empty() && !*snapshot_building {
                    pause_housekeeper(&shared, false);
                }
                pending_snap_peers.clear();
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
                        PendingProposal::AppBlob { reply } => {
                            reply.send(Err(CallError::NotLeader(new_leader)));
                        }
                        PendingProposal::MultiCommit { reply, .. } => {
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
            let state = shared.published.load().state.clone();
            let mut w = Writer::from_parts(
                state,
                ids.clone(),
                *applied_seq,
                *now_ms_floor,
                store.max_batch(),
                options.limits,
            );
            w.set_stored_ms(store.stored_ms());
            w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
            w.set_full(shared.full.load(Ordering::Acquire));
            if let (Some(wasm), Some(compiler)) = (active_wasm.as_ref(), rule_compiler.as_ref())
                && let Ok(checker) = compiler(wasm)
            {
                w.set_checker(Some(checker));
            }
            *writer = Some(w);
        }

        // 7. Offload InstallSnapshot bundle creation onto a background thread
        //    with housekeeper paused during `store::backup` so `raft_loop` never
        //    stalls heartbeats and `prune()` never races with `backup()`.
        for peer in ready.need_snapshot_for {
            if !pending_snap_peers.contains(&peer) {
                pending_snap_peers.push(peer);
            }
        }
        if !*snapshot_building
            && !pending_snap_peers.is_empty()
            && raft.role() == Role::Leader
            && try_pause_housekeeper(&shared)
        {
            match store.rotate(*applied_seq + 1) {
                Ok(()) => {
                    let up_to_gen = store.generation();
                    let snap_idx = *last_applied_index;
                    let snap_term = *last_applied_term;
                    let snap_seq = *applied_seq;
                    let wasm_copy = active_wasm.clone();
                    let app_snap_copy = match on_export_app_snapshot.as_ref() {
                        Some(exporter) => match exporter() {
                            Ok(bytes) => Some(bytes),
                            Err(e) => {
                                notify_housekeeper(&shared, up_to_gen);
                                pause_housekeeper(&shared, false);
                                eprintln!(
                                    "dimedb-consensus: failed to export companion app snapshot: {e}"
                                );
                                return true;
                            }
                        },
                        None => None,
                    };
                    let shared_bg = shared.clone();
                    if thread::Builder::new()
                        .name(format!("dimedb-raft-snap-{}", shared.node_id))
                        .spawn(move || {
                            let res = build_snapshot_bundle_bg(
                                &shared_bg,
                                up_to_gen,
                                wasm_copy.as_deref(),
                                app_snap_copy.as_deref(),
                            );
                            shared_bg.events.push_control(ControlEvent::SnapshotBuilt {
                                last_included_index: snap_idx,
                                last_included_term: snap_term,
                                last_included_seq: snap_seq,
                                result: res,
                            });
                        })
                        .is_ok()
                    {
                        *snapshot_building = true;
                    } else {
                        notify_housekeeper(&shared, up_to_gen);
                        pause_housekeeper(&shared, false);
                    }
                }
                Err(e) => {
                    pause_housekeeper(&shared, false);
                    eprintln!("dimedb-consensus: failed to rotate log for snapshot: {e}");
                    shared.stopped.store(true, Ordering::Release);
                    return false;
                }
            }
        }

        true
    };

    loop {
        if shared.stopped.load(Ordering::Acquire) {
            break;
        }

        // Drain any proposals buffered while waiting for the new leader's Noop,
        // full batch, or housekeeper backpressure.
        let can_drain_deferred = !deferred_proposes.is_empty()
            && (raft.role() != Role::Leader
                || raft.is_transferring()
                || (writer.is_some() && !house_overloaded(&store)));
        if can_drain_deferred {
            if raft.role() != Role::Leader || raft.is_transferring() {
                let lid = if raft.is_transferring() {
                    None
                } else {
                    raft.leader_id()
                };
                for (_, _, reply) in deferred_proposes.drain(..) {
                    reply.send(Err(CallError::NotLeader(lid)));
                }
            } else if let Some(w) = writer.as_mut() {
                w.set_stored_ms(store.stored_ms());
                w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                w.set_full(shared.full.load(Ordering::Acquire));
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
                                    &mut snapshot_building,
                                    &mut pending_snap_peers,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                ) {
                                    break;
                                }
                            }
                            Ok((None, _)) => {
                                // Reset speculative writer so rejected batch never leaves a seq gap!
                                writer = None;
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
                                break;
                            }
                        }
                    }
                }
            }
        }

        let poll_only =
            !deferred_proposes.is_empty() && writer.is_some() && !house_overloaded(&store);
        let elapsed = last_tick.elapsed();
        let wait = tick_interval.saturating_sub(elapsed);
        let ev = shared.events.pop_next(wait, poll_only);

        if let Some(ev) = ev {
            match ev {
                NextEvent::Control(ControlEvent::Shutdown) => break,
                NextEvent::Control(ControlEvent::Wake) => {
                    if !snapshot_building
                        && !pending_snap_peers.is_empty()
                        && raft.role() == Role::Leader
                        && !process_ready(
                            Ready::default(),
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
                            &mut snapshot_building,
                            &mut pending_snap_peers,
                            &mut pending_proposals,
                            &mut pending_reads,
                        )
                    {
                        break;
                    }
                }
                NextEvent::Control(ControlEvent::TransferLeadership { target }) => {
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
                        &mut snapshot_building,
                        &mut pending_snap_peers,
                        &mut pending_proposals,
                        &mut pending_reads,
                    ) {
                        break;
                    }
                }
                NextEvent::Control(ControlEvent::SnapshotBuilt {
                    last_included_index: snap_idx,
                    last_included_term: snap_term,
                    last_included_seq: snap_seq,
                    result,
                }) => {
                    snapshot_building = false;
                    let peers: Vec<NodeId> = pending_snap_peers.drain(..).collect();
                    match result {
                        Ok(bundle) if raft.role() == Role::Leader => {
                            for peer in peers {
                                let snap_ready = raft.send_snapshot(
                                    peer,
                                    snap_idx,
                                    snap_term,
                                    snap_seq,
                                    bundle.clone(),
                                );
                                for (dst, msg) in snap_ready.messages {
                                    outbound.send(dst, msg);
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            eprintln!("dimedb-consensus: snapshot build failed: {e}");
                        }
                    }
                }
                NextEvent::Inbound(msg) => match raft.step(msg) {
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
                            &mut snapshot_building,
                            &mut pending_snap_peers,
                            &mut pending_proposals,
                            &mut pending_reads,
                        ) {
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("dimedb-consensus: raft step error: {e}");
                        shared.stopped.store(true, Ordering::Release);
                        break;
                    }
                },
                NextEvent::Client(ClientReq::Propose {
                    request_id,
                    command,
                    reply,
                }) => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        let lid = if raft.is_transferring() {
                            None
                        } else {
                            raft.leader_id()
                        };
                        reply.send(Err(CallError::NotLeader(lid)));
                    } else if writer.is_none() || house_overloaded(&store) {
                        deferred_proposes.push((request_id, command, reply));
                        if house_overloaded(&store) {
                            notify_housekeeper(&shared, store.generation());
                        }
                    } else if let Some(w) = writer.as_mut() {
                        w.set_stored_ms(store.stored_ms());
                        w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                        w.set_full(shared.full.load(Ordering::Acquire));
                        let mut batch_replies: Vec<
                            Option<ReplyTarget<Result<Outcome<P::Reply>, CallError>>>,
                        > = Vec::new();
                        let mut queued = vec![(request_id, command, reply)];
                        shared.events.drain_batch_proposes(&mut queued, 1024);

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
                                            &mut snapshot_building,
                                            &mut pending_snap_peers,
                                            &mut pending_proposals,
                                            &mut pending_reads,
                                        ) {
                                            break;
                                        }
                                    }
                                    Ok((None, _)) => {
                                        writer = None;
                                        for (target, _) in waiters {
                                            target
                                                .send(Err(CallError::NotLeader(raft.leader_id())));
                                        }
                                    }
                                    Err(e) => {
                                        eprintln!("dimedb-consensus: propose error: {e}");
                                        for (target, _) in waiters {
                                            target.send(Ok(Outcome::Unknown));
                                        }
                                        shared.stopped.store(true, Ordering::Release);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                NextEvent::Client(ClientReq::Lookup { request_id, reply }) => {
                    if raft.role() == Role::Leader
                        && !raft.is_transferring()
                        && let Some(w) = writer.as_mut()
                    {
                        w.set_stored_ms(store.stored_ms());
                        w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                        w.set_full(shared.full.load(Ordering::Acquire));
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
                                            lookups: in_flight,
                                            ..
                                        }) = latest_pending_batch(&mut pending_proposals)
                                        {
                                            in_flight.push((request_id, reply, outcome));
                                        } else {
                                            dispatch_expired_lookup(
                                                &shared, request_id, outcome, reply,
                                            );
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
                                                    &mut snapshot_building,
                                                    &mut pending_snap_peers,
                                                    &mut pending_proposals,
                                                    &mut pending_reads,
                                                ) {
                                                    break;
                                                }
                                            }
                                            _ => {
                                                writer = None;
                                                reply.send(Err(LookupError::Stopped));
                                            }
                                        }
                                    }
                                }
                            }
                            Err(_) => reply.send(Err(LookupError::Stopped)),
                        }
                    } else {
                        // Follower (or transferring leader) local lookup against committed warm Ids + disk pool.
                        let durable_horizon = shared.durable_horizon.load(Ordering::Acquire);
                        if options.limits.retry_window_ms.is_some() {
                            ids.forget_before(durable_horizon);
                        }
                        if let Some(seen) = ids.get(request_id) {
                            reply.send(Ok(Lookup::Done(seen.reply.clone())));
                        } else {
                            let now = now_ms().max(now_ms_floor);
                            let expired = options.limits.retry_window_ms.is_some_and(|w| {
                                // Only report definitive `Never` on a follower when `stored_ms`
                                // or manifest `durable_horizon` guarantees expiry across restarts;
                                // otherwise `NotYet`.
                                let durable_oldest = store
                                    .stored_ms()
                                    .saturating_sub(w)
                                    .max(ids.horizon())
                                    .max(durable_horizon);
                                let _ = now;
                                key_time(request_id) < durable_oldest
                            });
                            if expired {
                                dispatch_expired_lookup(
                                    &shared,
                                    request_id,
                                    Outcome::KeyExpired,
                                    reply,
                                );
                            } else {
                                reply.send(Ok(Lookup::NotYet));
                            }
                        }
                    }
                }
                NextEvent::Client(ClientReq::ReadIndex { reply }) => {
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
                            &mut snapshot_building,
                            &mut pending_snap_peers,
                            &mut pending_proposals,
                            &mut pending_reads,
                        ) {
                            break;
                        }
                    }
                }
                NextEvent::Client(ClientReq::SwapRules { wasm_bytes, reply }) => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        let lid = if raft.is_transferring() {
                            None
                        } else {
                            raft.leader_id()
                        };
                        reply.send(Err(CallError::NotLeader(lid)));
                    } else if let Some(compiler) = rule_compiler.as_ref()
                        && let Err(e) = compiler(&wasm_bytes)
                    {
                        reply.send(Err(CallError::InvalidRules(e)));
                    } else {
                        match raft.propose(RaftPayload::RuleSwap(wasm_bytes)) {
                            Ok((Some(raft_idx), ready)) => {
                                pending_proposals
                                    .insert(raft_idx, PendingProposal::RuleSwap { reply });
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
                                    &mut snapshot_building,
                                    &mut pending_snap_peers,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                ) {
                                    break;
                                }
                            }
                            Ok((None, _)) => {
                                reply.send(Err(CallError::NotLeader(raft.leader_id())))
                            }
                            Err(_) => {
                                shared.stopped.store(true, Ordering::Release);
                                reply.send(Err(CallError::Stopped));
                                break;
                            }
                        }
                    }
                }
                NextEvent::Client(ClientReq::ProposeAppBlob { bytes, reply }) => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        let lid = if raft.is_transferring() {
                            None
                        } else {
                            raft.leader_id()
                        };
                        reply.send(Err(CallError::NotLeader(lid)));
                    } else {
                        match raft.propose(RaftPayload::AppBlob(bytes)) {
                            Ok((Some(raft_idx), ready)) => {
                                pending_proposals
                                    .insert(raft_idx, PendingProposal::AppBlob { reply });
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
                                    &mut snapshot_building,
                                    &mut pending_snap_peers,
                                    &mut pending_proposals,
                                    &mut pending_reads,
                                ) {
                                    break;
                                }
                            }
                            Ok((None, _)) => {
                                reply.send(Err(CallError::NotLeader(raft.leader_id())))
                            }
                            Err(_) => {
                                shared.stopped.store(true, Ordering::Release);
                                reply.send(Err(CallError::Stopped));
                                break;
                            }
                        }
                    }
                }
                NextEvent::Client(ClientReq::ProposeMultiCommit {
                    request_id,
                    command,
                    app_blob,
                    reply,
                }) => {
                    if raft.role() != Role::Leader || raft.is_transferring() {
                        let lid = if raft.is_transferring() {
                            None
                        } else {
                            raft.leader_id()
                        };
                        reply.send(Err(CallError::NotLeader(lid)));
                    } else if let Some(w) = writer.as_mut() {
                        w.set_stored_ms(store.stored_ms());
                        w.set_durable_horizon(shared.durable_horizon.load(Ordering::Acquire));
                        w.set_full(shared.full.load(Ordering::Acquire));
                        let now = now_ms();
                        match w.submit_with_flushed(0, request_id, &command, now, applied_seq) {
                            Ok(Some((_, outcome))) => {
                                // Immediate duplicate/rejected/expired outcome -> do NOT commit app_blob!
                                reply.send(Ok((0, outcome)));
                            }
                            Ok(None) => {
                                if let Some(batch) = w.take_batch() {
                                    let parts = batch.into_parts();
                                    let outcome = parts
                                        .waiters
                                        .into_iter()
                                        .next()
                                        .map(|(_, o)| o)
                                        .unwrap_or(Outcome::Unknown);
                                    let accepted = matches!(outcome, Outcome::Done(_));
                                    if !accepted && parts.count == 0 {
                                        reply.send(Ok((0, outcome)));
                                    } else {
                                        let ship = ShipBatch {
                                            first_seq: parts.first_seq,
                                            count: parts.count,
                                            time_ms: parts.time_ms.max(parts.refused_ms),
                                            payload: parts.payload,
                                        };
                                        let payload = if accepted {
                                            RaftPayload::MultiCommit {
                                                batch: ship,
                                                app_blob,
                                            }
                                        } else {
                                            RaftPayload::Batch(ship)
                                        };
                                        match raft.propose(payload) {
                                            Ok((Some(raft_idx), ready)) => {
                                                pending_proposals.insert(
                                                    raft_idx,
                                                    PendingProposal::MultiCommit { outcome, reply },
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
                                                    &mut snapshot_building,
                                                    &mut pending_snap_peers,
                                                    &mut pending_proposals,
                                                    &mut pending_reads,
                                                ) {
                                                    break;
                                                }
                                            }
                                            Ok((None, _)) => reply
                                                .send(Err(CallError::NotLeader(raft.leader_id()))),
                                            Err(_) => {
                                                shared.stopped.store(true, Ordering::Release);
                                                reply.send(Err(CallError::Stopped));
                                                break;
                                            }
                                        }
                                    }
                                } else {
                                    reply.send(Ok((0, Outcome::Unknown)));
                                }
                            }
                            Err(_) => {
                                reply.send(Err(CallError::NotLeader(raft.leader_id())));
                            }
                        }
                    } else {
                        reply.send(Err(CallError::NotLeader(raft.leader_id())));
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
                        &mut snapshot_building,
                        &mut pending_snap_peers,
                        &mut pending_proposals,
                        &mut pending_reads,
                    ) {
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("dimedb-consensus: raft tick error: {e}");
                    shared.stopped.store(true, Ordering::Release);
                    break;
                }
            }
        }
    }

    let _cleanup = RaftLoopExitGuard {
        shared: &shared,
        leader_id: raft.leader_id(),
        pending_proposals: &mut pending_proposals,
        pending_reads: &mut pending_reads,
        deferred_proposes: &mut deferred_proposes,
    };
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
            OpenError::Corrupt(format!("unreadable committed entry at seq {expected_seq}"))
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
        ids.demote_hot(*now_ms_floor, last_seq, 1);
    }
    for (req_id, rec) in decoded_ids {
        ids.insert(req_id, rec);
    }
    shared.published.publish(&changes, last_seq);
    {
        let mut subs = shared
            .feed_subs
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !subs.is_empty() {
            let arc_batch = Arc::new(batch.clone());
            subs.retain(|tx| tx.try_send(arc_batch.clone()).is_ok());
        }
    }
    *applied_seq = last_seq;
    shared.applied_seq.store(last_seq, Ordering::Release);
    shared.now_ms.store(*now_ms_floor, Ordering::Release);
    shared.horizon.store(ids.horizon(), Ordering::Release);
    notify_housekeeper(shared, store.generation());
    Ok(())
}

fn conclude_expired_lookup<P: Program>(
    shared: &SharedState<P>,
    request_id: u128,
) -> Result<Lookup<P::Reply>, LookupError> {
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

fn build_snapshot_bundle_bg<P: Program>(
    shared: &SharedState<P>,
    up_to_gen: u64,
    active_wasm: Option<&[u8]>,
    app_snapshot: Option<&[u8]>,
) -> io::Result<Vec<u8>> {
    let tmp_dir = shared.dir_path.join("raft").join("snap_export.tmp");
    let copy_res = {
        let _pause_guard = HousePauseGuard(shared);
        if tmp_dir.exists() {
            let _ = std::fs::remove_dir_all(&tmp_dir);
        }
        let dst = FileDir::open(&tmp_dir)?;
        let res = store::backup(&shared.file_dir, &dst, up_to_gen, Faults::default());
        drop(dst);
        notify_housekeeper(shared, up_to_gen);
        res
    };
    let packed = match copy_res {
        Ok(_) => snapshot::pack_dir_with_extras(&tmp_dir, active_wasm, app_snapshot),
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

fn try_pause_housekeeper<P: Program>(shared: &SharedState<P>) -> bool {
    let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
    h.paused = true;
    shared.house_cv.notify_all();
    !h.building
}

fn pause_housekeeper<P: Program>(shared: &SharedState<P>, paused: bool) {
    let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
    h.paused = paused;
    shared.house_cv.notify_all();
    while paused && h.building && !h.shutdown {
        h = shared
            .house_idle_cv
            .wait(h)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

fn house_chores<P: Program>(
    dir: &FileDir,
    shared: &SharedState<P>,
    options: &Options,
    generation: u64,
    refresh: bool,
    id_cache: &mut IdFileCache,
) -> Result<(), OpenError> {
    store::ensure_spare(dir, options.log_size)?;
    if let Some(mut slicer) = Slicer::<P>::start(
        dir,
        generation,
        options.snapshots,
        refresh,
        Faults::default(),
    )? {
        let snap = shared.published.snapshot();
        while !slicer.step(&snap.state, snap.seq) {}
        drop(snap);
        let now_live = now_ms().max(shared.now_ms.load(Ordering::Acquire));
        let horizon = match options.limits.retry_window_ms {
            Some(w) => shared
                .horizon
                .load(Ordering::Acquire)
                .max(now_live.saturating_sub(w)),
            None => shared.horizon.load(Ordering::Acquire),
        };
        let times = Times {
            now_ms: now_live,
            horizon,
        };
        let built = slicer.finish_with_cache(dir, &options.limits, times, Some(id_cache))?;
        if options.limits.retry_window_ms.is_some() {
            shared.durable_horizon.fetch_max(horizon, Ordering::Release);
        }
        shared.slice_bytes.store(built.bytes, Ordering::Relaxed);
    }
    store::prune(dir, Faults::default(), &mut |kept_from| {
        shared.kept_from.fetch_max(kept_from, Ordering::SeqCst);
    })?;

    let slice_bytes = shared.slice_bytes.load(Ordering::Relaxed);
    let full = compute_disk_full(dir, options, slice_bytes)?;
    shared.full.store(full, Ordering::Release);
    Ok(())
}

fn house_loop<P: Program>(dir: FileDir, shared: Arc<SharedState<P>>, options: Options) {
    let _scope = shared.scope.as_ref().map(|f| f());
    let mut id_cache = IdFileCache::default();
    loop {
        let (generation, refresh) = {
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
                if h.handled != Some(h.generation) {
                    h.building = true;
                    break (h.generation, false);
                }
                shared.house_idle_cv.notify_all();
                if !shared.full.load(Ordering::Acquire) {
                    h = shared
                        .house_cv
                        .wait(h)
                        .unwrap_or_else(PoisonError::into_inner);
                    continue;
                }
                let (again, wait) = shared
                    .house_cv
                    .wait_timeout(h, Duration::from_secs(1))
                    .unwrap_or_else(PoisonError::into_inner);
                h = again;
                if wait.timed_out() && !h.shutdown && !h.paused && h.handled == Some(h.generation) {
                    h.building = true;
                    break (h.generation, true);
                }
            }
        };

        let res = house_chores::<P>(&dir, &shared, &options, generation, refresh, &mut id_cache);
        let mut h = shared.house.lock().unwrap_or_else(PoisonError::into_inner);
        h.building = false;
        match res {
            Ok(()) => {
                h.handled = Some(h.handled.map_or(generation, |prev| prev.max(generation)));
                drop(h);
                shared.house_idle_cv.notify_all();
                shared.events.push_control(ControlEvent::Wake);
            }
            Err(e) => {
                drop(h);
                eprintln!("dimedb-consensus: housekeeper error: {e}");
                shared.stopped.store(true, Ordering::Release);
                shared.house_idle_cv.notify_all();
                shared.events.push_control(ControlEvent::Shutdown);
                return;
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
