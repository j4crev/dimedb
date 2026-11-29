# Replication & Consensus

Two optional workspace crates add multi-node durability and availability on top
of the `dimedb` core:

| Mode | Crate | RPO | Failover | Best for |
|---|---|---|---|---|
| Single node | `dimedb` | Local `fsync` | Manual restart / backup restore | Single-process apps where cold restart or backup restore is acceptable |
| Warm standby (async) | [`dimedb-replication`](../replication/src/lib.rs) | Async (last shipped batch) | Explicit `Standby::promote()` | Zero-downtime deploys, read replicas, DR standbys without quorum latency |
| Embedded Raft cluster | [`dimedb-consensus`](../consensus/src/lib.rs) | **RPO = 0** (majority quorum) | **Unattended automatic** (~300–600 ms) | 3–5 node clusters needing zero data loss and automatic leader election |

---

## Asynchronous log shipping (`dimedb-replication`)

Because dimeDB logs store committed row writes rather than commands, a standby
replica applies writes directly without re-running `Program::check`. The core
only exposes a transport-agnostic `Engine::log_shipper()` /
`Engine::attach_shipper()` hook; TCP framing and `Standby` live in
`dimedb-replication`.

```rust
use dimedb::Options;
use dimedb_replication::{ReplicationConfig, ReplicationServer, Standby};

// Loopback (auth_token optional):
let server = ReplicationServer::bind(&primary, "127.0.0.1:9000")?;
primary.backup("data/standby".as_ref())?;

let mut standby = Standby::<App>::open("data/standby".as_ref(), Options::default())?;
standby.follow_tcp(server.local_addr())?;
let balance = standby.read(|s| s.accounts[&7].balance);

// Promote to a writable Engine (e.g. for failover or zero-downtime deploy):
let new_primary: Engine<App> = standby.promote(Options::default())?;
```

- **Auth & backpressure:** For non-loopback binds, `ReplicationServer::bind_with`
  requires a non-empty pre-shared `ReplicationConfig::auth_token` (matched in
  constant time via `Standby::follow_tcp_with_token`), enforces
  `max_connections` (default 16) and handshake/write timeouts, and ships live
  batches over a bounded channel so a stalled standby is disconnected (and
  backfills on reconnect) rather than stalling the primary.
- **In-process shipping:** `Engine::attach_shipper` + `Standby::follow_channel`
  works without TCP.
- **Idempotency across promotion:** Promoted standbys preserve committed request
  IDs so in-flight client retries continue to apply at most once.
- **Transport security:** TCP replication is unencrypted; run non-loopback
  traffic over WireGuard, Tailscale, SSH, or a TLS proxy.

---

## Raft consensus & automatic failover (`dimedb-consensus`)

`dimedb-consensus` provides RPO=0 quorum replication and unattended automatic
failover for 3–5 node embedded clusters:

- **Sans-I/O Raft core** (`raft::RaftCore`): PreVote, fast log backtracking,
  `ReadIndex` linearizable reads, `TimeoutNow` graceful leadership transfer, and
  `InstallSnapshot` catch-up for lagging peers.
- **Durable CRC32C Raft log** (`raft_log::RaftStorage`) backed by
  `dimedb::disk::Dir`.
- **Warm in-memory role transitions:** Every node keeps hot `dimedb` state and
  `Ids` in memory with background housekeeping, so `Follower <-> Leader`
  transitions happen immediately without reloading from disk.
- **Cluster-wide atomic Wasm rule hot-swap:** `ConsensusNode::swap_rules`
  replicates a `.wasm` rules bundle through the Raft log so every node switches
  rules at the exact same log index.

```rust
use std::collections::HashMap;
use std::env;
use std::time::Duration;
use dimedb::app::{App, Command};
use dimedb_consensus::{ClusterConfig, ConsensusNode, ReadConsistency};

// Load per-node topology and secret from env/config (e.g. DIMEDB_PEERS="2=node2:9101,3=node3:9101"):
let node_id: u64 = env::var("DIMEDB_NODE_ID")?.parse()?;
let listen_addr = env::var("DIMEDB_LISTEN")?;
let peers: HashMap<u64, String> = env::var("DIMEDB_PEERS")?
    .split(',')
    .filter(|s| !s.is_empty())
    .map(|entry| {
        let (id, addr) = entry.split_once('=').expect("id=host:port");
        (id.parse().expect("numeric node id"), addr.to_string())
    })
    .collect();

let mut cfg = ClusterConfig::<App>::new(node_id, listen_addr, peers);
cfg.auth_token = Some(env::var("DIMEDB_CLUSTER_TOKEN")?); // required off loopback

let node = ConsensusNode::open("data/node".as_ref(), cfg)?;
node.wait_for_leader(Duration::from_secs(5));

// Writes go to the leader (followers return CallError::NotLeader(leader_id)):
let outcome = node.call(1, Command::CreateAccount { account: 7, balance: 100 })?;

// Linearizable ReadIndex read (default) or fast local read:
let balance = node.read(|s| s.accounts[&7].balance)?;
let approx  = node.read_with(ReadConsistency::Local, |s| s.accounts[&7].balance)?;

// Graceful leadership transfer before a rolling restart:
node.transfer_leadership(Some(2));
node.close();
```

> **Note:** `dimedb.toml` is schema-only and intentionally does not store
> per-node addresses or secrets. In standalone Rust apps, supply topology from
> env vars, CLI flags, or your app's config; in hosts like Unsworn, cluster
> topology is configured in `unsworn.toml` under `[dimedb.cluster]`.

- **Async support:** `call_async`, `read_index_async`, `lookup_async`, and
  `swap_rules_async` return runtime-agnostic `ConsensusPending` futures.
- **Dynamic schema + Wasm clusters:** Enable the `consensus` feature on
  `dimedb-wasm` to use `DynamicClusterNode`, which combines `dimedb.toml` +
  Wasm rules with `ConsensusNode` (used by Unsworn's `mode = "cluster"`).
- **Transport security:** Peer traffic is framed and CRC32C-checked with
  constant-time `auth_token` verification (required for non-loopback
  `listen_addr`), and is unencrypted—run non-loopback clusters over an encrypted
  private network or tunnel.
- **Testing:** `consensus/tests/sim.rs` runs a deterministic fault simulator
  (partitions, drops, crashes, elections, snapshots) and
  `consensus/tests/cluster.rs` exercises live 3-node TCP clusters.
