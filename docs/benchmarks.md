# Benchmarks, Demo HTTP Server & Testing

## Demo HTTP server (`dimedb-http`)

For demos and benchmarks. Real applications should embed `dimedb` in their own
web framework (see [`examples/axum/`](../examples/axum/src/main.rs)).

```sh
cargo run --release -p dimedb-http --bin dimedb-server -- data/demo
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"id":7,"balance":100}' localhost:8080/accounts
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"amount":30}' localhost:8080/accounts/7/debit
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"per_million":2500}' localhost:8080/accounts/7/fee
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"id":8,"balance":0}' localhost:8080/accounts
curl -H "Idempotency-Key: $(uuidgen --time-v7)" -d '{"to":8,"amount":5}' localhost:8080/accounts/7/transfer
curl localhost:8080/accounts/7
```

| Flag | Default | Description |
|---|---|---|
| `--listen` | `127.0.0.1:8080` | Listen address |
| `--workers` | One per CPU | HTTP worker threads |
| `--log-mb` | 64 | Size of each WAL file |
| `--retry-window` | 600 | Seconds a key can be retried; `0` for forever |
| `--lookup-window` | 3600 | Seconds a key's outcome can be looked up |
| `--disk-limit-mb` | 0 | Refuse new changes near this size; `0` for no limit |
| `--max-rows` | 0 | Refuse growth past this many rows; `0` for no limit |
| `--max-request-ids` | 0 | Refuse new changes while this many keys are held; `0` for no limit |

Routes are defined in [`http/src/api.rs`](../http/src/api.rs). Every `POST`
requires an `Idempotency-Key` header holding a UUIDv7 (`uuidgen --time-v7` needs
a recent `util-linux`). **There is no authentication and no TLS.**

[`http/src/http.rs`](../http/src/http.rs) is a minimal HTTP/1.1 server with
keep-alive, pipelining, and size/time/connection limits. It refuses chunked
request bodies and ambiguous framing.

## Testing & deterministic crash simulation

```sh
cargo test --release --workspace                        # benchmarks' SQLite needs a C compiler
DIMEDB_SIM_RUNS=100000 cargo test --release --test sim  # a few minutes
DIMEDB_SEED=123 cargo test --release --test sim crashes # replay one seed
```

[`tests/sim.rs`](../tests/sim.rs) drives the core and storage layer against a
simulated filesystem that loses, tears, and corrupts unflushed writes, drops
unsynced creates/renames/removals, injects I/O errors, and crashes during
recovery, state slicing, clean closes, backups, and clock jumps. It verifies
every recovery against a reference model and confirms that expired or
never-applied request IDs can never be applied later. It also runs against 21
intentionally planted bugs and must catch each one.

On 2026-11-27, 100,000 runs (100M operations, 1.45M recoveries, 1.27M slice
saves, 2.0M lookups, 48k clean closes, 56k backups, 100k clock jumps) found no
violations. The default 1,500 runs can miss rare recovery bugs, so run the long
pass after storage or recovery changes.

[`tests/file.rs`](../tests/file.rs) and [`http/tests/http.rs`](../http/tests/http.rs)
test real files, threads, sockets, and `kill -9` process crashes.
[`consensus/tests/sim.rs`](../consensus/tests/sim.rs) and
[`consensus/tests/cluster.rs`](../consensus/tests/cluster.rs) test Raft
consensus under deterministic fault injection and live 3-node TCP clusters.

## Benchmarks

```sh
cargo run --release --bin bench -- run data/transfers 5
cargo run --release --bin bench -- spread data/spread 10000 5
```

- `run` measures a hot pair of accounts, a seat rush, and indexed reads
  alongside hot transfers.
- `spread` picks two distinct random accounts per transfer.
- One transfer debits one account and credits another in a single request;
  `transfers_s` counts confirmed transfers and `p50_us`/`p99_us` measure end-to-end
  latency. Both check exact balances after reopening. Use throwaway paths: the
  benchmark deletes its database directories.

### Comparison suite

```sh
bench/suite.sh   # dimeDB vs TigerBeetle; needs Docker and 4 CPUs; ~40 minutes
```

Runs `compare-scale.sh` (in-process, 1M and 10M accounts) and `compare-http.sh`
(over HTTP). Both accept `[repetitions] [seconds]` (defaults: `3` and `5`).
Contention is the fraction of transfers from random accounts to one hot account
(`0`, `10`, `50`, `90` percent), run sequentially on the same database.

| Variable | Script | Default |
|---|---|---|
| `SYSTEMS` | `compare-scale.sh` | `dimedb tigerbeetle`; also `sqlite`, `redb`, `spacetimedb`, `tigerbeetle-own` |
| `SYSTEMS` | `compare-http.sh` | `dimedb tigerbeetle`; also `postgres`, `postgres-batch`, `redis`, `spacetimedb` |
| `ACCOUNTS_LIST` | `compare-scale.sh` | `1000000 10000000` |
| `OUTSTANDING` | `compare-scale.sh` | `1 1000 10000` |
| `CONTENTION` | `compare-scale.sh` | `0 10 50 90` |
| `TB_MODES` | `compare-scale.sh` | `plain`; add `balance` to read balances too |
| `LOADS` | `compare-http.sh` | `scenario:connections:rate[:contention]` |
| `TB_CLIENTS` | `compare-http.sh` | `1` (TigerBeetle clients in the HTTP server) |
| `TB_WRITERS` | `compare-http.sh` | `1` (how many write; the rest read) |
| `ACCOUNTS` | `compare-http.sh`, `long-run.sh` | `10000` |

TigerBeetle is measured with 1 client (a
[1–16 client sweep](../bench/results/2026-11-27-tb-writers-raw.txt) showed more
clients did not meaningfully increase transfer throughput and slowed mixed
reads, though 2 writers lowered transfer p99 from ~31 ms to ~21 ms) and reserves
8 GiB of memory at 10M accounts.

### Other benchmark scripts

```sh
bench/compare.sh          # in-process vs SQLite, Postgres, Redis; needs Docker; ~20 min
bench/long-run.sh         # 1 minute of debits, kill -9, reopen
cargo run --release --bin bench -- recover data/recover   # open & slice save cost
cargo run --release --bin bench -- slice-cost 10000000    # in-memory copy & replay cost
cargo run --release -p dimedb-wasm --bin wasm-bench -- /tmp/rules_v1.wasm /tmp/rules_v2.wasm 2  # native vs Wasm + hot-swap
```

### Published results

- [Full benchmark summary (2026-11-30: direct scale, HTTP, features, Wasm)](../bench/README.md)
- [Sliced-state suite (2026-11-27, dimeDB vs TigerBeetle)](../bench/results/2026-11-27-193351-slices-suite.rNTp5s/)
  ([interactive chart](../bench/results/2026-11-27-193351-slices-suite.rNTp5s/comparison.html))
- [Opening and saving with 10M accounts](../bench/results/2026-11-27-slices-open-10m-raw.txt)
- [Writer latency during slice saves](../bench/results/2026-11-27-slices-stall-raw.txt)
- [Copying and replaying in memory](../bench/results/2026-11-27-slice-cost-raw.txt)
- [TigerBeetle 1–16 client sweep](../bench/results/2026-11-27-tb-writers-raw.txt)
