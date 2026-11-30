# dimeDB Benchmarks

All figures below were collected on **2026-11-30** on a 4-vCPU AMD EPYC 9354P host (Linux 6.12, 16 GiB RAM, ext4). In the tables below, **`outstanding`** is the number of concurrent in-flight requests kept open simultaneously (so `1` = sequential with no group-commit batching, while `64`–`10,000` = concurrent callers sharing `fsync` batches), and **`peak RSS`** is the process's peak physical RAM usage (Resident Set Size). Raw outputs live in [`results/`](results/):

- [`2026-11-30-suite-scale-raw.txt`](results/2026-11-30-suite-scale-raw.txt) — direct in-process `dimeDB` vs. `TigerBeetle` (1M & 10M accounts, 3 reps × 5 s)
- [`2026-11-30-suite-http-raw.txt`](results/2026-11-30-suite-http-raw.txt) & [`2026-11-30-http-write-heavy-raw.txt`](results/2026-11-30-http-write-heavy-raw.txt) — HTTP API `dimeDB` vs. `TigerBeetle` (10k accounts, 2 server vCPUs, 3 reps × 5 s)
- [`2026-11-30-features-raw.txt`](results/2026-11-30-features-raw.txt) — core engine, recovery, replication/feed, lookup, invariants, and capacity limits (5 s each)
- [`2026-11-30-wasm-raw.txt`](results/2026-11-30-wasm-raw.txt) — native vs. `WasmRuntime`, schema-driven `DynamicEngine`, shadow mode under load, and live `hot_swap` (3 s/point)

---

## Highlights: dimeDB vs. TigerBeetle

![dimeDB vs. TigerBeetle — Throughput](charts/throughput.svg)

![dimeDB vs. TigerBeetle — p99 Tail Latency](charts/latency-p99.svg)

---

## 1. Direct Scale: dimeDB vs. TigerBeetle (1M & 10M accounts)

Medians of 3 runs (5 s each) running `bench/compare-scale.sh` with 0%, 10%, 50%, and 90% hot-account contention: contended transfers debit a random account (`1..N`) and credit a single hot destination account (`0`), while uncontended transfers move between two distinct random accounts. dimeDB ran with 0 housekeeper stalls across every run (1M accounts: reopen **1.45 s**, peak RSS **463 MiB**; 10M accounts: reopen **2.79 s**, peak RSS **1.77 GiB**).

### 1,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 4,338 | 221 µs | 366 µs | 1,835 | 458 µs | 3.52 ms |
| 0% | 1,000 | 214,842 | 4.48 ms | 6.83 ms | 168,394 | 3.15 ms | 43.33 ms |
| 0% | 10,000 | 218,130 | 45.26 ms | 62.70 ms | 276,689 | 31.45 ms | 68.78 ms |
| 10% | 1 | 3,945 | 241 µs | 447 µs | 1,677 | 454 µs | 5.29 ms |
| 10% | 1,000 | 227,543 | 4.26 ms | 6.89 ms | 191,548 | 2.70 ms | 41.41 ms |
| 10% | 10,000 | 218,089 | 44.49 ms | 63.95 ms | 287,691 | 29.65 ms | 63.40 ms |
| 50% | 1 | 4,131 | 232 µs | 398 µs | 1,569 | 464 µs | 5.65 ms |
| 50% | 1,000 | 268,354 | 3.59 ms | 5.51 ms | 195,697 | 2.56 ms | 41.30 ms |
| 50% | 10,000 | 250,765 | 38.60 ms | 60.06 ms | 286,334 | 30.33 ms | 68.07 ms |
| 90% | 1 | 4,050 | 235 µs | 417 µs | 1,527 | 463 µs | 6.49 ms |
| 90% | 1,000 | 299,872 | 3.27 ms | 4.58 ms | 197,486 | 2.48 ms | 44.51 ms |
| 90% | 10,000 | 305,968 | 31.19 ms | 48.88 ms | 317,823 | 28.77 ms | 65.40 ms |

### 10,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 4,001 | 239 µs | 431 µs | 1,645 | 462 µs | 7.34 ms |
| 0% | 1,000 | 144,724 | 6.73 ms | 9.84 ms | 157,567 | 3.17 ms | 49.96 ms |
| 0% | 10,000 | 136,635 | 73.19 ms | 91.69 ms | 258,558 | 39.19 ms | 70.05 ms |
| 10% | 1 | 3,646 | 259 µs | 517 µs | 1,506 | 467 µs | 8.65 ms |
| 10% | 1,000 | 141,023 | 6.88 ms | 10.33 ms | 150,868 | 3.51 ms | 45.66 ms |
| 10% | 10,000 | 139,829 | 70.36 ms | 98.02 ms | 252,000 | 40.28 ms | 75.53 ms |
| 50% | 1 | 3,772 | 253 µs | 465 µs | 1,535 | 456 µs | 8.68 ms |
| 50% | 1,000 | 164,358 | 5.91 ms | 8.87 ms | 154,021 | 3.37 ms | 43.32 ms |
| 50% | 10,000 | 167,417 | 58.52 ms | 76.98 ms | 247,873 | 37.95 ms | 102.32 ms |
| 90% | 1 | 3,842 | 249 µs | 442 µs | 1,360 | 475 µs | 9.15 ms |
| 90% | 1,000 | 213,178 | 4.45 ms | 6.99 ms | 168,246 | 3.07 ms | 45.30 ms |
| 90% | 10,000 | 213,982 | 45.24 ms | 63.67 ms | 275,462 | 34.70 ms | 100.95 ms |

---

## 2. HTTP API: dimeDB vs. TigerBeetle (10,000 accounts)

Medians of 3 runs (5 s each), server pinned to CPUs 0–1 and load generator to CPUs 2–3 (`bench/compare-http.sh`). Contended `spread-transfer` transfers move from a random account (`1..N`) to hot account `0`; `hot-transfer` moves between the same hot pair (`0 → 1`).

| Scenario | Conns | Rate | Contention | dimeDB ops/s | dimeDB p50 | dimeDB p99 | TigerBeetle ops/s | TigerBeetle p50 | TigerBeetle p99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `read` | 256 | max | — | 172,413 | 1.46 ms | 2.03 ms | 86,284 | 2.85 ms | 5.35 ms |
| `mixed-transfer` (90% R / 10% W) | 256 | max | 0% | 139,261 (14.0k W/s) | 1.58 ms | 6.16 ms | 81,025 (8.0k W/s) | 2.94 ms | 6.63 ms |
| `write-heavy-transfer` (90% W / 10% R) | 256 | max | 0% | 113,693 (102.3k W/s) | 2.13 ms | 6.20 ms | 45,818 (41.2k W/s) | 4.13 ms | 26.63 ms |
| `spread-transfer` | 1 | max | 0% | 3,092 | 312 µs | 530 µs | 1,648 | 580 µs | 1.09 ms |
| `spread-transfer` | 256 | max | 0% | 111,845 | 2.17 ms | 5.46 ms | 48,982 | 3.81 ms | 31.59 ms |
| `spread-transfer` | 256 | max | 10% | 115,856 | 2.07 ms | 5.64 ms | 48,842 | 3.64 ms | 32.31 ms |
| `spread-transfer` | 256 | max | 50% | 124,315 | 1.90 ms | 5.56 ms | 48,803 | 3.70 ms | 30.51 ms |
| `spread-transfer` | 256 | max | 90% | 116,599 | 2.04 ms | 5.72 ms | 49,285 | 3.52 ms | 32.77 ms |
| `hot-transfer` | 256 | max | 100% (pair) | 122,040 | 1.92 ms | 5.44 ms | 54,041 | 3.41 ms | 27.16 ms |
| `spread-transfer` (paced) | 256 | 10,000/s | 0% | 10,000 | 423 µs | 1.30 ms | 10,000 | 1.09 ms | 16.68 ms |

---

## 3. Core Engine, Recovery & Feature Benchmarks

In-process benchmarks from `src/bin/bench.rs` and `replication/src/bin/repl-bench.rs` (5 s per point, disk `flush4k` p50 = 1 µs / p99 = 2 µs on `/tmp`).

### Core workloads (`bench run` & `bench recover`)

| Scenario | Mode / Details | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `hot-transfer` (group) | `outstanding=1` | 35,650/s | 25 µs | 51 µs | batch 1.0 |
| `hot-transfer` (group) | `outstanding=64` | 572,974/s | 104 µs | 404 µs | batch 4.3 |
| `hot-transfer` (group) | `outstanding=1000` | 571,162/s | 1.80 ms | 4.24 ms | batch 4.2 |
| `hot-transfer` (single, no batching) | `outstanding=64` | 44,338/s | 1.30 ms | 2.17 ms | batch 1.0 |
| `rush` (10,000 buyers / 500 seats) | `outstanding=250` | 5.8 ms total | 91 µs | 413 µs | 500 winners verified |
| `reads-transfer` (1M accounts) | concurrent reads + writes | 255,477 W/s | 264 ns (read) | 486 ns (100-read block) | write p50 965 µs |
| `recover` (1M accounts + 1M debits) | `one-log` (1 GiB log) | — | — | — | reopen **572 ms**, 2,128 MB disk |
| `recover` (1M accounts + 1M debits) | `slices` (64 MiB logs) | — | — | — | reopen **491 ms**, 432 MB disk |
| `recover` (1M accounts + 1M debits) | `window` (600 s retry window) | — | — | — | reopen **381 ms**, 434 MB disk |
| `recover` (1M accounts + 1M debits) | `closed` (`Engine::close`) | — | — | — | reopen **300 ms**, 180 MB disk |
| `recover` (1M accounts + 1M debits) | `window-closed` | — | — | — | reopen **252 ms**, 180 MB disk |

### Replication, Change Feed, Lookups, Invariants & Capacity Limits

| Scenario | Mode | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `feed` (`out=64`) | `baseline` | 570,257/s | 80 µs | 502 µs | — |
| `feed` (`out=64`) | `feed` (`Engine::subscribe`) | 441,146/s | 142 µs | 262 µs | 2,999,849 events delivered |
| `replication` (`out=64`) | `standby-chan` | 731,624/s | 66 µs | 340 µs | promote **88 ms**; no primary stall |
| `replication` (`out=64`) | `standby-tcp` (auth token) | 656,168/s | 69 µs | 424 µs | promote **138 ms**; no primary stall |
| `replication` (20k backfill) | `standby-backfill` (auth TCP) | — | — | — | catch-up **20 ms**, promote **140 ms** |
| `lookup` | `memory-hit` | 4,272,076/s | 181 ns | 290 ns | — |
| `lookup` | `miss` | 4,105,720/s | <1 µs | <1 µs | — |
| `lookup` under writes (`out=64`) | `writes-alone` | 575,970/s | 59 µs | 1.16 ms | — |
| `lookup` under writes (`out=64`) | `writes-with-8-lookups` | 115,606 W/s | 85 µs | 9.20 ms | +232 cold disk lookups/s concurrently (off writer lock) |
| `invariants` (micro, 200k calls) | `plain` vs. `guarded` | — | 24.0 ns vs. 47.4 ns | — | **+23.4 ns/op** conservation check |
| `invariants` (E2E, `out=64`) | `plain` vs. `guarded` | 568,021 vs. 610,634/s | 114 vs. 97 µs | 251 vs. 346 µs | negligible E2E overhead |
| `limits` (`out=64`) | `steady-bounded` | 759,609/s | 63 µs | 398 µs | `max_rows=1M`, `max_request_ids=10M` |
| `limits` | `reject-too-many-ids` | 43,942/s | 22.3 µs | 39.3 µs | fast `Outcome::TooManyIds` rejection |

---

## 4. WebAssembly Rules, `DynamicEngine`, Shadow Mode & Live Hot-Swap

From `wasm/src/bin/wasm-bench.rs` (3 s per point). `DynamicEngine` is the schema-driven JSON ↔ wire + Wasm engine embedded in Unsworn.

### Pure `check` micro-benchmark (200,000 calls)

| Workload | Native Rust | Wasm (no fuel) | Wasm + fuel |
|---|--:|--:|--:|
| `debit` | 23.9 ns/op (41.90M/s) | 256.7 ns/op (3.90M/s, 10.8×) | 256.5 ns/op (3.90M/s, 10.7×) |
| `transfer` | 21.9 ns/op (45.71M/s) | 436.5 ns/op (2.29M/s, 20.0×) | 451.8 ns/op (2.21M/s, 20.7×) |

### Typed `Engine<App>` E2E: Native Rust vs. `WasmRuntime<App>` (WAL + group commit)

| Workload | Outstanding | Native ops/s (p50) | Wasm ops/s (p50) | Wasm / Native |
|---|--:|--:|--:|--:|
| `debit` | 1 | 34,363 (26 µs) | 36,697 (25 µs) | 106.8% |
| `debit` | 16 | 750,951 (14 µs) | 484,662 (31 µs) | 64.5% |
| `debit` | 64 | 897,751 (57 µs) | 415,510 (146 µs) | 46.3% |
| `debit` | 256 | 861,542 (236 µs) | 450,168 (562 µs) | 52.3% |
| `debit` | 1,000 | 697,339 (1,379 µs) | 461,217 (2,210 µs) | 66.1% |
| `transfer` | 1 | 35,771 (25 µs) | 34,519 (26 µs) | 96.5% |
| `transfer` | 16 | 589,297 (24 µs) | 567,348 (21 µs) | 96.3% |
| `transfer` | 64 | 559,859 (108 µs) | 422,071 (146 µs) | 75.4% |
| `transfer` | 256 | 624,415 (407 µs) | 354,551 (705 µs) | 56.8% |
| `transfer` | 1,000 | 533,524 (1,821 µs) | 472,472 (1,959 µs) | 88.6% |

### Schema-driven `DynamicEngine` (JSON ↔ wire + Wasm)

| Operation | Concurrency | Throughput | p50 | p99 |
|---|--:|--:|--:|--:|
| `get_json` (in-memory read) | 1 thread | 3,583,794/s | 279 ns | — |
| `call_json` idempotent retry | 1 thread | 1,240,558/s | 806 ns | — |
| `call_json` (`Debit`) | 1 thread | 31,435/s | 28 µs | 61 µs |
| `call_json` (`Debit`) | 16 threads | 113,832/s | 129 µs | 385 µs |
| `call_json` (`Debit`) | 64 threads | 125,614/s | 486 µs | 1.26 ms |
| `call_json` (`Transfer`) | 1 thread | 33,144/s | 27 µs | 55 µs |
| `call_json` (`Transfer`) | 16 threads | 108,065/s | 132 µs | 417 µs |
| `call_json` (`Transfer`) | 64 threads | 101,104/s | 553 µs | 1.78 ms |

### Shadow mode & live `hot_swap` under active traffic (`outstanding=64`)

| Scenario | Result |
|---|---|
| `shadow-e2e` (v1 primary + v2 shadow) | **273,008 ops/s** vs. 363,037 single (75.2%), p50 **226 µs**, p99 **349 µs**, 904,621 matches, 0 mismatches |
| `live-hotswap` (435,545 ops during swap) | precompile **9.36 ms** off-lock, swap **196 µs**, p99 **270 → 270 µs**, max **1.53 ms**, immediate v2 cutover verified |

---

## Running the Benchmarks

```bash
# Build core + replication + wasm benchmarks
cargo build --release --bin bench -p dimedb
cargo build --release -p dimedb-replication --bin repl-bench
cargo build --release -p dimedb-wasm --bin wasm-bench

# Core & feature benchmarks
./target/release/bench run /tmp/dimedb-run 5
./target/release/bench recover /tmp/dimedb-recover
./target/release/bench feed /tmp/dimedb-feed 5
./target/release/bench lookup /tmp/dimedb-lookup 5
./target/release/bench invariants /tmp/dimedb-inv 5
./target/release/bench limits /tmp/dimedb-lim 5

# Warm standby replication (channel + authenticated TCP + backfill)
./target/release/repl-bench /tmp/dimedb-repl 5

# Wasm, DynamicEngine, shadow mode & live hot-swap
cargo build --manifest-path wasm/guest-rules/Cargo.toml --target wasm32-unknown-unknown --release
cp wasm/guest-rules/target/wasm32-unknown-unknown/release/dimedb_wasm_guest.wasm /tmp/v1.wasm
cargo build --manifest-path wasm/guest-rules/Cargo.toml --target wasm32-unknown-unknown --release --features min-balance-100
cp wasm/guest-rules/target/wasm32-unknown-unknown/release/dimedb_wasm_guest.wasm /tmp/v2.wasm
./target/release/wasm-bench /tmp/v1.wasm /tmp/v2.wasm 3

# Full rival comparison suite (dimeDB vs. TigerBeetle, direct + HTTP; needs Docker + 4 CPUs)
./bench/suite.sh 3 5
```
