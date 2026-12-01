# dimeDB Benchmarks

All figures below were collected on **2026-12-01** on a 4-vCPU AMD EPYC 9354P host (Linux 6.12, 16 GiB RAM, ext4). In the tables below, **`outstanding`** is the number of concurrent in-flight requests kept open simultaneously (so `1` = sequential with no group-commit batching, while `64`–`10,000` = concurrent callers sharing `fsync` batches), and **`peak RSS`** is the process's peak physical RAM usage (Resident Set Size). Raw outputs live in [`results/`](results/):

- [`2026-12-01-suite-scale-raw.txt`](results/2026-12-01-suite-scale-raw.txt) — direct in-process `dimeDB` vs. `TigerBeetle` (1M & 10M accounts, 3 reps × 5 s)
- [`2026-12-01-suite-http-raw.txt`](results/2026-12-01-suite-http-raw.txt) — HTTP API `dimeDB` vs. `TigerBeetle` (10k accounts, 2 server vCPUs, 3 reps × 5 s)
- [`2026-12-01-features-raw.txt`](results/2026-12-01-features-raw.txt) — core engine, recovery, replication/feed, lookup, invariants, and capacity limits (5 s each)
- [`2026-12-01-wasm-raw.txt`](results/2026-12-01-wasm-raw.txt) — native vs. `WasmRuntime`, schema-driven `DynamicEngine`, shadow mode under load, and live `hot_swap` (3 s/point)

---

## 1. Direct Scale: dimeDB vs. TigerBeetle (1M & 10M accounts)

Medians of 3 runs (5 s each) running `bench/compare-scale.sh` with 0%, 10%, 50%, and 90% hot-account contention: contended transfers debit a random account (`1..N`) and credit a single hot destination account (`0`), while uncontended transfers move between two distinct random accounts. dimeDB ran with 0 housekeeper stalls across every run (1M accounts: reopen **1.66 s**, peak RSS **401 MiB**; 10M accounts: reopen **3.05 s**, peak RSS **1.34 GiB**).

### 1,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 1,871 | 504 µs | 1.38 ms | 1,832 | 458 µs | 3.49 ms |
| 0% | 1,000 | 201,852 | 4.71 ms | 8.10 ms | 163,589 | 3.46 ms | 47.65 ms |
| 0% | 10,000 | 190,804 | 51.55 ms | 65.58 ms | 271,592 | 32.85 ms | 68.89 ms |
| 10% | 1 | 1,844 | 510 µs | 1.09 ms | 1,467 | 517 µs | 5.48 ms |
| 10% | 1,000 | 206,510 | 4.64 ms | 7.53 ms | 151,240 | 3.80 ms | 49.18 ms |
| 10% | 10,000 | 220,048 | 44.53 ms | 64.06 ms | 293,684 | 33.13 ms | 65.80 ms |
| 50% | 1 | 1,818 | 519 µs | 1.15 ms | 1,552 | 477 µs | 5.54 ms |
| 50% | 1,000 | 239,345 | 3.95 ms | 6.94 ms | 177,708 | 2.91 ms | 46.33 ms |
| 50% | 10,000 | 237,327 | 40.42 ms | 68.11 ms | 316,973 | 29.46 ms | 61.66 ms |
| 90% | 1 | 1,739 | 536 µs | 1.42 ms | 1,619 | 465 µs | 5.65 ms |
| 90% | 1,000 | 285,238 | 3.34 ms | 6.17 ms | 185,246 | 2.74 ms | 47.37 ms |
| 90% | 10,000 | 254,268 | 33.41 ms | 60.06 ms | 329,743 | 28.15 ms | 61.84 ms |

### 10,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 1,677 | 542 µs | 1.37 ms | 1,588 | 465 µs | 7.53 ms |
| 0% | 1,000 | 116,088 | 8.38 ms | 13.29 ms | 153,973 | 3.31 ms | 50.15 ms |
| 0% | 10,000 | 108,650 | 90.56 ms | 145.13 ms | 246,194 | 38.34 ms | 72.92 ms |
| 10% | 1 | 1,741 | 539 µs | 1.19 ms | 1,246 | 500 µs | 9.78 ms |
| 10% | 1,000 | 118,746 | 8.04 ms | 13.70 ms | 142,787 | 3.76 ms | 45.98 ms |
| 10% | 10,000 | 110,336 | 88.28 ms | 140.32 ms | 246,768 | 39.60 ms | 96.68 ms |
| 50% | 1 | 1,672 | 550 µs | 1.31 ms | 1,390 | 487 µs | 8.89 ms |
| 50% | 1,000 | 145,694 | 6.59 ms | 14.61 ms | 149,867 | 3.57 ms | 43.86 ms |
| 50% | 10,000 | 138,386 | 70.52 ms | 131.70 ms | 251,055 | 37.22 ms | 94.11 ms |
| 90% | 1 | 1,707 | 544 µs | 1.31 ms | 1,378 | 491 µs | 9.08 ms |
| 90% | 1,000 | 179,158 | 5.26 ms | 12.90 ms | 157,280 | 3.43 ms | 48.41 ms |
| 90% | 10,000 | 175,740 | 54.92 ms | 105.27 ms | 262,000 | 35.01 ms | 99.96 ms |

---

## 2. HTTP API: dimeDB vs. TigerBeetle (10,000 accounts)

Medians of 3 runs (5 s each), server pinned to CPUs 0–1 and load generator to CPUs 2–3 (`bench/compare-http.sh`). Contended `spread-transfer` transfers move from a random account (`1..N`) to hot account `0`; `hot-transfer` moves between the same hot pair (`0 → 1`).

| Scenario | Conns | Rate | Contention | dimeDB ops/s | dimeDB p50 | dimeDB p99 | TigerBeetle ops/s | TigerBeetle p50 | TigerBeetle p99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `read` | 256 | max | — | 166,716 | 1.52 ms | 2.03 ms | 71,533 | 3.35 ms | 7.03 ms |
| `mixed-transfer` (90% R / 10% W) | 256 | max | 0% | 150,362 (15.0k W/s) | 1.41 ms | 7.06 ms | 72,383 (7.3k W/s) | 3.28 ms | 7.59 ms |
| `write-heavy-transfer` (90% W / 10% R) | 256 | max | 0% | 88,950 (80.0k W/s) | 2.80 ms | 6.64 ms | 46,001 (41.4k W/s) | 4.16 ms | 26.56 ms |
| `spread-transfer` | 1 | max | 0% | 1,477 | 620 µs | 1.36 ms | 1,345 | 683 µs | 1.70 ms |
| `spread-transfer` | 256 | max | 0% | 87,468 | 2.74 ms | 6.47 ms | 42,724 | 4.17 ms | 32.84 ms |
| `spread-transfer` | 256 | max | 10% | 85,242 | 2.80 ms | 6.83 ms | 46,394 | 3.94 ms | 31.29 ms |
| `spread-transfer` | 256 | max | 50% | 88,933 | 2.72 ms | 6.27 ms | 46,828 | 3.86 ms | 31.63 ms |
| `spread-transfer` | 256 | max | 90% | 85,032 | 2.80 ms | 6.27 ms | 46,860 | 3.89 ms | 32.81 ms |
| `hot-transfer` | 256 | max | 100% (pair) | 92,440 | 2.63 ms | 5.81 ms | 52,663 | 3.62 ms | 28.62 ms |
| `spread-transfer` (paced) | 256 | 10,000/s | 0% | 10,000 | 900 µs | 2.69 ms | 10,000 | 1.29 ms | 13.39 ms |

---

## 3. Core Engine, Recovery & Feature Benchmarks

In-process benchmarks from `src/bin/bench.rs` and `replication/src/bin/repl-bench.rs` (5 s per point, disk `flush4k` p50 = 2 µs / p99 = 2 µs on `/tmp`).

### Core workloads (`bench run` & `bench recover`)

| Scenario | Mode / Details | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `hot-transfer` (group) | `outstanding=1` | 36,716/s | 25 µs | 55 µs | batch 1.0 |
| `hot-transfer` (group) | `outstanding=64` | 830,190/s | 62 µs | 363 µs | batch 4.1 |
| `hot-transfer` (group) | `outstanding=1000` | 553,731/s | 1.66 ms | 4.13 ms | batch 3.6 |
| `hot-transfer` (single, no batching) | `outstanding=64` | 44,182/s | 1.31 ms | 2.29 ms | batch 1.0 |
| `rush` (10,000 buyers / 500 seats) | `outstanding=250` | 7.6 ms total | 174 µs | 345 µs | 500 winners verified |
| `reads-transfer` (1M accounts) | concurrent reads + writes | 347,000 W/s | 349 ns (read) | 726 ns (100-read block) | write p50 702 µs |
| `recover` (1M accounts + 1M debits) | `one-log` (1 GiB log) | — | — | — | reopen **451 ms**, 2,128 MB disk |
| `recover` (1M accounts + 1M debits) | `slices` (64 MiB logs) | — | — | — | reopen **447 ms**, 444 MB disk |
| `recover` (1M accounts + 1M debits) | `window` (600 s retry window) | — | — | — | reopen **416 ms**, 442 MB disk |
| `recover` (1M accounts + 1M debits) | `closed` (`Engine::close`) | — | — | — | reopen **307 ms**, 189 MB disk |
| `recover` (1M accounts + 1M debits) | `window-closed` | — | — | — | reopen **402 ms**, 189 MB disk |

### Replication, Change Feed, Lookups, Invariants & Capacity Limits

| Scenario | Mode | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `feed` (`out=64`) | `baseline` | 905,155/s | 59 µs | 303 µs | — |
| `feed` (`out=64`) | `feed` (`Engine::subscribe`) | 821,638/s | 64 µs | 306 µs | 4,828,044 events delivered |
| `replication` (`out=64`) | `standby-chan` | 846,495/s | 62 µs | 318 µs | promote **26 ms**; no primary stall |
| `replication` (`out=64`) | `standby-tcp` (auth token) | 878,986/s | 58 µs | 332 µs | promote **36 ms**; no primary stall |
| `replication` (20k backfill) | `standby-backfill` (auth TCP) | — | — | — | catch-up **30 ms**, promote **129 ms** |
| `lookup` | `memory-hit` | 5,414,104/s | 140 ns | 191 ns | — |
| `lookup` | `miss` | 4,620,884/s | <1 µs | <1 µs | — |
| `lookup` under writes (`out=64`) | `writes-alone` | 559,352/s | 59 µs | 994 µs | — |
| `lookup` under writes (`out=64`) | `writes-with-8-lookups` | 107,505 W/s | 84 µs | 9.39 ms | +181,983 cold disk lookups/s concurrently (off writer lock) |
| `invariants` (micro, 200k calls) | `plain` vs. `guarded` | — | 22.4 ns vs. 24.1 ns | — | **+1.8 ns/op** conservation check |
| `invariants` (E2E, `out=64`) | `plain` vs. `guarded` | 668,781 vs. 640,339/s | 86 vs. 90 µs | 373 vs. 374 µs | negligible E2E overhead |
| `limits` (`out=64`) | `steady-bounded` | 777,941/s | 62 µs | 321 µs | `max_rows=1M`, `max_request_ids=10M` |
| `limits` | `reject-too-many-ids` | 41,251/s | 22.1 µs | 48.9 µs | fast `Outcome::TooManyIds` rejection |

---

## 4. WebAssembly Rules, `DynamicEngine`, Shadow Mode & Live Hot-Swap

From `wasm/src/bin/wasm-bench.rs` (3 s per point). `DynamicEngine` is the schema-driven JSON ↔ wire + Wasm engine embedded in Unsworn.

### Pure `check` micro-benchmark (200,000 calls)

| Workload | Native Rust | Wasm (no fuel) | Wasm + fuel |
|---|--:|--:|--:|
| `debit` | 21.9 ns/op (45.66M/s) | 275.5 ns/op (3.63M/s, 12.6×) | 289.1 ns/op (3.46M/s, 13.2×) |
| `transfer` | 21.7 ns/op (46.01M/s) | 438.4 ns/op (2.28M/s, 20.2×) | 452.2 ns/op (2.21M/s, 20.8×) |

### Typed `Engine<App>` E2E: Native Rust vs. `WasmRuntime<App>` (WAL + group commit)

| Workload | Outstanding | Native ops/s (p50) | Wasm ops/s (p50) | Wasm / Native |
|---|--:|--:|--:|--:|
| `debit` | 1 | 35,351 (25 µs) | 35,635 (26 µs) | 100.8% |
| `debit` | 16 | 910,838 (13 µs) | 694,176 (19 µs) | 76.2% |
| `debit` | 64 | 923,825 (58 µs) | 573,933 (96 µs) | 62.1% |
| `debit` | 256 | 1,024,795 (220 µs) | 755,125 (308 µs) | 73.7% |
| `debit` | 1,000 | 608,920 (1,501 µs) | 573,351 (1,750 µs) | 94.2% |
| `transfer` | 1 | 36,407 (25 µs) | 33,008 (26 µs) | 90.7% |
| `transfer` | 16 | 961,575 (13 µs) | 401,008 (34 µs) | 41.7% |
| `transfer` | 64 | 961,381 (58 µs) | 581,046 (99 µs) | 60.4% |
| `transfer` | 256 | 920,730 (231 µs) | 419,532 (598 µs) | 45.6% |
| `transfer` | 1,000 | 960,616 (949 µs) | 542,031 (1,566 µs) | 56.4% |

### Schema-driven `DynamicEngine` (JSON ↔ wire + Wasm)

| Operation | Concurrency | Throughput | p50 | p99 |
|---|--:|--:|--:|--:|
| `get_json` (in-memory read) | 1 thread | 3,298,381/s | 303 ns | — |
| `call_json` idempotent retry | 1 thread | 1,697,754/s | 589 ns | — |
| `call_json` (`Debit`) | 1 thread | 31,087/s | 28 µs | 75 µs |
| `call_json` (`Debit`) | 16 threads | 141,519/s | 96 µs | 387 µs |
| `call_json` (`Debit`) | 64 threads | 178,689/s | 292 µs | 1.21 ms |
| `call_json` (`Transfer`) | 1 thread | 27,749/s | 29 µs | 100 µs |
| `call_json` (`Transfer`) | 16 threads | 155,003/s | 83 µs | 360 µs |
| `call_json` (`Transfer`) | 64 threads | 130,308/s | 444 µs | 1.48 ms |

### Shadow mode & live `hot_swap` under active traffic (`outstanding=64`)

| Scenario | Result |
|---|---|
| `shadow-e2e` (v1 primary + v2 shadow) | **300,124 ops/s** vs. 590,687 single (50.8%), p50 **204 µs**, p99 **339 µs**, 990,941 matches, 0 mismatches |
| `live-hotswap` (584,743 ops during swap) | precompile **10.11 ms** off-lock, swap **188 µs**, p99 **229 → 191 µs**, max **2.47 ms**, immediate v2 cutover verified |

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
