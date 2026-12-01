# dimeDB Benchmarks

All figures below were collected on **2026-12-01** on a 4-vCPU AMD EPYC 9354P host (Linux 6.12, 16 GiB RAM, ext4). In the tables below, **`outstanding`** is the number of concurrent in-flight requests kept open simultaneously (so `1` = sequential with no group-commit batching, while `64`–`10,000` = concurrent callers sharing `fsync` batches), and **`peak RSS`** is the process's peak physical RAM usage (Resident Set Size). Raw outputs live in [`results/`](results/):

- [`2026-12-01-suite-scale-raw.txt`](results/2026-12-01-suite-scale-raw.txt) — direct in-process `dimeDB` vs. `TigerBeetle` (1M & 10M accounts, 3 reps × 5 s)
- [`2026-12-01-suite-http-raw.txt`](results/2026-12-01-suite-http-raw.txt) — HTTP API `dimeDB` vs. `TigerBeetle` (10k accounts, 2 server vCPUs, 3 reps × 5 s)
- [`2026-12-01-features-raw.txt`](results/2026-12-01-features-raw.txt) — core engine, recovery, replication/feed, lookup, invariants, and capacity limits (5 s each)
- [`2026-12-01-wasm-raw.txt`](results/2026-12-01-wasm-raw.txt) — native vs. `WasmRuntime`, schema-driven `DynamicEngine`, shadow mode under load, and live `hot_swap` (3 s/point)

---

## 1. Direct Scale: dimeDB vs. TigerBeetle (1M & 10M accounts)

Medians of 3 runs (5 s each) running `bench/compare-scale.sh` with 0%, 10%, 50%, and 90% hot-account contention: contended transfers debit a random account (`1..N`) and credit a single hot destination account (`0`), while uncontended transfers move between two distinct random accounts. dimeDB ran with 0 housekeeper stalls across every run (1M accounts: reopen **2.82 s**, peak RSS **658 MiB**; 10M accounts: reopen **4.67 s**, peak RSS **1.38 GiB**).

### 1,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 3,498 | 269 µs | 686 µs | 1,663 | 506 µs | 3.49 ms |
| 0% | 1,000 | 414,239 | 2.23 ms | 5.49 ms | 159,751 | 3.37 ms | 47.61 ms |
| 0% | 10,000 | 420,166 | 22.71 ms | 42.58 ms | 255,918 | 33.72 ms | 72.47 ms |
| 10% | 1 | 3,581 | 259 µs | 693 µs | 1,267 | 541 µs | 6.71 ms |
| 10% | 1,000 | 450,667 | 2.11 ms | 4.00 ms | 173,495 | 3.19 ms | 44.13 ms |
| 10% | 10,000 | 436,018 | 22.01 ms | 46.50 ms | 259,891 | 32.50 ms | 75.29 ms |
| 50% | 1 | 3,562 | 264 µs | 652 µs | 1,557 | 491 µs | 6.09 ms |
| 50% | 1,000 | 462,930 | 2.03 ms | 4.32 ms | 178,112 | 2.92 ms | 44.53 ms |
| 50% | 10,000 | 461,775 | 20.60 ms | 49.91 ms | 285,065 | 31.63 ms | 73.00 ms |
| 90% | 1 | 3,453 | 267 µs | 694 µs | 1,525 | 497 µs | 6.13 ms |
| 90% | 1,000 | 379,647 | 1.72 ms | 4.17 ms | 184,190 | 2.85 ms | 45.53 ms |
| 90% | 10,000 | 513,101 | 18.33 ms | 38.75 ms | 299,615 | 30.74 ms | 70.89 ms |

### 10,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 3,073 | 295 µs | 962 µs | 1,495 | 507 µs | 7.46 ms |
| 0% | 1,000 | 280,609 | 3.38 ms | 5.68 ms | 148,931 | 3.38 ms | 53.43 ms |
| 0% | 10,000 | 269,678 | 34.67 ms | 57.93 ms | 244,799 | 38.01 ms | 80.44 ms |
| 10% | 1 | 3,216 | 291 µs | 741 µs | 1,233 | 558 µs | 9.47 ms |
| 10% | 1,000 | 298,011 | 3.23 ms | 5.62 ms | 139,956 | 3.88 ms | 50.11 ms |
| 10% | 10,000 | 287,696 | 32.81 ms | 53.10 ms | 232,000 | 42.07 ms | 87.06 ms |
| 50% | 1 | 3,649 | 259 µs | 578 µs | 1,089 | 568 µs | 9.51 ms |
| 50% | 1,000 | 338,657 | 2.77 ms | 5.05 ms | 137,951 | 3.98 ms | 46.52 ms |
| 50% | 10,000 | 337,579 | 28.59 ms | 44.54 ms | 232,000 | 39.98 ms | 97.06 ms |
| 90% | 1 | 3,670 | 259 µs | 593 µs | 1,189 | 585 µs | 9.19 ms |
| 90% | 1,000 | 393,329 | 2.44 ms | 4.65 ms | 144,632 | 3.59 ms | 48.67 ms |
| 90% | 10,000 | 379,924 | 25.13 ms | 44.50 ms | 279,832 | 35.11 ms | 66.33 ms |

---

## 2. HTTP API: dimeDB vs. TigerBeetle (10,000 accounts)

Medians of 3 runs (5 s each), server pinned to CPUs 0–1 and load generator to CPUs 2–3 (`bench/compare-http.sh`). Contended `spread-transfer` transfers move from a random account (`1..N`) to hot account `0`; `hot-transfer` moves between the same hot pair (`0 → 1`).

| Scenario | Conns | Rate | Contention | dimeDB ops/s | dimeDB p50 | dimeDB p99 | TigerBeetle ops/s | TigerBeetle p50 | TigerBeetle p99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `read` | 256 | max | — | 164,565 | 1.55 ms | 2.11 ms | 80,708 | 3.03 ms | 5.76 ms |
| `mixed-transfer` (90% R / 10% W) | 256 | max | 0% | 135,121 (13.6k W/s) | 1.63 ms | 6.29 ms | 67,559 (6.8k W/s) | 3.48 ms | 7.99 ms |
| `write-heavy-transfer` (90% W / 10% R) | 256 | max | 0% | 105,192 (94.7k W/s) | 2.21 ms | 5.48 ms | 44,600 (40.1k W/s) | 4.29 ms | 28.59 ms |
| `spread-transfer` | 1 | max | 0% | 2,599 | 368 µs | 771 µs | 1,391 | 664 µs | 1.66 ms |
| `spread-transfer` | 256 | max | 0% | 107,680 | 2.16 ms | 5.92 ms | 44,788 | 4.22 ms | 34.09 ms |
| `spread-transfer` | 256 | max | 10% | 112,858 | 2.11 ms | 5.48 ms | 46,327 | 3.90 ms | 32.10 ms |
| `spread-transfer` | 256 | max | 50% | 116,301 | 2.00 ms | 5.61 ms | 46,566 | 3.86 ms | 32.65 ms |
| `spread-transfer` | 256 | max | 90% | 112,642 | 2.09 ms | 5.45 ms | 48,579 | 3.69 ms | 32.09 ms |
| `hot-transfer` | 256 | max | 100% (pair) | 125,046 | 1.91 ms | 5.03 ms | 52,815 | 3.47 ms | 29.09 ms |
| `spread-transfer` (paced) | 256 | 10,000/s | 0% | 10,000 | 491 µs | 1.73 ms | 10,000 | 1.53 ms | 25.08 ms |

---

## 3. Core Engine, Recovery & Feature Benchmarks

In-process benchmarks from `src/bin/bench.rs` and `replication/src/bin/repl-bench.rs` (5 s per point, disk `flush4k` p50 = 2 µs / p99 = 3 µs on `/tmp`).

### Core workloads (`bench run` & `bench recover`)

| Scenario | Mode / Details | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `hot-transfer` (group) | `outstanding=1` | 35,687/s | 25 µs | 57 µs | batch 1.0 |
| `hot-transfer` (group) | `outstanding=64` | 597,145/s | 93 µs | 304 µs | batch 3.8 |
| `hot-transfer` (group) | `outstanding=1000` | 632,069/s | 1.36 ms | 7.28 ms | batch 3.5 |
| `hot-transfer` (single, no batching) | `outstanding=64` | 47,599/s | 1.29 ms | 2.24 ms | batch 1.0 |
| `rush` (10,000 buyers / 500 seats) | `outstanding=250` | 5.7 ms total | 130 µs | 249 µs | 500 winners verified |
| `reads-transfer` (1M accounts) | concurrent reads + writes | 397,022 W/s | 243 ns (read) | 565 ns (100-read block) | write p50 577 µs |
| `recover` (1M accounts + 1M debits) | `one-log` (1 GiB log) | — | — | — | reopen **405 ms**, 2,144 MB disk |
| `recover` (1M accounts + 1M debits) | `slices` (64 MiB logs) | — | — | — | reopen **377 ms**, 444 MB disk |
| `recover` (1M accounts + 1M debits) | `window` (600 s retry window) | — | — | — | reopen **401 ms**, 441 MB disk |
| `recover` (1M accounts + 1M debits) | `closed` (`Engine::close`) | — | — | — | reopen **269 ms**, 189 MB disk |
| `recover` (1M accounts + 1M debits) | `window-closed` | — | — | — | reopen **238 ms**, 189 MB disk |

### Replication, Change Feed, Lookups, Invariants & Capacity Limits

| Scenario | Mode | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `feed` (`out=64`) | `baseline` | 668,506/s | 77 µs | 397 µs | — |
| `feed` (`out=64`) | `feed` (`Engine::subscribe`) | 583,617/s | 85 µs | 609 µs | 3,788,930 events delivered |
| `replication` (`out=64`) | `standby-chan` | 561,802/s | 104 µs | 419 µs | promote **85 ms**; no primary stall |
| `replication` (`out=64`) | `standby-tcp` (auth token) | 467,799/s | 132 µs | 314 µs | promote **140 ms**; no primary stall |
| `replication` (20k backfill) | `standby-backfill` (auth TCP) | — | — | — | catch-up **24 ms**, promote **240 ms** |
| `lookup` | `memory-hit` | 6,543,476/s | 110 ns | 160 ns | — |
| `lookup` | `miss` | 5,291,542/s | <1 µs | <1 µs | — |
| `lookup` under writes (`out=64`) | `writes-alone` | 621,393/s | 56 µs | 1.04 ms | — |
| `lookup` under writes (`out=64`) | `writes-with-8-lookups` | 129,204 W/s | 69 µs | 9.36 ms | +175,826 cold disk lookups/s concurrently (off writer lock) |
| `invariants` (micro, 200k calls) | `plain` vs. `guarded` | — | 21.5 ns vs. 26.8 ns | — | **+5.4 ns/op** conservation check |
| `invariants` (E2E, `out=64`) | `plain` vs. `guarded` | 513,409 vs. 597,220/s | 123 vs. 92 µs | 242 vs. 439 µs | negligible E2E overhead |
| `limits` (`out=64`) | `steady-bounded` | 538,486/s | 110 µs | 263 µs | `max_rows=1M`, `max_request_ids=10M` |
| `limits` | `reject-too-many-ids` | 40,280/s | 22.6 µs | 55.6 µs | fast `Outcome::TooManyIds` rejection |

---

## 4. WebAssembly Rules, `DynamicEngine`, Shadow Mode & Live Hot-Swap

From `wasm/src/bin/wasm-bench.rs` (3 s per point). `DynamicEngine` is the schema-driven JSON ↔ wire + Wasm engine embedded in Unsworn.

### Pure `check` micro-benchmark (200,000 calls)

| Workload | Native Rust | Wasm (no fuel) | Wasm + fuel |
|---|--:|--:|--:|
| `debit` | 24.5 ns/op (40.80M/s) | 252.1 ns/op (3.97M/s, 10.3×) | 260.1 ns/op (3.85M/s, 10.6×) |
| `transfer` | 27.0 ns/op (37.01M/s) | 441.4 ns/op (2.27M/s, 16.3×) | 454.0 ns/op (2.20M/s, 16.8×) |

### Typed `Engine<App>` E2E: Native Rust vs. `WasmRuntime<App>` (WAL + group commit)

| Workload | Outstanding | Native ops/s (p50) | Wasm ops/s (p50) | Wasm / Native |
|---|--:|--:|--:|--:|
| `debit` | 1 | 35,867 (25 µs) | 35,195 (26 µs) | 98.1% |
| `debit` | 16 | 764,501 (17 µs) | 423,070 (23 µs) | 55.3% |
| `debit` | 64 | 598,670 (99 µs) | 513,145 (114 µs) | 85.7% |
| `debit` | 256 | 709,237 (317 µs) | 546,515 (451 µs) | 77.1% |
| `debit` | 1,000 | 751,064 (1,188 µs) | 527,242 (1,881 µs) | 70.2% |
| `transfer` | 1 | 34,476 (26 µs) | 32,191 (28 µs) | 93.4% |
| `transfer` | 16 | 721,927 (18 µs) | 504,934 (28 µs) | 69.9% |
| `transfer` | 64 | 633,587 (87 µs) | 503,913 (119 µs) | 79.5% |
| `transfer` | 256 | 525,265 (464 µs) | 486,811 (510 µs) | 92.7% |
| `transfer` | 1,000 | 789,468 (1,133 µs) | 570,781 (1,488 µs) | 72.3% |

### Schema-driven `DynamicEngine` (JSON ↔ wire + Wasm)

| Operation | Concurrency | Throughput | p50 | p99 |
|---|--:|--:|--:|--:|
| `get_json` (in-memory read) | 1 thread | 3,470,572/s | 288 ns | — |
| `call_json` idempotent retry | 1 thread | 1,716,298/s | 583 ns | — |
| `call_json` (`Debit`) | 1 thread | 27,938/s | 28 µs | 107 µs |
| `call_json` (`Debit`) | 16 threads | 134,674/s | 97 µs | 427 µs |
| `call_json` (`Debit`) | 64 threads | 157,368/s | 366 µs | 1.22 ms |
| `call_json` (`Transfer`) | 1 thread | 32,375/s | 27 µs | 67 µs |
| `call_json` (`Transfer`) | 16 threads | 142,215/s | 93 µs | 372 µs |
| `call_json` (`Transfer`) | 64 threads | 169,660/s | 309 µs | 1.19 ms |

### Shadow mode & live `hot_swap` under active traffic (`outstanding=64`)

| Scenario | Result |
|---|---|
| `shadow-e2e` (v1 primary + v2 shadow) | **428,416 ops/s** vs. 518,860 single (82.6%), p50 **140 µs**, p99 **281 µs**, 1,436,501 matches, 0 mismatches |
| `live-hotswap` (786,447 ops during swap) | precompile **9.46 ms** off-lock, swap **200 µs**, p99 **177 → 190 µs**, max **795 µs**, immediate v2 cutover verified |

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
