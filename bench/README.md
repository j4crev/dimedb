# dimeDB Benchmarks

All figures below were collected on **2026-11-28** on a 4-vCPU AMD EPYC 9354P host (Linux 6.12, 16 GiB RAM, ext4). Raw outputs live in [`results/`](results/):

- [`2026-11-28-suite-scale-raw.txt`](results/2026-11-28-suite-scale-raw.txt) — direct in-process `dimeDB` vs. `TigerBeetle` (1M & 10M accounts, 3 reps × 5 s)
- [`2026-11-28-suite-http-raw.txt`](results/2026-11-28-suite-http-raw.txt) — HTTP API `dimeDB` vs. `TigerBeetle` (10k accounts, 2 server vCPUs, 3 reps × 5 s)
- [`2026-11-28-features-raw.txt`](results/2026-11-28-features-raw.txt) — core engine, recovery, replication/feed, lookup, invariants, and capacity limits (5 s each)
- [`2026-11-28-wasm-raw.txt`](results/2026-11-28-wasm-raw.txt) — native vs. `WasmRuntime`, schema-driven `DynamicEngine`, shadow mode under load, and live `hot_swap` (3 s/point)

---

## 1. Direct Scale: dimeDB vs. TigerBeetle (1M & 10M accounts)

Medians of 3 runs (5 s each), transfers between accounts with 0%, 10%, 50%, and 90% hot-pair contention (`bench/compare-scale.sh`). dimeDB ran with 0 housekeeper stalls across every run (1M accounts: reopen **4.39 s**, peak RSS **3.44 GiB**; 10M accounts: reopen **5.70 s**, peak RSS **5.27 GiB**).

### 1,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 4,361 | 220 µs | 361 µs | 1,841 | 456 µs | 3.47 ms |
| 0% | 1,000 | 463,226 | 1.86 ms | 5.42 ms | 182,474 | 2.91 ms | 42.77 ms |
| 0% | 10,000 | 461,962 | 19.28 ms | 67.23 ms | 302,766 | 30.23 ms | 61.88 ms |
| 10% | 1 | 4,522 | 213 µs | 333 µs | 1,847 | 424 µs | 5.33 ms |
| 10% | 1,000 | 504,412 | 1.72 ms | 6.77 ms | 177,053 | 2.95 ms | 46.14 ms |
| 10% | 10,000 | 479,570 | 19.58 ms | 59.85 ms | 291,843 | 30.09 ms | 64.47 ms |
| 50% | 1 | 4,180 | 228 µs | 406 µs | 1,880 | 411 µs | 4.89 ms |
| 50% | 1,000 | 588,374 | 1.49 ms | 6.16 ms | 207,073 | 2.31 ms | 42.69 ms |
| 50% | 10,000 | 645,428 | 15.13 ms | 38.00 ms | 384,100 | 23.81 ms | 56.96 ms |
| 90% | 1 | 4,677 | 205 µs | 328 µs | 1,658 | 422 µs | 5.47 ms |
| 90% | 1,000 | 770,308 | 1.05 ms | 8.37 ms | 244,273 | 2.07 ms | 37.51 ms |
| 90% | 10,000 | 755,694 | 11.18 ms | 52.89 ms | 428,230 | 21.65 ms | 48.55 ms |

### 10,000,000 accounts

| Contention | Outstanding | dimeDB transfers/s | dimeDB p50 | dimeDB p99 | TigerBeetle transfers/s | TigerBeetle p50 | TigerBeetle p99 |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 0% | 1 | 4,436 | 215 µs | 345 µs | 1,630 | 448 µs | 7.61 ms |
| 0% | 1,000 | 323,367 | 2.67 ms | 11.36 ms | 163,773 | 2.90 ms | 47.15 ms |
| 0% | 10,000 | 361,029 | 26.39 ms | 62.50 ms | 256,164 | 37.74 ms | 75.10 ms |
| 10% | 1 | 4,411 | 216 µs | 358 µs | 1,517 | 427 µs | 8.87 ms |
| 10% | 1,000 | 335,251 | 2.60 ms | 8.31 ms | 159,835 | 3.29 ms | 44.14 ms |
| 10% | 10,000 | 363,690 | 25.62 ms | 62.50 ms | 253,152 | 37.37 ms | 92.83 ms |
| 50% | 1 | 4,500 | 213 µs | 337 µs | 1,606 | 415 µs | 8.04 ms |
| 50% | 1,000 | 446,388 | 1.90 ms | 10.53 ms | 185,285 | 2.70 ms | 43.72 ms |
| 50% | 10,000 | 527,262 | 17.75 ms | 54.71 ms | 343,020 | 26.60 ms | 59.83 ms |
| 90% | 1 | 4,501 | 211 µs | 355 µs | 1,608 | 426 µs | 9.00 ms |
| 90% | 1,000 | 682,996 | 1.19 ms | 8.91 ms | 216,949 | 2.25 ms | 37.77 ms |
| 90% | 10,000 | 719,257 | 11.52 ms | 62.56 ms | 460,126 | 19.89 ms | 46.14 ms |

---

## 2. HTTP API: dimeDB vs. TigerBeetle (10,000 accounts)

Medians of 3 runs (5 s each), server pinned to CPUs 0–1 and load generator to CPUs 2–3 (`bench/compare-http.sh`).

| Scenario | Conns | Rate | Contention | dimeDB ops/s | dimeDB p50 | dimeDB p99 | TigerBeetle ops/s | TigerBeetle p50 | TigerBeetle p99 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `read` | 256 | max | — | 168,936 | 1.49 ms | 2.01 ms | 81,130 | 2.98 ms | 5.74 ms |
| `mixed-transfer` (90% R / 10% W) | 256 | max | 0% | 147,045 (14.7k W/s) | 1.52 ms | 5.56 ms | 77,398 (7.7k W/s) | 3.07 ms | 7.00 ms |
| `spread-transfer` | 1 | max | 0% | 3,474 | 278 µs | 452 µs | 1,618 | 584 µs | 1.14 ms |
| `spread-transfer` | 256 | max | 0% | 120,064 | 1.96 ms | 5.62 ms | 48,739 | 3.84 ms | 30.08 ms |
| `spread-transfer` | 256 | max | 10% | 121,039 | 1.95 ms | 5.17 ms | 45,893 | 3.88 ms | 32.03 ms |
| `spread-transfer` | 256 | max | 50% | 119,135 | 1.95 ms | 5.57 ms | 48,533 | 3.76 ms | 28.51 ms |
| `spread-transfer` | 256 | max | 90% | 119,098 | 1.97 ms | 5.77 ms | 51,472 | 3.44 ms | 29.01 ms |
| `hot-transfer` | 256 | max | 100% | 130,540 | 1.83 ms | 5.11 ms | 55,581 | 3.24 ms | 27.06 ms |
| `spread-transfer` (paced) | 256 | 10,000/s | 0% | 10,000 | 400 µs | 2.00 ms | 10,000 | 1.10 ms | 16.33 ms |

---

## 3. Core Engine, Recovery & Feature Benchmarks

In-process benchmarks from `src/bin/bench.rs` (5 s per point, disk `flush4k` p50/p99 = 2 µs on `/tmp`).

### Core workloads (`bench run` & `bench recover`)

| Scenario | Mode / Details | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `hot-transfer` (group) | `outstanding=1` | 35,043/s | 25 µs | 53 µs | batch 1.0 |
| `hot-transfer` (group) | `outstanding=64` | 793,154/s | 63 µs | 241 µs | batch 4.4 |
| `hot-transfer` (group) | `outstanding=1000` | 883,949/s | 992 µs | 2.75 ms | batch 4.6 |
| `hot-transfer` (single, no batching) | `outstanding=64` | 45,520/s | 1.27 ms | 2.17 ms | batch 1.0 |
| `rush` (10,000 buyers / 500 seats) | `outstanding=250` | 3.9 ms total | 92 µs | 162 µs | 500 winners verified |
| `reads-transfer` (1M accounts) | concurrent reads + writes | 925,000 W/s | 511 ns (read) | 1,147 ns (100-read block) | write p50 235 µs |
| `recover` (1M accounts + 1M debits) | `one-log` (1 GiB log) | — | — | — | reopen **967 ms**, 2,048 MB disk |
| `recover` (1M accounts + 1M debits) | `slices` (64 MiB logs) | — | — | — | reopen **580 ms**, 436 MB disk |
| `recover` (1M accounts + 1M debits) | `window` (600 s retry window) | — | — | — | reopen **501 ms**, 432 MB disk |
| `recover` (1M accounts + 1M debits) | `closed` (`Engine::close`) | — | — | — | reopen **360 ms**, 180 MB disk |
| `recover` (1M accounts + 1M debits) | `window-closed` | — | — | — | reopen **365 ms**, 180 MB disk |

### Replication, Change Feed, Lookups, Invariants & Capacity Limits

| Scenario | Mode | Throughput | p50 | p99 | Notes |
|---|---|--:|--:|--:|---|
| `replication` (`out=64`) | `baseline` | 579,827/s | 109 µs | 275 µs | — |
| `replication` (`out=64`) | `feed` (`Engine::subscribe`) | 787,937/s | 73 µs | 212 µs | 4,859,687 events delivered |
| `replication` (`out=64`) | `standby-chan` | 660,965/s | 90 µs | 253 µs | promote **115 ms**; no primary stall |
| `replication` (`out=64`) | `standby-tcp` (auth token) | 916,616/s | 56 µs | 187 µs | promote **54 ms**; no primary stall |
| `replication` (20k backfill) | `standby-backfill` (auth TCP) | — | — | — | catch-up **149 ms**, promote **273 ms** |
| `lookup` | `memory-hit` | 44,152/s | 20.6 µs | 38.1 µs | — |
| `lookup` | `miss` | 5,035,890/s | <1 µs | <1 µs | — |
| `lookup` under writes (`out=64`) | `writes-alone` | 374,754/s | 93 µs | 1.25 ms | — |
| `lookup` under writes (`out=64`) | `writes-with-8-lookups` | 792,567 W/s | 57 µs | 249 µs | +132,169 lookups/s concurrently |
| `invariants` (micro, 200k calls) | `plain` vs. `guarded` | — | 23.9 ns vs. 24.5 ns | — | **+0.6 ns/op** conservation check |
| `invariants` (E2E, `out=64`) | `plain` vs. `guarded` | 582,872 vs. 599,559/s | 101 vs. 104 µs | 287 vs. 257 µs | negligible E2E overhead |
| `limits` (`out=64`) | `steady-bounded` | 692,433/s | 88 µs | 247 µs | `max_rows=1M`, `max_request_ids=10M` |
| `limits` | `reject-too-many-ids` | 45,769/s | 21.4 µs | 36.0 µs | fast `Outcome::TooManyIds` rejection |

---

## 4. WebAssembly Rules, `DynamicEngine`, Shadow Mode & Live Hot-Swap

From `wasm/src/bin/wasm-bench.rs` (3 s per point). `DynamicEngine` is the schema-driven JSON ↔ wire + Wasm engine embedded in Unsworn.

### Pure `check` micro-benchmark (200,000 calls)

| Workload | Native Rust | Wasm (no fuel) | Wasm + fuel |
|---|--:|--:|--:|
| `debit` | 20.4 ns/op (48.98M/s) | 237.6 ns/op (4.21M/s, 11.6×) | 237.6 ns/op (4.21M/s, 11.6×) |
| `transfer` | 21.8 ns/op (45.81M/s) | 418.8 ns/op (2.39M/s, 19.2×) | 429.5 ns/op (2.33M/s, 19.7×) |

### Typed `Engine<App>` E2E: Native Rust vs. `WasmRuntime<App>` (WAL + group commit)

| Workload | Outstanding | Native ops/s (p50) | Wasm ops/s (p50) | Wasm / Native |
|---|--:|--:|--:|--:|
| `debit` | 1 | 39,207 (23 µs) | 38,742 (25 µs) | 98.8% |
| `debit` | 16 | 588,213 (22 µs) | 697,586 (17 µs) | 118.6% |
| `debit` | 64 | 780,853 (77 µs) | 611,716 (99 µs) | 78.3% |
| `debit` | 256 | 735,413 (335 µs) | 560,252 (428 µs) | 76.2% |
| `debit` | 1,000 | 747,515 (1,315 µs) | 569,563 (1,654 µs) | 76.2% |
| `transfer` | 1 | 37,435 (25 µs) | 34,075 (26 µs) | 91.0% |
| `transfer` | 16 | 574,508 (24 µs) | 439,902 (33 µs) | 76.6% |
| `transfer` | 64 | 657,943 (90 µs) | 576,592 (97 µs) | 87.6% |
| `transfer` | 256 | 648,515 (393 µs) | 539,119 (495 µs) | 83.1% |
| `transfer` | 1,000 | 686,469 (1,427 µs) | 638,668 (1,396 µs) | 93.0% |

### Schema-driven `DynamicEngine` (JSON ↔ wire + Wasm)

| Operation | Concurrency | Throughput | p50 | p99 |
|---|--:|--:|--:|--:|
| `get_json` (in-memory read) | 1 thread | 4,067,572/s | 246 ns | — |
| `call_json` idempotent retry | 1 thread | 37,685/s | 26.5 µs | — |
| `call_json` (`Debit`) | 1 thread | 34,943/s | 26 µs | 52 µs |
| `call_json` (`Debit`) | 16 threads | 119,414/s | 120 µs | 344 µs |
| `call_json` (`Debit`) | 64 threads | 122,512/s | 502 µs | 986 µs |
| `call_json` (`Transfer`) | 1 thread | 31,941/s | 27 µs | 60 µs |
| `call_json` (`Transfer`) | 16 threads | 150,893/s | 90 µs | 305 µs |
| `call_json` (`Transfer`) | 64 threads | 181,195/s | 317 µs | 906 µs |

### Shadow mode & live `hot_swap` under active traffic (`outstanding=64`)

| Scenario | Result |
|---|---|
| `shadow-e2e` (v1 primary + v2 shadow) | **424,569 ops/s** vs. 415,691 single (102.1%), p50 **140 µs**, p99 **245 µs**, 1,387,880 matches, 0 mismatches |
| `live-hotswap` (606,162 ops during swap) | precompile **9.16 ms** off-lock, swap **185 µs**, p99 **177 → 192 µs**, max **901 µs**, immediate v2 cutover verified |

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
