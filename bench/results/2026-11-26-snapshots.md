# Waiting before a flush, and snapshots, 2026-11-26

Same machine as [the HTTP comparison](2026-11-25-http.md): 4 vCPUs, KVM virtual
machine, virtual disk. Only dimeDB was run today. Postgres and Redis figures
quoted here are yesterday's.

## Waiting before a flush: tried and removed

In-process, dimeDB had become slower at 16 and 64 in flight, because the flusher
started on the first command instead of waiting for the others. The fix tried:
wait up to 100 µs for those just answered to ask again, unless more than 128
were expected.

The bar: recover about 90% of the original speed at 16 and 64, no loss at 1, and
no more than about 5% lost over HTTP.

Three variants, run in turn, 3 repetitions of 5 s each
([no wait](2026-11-26-linger-ab-zero-raw.txt),
[wait](2026-11-26-linger-ab-linger-raw.txt),
[yield once](2026-11-26-linger-ab-yield-raw.txt)):

| | No wait | Wait | Yield once |
|---|---:|---:|---:|
| In-process, 1 in flight, changes/s | 5,018 | 4,893 | 4,806 |
| In-process, 16 | 45,171 | 69,669 | 44,277 |
| In-process, 64 | 180,265 | 211,904 | 170,513 |
| Seat rush, 250 in flight, ms | 7.6 | 10.9 | 8.3 |
| HTTP, one account, 64 connections, /s | 84,044 | 71,897 | 76,529 |
| HTTP, one account, 256, /s | 135,247 | 135,716 | 102,976 |
| HTTP, one account at 10,000/s, p50 / p99 ms | 0.33 / 0.57 | 0.42 / 0.69 | 0.31 / 0.52 |

**Waiting met the in-process bar and failed the HTTP one:** 14% less at 64
connections (its runs ranged from 54,281 to 74,026) and about 28% more median
latency at equal load. Yielding fixed nothing. Both were removed. A first full
run with the wait is in
[`2026-11-26-linger-inprocess-raw.txt`](2026-11-26-linger-inprocess-raw.txt) and
[`2026-11-26-linger-http-raw.txt`](2026-11-26-linger-http-raw.txt).

Two corrections to yesterday's account, from today's runs without the wait:

- At 64 in flight the loss against the original 217,943 is about 17% (180,265),
  not the 32% measured yesterday. At 16 it is still about 34%.
- The seat rush at 250 took 7.6 ms today, the same as the original 7.7. The
  13.2 ms reported yesterday was probably noise.

## Snapshots

Logs are now replaced when full, and a background thread turns closed logs into a
snapshot. The server no longer stops when a log fills.

### What it costs over HTTP

Medians of 3 runs of 5 s. "64 MiB" is the default log size, so snapshots happen
during the debit loads. "2 GiB" is a control run the same day with logs too large
to fill. Raw: [64 MiB](2026-11-26-snapshots-http-raw.txt),
[2 GiB](2026-11-26-snapshots-http-biglog-raw.txt).

| Load | 64 MiB logs | 2 GiB logs | Cost | Yesterday's best rival |
|---|---:|---:|---:|---:|
| Reads, 64 connections, /s | 163,779 | 171,639 | within noise or small | 67,104 |
| One account, 256, /s | 112,485 | 128,767 | 13% | 75,314 |
| One account, 1,000, /s | 109,842 | 143,614 | 24% | 88,709 |
| Random accounts, 256, /s | 120,006 | 130,201 | 8% | 54,038 |
| Random accounts, 1,000, /s | 120,402 | 131,168 | 8% | 73,305 |
| One account at 10,000/s, p99 ms | **5.2** | 0.57 | 9× | **1.65** |
| Random accounts at 10,000/s, p99 ms | 1.9 | 0.55 | 3.5× | 2.3 |

**With snapshots running, dimeDB's 99th percentile on one account at 10,000/s is
about three times that of Redis or batched Postgres.** Yesterday's runs, without
snapshots, had dimeDB ahead (0.97 ms).

The rivals never paid the matching cost: Redis's log rewriting was off, and
Postgres was checkpointed just before a 5-second run. So neither day's table is
a like-for-like comparison of long-running servers.

In-process ([raw](2026-11-26-snapshots-inprocess-raw.txt)), with 64 MiB logs:
44,992 changes/s at 16 in flight, 179,809 at 64, 643,867 at 256, 1,084,535 at
1,000. At 1,000 and 10,000 that is about 8% under today's run without snapshots.

### One minute of debits

[`long-run.sh`](../long-run.sh): one account, 256 connections, 60 s, every reply
checked, then `kill -9` and reopen. One run per size
([raw](2026-11-26-long-run-raw.txt)). The balance survived each time.

| Log size | Debits/s | p99 ms | p99.9 ms | Worst ms | Snapshot at end | Disk at end | Peak memory sampled | Reopen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 MiB | 77,177 | 8.5 | 13.0 | 23 | 213 MiB | 245 MiB | 1.33 GiB | 2.1 s |
| 64 MiB | 109,220 | 6.5 | 9.9 | 27 | 283 MiB | 475 MiB | 1.39 GiB | 2.9 s |
| 2 GiB (none) | 130,669 | 3.8 | 6.0 | 26 | none | 4 GiB | 1.12 GiB | 6.0 s |

- **The snapshot grows for as long as the server runs**, even with the same
  10,000 accounts, because it holds every request ID ever accepted. Each one
  therefore takes longer than the last.
- **With 8 MiB logs the housekeeper fell behind:** up to 5 logs were waiting.
  Nothing slows writers down when that happens, so logs can pile up.

### Opening, and the cost of a snapshot

`bench recover`: a million accounts, then a million debits. Medians of 3
([raw](2026-11-26-recover-raw.txt)).

| | Open | On disk |
|---|---:|---:|
| Everything in one 1 GiB log | 1,755 ms | 2 GiB |
| 64 MiB logs and a snapshot | 860 ms | 217 MiB |

A snapshot of that was 89 MiB and took 789 ms (727 to 998).

**The two open times are not a clean comparison.** Every open now writes zeros
over the unused part of the newest log. For an empty database that alone takes
12 ms with 8 MiB logs, 67 ms with 64 MiB and 997 ms with 1 GiB, so much of the
first row is probably zeroing. Replay was not timed by itself.

## Testing

- The crash simulator now covers log replacement, snapshots and removal, with a
  fake directory that can lose unsynced creations, renames and removals.
- All ten planted bugs are found, including four new ones: a new log whose name
  was not synced, an unflushed snapshot, removal before the snapshot was synced,
  and recovery that skips a log.
- 100,000 runs: 99 million operations, 1.45 million recoveries, 3.0 million new
  logs and 1.7 million snapshots, with no violation.

### A bug the long simulation found

The first 100,000-run pass failed on three seeds that the default 1,500 runs
missed. A power cut can leave the last block of a log only partly there. Recovery
did not look at it, and appending its second copy grew the file and brought an
old frame in that block into view. A later open then refused a database as
corrupt, or in one seed recovered a wrong state.

Recovery now writes zeros over everything past the last good batch, to a whole
block. [`recovery_clears_a_partial_last_block`](../../tests/file.rs) fails
without the fix. The faulty logic came from the previous day's recovery code, so
that version probably had the bug too; it was not tested.

### A bug the repeated test runs found

One of ten suite runs failed to reopen a database it had just closed. A process
being started by another test held a copy of the lock file for a moment, which
kept the lock. Closing now releases the lock explicitly.
`reopens_at_once_while_processes_are_starting` failed 225 of 300 opens before the
fix. After it, 30 suite runs had no failure. The benchmarks above were run before
this change, which only affects closing.

## Not shown

- Real power cuts.
- The simulator runs the housekeeper's steps between commits, never overlapping
  one. The overlap is only exercised by the tests on real files and sockets.
- Anything longer than a minute.
- The long run does not report how often a log had to be made while a batch
  waited for it.
