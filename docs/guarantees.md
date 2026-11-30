# Guarantees, Limits, Backups & Upgrades

## What a reply promises

| Reply | Meaning |
|---|---|
| `Done` | The change is flushed and will survive recovery |
| `Rejected` | Nothing changed. What the decision looked at was flushed |
| `KeyExpired` | The request ID is older than the retry window. Nothing changed now |
| `KeyTooNew` | The request ID is too far ahead of the clock. Nothing changed |
| `DiskFull` | The files are at their size limit. Nothing changed |
| `TooManyRows` | The change's rows would pass `Limits::max_rows`. Nothing changed |
| `TooManyIds` | The limit of request IDs held in memory (`Limits::max_request_ids`) is reached. Nothing changed |
| `Unknown` | The disk failed. Reopen and retry the same request ID |

A retried request ID is applied at most once. Reusing the same ID with a
different command is refused. After a failed write, flush, or state save, the
engine accepts no further writes until reopened. These guarantees hold as far as
the disk tells the truth about `fsync`.

## Retry window and lookups

Remembering request IDs is what makes retries safe, and keeping every one
forever uses unbounded memory. With a retry window (`Limits::retry_window_ms`;
demo server `--retry-window`, default 600 s), each request ID must embed its
creation timestamp in its top 48 bits, as a UUIDv7 does. IDs older than the
window are **refused**, so old IDs can be forgotten without ever allowing a
duplicate apply.

A client therefore:
- generates the key when it first decides to perform an action and reuses it on
  every retry;
- needs a clock that is roughly accurate (at most 5 minutes ahead of the server
  and less than the retry window behind);
- on `KeyExpired` (`idempotency_key_expired`), must **not** retry with a new
  key—an earlier attempt may have succeeded. Look the key up instead.

### Looking a request up

`Engine::lookup(id)` / `Engine::lookup_async(id)` (or `GET /requests/{key}` on
the demo HTTP server) reports what became of a request:

| HTTP answer | Meaning |
|---|---|
| `{"state":"applied","status":200,"response":{...}}` | Applied; includes the original reply |
| `{"state":"not_applied","retryable":true}` | Not applied yet; retrying the same key may apply it |
| `{"state":"not_applied","retryable":false}` | Not applied and expired; it will never be applied |
| `{"state":"unknown"}` | Older than the lookup window; no longer on record |

An already-flushed hit in memory is answered immediately without waking the
flusher. An expired key is searched on disk (logs, then `ids-*` files for its
time range). `Engine::lookup_async` runs disk searches on a bounded worker pool
(`Options::max_concurrent_lookups`, default 4); the demo HTTP server also caps
concurrent searches at 4 and returns `503 busy` to excess requests.

### Window costs

- **Memory:** one entry per accepted change within the retry window.
- **Disk:** `ids-*` files for each change within the **lookup window**
  (`Limits::lookup_window_ms`; demo server `--lookup-window`, default 1 hour).

Old `ids-*` files are removed on log rotation, or every second while the disk
limit is reached (so an idle database keeps them until needed). A client whose
clock runs ahead keeps an entry up to 5 minutes longer.

A database opened with no retry window (`retry_window_ms: None` / `--retry-window 0`)
keeps every ID forever; a database that has already forgotten IDs refuses to
open without a retry window.

## Disk and capacity limits

### Disk limit

With `Options::disk_limit` (demo server `--disk-limit-mb`, off by default), new
changes are refused with `DiskFull` (HTTP 507) while the files—plus headroom for
one more log and twice the last slice—would exceed the limit. Retries, refusals,
reads, and lookups still work, and writes resume as `ids-*` files expire. The
limit is checked on log close, so a burst can overshoot by up to one log.

### Capacity limits

Two memory limits (both off by default in `dimedb` core; enabled by default in
Unsworn's embedded mode) prevent unbounded growth:

| Limit | Demo server flag | Refuses (HTTP 507) |
|---|---|---|
| `Limits::max_rows`: total rows across all tables | `--max-rows` | Any change that would leave more rows than the limit and more than currently exist (`TooManyRows`) |
| `Limits::max_request_ids`: request IDs held in memory | `--max-request-ids` | Any new change while that many IDs are held (`TooManyIds`) |

A refusal changes nothing and is not stored, so retrying the same key is
re-evaluated. Retries of accepted requests, program rejections, reads, and
lookups continue to work. Changes that add no rows (or delete rows) still pass
`max_rows`; `max_request_ids` refuses them too.

With a retry window, IDs are evicted in 1/32nd-window buckets, so an ID may
count slightly longer than the window before writes resume. Neither limit is
enforced during recovery: reopening with a lower limit keeps existing data and
only refuses further growth.

## Backups

```rust
let copied = db.backup("backups/monday".as_ref())?;
```

`db.backup(path)` copies the running database to a new directory (which must not
exist yet):

- Contains everything acknowledged before the call, and possibly some changes
  committed during the copy.
- Written to `<path>.partial` and atomically renamed to `path` once durable. A
  crash leaves `<path>.partial` behind, which must be removed before retrying
  the same target path.
- Starts a new log. Reads and writes continue, but state slicing pauses during
  the copy, so a long backup can eventually throttle writers
  (`Options::max_pending_logs`).
- To restore: stop the process, move the backup into place, and open it with the
  same `Program::VERSION` (and a retry window if one was enabled).
- **Restoring goes back in time.** Changes after the backup—and their request
  IDs—are gone, so retrying a post-backup key can apply it again and a lookup
  may report it as not applied.

## Changing the program

- **Rule-only changes (same wire format):** with [`dimedb-wasm`](schema-and-wasm.md#webassembly-rules-hot-swap-and-shadow-mode),
  compile the new Wasm module off-lock (`CompiledRules::compile`) and hot-swap
  it via `Engine::set_checker` (or `ConsensusNode::swap_rules` in a cluster)—no
  restart, no `Engine::close`, and all state stays in memory. Use
  `shadow_checker` beforehand to compare live verdicts.
- **Wire-format / schema changes:** run `dimedb diff` / `dimedb plan` to check
  compatibility, then raise [`Program::VERSION`](../src/program.rs) (if you use
  `dimedb.toml` + `dimedb gen --lang rust`, bump `[app] version` and wire
  `const VERSION: u32 = schema::VERSION;`; if you use `DynamicEngine`, you
  never implement `Program` in Rust — see
  [Three ways to define a schema](schema-and-wasm.md#three-ways-to-define-a-schema)):

1. Raise `Program::VERSION`.
2. Implement `upgrade_state` and `upgrade_reply` to read what the earlier
   version wrote.
3. Stop the old release cleanly with `Engine::close` and verify it returns `Ok`.
4. Start the new release.

Constraints:
- **Log entries are never converted.** A new version only upgrades an earlier
  version's whole state (`whole-*`) and stored replies.
- A database not closed cleanly cannot be opened by the new version—reopen it
  with the old version and call `close` first.
- Once opened by the new version, earlier versions can no longer open it. Make a
  backup first if you need rollback.
- With a lookup window, `ids-*` files from the old version remain until they
  expire, so `upgrade_reply` must handle every version whose ID files may still
  exist.
- Keep command encodings compatible so retries of pre-upgrade requests aren't
  rejected as ID reuse.
- The first save after an upgrade writes a full pass immediately.

(Note: the demo HTTP server and axum example do not call `close` on shutdown
yet.)

## Missing, and known limits

See [the roadmap](roadmap.md) for what we plan to address and what is an
intentional trade-off.

- **Request IDs without a retry window** grow without bound in memory and in
  `ids-*` files. With `Limits::retry_window_ms`, only the newest few seconds of
  IDs stay hot in RAM while older buckets in the window are compacted into
  ~2 bytes/ID Bloom filters backed by `ids-*` files on disk. Use
  `Limits::max_request_ids` as a hard cap.
- **ID files grow with the lookup window** and write rate. Set
  `Options::disk_limit` (`--disk-limit-mb`) to cap disk usage.
- **Expired key lookups scan logs** and slow down as `ids-*` files accumulate.
- **Saving the state writes `1 / pass_logs` of all rows per log**, whether or
  not they changed (~76 MiB per log for 10 million 32-byte accounts).
- **Clock jumps:** if the server's clock jumps ahead by more than the retry
  window, keys are refused as expired until real time catches up with the newest
  stored timestamp (persisted on accept or expiry refusal).
- **Housekeeper backpressure:** once more than `Options::max_pending_logs` (4)
  closed logs await housekeeping, the flusher blocks writers and lookups (not
  library reads). Setting `None` disables backpressure and lets logs accumulate.
- **Memory overhead:** all data must fit in memory (`Table` uses an `Arc`-node
  Copy-on-Write B+-tree so writer and readers share ~99.98% of nodes, keeping
  state overhead near ~1.01× instead of 2×), plus the slice being written;
  open/close also buffer a whole file when present. `Limits::max_rows` caps row
  count, not byte size.
- **State must be tables.** Counters are single-row tables (`Table<(), u64>`);
  lists are tables keyed by position.
- **Layout fingerprints** catch derived format changes, but hand-written
  `Encode`/`Decode` implementations that leave `LAYOUT_HASH` at `0` are not
  checked automatically.
- **Closing waits for an in-progress save** and writes the whole state
  (1.2–1.5 s for 10 million accounts).
- **Full batches** make submitters wait for the disk or housekeeper (in the demo
  HTTP server, that delays reads too). Library `Engine::read` calls are
  lock-free (`Arc` pointer load) and never stall publishing or write replies.
- **No built-in TLS, HTTP/2, HTTP auth, or in-engine SQL.** Both
  `dimedb-replication` and `dimedb-consensus` require a pre-shared `auth_token`
  off loopback, and non-loopback peer traffic should run over an encrypted
  tunnel (WireGuard, Tailscale, SSH, or a TLS proxy). The demo HTTP server and
  axum example do not expose backups or replication yet.
