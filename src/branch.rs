//! Ephemeral Copy-on-Write branches over a live [`crate::Engine`] snapshot.
//!
//! A [`Branch`] pins an immutable point-in-time [`Snapshot`] of the engine's
//! state in O(1) time without affecting the live writer or triggering a full
//! deep copy. All mutations applied through [`Branch::call`] or
//! [`Branch::call_with_writes`] stay strictly inside the branch's in-memory
//! Copy-on-Write overlay—never touching the production WAL, publisher, live
//! change feed, or Raft log.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::core::{Checker, Limits, Outcome, Snapshot, hash_command, key_time};
use crate::engine::{Lookup, LookupError};
use crate::program::{Program, Verdict, Write};
use crate::store::Recorded;
use crate::table::Tables;

/// Optional lookup hook into the base engine's pre-fork request-ID table.
///
/// Returns `Ok(Some(rec))` only for requests committed with `rec.seq <= base_seq`.
pub(crate) type BaseIdLookup<R> =
    Arc<dyn Fn(u128) -> Result<Option<Recorded<R>>, LookupError> + Send + Sync>;

/// Options controlling a [`Branch`]'s behavior.
#[derive(Debug, Clone, Copy, Default)]
pub struct BranchOptions {
    /// When `true`, [`Branch::call`] also consults the base engine's pre-fork
    /// request-ID table on a branch-local miss (ensuring retries of pre-fork
    /// production `request_id`s return their original outcome or `IdConflict`).
    ///
    /// Defaults to `false` so concurrent branches never contend on the live
    /// engine's writer mutex when executing fresh branch-local `request_id`s.
    /// [`Branch::lookup`] always falls back to pre-fork base records regardless
    /// of this flag.
    pub check_base_ids: bool,
}

/// An isolated, ephemeral in-memory Copy-on-Write branch forked from an
/// [`crate::Engine`] snapshot.
pub struct Branch<P: Program> {
    base_seq: u64,
    seq: u64,
    state: P::State,
    total_rows: u64,
    limits: Limits,
    ids: HashMap<u128, Recorded<P::Reply>>,
    base_lookup: Option<BaseIdLookup<P::Reply>>,
    checker: Option<Checker<P>>,
    options: BranchOptions,
    last_now_ms: u64,
}

impl<P: Program> Branch<P> {
    /// Creates an ephemeral CoW branch over an existing [`Snapshot`].
    pub(crate) fn from_snapshot(
        snap: &Snapshot<P>,
        limits: Limits,
        base_lookup: Option<BaseIdLookup<P::Reply>>,
        options: BranchOptions,
    ) -> Self {
        let state = snap.state.fork_overlay();
        let total_rows = P::State::TAGS
            .iter()
            .map(|&tag| state.rows_in(tag) as u64)
            .sum();
        Branch {
            base_seq: snap.seq,
            seq: snap.seq,
            state,
            total_rows,
            limits,
            ids: HashMap::new(),
            base_lookup,
            checker: None,
            options,
            last_now_ms: 0,
        }
    }

    /// Creates a standalone branch over an in-memory `state` at `base_seq`
    /// (useful for deterministic tests or forked state without an `Engine`).
    pub fn from_state(state: &P::State, base_seq: u64, limits: Limits) -> Self {
        let forked = state.fork_overlay();
        let total_rows = P::State::TAGS
            .iter()
            .map(|&tag| forked.rows_in(tag) as u64)
            .sum();
        Branch {
            base_seq,
            seq: base_seq,
            state: forked,
            total_rows,
            limits,
            ids: HashMap::new(),
            base_lookup: None,
            checker: None,
            options: BranchOptions::default(),
            last_now_ms: 0,
        }
    }

    /// The base engine sequence number this branch was forked from.
    #[inline]
    pub fn base_seq(&self) -> u64 {
        self.base_seq
    }

    /// The current logical sequence number inside this branch (`base_seq` + accepted calls).
    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Read-only view of the branch's state (overlay merged over the pinned base snapshot).
    #[inline]
    pub fn state(&self) -> &P::State {
        &self.state
    }

    /// Effective limits inherited from the base engine.
    #[inline]
    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// Total live rows currently visible in this branch across all tables.
    #[inline]
    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Number of distinct request IDs recorded in this branch's local deduplication table.
    #[inline]
    pub fn local_request_id_count(&self) -> usize {
        self.ids.len()
    }

    /// Replaces the rule evaluator used by [`Branch::call`] / [`Branch::call_with_writes`].
    /// Pass `None` to use the compiled [`Program::check`].
    pub fn set_checker(&mut self, checker: Option<Checker<P>>) {
        self.checker = checker;
    }

    /// Forks a nested child branch from this branch's current state.
    ///
    /// Shares the same O(1) read-only base snapshot pin and copies only the
    /// branch's small delta overlay and branch-local request-ID map. Note that
    /// any custom runtime [`Checker`] is not cloned and must be re-attached via
    /// [`Branch::set_checker`] if needed.
    pub fn fork(&self) -> Self {
        Branch {
            base_seq: self.base_seq,
            seq: self.seq,
            state: self.state.fork_overlay(),
            total_rows: self.total_rows,
            limits: self.limits,
            ids: self.ids.clone(),
            base_lookup: self.base_lookup.clone(),
            checker: None,
            options: self.options,
            last_now_ms: self.last_now_ms,
        }
    }

    /// Returns every row `Put` / `Delete` currently staged in this branch's
    /// Copy-on-Write overlay in O(Δ) time.
    pub fn diff(&self) -> Vec<Write<P>> {
        self.state.overlay_writes()
    }

    /// Executes a command against this branch using the system wall clock.
    pub fn call(&mut self, request_id: u128, command: &P::Command) -> Outcome<P::Reply> {
        let now_ms = wall_clock_ms();
        self.call_with_writes(request_id, command, now_ms).0
    }

    /// Executes a command against this branch at explicit timestamp `now_ms`,
    /// returning `(outcome, applied_writes)`.
    ///
    /// On [`Outcome::Done`] for a newly accepted command, `applied_writes`
    /// contains the exact row mutations applied to the branch overlay (useful
    /// for synchronous downstream mirrors). On retries or rejections,
    /// `applied_writes` is empty.
    pub fn call_with_writes(
        &mut self,
        request_id: u128,
        command: &P::Command,
        now_ms: u64,
    ) -> (Outcome<P::Reply>, Vec<Write<P>>) {
        self.last_now_ms = self.last_now_ms.max(now_ms);
        let cmd_hash = hash_command(command);

        // 1. Check branch-local request IDs (at-most-once retry deduplication).
        if let Some(seen) = self.ids.get(&request_id) {
            return if seen.command_hash == cmd_hash {
                (Outcome::Done(seen.reply.clone()), Vec::new())
            } else {
                (Outcome::IdConflict, Vec::new())
            };
        }

        // 2. Optionally check pre-fork base engine request IDs.
        if self.options.check_base_ids
            && let Some(ref lookup_fn) = self.base_lookup
        {
            match lookup_fn(request_id) {
                Ok(Some(seen)) if seen.seq <= self.base_seq => {
                    return if seen.command_hash == cmd_hash {
                        (Outcome::Done(seen.reply), Vec::new())
                    } else {
                        (Outcome::IdConflict, Vec::new())
                    };
                }
                Ok(_) => {}
                Err(_) => return (Outcome::Unknown, Vec::new()),
            }
        }

        // 3. Enforce retry-window timestamp bounds when configured.
        if let Some(window) = self.limits.retry_window_ms {
            let made = key_time(request_id);
            if made > self.last_now_ms.saturating_add(self.limits.key_skew_ms) {
                return (Outcome::KeyTooNew, Vec::new());
            }
            let oldest = self.last_now_ms.saturating_sub(window);
            if made < oldest {
                return (Outcome::KeyExpired, Vec::new());
            }
        }

        // 4. Enforce branch-local request-ID memory cap if configured.
        if let Some(max_ids) = self.limits.max_request_ids
            && (self.ids.len() as u64) >= max_ids
        {
            return (Outcome::TooManyIds, Vec::new());
        }

        // 5. Evaluate command rules and invariants against the branch state.
        let verdict = match self.checker.as_mut() {
            Some(checker) => checker(&self.state, command, self.last_now_ms),
            None => P::check(&self.state, command, self.last_now_ms),
        };
        let (writes, reply) = match verdict {
            Verdict::Accept(writes, reply) => (writes, reply),
            Verdict::Reject(reply) => return (Outcome::Rejected(reply), Vec::new()),
        };

        if let Some(rejected) = P::check_invariants(&self.state, &writes, self.last_now_ms) {
            return (Outcome::Rejected(rejected), Vec::new());
        }

        // 6. Compute net row delta and enforce `Limits::max_rows`.
        let mut net_delta: i64 = 0;
        for w in &writes {
            net_delta = net_delta.saturating_add(self.state.row_delta(w));
        }
        if let Some(max_rows) = self.limits.max_rows
            && net_delta > 0
            && self.total_rows.saturating_add(net_delta as u64) > max_rows
        {
            return (Outcome::TooManyRows, Vec::new());
        }

        // 7. Apply writes to the branch's CoW overlay and record `request_id`.
        let mut applied_delta: i64 = 0;
        for w in &writes {
            applied_delta += self.state.row_delta(w);
            self.state.apply(w);
        }
        if applied_delta >= 0 {
            self.total_rows = self.total_rows.saturating_add(applied_delta as u64);
        } else {
            self.total_rows = self.total_rows.saturating_sub(applied_delta.unsigned_abs());
        }
        self.seq = self.seq.saturating_add(1);
        self.ids.insert(
            request_id,
            Recorded {
                command_hash: cmd_hash,
                seq: self.seq,
                reply: reply.clone(),
            },
        );
        (Outcome::Done(reply), writes)
    }

    /// Looks up the outcome of `request_id` in this branch (checking branch-local
    /// records first, then falling back to pre-fork base records with `seq <= base_seq`).
    pub fn lookup(&self, request_id: u128) -> Result<Lookup<P::Reply>, LookupError> {
        if let Some(seen) = self.ids.get(&request_id) {
            return Ok(Lookup::Done(seen.reply.clone()));
        }
        if let Some(ref lookup_fn) = self.base_lookup
            && let Some(seen) = lookup_fn(request_id)?
            && seen.seq <= self.base_seq
        {
            return Ok(Lookup::Done(seen.reply));
        }
        if let Some(window) = self.limits.retry_window_ms {
            let now = self.last_now_ms.max(wall_clock_ms());
            let made = key_time(request_id);
            let lookup_win = self.limits.lookup_window_ms.unwrap_or(window).max(window);
            if made < now.saturating_sub(lookup_win) {
                return Ok(Lookup::Forgotten);
            }
            if made < now.saturating_sub(window) {
                return Ok(Lookup::Never);
            }
        }
        Ok(Lookup::NotYet)
    }
}

fn wall_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
