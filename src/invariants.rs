//! Built-in invariants and helpers for common transactional rules:
//! non-negative / bounded balances, conservation across transfers, unique
//! secondary keys, expiring holds (reserve-then-confirm), and per-group quotas.
//!
//! Applications can call these directly in [`crate::Program::check`] and/or
//! enforce them as a safety net in [`crate::Program::check_invariants`] (which
//! `dimedb gen` also generates from `[[invariants]]` in `dimedb.toml`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Debug};

use crate::table::{IndexBy, Row, Table};
use crate::{Decode, Encode};

/// Why a set of writes violated a declared or built-in invariant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvariantError {
    NegativeBalance {
        table: &'static str,
        field: &'static str,
        value: i128,
    },
    OutOfBounds {
        table: &'static str,
        field: &'static str,
        value: i128,
        min: i128,
        max: i128,
    },
    DuplicateKey {
        table: &'static str,
        field: &'static str,
        key: String,
    },
    QuotaExceeded {
        table: &'static str,
        group: String,
        count: usize,
        max: usize,
    },
    HoldViolation {
        table: &'static str,
        reason: &'static str,
    },
    ConservationViolation {
        before: u128,
        after: u128,
    },
}

impl fmt::Display for InvariantError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InvariantError::NegativeBalance {
                table,
                field,
                value,
            } => write!(f, "{table}.{field} cannot be negative ({value})"),
            InvariantError::OutOfBounds {
                table,
                field,
                value,
                min,
                max,
            } => write!(
                f,
                "{table}.{field} = {value} is outside [{min}, {max}]"
            ),
            InvariantError::DuplicateKey { table, field, key } => {
                write!(f, "duplicate unique key {table}.{field} = {key}")
            }
            InvariantError::QuotaExceeded {
                table,
                group,
                count,
                max,
            } => write!(
                f,
                "{table} quota exceeded for group {group}: {count} > {max}"
            ),
            InvariantError::HoldViolation { table, reason } => {
                write!(f, "{table} hold invariant violated: {reason}")
            }
            InvariantError::ConservationViolation { before, after } => {
                write!(f, "conservation violated: sum changed from {before} to {after}")
            }
        }
    }
}

impl std::error::Error for InvariantError {}

/// Ensures a numeric value is `>= 0`.
pub fn check_non_negative(
    table: &'static str,
    field: &'static str,
    value: i128,
) -> Result<(), InvariantError> {
    if value < 0 {
        return Err(InvariantError::NegativeBalance {
            table,
            field,
            value,
        });
    }
    Ok(())
}

/// Ensures a numeric value lies within `[min, max]`.
pub fn check_bounds(
    table: &'static str,
    field: &'static str,
    value: i128,
    min: i128,
    max: i128,
) -> Result<(), InvariantError> {
    if value < min || value > max {
        return Err(InvariantError::OutOfBounds {
            table,
            field,
            value,
            min,
            max,
        });
    }
    Ok(())
}

/// Ensures total value is conserved across a multi-row update (such as a transfer).
pub fn check_conservation(before: u128, after: u128) -> Result<(), InvariantError> {
    if before != after {
        return Err(InvariantError::ConservationViolation { before, after });
    }
    Ok(())
}

/// Debits `amount` from `balance` without underflow.
pub fn debit_balance(
    table: &'static str,
    field: &'static str,
    balance: u64,
    amount: u64,
) -> Result<u64, InvariantError> {
    balance.checked_sub(amount).ok_or(InvariantError::NegativeBalance {
        table,
        field,
        value: i128::from(balance) - i128::from(amount),
    })
}

/// Credits `amount` to `balance` without exceeding `max`.
pub fn credit_balance(
    table: &'static str,
    field: &'static str,
    balance: u64,
    amount: u64,
    max: u64,
) -> Result<u64, InvariantError> {
    let next = i128::from(balance) + i128::from(amount);
    if next > i128::from(max) {
        return Err(InvariantError::OutOfBounds {
            table,
            field,
            value: next,
            min: 0,
            max: i128::from(max),
        });
    }
    Ok(next as u64)
}

/// Transfers `amount` from `from` to `to`, enforcing non-negativity, `max` bound,
/// and exact conservation.
pub fn transfer_balances(
    table: &'static str,
    field: &'static str,
    from: u64,
    to: u64,
    amount: u64,
    max: u64,
) -> Result<(u64, u64), InvariantError> {
    let new_from = debit_balance(table, field, from, amount)?;
    let new_to = credit_balance(table, field, to, amount, max)?;
    check_conservation(
        u128::from(from) + u128::from(to),
        u128::from(new_from) + u128::from(new_to),
    )?;
    Ok((new_from, new_to))
}

/// Verifies that applying `writes` to `table` preserves uniqueness of the
/// indexed key `I::Key` across all rows. Runs in O(W log N) using the table's
/// secondary index.
pub fn check_unique_indexed<K, V, I>(
    table_name: &'static str,
    field_name: &'static str,
    table: &Table<K, V, I>,
    writes: &[&Row<K, V>],
) -> Result<(), InvariantError>
where
    K: Ord + Clone,
    I: IndexBy<V>,
{
    if writes.is_empty() {
        return Ok(());
    }
    // Last write wins per primary key.
    let mut final_writes: BTreeMap<&K, Option<&V>> = BTreeMap::new();
    for row in writes {
        match row {
            Row::Put(k, v) => {
                final_writes.insert(k, Some(v));
            }
            Row::Delete(k) => {
                final_writes.insert(k, None);
            }
        }
    }

    let mut seen_in_batch: BTreeSet<I::Key> = BTreeSet::new();
    for (&pk, &maybe_val) in &final_writes {
        let Some(val) = maybe_val else {
            continue;
        };
        let Some(ukey) = I::key(val) else {
            continue;
        };
        if !seen_in_batch.insert(ukey.clone()) {
            return Err(InvariantError::DuplicateKey {
                table: table_name,
                field: field_name,
                key: format!("{ukey:?}"),
            });
        }
        for (existing_pk, _) in table.find(&ukey) {
            if existing_pk == pk {
                continue;
            }
            // If existing_pk is being deleted or updated to another unique key
            // in the same batch, it no longer conflicts.
            if let Some(&other_final) = final_writes.get(existing_pk) {
                let still_same = other_final
                    .and_then(I::key)
                    .is_some_and(|other_uk| other_uk == ukey);
                if !still_same {
                    continue;
                }
            }
            return Err(InvariantError::DuplicateKey {
                table: table_name,
                field: field_name,
                key: format!("{ukey:?}"),
            });
        }
    }
    Ok(())
}

/// Verifies uniqueness of an arbitrary extracted key `U` without requiring a
/// secondary index (O(N) scan; prefer [`check_unique_indexed`] for large tables).
pub fn check_unique<K, V, I, U, F>(
    table_name: &'static str,
    field_name: &'static str,
    table: &Table<K, V, I>,
    writes: &[&Row<K, V>],
    extract: F,
) -> Result<(), InvariantError>
where
    K: Ord + Clone,
    I: IndexBy<V>,
    U: Ord + Debug,
    F: Fn(&V) -> Option<U>,
{
    if writes.is_empty() {
        return Ok(());
    }
    let mut final_writes: BTreeMap<&K, Option<&V>> = BTreeMap::new();
    for row in writes {
        match row {
            Row::Put(k, v) => {
                final_writes.insert(k, Some(v));
            }
            Row::Delete(k) => {
                final_writes.insert(k, None);
            }
        }
    }
    let mut targets: BTreeSet<U> = BTreeSet::new();
    for &maybe_val in final_writes.values() {
        let Some(val) = maybe_val else { continue };
        let Some(u) = extract(val) else { continue };
        if !targets.insert(u) {
            return Err(InvariantError::DuplicateKey {
                table: table_name,
                field: field_name,
                key: "duplicate in batch".into(),
            });
        }
    }
    if targets.is_empty() {
        return Ok(());
    }
    for (existing_pk, existing_val) in table.iter() {
        if final_writes.contains_key(existing_pk) {
            continue;
        }
        if let Some(u) = extract(existing_val)
            && targets.contains(&u)
        {
            return Err(InvariantError::DuplicateKey {
                table: table_name,
                field: field_name,
                key: format!("{u:?}"),
            });
        }
    }
    Ok(())
}

/// Verifies that after applying `writes`, no group indexed by `I` has more than
/// `max` rows matching `is_active`. Runs in O(W log N + group_size).
pub fn check_quota_indexed<K, V, I, F>(
    table_name: &'static str,
    table: &Table<K, V, I>,
    writes: &[&Row<K, V>],
    max: usize,
    is_active: F,
) -> Result<(), InvariantError>
where
    K: Ord + Clone,
    I: IndexBy<V>,
    F: Fn(&V) -> bool,
{
    if writes.is_empty() {
        return Ok(());
    }
    let mut final_writes: BTreeMap<&K, Option<&V>> = BTreeMap::new();
    for row in writes {
        match row {
            Row::Put(k, v) => {
                final_writes.insert(k, Some(v));
            }
            Row::Delete(k) => {
                final_writes.insert(k, None);
            }
        }
    }

    let mut groups: BTreeSet<I::Key> = BTreeSet::new();
    for &maybe_val in final_writes.values() {
        if let Some(val) = maybe_val
            && is_active(val)
            && let Some(g) = I::key(val)
        {
            groups.insert(g);
        }
    }

    for group in groups {
        let mut count = 0usize;
        for (pk, val) in table.find(&group) {
            if !final_writes.contains_key(pk) && is_active(val) {
                count += 1;
            }
        }
        for &maybe_val in final_writes.values() {
            if let Some(val) = maybe_val
                && is_active(val)
                && I::key(val).as_ref() == Some(&group)
            {
                count += 1;
            }
        }
        if count > max {
            return Err(InvariantError::QuotaExceeded {
                table: table_name,
                group: format!("{group:?}"),
                count,
                max,
            });
        }
    }
    Ok(())
}

/// Verifies that after applying `writes`, no group extracted by `extract` has
/// more than `max` rows matching `is_active` (full-scan fallback when the group
/// field is not the primary `Table` index).
pub fn check_quota<K, V, I, G, E, F>(
    table_name: &'static str,
    table: &Table<K, V, I>,
    writes: &[&Row<K, V>],
    max: usize,
    extract: E,
    is_active: F,
) -> Result<(), InvariantError>
where
    K: Ord + Clone,
    I: IndexBy<V>,
    G: Ord + std::fmt::Debug,
    E: Fn(&V) -> Option<G>,
    F: Fn(&V) -> bool,
{
    if writes.is_empty() {
        return Ok(());
    }
    let mut final_writes: BTreeMap<&K, Option<&V>> = BTreeMap::new();
    for row in writes {
        match row {
            Row::Put(k, v) => {
                final_writes.insert(k, Some(v));
            }
            Row::Delete(k) => {
                final_writes.insert(k, None);
            }
        }
    }

    let mut groups: BTreeMap<G, usize> = BTreeMap::new();
    for &maybe_val in final_writes.values() {
        if let Some(val) = maybe_val
            && is_active(val)
            && let Some(g) = extract(val)
        {
            *groups.entry(g).or_insert(0) += 1;
        }
    }
    if groups.is_empty() {
        return Ok(());
    }

    for (pk, val) in table.iter() {
        if final_writes.contains_key(pk) || !is_active(val) {
            continue;
        }
        if let Some(g) = extract(val)
            && let Some(cnt) = groups.get_mut(&g)
        {
            *cnt += 1;
        }
    }

    for (group, count) in groups {
        if count > max {
            return Err(InvariantError::QuotaExceeded {
                table: table_name,
                group: format!("{group:?}"),
                count,
                max,
            });
        }
    }
    Ok(())
}

/// A reusable reserve-then-confirm hold state with an expiration timestamp.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub enum Hold<H> {
    #[dimedb(tag = 1)]
    Held { holder: H, until_ms: u64 },
    #[dimedb(tag = 2)]
    Confirmed { holder: H },
}

impl<H> Hold<H> {
    pub fn holder(&self) -> &H {
        match self {
            Hold::Held { holder, .. } | Hold::Confirmed { holder } => holder,
        }
    }

    /// True if confirmed, or if held past `now_ms`.
    pub fn is_live(&self, now_ms: u64) -> bool {
        match self {
            Hold::Held { until_ms, .. } => *until_ms > now_ms,
            Hold::Confirmed { .. } => true,
        }
    }
}

/// Built-in helper: reserves a resource for `holder` for `hold_ms` milliseconds.
pub fn reserve_hold<H: Clone + Eq>(
    table: &'static str,
    current: Option<&Hold<H>>,
    holder: H,
    hold_ms: u64,
    now_ms: u64,
) -> Result<Hold<H>, InvariantError> {
    if hold_ms == 0 {
        return Err(InvariantError::HoldViolation {
            table,
            reason: "hold duration must be positive",
        });
    }
    let until_ms = now_ms.checked_add(hold_ms).ok_or(InvariantError::HoldViolation {
        table,
        reason: "hold expiration overflowed",
    })?;
    if current.is_some_and(|h| h.is_live(now_ms)) {
        return Err(InvariantError::HoldViolation {
            table,
            reason: "resource is already held or confirmed",
        });
    }
    Ok(Hold::Held { holder, until_ms })
}

/// Built-in helper: confirms an active hold owned by `holder`.
pub fn confirm_hold<H: Clone + Eq>(
    table: &'static str,
    current: Option<&Hold<H>>,
    holder: &H,
    now_ms: u64,
) -> Result<Hold<H>, InvariantError> {
    match current {
        Some(Hold::Held {
            holder: h,
            until_ms,
        }) if h == holder && *until_ms > now_ms => Ok(Hold::Confirmed {
            holder: holder.clone(),
        }),
        _ => Err(InvariantError::HoldViolation {
            table,
            reason: "no live hold owned by caller to confirm",
        }),
    }
}

/// Built-in helper: cancels an active hold owned by `holder`.
pub fn cancel_hold<H: Eq>(
    table: &'static str,
    current: Option<&Hold<H>>,
    holder: &H,
    now_ms: u64,
) -> Result<(), InvariantError> {
    match current {
        Some(Hold::Held {
            holder: h,
            until_ms,
        }) if h == holder && *until_ms > now_ms => Ok(()),
        _ => Err(InvariantError::HoldViolation {
            table,
            reason: "no live hold owned by caller to cancel",
        }),
    }
}

/// Validates a hold state transition from `old` to `new` at `now_ms`.
/// Enforces:
/// - confirmed holds cannot be overwritten, reverted, or deleted;
/// - live holds cannot be taken over by a different holder;
/// - newly written `Held` states must expire strictly after `now_ms`.
pub fn check_hold_transition<H: Eq>(
    table: &'static str,
    old: Option<&Hold<H>>,
    new: Option<&Hold<H>>,
    now_ms: u64,
) -> Result<(), InvariantError> {
    if let Some(Hold::Confirmed { .. }) = old {
        return Err(InvariantError::HoldViolation {
            table,
            reason: "confirmed hold cannot be modified or deleted",
        });
    }
    if let Some(Hold::Held {
        holder: old_holder,
        until_ms,
    }) = old
        && *until_ms > now_ms
        && let Some(next) = new
        && next.holder() != old_holder
    {
        return Err(InvariantError::HoldViolation {
            table,
            reason: "live hold cannot be transferred to another holder",
        });
    }
    if let Some(Hold::Held { until_ms, .. }) = new
        && *until_ms <= now_ms
    {
        return Err(InvariantError::HoldViolation {
            table,
            reason: "new hold must expire after now_ms",
        });
    }
    Ok(())
}
