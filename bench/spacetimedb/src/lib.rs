//! SpacetimeDB Wasm module for dimeDB comparison benchmarks.
//!
//! Keeps accounts and idempotency records in SpacetimeDB's in-memory tables
//! with WAL durability, enforcing the exact same rules as dimeDB:
//! - CreateAccount, Debit, Credit, Fee, Transfer
//! - At-most-once idempotency by request ID + command hash
//! - Conservation of balances and rejection of invalid/insufficient operations

use spacetimedb::{ReducerContext, Table, reducer, table};

const PER_MILLION: u64 = 1_000_000;

#[table(accessor = account, public)]
pub struct Account {
    #[primary_key]
    pub id: u64,
    pub balance: u64,
    pub debited: u64,
    pub credited: u64,
}

#[table(accessor = request_record, public)]
pub struct RequestRecord {
    #[primary_key]
    pub id: u128,
    pub hash: u128,
    pub balance: u64,
}

fn pack_u128(hi: u64, lo: u64) -> u128 {
    (u128::from(hi) << 64) | u128::from(lo)
}

fn check_idempotency(
    ctx: &ReducerContext,
    req_id: u128,
    hash: u128,
) -> Result<Option<u64>, String> {
    if let Some(existing) = ctx.db.request_record().id().find(req_id) {
        if existing.hash == hash {
            return Ok(Some(existing.balance));
        }
        return Err("idempotency_key_reused".to_string());
    }
    Ok(None)
}

/// Bulk-seed accounts `start..start+count` with `balance` in one transaction.
#[reducer]
pub fn seed_accounts(ctx: &ReducerContext, start: u64, count: u64, balance: u64) {
    let table = ctx.db.account();
    for id in start..start.saturating_add(count) {
        if table.id().find(id).is_none() {
            table.insert(Account {
                id,
                balance,
                debited: 0,
                credited: 0,
            });
        }
    }
}

#[reducer]
pub fn create_account(
    ctx: &ReducerContext,
    req_hi: u64,
    req_lo: u64,
    hash_hi: u64,
    hash_lo: u64,
    account_id: u64,
    balance: u64,
) -> Result<(), String> {
    let req_id = pack_u128(req_hi, req_lo);
    let hash = pack_u128(hash_hi, hash_lo);
    if check_idempotency(ctx, req_id, hash)?.is_some() {
        return Ok(());
    }
    if ctx.db.account().id().find(account_id).is_some() {
        return Err("exists".to_string());
    }
    ctx.db.account().insert(Account {
        id: account_id,
        balance,
        debited: 0,
        credited: 0,
    });
    ctx.db.request_record().insert(RequestRecord {
        id: req_id,
        hash,
        balance,
    });
    Ok(())
}

#[reducer]
pub fn debit(
    ctx: &ReducerContext,
    req_hi: u64,
    req_lo: u64,
    hash_hi: u64,
    hash_lo: u64,
    account_id: u64,
    amount: u64,
) -> Result<(), String> {
    let req_id = pack_u128(req_hi, req_lo);
    let hash = pack_u128(hash_hi, hash_lo);
    if check_idempotency(ctx, req_id, hash)?.is_some() {
        return Ok(());
    }
    if amount == 0 {
        return Err("invalid".to_string());
    }
    let Some(mut acc) = ctx.db.account().id().find(account_id) else {
        return Err("no_such_account".to_string());
    };
    if acc.balance < amount {
        return Err(format!("insufficient:{}", acc.balance));
    }
    acc.balance -= amount;
    acc.debited = acc.debited.saturating_add(amount);
    let new_balance = acc.balance;
    ctx.db.account().id().update(acc);
    ctx.db.request_record().insert(RequestRecord {
        id: req_id,
        hash,
        balance: new_balance,
    });
    Ok(())
}

#[reducer]
pub fn credit(
    ctx: &ReducerContext,
    req_hi: u64,
    req_lo: u64,
    hash_hi: u64,
    hash_lo: u64,
    account_id: u64,
    amount: u64,
) -> Result<(), String> {
    let req_id = pack_u128(req_hi, req_lo);
    let hash = pack_u128(hash_hi, hash_lo);
    if check_idempotency(ctx, req_id, hash)?.is_some() {
        return Ok(());
    }
    if amount == 0 {
        return Err("invalid".to_string());
    }
    let Some(mut acc) = ctx.db.account().id().find(account_id) else {
        return Err("no_such_account".to_string());
    };
    let Some(new_balance) = acc.balance.checked_add(amount) else {
        return Err("invalid".to_string());
    };
    acc.balance = new_balance;
    acc.credited = acc.credited.saturating_add(amount);
    ctx.db.account().id().update(acc);
    ctx.db.request_record().insert(RequestRecord {
        id: req_id,
        hash,
        balance: new_balance,
    });
    Ok(())
}

#[reducer]
pub fn charge_fee(
    ctx: &ReducerContext,
    req_hi: u64,
    req_lo: u64,
    hash_hi: u64,
    hash_lo: u64,
    account_id: u64,
    per_million: u64,
) -> Result<(), String> {
    let req_id = pack_u128(req_hi, req_lo);
    let hash = pack_u128(hash_hi, hash_lo);
    if check_idempotency(ctx, req_id, hash)?.is_some() {
        return Ok(());
    }
    if per_million == 0 || per_million > PER_MILLION {
        return Err("invalid".to_string());
    }
    let Some(mut acc) = ctx.db.account().id().find(account_id) else {
        return Err("no_such_account".to_string());
    };
    let take = ((u128::from(acc.balance) * u128::from(per_million)) / u128::from(PER_MILLION))
        .max(1) as u64;
    if acc.balance < take {
        return Err(format!("insufficient:{}", acc.balance));
    }
    acc.balance -= take;
    acc.debited = acc.debited.saturating_add(take);
    let new_balance = acc.balance;
    ctx.db.account().id().update(acc);
    ctx.db.request_record().insert(RequestRecord {
        id: req_id,
        hash,
        balance: new_balance,
    });
    Ok(())
}

#[reducer]
pub fn transfer(
    ctx: &ReducerContext,
    req_hi: u64,
    req_lo: u64,
    hash_hi: u64,
    hash_lo: u64,
    from: u64,
    to: u64,
    amount: u64,
) -> Result<(), String> {
    let req_id = pack_u128(req_hi, req_lo);
    let hash = pack_u128(hash_hi, hash_lo);
    if check_idempotency(ctx, req_id, hash)?.is_some() {
        return Ok(());
    }
    if from == to || amount == 0 {
        return Err("invalid".to_string());
    }
    let Some(mut src) = ctx.db.account().id().find(from) else {
        return Err("no_such_account".to_string());
    };
    let Some(mut dst) = ctx.db.account().id().find(to) else {
        return Err("no_such_account".to_string());
    };
    if src.balance < amount {
        return Err(format!("insufficient:{}", src.balance));
    }
    let Some(new_dst) = dst.balance.checked_add(amount) else {
        return Err("invalid".to_string());
    };
    src.balance -= amount;
    src.debited = src.debited.saturating_add(amount);
    dst.balance = new_dst;
    dst.credited = dst.credited.saturating_add(amount);
    ctx.db.account().id().update(src);
    ctx.db.account().id().update(dst);
    ctx.db.request_record().insert(RequestRecord {
        id: req_id,
        hash,
        balance: 0,
    });
    Ok(())
}

/// Verifies in one in-memory pass that every account in `start..end` exists,
/// satisfies `balance + debited == start_balance + credited`, and that the
/// range's total debits and credits equal `(expected_debits, expected_credits)`.
#[reducer]
pub fn verify_range(
    ctx: &ReducerContext,
    start: u64,
    end: u64,
    start_balance: u64,
    expected_debits: u64,
    expected_credits: u64,
) -> Result<(), String> {
    let expected_len = end.saturating_sub(start);
    let mut count = 0u64;
    let mut debits = 0u128;
    let mut credits = 0u128;
    if expected_len <= 16 {
        let table = ctx.db.account();
        for id in start..end {
            let Some(acc) = table.id().find(id) else {
                return Err(format!("missing account {id}"));
            };
            if u128::from(acc.balance) + u128::from(acc.debited)
                != u128::from(start_balance) + u128::from(acc.credited)
            {
                return Err(format!(
                    "inconsistent account {}: balance={} debited={} credited={}",
                    acc.id, acc.balance, acc.debited, acc.credited
                ));
            }
            debits += u128::from(acc.debited);
            credits += u128::from(acc.credited);
            count += 1;
        }
    } else {
        for acc in ctx.db.account().iter() {
            if acc.id >= start && acc.id < end {
                if u128::from(acc.balance) + u128::from(acc.debited)
                    != u128::from(start_balance) + u128::from(acc.credited)
                {
                    return Err(format!(
                        "inconsistent account {}: balance={} debited={} credited={}",
                        acc.id, acc.balance, acc.debited, acc.credited
                    ));
                }
                debits += u128::from(acc.debited);
                credits += u128::from(acc.credited);
                count += 1;
            }
        }
    }
    if count != expected_len {
        return Err(format!(
            "range {start}..{end}: got {count} accounts, expected {expected_len}"
        ));
    }
    if debits != u128::from(expected_debits) || credits != u128::from(expected_credits) {
        return Err(format!(
            "range {start}..{end}: posted ({debits}, {credits}), expected ({expected_debits}, {expected_credits})"
        ));
    }
    Ok(())
}
