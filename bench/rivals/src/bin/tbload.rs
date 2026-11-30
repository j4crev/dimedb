//! Load for TigerBeetle itself, without HTTP: one client, which gathers what
//! many tasks send into large requests, as TigerBeetle is built for.
//!
//! ```text
//! tbload seed <address> <accounts>
//! tbload run  <address> <accounts> <hot | spread> <outstanding[,..]> <seconds> <balance | plain>
//!             [contention[,..]]
//! ```
//!
//! Each task repeatedly pays one unit from one funded account to another:
//! 0 to 1 (`hot`) or distinct random endpoints (`spread`). `plain` measures
//! just the transfer; `balance` adds an exact-time read of the source balance
//! before acknowledging the payment. Neither the read nor the two legs count
//! as extra transfers.
//!
//! `contention` is the share of `spread` transfers, in percent, that go from a
//! random account to one hot account (0) instead (0). Every listed contention is
//! run at every listed number outstanding, and the ledger is checked once,
//! against all of them.

use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tiger::{Error, LEDGER, MOVE, tiger_id};
use tigerbeetle as tb;

#[path = "../tiger.rs"]
mod tiger;

/// What a seeded account holds: the same as dimeDB's has.
const START: u64 = 1_000_000_000_000;
const WARMUP: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct Plan {
    accounts: u64,
    hot: bool,
    contention: u64,
    balance: bool,
    from: Instant,
    until: Instant,
}

/// What one task did.
#[derive(Default)]
struct Done {
    /// Payments confirmed, warm-up and tail included.
    confirmed: u64,
    /// Microseconds, for those confirmed while measuring.
    latencies: Vec<u64>,
}

async fn pay(client: Arc<tb::Client>, plan: Plan, mut random: u64) -> Result<Done, Error> {
    let mut draw = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut done = Done::default();
    loop {
        let sent = Instant::now();
        if sent >= plan.until {
            return Ok(done);
        }
        let (source, destination) = if plan.hot {
            (0, 1)
        } else if draw() % 100 < plan.contention {
            (1 + draw() % (plan.accounts - 1), 0)
        } else {
            let source = draw() % plan.accounts;
            let other = draw() % (plan.accounts - 1);
            (source, other + u64::from(other >= source))
        };
        let transfer = tb::Transfer {
            id: tb::id(),
            debit_account_id: tiger_id(source),
            credit_account_id: tiger_id(destination),
            amount: 1,
            ledger: LEDGER,
            code: MOVE,
            ..Default::default()
        };
        let made = client.create_transfers(&[transfer]).await?;
        let result = made.first().ok_or("a transfer without a result")?;
        if !matches!(result.status, tb::CreateTransferStatus::Created) {
            return Err(format!("a transfer: {result:?}").into());
        }
        if plan.balance {
            let filter = tb::AccountFilter {
                account_id: tiger_id(source),
                timestamp_min: result.timestamp,
                timestamp_max: result.timestamp,
                limit: 1,
                flags: tb::AccountFilterFlags::Debits,
                ..Default::default()
            };
            let found = client.get_account_balances(filter).await?;
            let then = found.first().ok_or("no balance was recorded")?;
            if then.timestamp != result.timestamp
                || then.debits_posted == 0
                || then.debits_posted > then.credits_posted
            {
                return Err(format!("invalid balance read for account {source}: {then:?}").into());
            }
        }
        done.confirmed += 1;
        let now = Instant::now();
        if now >= plan.from && now < plan.until {
            done.latencies.push((now - sent).as_micros() as u64);
        }
    }
}

/// Stream the funded accounts' posted counters outside the timed window.
/// Opening credits and earlier runs are excluded by comparing two snapshots.
async fn posted(client: &tb::Client, range: Range<u64>) -> Result<(u128, u128), Error> {
    const BATCH: u64 = 8189;
    let (mut debits, mut credits) = (0, 0);
    for start in range.clone().step_by(BATCH as usize) {
        let ids: Vec<_> = (start..start.saturating_add(BATCH).min(range.end))
            .map(tiger_id)
            .collect();
        let found = client.lookup_accounts(&ids).await?;
        if found.len() != ids.len() {
            return Err("missing seeded accounts".into());
        }
        for (id, a) in ids.into_iter().zip(found) {
            if a.id != id
                || a.credits_posted < u128::from(START)
                || a.debits_posted > a.credits_posted
            {
                return Err(format!("invalid funded account {id}").into());
            }
            debits += a.debits_posted;
            credits += a.credits_posted;
        }
    }
    Ok((debits, credits))
}

/// The value `p` percent of the way up a sorted list.
fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

/// Numbers separated by commas.
fn list(text: &str) -> Result<Vec<u64>, Error> {
    let numbers = text
        .split(',')
        .filter(|word| !word.is_empty())
        .map(str::parse)
        .collect::<Result<Vec<u64>, _>>()?;
    if numbers.is_empty() {
        return Err("an empty list".into());
    }
    Ok(numbers)
}

async fn run(
    address: &str,
    accounts: u64,
    scenario: &str,
    levels: Vec<u64>,
    seconds: u64,
    mode: &str,
    contentions: Vec<u64>,
) -> Result<(), Error> {
    if accounts < 2 || seconds == 0 || levels.contains(&0) {
        return Err("need >= 2 accounts, positive seconds and positive outstanding".into());
    }
    let hot = match scenario {
        "hot" => true,
        "spread" => false,
        other => return Err(format!("unknown scenario {other}").into()),
    };
    if contentions.iter().any(|&c| c > 100 || (hot && c != 0)) {
        return Err("contention is 0 to 100, and 0 for hot".into());
    }
    let balance = match mode {
        "balance" => true,
        "plain" => false,
        other => return Err(format!("unknown mode {other}").into()),
    };
    let client = Arc::new(tb::Client::new(0, address)?);
    // For a hot pair check both endpoints separately; for spread check both
    // sides of the entire funded ledger. Each confirmed payment moves 1 unit.
    let groups = if hot {
        vec![(0..1, 1, 0), (1..2, 0, 1)]
    } else {
        vec![(0..accounts, 1, 1)]
    };
    let mut baselines = Vec::new();
    for (range, debit, credit) in groups {
        let before = posted(&client, range.clone()).await?;
        baselines.push((range, debit, credit, before));
    }
    let mode = if balance {
        "with-balance-read"
    } else {
        "plain"
    };
    let mut confirmed = 0u128;
    // Printed only once the ledger has been checked.
    let mut results = Vec::new();
    for &contention in &contentions {
        for &outstanding in &levels {
            let from = Instant::now() + WARMUP;
            let plan = Plan {
                accounts,
                hot,
                contention,
                balance,
                from,
                until: from + Duration::from_secs(seconds),
            };
            let tasks: Vec<_> = (0..outstanding)
                .map(|n| {
                    // Any odd multiplier gives each task a start of its own, never 0.
                    let random = (n + 1).wrapping_mul(0x9e3779b97f4a7c15);
                    tokio::spawn(pay(client.clone(), plan, random))
                })
                .collect();
            let mut all = Done::default();
            for task in tasks {
                let done = task.await??;
                all.confirmed += done.confirmed;
                all.latencies.extend(done.latencies);
            }
            confirmed += u128::from(all.confirmed);
            all.latencies.sort_unstable();
            if all.latencies.is_empty() {
                return Err("nothing was confirmed while measuring".into());
            }
            results.push(format!(
                "RESULT system=tigerbeetle-direct scenario={scenario}-transfer accounts={accounts} contention={contention} mode={mode} outstanding={outstanding} transfers_s={} p50_us={} p99_us={} verified=yes",
                all.latencies.len() as u64 / seconds,
                percentile(&all.latencies, 50),
                percentile(&all.latencies, 99)
            ));
        }
    }
    for (range, debit, credit, before) in baselines {
        let expected = (before.0 + debit * confirmed, before.1 + credit * confirmed);
        let after = posted(&client, range.clone()).await?;
        if after != expected {
            return Err(format!("accounts {range:?}: posted {after:?}, expected {expected:?} after {confirmed} transfers").into());
        }
    }
    for result in results {
        println!("{result}");
    }
    Ok(())
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()?;
    match args[..] {
        ["seed", address, accounts] => {
            let accounts = accounts.parse()?;
            runtime.block_on(async {
                let client = tb::Client::new(0, address)?;
                tiger::seed(&client, accounts, START).await
            })
        }
        [
            "run",
            address,
            accounts,
            scenario,
            outstanding,
            seconds,
            mode,
            ref contention @ ..,
        ] if contention.len() <= 1 => runtime.block_on(run(
            address,
            accounts.parse()?,
            scenario,
            list(outstanding)?,
            seconds.parse()?,
            mode,
            list(contention.first().copied().unwrap_or("0"))?,
        )),
        _ => {
            eprintln!("usage: see the top of tbload.rs");
            std::process::exit(2);
        }
    }
}
