//! Direct load generator for SpacetimeDB, without the dimeDB HTTP proxy layer:
//! speaks directly to SpacetimeDB's HTTP reducer API (`/v1/database/bench/call/transfer`).
//!
//! ```text
//! stload seed <address> <accounts>
//! stload run  <address> <accounts> <hot | spread> <outstanding[,..]> <seconds> [contention[,..]]
//! ```
//!
//! Each task repeatedly invokes the `transfer` reducer to move 1 unit from one
//! funded account to another: 0 to 1 (`hot`) or distinct random endpoints (`spread`).
//!
//! `contention` is the share of `spread` transfers, in percent, that go from a
//! random account to one hot account (0) instead (0). Every listed contention is
//! run at every listed number outstanding, and the ledger is checked once,
//! against all of them.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use spacetime::{Error, SpacetimeClient, split_u128};

#[path = "../spacetime.rs"]
mod spacetime;

/// What a seeded account holds: the same as dimeDB's has.
const START: u64 = 1_000_000_000_000;
const WARMUP: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct Plan {
    accounts: u64,
    hot: bool,
    contention: u64,
    from: Instant,
    until: Instant,
}

#[derive(Default)]
struct Done {
    confirmed: u64,
    latencies: Vec<u64>,
}

async fn pay(
    client: Arc<SpacetimeClient>,
    next_id: Arc<AtomicU64>,
    plan: Plan,
    mut random: u64,
) -> Result<Done, Error> {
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
        let req_id = u128::from(next_id.fetch_add(1, Ordering::Relaxed));
        let (req_hi, req_lo) = split_u128(req_id);
        // Hash uniquely identifies (source, destination, amount=1).
        let args = format!("[{req_hi},{req_lo},{source},{destination},{source},{destination},1]");
        match client.call_reducer("transfer", args).await? {
            Ok(()) => {}
            Err(msg) => return Err(format!("transfer rejected: {msg}").into()),
        }
        done.confirmed += 1;
        let now = Instant::now();
        if now >= plan.from && now < plan.until {
            done.latencies.push((now - sent).as_micros() as u64);
        }
    }
}

/// Sum posted debits and credits across `range` via SQL in chunks.
async fn posted(client: &SpacetimeClient, range: Range<u64>) -> Result<(u128, u128), Error> {
    const CHUNK: u64 = 10_000;
    let (mut debits, mut credits) = (0u128, 0u128);
    let mut start = range.start;
    while start < range.end {
        let end = start.saturating_add(CHUNK).min(range.end);
        let rows = client
            .sql(&format!(
                "SELECT id, balance, debited, credited FROM account WHERE id >= {start} AND id < {end}"
            ))
            .await?;
        let expected_len = (end - start) as usize;
        if rows.len() != expected_len {
            return Err(format!(
                "range {start}..{end}: got {} accounts, expected {expected_len}",
                rows.len()
            )
            .into());
        }
        for row in rows {
            let id = row[0].as_u64().ok_or("bad id")?;
            let balance = row[1].as_u64().ok_or("bad balance")?;
            let debited = row[2].as_u64().ok_or("bad debited")?;
            let credited = row[3].as_u64().ok_or("bad credited")?;
            if u128::from(balance) + u128::from(debited)
                != u128::from(START) + u128::from(credited)
            {
                return Err(format!(
                    "inconsistent account {id}: balance={balance} debited={debited} credited={credited}"
                )
                .into());
            }
            debits += u128::from(debited);
            credits += u128::from(credited);
        }
        start = end;
    }
    Ok((debits, credits))
}

fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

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
    let max_out = levels.iter().copied().max().unwrap_or(1) as usize;
    let client = Arc::new(SpacetimeClient::connect(address, max_out.min(64)).await?);
    let groups = if hot {
        vec![(0..1, 1u128, 0u128), (1..2, 0u128, 1u128)]
    } else {
        vec![(0..accounts, 1u128, 1u128)]
    };
    let mut baselines = Vec::new();
    for (range, debit, credit) in groups {
        let before = posted(&client, range.clone()).await?;
        baselines.push((range, debit, credit, before));
    }

    let next_id = Arc::new(AtomicU64::new(1));
    let mut confirmed = 0u128;
    let mut results = Vec::new();
    for &contention in &contentions {
        for &outstanding in &levels {
            let from = Instant::now() + WARMUP;
            let plan = Plan {
                accounts,
                hot,
                contention,
                from,
                until: from + Duration::from_secs(seconds),
            };
            let tasks: Vec<_> = (0..outstanding)
                .map(|n| {
                    let random = (n + 1).wrapping_mul(0x9e3779b97f4a7c15);
                    tokio::spawn(pay(client.clone(), next_id.clone(), plan, random))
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
                "RESULT system=spacetimedb-direct scenario={scenario}-transfer accounts={accounts} contention={contention} mode=plain outstanding={outstanding} transfers_s={} p50_us={} p99_us={} verified=yes",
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
            return Err(format!(
                "accounts {range:?}: posted {after:?}, expected {expected:?} after {confirmed} transfers"
            )
            .into());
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
        .enable_all()
        .build()?;
    match args[..] {
        ["seed", address, accounts] => {
            let accounts = accounts.parse()?;
            runtime.block_on(async {
                let client = SpacetimeClient::connect(address, 4).await?;
                client.seed(accounts, START).await
            })
        }
        [
            "run",
            address,
            accounts,
            scenario,
            outstanding,
            seconds,
            ref contention @ ..,
        ] if contention.len() <= 1 => runtime.block_on(run(
            address,
            accounts.parse()?,
            scenario,
            list(outstanding)?,
            seconds.parse()?,
            list(contention.first().copied().unwrap_or("0"))?,
        )),
        _ => {
            eprintln!("usage: see the top of stload.rs");
            std::process::exit(2);
        }
    }
}
