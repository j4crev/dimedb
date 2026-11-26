//! Load for TigerBeetle itself, without HTTP: one client, which gathers what
//! many tasks send into large requests, as TigerBeetle is built for.
//!
//! ```text
//! tbload seed <address> <accounts>
//! tbload run  <address> <accounts> <hot | spread> <outstanding> <seconds> <balance | plain>
//! ```
//!
//! Each of `outstanding` tasks debits 1 from an account, again and again, a
//! transfer at a time: from account 0 (`hot`) or from random ones (`spread`).
//! With `balance` it then asks what the transfer left, which somedb's reply
//! says; `plain` leaves that out. The run fails unless the operator account
//! ends up with exactly what was confirmed.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tiger::{Error, LEDGER, MOVE, OPERATOR, tiger_id};
use tigerbeetle as tb;

#[path = "../tiger.rs"]
mod tiger;

/// What a seeded account holds: the same as somedb's has.
const START: u64 = 1_000_000_000_000;
const WARMUP: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct Plan {
    accounts: u64,
    hot: bool,
    balance: bool,
    from: Instant,
    until: Instant,
}

/// What one task did.
#[derive(Default)]
struct Done {
    /// Debits confirmed, warm-up and tail included.
    confirmed: u64,
    /// Microseconds, for those confirmed while measuring.
    latencies: Vec<u64>,
}

async fn debit(client: Arc<tb::Client>, plan: Plan, mut random: u64) -> Result<Done, Error> {
    let mut done = Done::default();
    loop {
        let sent = Instant::now();
        if sent >= plan.until {
            return Ok(done);
        }
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        let account = if plan.hot { 0 } else { random % plan.accounts };
        let transfer = tb::Transfer {
            id: tb::id(),
            debit_account_id: tiger_id(account),
            credit_account_id: OPERATOR,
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
                account_id: tiger_id(account),
                timestamp_min: result.timestamp,
                timestamp_max: result.timestamp,
                limit: 1,
                flags: tb::AccountFilterFlags::Debits | tb::AccountFilterFlags::Credits,
                ..Default::default()
            };
            let found = client.get_account_balances(filter).await?;
            let then = found.first().ok_or("no balance was recorded")?;
            let left = then.credits_posted - then.debits_posted;
            if left >= u128::from(START) {
                return Err(format!("account {account} was left with {left}").into());
            }
        }
        done.confirmed += 1;
        let now = Instant::now();
        if now >= plan.from && now < plan.until {
            done.latencies.push((now - sent).as_micros() as u64);
        }
    }
}

/// What the operator account has been paid.
async fn paid(client: &tb::Client) -> Result<u128, Error> {
    let found = client.lookup_accounts(&[OPERATOR]).await?;
    Ok(found.first().ok_or("no operator account")?.credits_posted)
}

/// The value `p` percent of the way up a sorted list.
fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

async fn run(
    address: &str,
    accounts: u64,
    scenario: &str,
    outstanding: u64,
    seconds: u64,
    mode: &str,
) -> Result<(), Error> {
    let client = Arc::new(tb::Client::new(0, address)?);
    let before = paid(&client).await?;
    let from = Instant::now() + WARMUP;
    let plan = Plan {
        accounts,
        hot: match scenario {
            "hot" => true,
            "spread" => false,
            other => return Err(format!("unknown scenario {other}").into()),
        },
        balance: match mode {
            "balance" => true,
            "plain" => false,
            other => return Err(format!("unknown mode {other}").into()),
        },
        from,
        until: from + Duration::from_secs(seconds),
    };
    let tasks: Vec<_> = (0..outstanding)
        .map(|n| {
            // Any odd multiplier gives each task a start of its own, never 0.
            let random = (n + 1).wrapping_mul(0x9e3779b97f4a7c15);
            tokio::spawn(debit(client.clone(), plan, random))
        })
        .collect();
    let mut all = Done::default();
    for task in tasks {
        let done = task.await??;
        all.confirmed += done.confirmed;
        all.latencies.extend(done.latencies);
    }
    let taken = paid(&client).await? - before;
    if taken != u128::from(all.confirmed) {
        return Err(format!("{taken} was taken, but {} confirmed", all.confirmed).into());
    }
    all.latencies.sort_unstable();
    if all.latencies.is_empty() {
        return Err("nothing was confirmed while measuring".into());
    }
    println!(
        "RESULT system=tigerbeetle-direct scenario={scenario} accounts={accounts} mode={mode} outstanding={outstanding} ops_s={} p50_us={} p99_us={} verified=yes",
        all.latencies.len() as u64 / seconds,
        percentile(&all.latencies, 50),
        percentile(&all.latencies, 99)
    );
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
        ] => runtime.block_on(run(
            address,
            accounts.parse()?,
            scenario,
            outstanding.parse()?,
            seconds.parse()?,
            mode,
        )),
        _ => {
            eprintln!("usage: see the top of tbload.rs");
            std::process::exit(2);
        }
    }
}
