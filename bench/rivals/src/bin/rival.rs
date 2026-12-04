//! The same HTTP server and API as dimedb-server, with the accounts kept in
//! Postgres, Redis, TigerBeetle or SpacetimeDB instead. Seats are not implemented here.
//!
//! ```text
//! rival <listen> <http workers> postgres       <socket dir> <connections>
//! rival <listen> <http workers> postgres-batch <socket dir> <batchers>
//! rival <listen> <http workers> redis          <socket>     <connections>
//! rival <listen> <http workers> tigerbeetle    <address>    <clients> [writers]
//! rival <listen> <http workers> spacetimedb    <address>    <connections>
//! rival seed <postgres | postgres-batch | redis | tigerbeetle | spacetimedb> <socket | address> <accounts>
//! ```
//!
//! The first `writers` TigerBeetle clients (1) write, in turn, and the others
//! read. If every client writes, they all read too.
//!
//! `seed` fills a database with accounts without going through the HTTP server,
//! which would take far longer for millions. Accounts made this way have no
//! record of the request that made them.
//!
//! All of them give what dimeDB gives: a transfer (both postings) or debit and the record of its
//! idempotency key are stored together, and a repeated key gets the first
//! answer, or is refused if the command differs. One difference: TigerBeetle
//! will not use the ID of a transfer it refused again, so a retry of a refused
//! debit is refused too, even if the funds have since arrived.

use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use dimedb::Outcome;
use dimedb::app::{Command, PER_MILLION, Reply, fee};
use dimedb::wire::{Encode, hash128};
use dimedb_http::api::{Call, account, health, route, written};
use dimedb_http::http::{Config, Later, Mailbox, Request, Response, Server, Service};
use redis::aio::MultiplexedConnection;
use tiger::{LEDGER, MOVE, OPERATOR, tiger_id};
use tigerbeetle as tb;
use tokio::runtime::Runtime;
use tokio::sync::RwLock;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio_postgres::error::SqlState;
use tokio_postgres::{NoTls, Statement};
use uuid::Uuid;

#[path = "../spacetime.rs"]
mod spacetime;
#[path = "../tiger.rs"]
mod tiger;

/// What a seeded account holds: the same as the load generator gives one.
const START: u64 = 1_000_000_000_000;

type Param<'a> = &'a (dyn tokio_postgres::types::ToSql + Sync);
type Error = Box<dyn std::error::Error + Send + Sync>;

/// Commands per batcher transaction, at most.
const MAX_BATCH: usize = 1000;

enum Late {
    Written(Outcome<Reply>),
    Account(Option<u64>),
    Failed,
}

struct Job {
    token: u64,
    mailbox: Arc<Mailbox<Late>>,
}

impl Job {
    fn answer(&self, late: Result<Late, Error>) {
        let late = late.unwrap_or_else(|e| {
            eprintln!("rival: {e}");
            Late::Failed
        });
        self.mailbox.send(self.token, late);
        self.mailbox.wake();
    }
}

enum Backend {
    Postgres(Arc<Postgres>),
    Batched(Arc<Postgres>, Vec<UnboundedSender<Posting>>),
    Redis(Arc<Redis>),
    Tiger(Arc<Tiger>),
    Spacetime(Arc<Spacetime>),
}

struct Rival {
    runtime: Runtime,
    backend: Backend,
}

impl Service for Rival {
    type Late = Late;
    type Gathered = ();

    fn call(&self, request: &Request<'_>, later: Later<'_, Late>, _: &mut ()) -> Option<Response> {
        let call = match route(request) {
            Err(refusal) => return Some(refusal),
            Ok(Call::Health) => return Some(health()),
            Ok(Call::Seat(_)) => return Some(Response::error(404, "not_found")),
            Ok(call) => call,
        };
        let job = Job {
            token: later.token,
            mailbox: later.mailbox(),
        };
        match (&self.backend, call) {
            (Backend::Batched(_, batchers), Call::Write(key, command))
                if taken(&command).is_some() =>
            {
                let (account, take) = taken(&command).expect("just checked");
                let posting = Posting {
                    job,
                    key: Uuid::from_u128(key),
                    hash: hash(&command),
                    account,
                    take,
                };
                let n = account as usize % batchers.len();
                if let Err(e) = batchers[n].send(posting) {
                    e.0.job.answer(Err("batcher stopped".into()));
                }
            }
            (Backend::Postgres(pg) | Backend::Batched(pg, _), call) => {
                let pg = pg.clone();
                self.runtime
                    .spawn(async move { job.answer(pg.call(call).await) });
            }
            (Backend::Redis(redis), call) => {
                let redis = redis.clone();
                self.runtime
                    .spawn(async move { job.answer(redis.call(call).await) });
            }
            (Backend::Tiger(tiger), call) => {
                let tiger = tiger.clone();
                self.runtime
                    .spawn(async move { job.answer(tiger.call(call).await) });
            }
            (Backend::Spacetime(st), call) => {
                let st = st.clone();
                self.runtime
                    .spawn(async move { job.answer(st.call(call).await) });
            }
        }
        None
    }

    fn submit(&self, _: &mut ()) {}

    fn finish(&self, late: Late) -> Response {
        match late {
            Late::Written(outcome) => written(outcome),
            Late::Account(balance) => account(balance),
            Late::Failed => Response::error(503, "outcome_unknown"),
        }
    }
}

fn hash(command: &Command) -> Uuid {
    let mut bytes = Vec::new();
    command.encode(&mut bytes);
    Uuid::from_u128(hash128(&bytes))
}

/// What a command takes from an account.
#[derive(Clone, Copy)]
enum Take {
    /// This much; negative for a credit.
    Amount(i64),
    /// This many millionths of the balance ([`fee`]).
    Fee(i64),
    /// Move this much to another customer account.
    Transfer { to: i64, amount: i64 },
}

/// The account a command takes from, and what. `None` for other commands, and
/// for a fee at a rate the application refuses.
fn taken(command: &Command) -> Option<(i64, Take)> {
    let amount = |amount: u64| i64::try_from(amount).ok();
    let (account, take) = match *command {
        Command::Debit { account, amount: a } => (account, Take::Amount(amount(a)?)),
        Command::Credit { account, amount: a } => (account, Take::Amount(-amount(a)?)),
        Command::Transfer {
            from,
            to,
            amount: a,
        } => (
            from,
            Take::Transfer {
                to: i64::try_from(to).ok()?,
                amount: amount(a)?,
            },
        ),
        Command::Fee {
            account,
            per_million,
        } if (1..=PER_MILLION).contains(&per_million) => (account, Take::Fee(amount(per_million)?)),
        _ => return None,
    };
    Some((i64::try_from(account).ok()?, take))
}

/// The answer to a command that neither creates an account nor is [`taken`].
fn untaken(command: &Command) -> Result<Outcome<Reply>, Error> {
    match command {
        Command::Fee { .. } => Ok(Outcome::Rejected(Reply::Invalid)),
        _ => Err("not implemented".into()),
    }
}

// ---- Postgres ---------------------------------------------------------------

const SCHEMA: &str = "
    create table if not exists account (
        id      bigint primary key,
        balance bigint not null check (balance >= 0)
    ) with (fillfactor = 50);
    create table if not exists request (
        id    uuid primary key,
        hash  uuid not null,
        reply bigint not null
    );";

struct Client {
    client: tokio_postgres::Client,
    debit: Statement,
    transfer: Statement,
    fee: Statement,
    create: Statement,
    seen: Statement,
    seen_many: Statement,
    balance: Statement,
    lock_many: Statement,
    record_many: Statement,
    store_many: Statement,
}

impl Client {
    async fn connect(dir: &str) -> Result<Client, Error> {
        let mut config = tokio_postgres::Config::new();
        config.host_path(dir).user("postgres").dbname("postgres");
        let (client, connection) = config.connect(NoTls).await?;
        tokio::spawn(connection);
        Ok(Client {
            debit: client
                .prepare(
                    "with d as (
                         update account set balance = balance - $4
                         where id = $3 and balance >= $4 returning balance
                     )
                     insert into request (id, hash, reply)
                     select $1, $2, balance from d returning reply",
                )
                .await?,
            // Lock in the same order as the batcher. Only a valid pair reaches
            // the update; its two postings and the key commit in one statement.
            transfer: client.prepare("
                with locked as materialized (
                    select id, balance from account where id in ($3, $4) order by id for update
                ), decision as (
                    select s.balance, case
                        when $3 = $4 or $5::bigint = 0 then 5
                        when s.balance is null or d.balance is null then 2
                        when s.balance < $5 then 3
                        when d.balance > 9223372036854775807 - $5 then 5
                        else 0 end as status
                    from (select 1) anchor
                    left join locked s on s.id = $3 left join locked d on d.id = $4
                ), posted as (
                    update account a set balance = case when a.id = $3 then a.balance - $5 else a.balance + $5 end
                    from decision where status = 0 and a.id in ($3, $4)
                ), recorded as (
                    insert into request (id, hash, reply) select $1, $2, -1 from decision where status = 0
                ) select status, balance from decision").await?,
            // The share is worked out in two parts, so that it cannot overflow.
            fee: client
                .prepare(
                    "with d as (
                         update account set balance = balance - greatest(
                             1, balance / 1000000 * $4 + balance % 1000000 * $4 / 1000000)
                         where id = $3 and balance > 0 returning balance
                     )
                     insert into request (id, hash, reply)
                     select $1, $2, balance from d returning reply",
                )
                .await?,
            create: client
                .prepare(
                    "with a as (
                         insert into account (id, balance) values ($3, $4)
                         on conflict do nothing returning id
                     )
                     insert into request (id, hash, reply)
                     select $1, $2, -1 from a returning reply",
                )
                .await?,
            seen: client
                .prepare("select hash, reply from request where id = $1")
                .await?,
            seen_many: client
                .prepare("select id, hash, reply from request where id = any($1)")
                .await?,
            balance: client
                .prepare("select balance from account where id = $1")
                .await?,
            lock_many: client
                .prepare(
                    "select id, balance from account where id = any($1) order by id for update",
                )
                .await?,
            record_many: client
                .prepare(
                    "insert into request (id, hash, reply)
                     select * from unnest($1::uuid[], $2::uuid[], $3::bigint[])",
                )
                .await?,
            store_many: client
                .prepare(
                    "update account a set balance = v.balance
                     from unnest($1::bigint[], $2::bigint[]) as v (id, balance)
                     where a.id = v.id",
                )
                .await?,
            client,
        })
    }

    async fn seen(&self, key: Uuid, hash: Uuid) -> Result<Option<Outcome<Reply>>, Error> {
        let row = self.client.query_opt(&self.seen, &[&key]).await?;
        Ok(row.map(|row| recorded(row.get(0), hash, row.get(1))))
    }

    async fn balance(&self, account: i64) -> Result<Option<i64>, Error> {
        let row = self.client.query_opt(&self.balance, &[&account]).await?;
        Ok(row.map(|row| row.get(0)))
    }

    /// One statement, so one transaction, when the key is new and the account
    /// has the funds.
    async fn take(
        &self,
        key: Uuid,
        hash: Uuid,
        account: i64,
        take: Take,
    ) -> Result<Outcome<Reply>, Error> {
        if let Take::Transfer { to, amount } = take {
            let result = self
                .client
                .query_one(&self.transfer, &[&key, &hash, &account, &to, &amount])
                .await;
            let rejection = match result {
                Ok(row) => match row.get::<_, i32>(0) {
                    0 => return Ok(done(-1)),
                    2 => refused(None),
                    3 => refused(row.get(1)),
                    _ => Outcome::Rejected(Reply::Invalid),
                },
                Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {
                    return self
                        .seen(key, hash)
                        .await?
                        .ok_or_else(|| "missing recorded transfer".into());
                }
                Err(e) => return Err(e.into()),
            };
            return Ok(self.seen(key, hash).await?.unwrap_or(rejection));
        }
        let (statement, argument) = match take {
            Take::Amount(amount) => (&self.debit, amount),
            Take::Fee(rate) => (&self.fee, rate),
            Take::Transfer { .. } => unreachable!(),
        };
        let row = self
            .client
            .query_opt(statement, &[&key, &hash, &account, &argument])
            .await;
        match row {
            Ok(Some(row)) => return Ok(done(row.get(0))),
            Ok(None) => {}
            Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {}
            Err(e) => return Err(e.into()),
        }
        if let Some(outcome) = self.seen(key, hash).await? {
            return Ok(outcome);
        }
        Ok(refused(self.balance(account).await?))
    }

    async fn create(
        &self,
        key: Uuid,
        hash: Uuid,
        id: i64,
        balance: i64,
    ) -> Result<Outcome<Reply>, Error> {
        let row = self
            .client
            .query_opt(&self.create, &[&key, &hash, &id, &balance])
            .await;
        match row {
            Ok(Some(row)) => return Ok(done(row.get(0))),
            Ok(None) => {}
            Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {}
            Err(e) => return Err(e.into()),
        }
        let seen = self.seen(key, hash).await?;
        Ok(seen.unwrap_or(Outcome::Rejected(Reply::Exists)))
    }
}

/// What the request table says about a key that was used before.
fn recorded(stored: Uuid, hash: Uuid, reply: i64) -> Outcome<Reply> {
    if stored == hash {
        done(reply)
    } else {
        Outcome::IdConflict
    }
}

fn done(reply: i64) -> Outcome<Reply> {
    Outcome::Done(u64::try_from(reply).map_or(Reply::Ok, Reply::Balance))
}

fn refused(balance: Option<i64>) -> Outcome<Reply> {
    Outcome::Rejected(match balance {
        None => Reply::NoSuchAccount,
        Some(balance) => Reply::Insufficient {
            balance: balance as u64,
        },
    })
}

struct Postgres {
    writers: Vec<Client>,
    readers: Vec<Client>,
    turn: AtomicUsize,
}

impl Postgres {
    async fn connect(dir: &str, writers: usize) -> Result<Postgres, Error> {
        let mut config = tokio_postgres::Config::new();
        config.host_path(dir).user("postgres").dbname("postgres");
        let (client, connection) = config.connect(NoTls).await?;
        tokio::spawn(connection);
        client.batch_execute(SCHEMA).await?;
        let mut pg = Postgres {
            writers: Vec::new(),
            readers: Vec::new(),
            turn: AtomicUsize::new(0),
        };
        for _ in 0..writers.max(1) {
            pg.writers.push(Client::connect(dir).await?);
        }
        // Reads do not wait for anything, so a few connections, with requests
        // pipelined on each, go further than many.
        for _ in 0..2 {
            pg.readers.push(Client::connect(dir).await?);
        }
        Ok(pg)
    }

    fn pick<'a>(&self, from: &'a [Client]) -> &'a Client {
        &from[self.turn.fetch_add(1, Ordering::Relaxed) % from.len()]
    }

    async fn call(&self, call: Call) -> Result<Late, Error> {
        let (key, command) = match call {
            Call::Write(key, command) => (Uuid::from_u128(key), command),
            Call::Account(id) => {
                let balance = self.pick(&self.readers).balance(i64::try_from(id)?).await?;
                return Ok(Late::Account(balance.map(|b| b as u64)));
            }
            _ => return Err("not implemented".into()),
        };
        let hash = hash(&command);
        let client = self.pick(&self.writers);
        let outcome = match command {
            Command::CreateAccount { account, balance } => {
                let (account, balance) = (i64::try_from(account)?, i64::try_from(balance)?);
                client.create(key, hash, account, balance).await?
            }
            _ => match taken(&command) {
                Some((account, take)) => client.take(key, hash, account, take).await?,
                None => untaken(&command)?,
            },
        };
        Ok(Late::Written(outcome))
    }
}

// ---- Postgres, with the application gathering postings into transactions -----

struct Posting {
    job: Job,
    key: Uuid,
    hash: Uuid,
    account: i64,
    take: Take,
}

/// Takes whatever arrived during the last transaction and puts it in the next,
/// as dimeDB does with its log. Shard by source; lock destinations too.
async fn batcher(client: Client, mut inbox: UnboundedReceiver<Posting>) {
    let mut batch = Vec::new();
    while inbox.recv_many(&mut batch, MAX_BATCH).await > 0 {
        match transact(&client, &batch).await {
            Ok(outcomes) => {
                for (debit, outcome) in batch.iter().zip(outcomes) {
                    debit
                        .job
                        .mailbox
                        .send(debit.job.token, Late::Written(outcome));
                }
                for debit in &batch {
                    debit.job.mailbox.wake();
                }
            }
            // Something in the batch failed it: one at a time instead.
            Err(e) => {
                eprintln!("rival: batch: {e}");
                let _ = client.client.batch_execute("rollback").await;
                for d in &batch {
                    let outcome = client.take(d.key, d.hash, d.account, d.take).await;
                    d.job.answer(outcome.map(Late::Written));
                }
            }
        }
        batch.clear();
    }
}

async fn transact(client: &Client, batch: &[Posting]) -> Result<Vec<Outcome<Reply>>, Error> {
    let pg = &client.client;
    let keys: Vec<Uuid> = batch.iter().map(|d| d.key).collect();
    let mut ids: Vec<i64> = batch.iter().map(|d| d.account).collect();
    ids.extend(batch.iter().filter_map(|d| match d.take {
        Take::Transfer { to, .. } => Some(to),
        _ => None,
    }));
    ids.sort_unstable();
    ids.dedup();
    // Sent together, in this order.
    let (lock, see): ([Param<'_>; 1], [Param<'_>; 1]) = ([&ids], [&keys]);
    let (_, locked, seen) = tokio::try_join!(
        biased;
        pg.batch_execute("begin"),
        pg.query(&client.lock_many, &lock),
        pg.query(&client.seen_many, &see),
    )?;
    let mut balances: HashMap<i64, i64> = locked.iter().map(|r| (r.get(0), r.get(1))).collect();
    let mut known: HashMap<Uuid, (Uuid, i64)> = seen
        .iter()
        .map(|r| (r.get(0), (r.get(1), r.get(2))))
        .collect();

    let mut outcomes = Vec::with_capacity(batch.len());
    let (mut new_keys, mut hashes, mut replies) = (Vec::new(), Vec::new(), Vec::new());
    for d in batch {
        if let Some(&(stored, reply)) = known.get(&d.key) {
            outcomes.push(recorded(stored, d.hash, reply));
            continue;
        }
        let left = match post(&mut balances, d.account, d.take) {
            Ok(reply) => reply,
            Err(rejection) => {
                outcomes.push(rejection);
                continue;
            }
        };
        known.insert(d.key, (d.hash, left));
        new_keys.push(d.key);
        hashes.push(d.hash);
        replies.push(left);
        outcomes.push(done(left));
    }
    let (ids, left): (Vec<i64>, Vec<i64>) = balances.into_iter().unzip();
    let record: [Param<'_>; 3] = [&new_keys, &hashes, &replies];
    let store: [Param<'_>; 2] = [&ids, &left];
    tokio::try_join!(
        biased;
        pg.execute(&client.record_many, &record),
        pg.execute(&client.store_many, &store),
        pg.batch_execute("commit"),
    )?;
    Ok(outcomes)
}

/// Apply one command to already locked balances; don't change either account on rejection.
/// Negative replies encode `Reply::Ok` in the request table.
fn post(balances: &mut HashMap<i64, i64>, account: i64, take: Take) -> Result<i64, Outcome<Reply>> {
    if let Take::Transfer { to, amount } = take {
        if to == account || amount == 0 {
            return Err(Outcome::Rejected(Reply::Invalid));
        }
        let (&source, &dest) = balances
            .get(&account)
            .zip(balances.get(&to))
            .ok_or_else(|| refused(None))?;
        if source < amount {
            return Err(refused(Some(source)));
        }
        let dest = dest
            .checked_add(amount)
            .ok_or(Outcome::Rejected(Reply::Invalid))?;
        balances.insert(account, source - amount);
        balances.insert(to, dest);
        return Ok(-1);
    }
    let b = balances.get_mut(&account).ok_or_else(|| refused(None))?;
    let left = match take {
        Take::Amount(amount) => b.checked_sub(amount).filter(|_| *b >= amount),
        Take::Fee(rate) => (*b > 0).then(|| *b - fee(*b as u64, rate as u64) as i64),
        Take::Transfer { .. } => unreachable!(),
    }
    .ok_or_else(|| refused(Some(*b)))?;
    *b = left;
    Ok(left)
}

// ---- Redis --------------------------------------------------------------------

/// KEYS: account, request. ARGV: command hash, amount to take.
const DEBIT: &str = "
    local seen = redis.call('GET', KEYS[2])
    if seen then
        local hash, reply = string.match(seen, '^(%S+) (%S+)$')
        if hash == ARGV[1] then return {0, tonumber(reply)} end
        return {1, 0}
    end
    local balance = redis.call('GET', KEYS[1])
    if not balance then return {2, 0} end
    if tonumber(balance) < tonumber(ARGV[2]) then return {3, tonumber(balance)} end
    local left = redis.call('DECRBY', KEYS[1], ARGV[2])
    redis.call('SET', KEYS[2], ARGV[1] .. ' ' .. left)
    return {0, left}";

/// KEYS: account, request. ARGV: command hash, opening balance.
const CREATE: &str = "
    local seen = redis.call('GET', KEYS[2])
    if seen then
        if string.match(seen, '^%S+') == ARGV[1] then return {0, -1} end
        return {1, 0}
    end
    if redis.call('EXISTS', KEYS[1]) == 1 then return {4, 0} end
    redis.call('SET', KEYS[1], ARGV[2])
    redis.call('SET', KEYS[2], ARGV[1] .. ' -1')
    return {0, -1}";

/// KEYS: account, request. ARGV: command hash, millionths to take.
const FEE: &str = "
    local seen = redis.call('GET', KEYS[2])
    if seen then
        local hash, reply = string.match(seen, '^(%S+) (%S+)$')
        if hash == ARGV[1] then return {0, tonumber(reply)} end
        return {1, 0}
    end
    local balance = redis.call('GET', KEYS[1])
    if not balance then return {2, 0} end
    balance = tonumber(balance)
    if balance <= 0 then return {3, balance} end
    local rate = tonumber(ARGV[2])
    local share = math.floor(balance / 1000000) * rate
        + math.floor((balance % 1000000) * rate / 1000000)
    local left = redis.call('DECRBY', KEYS[1], string.format('%.0f', math.max(share, 1)))
    redis.call('SET', KEYS[2], ARGV[1] .. ' ' .. string.format('%.0f', left))
    return {0, left}";

/// KEYS: source, request, destination. ARGV: command hash, positive amount.
/// Lua numbers lose precision above 2^53. Work in base 10^9 limbs so both
/// postings and the key can be prepared exactly and published by one MSET.
/// A Lua error cannot roll back earlier writes, so make no intermediate writes.
const TRANSFER: &str = "
    local seen = redis.call('GET', KEYS[2])
    if seen then
        if string.match(seen, '^%S+') == ARGV[1] then return {0, -1} end
        return {1, 0}
    end
    local amount = ARGV[2]
    if KEYS[1] == KEYS[3] or amount == '0' then return {5, 0} end
    local src = redis.call('GET', KEYS[1])
    local dst = redis.call('GET', KEYS[3])
    if not src or not dst then return {2, 0} end
    if #src < #amount or (#src == #amount and src < amount) then return {3, src} end
    local base = 1000000000
    local function split(s)
        return tonumber(string.sub(s, 1, -10)) or 0, tonumber(string.sub(s, -9))
    end
    local function decimal(high, low)
        if high == 0 then return string.format('%.0f', low) end
        return string.format('%.0f%09d', high, low)
    end
    local sh, sl = split(src)
    local dh, dl = split(dst)
    local ah, al = split(amount)
    sh, sl = sh - ah, sl - al
    if sl < 0 then sh, sl = sh - 1, sl + base end
    dh, dl = dh + ah, dl + al
    if dl >= base then dh, dl = dh + 1, dl - base end
    local dest = decimal(dh, dl)
    if #dest > 19 or (#dest == 19 and dest > '9223372036854775807') then return {5, 0} end
    redis.call('MSET', KEYS[1], decimal(sh, sl), KEYS[3], dest, KEYS[2], ARGV[1] .. ' -1')
    return {0, -1}";

struct Redis {
    /// Commands from all requests are pipelined on these.
    connections: Vec<MultiplexedConnection>,
    turn: AtomicUsize,
    debit: String,
    create: String,
    fee: String,
    transfer: String,
}

impl Redis {
    async fn connect(socket: &str, connections: usize) -> Result<Redis, Error> {
        let client = redis::Client::open(format!("redis+unix://{socket}"))?;
        let mut list = Vec::new();
        for _ in 0..connections.max(1) {
            list.push(client.get_multiplexed_async_connection().await?);
        }
        let mut scripts = Vec::new();
        for script in [DEBIT, CREATE, FEE, TRANSFER] {
            let sha: String = redis::cmd("SCRIPT")
                .arg("LOAD")
                .arg(script)
                .query_async(&mut list[0])
                .await?;
            scripts.push(sha);
        }
        Ok(Redis {
            connections: list,
            turn: AtomicUsize::new(0),
            transfer: scripts.pop().expect("transfer"),
            fee: scripts.pop().expect("fee"),
            create: scripts.pop().expect("create"),
            debit: scripts.pop().expect("debit"),
        })
    }

    async fn call(&self, call: Call) -> Result<Late, Error> {
        let n = self.turn.fetch_add(1, Ordering::Relaxed) % self.connections.len();
        let mut connection = self.connections[n].clone();
        let (key, command) = match call {
            Call::Write(key, command) => (key, command),
            Call::Account(id) => {
                let balance: Option<u64> = redis::cmd("GET")
                    .arg(format!("account:{id}"))
                    .query_async(&mut connection)
                    .await?;
                return Ok(Late::Account(balance));
            }
            _ => return Err("not implemented".into()),
        };
        let (script, account, amount, dest) = match command {
            Command::CreateAccount { account, balance } => (
                &self.create,
                i64::try_from(account)?,
                i64::try_from(balance)?,
                None,
            ),
            _ => match taken(&command) {
                Some((account, Take::Amount(amount))) => (&self.debit, account, amount, None),
                Some((account, Take::Fee(rate))) => (&self.fee, account, rate, None),
                Some((account, Take::Transfer { to, amount })) => {
                    (&self.transfer, account, amount, Some(to))
                }
                None => return Ok(Late::Written(untaken(&command)?)),
            },
        };
        let mut eval = redis::cmd("EVALSHA");
        eval.arg(script)
            .arg(if dest.is_some() { 3 } else { 2 })
            .arg(format!("account:{account}"))
            .arg(format!("request:{key:032x}"));
        if let Some(to) = dest {
            eval.arg(format!("account:{to}"));
        }
        let (status, reply): (i64, i64) = eval
            .arg(hash(&command).simple().to_string())
            .arg(amount)
            .query_async(&mut connection)
            .await?;
        Ok(Late::Written(match status {
            0 => done(reply),
            1 => Outcome::IdConflict,
            2 => refused(None),
            3 => refused(Some(reply)),
            4 => Outcome::Rejected(Reply::Exists),
            5 => Outcome::Rejected(Reply::Invalid),
            _ => return Err("unexpected Redis script reply".into()),
        }))
    }
}

// ---- TigerBeetle --------------------------------------------------------------

/// A fee's transfer, as TigerBeetle's `code`.
const CHARGE: u16 = 3;

/// Whether the ID was already used, for another transfer.
fn differs(status: tb::CreateTransferStatus) -> bool {
    use tb::CreateTransferStatus as S;
    matches!(
        status,
        S::ExistsWithDifferentFlags
            | S::ExistsWithDifferentPendingId
            | S::ExistsWithDifferentTimeout
            | S::ExistsWithDifferentDebitAccountId
            | S::ExistsWithDifferentCreditAccountId
            | S::ExistsWithDifferentAmount
            | S::ExistsWithDifferentUserData128
            | S::ExistsWithDifferentUserData64
            | S::ExistsWithDifferentUserData32
            | S::ExistsWithDifferentLedger
            | S::ExistsWithDifferentCode
    )
}

fn balance_reply(balance: u64) -> Outcome<Reply> {
    Outcome::Done(Reply::Balance(balance))
}

/// An idempotency key is a transfer's ID, and the command's hash goes with it.
/// A reply must give the balance the command left, which TigerBeetle records
/// for each transfer of an account with `history`.
struct Tiger {
    /// Each has one request at a time on its way, and gathers what arrives
    /// meanwhile into the next. The first `writers` write; the others read, or
    /// all of them if there are no others.
    clients: Vec<tb::Client>,
    writers: usize,
    write_turn: AtomicUsize,
    turn: AtomicUsize,
    /// One for each account: shared by transfers of a fixed amount, and held
    /// alone by a fee, whose amount depends on the balance. This only works
    /// while a single process writes; its writing clients all share these.
    locks: Mutex<HashMap<u64, Arc<RwLock<()>>>>,
}

impl Tiger {
    async fn connect(address: &str, clients: usize, writers: usize) -> Result<Tiger, Error> {
        let clients = (0..clients.max(1))
            .map(|_| tb::Client::new(0, address))
            .collect::<Result<Vec<_>, _>>()?;
        tiger::create_operator(&clients[0]).await?;
        Ok(Tiger {
            writers: writers.clamp(1, clients.len()),
            write_turn: AtomicUsize::new(0),
            clients,
            turn: AtomicUsize::new(0),
            locks: Mutex::new(HashMap::new()),
        })
    }

    /// The next client that writes, in turn.
    fn writer(&self) -> &tb::Client {
        &self.clients[self.write_turn.fetch_add(1, Ordering::Relaxed) % self.writers]
    }

    /// The next client that reads, in turn.
    fn reader(&self) -> &tb::Client {
        let readers = match &self.clients[self.writers..] {
            [] => &self.clients[..],
            others => others,
        };
        &readers[self.turn.fetch_add(1, Ordering::Relaxed) % readers.len()]
    }

    fn lock(&self, account: u64) -> Arc<RwLock<()>> {
        let mut locks = self.locks.lock().expect("locks");
        locks.entry(account).or_default().clone()
    }

    async fn balance(&self, account: u64) -> Result<Option<u64>, Error> {
        let found = self.reader().lookup_accounts(&[tiger_id(account)]).await?;
        let balance = found
            .first()
            .map(|a| u64::try_from(a.credits_posted - a.debits_posted));
        Ok(balance.transpose()?)
    }

    /// The balance just after the transfer made at `timestamp`.
    async fn balance_at(&self, account: u64, timestamp: u64) -> Result<u64, Error> {
        let filter = tb::AccountFilter {
            account_id: tiger_id(account),
            timestamp_min: timestamp,
            timestamp_max: timestamp,
            // With a limit this small the client sends many of these at once.
            limit: 1,
            flags: tb::AccountFilterFlags::Debits | tb::AccountFilterFlags::Credits,
            ..Default::default()
        };
        let found = self.reader().get_account_balances(filter).await?;
        let then = found.first().ok_or("no balance was recorded")?;
        Ok(u64::try_from(then.credits_posted - then.debits_posted)?)
    }

    async fn transfer(&self, transfer: tb::Transfer) -> Result<tb::CreateTransferResult, Error> {
        let made = self.writer().create_transfers(&[transfer]).await?;
        Ok(*made.first().ok_or("a transfer without a result")?)
    }

    /// The account, then its opening balance. A retry does whichever is left.
    async fn create(&self, key: u128, account: u64, balance: u64) -> Result<Outcome<Reply>, Error> {
        use tb::{CreateAccountStatus as A, CreateTransferStatus as S};
        let lock = self.lock(account);
        let _shared = lock.read().await;
        let new = tiger::account(account, key);
        let made = self.writer().create_accounts(&[new]).await?;
        match made.first().map(|r| r.status) {
            Some(A::Created | A::Exists) => {}
            Some(A::ExistsWithDifferentUserData128) => {
                return Ok(Outcome::Rejected(Reply::Exists));
            }
            _ => return Err(format!("creating an account: {made:?}").into()),
        }
        let funding = tb::Transfer {
            // No UUIDv7 is this small.
            id: tiger_id(account),
            debit_account_id: OPERATOR,
            credit_account_id: tiger_id(account),
            amount: balance.into(),
            user_data_128: key,
            ledger: LEDGER,
            code: tiger::FUNDING,
            ..Default::default()
        };
        match self.transfer(funding).await?.status {
            S::Created | S::Exists => Ok(Outcome::Done(Reply::Ok)),
            status if differs(status) => Ok(Outcome::IdConflict),
            other => Err(format!("funding an account: {other:?}").into()),
        }
    }

    /// A debit, or a credit if `amount` is negative: two requests, the second
    /// for the balance.
    async fn debit(
        &self,
        key: u128,
        hash: u128,
        account: u64,
        amount: i64,
    ) -> Result<Outcome<Reply>, Error> {
        use tb::CreateTransferStatus as S;
        let (from, to) = if amount >= 0 {
            (tiger_id(account), OPERATOR)
        } else {
            (OPERATOR, tiger_id(account))
        };
        let transfer = tb::Transfer {
            id: key,
            debit_account_id: from,
            credit_account_id: to,
            amount: amount.unsigned_abs().into(),
            user_data_128: hash,
            ledger: LEDGER,
            code: MOVE,
            ..Default::default()
        };
        let lock = self.lock(account);
        let shared = lock.read().await;
        let result = self.transfer(transfer).await?;
        drop(shared);
        Ok(match result.status {
            S::Created | S::Exists => {
                balance_reply(self.balance_at(account, result.timestamp).await?)
            }
            S::DebitAccountNotFound | S::CreditAccountNotFound => refused(None),
            S::ExceedsCredits | S::IdAlreadyFailed => {
                refused(self.balance(account).await?.map(|b| b as i64))
            }
            status if differs(status) => Outcome::IdConflict,
            other => return Err(format!("a transfer: {other:?}").into()),
        })
    }

    /// One native transfer, with no operator account or historical-balance lookup.
    /// Share both fee locks in account order to avoid blocking opposite moves.
    async fn move_funds(
        &self,
        key: u128,
        hash: u128,
        from: u64,
        to: u64,
        amount: u64,
    ) -> Result<Outcome<Reply>, Error> {
        use tb::CreateTransferStatus as S;
        if from == to || amount == 0 {
            let seen = self.reader().lookup_transfers(&[key]).await?;
            return Ok(if seen.is_empty() {
                Outcome::Rejected(Reply::Invalid)
            } else {
                Outcome::IdConflict
            });
        }
        let lower = self.lock(from.min(to));
        let upper = self.lock(from.max(to));
        let _lower = lower.read().await;
        let _upper = upper.read().await;
        let result = self
            .transfer(tb::Transfer {
                id: key,
                debit_account_id: tiger_id(from),
                credit_account_id: tiger_id(to),
                amount: amount.into(),
                user_data_128: hash,
                ledger: LEDGER,
                code: MOVE,
                ..Default::default()
            })
            .await?;
        Ok(match result.status {
            S::Created | S::Exists => Outcome::Done(Reply::Ok),
            S::DebitAccountNotFound | S::CreditAccountNotFound => refused(None),
            S::IdAlreadyFailed if self.balance(to).await?.is_none() => refused(None),
            S::ExceedsCredits | S::IdAlreadyFailed => self.balance(from).await?.map_or_else(
                || refused(None),
                |balance| Outcome::Rejected(Reply::Insufficient { balance }),
            ),
            status if differs(status) => Outcome::IdConflict,
            other => return Err(format!("moving funds: {other:?}").into()),
        })
    }

    /// TigerBeetle does no arithmetic on balances, so: look for the key, read
    /// the balance, then take the share. Three requests, with the account held
    /// throughout.
    async fn charge(
        &self,
        key: u128,
        hash: u128,
        account: u64,
        rate: u64,
    ) -> Result<Outcome<Reply>, Error> {
        use tb::CreateTransferStatus as S;
        let lock = self.lock(account);
        let _alone = lock.write().await;
        let before = self.reader().lookup_transfers(&[key]).await?;
        if let Some(before) = before.first() {
            if before.user_data_128 != hash {
                return Ok(Outcome::IdConflict);
            }
            let balance = self.balance_at(account, before.timestamp).await?;
            return Ok(balance_reply(balance));
        }
        let Some(balance) = self.balance(account).await? else {
            return Ok(refused(None));
        };
        if balance == 0 {
            return Ok(refused(Some(0)));
        }
        let amount = fee(balance, rate);
        let transfer = tb::Transfer {
            id: key,
            debit_account_id: tiger_id(account),
            credit_account_id: OPERATOR,
            amount: amount.into(),
            user_data_128: hash,
            ledger: LEDGER,
            code: CHARGE,
            ..Default::default()
        };
        let result = self.transfer(transfer).await?;
        Ok(match result.status {
            S::Created => balance_reply(balance - amount),
            // The ID of a transfer refused earlier.
            S::IdAlreadyFailed => refused(Some(balance as i64)),
            // The same key, used just now for another account.
            status if differs(status) => Outcome::IdConflict,
            other => return Err(format!("a fee: {other:?}").into()),
        })
    }

    async fn call(&self, call: Call) -> Result<Late, Error> {
        let (key, command) = match call {
            Call::Write(key, command) => (key, command),
            Call::Account(id) => return Ok(Late::Account(self.balance(id).await?)),
            _ => return Err("not implemented".into()),
        };
        let hash = hash(&command).as_u128();
        let outcome = match command {
            Command::CreateAccount { account, balance } => {
                self.create(key, account, balance).await?
            }
            _ => match taken(&command) {
                Some((account, Take::Amount(amount))) => {
                    self.debit(key, hash, account as u64, amount).await?
                }
                Some((account, Take::Fee(rate))) => {
                    self.charge(key, hash, account as u64, rate as u64).await?
                }
                Some((from, Take::Transfer { to, amount })) => {
                    self.move_funds(key, hash, from as u64, to as u64, amount as u64)
                        .await?
                }
                None => untaken(&command)?,
            },
        };
        Ok(Late::Written(outcome))
    }
}

// ---- SpacetimeDB --------------------------------------------------------------

struct Spacetime {
    client: spacetime::SpacetimeClient,
}

impl Spacetime {
    async fn connect(address: &str, connections: usize) -> Result<Self, Error> {
        let client = spacetime::SpacetimeClient::connect(address, connections.max(1)).await?;
        Ok(Self { client })
    }

    fn map_err(msg: &str) -> Result<Outcome<Reply>, Error> {
        match msg {
            "idempotency_key_reused" => Ok(Outcome::IdConflict),
            "exists" => Ok(Outcome::Rejected(Reply::Exists)),
            "no_such_account" => Ok(Outcome::Rejected(Reply::NoSuchAccount)),
            "invalid" => Ok(Outcome::Rejected(Reply::Invalid)),
            other => {
                if let Some(bal) = other.strip_prefix("insufficient:")
                    && let Ok(balance) = bal.parse::<u64>()
                {
                    return Ok(Outcome::Rejected(Reply::Insufficient { balance }));
                }
                Err(format!("unexpected SpacetimeDB error: {other}").into())
            }
        }
    }

    async fn balance(&self, id: u64) -> Result<Option<u64>, Error> {
        let rows = self
            .client
            .query_rows(&format!("SELECT * FROM account WHERE id = {id}"))
            .await?;
        // Account layout: id: u64 (0..8), balance: u64 (8..16), debited: u64, credited: u64
        Ok(rows
            .first()
            .and_then(|r| r.get(8..16))
            .map(|b| u64::from_le_bytes(b.try_into().unwrap())))
    }

    async fn request_balance(&self, key: u128) -> Result<u64, Error> {
        let rows = self
            .client
            .query_rows(&format!("SELECT * FROM request_record WHERE id = {key}"))
            .await?;
        // RequestRecord layout: id: u128 (0..16), hash: u128 (16..32), balance: u64 (32..40)
        rows.first()
            .and_then(|r| r.get(32..40))
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
            .ok_or_else(|| format!("missing request_record for {key}").into())
    }

    async fn call(&self, call: Call) -> Result<Late, Error> {
        let (key, command) = match call {
            Call::Write(key, command) => (key, command),
            Call::Account(id) => return Ok(Late::Account(self.balance(id).await?)),
            _ => return Err("not implemented".into()),
        };
        let (req_hi, req_lo) = spacetime::split_u128(key);
        let (hash_hi, hash_lo) = spacetime::split_u128(hash(&command).as_u128());
        let outcome = match command {
            Command::CreateAccount { account, balance } => {
                let args =
                    spacetime::encode_6_u64(req_hi, req_lo, hash_hi, hash_lo, account, balance);
                match self.client.call_reducer("create_account", &args).await? {
                    Ok(()) => Outcome::Done(Reply::Ok),
                    Err(msg) => Self::map_err(&msg)?,
                }
            }
            Command::Debit { account, amount } => {
                let args =
                    spacetime::encode_6_u64(req_hi, req_lo, hash_hi, hash_lo, account, amount);
                match self.client.call_reducer("debit", &args).await? {
                    Ok(()) => {
                        let balance = self.request_balance(key).await?;
                        Outcome::Done(Reply::Balance(balance))
                    }
                    Err(msg) => Self::map_err(&msg)?,
                }
            }
            Command::Credit { account, amount } => {
                let args =
                    spacetime::encode_6_u64(req_hi, req_lo, hash_hi, hash_lo, account, amount);
                match self.client.call_reducer("credit", &args).await? {
                    Ok(()) => {
                        let balance = self.request_balance(key).await?;
                        Outcome::Done(Reply::Balance(balance))
                    }
                    Err(msg) => Self::map_err(&msg)?,
                }
            }
            Command::Fee {
                account,
                per_million,
            } => {
                let args =
                    spacetime::encode_6_u64(req_hi, req_lo, hash_hi, hash_lo, account, per_million);
                match self.client.call_reducer("charge_fee", &args).await? {
                    Ok(()) => {
                        let balance = self.request_balance(key).await?;
                        Outcome::Done(Reply::Balance(balance))
                    }
                    Err(msg) => Self::map_err(&msg)?,
                }
            }
            Command::Transfer { from, to, amount } => {
                let args =
                    spacetime::encode_7_u64(req_hi, req_lo, hash_hi, hash_lo, from, to, amount);
                match self.client.call_reducer("transfer", &args).await? {
                    Ok(()) => Outcome::Done(Reply::Ok),
                    Err(msg) => Self::map_err(&msg)?,
                }
            }
            _ => return Err("not implemented".into()),
        };
        Ok(Late::Written(outcome))
    }
}

// ---- Seeding ------------------------------------------------------------------

/// Gives accounts `0..accounts` their opening balance.
async fn seed(kind: &str, socket: &str, accounts: u64) -> Result<(), Error> {
    match kind {
        "postgres" | "postgres-batch" => {
            let client = Client::connect(socket).await?.client;
            client.batch_execute(SCHEMA).await?;
            let made = client
                .execute(
                    "insert into account (id, balance)
                     select g, $1::bigint from generate_series(0, $2::bigint - 1) g",
                    &[&i64::try_from(START)?, &i64::try_from(accounts)?],
                )
                .await?;
            if made != accounts {
                return Err(format!("made {made} accounts").into());
            }
        }
        "redis" => {
            const KEYS: u64 = 10_000;
            const IN_FLIGHT: usize = 8;
            let client = redis::Client::open(format!("redis+unix://{socket}"))?;
            let mut connection = client.get_multiplexed_async_connection().await?;
            let starts: Vec<u64> = (0..accounts).step_by(KEYS as usize).collect();
            for starts in starts.chunks(IN_FLIGHT) {
                let mut pipe = redis::pipe();
                for &from in starts {
                    let set = pipe.cmd("MSET");
                    for id in from..(from + KEYS).min(accounts) {
                        set.arg(format!("account:{id}")).arg(START);
                    }
                    set.ignore();
                }
                let () = pipe.query_async(&mut connection).await?;
            }
        }
        "tigerbeetle" => {
            let client = tb::Client::new(0, socket)?;
            tiger::seed(&client, accounts, START).await?;
        }
        "spacetimedb" => {
            let client = spacetime::SpacetimeClient::connect(socket, 4).await?;
            client.seed(accounts, START).await?;
        }
        other => return Err(format!("unknown backend {other}").into()),
    }
    Ok(())
}

// -------------------------------------------------------------------------------

fn usage() -> ! {
    eprintln!("usage: see the top of rival.rs");
    std::process::exit(2);
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [command, kind, socket, accounts] = &args[..]
        && command == "seed"
    {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        return runtime.block_on(seed(kind, socket, accounts.parse()?));
    }
    let [listen, workers, kind, socket, connections, rest @ ..] = &args[..] else {
        usage();
    };
    // Only TigerBeetle takes a sixth argument.
    if rest.len() > usize::from(kind == "tigerbeetle") {
        usage();
    }
    let connections: usize = connections.parse()?;
    let writers: usize = rest.first().map_or(Ok(1), |w| w.parse())?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let backend = runtime.block_on(async {
        Ok::<_, Error>(match kind.as_str() {
            "postgres" => {
                Backend::Postgres(Arc::new(Postgres::connect(socket, connections).await?))
            }
            "postgres-batch" => {
                let pg = Postgres::connect(socket, 1).await?;
                let mut batchers = Vec::new();
                for _ in 0..connections.max(1) {
                    let (to, from) = unbounded_channel();
                    let client = Client::connect(socket).await?;
                    tokio::spawn(batcher(client, from));
                    batchers.push(to);
                }
                Backend::Batched(Arc::new(pg), batchers)
            }
            "redis" => Backend::Redis(Arc::new(Redis::connect(socket, connections).await?)),
            "tigerbeetle" => Backend::Tiger(Arc::new(
                Tiger::connect(socket, connections, writers).await?,
            )),
            "spacetimedb" => {
                Backend::Spacetime(Arc::new(Spacetime::connect(socket, connections).await?))
            }
            other => return Err(format!("unknown backend {other}").into()),
        })
    })?;
    let config = Config {
        workers: workers.parse()?,
        ..Config::default()
    };
    let listener = TcpListener::bind(listen)?;
    let server = Server::start(listener, Arc::new(Rival { runtime, backend }), config)?;
    eprintln!("rival: {kind} on http://{}", server.address());
    server.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_posts_both_legs_or_neither() {
        let mut balances = HashMap::from([(0, 10), (1, 3), (2, i64::MAX)]);
        for (to, amount, error) in [
            (0, 1, Reply::Invalid),
            (1, 0, Reply::Invalid),
            (3, 11, Reply::NoSuchAccount),
            (1, 11, Reply::Insufficient { balance: 10 }),
            (2, 1, Reply::Invalid),
        ] {
            let before = balances.clone();
            assert_eq!(
                post(&mut balances, 0, Take::Transfer { to, amount }),
                Err(Outcome::Rejected(error))
            );
            assert_eq!(balances, before);
        }
        let reply = post(&mut balances, 0, Take::Transfer { to: 1, amount: 10 }).unwrap();
        assert_eq!(done(reply), Outcome::Done(Reply::Ok));
        assert_eq!((balances[&0], balances[&1]), (0, 13));
    }
}
