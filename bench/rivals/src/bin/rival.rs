//! The same HTTP server and API as somedb-server, with the accounts kept in
//! Postgres or Redis instead. Seats are not implemented here.
//!
//! ```text
//! rival <listen> <http workers> postgres       <socket dir> <connections>
//! rival <listen> <http workers> postgres-batch <socket dir> <batchers>
//! rival <listen> <http workers> redis          <socket>     <connections>
//! ```
//!
//! All of them give what somedb gives: a debit and the record of its
//! idempotency key are stored together, and a repeated key gets the first
//! answer, or is refused if the command differs.

use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use redis::aio::MultiplexedConnection;
use somedb::app::{App, Command, Reply};
use somedb::wire::hash128;
use somedb::{Outcome, Program};
use somedb_http::api::{Call, account, health, route, written};
use somedb_http::http::{Config, Later, Mailbox, Request, Response, Server, Service};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio_postgres::error::SqlState;
use tokio_postgres::{NoTls, Statement};
use uuid::Uuid;

type Param<'a> = &'a (dyn tokio_postgres::types::ToSql + Sync);
type Error = Box<dyn std::error::Error + Send + Sync>;

/// Accounts per batcher transaction, at most.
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
    Batched(Arc<Postgres>, Vec<UnboundedSender<Debit>>),
    Redis(Arc<Redis>),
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
                if signed(&command).is_some() =>
            {
                let (account, amount) = signed(&command).expect("just checked");
                let debit = Debit {
                    job,
                    key: Uuid::from_u128(key),
                    hash: hash(&command),
                    account,
                    amount,
                };
                let n = account as usize % batchers.len();
                let _ = batchers[n].send(debit);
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
    App::encode_command(command, &mut bytes);
    Uuid::from_u128(hash128(&bytes))
}

/// The account and the amount to take from it, negative for a credit.
fn signed(command: &Command) -> Option<(i64, i64)> {
    let (account, amount, sign) = match *command {
        Command::Debit { account, amount } => (account, amount, 1),
        Command::Credit { account, amount } => (account, amount, -1),
        _ => return None,
    };
    Some((
        i64::try_from(account).ok()?,
        i64::try_from(amount).ok()? * sign,
    ))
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
    async fn debit(
        &self,
        key: Uuid,
        hash: Uuid,
        account: i64,
        amount: i64,
    ) -> Result<Outcome<Reply>, Error> {
        let row = self
            .client
            .query_opt(&self.debit, &[&key, &hash, &account, &amount])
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
            _ => {
                let (account, amount) = signed(&command).ok_or("not implemented")?;
                client.debit(key, hash, account, amount).await?
            }
        };
        Ok(Late::Written(outcome))
    }
}

// ---- Postgres, with the application gathering debits into transactions -------

struct Debit {
    job: Job,
    key: Uuid,
    hash: Uuid,
    account: i64,
    amount: i64,
}

/// Takes whatever arrived during the last transaction and puts it in the next,
/// as somedb does with its log. Each account belongs to one batcher.
async fn batcher(client: Client, mut inbox: UnboundedReceiver<Debit>) {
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
                    let outcome = client.debit(d.key, d.hash, d.account, d.amount).await;
                    d.job.answer(outcome.map(Late::Written));
                }
            }
        }
        batch.clear();
    }
}

async fn transact(client: &Client, batch: &[Debit]) -> Result<Vec<Outcome<Reply>>, Error> {
    let pg = &client.client;
    let keys: Vec<Uuid> = batch.iter().map(|d| d.key).collect();
    let mut ids: Vec<i64> = batch.iter().map(|d| d.account).collect();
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
        let left = match balances.get_mut(&d.account) {
            Some(b) if *b >= d.amount && b.checked_sub(d.amount).is_some() => {
                *b -= d.amount;
                *b
            }
            b => {
                outcomes.push(refused(b.copied()));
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

struct Redis {
    /// Commands from all requests are pipelined on these.
    connections: Vec<MultiplexedConnection>,
    turn: AtomicUsize,
    debit: String,
    create: String,
}

impl Redis {
    async fn connect(socket: &str, connections: usize) -> Result<Redis, Error> {
        let client = redis::Client::open(format!("redis+unix://{socket}"))?;
        let mut list = Vec::new();
        for _ in 0..connections.max(1) {
            list.push(client.get_multiplexed_async_connection().await?);
        }
        let mut scripts = Vec::new();
        for script in [DEBIT, CREATE] {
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
            create: scripts.pop().expect("two"),
            debit: scripts.pop().expect("two"),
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
        let (script, account, amount) = match command {
            Command::CreateAccount { account, balance } => (
                &self.create,
                i64::try_from(account)?,
                i64::try_from(balance)?,
            ),
            _ => {
                let (account, amount) = signed(&command).ok_or("not implemented")?;
                (&self.debit, account, amount)
            }
        };
        let (status, reply): (i64, i64) = redis::cmd("EVALSHA")
            .arg(script)
            .arg(2)
            .arg(format!("account:{account}"))
            .arg(format!("request:{key:032x}"))
            .arg(hash(&command).simple().to_string())
            .arg(amount)
            .query_async(&mut connection)
            .await?;
        Ok(Late::Written(match status {
            0 => done(reply),
            1 => Outcome::IdConflict,
            2 => refused(None),
            3 => refused(Some(reply)),
            _ => Outcome::Rejected(Reply::Exists),
        }))
    }
}

// -------------------------------------------------------------------------------

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [listen, workers, kind, socket, connections] = &args[..] else {
        eprintln!("usage: see the top of rival.rs");
        std::process::exit(2);
    };
    let connections: usize = connections.parse()?;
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
