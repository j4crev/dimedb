//! The example application's HTTP API, written by hand for now.
//!
//! ```text
//! GET  /health
//! GET  /accounts/{id}
//! POST /accounts               {"id": 7, "balance": 100}
//! POST /accounts/{id}/debit    {"amount": 30}
//! POST /accounts/{id}/credit   {"amount": 30}
//! POST /accounts/{id}/fee      {"per_million": 2500}
//! POST /accounts/{id}/transfer {"to": 8, "amount": 30}
//! GET  /seats/{id}
//! POST /seats                  {"count": 500}
//! POST /seats/{id}/hold        {"buyer": 1, "hold_ms": 600000}
//! POST /seats/{id}/confirm     {"buyer": 1}
//! POST /seats/{id}/cancel      {"buyer": 1}
//! GET  /requests/{key}         what became of the request with this key
//! ```
//!
//! A transfer debits `{id}` and credits `to` in one request: `{"ok":true}`.
//!
//! Every `POST` needs an `Idempotency-Key` header holding a UUIDv7, which says
//! when it was made. A key can be retried for as long as the server's retry
//! window; an older one is refused. There is no authentication.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;

use dimedb::app::{App, Command, Reply, Seat};
use dimedb::{Engine, Lookup, LookupError, Lookups, Outcome, Sink, Submission};

use crate::http::{Later, Mailbox, Request, Response, Service, digits};

/// Lookups searching the files at once. More are refused, as each holds a
/// thread.
const LOOKUPS: usize = 4;

/// What a request asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    Health,
    Account(u64),
    Seat(u64),
    Write(u128, Command),
    Lookup(u128),
}

/// An answer that comes later.
pub enum Late {
    Write(Outcome<Reply>),
    Lookup(Result<Lookup<Reply>, LookupError>),
}

impl Sink<Reply> for Mailbox<Late> {
    fn send(&self, tag: u64, outcome: Outcome<Reply>) {
        Mailbox::send(self, tag, Late::Write(outcome));
    }

    fn wake(&self) {
        Mailbox::wake(self);
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewAccount {
    id: u64,
    balance: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Amount {
    amount: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Move {
    to: u64,
    amount: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rate {
    per_million: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Count {
    count: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    buyer: u64,
    hold_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Buyer {
    buyer: u64,
}

fn body<'a, T: Deserialize<'a>>(request: &Request<'a>) -> Result<T, Response> {
    let bad = || Response::error(400, "bad_body");
    // serde would also take the fields as an array.
    if !request.body.trim_ascii_start().starts_with(b"{") {
        return Err(bad());
    }
    serde_json::from_slice(request.body).map_err(|_| bad())
}

fn not_found() -> Response {
    Response::error(404, "not_found")
}

/// Works out what is being asked, or the response that refuses it.
pub fn route(request: &Request<'_>) -> Result<Call, Response> {
    let mut parts = request.path.split('/').skip(1);
    let resource = parts.next().unwrap_or_default();
    let id = parts.next();
    let action = parts.next();
    if parts.next().is_some() {
        return Err(not_found());
    }
    let number = |id: &str| digits(id.as_bytes()).ok_or_else(not_found);
    let allow = |method: &'static str| {
        if request.method == method {
            return Ok(());
        }
        let mut refusal = Response::error(405, "method_not_allowed");
        refusal.allow = Some(if method == "GET" { "GET, HEAD" } else { method });
        Err(refusal)
    };

    let command = match (resource, id, action) {
        ("health", None, None) => {
            allow("GET")?;
            return Ok(Call::Health);
        }
        ("accounts", Some(id), None) => {
            let id = number(id)?;
            allow("GET")?;
            return Ok(Call::Account(id));
        }
        ("seats", Some(id), None) => {
            let id = number(id)?;
            allow("GET")?;
            return Ok(Call::Seat(id));
        }
        ("requests", Some(key), None) => {
            let key = uuid(key.as_bytes()).ok_or_else(not_found)?;
            allow("GET")?;
            return Ok(Call::Lookup(key));
        }
        ("accounts", None, None) => {
            allow("POST")?;
            let NewAccount { id, balance } = body(request)?;
            Command::CreateAccount {
                account: id,
                balance,
            }
        }
        ("accounts", Some(id), Some(action @ ("debit" | "credit"))) => {
            let account = number(id)?;
            allow("POST")?;
            let Amount { amount } = body(request)?;
            if action == "debit" {
                Command::Debit { account, amount }
            } else {
                Command::Credit { account, amount }
            }
        }
        ("accounts", Some(id), Some("transfer")) => {
            let from = number(id)?;
            allow("POST")?;
            let Move { to, amount } = body(request)?;
            Command::Transfer { from, to, amount }
        }
        ("accounts", Some(id), Some("fee")) => {
            let account = number(id)?;
            allow("POST")?;
            let Rate { per_million } = body(request)?;
            Command::Fee {
                account,
                per_million,
            }
        }
        ("seats", None, None) => {
            allow("POST")?;
            let Count { count } = body(request)?;
            Command::CreateSeats { count }
        }
        ("seats", Some(id), Some("hold")) => {
            let seat = number(id)?;
            allow("POST")?;
            let Hold { buyer, hold_ms } = body(request)?;
            Command::Reserve {
                seat,
                buyer,
                hold_ms,
            }
        }
        ("seats", Some(id), Some(action @ ("confirm" | "cancel"))) => {
            let seat = number(id)?;
            allow("POST")?;
            let Buyer { buyer } = body(request)?;
            if action == "confirm" {
                Command::Confirm { seat, buyer }
            } else {
                Command::Cancel { seat, buyer }
            }
        }
        _ => return Err(not_found()),
    };
    match request.header("idempotency-key") {
        Ok(Some(key)) => match uuid(key) {
            Some(key) if is_v7(key) => Ok(Call::Write(key, command)),
            Some(_) => Err(Response::error(400, "idempotency_key_must_be_uuidv7")),
            None => Err(Response::error(400, "bad_idempotency_key")),
        },
        _ => Err(Response::error(400, "idempotency_key_required")),
    }
}

/// A UUID, with or without dashes and double quotes.
fn uuid(text: &[u8]) -> Option<u128> {
    let text = text
        .strip_prefix(b"\"")
        .map_or(Some(text), |t| t.strip_suffix(b"\""))?;
    let dashes: &[usize] = match text.len() {
        32 => &[],
        36 => &[8, 13, 18, 23],
        _ => return None,
    };
    let mut value = 0u128;
    for (i, &b) in text.iter().enumerate() {
        if dashes.contains(&i) {
            if b != b'-' {
                return None;
            }
            continue;
        }
        value = value << 4 | u128::from(char::from(b).to_digit(16)?);
    }
    Some(value)
}

/// Version 7, in the variant that defines it.
fn is_v7(uuid: u128) -> bool {
    (uuid >> 76) & 0xf == 7 && (uuid >> 62) & 0x3 == 0b10
}

pub fn health() -> Response {
    Response::new(200, "{\"ok\":true}")
}

pub fn account(balance: Option<u64>) -> Response {
    match balance {
        Some(balance) => Response::new(200, format!("{{\"balance\":{balance}}}")),
        None => Response::error(404, "no_such_account"),
    }
}

/// `None` if there is no such seat, `Some(None)` if it is free.
fn seat(seat: Option<Option<Seat>>, now_ms: u64) -> Response {
    match seat {
        None => Response::error(404, "no_such_seat"),
        Some(Some(Seat::Sold { buyer })) => {
            Response::new(200, format!("{{\"state\":\"sold\",\"buyer\":{buyer}}}"))
        }
        Some(Some(Seat::Held { buyer, until_ms })) if until_ms > now_ms => Response::new(
            200,
            format!("{{\"state\":\"held\",\"buyer\":{buyer},\"until_ms\":{until_ms}}}"),
        ),
        Some(_) => Response::new(200, "{\"state\":\"free\"}"),
    }
}

pub fn written(outcome: Outcome<Reply>) -> Response {
    match outcome {
        Outcome::Done(reply) | Outcome::Rejected(reply) => match reply {
            Reply::Ok => Response::new(200, "{\"ok\":true}"),
            Reply::Held { until_ms } => Response::new(200, format!("{{\"until_ms\":{until_ms}}}")),
            Reply::Balance(balance) => account(Some(balance)),
            Reply::NoSuchSeat => Response::error(404, "no_such_seat"),
            Reply::NoSuchAccount => Response::error(404, "no_such_account"),
            Reply::Taken => Response::error(409, "taken"),
            Reply::TooManySeats => Response::error(409, "too_many_seats"),
            Reply::NotHolder => Response::error(409, "not_holder"),
            Reply::Exists => Response::error(409, "exists"),
            Reply::Insufficient { balance } => Response::new(
                409,
                format!("{{\"error\":\"insufficient\",\"balance\":{balance}}}"),
            ),
            Reply::Invalid => Response::error(422, "invalid"),
        },
        Outcome::IdConflict => Response::error(422, "idempotency_key_reused"),
        Outcome::KeyExpired => Response::error(422, "idempotency_key_expired"),
        Outcome::KeyTooNew => Response::error(422, "idempotency_key_from_future"),
        Outcome::TooLarge => Response::error(413, "too_large"),
        Outcome::DiskFull => Response::error(507, "disk_full"),
        Outcome::TooManyRows => Response::error(507, "too_many_rows"),
        Outcome::TooManyIds => Response::error(507, "too_many_request_ids"),
        // May or may not have happened: retry with the same key.
        Outcome::Unknown => Response::error(503, "outcome_unknown"),
    }
}

/// What became of a request: `applied`, with the response it was given;
/// `not_applied`, saying whether retrying it may still apply it; or `unknown`,
/// as it is too old.
pub fn looked_up(found: Result<Lookup<Reply>, LookupError>) -> Response {
    match found {
        Ok(Lookup::Done(reply)) => {
            let original = written(Outcome::Done(reply));
            let mut body = format!(
                "{{\"state\":\"applied\",\"status\":{},\"response\":",
                original.status
            )
            .into_bytes();
            body.extend_from_slice(&original.body);
            body.push(b'}');
            Response::new(200, body)
        }
        Ok(Lookup::NotYet) => Response::new(200, "{\"state\":\"not_applied\",\"retryable\":true}"),
        Ok(Lookup::Never) => Response::new(200, "{\"state\":\"not_applied\",\"retryable\":false}"),
        Ok(Lookup::Forgotten) => Response::new(200, "{\"state\":\"unknown\"}"),
        Err(LookupError::Stopped) => Response::error(503, "stopped"),
        Err(LookupError::Files(e)) => {
            eprintln!("dimedb: a lookup failed: {e}");
            Response::error(500, "lookup_failed")
        }
    }
}

/// The API on dimeDB itself.
pub struct Api {
    db: Engine<App>,
    lookups: Lookups<App>,
    searching: Arc<AtomicUsize>,
}

impl Api {
    pub fn new(db: Engine<App>) -> Api {
        Api {
            lookups: db.lookups(),
            db,
            searching: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Looks up on a thread of its own, as it may wait for a flush and search
    /// the files.
    fn lookup(&self, key: u128, later: Later<'_, Late>) -> Option<Response> {
        if self.searching.fetch_add(1, Ordering::AcqRel) >= LOOKUPS {
            self.searching.fetch_sub(1, Ordering::AcqRel);
            return Some(Response::error(503, "busy"));
        }
        let (lookups, searching) = (self.lookups.clone(), self.searching.clone());
        let (mailbox, token) = (later.mailbox(), later.token);
        let spawned = thread::Builder::new()
            .name("dimedb-lookup".into())
            .spawn(move || {
                let found = lookups.lookup(key);
                searching.fetch_sub(1, Ordering::AcqRel);
                mailbox.send(token, Late::Lookup(found));
                mailbox.wake();
            });
        match spawned {
            Ok(_) => None,
            Err(_) => {
                self.searching.fetch_sub(1, Ordering::AcqRel);
                Some(Response::error(503, "busy"))
            }
        }
    }

    pub fn db(&self) -> &Engine<App> {
        &self.db
    }
}

impl Service for Api {
    type Late = Late;
    type Gathered = Vec<Submission<App>>;

    fn call(
        &self,
        request: &Request<'_>,
        later: Later<'_, Self::Late>,
        gathered: &mut Self::Gathered,
    ) -> Option<Response> {
        match route(request) {
            Err(refusal) => Some(refusal),
            Ok(Call::Health) => Some(health()),
            Ok(Call::Account(id)) => Some(account(
                self.db.read(|s| s.accounts.get(&id).map(|a| a.balance)),
            )),
            Ok(Call::Seat(id)) => {
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                let found = self
                    .db
                    .read(|s| s.seat_exists(id).then(|| s.seats.get(&id).copied()));
                Some(seat(found, now_ms))
            }
            Ok(Call::Lookup(key)) => self.lookup(key, later),
            Ok(Call::Write(..)) if self.db.is_stopped() => Some(Response::error(503, "stopped")),
            Ok(Call::Write(request_id, command)) => {
                gathered.push(Submission {
                    request_id,
                    command,
                    tag: later.token,
                    to: later.mailbox(),
                });
                None
            }
        }
    }

    fn submit(&self, gathered: &mut Self::Gathered) {
        if !gathered.is_empty() && self.db.submit_all(gathered).is_err() {
            // It stopped just now. Nothing here happened, but an earlier
            // attempt with the same key may have.
            for s in gathered.drain(..) {
                s.to.send(s.tag, Outcome::Unknown);
                s.to.wake();
            }
        }
    }

    fn finish(&self, late: Late) -> Response {
        match late {
            Late::Write(outcome) => written(outcome),
            Late::Lookup(found) => looked_up(found),
        }
    }
}
