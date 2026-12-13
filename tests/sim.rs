//! Seeded crash simulation of the core and its files against an independent
//! record of what was accepted.
//!
//! `DIMEDB_SIM_RUNS=n` sets how many seeds to run, `DIMEDB_SEED=n` replays one.

mod common;

use std::collections::{HashMap, HashSet, VecDeque};

use common::{FakeDir, Rng};
use dimedb::app::{App, Command, Reply, SEATS_PER_BUYER, Seat, State, Write};
use dimedb::core::{self, Batch, Faults, Limits, Opened, Publisher, Writer};
use dimedb::log::OpenError;
use dimedb::store::{self, Slicer, Store, Times};
use dimedb::{Encode, Outcome, Program, SnapshotPolicy, Tables, Verdict, key_time};

const BUYERS: u64 = 3;
/// How often each kind of command is sent, in [`Sim::command`]'s order, when it
/// is sent at all.
const WEIGHTS: [u64; 9] = [2, 6, 30, 8, 10, 18, 6, 10, 10];

/// What one run sends, drawn at its start: some kinds of command are left out,
/// and the numbers of seats and accounts differ.
#[derive(Debug, Clone, Copy)]
struct Workload {
    weights: [u64; 9],
    seats: u64,
    accounts: u64,
}

impl Workload {
    fn draw(rng: &mut Rng) -> Workload {
        let mut weights = WEIGHTS.map(|w| if rng.chance(25) { 0 } else { w });
        // Without seats or accounts, nothing would ever be written.
        if weights[0] == 0 && weights[1] == 0 {
            weights[1] = WEIGHTS[1];
        }
        Workload {
            weights,
            seats: 4 + rng.below(13),
            accounts: 2 + rng.below(5),
        }
    }
}

macro_rules! check {
    ($cond:expr, $($why:tt)+) => {
        if !$cond {
            return Err(format!($($why)+));
        }
    };
}

#[derive(Debug, Default, Clone, Copy)]
struct Totals {
    operations: u64,
    accepted: u64,
    acknowledged: u64,
    recoveries: u64,
    power_losses: u64,
    kills: u64,
    disk_failures: u64,
    rotations: u64,
    slice_steps: u64,
    chunks: u64,
    passes: u64,
    /// The most logs a recovery had to replay.
    max_replay_logs: u64,
    closes: u64,
    backups: u64,
    backups_opened: u64,
    clock_jumps: u64,
    asks: u64,
    nevers: u64,
    retries: u64,
    conflicts: u64,
    expired: u64,
    too_new: u64,
    disk_full: u64,
    too_many_rows: u64,
    lookups: u64,
}

impl Totals {
    fn add(&mut self, o: Totals) {
        self.operations += o.operations;
        self.accepted += o.accepted;
        self.acknowledged += o.acknowledged;
        self.recoveries += o.recoveries;
        self.power_losses += o.power_losses;
        self.kills += o.kills;
        self.disk_failures += o.disk_failures;
        self.rotations += o.rotations;
        self.slice_steps += o.slice_steps;
        self.chunks += o.chunks;
        self.passes += o.passes;
        self.max_replay_logs = self.max_replay_logs.max(o.max_replay_logs);
        self.closes += o.closes;
        self.backups += o.backups;
        self.backups_opened += o.backups_opened;
        self.clock_jumps += o.clock_jumps;
        self.asks += o.asks;
        self.nevers += o.nevers;
        self.retries += o.retries;
        self.conflicts += o.conflicts;
        self.expired += o.expired;
        self.too_new += o.too_new;
        self.disk_full += o.disk_full;
        self.too_many_rows += o.too_many_rows;
        self.lookups += o.lookups;
    }
}

/// One accepted command, as the simulator saw it accepted. Nothing here is
/// read back from the log.
struct Accepted {
    id: u128,
    command: Command,
    reply: Reply,
    now_ms: u64,
    /// The fold of every accepted change up to and including this one.
    state: State,
}

/// What a reply must say, and what must be on disk by the time it arrives.
struct Expect {
    outcome: Option<Outcome<Reply>>,
    /// Another answer that would do as well.
    or: Option<Outcome<Reply>>,
    depends_on: u64,
    /// The request ID, if this answer says that it will never be applied.
    never: Option<u128>,
}

impl Expect {
    fn of(outcome: Outcome<Reply>, depends_on: u64) -> Expect {
        Expect {
            outcome: Some(outcome),
            or: None,
            depends_on,
            never: None,
        }
    }
}

#[derive(Default)]
struct Oracle {
    log: Vec<Accepted>,
    ids: HashMap<u128, usize>,
    /// No crash may lose anything up to here: a reply or a reader saw it.
    promised: u64,
    now_ms: u64,
    /// The newest time the writer may have refused IDs before. A recovered
    /// writer may refuse no newer ones.
    max_oldest: u64,
    /// IDs made before this are refused, since the last recovery.
    floor: u64,
    /// IDs that a reply or a lookup said would never be applied.
    never: HashSet<u128>,
}

impl Oracle {
    fn state(&self, seq: u64) -> State {
        match seq {
            0 => State::default(),
            n => self.log[n as usize - 1].state.clone(),
        }
    }

    fn last(&self) -> u64 {
        self.log.len() as u64
    }

    fn push(
        &mut self,
        id: u128,
        command: Command,
        changes: &[Write],
        reply: Reply,
    ) -> Result<(), String> {
        check!(
            !self.ids.contains_key(&id),
            "request {id} was applied twice"
        );
        check!(
            !self.never.contains(&id),
            "request {id} was said never to be applied, and then was"
        );
        let before = self.state(self.last());
        let mut state = before.clone();
        for change in changes {
            state.apply(change);
        }
        invariants(&before, &state, &command, self.now_ms)?;
        self.ids.insert(id, self.log.len());
        self.log.push(Accepted {
            id,
            command,
            reply,
            now_ms: self.now_ms,
            state,
        });
        Ok(())
    }

    /// Forgets what a crash was allowed to lose.
    fn truncate(&mut self, seq: u64) {
        for lost in self.log.drain(seq as usize..) {
            self.ids.remove(&lost.id);
        }
        self.now_ms = self.log.last().map_or(0, |a| a.now_ms);
    }
}

/// The application's rules, checked from outside it.
fn invariants(before: &State, after: &State, command: &Command, now_ms: u64) -> Result<(), String> {
    for (i, seat) in before.seats.iter() {
        if let Seat::Sold { .. } = seat {
            check!(after.seats.get(i) == Some(seat), "sold seat {i} changed");
        }
    }
    check!(
        after.seat_total() >= before.seat_total(),
        "seats were taken away"
    );
    if let Some((&last, _)) = after.seats.iter().last() {
        check!(
            after.seat_exists(last),
            "seat {last} is taken, but not there"
        );
    }
    for buyer in 0..BUYERS {
        let live = after.live_seats(buyer, now_ms);
        check!(live <= SEATS_PER_BUYER, "buyer {buyer} has {live} seats");
        let indexed: Vec<&u64> = after.seats.find(&buyer).map(|(seat, _)| seat).collect();
        let scanned: Vec<&u64> = (after.seats.iter())
            .filter(|(_, seat)| seat.buyer() == buyer)
            .map(|(seat, _)| seat)
            .collect();
        check!(
            indexed == scanned,
            "the index of buyer {buyer} disagrees with the seats"
        );
    }
    for (id, account) in after.accounts.iter() {
        let old = before.accounts.get(id);
        let mut want = match (old, command) {
            (None, Command::CreateAccount { balance, .. }) => *balance,
            (Some(old), _) => old.balance,
            _ => return Err(format!("account {id} appeared from nowhere")),
        };
        match command {
            Command::Debit { account, amount } if account == id => {
                want = want.checked_sub(*amount).ok_or("overspent")?;
            }
            Command::Credit { account, amount } if account == id => want += amount,
            Command::Transfer { from, to, amount } => {
                check!(
                    from != to && *amount > 0,
                    "an invalid transfer was accepted"
                );
                check!(
                    before.accounts.contains_key(from) && before.accounts.contains_key(to),
                    "a transfer with a missing account was accepted"
                );
                let old = old.ok_or("a transfer created an account")?;
                let out = if from == id { *amount } else { 0 };
                let in_ = if to == id { *amount } else { 0 };
                want = want.checked_sub(out).ok_or("a transfer overspent")?;
                want = want.checked_add(in_).ok_or("a transfer overflowed")?;
                check!(
                    old.debited.checked_add(out) == Some(account.debited)
                        && old.credited.checked_add(in_) == Some(account.credited),
                    "a transfer left the wrong counters on account {id}"
                );
            }
            Command::Fee {
                account,
                per_million,
            } if account == id => {
                check!(
                    (1..=1_000_000).contains(per_million),
                    "a fee at {per_million} millionths was accepted"
                );
                check!(want > 0, "a fee was taken from an empty account");
                // Worked out here, not by the application.
                let share = u128::from(want) * u128::from(*per_million) / 1_000_000;
                let taken = u64::try_from(share).map_err(|e| e.to_string())?.max(1);
                want = want.checked_sub(taken).ok_or("a fee overspent")?;
            }
            _ => {}
        }
        check!(account.balance == want, "account {id} does not add up");
        check!(
            account.credited - account.debited == account.balance,
            "account {id} totals do not reconcile"
        );
    }
    Ok(())
}

type Open = Opened<App, usize, FakeDir>;

struct Sim {
    rng: Rng,
    dir: FakeDir,
    log_size: u64,
    faults: Faults,
    limits: Limits,
    policy: SnapshotPolicy,
    workload: Workload,
    oracle: Oracle,
    /// Everything ever sent, for retries.
    sent: Vec<(u128, Command)>,
    /// How many request IDs have been made.
    made: u128,
    /// The clients' clock, which request IDs are made by.
    clock: u64,
    /// How far the database's clock is ahead of it.
    ahead: u64,
    totals: Totals,
}

struct Process {
    writer: Writer<App, usize>,
    publisher: Publisher<App>,
    store: Store<FakeDir>,
    /// A share of the state being saved.
    slicing: Option<Slicer<App>>,
    /// The housekeeper has failed, and does nothing more.
    house_failed: bool,
    queue: VecDeque<Batch<App, usize>>,
    expect: Vec<Expect>,
    answered: usize,
    failed: bool,
}

impl Sim {
    fn command(&mut self) -> Command {
        let Workload {
            weights,
            seats,
            accounts,
        } = self.workload;
        let rng = &mut self.rng;
        let seat = rng.below(seats + 1);
        let buyer = rng.below(BUYERS);
        let account = rng.below(accounts);
        let mut left = rng.below(weights.iter().sum());
        let kind = weights
            .iter()
            .position(|&w| {
                let here = left < w;
                left = left.saturating_sub(w);
                here
            })
            .expect("a kind of command");
        match kind {
            0 => Command::CreateSeats {
                count: if self.oracle.state(self.oracle.last()).seat_total() < seats {
                    seats
                } else {
                    0
                },
            },
            1 => Command::CreateAccount {
                account,
                balance: rng.below(1000),
            },
            2 => Command::Reserve {
                seat,
                buyer,
                hold_ms: 1 + rng.below(200),
            },
            3 => Command::Confirm { seat, buyer },
            4 => Command::Cancel { seat, buyer },
            5 => Command::Debit {
                account,
                amount: rng.below(50),
            },
            // Some at rates the application refuses.
            6 => Command::Fee {
                account,
                per_million: [0, 1, 1000, 500_000, 1_000_000, 2_000_000][rng.below(6) as usize],
            },
            7 => Command::Credit {
                account,
                amount: rng.below(50),
            },
            _ => Command::Transfer {
                from: account,
                to: rng.below(accounts),
                amount: rng.below(50),
            },
        }
    }

    /// A new request ID. With a retry window it says when it was made, which
    /// is now and then some time ago, or ahead of the clock.
    fn new_id(&mut self) -> u128 {
        self.made += 1;
        if self.limits.retry_window_ms.is_none() {
            return self.made;
        }
        let time = match self.rng.below(20) {
            0 => self.clock + self.rng.below(1000),
            1 => self.clock.saturating_sub(self.rng.below(4000)),
            _ => self.clock,
        };
        u128::from(time) << 80 | self.made
    }

    /// Why a request ID must be refused at this time, if it must.
    fn refusal(&self, id: u128, now_ms: u64) -> Option<Outcome<Reply>> {
        let window = self.limits.retry_window_ms?;
        if key_time(id) < now_ms.saturating_sub(window).max(self.oracle.floor) {
            Some(Outcome::KeyExpired)
        } else if key_time(id) > now_ms + self.limits.key_skew_ms {
            Some(Outcome::KeyTooNew)
        } else {
            None
        }
    }

    /// Whether these changes must be refused for the rows they would add: found
    /// by making them on a copy.
    fn over_rows(&self, state: &State, changes: &[Write]) -> bool {
        let Some(max) = self.limits.max_rows else {
            return false;
        };
        let rows = |s: &State| -> u64 { State::TAGS.iter().map(|&t| s.rows_in(t) as u64).sum() };
        let mut after = state.clone();
        for change in changes {
            after.apply(change);
        }
        rows(&after) > max && rows(&after) > rows(state)
    }

    fn submit(&mut self, p: &mut Process) -> Result<(), String> {
        // Usually something new; sometimes a retry, sometimes a reused ID.
        let kind = self.rng.below(100);
        let (id, command) = if kind < 15 && !self.sent.is_empty() {
            // Mostly recent requests, which are the ones in doubt.
            let span = if self.rng.chance(60) {
                (self.sent.len() as u64).min(20)
            } else {
                self.sent.len() as u64
            };
            let (id, command) = self.sent[self.sent.len() - 1 - self.rng.below(span) as usize];
            self.totals.retries += 1;
            if kind < 3 {
                (id, self.command())
            } else {
                (id, command)
            }
        } else {
            (self.new_id(), self.command())
        };
        self.sent.push((id, command));
        self.send(p, id, command)
    }

    /// Lets time pass, and says what the database's clock reads.
    fn now(&mut self) -> u64 {
        self.clock += self.rng.below(20);
        // Now and then the database's clock runs ahead by more than the window,
        // and later it is put right.
        if let Some(window) = self.limits.retry_window_ms
            && self.rng.below(500) == 0
        {
            self.totals.clock_jumps += 1;
            self.ahead = match self.ahead {
                0 => window + 1 + self.rng.below(window),
                _ => 0,
            };
        }
        let now = self.clock + self.ahead;
        // And it sometimes jumps backwards a little.
        if self.rng.chance(5) {
            now.saturating_sub(500)
        } else {
            now
        }
    }

    fn send(&mut self, p: &mut Process, id: u128, command: Command) -> Result<(), String> {
        self.totals.operations += 1;
        let now = self.now();
        loop {
            let token = p.expect.len();
            let before = p.writer.last_seq();
            let effective = now.max(self.oracle.now_ms);
            let known = self.oracle.ids.get(&id).copied();
            let state = self.oracle.state(self.oracle.last());
            let verdict = App::check(&state, &command, effective);
            if p.writer.submit(token, id, &command, now).is_err() {
                check!(
                    p.writer.last_seq() == before,
                    "a refused submit changed things"
                );
                check!(p.writer.has_batch(), "an empty batch refused a command");
                p.queue.extend(p.writer.take_batch());
                continue;
            }
            let accepted = p.writer.last_seq() != before;
            // With a window, every request moves the database's time on.
            if let Some(window) = self.limits.retry_window_ms {
                self.oracle.now_ms = effective;
                let oldest = effective.saturating_sub(window);
                self.oracle.max_oldest = self.oracle.max_oldest.max(oldest);
            }
            let expect = if let Some(refusal) = self.refusal(id, effective) {
                check!(!accepted, "request {id} was accepted, despite its age");
                let unstored_full = refusal == Outcome::KeyExpired
                    && p.writer.is_full()
                    && self.limits.retry_window_ms.is_some_and(|w| {
                        p.writer.needed_ms_for_expiry(key_time(id), w) > p.writer.stored_ms()
                    });
                if unstored_full {
                    self.totals.disk_full += 1;
                    Expect::of(Outcome::DiskFull, 0)
                } else {
                    match refusal {
                        Outcome::KeyExpired => self.totals.expired += 1,
                        _ => self.totals.too_new += 1,
                    }
                    Expect {
                        never: (refusal == Outcome::KeyExpired && known.is_none()).then_some(id),
                        ..Expect::of(refusal, 0)
                    }
                }
            } else if let Some(i) = known {
                check!(!accepted, "request {id} was accepted again");
                let original = &self.oracle.log[i];
                let outcome = if original.command == command {
                    Outcome::Done(original.reply)
                } else {
                    self.totals.conflicts += 1;
                    Outcome::IdConflict
                };
                Expect::of(outcome, i as u64 + 1)
            } else {
                match verdict {
                    Verdict::Reject(reply) => {
                        check!(!accepted, "a command that must be refused was accepted");
                        self.oracle.now_ms = effective;
                        Expect::of(Outcome::Rejected(reply), self.oracle.last())
                    }
                    Verdict::Accept(..) if p.writer.is_full() => {
                        check!(!accepted, "a change was accepted on a full disk");
                        self.oracle.now_ms = effective;
                        self.totals.disk_full += 1;
                        Expect::of(Outcome::DiskFull, 0)
                    }
                    Verdict::Accept(ref changes, _) if self.over_rows(&state, changes) => {
                        check!(!accepted, "a change was accepted past the row limit");
                        self.oracle.now_ms = effective;
                        self.totals.too_many_rows += 1;
                        Expect::of(Outcome::TooManyRows, 0)
                    }
                    Verdict::Accept(changes, reply) => {
                        check!(accepted, "a command that must be accepted was not");
                        self.oracle.now_ms = effective;
                        self.oracle.push(id, command, &changes, reply)?;
                        self.totals.accepted += 1;
                        check!(
                            p.writer.last_seq() == self.oracle.last(),
                            "sequence numbers drifted"
                        );
                        check!(
                            *p.writer.state() == self.oracle.state(self.oracle.last()),
                            "the writer's state is wrong"
                        );
                        Expect::of(Outcome::Done(reply), self.oracle.last())
                    }
                }
            };
            p.expect.push(expect);
            return Ok(());
        }
    }

    fn commit(&mut self, p: &mut Process) -> Result<(), String> {
        let Some(batch) = p.queue.pop_front() else {
            return Ok(());
        };
        let mut released = Vec::new();
        let publisher = &mut p.publisher;
        let rotations = p.store.rotations();
        let result = core::commit(
            &mut p.store,
            batch,
            self.faults,
            &mut |changes, seq| publisher.publish(changes, seq),
            &mut |token, outcome| released.push((token, outcome)),
        );
        self.totals.rotations += p.store.rotations() - rotations;
        let was_failed = p.failed;
        p.failed |= result.is_err();
        if result.is_ok() {
            p.writer.set_stored_ms(p.store.stored_ms());
            p.writer.set_durable_seq(p.publisher.seq());
        }
        for (token, outcome) in released {
            check!(token == p.answered, "replies out of order or repeated");
            p.answered += 1;
            if outcome == Outcome::Unknown {
                check!(p.failed, "unknown outcome without a disk failure");
                continue;
            }
            check!(!was_failed, "a failed database answered {outcome:?}");
            let want = &p.expect[token];
            check!(
                want.outcome.as_ref() == Some(&outcome) || want.or.as_ref() == Some(&outcome),
                "expected {:?}, got {outcome:?}",
                want.outcome
            );
            if let (Some(id), Outcome::KeyExpired) = (want.never, &outcome) {
                self.totals.nevers += 1;
                self.oracle.never.insert(id);
            }
            self.totals.acknowledged += 1;
            self.oracle.promised = self.oracle.promised.max(want.depends_on);
        }
        Ok(())
    }

    /// Asks what became of a request, as `Engine::lookup` does before it
    /// searches the files. An expired ID that was never applied is answered
    /// as such, which `Engine::lookup` turns into `Lookup::Never`.
    fn ask(&mut self, p: &mut Process) -> Result<(), String> {
        let (id, _) = match self.sent.len() as u64 {
            n if n > 0 && self.rng.chance(80) => {
                self.sent[(n - 1 - self.rng.below(n.min(20))) as usize]
            }
            // A new one, which may be sent later.
            _ => {
                let made = (self.new_id(), self.command());
                self.sent.push(made);
                made
            }
        };
        self.totals.asks += 1;
        let now = self.now();
        let token = p.expect.len();
        let Ok(found) = p.writer.find(token, id, now) else {
            // No room: nothing was asked.
            p.queue.extend(p.writer.take_batch());
            return Ok(());
        };
        let effective = now.max(self.oracle.now_ms);
        let expired = match self.limits.retry_window_ms {
            Some(window) => {
                self.oracle.now_ms = effective;
                let oldest = effective.saturating_sub(window);
                self.oracle.max_oldest = self.oracle.max_oldest.max(oldest);
                key_time(id) < oldest.max(self.oracle.floor)
            }
            None => false,
        };
        let unstored_full = expired
            && p.writer.is_full()
            && key_time(id) >= p.writer.horizon()
            && self.limits.retry_window_ms.is_some_and(|w| {
                p.writer.needed_ms_for_expiry(key_time(id), w) > p.writer.stored_ms()
            });
        let expect = match self.oracle.ids.get(&id) {
            // Still remembered or not, depending on how it was grouped.
            Some(&i) => Expect {
                or: expired.then_some(Outcome::KeyExpired),
                ..Expect::of(Outcome::Done(self.oracle.log[i].reply), i as u64 + 1)
            },
            None if expired && !unstored_full => Expect {
                never: Some(id),
                ..Expect::of(Outcome::KeyExpired, 0)
            },
            None => {
                check!(found.is_some(), "request {id} is waited for, but not known");
                return Ok(());
            }
        };
        check!(found.is_none(), "request {id} is not waited for");
        p.expect.push(expect);
        Ok(())
    }

    fn read(&mut self, p: &Process) -> Result<(), String> {
        let seq = p.publisher.seq();
        check!(seq <= self.oracle.last(), "readers are ahead of the writer");
        check!(
            *p.publisher.state() == self.oracle.state(seq),
            "readers see a state that never existed (at {seq})"
        );
        self.oracle.promised = self.oracle.promised.max(seq);
        Ok(())
    }

    /// One of the housekeeper's jobs. False if it failed, which stops the
    /// database.
    fn housekeeping(&mut self, p: &mut Process) -> Result<bool, String> {
        if p.house_failed {
            return Ok(false);
        }
        let result: Result<(), OpenError> = match self.rng.below(10) {
            0..=2 => store::ensure_spare(&self.dir, self.log_size).map_err(Into::into),
            3..=7 => self.slice(p)?,
            _ => store::prune(&self.dir, self.faults, &mut |_| {}),
        };
        match result {
            Ok(()) => Ok(true),
            Err(OpenError::Io(e)) if e.kind() != std::io::ErrorKind::NotFound => {
                p.house_failed = true;
                Ok(false)
            }
            Err(e) => Err(format!("housekeeping failed: {e}")),
        }
    }

    /// Goes on with saving a share of the state: starts one, copies a few of its
    /// chunks, or finishes it. Whatever is committed in between is seen by the
    /// chunks still to be copied.
    fn slice(&mut self, p: &mut Process) -> Result<Result<(), OpenError>, String> {
        let Some(mut slicer) = p.slicing.take() else {
            // Now and then made again, as time has passed.
            let refresh = self.rng.chance(20);
            let generation = p.store.generation();
            let started = Slicer::start(&self.dir, generation, self.policy, refresh, self.faults);
            return Ok(started.map(|slicer| p.slicing = slicer));
        };
        let mut done = false;
        for _ in 0..=self.rng.below(4) {
            done = slicer.step(p.publisher.state(), p.publisher.seq());
            if done {
                break;
            }
        }
        if !done || self.rng.chance(30) {
            p.slicing = Some(slicer);
            return Ok(Ok(()));
        }
        let times = Times {
            now_ms: p.writer.now_ms(),
            horizon: p.writer.horizon(),
        };
        let before = match store::saved(&self.dir) {
            Ok(saved) => saved,
            Err(e) => return Ok(Err(e)),
        };
        let written = self.dir.machine().written;
        let built = match slicer.finish(&self.dir, &self.limits, times) {
            Ok(built) => built,
            Err(e) => return Ok(Err(e)),
        };
        if let Some(window) = self.limits.retry_window_ms {
            let durable_horizon = times.now_ms.saturating_sub(window).max(times.horizon);
            p.writer.set_durable_horizon(durable_horizon);
        }
        let written = self.dir.machine().written - written;
        let saved = match store::saved(&self.dir) {
            Ok(saved) => saved,
            Err(e) => return Ok(Err(e)),
        };
        self.totals.slice_steps += 1;
        self.totals.chunks += built.chunks;
        // Counted from the first, so the newest is the number in this run.
        self.totals.passes = self.totals.passes.max(built.passes);
        self.totals.max_replay_logs = self.totals.max_replay_logs.max(built.logs_behind);
        // Work in proportion to the logs taken in: their request IDs, and their
        // share of the state, with room for what is rounded up.
        let logs = saved.generation - before.generation;
        let state = self.oracle.state(self.oracle.last());
        let mut encoded = Vec::new();
        state.encode(&mut encoded);
        let share = (encoded.len() as u64 * logs).div_ceil(self.policy.pass_logs);
        let bound = 2 * self.log_size * logs + 2 * share + 64 * 1024;
        check!(
            written <= bound,
            "saving the state after {logs} logs wrote {written} bytes, over {bound}"
        );
        // Replay is bounded: what was saved a few steps ago is of no more use.
        let replayed = saved.generation - saved.logs_from;
        if built.chunks > 0 {
            check!(
                replayed <= 2 * self.policy.pass_logs + 1,
                "{replayed} logs would be replayed, with a pass every {}",
                self.policy.pass_logs
            );
        }
        Ok(Ok(()))
    }

    /// What [`dimedb::Engine::close`] does to the files, once everything is
    /// committed.
    fn close(&mut self, p: &mut Process) -> Result<(), String> {
        if p.failed || p.house_failed {
            return Ok(());
        }
        // The housekeeper finishes what it is at before it closes.
        p.slicing = None;
        if p.store.rotate(p.writer.last_seq() + 1).is_err() {
            p.failed = true;
            return Ok(());
        }
        self.totals.rotations += 1;
        let generation = p.store.generation();
        let times = Times {
            now_ms: p.writer.now_ms(),
            horizon: p.writer.horizon(),
        };
        let result = store::write_closed_whole::<App, _>(
            &self.dir,
            generation,
            p.publisher.state(),
            p.publisher.seq(),
            &self.limits,
            times,
            self.faults,
        )
        .and_then(|_| {
            if let Some(window) = self.limits.retry_window_ms {
                let durable_horizon = times.now_ms.saturating_sub(window).max(times.horizon);
                p.writer.set_durable_horizon(durable_horizon);
            }
            store::prune(&self.dir, self.faults, &mut |_| {})
        });
        match result {
            Ok(()) => self.totals.closes += 1,
            Err(OpenError::Io(e)) if e.kind() != std::io::ErrorKind::NotFound => {
                p.house_failed = true;
            }
            Err(e) => return Err(format!("closing failed: {e}")),
        }
        Ok(())
    }

    /// What [`dimedb::Engine::backup`] does, once everything is committed: a
    /// new log, and a copy up to it. Then the copy is opened, sometimes after
    /// it was cut short. Whole, it holds everything accepted; cut short, it
    /// refuses to open, or is empty.
    fn backup(&mut self, p: &mut Process) -> Result<(), String> {
        if p.failed || p.house_failed {
            return Ok(());
        }
        if p.store.rotate(p.writer.last_seq() + 1).is_err() {
            p.failed = true;
            return Ok(());
        }
        self.totals.rotations += 1;
        let to = FakeDir::new(self.rng.next());
        let cut = self.rng.chance(30);
        if cut {
            to.machine().dies_in = Some(self.rng.below(40));
        }
        let made = store::backup(&self.dir, &to, p.store.generation(), self.faults);
        let whole = match made {
            Ok(_) => true,
            Err(OpenError::Io(_)) if cut => false,
            Err(e) => return Err(format!("a backup failed: {e}")),
        };
        self.totals.backups += 1;
        if self.rng.chance(50) {
            to.power_loss();
        } else {
            to.kill();
        }
        let want = self.oracle.state(self.oracle.last());
        match core::open::<App, (), _>(to, self.log_size, self.limits, self.faults) {
            Ok(copy) => {
                let (seq, state) = (copy.publisher.seq(), copy.publisher.state());
                let empty = seq == 0 && *state == State::default();
                check!(
                    (seq == self.oracle.last() && *state == want) || (!whole && empty),
                    "a backup opened at change {seq} of {}, cut short: {}",
                    self.oracle.last(),
                    !whole
                );
                if !empty || whole {
                    self.totals.backups_opened += 1;
                }
            }
            Err(OpenError::Corrupt(_)) if !whole => {}
            Err(e) => return Err(format!("a backup did not open: {e}")),
        }
        Ok(())
    }

    fn crash(&mut self) {
        if self.rng.chance(50) {
            self.totals.power_losses += 1;
            self.dir.power_loss();
        } else {
            self.totals.kills += 1;
            self.dir.kill();
        }
    }

    /// Opens the database, crashing during recovery as often as luck has it.
    fn recover(&mut self, fail_per_mille: u64) -> Result<Process, String> {
        for attempt in 0..100 {
            {
                let mut machine = self.dir.machine();
                let calm = attempt >= 6;
                machine.fail_per_mille = if calm { 0 } else { fail_per_mille * 2 };
                machine.dies_in = (!calm && self.rng.chance(20)).then(|| self.rng.below(8));
            }
            let opened: Result<Open, OpenError> =
                core::open(self.dir.clone(), self.log_size, self.limits, self.faults);
            match opened {
                Ok(Opened {
                    writer,
                    publisher,
                    store,
                }) => {
                    let mut machine = self.dir.machine();
                    machine.fail_per_mille = fail_per_mille;
                    machine.dies_in = None;
                    drop(machine);
                    self.totals.recoveries += 1;
                    return Ok(Process {
                        writer,
                        publisher,
                        store,
                        slicing: None,
                        house_failed: false,
                        queue: VecDeque::new(),
                        expect: Vec::new(),
                        answered: 0,
                        failed: false,
                    });
                }
                Err(OpenError::Io(e)) if e.kind() != std::io::ErrorKind::NotFound => self.crash(),
                Err(e) => return Err(format!("recovery failed: {e}")),
            }
        }
        Err("recovery never succeeded".into())
    }

    fn after_recovery(&mut self, p: &Process) -> Result<(), String> {
        let seq = p.publisher.seq();
        // 1 and 2: nothing promised is gone.
        check!(
            seq >= self.oracle.promised,
            "recovered to {seq}, but {} was promised",
            self.oracle.promised
        );
        check!(seq <= self.oracle.last(), "recovery invented changes");
        // 3: an unbroken prefix of what was accepted.
        let judged = self.oracle.now_ms;
        self.oracle.truncate(seq);
        let want = self.oracle.state(seq);
        check!(
            *p.publisher.state() == want,
            "readers recovered a wrong state"
        );
        check!(
            *p.writer.state() == want,
            "the writer recovered a wrong state"
        );
        check!(p.writer.last_seq() == seq, "the writer is out of step");
        // Time that nothing stored relied on may be lost, but not the time of
        // what was recovered. The refusals that rested on it are checked when
        // their IDs come back.
        let recovered = p.writer.now_ms();
        check!(
            (self.oracle.now_ms..=judged).contains(&recovered),
            "the writer recovered time {recovered}, outside {}..={judged}",
            self.oracle.now_ms
        );
        self.oracle.now_ms = recovered;
        let window = self.limits.retry_window_ms;
        if window.is_some() {
            check!(
                p.writer.horizon() <= self.oracle.max_oldest,
                "IDs made since {} are refused, but only those before {} may be",
                p.writer.horizon(),
                self.oracle.max_oldest
            );
            self.oracle.floor = p.writer.horizon();
        }
        let oldest = window.map_or(0, |w| {
            let oldest = self.oracle.now_ms.saturating_sub(w);
            oldest.max(self.oracle.floor)
        });
        let mut forgotten = Vec::new();
        for (i, a) in self.oracle.log.iter().enumerate() {
            // Older ones may be forgotten, as they can no longer be retried.
            if window.is_some() && key_time(a.id) < oldest {
                forgotten.push(i);
                continue;
            }
            check!(
                p.writer.recorded(a.id) == Some((i as u64 + 1, a.reply)),
                "request {} was forgotten",
                a.id
            );
        }
        // Those can still be looked up, or are older than what is on record.
        for _ in 0..forgotten.len().min(4) {
            let i = forgotten[self.rng.below(forgotten.len() as u64) as usize];
            let a = &self.oracle.log[i];
            self.totals.lookups += 1;
            match store::find::<App, _>(&self.dir, a.id, self.faults) {
                Ok(Some(found)) => check!(
                    found == (i as u64 + 1, a.reply),
                    "request {} was looked up as {found:?}",
                    a.id
                ),
                Ok(None) => check!(
                    key_time(a.id) < p.store.kept_from(),
                    "request {} is not on record, but should be since {}",
                    a.id,
                    p.store.kept_from()
                ),
                Err(OpenError::Io(_)) => {}
                Err(e) => return Err(format!("a lookup failed: {e}")),
            }
        }
        // Whatever readers can see now is promised too.
        self.oracle.promised = seq;
        Ok(())
    }

    fn generation(&mut self, fail_per_mille: u64) -> Result<(), String> {
        let mut p = self.recover(fail_per_mille)?;
        self.after_recovery(&p)?;
        // 4: retrying what is stored applies nothing.
        for _ in 0..3 {
            if self.oracle.last() > 0 {
                let a = &self.oracle.log[self.rng.below(self.oracle.last()) as usize];
                let (id, command) = (a.id, a.command);
                self.totals.retries += 1;
                self.send(&mut p, id, command)?;
            }
        }
        if self.rng.chance(2) {
            self.dir.machine().dies_in = Some(self.rng.below(60));
        }
        let steps = 1 + self.rng.below(400);
        let mut after_failure = 20;
        for _ in 0..steps {
            match self.rng.below(100) {
                // Full now and then, as if the disk limit were reached.
                0 => p.writer.set_full(self.rng.chance(10)),
                1..=58 => self.submit(&mut p)?,
                59..=68 => p.queue.extend(p.writer.take_batch()),
                69..=83 => self.commit(&mut p)?,
                84..=87 => self.read(&p)?,
                88..=89 => self.ask(&mut p)?,
                _ => {
                    if !self.housekeeping(&mut p)? {
                        break;
                    }
                }
            }
            if p.failed {
                // Look around for a while: nothing may be answered now.
                self.read(&p)?;
                after_failure -= 1;
                if after_failure == 0 {
                    break;
                }
            }
        }
        // Sometimes finish tidily, sometimes die with work outstanding.
        if self.rng.chance(30) {
            p.queue.extend(p.writer.take_batch());
            while !p.queue.is_empty() {
                self.commit(&mut p)?;
            }
            check!(p.answered == p.expect.len(), "a reply never came");
            if self.rng.chance(30) {
                self.backup(&mut p)?;
            }
            if self.rng.chance(30) {
                self.close(&mut p)?;
            }
        } else if self.rng.chance(50) {
            // Die inside the next commit.
            // The commit may start a new log, which is several operations.
            self.dir.machine().dies_in = Some(self.rng.below(6));
            p.queue.extend(p.writer.take_batch());
            self.commit(&mut p)?;
            self.read(&p)?;
        } else if self.rng.chance(50) {
            // Die in the middle of the housekeeper's work.
            self.dir.machine().dies_in = Some(self.rng.below(6));
            for _ in 0..6 {
                if !self.housekeeping(&mut p)? {
                    break;
                }
            }
        }
        self.crash();
        Ok(())
    }
}

fn run(seed: u64, faults: Faults) -> (Totals, Result<(), String>) {
    let mut rng = Rng(seed);
    // Small logs, so that there are many of them.
    let log_size = [16, 32, 64][rng.below(3) as usize] * 1024;
    let mut limits = Limits {
        max_batch_ops: [1, 4, 32, usize::MAX][rng.below(4) as usize],
        max_waiters: [2, 16, 1024][rng.below(3) as usize],
        ..Limits::default()
    };
    // In half the runs, request IDs expire.
    if rng.chance(50) {
        let window = 200 + rng.below(2801);
        limits.retry_window_ms = Some(window);
        limits.key_skew_ms = 100 + rng.below(600);
        // Sometimes what became of a request can be looked up for longer.
        if rng.chance(50) {
            limits.lookup_window_ms = Some(window + rng.below(5000));
        }
    }
    // Passes over the state quick and slow, in chunks small and large.
    let policy = SnapshotPolicy {
        pass_logs: [1, 2, 4, 8][rng.below(4) as usize],
        chunk_rows: [1, 2, 64][rng.below(3) as usize],
    };
    let fail_per_mille = [0, 5, 30, 100][rng.below(4) as usize];
    let workload = Workload::draw(&mut rng);
    // In a quarter of runs, the rows are limited. Drawn apart, so that what a
    // seed does otherwise is as before.
    let mut caps = Rng(seed ^ 0x9e37_79b9_7f4a_7c15);
    if caps.chance(25) {
        limits.max_rows = Some(1 + caps.below(2 * workload.accounts));
    }
    let mut sim = Sim {
        dir: FakeDir::new(seed),
        log_size,
        rng,
        faults,
        limits,
        policy,
        workload,
        oracle: Oracle::default(),
        sent: Vec::new(),
        made: 0,
        clock: 1_000,
        ahead: 0,
        totals: Totals::default(),
    };
    let generations = 4 + sim.rng.below(20);
    let mut result = Ok(());
    for generation in 0..=generations {
        result = if generation < generations {
            sim.generation(fail_per_mille)
        } else {
            // A last recovery to check the last crash.
            sim.recover(0).and_then(|p| sim.after_recovery(&p))
        };
        if let Err(why) = result {
            result = Err(format!("seed {seed}, generation {generation}: {why}"));
            break;
        }
    }
    sim.totals.disk_failures = sim.dir.machine().failures;
    (sim.totals, result)
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} must be a number"))
    })
}

#[test]
fn crashes_never_break_a_promise() {
    let seeds = match env("DIMEDB_SEED") {
        Some(seed) => seed..seed + 1,
        None => 0..env("DIMEDB_SIM_RUNS").unwrap_or(1500),
    };
    let runs = seeds.end - seeds.start;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get() as u64);
    let totals = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|t| {
                let seeds = seeds.clone();
                scope.spawn(move || {
                    let mut totals = Totals::default();
                    for seed in seeds.skip(t as usize).step_by(threads as usize) {
                        let (t, result) = run(seed, Faults::default());
                        totals.add(t);
                        if let Err(why) = result {
                            panic!("{why}\nreplay with DIMEDB_SEED={seed}");
                        }
                    }
                    totals
                })
            })
            .collect();
        let mut totals = Totals::default();
        for worker in workers {
            totals.add(worker.join().expect("a simulation failed"));
        }
        totals
    });
    println!("{runs} runs: {totals:?}");
}

#[test]
fn replays_full_disk_pruned_cold_id_seeds() {
    for seed in [5292, 24863] {
        let (_, result) = run(seed, Faults::default());
        if let Err(why) = result {
            panic!("{why}\nreplay with DIMEDB_SEED={seed}");
        }
    }
}

/// Plants a bug and requires the simulator to find it.
fn detects(name: &str, faults: Faults) {
    const SEEDS: u64 = 500;
    for seed in 0..SEEDS {
        if let (_, Err(why)) = run(seed, faults) {
            println!("{name}: found after {} runs: {why}", seed + 1);
            return;
        }
    }
    panic!("{name}: not found in {SEEDS} runs");
}

#[test]
fn finds_a_backup_whose_names_are_not_synced() {
    detects(
        "backup without syncs",
        Faults {
            backup_no_sync: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_refusal_resting_on_a_time_not_stored() {
    detects(
        "refusal before its time is stored",
        Faults {
            unstored_refusals: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_reply_sent_before_the_flush() {
    detects(
        "reply before flush",
        Faults {
            reply_before_flush: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_read_published_before_the_flush() {
    detects(
        "publish before flush",
        Faults {
            publish_before_flush: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_missing_flush() {
    detects(
        "skip flush",
        Faults {
            skip_flush: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_ignored_checksums() {
    detects(
        "ignore checksums",
        Faults {
            ignore_crc: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_forgotten_request_ids() {
    detects(
        "forget request IDs",
        Faults {
            forget_ids: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_recovery_that_trusts_the_page_cache() {
    detects(
        "no second copy",
        Faults {
            skip_copy: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_new_log_whose_name_was_not_synced() {
    detects(
        "no directory sync for a new log",
        Faults {
            rotate_no_sync: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_snapshot_that_was_not_flushed() {
    detects(
        "unflushed snapshot",
        Faults {
            snapshot_no_flush: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_logs_removed_before_the_snapshot_was_sure_to_last() {
    detects(
        "removal before sync",
        Faults {
            prune_early: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_recovery_that_skips_a_log() {
    detects(
        "skipped log",
        Faults {
            skip_log: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_expired_ids_that_are_not_refused() {
    detects(
        "no expiry check",
        Faults {
            no_expiry_check: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_ids_forgotten_too_early() {
    detects(
        "forget early",
        Faults {
            forget_early: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_id_files_removed_too_early() {
    detects(
        "drop ID files",
        Faults {
            drop_id_files: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_recovery_that_skips_id_files() {
    detects(
        "skip ID files",
        Faults {
            skip_id_files: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_id_files_that_were_not_flushed() {
    detects(
        "unflushed ID file",
        Faults {
            id_file_no_flush: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_slice_dated_by_its_last_chunk() {
    detects(
        "slice dated late",
        Faults {
            slice_last_seq: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_replay_that_starts_at_the_newest_slice() {
    detects(
        "replay from the newest",
        Faults {
            replay_from_newest: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_slice_dropped_while_still_needed() {
    detects(
        "needed slice dropped",
        Faults {
            drop_needed_slice: true,
            ..Faults::default()
        },
    );
}

#[test]
fn finds_a_manifest_that_was_not_flushed() {
    detects(
        "unflushed manifest",
        Faults {
            manifest_no_flush: true,
            ..Faults::default()
        },
    );
}
