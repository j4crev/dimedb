//! An example application: seats that can be held and sold, and accounts that
//! cannot be overspent. Its state is three tables, and its rules say which rows
//! to write.

use std::collections::BTreeMap;

use crate::program::{Program, Verdict};
use crate::table::{IndexBy, Row, Table};
use crate::wire::Reader;
use crate::{Decode, Encode, Tables};

/// Seats one buyer may hold or own at once.
pub const SEATS_PER_BUYER: usize = 4;
/// Seats one command may add.
pub const SEATS_PER_COMMAND: u64 = 1_000_000;
/// Seats in all.
pub const MAX_SEATS: u64 = 10_000_000;
/// The whole of a balance, in the millionths a fee is given in.
pub const PER_MILLION: u64 = 1_000_000;

/// What a fee takes from a balance above 0: `per_million` millionths of it,
/// rounded down, but at least 1 and never more than there is.
pub fn fee(balance: u64, per_million: u64) -> u64 {
    let share = u128::from(balance) * u128::from(per_million) / u128::from(PER_MILLION);
    u64::try_from(share).unwrap_or(u64::MAX).max(1).min(balance)
}

pub struct App;

/// A seat that is held or sold. A seat without a row is free.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum Seat {
    /// Held until the time given, in milliseconds. Expired holds stay in place
    /// until somebody else takes the seat.
    #[dimedb(tag = 1)]
    Held { buyer: u64, until_ms: u64 },
    #[dimedb(tag = 2)]
    Sold { buyer: u64 },
}

impl Seat {
    pub fn buyer(&self) -> u64 {
        match *self {
            Seat::Held { buyer, .. } | Seat::Sold { buyer } => buyer,
        }
    }

    /// Sold, or held past `now_ms`.
    pub fn is_live(&self, now_ms: u64) -> bool {
        match *self {
            Seat::Held { until_ms, .. } => until_ms > now_ms,
            Seat::Sold { .. } => true,
        }
    }
}

/// Seats by the buyer who holds or owns them.
pub struct ByBuyer;

impl IndexBy<Seat> for ByBuyer {
    type Key = u64;

    fn key(seat: &Seat) -> Option<u64> {
        Some(seat.buyer())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub struct Account {
    pub balance: u64,
    /// Everything ever added, the opening balance included.
    pub credited: u64,
    pub debited: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Tables)]
#[dimedb(writes = Write)]
pub struct State {
    /// How many seats there are, in its one row.
    #[dimedb(table = 1)]
    pub seat_count: Table<(), u64>,
    /// Seats that are held or sold, by number, and by buyer.
    #[dimedb(table = 2)]
    pub seats: Table<u64, Seat, ByBuyer>,
    #[dimedb(table = 3)]
    pub accounts: Table<u64, Account>,
}

impl State {
    /// How many seats there are: they are numbered from 0.
    pub fn seat_total(&self) -> u64 {
        self.seat_count.get(&()).copied().unwrap_or(0)
    }

    pub fn seat_exists(&self, seat: u64) -> bool {
        seat < self.seat_total()
    }

    /// Seats a buyer owns or holds, not counting expired holds.
    pub fn live_seats(&self, buyer: u64, now_ms: u64) -> usize {
        self.seats
            .find(&buyer)
            .filter(|(_, seat)| seat.is_live(now_ms))
            .count()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum Command {
    #[dimedb(tag = 1)]
    CreateSeats { count: u64 },
    #[dimedb(tag = 2)]
    CreateAccount { account: u64, balance: u64 },
    #[dimedb(tag = 3)]
    Reserve { seat: u64, buyer: u64, hold_ms: u64 },
    #[dimedb(tag = 4)]
    Confirm { seat: u64, buyer: u64 },
    #[dimedb(tag = 5)]
    Cancel { seat: u64, buyer: u64 },
    #[dimedb(tag = 6)]
    Debit { account: u64, amount: u64 },
    #[dimedb(tag = 7)]
    Credit { account: u64, amount: u64 },
    /// Takes a share of whatever the balance is ([`fee`]).
    #[dimedb(tag = 8)]
    Fee { account: u64, per_million: u64 },
    /// Moves money between two different accounts in one request.
    #[dimedb(tag = 9)]
    Transfer { from: u64, to: u64, amount: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum Reply {
    #[dimedb(tag = 1)]
    Ok,
    #[dimedb(tag = 2)]
    Held { until_ms: u64 },
    #[dimedb(tag = 3)]
    Balance(u64),
    #[dimedb(tag = 4)]
    NoSuchSeat,
    #[dimedb(tag = 5)]
    Taken,
    #[dimedb(tag = 6)]
    TooManySeats,
    #[dimedb(tag = 7)]
    NotHolder,
    #[dimedb(tag = 8)]
    NoSuchAccount,
    #[dimedb(tag = 9)]
    Insufficient { balance: u64 },
    #[dimedb(tag = 10)]
    Exists,
    #[dimedb(tag = 11)]
    Invalid,
}

impl Program for App {
    type State = State;
    type Command = Command;
    type Reply = Reply;

    /// 1 stored every seat, free ones too, and its own kind of change.
    const VERSION: u32 = 2;

    fn check(state: &State, command: &Command, now_ms: u64) -> Verdict<Write, Reply> {
        use Verdict::{Accept, Reject};
        let account = |account, now| Write::Accounts(Row::Put(account, now));
        match *command {
            Command::CreateSeats { count } => {
                let total = state.seat_total().saturating_add(count);
                if count == 0 || count > SEATS_PER_COMMAND || total > MAX_SEATS {
                    return Reject(Reply::Invalid);
                }
                Accept(vec![Write::SeatCount(Row::Put((), total))], Reply::Ok)
            }
            Command::CreateAccount {
                account: id,
                balance,
            } => {
                if state.accounts.contains_key(&id) {
                    return Reject(Reply::Exists);
                }
                let now = Account {
                    balance,
                    credited: balance,
                    debited: 0,
                };
                Accept(vec![account(id, now)], Reply::Ok)
            }
            Command::Reserve {
                seat,
                buyer,
                hold_ms,
            } => {
                if !state.seat_exists(seat) {
                    return Reject(Reply::NoSuchSeat);
                }
                let Some(until_ms) = now_ms.checked_add(hold_ms).filter(|_| hold_ms > 0) else {
                    return Reject(Reply::Invalid);
                };
                // Free, or held by a hold that has run out.
                if state.seats.get(&seat).is_some_and(|s| s.is_live(now_ms)) {
                    return Reject(Reply::Taken);
                }
                let mut live = 0usize;
                let mut expired = [0u64; 16];
                let mut expired_len = 0usize;
                for (&s_id, s) in state.seats.find(&buyer) {
                    if s.is_live(now_ms) {
                        live += 1;
                    } else if s_id != seat && expired_len < expired.len() {
                        expired[expired_len] = s_id;
                        expired_len += 1;
                    }
                }
                if live >= SEATS_PER_BUYER {
                    return Reject(Reply::TooManySeats);
                }
                let mut writes = Vec::with_capacity(expired_len + 1);
                for &old_seat in &expired[..expired_len] {
                    writes.push(Write::Seats(Row::Delete(old_seat)));
                }
                let held = Seat::Held { buyer, until_ms };
                writes.push(Write::Seats(Row::Put(seat, held)));
                Accept(writes, Reply::Held { until_ms })
            }
            Command::Confirm { seat, buyer } | Command::Cancel { seat, buyer } => {
                if !state.seat_exists(seat) {
                    return Reject(Reply::NoSuchSeat);
                }
                match state.seats.get(&seat) {
                    Some(&Seat::Held { buyer: b, until_ms }) if b == buyer && until_ms > now_ms => {
                        let row = match command {
                            Command::Confirm { .. } => Row::Put(seat, Seat::Sold { buyer }),
                            _ => Row::Delete(seat),
                        };
                        Accept(vec![Write::Seats(row)], Reply::Ok)
                    }
                    _ => Reject(Reply::NotHolder),
                }
            }
            Command::Debit {
                account: id,
                amount,
            } => {
                let Some(&old) = state.accounts.get(&id) else {
                    return Reject(Reply::NoSuchAccount);
                };
                let Some(balance) = old.balance.checked_sub(amount) else {
                    return Reject(Reply::Insufficient {
                        balance: old.balance,
                    });
                };
                let Some(debited) = old.debited.checked_add(amount) else {
                    return Reject(Reply::Invalid);
                };
                let now = Account {
                    balance,
                    debited,
                    ..old
                };
                Accept(vec![account(id, now)], Reply::Balance(balance))
            }
            Command::Fee {
                account: id,
                per_million,
            } => {
                if per_million == 0 || per_million > PER_MILLION {
                    return Reject(Reply::Invalid);
                }
                let Some(&old) = state.accounts.get(&id) else {
                    return Reject(Reply::NoSuchAccount);
                };
                if old.balance == 0 {
                    return Reject(Reply::Insufficient { balance: 0 });
                }
                let amount = fee(old.balance, per_million);
                let balance = old.balance - amount;
                let Some(debited) = old.debited.checked_add(amount) else {
                    return Reject(Reply::Invalid);
                };
                let now = Account {
                    balance,
                    debited,
                    ..old
                };
                Accept(vec![account(id, now)], Reply::Balance(balance))
            }
            Command::Transfer { from, to, amount } => {
                if from == to || amount == 0 {
                    return Reject(Reply::Invalid);
                }
                let (Some(&source), Some(&destination)) =
                    (state.accounts.get(&from), state.accounts.get(&to))
                else {
                    return Reject(Reply::NoSuchAccount);
                };
                let Some(source_balance) = source.balance.checked_sub(amount) else {
                    return Reject(Reply::Insufficient {
                        balance: source.balance,
                    });
                };
                let (Some(debited), Some(destination_balance), Some(credited)) = (
                    source.debited.checked_add(amount),
                    destination.balance.checked_add(amount),
                    destination.credited.checked_add(amount),
                ) else {
                    return Reject(Reply::Invalid);
                };
                Accept(
                    vec![
                        account(
                            from,
                            Account {
                                balance: source_balance,
                                debited,
                                ..source
                            },
                        ),
                        account(
                            to,
                            Account {
                                balance: destination_balance,
                                credited,
                                ..destination
                            },
                        ),
                    ],
                    Reply::Ok,
                )
            }
            Command::Credit {
                account: id,
                amount,
            } => {
                let Some(&old) = state.accounts.get(&id) else {
                    return Reject(Reply::NoSuchAccount);
                };
                let (Some(balance), Some(credited)) = (
                    old.balance.checked_add(amount),
                    old.credited.checked_add(amount),
                ) else {
                    return Reject(Reply::Invalid);
                };
                let now = Account {
                    balance,
                    credited,
                    ..old
                };
                Accept(vec![account(id, now)], Reply::Balance(balance))
            }
        }
    }

    /// Version 1 stored every seat, a tag each (0 free, 1 held, 2 sold) and
    /// its fields, then the accounts.
    fn upgrade_state(from: u32, input: &mut Reader<'_>) -> Option<State> {
        if from != 1 {
            return None;
        }
        let mut state = State::default();
        let seats = input.u64()?;
        if seats > MAX_SEATS {
            return None;
        }
        for number in 0..seats {
            let seat = match input.u8()? {
                0 => continue,
                1 => Seat::Held {
                    buyer: input.u64()?,
                    until_ms: input.u64()?,
                },
                2 => Seat::Sold {
                    buyer: input.u64()?,
                },
                _ => return None,
            };
            state.seats.put(number, seat);
        }
        if seats > 0 {
            state.seat_count.put((), seats);
        }
        for (id, account) in BTreeMap::<u64, Account>::decode(input)? {
            state.accounts.put(id, account);
        }
        Some(state)
    }

    /// The replies have not changed since version 1.
    fn upgrade_reply(from: u32, input: &mut Reader<'_>) -> Option<Reply> {
        (from == 1).then(|| Reply::decode(input)).flatten()
    }
}
