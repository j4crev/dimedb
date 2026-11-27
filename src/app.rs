//! A hand-written application, standing in for generated code: seats that can
//! be held and sold, and accounts that cannot be overspent.

use std::collections::{BTreeMap, BTreeSet};

use crate::program::{Program, Verdict};
use crate::wire::{Reader, put_u8, put_u64};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seat {
    Free,
    /// Held until the time given, in milliseconds. Expired holds stay in place
    /// until somebody else takes the seat.
    Held {
        buyer: u64,
        until_ms: u64,
    },
    Sold {
        buyer: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Account {
    pub balance: u64,
    /// Everything ever added, the opening balance included.
    pub credited: u64,
    pub debited: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct State {
    pub seats: Vec<Seat>,
    /// Seats whose current holder or owner is this buyer.
    pub by_buyer: BTreeMap<u64, BTreeSet<u64>>,
    pub accounts: BTreeMap<u64, Account>,
}

impl State {
    pub fn seat(&self, seat: u64) -> Option<Seat> {
        self.seats.get(usize::try_from(seat).ok()?).copied()
    }

    /// Seats a buyer owns or holds, not counting expired holds.
    pub fn live_seats(&self, buyer: u64, now_ms: u64) -> usize {
        self.by_buyer.get(&buyer).map_or(0, |seats| {
            seats
                .iter()
                .filter(|&&s| match self.seat(s) {
                    Some(Seat::Sold { .. }) => true,
                    Some(Seat::Held { until_ms, .. }) => until_ms > now_ms,
                    _ => false,
                })
                .count()
        })
    }

    fn set_seat(&mut self, seat: u64, to: Seat) {
        let Some(slot) = usize::try_from(seat)
            .ok()
            .and_then(|i| self.seats.get_mut(i))
        else {
            return;
        };
        if let Seat::Held { buyer, .. } | Seat::Sold { buyer } = *slot
            && let Some(seats) = self.by_buyer.get_mut(&buyer)
        {
            seats.remove(&seat);
            if seats.is_empty() {
                self.by_buyer.remove(&buyer);
            }
        }
        *slot = to;
        if let Seat::Held { buyer, .. } | Seat::Sold { buyer } = to {
            self.by_buyer.entry(buyer).or_default().insert(seat);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    CreateSeats {
        count: u64,
    },
    CreateAccount {
        account: u64,
        balance: u64,
    },
    Reserve {
        seat: u64,
        buyer: u64,
        hold_ms: u64,
    },
    Confirm {
        seat: u64,
        buyer: u64,
    },
    Cancel {
        seat: u64,
        buyer: u64,
    },
    Debit {
        account: u64,
        amount: u64,
    },
    Credit {
        account: u64,
        amount: u64,
    },
    /// Takes a share of whatever the balance is ([`fee`]).
    Fee {
        account: u64,
        per_million: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    AddSeats {
        count: u64,
    },
    /// A hold was cancelled, or had expired and is being replaced.
    Release {
        seat: u64,
    },
    Hold {
        seat: u64,
        buyer: u64,
        until_ms: u64,
    },
    Sell {
        seat: u64,
        buyer: u64,
    },
    Account {
        account: u64,
        now: Account,
    },
}

/// What one change replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Part {
    Seat(u64),
    Account(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Held { until_ms: u64 },
    Balance(u64),
    NoSuchSeat,
    Taken,
    TooManySeats,
    NotHolder,
    NoSuchAccount,
    Insufficient { balance: u64 },
    Exists,
    Invalid,
}

impl Program for App {
    type State = State;
    type Command = Command;
    type Change = Change;
    type Reply = Reply;
    type Part = Part;

    const VERSION: u32 = 1;

    fn check(state: &State, command: &Command, now_ms: u64) -> Verdict<Change, Reply> {
        use Verdict::{Accept, Reject};
        match *command {
            Command::CreateSeats { count } => {
                let total = (state.seats.len() as u64).saturating_add(count);
                if count == 0 || count > SEATS_PER_COMMAND || total > MAX_SEATS {
                    return Reject(Reply::Invalid);
                }
                Accept(vec![Change::AddSeats { count }], Reply::Ok)
            }
            Command::CreateAccount { account, balance } => {
                if state.accounts.contains_key(&account) {
                    return Reject(Reply::Exists);
                }
                let now = Account {
                    balance,
                    credited: balance,
                    debited: 0,
                };
                Accept(vec![Change::Account { account, now }], Reply::Ok)
            }
            Command::Reserve {
                seat,
                buyer,
                hold_ms,
            } => {
                let Some(current) = state.seat(seat) else {
                    return Reject(Reply::NoSuchSeat);
                };
                let Some(until_ms) = now_ms.checked_add(hold_ms).filter(|_| hold_ms > 0) else {
                    return Reject(Reply::Invalid);
                };
                let expired = match current {
                    Seat::Free => false,
                    Seat::Held { until_ms, .. } if until_ms <= now_ms => true,
                    _ => return Reject(Reply::Taken),
                };
                if state.live_seats(buyer, now_ms) >= SEATS_PER_BUYER {
                    return Reject(Reply::TooManySeats);
                }
                let mut changes = Vec::with_capacity(2);
                if expired {
                    changes.push(Change::Release { seat });
                }
                changes.push(Change::Hold {
                    seat,
                    buyer,
                    until_ms,
                });
                Accept(changes, Reply::Held { until_ms })
            }
            Command::Confirm { seat, buyer } => match state.seat(seat) {
                None => Reject(Reply::NoSuchSeat),
                Some(Seat::Held { buyer: b, until_ms }) if b == buyer && until_ms > now_ms => {
                    Accept(vec![Change::Sell { seat, buyer }], Reply::Ok)
                }
                Some(_) => Reject(Reply::NotHolder),
            },
            Command::Cancel { seat, buyer } => match state.seat(seat) {
                None => Reject(Reply::NoSuchSeat),
                Some(Seat::Held { buyer: b, until_ms }) if b == buyer && until_ms > now_ms => {
                    Accept(vec![Change::Release { seat }], Reply::Ok)
                }
                Some(_) => Reject(Reply::NotHolder),
            },
            Command::Debit { account, amount } => {
                let Some(&old) = state.accounts.get(&account) else {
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
                Accept(
                    vec![Change::Account { account, now }],
                    Reply::Balance(balance),
                )
            }
            Command::Fee {
                account,
                per_million,
            } => {
                if per_million == 0 || per_million > PER_MILLION {
                    return Reject(Reply::Invalid);
                }
                let Some(&old) = state.accounts.get(&account) else {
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
                Accept(
                    vec![Change::Account { account, now }],
                    Reply::Balance(balance),
                )
            }
            Command::Credit { account, amount } => {
                let Some(&old) = state.accounts.get(&account) else {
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
                Accept(
                    vec![Change::Account { account, now }],
                    Reply::Balance(balance),
                )
            }
        }
    }

    fn apply(state: &mut State, change: &Change) {
        match *change {
            Change::AddSeats { count } => {
                let total = (state.seats.len() as u64)
                    .saturating_add(count)
                    .min(MAX_SEATS);
                state.seats.resize(total as usize, Seat::Free);
            }
            Change::Release { seat } => state.set_seat(seat, Seat::Free),
            Change::Hold {
                seat,
                buyer,
                until_ms,
            } => state.set_seat(seat, Seat::Held { buyer, until_ms }),
            Change::Sell { seat, buyer } => state.set_seat(seat, Seat::Sold { buyer }),
            Change::Account { account, now } => {
                state.accounts.insert(account, now);
            }
        }
    }

    fn part(change: &Change) -> Option<Part> {
        match *change {
            // Adds to what there is.
            Change::AddSeats { .. } => None,
            Change::Release { seat } | Change::Hold { seat, .. } | Change::Sell { seat, .. } => {
                Some(Part::Seat(seat))
            }
            Change::Account { account, .. } => Some(Part::Account(account)),
        }
    }

    fn encode_command(command: &Command, out: &mut Vec<u8>) {
        let (tag, fields): (u8, &[u64]) = match *command {
            Command::CreateSeats { count } => (1, &[count]),
            Command::CreateAccount { account, balance } => (2, &[account, balance]),
            Command::Reserve {
                seat,
                buyer,
                hold_ms,
            } => (3, &[seat, buyer, hold_ms]),
            Command::Confirm { seat, buyer } => (4, &[seat, buyer]),
            Command::Cancel { seat, buyer } => (5, &[seat, buyer]),
            Command::Debit { account, amount } => (6, &[account, amount]),
            Command::Credit { account, amount } => (7, &[account, amount]),
            Command::Fee {
                account,
                per_million,
            } => (8, &[account, per_million]),
        };
        put_tagged(out, tag, fields);
    }

    fn encode_change(change: &Change, out: &mut Vec<u8>) {
        match *change {
            Change::AddSeats { count } => put_tagged(out, 1, &[count]),
            Change::Release { seat } => put_tagged(out, 2, &[seat]),
            Change::Hold {
                seat,
                buyer,
                until_ms,
            } => put_tagged(out, 3, &[seat, buyer, until_ms]),
            Change::Sell { seat, buyer } => put_tagged(out, 4, &[seat, buyer]),
            Change::Account { account, now } => {
                put_tagged(out, 5, &[account, now.balance, now.credited, now.debited])
            }
        }
    }

    fn decode_change(r: &mut Reader<'_>) -> Option<Change> {
        // Struct fields are read in the order written here.
        Some(match r.u8()? {
            1 => Change::AddSeats { count: r.u64()? },
            2 => Change::Release { seat: r.u64()? },
            3 => Change::Hold {
                seat: r.u64()?,
                buyer: r.u64()?,
                until_ms: r.u64()?,
            },
            4 => Change::Sell {
                seat: r.u64()?,
                buyer: r.u64()?,
            },
            5 => Change::Account {
                account: r.u64()?,
                now: Account {
                    balance: r.u64()?,
                    credited: r.u64()?,
                    debited: r.u64()?,
                },
            },
            _ => return None,
        })
    }

    fn encode_reply(reply: &Reply, out: &mut Vec<u8>) {
        match *reply {
            Reply::Ok => put_u8(out, 1),
            Reply::Held { until_ms } => put_tagged(out, 2, &[until_ms]),
            Reply::Balance(balance) => put_tagged(out, 3, &[balance]),
            Reply::NoSuchSeat => put_u8(out, 4),
            Reply::Taken => put_u8(out, 5),
            Reply::TooManySeats => put_u8(out, 6),
            Reply::NotHolder => put_u8(out, 7),
            Reply::NoSuchAccount => put_u8(out, 8),
            Reply::Insufficient { balance } => put_tagged(out, 9, &[balance]),
            Reply::Exists => put_u8(out, 10),
            Reply::Invalid => put_u8(out, 11),
        }
    }

    fn encode_state(state: &State, out: &mut Vec<u8>) {
        // `by_buyer` follows from the seats, so it is not stored.
        put_u64(out, state.seats.len() as u64);
        for seat in &state.seats {
            match *seat {
                Seat::Free => put_u8(out, 0),
                Seat::Held { buyer, until_ms } => put_tagged(out, 1, &[buyer, until_ms]),
                Seat::Sold { buyer } => put_tagged(out, 2, &[buyer]),
            }
        }
        put_u64(out, state.accounts.len() as u64);
        for (&id, a) in &state.accounts {
            for field in [id, a.balance, a.credited, a.debited] {
                put_u64(out, field);
            }
        }
    }

    fn decode_state(r: &mut Reader<'_>) -> Option<State> {
        let mut state = State::default();
        let seats = r.u64()?;
        if seats > MAX_SEATS {
            return None;
        }
        for i in 0..seats {
            let seat = match r.u8()? {
                0 => Seat::Free,
                1 => Seat::Held {
                    buyer: r.u64()?,
                    until_ms: r.u64()?,
                },
                2 => Seat::Sold { buyer: r.u64()? },
                _ => return None,
            };
            state.seats.push(Seat::Free);
            state.set_seat(i, seat);
        }
        for _ in 0..r.u64()? {
            let id = r.u64()?;
            let account = Account {
                balance: r.u64()?,
                credited: r.u64()?,
                debited: r.u64()?,
            };
            if state.accounts.insert(id, account).is_some() {
                return None;
            }
        }
        Some(state)
    }

    fn decode_reply(r: &mut Reader<'_>) -> Option<Reply> {
        Some(match r.u8()? {
            1 => Reply::Ok,
            2 => Reply::Held { until_ms: r.u64()? },
            3 => Reply::Balance(r.u64()?),
            4 => Reply::NoSuchSeat,
            5 => Reply::Taken,
            6 => Reply::TooManySeats,
            7 => Reply::NotHolder,
            8 => Reply::NoSuchAccount,
            9 => Reply::Insufficient { balance: r.u64()? },
            10 => Reply::Exists,
            11 => Reply::Invalid,
            _ => return None,
        })
    }
}

fn put_tagged(out: &mut Vec<u8>, tag: u8, fields: &[u64]) {
    put_u8(out, tag);
    for &field in fields {
        put_u64(out, field);
    }
}
