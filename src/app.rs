//! An example application: seats that can be held and sold, and accounts that
//! cannot be overspent.

use std::collections::{BTreeMap, BTreeSet};

use crate::program::{Program, Verdict};
use crate::wire::Reader;
use crate::{Decode, Encode};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum Seat {
    #[dimedb(tag = 0)]
    Free,
    /// Held until the time given, in milliseconds. Expired holds stay in place
    /// until somebody else takes the seat.
    #[dimedb(tag = 1)]
    Held { buyer: u64, until_ms: u64 },
    #[dimedb(tag = 2)]
    Sold { buyer: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum Change {
    #[dimedb(tag = 1)]
    AddSeats { count: u64 },
    /// A hold was cancelled, or had expired and is being replaced.
    #[dimedb(tag = 2)]
    Release { seat: u64 },
    #[dimedb(tag = 3)]
    Hold {
        seat: u64,
        buyer: u64,
        until_ms: u64,
    },
    #[dimedb(tag = 4)]
    Sell { seat: u64, buyer: u64 },
    #[dimedb(tag = 5)]
    Account { account: u64, now: Account },
}

/// What one change replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Part {
    Seat(u64),
    Account(u64),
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
}

/// Stored as the seats, then the accounts. `by_buyer` follows from the seats,
/// so it is not stored.
impl Encode for State {
    fn encode(&self, out: &mut Vec<u8>) {
        self.seats.encode(out);
        self.accounts.encode(out);
    }
}

impl Decode for State {
    fn decode(input: &mut Reader<'_>) -> Option<State> {
        let mut state = State::default();
        // The same as a `Vec<Seat>`, read straight into place.
        let seats = input.u64()?;
        if seats > MAX_SEATS {
            return None;
        }
        for i in 0..seats {
            let seat = Seat::decode(input)?;
            state.seats.push(Seat::Free);
            state.set_seat(i, seat);
        }
        state.accounts = BTreeMap::decode(input)?;
        Some(state)
    }
}
