//! How the accounts are laid out in TigerBeetle, shared by the HTTP rival and
//! the load that talks to TigerBeetle itself.

use std::collections::VecDeque;

use tigerbeetle as tb;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The account every balance comes from and goes back to. No account the load
/// generators make is numbered this high.
pub const OPERATOR: u128 = 1 << 100;
pub const LEDGER: u32 = 1;
/// What a transfer is, as TigerBeetle's `code`.
pub const FUNDING: u16 = 1;
pub const MOVE: u16 = 2;
/// Events in the largest request, by default.
const BATCH: u64 = 8189;
/// Requests handed to the client at once while seeding.
const IN_FLIGHT: usize = 8;

/// An account's ID in TigerBeetle, which allows no 0.
pub fn tiger_id(account: u64) -> u128 {
    u128::from(account) + 1
}

/// An account that cannot be overspent, and records its balance after every
/// transfer.
pub fn account(account: u64, creator: u128) -> tb::Account {
    tb::Account {
        id: tiger_id(account),
        ledger: LEDGER,
        code: 1,
        flags: tb::AccountFlags::DebitsMustNotExceedCredits | tb::AccountFlags::History,
        user_data_128: creator,
        ..Default::default()
    }
}

pub async fn create_operator(client: &tb::Client) -> Result<(), Error> {
    let operator = tb::Account {
        id: OPERATOR,
        ledger: LEDGER,
        code: 1,
        ..Default::default()
    };
    let made = client.create_accounts(&[operator]).await?;
    match made.first().map(|r| r.status) {
        Some(tb::CreateAccountStatus::Created | tb::CreateAccountStatus::Exists) => Ok(()),
        _ => Err(format!("the operator account: {made:?}").into()),
    }
}

/// Creates accounts `0..accounts`, each holding `balance`, in full requests.
/// All the accounts come first, then all their opening balances.
pub async fn seed(client: &tb::Client, accounts: u64, balance: u64) -> Result<(), Error> {
    create_operator(client).await?;
    let batches = || {
        (0..accounts)
            .step_by(BATCH as usize)
            .map(|from| from..(from + BATCH).min(accounts))
    };

    let mut pending = VecDeque::new();
    for batch in batches() {
        let new: Vec<tb::Account> = batch.map(|id| account(id, 0)).collect();
        pending.push_back(client.create_accounts(&new));
        if pending.len() == IN_FLIGHT {
            accounts_made(pending.pop_front().expect("some").await?)?;
        }
    }
    for request in pending {
        accounts_made(request.await?)?;
    }

    let mut pending = VecDeque::new();
    for batch in batches() {
        let funding: Vec<tb::Transfer> = batch
            .map(|id| tb::Transfer {
                // No time-based ID is this small.
                id: tiger_id(id),
                debit_account_id: OPERATOR,
                credit_account_id: tiger_id(id),
                amount: balance.into(),
                ledger: LEDGER,
                code: FUNDING,
                ..Default::default()
            })
            .collect();
        pending.push_back(client.create_transfers(&funding));
        if pending.len() == IN_FLIGHT {
            transfers_made(pending.pop_front().expect("some").await?)?;
        }
    }
    for request in pending {
        transfers_made(request.await?)?;
    }
    Ok(())
}

fn accounts_made(results: Vec<tb::CreateAccountResult>) -> Result<(), Error> {
    use tb::CreateAccountStatus as A;
    match results
        .iter()
        .find(|r| !matches!(r.status, A::Created | A::Exists))
    {
        Some(refused) => Err(format!("seeding an account: {refused:?}").into()),
        None => Ok(()),
    }
}

fn transfers_made(results: Vec<tb::CreateTransferResult>) -> Result<(), Error> {
    use tb::CreateTransferStatus as S;
    match results
        .iter()
        .find(|r| !matches!(r.status, S::Created | S::Exists))
    {
        Some(refused) => Err(format!("seeding a balance: {refused:?}").into()),
        None => Ok(()),
    }
}
