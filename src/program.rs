//! The application: the part a compiler would generate later.

use std::fmt::Debug;
use std::hash::Hash;

use crate::wire::Reader;

/// What `check` decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict<C, R> {
    /// Make these changes and send this reply.
    Accept(Vec<C>, R),
    /// Change nothing.
    Reject(R),
}

pub trait Program: 'static {
    type State: Default + Clone + Eq + Debug + Send + Sync + 'static;
    type Command: Send + 'static;
    /// A result to store, not an instruction to re-run.
    type Change: Clone + Debug + Send + 'static;
    type Reply: Clone + Eq + Debug + Send + 'static;
    /// Names a part of the state that a change can replace.
    type Part: Eq + Hash + Clone + Send + 'static;

    /// Reads anything, writes nothing. Time only enters here, through `now_ms`,
    /// so that anything time-dependent is already settled in the changes.
    fn check(
        state: &Self::State,
        command: &Self::Command,
        now_ms: u64,
    ) -> Verdict<Self::Change, Self::Reply>;

    /// Must not fail. The writer, the readers and recovery all use this.
    fn apply(state: &mut Self::State, change: &Self::Change);

    /// The part of the state that `change` replaces, if it replaces one whole.
    /// A snapshot of what changed keeps only the last change to each part, so
    /// changes with the same part must replace each other: the later one,
    /// applied without the earlier, gives what both would, and no change made
    /// between them reads that part. `None` is always safe: the change is
    /// kept.
    fn part(change: &Self::Change) -> Option<Self::Part>;

    /// A stable encoding, hashed to recognise a retried command.
    fn encode_command(command: &Self::Command, out: &mut Vec<u8>);
    /// Every encoded change must be at least one byte long.
    fn encode_change(change: &Self::Change, out: &mut Vec<u8>);
    fn decode_change(input: &mut Reader<'_>) -> Option<Self::Change>;
    fn encode_reply(reply: &Self::Reply, out: &mut Vec<u8>);
    fn decode_reply(input: &mut Reader<'_>) -> Option<Self::Reply>;
    /// The whole state, as kept in a snapshot.
    fn encode_state(state: &Self::State, out: &mut Vec<u8>);
    /// Must not panic, or allocate from a count it has not seen the bytes for.
    fn decode_state(input: &mut Reader<'_>) -> Option<Self::State>;
}
