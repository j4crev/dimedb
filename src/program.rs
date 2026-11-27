//! The application: the part a compiler would generate later.

use std::collections::HashMap;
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

    /// The version of the encodings below. Raise it whenever the encoding of
    /// the state, the changes or the replies changes: every file records the
    /// version that wrote it. A database written by a later version does not
    /// open. One written by an earlier version opens only if it was closed
    /// with [`crate::Engine::close`], through [`Program::upgrade_state`] and
    /// [`Program::upgrade_reply`].
    const VERSION: u32;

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
    /// kept. Test it with [`check_parts`].
    fn part(change: &Self::Change) -> Option<Self::Part>;

    /// A stable encoding, hashed to recognise a retried command. Keep it the
    /// same across versions: a retry of a request made before an upgrade would
    /// otherwise be refused as a reuse of its ID (never applied twice).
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

    /// A whole state as the earlier version `from` encoded it. `None`, the
    /// default, refuses to open. The rules of [`Program::decode_state`] apply.
    ///
    /// Only whole states and stored replies are read from an earlier version.
    /// Its changes never are.
    fn upgrade_state(from: u32, input: &mut Reader<'_>) -> Option<Self::State> {
        let _ = (from, input);
        None
    }

    /// A reply as the earlier version `from` encoded it, kept with its request
    /// ID. `None`, the default, refuses to open, or fails the lookup that
    /// meets it. With a lookup window, replies of every earlier version stay
    /// on disk for that long. The rules of [`Program::decode_state`] apply.
    fn upgrade_reply(from: u32, input: &mut Reader<'_>) -> Option<Self::Reply> {
        let _ = (from, input);
        None
    }
}

/// What a snapshot of what changed gives, set against every change: the two
/// states, when they differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartMismatch<S> {
    /// With every change applied.
    pub all: S,
    /// With only those such a snapshot keeps.
    pub kept: S,
}

/// Checks [`Program::part`] on changes the program made, starting from `state`:
/// applies every change, then only those a snapshot of what changed keeps (the
/// last to each part, and every change without one, in order), and compares.
/// For tests. Nothing checks `part` while the database runs, and a wrong one
/// gives recovery the wrong state.
///
/// Only the states at the end of the list are compared, so a mistake that a
/// later change covers up is not seen: try shorter lists too.
pub fn check_parts<P: Program>(
    state: &P::State,
    changes: &[P::Change],
) -> Result<(), PartMismatch<P::State>> {
    let mut all = state.clone();
    let mut latest = HashMap::new();
    for (i, change) in changes.iter().enumerate() {
        P::apply(&mut all, change);
        if let Some(part) = P::part(change) {
            latest.insert(part, i);
        }
    }
    let mut kept = state.clone();
    for (i, change) in changes.iter().enumerate() {
        if P::part(change).is_none_or(|part| latest.get(&part) == Some(&i)) {
            P::apply(&mut kept, change);
        }
    }
    if all == kept {
        Ok(())
    } else {
        Err(PartMismatch { all, kept })
    }
}
