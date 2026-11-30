//! The application: its rules, and the types they work on. The state is tables
//! ([`crate::table`]), and the types' encodings are usually derived
//! ([`crate::wire`]).

use std::fmt::Debug;

use crate::table::Tables;
use crate::wire::{Decode, Encode, Reader};

/// What `check` decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict<C, R> {
    /// Make these writes and send this reply.
    Accept(Vec<C>, R),
    /// Change nothing.
    Reject(R),
}

/// A write to a program's state: a result to store, not an instruction to
/// re-run.
pub type Write<P> = <<P as Program>::State as Tables>::Write;

pub trait Program: 'static {
    /// Tables, which `#[derive(Tables)]` makes into a state: it says how they
    /// are written, stored and read back.
    type State: Tables;
    /// Encoded only to be hashed, to recognise a retried command. Keep its
    /// encoding the same across versions: a retry of a request made before an
    /// upgrade would otherwise be refused as a reuse of its ID (never applied
    /// twice).
    type Command: Send + Encode + 'static;
    /// Stored with its request ID, to answer a retry.
    type Reply: Clone + Eq + Debug + Send + Encode + Decode + 'static;

    /// The version of the encodings of the state, its writes and the replies.
    /// Raise it whenever one changes: every file records the version that
    /// wrote it. Adding a table is not a change. A database written by a later
    /// version does not open. One written by an earlier version opens only if
    /// it was closed with [`crate::Engine::close`], through
    /// [`Program::upgrade_state`] and [`Program::upgrade_reply`].
    const VERSION: u32;

    /// Optional canonical `dimedb.toml` schema text for this program. When
    /// present, it is stored in the database directory so `dimedb plan` /
    /// `dimedb diff` / `dimedb export` can inspect the database directly.
    const SCHEMA: Option<&'static str> = None;

    /// Reads anything, writes nothing: it says which rows to write. Time only
    /// enters here, through `now_ms`, so that anything time-dependent is
    /// already settled in the writes.
    fn check(
        state: &Self::State,
        command: &Self::Command,
        now_ms: u64,
    ) -> Verdict<Write<Self>, Self::Reply>;

    /// Optional built-in or declared invariants checked on the writes returned
    /// by [`Program::check`] before they are applied. Returning `Some(reply)`
    /// rejects the command with [`crate::Outcome::Rejected`] and changes
    /// nothing.
    fn check_invariants(
        _state: &Self::State,
        _writes: &[Write<Self>],
        _now_ms: u64,
    ) -> Option<Self::Reply> {
        None
    }

    /// A whole state as the earlier version `from` encoded it. `None`, the
    /// default, refuses to open. The rules of [`Decode`] apply.
    ///
    /// Only whole states and stored replies are read from an earlier version.
    /// Its writes never are.
    fn upgrade_state(from: u32, input: &mut Reader<'_>) -> Option<Self::State> {
        let _ = (from, input);
        None
    }

    /// A reply as the earlier version `from` encoded it, kept with its request
    /// ID. `None`, the default, refuses to open, or fails the lookup that
    /// meets it. With a lookup window, replies of every earlier version stay
    /// on disk for that long. The rules of [`Decode`] apply.
    fn upgrade_reply(from: u32, input: &mut Reader<'_>) -> Option<Self::Reply> {
        let _ = (from, input);
        None
    }

    /// Runtime version override (defaults to [`Self::VERSION`]; used by
    /// schema-driven dynamic engines).
    #[doc(hidden)]
    fn runtime_version() -> u32 {
        Self::VERSION
    }

    /// Runtime schema metadata override (defaults to `None`; used by
    /// schema-driven dynamic engines).
    #[doc(hidden)]
    fn runtime_schema() -> Option<crate::store::StoredSchema> {
        None
    }
}
