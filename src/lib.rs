//! dimeDB: a durable, in-memory transactional state machine embedded in your process.
//!
//! The application implements [`Program`]: `check` judges a command and says
//! which rows of its [`table`]s to write. The database makes the writes. The
//! types' encodings are derived with [`Encode`] and [`Decode`] (see [`wire`]),
//! and the state's with [`Tables`]. One writer judges commands in
//! order, changes are appended to a log, and lock-free readers observe a
//! published Copy-on-Write snapshot of flushed changes.
//!
//! # Calling it
//!
//! [`Engine::call`] blocks until the outcome is known. [`Engine::call_async`]
//! returns a future instead, which any async runtime can await; so does
//! [`Engine::lookup_async`]. [`Engine::submit`] sends outcomes to a [`Sink`],
//! for a caller with an event loop of its own.
//!
//! # What a reply promises
//!
//! - [`Outcome::Done`]: the change is on stable storage, as far as the disk
//!   tells the truth about flushes, and will be there after recovery.
//! - [`Outcome::Rejected`]: nothing changed. Everything the decision looked at
//!   was on stable storage when the reply left.
//! - [`Outcome::Unknown`]: the disk failed. Reopen and retry the same request
//!   ID (within the retry window, if there is one); it is applied at most once.
//! - [`Outcome::KeyExpired`], only with [`Limits::retry_window_ms`]: the
//!   request ID is too old. Nothing changed now. [`Engine::lookup`] says
//!   whether an earlier attempt did change something.
//! - [`Outcome::DiskFull`], only with [`Options::disk_limit`]: nothing changed.
//! - [`Outcome::TooManyRows`], only with [`Limits::max_rows`]: nothing changed.
//! - [`Outcome::TooManyIds`], only with [`Limits::max_request_ids`]: nothing
//!   changed.
//! - Anything a reader saw survives a crash.
//!
//! [`Engine::backup`] copies the data while it runs. [`Engine::subscribe`]
//! and [`feed`] stream committed changes in sequence order, and
//! [`Engine::log_shipper`] exposes a transport-agnostic hook for external
//! replication crates. [`invariants`] provides reusable checks enforced via
//! [`Program::check_invariants`], and [`Engine::set_checker`] swaps rule
//! evaluators (such as `dimedb-wasm`) without restarting.
//!
//! This crate is the embedded database engine alone, with no networking or
//! query server. Optional ecosystem crates build on top of it:
//! - `dimedb-replication`: asynchronous TCP log shipping and warm `Standby` replicas
//! - `dimedb-wasm`: sandboxed WebAssembly rules, hot-swap, shadow mode, and `DynamicEngine`
//! - `dimedb-cli`: `dimedb.toml` schema tooling (`diff`, `plan`, `gen`, `export`, `feed`)
//! - `dimedb-http`: an HTTP server for the example application used by the benchmarks

// So that the derives, which name `::dimedb`, work in this crate too.
extern crate self as dimedb;

pub mod app;
pub mod branch;
#[doc(hidden)]
pub mod btree;
pub mod core;
pub mod disk;
pub mod engine;
pub mod feed;
pub mod invariants;
pub mod log;
pub mod program;
pub mod store;
pub mod table;
pub mod wire;

pub use crate::branch::{Branch, BranchOptions};
pub use crate::core::{Checker, Limits, Outcome, key_time};
pub use crate::engine::{
    BackupError, Completion, Engine, Lookup, LookupError, Lookups, Options, Pending, Sink, Stopped,
    Submission, completions,
};
pub use crate::feed::{BatchReceiver, ChangeEvent, FeedSubscription, LogShipper, ShipBatch};
pub use crate::invariants::{Hold, InvariantError};
pub use crate::program::{Program, Verdict, Write};
pub use crate::store::{Copied, OpenTimes, SnapshotPolicy, StoredSchema};
pub use crate::table::{Chunk, IndexBy, Row, Table, Tables};
pub use crate::wire::{Decode, Encode};
/// The derives, in the macro namespace beside the traits of the same names.
pub use dimedb_derive::{Decode, Encode, Tables};
