//! somedb: a small database that is compiled together with its application.
//!
//! The application implements [`Program`]: `check` judges a command and says
//! what to change, `apply` makes the change. One writer judges commands in
//! order, changes are appended to a log, and readers see a second copy of the
//! state that only ever holds changes already flushed.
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
//! - Anything a reader saw survives a crash.
//!
//! There is one copy of the data. See the README for what that leaves open.

pub mod api;
pub mod app;
pub mod core;
pub mod disk;
pub mod engine;
pub mod http;
pub mod log;
pub mod program;
pub mod store;
pub mod wire;

pub use crate::core::{Limits, Outcome, key_time};
pub use crate::engine::{
    Completion, Engine, Lookup, LookupError, Lookups, Options, Sink, Stopped, Submission,
    completions,
};
pub use crate::program::{Program, Verdict};
