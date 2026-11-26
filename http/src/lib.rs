//! An HTTP front for somedb's example application, [`somedb::app::App`].
//!
//! It is for demos and benchmarks: every database in the comparisons sits
//! behind this same server. It is not part of the database, and is not meant to
//! compete with a web framework. An application would use its own framework and
//! call [`somedb::Engine`] directly; `examples/axum` shows how.
//!
//! There is no authentication and no TLS.

pub mod api;
pub mod http;
