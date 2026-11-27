//! The example application as one program: HTTP API and database.
//!
//! ```text
//! dimedb-server <dir> [--listen 127.0.0.1:8080] [--workers n] [--log-mb n]
//!                     [--retry-window seconds] [--lookup-window seconds]
//!                     [--disk-limit-mb n] [--max-rows n] [--max-request-ids n]
//! ```
//!
//! `--retry-window` is how long a request can be retried with the same key (600).
//! 0 keeps every key for ever. `--lookup-window` is how long what became of it
//! can be looked up (3600). `--disk-limit-mb` refuses new changes near that
//! size (0, no limit). `--max-rows` refuses changes that would add rows past
//! that many, and `--max-request-ids` refuses new changes while that many
//! request IDs are held (0, no limit, for both).

use std::net::TcpListener;
use std::path::Path;
use std::process::exit;
use std::sync::Arc;

use dimedb::{Engine, Options};
use dimedb_http::api::Api;
use dimedb_http::http::{Config, Server};

const RETRY_WINDOW_S: u64 = 600;
const LOOKUP_WINDOW_S: u64 = 3600;

fn main() {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next().filter(|a| !a.starts_with("--")) else {
        usage();
    };
    let mut listen = String::from("127.0.0.1:8080");
    let mut config = Config::default();
    let mut options = Options::default();
    options.limits.retry_window_ms = Some(RETRY_WINDOW_S * 1000);
    options.limits.lookup_window_ms = Some(LOOKUP_WINDOW_S * 1000);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--listen" => listen = value,
            "--workers" => config.workers = value.parse().unwrap_or_else(|_| usage()),
            "--log-mb" => {
                let mb: u32 = value.parse().unwrap_or_else(|_| usage());
                options.log_size = u64::from(mb) << 20;
            }
            "--retry-window" => {
                let seconds: u32 = value.parse().unwrap_or_else(|_| usage());
                options.limits.retry_window_ms = (seconds > 0).then(|| u64::from(seconds) * 1000);
            }
            "--lookup-window" => {
                let seconds: u32 = value.parse().unwrap_or_else(|_| usage());
                options.limits.lookup_window_ms = Some(u64::from(seconds) * 1000);
            }
            "--disk-limit-mb" => {
                let mb: u64 = value.parse().unwrap_or_else(|_| usage());
                options.disk_limit = (mb > 0).then_some(mb << 20);
            }
            "--max-rows" => {
                let rows: u64 = value.parse().unwrap_or_else(|_| usage());
                options.limits.max_rows = (rows > 0).then_some(rows);
            }
            "--max-request-ids" => {
                let ids: u64 = value.parse().unwrap_or_else(|_| usage());
                options.limits.max_request_ids = (ids > 0).then_some(ids);
            }
            _ => usage(),
        }
    }

    let listener = TcpListener::bind(&listen).unwrap_or_else(|e| fail(&listen, e));
    let db = Engine::open(Path::new(&dir), options).unwrap_or_else(|e| fail(&dir, e));
    let server = Server::start(listener, Arc::new(Api::new(db)), config)
        .unwrap_or_else(|e| fail(&listen, e));
    eprintln!("dimedb: {dir} on http://{}", server.address());
    // Runs until killed, which is safe: whatever was acknowledged is on disk.
    server.join();
}

fn usage() -> ! {
    eprintln!(
        "usage: dimedb-server <dir> [--listen addr] [--workers n] [--log-mb n] \
         [--retry-window seconds] [--lookup-window seconds] [--disk-limit-mb n] \
         [--max-rows n] [--max-request-ids n]"
    );
    exit(2);
}

fn fail(what: &str, why: impl std::fmt::Display) -> ! {
    eprintln!("dimedb: {what}: {why}");
    exit(1);
}
