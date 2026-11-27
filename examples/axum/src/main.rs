//! dimeDB inside an ordinary axum web application: the database is a value the
//! handlers share, not a server they connect to.
//!
//! ```text
//! cargo run --release -p dimedb-axum-example [data directory]
//!
//! POST /accounts               {"id": 7, "balance": 100}
//! POST /accounts/{id}/debit    {"amount": 30}
//! GET  /accounts/{id}
//! GET  /requests/{key}         what became of the request with this key
//! ```
//!
//! Every `POST` needs an `Idempotency-Key` header holding a UUIDv7. An example
//! only: there is no authentication, and nothing limits how many lookups search
//! the files at once.

use std::path::Path;
use std::sync::Arc;

use axum::extract::{FromRequestParts, Path as Segment, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use dimedb::app::{App, Command, Reply};
use dimedb::{Engine, Lookup, LookupError, Options, Outcome};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

type Db = Arc<Engine<App>>;

/// The `Idempotency-Key` header, which dimeDB takes as the request ID.
struct Key(u128);

impl<S: Send + Sync> FromRequestParts<S> for Key {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Key, Response> {
        parts
            .headers
            .get("idempotency-key")
            .and_then(|value| Uuid::parse_str(value.to_str().ok()?).ok())
            .filter(|key| key.get_version_num() == 7)
            .map(|key| Key(key.as_u128()))
            .ok_or_else(|| error(StatusCode::BAD_REQUEST, "idempotency_key_must_be_uuidv7"))
    }
}

#[derive(Deserialize)]
struct NewAccount {
    id: u64,
    balance: u64,
}

#[derive(Deserialize)]
struct Amount {
    amount: u64,
}

fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({ "error": code }))).into_response()
}

/// The response to a command the application judged.
fn judged(reply: Reply) -> (StatusCode, Value) {
    let refused = |status, code| (status, json!({ "error": code }));
    match reply {
        Reply::Ok => (StatusCode::OK, json!({ "ok": true })),
        Reply::Balance(balance) => (StatusCode::OK, json!({ "balance": balance })),
        Reply::Insufficient { balance } => (
            StatusCode::CONFLICT,
            json!({ "error": "insufficient", "balance": balance }),
        ),
        Reply::NoSuchAccount => refused(StatusCode::NOT_FOUND, "no_such_account"),
        Reply::Exists => refused(StatusCode::CONFLICT, "exists"),
        Reply::Invalid => refused(StatusCode::UNPROCESSABLE_ENTITY, "invalid"),
        // Replies about seats, which are not served here.
        _ => refused(StatusCode::INTERNAL_SERVER_ERROR, "unexpected"),
    }
}

/// Runs a command, waiting for it to be on disk without holding up a thread.
async fn run(db: &Engine<App>, Key(key): Key, command: Command) -> Response {
    let unprocessable = |code| error(StatusCode::UNPROCESSABLE_ENTITY, code);
    match db.call_async(key, command).await {
        Ok(Outcome::Done(reply) | Outcome::Rejected(reply)) => {
            let (status, body) = judged(reply);
            (status, Json(body)).into_response()
        }
        Ok(Outcome::IdConflict) => unprocessable("idempotency_key_reused"),
        Ok(Outcome::KeyExpired) => unprocessable("idempotency_key_expired"),
        Ok(Outcome::KeyTooNew) => unprocessable("idempotency_key_from_future"),
        Ok(Outcome::TooLarge) => error(StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
        Ok(Outcome::DiskFull) => error(StatusCode::INSUFFICIENT_STORAGE, "disk_full"),
        Ok(Outcome::TooManyRows) => error(StatusCode::INSUFFICIENT_STORAGE, "too_many_rows"),
        Ok(Outcome::TooManyIds) => error(StatusCode::INSUFFICIENT_STORAGE, "too_many_request_ids"),
        // May or may not have happened: retry with the same key.
        Ok(Outcome::Unknown) => error(StatusCode::SERVICE_UNAVAILABLE, "outcome_unknown"),
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "stopped"),
    }
}

async fn create(State(db): State<Db>, key: Key, Json(new): Json<NewAccount>) -> Response {
    let command = Command::CreateAccount {
        account: new.id,
        balance: new.balance,
    };
    run(&db, key, command).await
}

async fn debit(
    State(db): State<Db>,
    Segment(account): Segment<u64>,
    key: Key,
    Json(Amount { amount }): Json<Amount>,
) -> Response {
    run(&db, key, Command::Debit { account, amount }).await
}

async fn balance(State(db): State<Db>, Segment(id): Segment<u64>) -> Response {
    // Reads are answered from memory, at once.
    match db.read(|state| state.accounts.get(&id).map(|a| a.balance)) {
        Some(balance) => Json(json!({ "balance": balance })).into_response(),
        None => error(StatusCode::NOT_FOUND, "no_such_account"),
    }
}

async fn request(State(db): State<Db>, Segment(key): Segment<Uuid>) -> Response {
    let found = match db.lookup_async(key.as_u128()).await {
        Ok(Lookup::Done(reply)) => {
            let (status, response) = judged(reply);
            json!({ "state": "applied", "status": status.as_u16(), "response": response })
        }
        Ok(Lookup::NotYet) => json!({ "state": "not_applied", "retryable": true }),
        Ok(Lookup::Never) => json!({ "state": "not_applied", "retryable": false }),
        Ok(Lookup::Forgotten) => json!({ "state": "unknown" }),
        Err(LookupError::Stopped) => return error(StatusCode::SERVICE_UNAVAILABLE, "stopped"),
        Err(LookupError::Files(why)) => {
            eprintln!("a lookup failed: {why}");
            return error(StatusCode::INTERNAL_SERVER_ERROR, "lookup_failed");
        }
    };
    Json(found).into_response()
}

fn app(db: Db) -> Router {
    Router::new()
        .route("/accounts", post(create))
        .route("/accounts/{id}", get(balance))
        .route("/accounts/{id}/debit", post(debit))
        .route("/requests/{key}", get(request))
        .with_state(db)
}

/// Keys expire after ten minutes, and can be looked up for an hour.
fn options() -> Options {
    let mut options = Options::default();
    options.limits.retry_window_ms = Some(600_000);
    options.limits.lookup_window_ms = Some(3_600_000);
    options
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).unwrap_or("data/axum".into());
    let db = Arc::new(Engine::open(Path::new(&dir), options())?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    eprintln!("{dir} on http://{}", listener.local_addr()?);
    axum::serve(listener, app(db)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    use super::*;

    async fn ask(app: &Router, path: &str, key: Option<Uuid>, body: &str) -> (u16, Value) {
        let mut request = Request::builder().uri(path);
        if let Some(key) = key {
            request = request
                .method("POST")
                .header("idempotency-key", key.to_string())
                .header("content-type", "application/json");
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn debits_once_and_says_what_happened() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../target/axum-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let app = app(Arc::new(Engine::open(&dir, options()).unwrap()));
        let new = r#"{"id":7,"balance":100}"#;
        let created = ask(&app, "/accounts", Some(Uuid::now_v7()), new).await;
        assert_eq!(created, (200, json!({ "ok": true })));

        let key = Uuid::now_v7();
        let path = "/accounts/7/debit";
        let first = (200, json!({ "balance": 70 }));
        assert_eq!(ask(&app, path, Some(key), r#"{"amount":30}"#).await, first);
        assert_eq!(ask(&app, path, Some(key), r#"{"amount":30}"#).await, first);
        let reused = (422, json!({ "error": "idempotency_key_reused" }));
        assert_eq!(ask(&app, path, Some(key), r#"{"amount":31}"#).await, reused);
        assert_eq!(ask(&app, "/accounts/7", None, "").await, first);

        let applied = json!({ "state": "applied", "status": 200, "response": { "balance": 70 } });
        let found = ask(&app, &format!("/requests/{key}"), None, "").await;
        assert_eq!(found, (200, applied));
        let unused = ask(&app, &format!("/requests/{}", Uuid::now_v7()), None, "").await;
        let not_yet = json!({ "state": "not_applied", "retryable": true });
        assert_eq!(unused, (200, not_yet));

        let old_kind = Uuid::from_u128(1);
        let refused = ask(&app, path, Some(old_kind), r#"{"amount":1}"#).await;
        assert_eq!(refused.0, 400);
        drop(app);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
