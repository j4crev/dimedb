//! Shared HTTP client helpers for talking to a standalone SpacetimeDB instance
//! running the `bench` module (`bench/spacetimedb`).

use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::Value;
use tokio::sync::Semaphore;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Database name published into SpacetimeDB by the benchmark scripts.
pub const DB_NAME: &str = "bench";

pub struct SpacetimeClient {
    base: String,
    http: reqwest::Client,
    /// Caps concurrent HTTP connections so rootless Docker port forwarding and
    /// SpacetimeDB's keep-alive pool are not flooded by excess connection churn.
    limit: Arc<Semaphore>,
}

impl SpacetimeClient {
    /// Connects to `address` (e.g. `127.0.0.1:3012`), mints one reusable
    /// identity token so requests skip per-call JWT generation, and builds a
    /// pooled HTTP/1.1 client.
    pub async fn connect(address: &str, pool_size: usize) -> Result<Self, Error> {
        let base = if address.starts_with("http://") || address.starts_with("https://") {
            address.trim_end_matches('/').to_string()
        } else {
            format!("http://{address}")
        };
        let bootstrap = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?;
        let resp = bootstrap
            .post(format!("{base}/v1/identity"))
            .send()
            .await?
            .error_for_status()?;
        let body: Value = resp.json().await?;
        let token = body
            .get("token")
            .and_then(Value::as_str)
            .ok_or("SpacetimeDB /v1/identity missing token")?;

        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))?,
        );
        let pool_size = pool_size.max(1);
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .pool_max_idle_per_host(pool_size)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(120))
            .build()?;
        Ok(Self {
            base,
            http,
            limit: Arc::new(Semaphore::new(pool_size)),
        })
    }

    /// Calls a reducer by name with a JSON array body.
    /// Returns `Ok(())` on HTTP 200, or `Err(reducer_error_message)` on HTTP 530 / 4xx.
    pub async fn call_reducer(
        &self,
        reducer: &str,
        json_args: String,
    ) -> Result<Result<(), String>, Error> {
        let _permit = self.limit.acquire().await?;
        let url = format!("{}/v1/database/{DB_NAME}/call/{reducer}", self.base);
        let mut attempt = 0;
        let resp = loop {
            match self
                .http
                .post(&url)
                .header(CONTENT_TYPE, "application/json")
                .body(json_args.clone())
                .send()
                .await
            {
                Ok(r) => break r,
                Err(_) if attempt < 2 => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(e) => return Err(e.into()),
            }
        };
        let status = resp.status();
        if status.is_success() {
            // Drain body so the keep-alive connection returns to the pool.
            let _ = resp.bytes().await?;
            return Ok(Ok(()));
        }
        let text = resp.text().await?;
        if status.as_u16() == 530 || status.is_client_error() {
            return Ok(Err(text.trim().to_string()));
        }
        Err(format!("spacetime reducer {reducer} HTTP {status}: {text}").into())
    }

    /// Executes a SQL query and returns the parsed rows of the first result set.
    pub async fn sql(&self, query: &str) -> Result<Vec<Vec<Value>>, Error> {
        let _permit = self.limit.acquire().await?;
        let url = format!("{}/v1/database/{DB_NAME}/sql", self.base);
        let mut attempt = 0;
        let resp = loop {
            match self.http.post(&url).body(query.to_string()).send().await {
                Ok(r) => break r,
                Err(_) if attempt < 2 => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(e) => return Err(e.into()),
            }
        };
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await?;
            return Err(format!("spacetime sql HTTP {status}: {text}").into());
        }
        let results: Vec<Value> = resp.json().await?;
        let rows = results
            .into_iter()
            .next()
            .and_then(|mut first| first.get_mut("rows").map(Value::take))
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default();
        let mut parsed = Vec::with_capacity(rows.len());
        for row in rows {
            parsed.push(row.as_array().cloned().unwrap_or_default());
        }
        Ok(parsed)
    }

    /// Bulk-seeds accounts `0..accounts` with `balance` via `seed_accounts`.
    pub async fn seed(&self, accounts: u64, balance: u64) -> Result<(), Error> {
        const CHUNK: u64 = 10_000;
        let mut start = 0;
        while start < accounts {
            let count = CHUNK.min(accounts - start);
            let args = format!("[{start},{count},{balance}]");
            match self.call_reducer("seed_accounts", args).await? {
                Ok(()) => {}
                Err(msg) => return Err(format!("seed_accounts failed: {msg}").into()),
            }
            start += count;
        }
        Ok(())
    }
}

pub fn split_u128(v: u128) -> (u64, u64) {
    ((v >> 64) as u64, v as u64)
}
