//! Pipelined WebSocket + BSATN (`v2.bsatn.spacetimedb`) client for talking to a
//! standalone SpacetimeDB instance running the `bench` module (`bench/spacetimedb`).
//!
//! Uses SpacetimeDB's native binary WebSocket protocol rather than the HTTP/JSON
//! management endpoints: authentication happens once per connection at handshake,
//! reducer arguments and query rows are encoded in compact BSATN, and multiple
//! calls are pipelined concurrently over each WebSocket connection.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Database name published into SpacetimeDB by the benchmark scripts.
pub const DB_NAME: &str = "bench";

const SUBPROTOCOL: &str = "v2.bsatn.spacetimedb";

// ClientMessage tags (v2.bsatn.spacetimedb)
const CLIENT_ONE_OFF_QUERY: u8 = 2;
const CLIENT_CALL_REDUCER: u8 = 3;

// ServerMessage tags (v2.bsatn.spacetimedb)
const SERVER_INITIAL_CONNECTION: u8 = 0;
const SERVER_ONE_OFF_QUERY_RESULT: u8 = 5;
const SERVER_REDUCER_RESULT: u8 = 6;

// Compression tags on ServerMessage frames
const COMPRESSION_NONE: u8 = 0;

enum WsReply {
    Reducer(Result<(), String>),
    Query(Result<Vec<Vec<u8>>, String>),
}

struct WsConn {
    next_id: AtomicU32,
    pending: Arc<Mutex<HashMap<u32, oneshot::Sender<WsReply>>>>,
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

impl WsConn {
    async fn connect(ws_url: &str) -> Result<Self, Error> {
        let mut req = ws_url.into_client_request()?;
        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(SUBPROTOCOL),
        );
        // disable_nagle = true so single-request latency is not delayed by Nagle.
        let (mut ws, _) = connect_async_with_config(req, None, true).await?;

        // Wait for the server's InitialConnection frame before accepting calls.
        loop {
            match ws.next().await {
                Some(Ok(Message::Binary(data))) => {
                    if data.len() >= 2
                        && data[0] == COMPRESSION_NONE
                        && data[1] == SERVER_INITIAL_CONNECTION
                    {
                        break;
                    }
                    return Err(format!(
                        "unexpected initial SpacetimeDB frame (len={}, head={:?})",
                        data.len(),
                        &data[..data.len().min(4)]
                    )
                    .into());
                }
                Some(Ok(Message::Ping(p))) => {
                    ws.send(Message::Pong(p)).await?;
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(e.into()),
                None => return Err("SpacetimeDB WebSocket closed before InitialConnection".into()),
            }
        }

        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let pending: Arc<Mutex<HashMap<u32, oneshot::Sender<WsReply>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        // Writer task: coalesce queued frames with `feed` before flushing once.
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if sink.feed(Message::Binary(frame.into())).await.is_err() {
                    break;
                }
                while let Ok(more) = rx.try_recv() {
                    if sink.feed(Message::Binary(more.into())).await.is_err() {
                        return;
                    }
                }
                if sink.flush().await.is_err() {
                    break;
                }
            }
        });

        // Reader task: decode ReducerResult and OneOffQueryResult frames.
        let pending_reader = pending.clone();
        tokio::spawn(async move {
            while let Some(msg) = stream.next().await {
                let data = match msg {
                    Ok(Message::Binary(b)) => b,
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => continue,
                };
                if let Some((req_id, reply)) = decode_server_message(&data) {
                    let waiter = pending_reader
                        .lock()
                        .expect("pending lock")
                        .remove(&req_id);
                    if let Some(w) = waiter {
                        let _ = w.send(reply);
                    }
                }
            }
            // Drop any remaining waiters so callers see an error instead of hanging.
            pending_reader.lock().expect("pending lock").clear();
        });

        Ok(Self {
            next_id: AtomicU32::new(1),
            pending,
            tx,
        })
    }

    async fn send_and_wait(&self, req_id: u32, frame: Vec<u8>) -> Result<WsReply, Error> {
        let (done_tx, done_rx) = oneshot::channel();
        self.pending
            .lock()
            .expect("pending lock")
            .insert(req_id, done_tx);
        if self.tx.send(frame).is_err() {
            self.pending.lock().expect("pending lock").remove(&req_id);
            return Err("SpacetimeDB WebSocket writer closed".into());
        }
        done_rx
            .await
            .map_err(|_| "SpacetimeDB WebSocket connection closed".into())
    }
}

pub struct SpacetimeClient {
    conns: Vec<WsConn>,
    turn: AtomicUsize,
}

impl SpacetimeClient {
    /// Opens `connections` persistent WebSocket connections speaking
    /// `v2.bsatn.spacetimedb` with compression disabled for minimum latency.
    pub async fn connect(address: &str, connections: usize) -> Result<Self, Error> {
        let host = address
            .strip_prefix("http://")
            .or_else(|| address.strip_prefix("ws://"))
            .unwrap_or(address)
            .trim_end_matches('/');
        let ws_url = format!("ws://{host}/v1/database/{DB_NAME}/subscribe?compression=None");
        let n = connections.max(1);
        let mut conns = Vec::with_capacity(n);
        for _ in 0..n {
            conns.push(WsConn::connect(&ws_url).await?);
        }
        Ok(Self {
            conns,
            turn: AtomicUsize::new(0),
        })
    }

    fn pick(&self) -> &WsConn {
        let idx = self.turn.fetch_add(1, Ordering::Relaxed) % self.conns.len();
        &self.conns[idx]
    }

    /// Invokes a reducer with pre-encoded BSATN arguments over WebSocket.
    /// Returns `Ok(Ok(()))` on commit, or `Ok(Err(msg))` when the reducer returns `Err(msg)`.
    pub async fn call_reducer(
        &self,
        reducer: &str,
        bsatn_args: &[u8],
    ) -> Result<Result<(), String>, Error> {
        let conn = self.pick();
        let req_id = conn.next_id.fetch_add(1, Ordering::Relaxed);
        let mut frame = Vec::with_capacity(1 + 4 + 1 + 4 + reducer.len() + 4 + bsatn_args.len());
        frame.push(CLIENT_CALL_REDUCER);
        frame.extend_from_slice(&req_id.to_le_bytes());
        frame.push(0); // CallReducerFlags::Default
        frame.extend_from_slice(&(reducer.len() as u32).to_le_bytes());
        frame.extend_from_slice(reducer.as_bytes());
        frame.extend_from_slice(&(bsatn_args.len() as u32).to_le_bytes());
        frame.extend_from_slice(bsatn_args);
        match conn.send_and_wait(req_id, frame).await? {
            WsReply::Reducer(r) => Ok(r),
            WsReply::Query(_) => Err("unexpected OneOffQueryResult for CallReducer".into()),
        }
    }

    /// Executes a one-off SQL query over WebSocket and returns the raw BSATN rows
    /// of the first result table.
    #[allow(dead_code)]
    pub async fn query_rows(&self, query: &str) -> Result<Vec<Vec<u8>>, Error> {
        let conn = self.pick();
        let req_id = conn.next_id.fetch_add(1, Ordering::Relaxed);
        let mut frame = Vec::with_capacity(1 + 4 + 4 + query.len());
        frame.push(CLIENT_ONE_OFF_QUERY);
        frame.extend_from_slice(&req_id.to_le_bytes());
        frame.extend_from_slice(&(query.len() as u32).to_le_bytes());
        frame.extend_from_slice(query.as_bytes());
        match conn.send_and_wait(req_id, frame).await? {
            WsReply::Query(Ok(rows)) => Ok(rows),
            WsReply::Query(Err(e)) => Err(format!("spacetime sql error: {e}").into()),
            WsReply::Reducer(_) => Err("unexpected ReducerResult for OneOffQuery".into()),
        }
    }

    /// Bulk-seeds accounts `0..accounts` with `balance` via `seed_accounts`.
    pub async fn seed(&self, accounts: u64, balance: u64) -> Result<(), Error> {
        const CHUNK: u64 = 10_000;
        let mut start = 0;
        while start < accounts {
            let count = CHUNK.min(accounts - start);
            let mut args = [0u8; 24];
            args[0..8].copy_from_slice(&start.to_le_bytes());
            args[8..16].copy_from_slice(&count.to_le_bytes());
            args[16..24].copy_from_slice(&balance.to_le_bytes());
            match self.call_reducer("seed_accounts", &args).await? {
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

/// Encodes 6 `u64` reducer arguments as BSATN (48 bytes).
#[allow(dead_code)]
pub fn encode_6_u64(a: u64, b: u64, c: u64, d: u64, e: u64, f: u64) -> [u8; 48] {
    let mut out = [0u8; 48];
    out[0..8].copy_from_slice(&a.to_le_bytes());
    out[8..16].copy_from_slice(&b.to_le_bytes());
    out[16..24].copy_from_slice(&c.to_le_bytes());
    out[24..32].copy_from_slice(&d.to_le_bytes());
    out[32..40].copy_from_slice(&e.to_le_bytes());
    out[40..48].copy_from_slice(&f.to_le_bytes());
    out
}

/// Encodes 7 `u64` reducer arguments as BSATN (56 bytes).
pub fn encode_7_u64(a: u64, b: u64, c: u64, d: u64, e: u64, f: u64, g: u64) -> [u8; 56] {
    let mut out = [0u8; 56];
    out[0..8].copy_from_slice(&a.to_le_bytes());
    out[8..16].copy_from_slice(&b.to_le_bytes());
    out[16..24].copy_from_slice(&c.to_le_bytes());
    out[24..32].copy_from_slice(&d.to_le_bytes());
    out[32..40].copy_from_slice(&e.to_le_bytes());
    out[40..48].copy_from_slice(&f.to_le_bytes());
    out[48..56].copy_from_slice(&g.to_le_bytes());
    out
}

// ---- Minimal BSATN decoder for v2 ServerMessage -----------------------------

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Option<u8> {
        let v = *self.buf.get(self.pos)?;
        self.pos += 1;
        Some(v)
    }

    fn read_u16(&mut self) -> Option<u16> {
        let s = self.buf.get(self.pos..self.pos + 2)?;
        self.pos += 2;
        Some(u16::from_le_bytes([s[0], s[1]]))
    }

    fn read_u32(&mut self) -> Option<u32> {
        let s = self.buf.get(self.pos..self.pos + 4)?;
        self.pos += 4;
        Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_u64(&mut self) -> Option<u64> {
        let s = self.buf.get(self.pos..self.pos + 8)?;
        self.pos += 8;
        Some(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn read_bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.read_u32()? as usize;
        let s = self.buf.get(self.pos..self.pos + len)?;
        self.pos += len;
        Some(s)
    }

    fn read_str(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.read_bytes()?).ok()
    }
}

fn decode_server_message(data: &[u8]) -> Option<(u32, WsReply)> {
    let mut cur = Cursor::new(data);
    if cur.read_u8()? != COMPRESSION_NONE {
        return None;
    }
    match cur.read_u8()? {
        SERVER_REDUCER_RESULT => {
            let req_id = cur.read_u32()?;
            let _timestamp = cur.read_u64()?;
            let outcome = match cur.read_u8()? {
                0 | 1 => Ok(()), // Ok(ReducerOk) or OkEmpty
                2 => {
                    // Err(Bytes) where Bytes is BSATN-encoded String (u32 len + UTF-8).
                    let err_bytes = cur.read_bytes()?;
                    let msg = Cursor::new(err_bytes)
                        .read_str()
                        .unwrap_or("malformed reducer error")
                        .to_string();
                    Err(msg)
                }
                3 => {
                    // InternalError(Box<str>)
                    let msg = cur.read_str()?.to_string();
                    Err(msg)
                }
                other => Err(format!("unknown ReducerOutcome tag {other}")),
            };
            Some((req_id, WsReply::Reducer(outcome)))
        }
        SERVER_ONE_OFF_QUERY_RESULT => {
            let req_id = cur.read_u32()?;
            let res = match cur.read_u8()? {
                0 => {
                    // Ok(QueryRows { tables: Box<[SingleTableRows]> })
                    let table_count = cur.read_u32()?;
                    if table_count == 0 {
                        Ok(Vec::new())
                    } else {
                        let _table_name = cur.read_str()?;
                        let rows = decode_bsatn_row_list(&mut cur)?;
                        Ok(rows)
                    }
                }
                1 => {
                    // Err(Box<str>)
                    Err(cur.read_str()?.to_string())
                }
                other => Err(format!("unknown OneOffQueryResult tag {other}")),
            };
            Some((req_id, WsReply::Query(res)))
        }
        _ => None,
    }
}

fn decode_bsatn_row_list(cur: &mut Cursor<'_>) -> Option<Vec<Vec<u8>>> {
    enum Hint {
        Fixed(usize),
        Offsets(Vec<usize>),
    }
    let hint = match cur.read_u8()? {
        0 => Hint::Fixed(cur.read_u16()? as usize),
        1 => {
            let n = cur.read_u32()? as usize;
            let mut offsets = Vec::with_capacity(n);
            for _ in 0..n {
                offsets.push(cur.read_u64()? as usize);
            }
            Hint::Offsets(offsets)
        }
        _ => return None,
    };
    let rows_data = cur.read_bytes()?;
    match hint {
        Hint::Fixed(size) => {
            if size == 0 {
                return Some(Vec::new());
            }
            let count = rows_data.len() / size;
            let mut out = Vec::with_capacity(count);
            for i in 0..count {
                out.push(rows_data[i * size..(i + 1) * size].to_vec());
            }
            Some(out)
        }
        Hint::Offsets(offsets) => {
            let mut out = Vec::with_capacity(offsets.len());
            for (i, &start) in offsets.iter().enumerate() {
                let end = offsets.get(i + 1).copied().unwrap_or(rows_data.len());
                out.push(rows_data.get(start..end)?.to_vec());
            }
            Some(out)
        }
    }
}
