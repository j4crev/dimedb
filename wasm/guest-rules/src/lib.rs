//! Full WebAssembly guest rules implementing every command of `dimedb::app::App`:
//! `CreateSeats`, `CreateAccount`, `Reserve` (using `host_find` on `ByBuyer`),
//! `Confirm`, `Cancel` (using `host_emit_delete`), `Debit`, `Credit`, `Fee`,
//! and `Transfer`.
//!
//! Compile with:
//! `cargo build --release --target wasm32-unknown-unknown`
//!
//! Optional feature `min-balance-100`: rejects debits that would leave balance < 100
//! (used to test live hot-swap and shadow-mode verdict diffing).

#![no_std]

use core::panic::PanicInfo;

#[panic_handler]
fn panic(_: &PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}

#[link(wasm_import_module = "env")]
unsafe extern "C" {
    fn host_get(table: u32, key_ptr: u32, key_len: u32, out_ptr: u32, out_cap: u32) -> i32;
    fn host_find(
        table: u32,
        idx_key_ptr: u32,
        idx_key_len: u32,
        out_ptr: u32,
        out_cap: u32,
    ) -> i32;
    fn host_emit_put(
        table: u32,
        key_ptr: u32,
        key_len: u32,
        val_ptr: u32,
        val_len: u32,
    ) -> i32;
    fn host_emit_delete(table: u32, key_ptr: u32, key_len: u32) -> i32;
}

const TABLE_SEAT_COUNT: u32 = 1;
const TABLE_SEATS: u32 = 2;
const TABLE_ACCOUNTS: u32 = 3;

const SEATS_PER_BUYER: usize = 4;
const SEATS_PER_COMMAND: u64 = 1_000_000;
const MAX_SEATS: u64 = 10_000_000;
const PER_MILLION: u64 = 1_000_000;

// Fixed scratch regions in linear memory (zero per-call allocation):
// [0..4096)     command input buffer
// [4096..8192)  reply output buffer
// [8192..24576) find/get scratch buffer
static mut SCRATCH: [u8; 24576] = [0u8; 24576];

#[unsafe(no_mangle)]
pub extern "C" fn scratch_ptr() -> u32 {
    (&raw mut SCRATCH) as *mut u8 as u32
}

#[inline]
fn read_u32(buf: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = buf.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

#[inline]
fn read_u64(buf: &[u8], off: usize) -> Option<u64> {
    let bytes: [u8; 8] = buf.get(off..off + 8)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
fn write_u64(buf: &mut [u8], off: usize, v: u64) {
    buf[off..off + 8].copy_from_slice(&v.to_le_bytes());
}

#[inline]
fn fee(balance: u64, per_million: u64) -> u64 {
    let share = u128::from(balance) * u128::from(per_million) / u128::from(PER_MILLION);
    u64::try_from(share).unwrap_or(u64::MAX).max(1).min(balance)
}

#[inline]
fn get_seat_total() -> u64 {
    let mut val = [0u8; 8];
    let n = unsafe { host_get(TABLE_SEAT_COUNT, 0, 0, val.as_mut_ptr() as u32, 8) };
    if n == 8 {
        u64::from_le_bytes(val)
    } else {
        0
    }
}

#[inline]
fn put_seat_total(total: u64) {
    let val = total.to_le_bytes();
    unsafe {
        host_emit_put(TABLE_SEAT_COUNT, 0, 0, val.as_ptr() as u32, 8);
    }
}

/// Decodes a `Seat` wire encoding:
/// tag 1 => Held { buyer: u64, until_ms: u64 } (17 bytes)
/// tag 2 => Sold { buyer: u64 } (9 bytes)
#[derive(Clone, Copy)]
enum Seat {
    Held { buyer: u64, until_ms: u64 },
    Sold,
}

impl Seat {
    #[inline]
    fn decode(buf: &[u8]) -> Option<Self> {
        match *buf.first()? {
            1 => Some(Seat::Held {
                buyer: read_u64(buf, 1)?,
                until_ms: read_u64(buf, 9)?,
            }),
            2 => {
                let _ = read_u64(buf, 1)?;
                Some(Seat::Sold)
            }
            _ => None,
        }
    }

    #[inline]
    fn is_live(self, now_ms: u64) -> bool {
        match self {
            Seat::Held { until_ms, .. } => until_ms > now_ms,
            Seat::Sold => true,
        }
    }
}

#[inline]
fn get_seat(seat: u64) -> Option<Seat> {
    let key = seat.to_le_bytes();
    let mut val = [0u8; 17];
    let n = unsafe { host_get(TABLE_SEATS, key.as_ptr() as u32, 8, val.as_mut_ptr() as u32, 17) };
    if n <= 0 {
        return None;
    }
    Seat::decode(&val[..n as usize])
}

#[inline]
fn put_seat_held(seat: u64, buyer: u64, until_ms: u64) {
    let key = seat.to_le_bytes();
    let mut val = [0u8; 17];
    val[0] = 1;
    write_u64(&mut val, 1, buyer);
    write_u64(&mut val, 9, until_ms);
    unsafe {
        host_emit_put(TABLE_SEATS, key.as_ptr() as u32, 8, val.as_ptr() as u32, 17);
    }
}

#[inline]
fn put_seat_sold(seat: u64, buyer: u64) {
    let key = seat.to_le_bytes();
    let mut val = [0u8; 9];
    val[0] = 2;
    write_u64(&mut val, 1, buyer);
    unsafe {
        host_emit_put(TABLE_SEATS, key.as_ptr() as u32, 8, val.as_ptr() as u32, 9);
    }
}

#[inline]
fn delete_seat(seat: u64) {
    let key = seat.to_le_bytes();
    unsafe {
        host_emit_delete(TABLE_SEATS, key.as_ptr() as u32, 8);
    }
}

/// Counts live seats for `buyer` using `host_find` on the `ByBuyer` index,
/// collecting up to 16 expired hold seat IDs (excluding `target_seat`) for
/// lazy cleanup.
#[inline]
fn scan_buyer_seats(
    buyer: u64,
    target_seat: u64,
    now_ms: u64,
    expired: &mut [u64; 16],
) -> (usize, usize) {
    let key = buyer.to_le_bytes();
    let out_ptr = unsafe { (&raw mut SCRATCH).cast::<u8>().add(8192) };
    let cap = 16384u32;
    let n = unsafe { host_find(TABLE_SEATS, key.as_ptr() as u32, 8, out_ptr as u32, cap) };
    if n < 0 {
        core::arch::wasm32::unreachable();
    }
    if n < 4 {
        return (0, 0);
    }
    let buf = unsafe { core::slice::from_raw_parts(out_ptr, n as usize) };
    let count = read_u32(buf, 0).unwrap_or(0);
    let mut off = 4usize;
    let mut live = 0usize;
    let mut expired_len = 0usize;
    for _ in 0..count {
        let Some(klen) = read_u32(buf, off) else { break };
        off += 4;
        let s_id = if klen == 8 { read_u64(buf, off) } else { None };
        off += klen as usize;
        let Some(vlen) = read_u32(buf, off) else { break };
        off += 4;
        if let Some(vbytes) = buf.get(off..off + vlen as usize)
            && let Some(seat) = Seat::decode(vbytes)
        {
            if seat.is_live(now_ms) {
                live += 1;
            } else if let Some(s_id) = s_id
                && s_id != target_seat
                && expired_len < expired.len()
            {
                expired[expired_len] = s_id;
                expired_len += 1;
            }
        }
        off += vlen as usize;
    }
    (live, expired_len)
}

#[inline]
fn get_account(id: u64) -> Option<(u64, u64, u64)> {
    let key = id.to_le_bytes();
    let mut val = [0u8; 24];
    let n = unsafe {
        host_get(
            TABLE_ACCOUNTS,
            key.as_ptr() as u32,
            8,
            val.as_mut_ptr() as u32,
            24,
        )
    };
    if n != 24 {
        return None;
    }
    Some((
        read_u64(&val, 0)?,
        read_u64(&val, 8)?,
        read_u64(&val, 16)?,
    ))
}

#[inline]
fn put_account(id: u64, balance: u64, credited: u64, debited: u64) {
    let key = id.to_le_bytes();
    let mut val = [0u8; 24];
    write_u64(&mut val, 0, balance);
    write_u64(&mut val, 8, credited);
    write_u64(&mut val, 16, debited);
    unsafe {
        host_emit_put(
            TABLE_ACCOUNTS,
            key.as_ptr() as u32,
            8,
            val.as_ptr() as u32,
            24,
        );
    }
}

#[inline]
fn write_reply_tag(reply: &mut [u8], tag: u8) -> i64 {
    reply[0] = tag;
    1
}

#[inline]
fn write_reply_u64(reply: &mut [u8], tag: u8, v: u64) -> i64 {
    reply[0] = tag;
    write_u64(reply, 1, v);
    9
}

#[inline]
fn reject(len: i64) -> i64 {
    -(len + 1)
}

const REPLY_OK: u8 = 1;
const REPLY_HELD: u8 = 2;
const REPLY_BALANCE: u8 = 3;
const REPLY_NO_SUCH_SEAT: u8 = 4;
const REPLY_TAKEN: u8 = 5;
const REPLY_TOO_MANY_SEATS: u8 = 6;
const REPLY_NOT_HOLDER: u8 = 7;
const REPLY_NO_SUCH_ACCOUNT: u8 = 8;
const REPLY_INSUFFICIENT: u8 = 9;
const REPLY_EXISTS: u8 = 10;
const REPLY_INVALID: u8 = 11;

#[unsafe(no_mangle)]
pub extern "C" fn check(
    cmd_ptr: u32,
    cmd_len: u32,
    now_ms: u64,
    reply_ptr: u32,
    reply_cap: u32,
) -> i64 {
    let cmd = unsafe { core::slice::from_raw_parts(cmd_ptr as *const u8, cmd_len as usize) };
    let reply = unsafe { core::slice::from_raw_parts_mut(reply_ptr as *mut u8, reply_cap as usize) };
    if cmd.is_empty() || reply.len() < 9 {
        return reject(write_reply_tag(reply, REPLY_INVALID));
    }
    match cmd[0] {
        // 1: CreateSeats { count }
        1 => {
            let Some(count) = read_u64(cmd, 1) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            let total = get_seat_total().saturating_add(count);
            if count == 0 || count > SEATS_PER_COMMAND || total > MAX_SEATS {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            }
            put_seat_total(total);
            write_reply_tag(reply, REPLY_OK)
        }
        // 2: CreateAccount { account, balance }
        2 => {
            let (Some(id), Some(balance)) = (read_u64(cmd, 1), read_u64(cmd, 9)) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if get_account(id).is_some() {
                return reject(write_reply_tag(reply, REPLY_EXISTS));
            }
            put_account(id, balance, balance, 0);
            write_reply_tag(reply, REPLY_OK)
        }
        // 3: Reserve { seat, buyer, hold_ms }
        3 => {
            let (Some(seat), Some(buyer), Some(hold_ms)) =
                (read_u64(cmd, 1), read_u64(cmd, 9), read_u64(cmd, 17))
            else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if seat >= get_seat_total() {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_SEAT));
            }
            let Some(until_ms) = now_ms.checked_add(hold_ms).filter(|_| hold_ms > 0) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if get_seat(seat).is_some_and(|s| s.is_live(now_ms)) {
                return reject(write_reply_tag(reply, REPLY_TAKEN));
            }
            let mut expired = [0u64; 16];
            let (live, expired_len) = scan_buyer_seats(buyer, seat, now_ms, &mut expired);
            if live >= SEATS_PER_BUYER {
                return reject(write_reply_tag(reply, REPLY_TOO_MANY_SEATS));
            }
            for &old_seat in &expired[..expired_len] {
                delete_seat(old_seat);
            }
            put_seat_held(seat, buyer, until_ms);
            write_reply_u64(reply, REPLY_HELD, until_ms)
        }
        // 4: Confirm { seat, buyer } | 5: Cancel { seat, buyer }
        4 | 5 => {
            let (Some(seat), Some(buyer)) = (read_u64(cmd, 1), read_u64(cmd, 9)) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if seat >= get_seat_total() {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_SEAT));
            }
            match get_seat(seat) {
                Some(Seat::Held {
                    buyer: b,
                    until_ms,
                }) if b == buyer && until_ms > now_ms => {
                    if cmd[0] == 4 {
                        put_seat_sold(seat, buyer);
                    } else {
                        delete_seat(seat);
                    }
                    write_reply_tag(reply, REPLY_OK)
                }
                _ => reject(write_reply_tag(reply, REPLY_NOT_HOLDER)),
            }
        }
        // 6: Debit { account, amount }
        6 => {
            let (Some(id), Some(amount)) = (read_u64(cmd, 1), read_u64(cmd, 9)) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            let Some((bal, credited, debited)) = get_account(id) else {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_ACCOUNT));
            };
            let Some(new_bal) = bal.checked_sub(amount) else {
                return reject(write_reply_u64(reply, REPLY_INSUFFICIENT, bal));
            };
            #[cfg(feature = "min-balance-100")]
            if new_bal < 100 {
                return reject(write_reply_u64(reply, REPLY_INSUFFICIENT, bal));
            }
            let Some(new_debited) = debited.checked_add(amount) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            put_account(id, new_bal, credited, new_debited);
            write_reply_u64(reply, REPLY_BALANCE, new_bal)
        }
        // 7: Credit { account, amount }
        7 => {
            let (Some(id), Some(amount)) = (read_u64(cmd, 1), read_u64(cmd, 9)) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            let Some((bal, credited, debited)) = get_account(id) else {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_ACCOUNT));
            };
            let (Some(new_bal), Some(new_credited)) =
                (bal.checked_add(amount), credited.checked_add(amount))
            else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            put_account(id, new_bal, new_credited, debited);
            write_reply_u64(reply, REPLY_BALANCE, new_bal)
        }
        // 8: Fee { account, per_million }
        8 => {
            let (Some(id), Some(per_million)) = (read_u64(cmd, 1), read_u64(cmd, 9)) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if per_million == 0 || per_million > PER_MILLION {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            }
            let Some((bal, credited, debited)) = get_account(id) else {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_ACCOUNT));
            };
            if bal == 0 {
                return reject(write_reply_u64(reply, REPLY_INSUFFICIENT, 0));
            }
            let amount = fee(bal, per_million);
            let new_bal = bal - amount;
            let Some(new_debited) = debited.checked_add(amount) else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            put_account(id, new_bal, credited, new_debited);
            write_reply_u64(reply, REPLY_BALANCE, new_bal)
        }
        // 9: Transfer { from, to, amount }
        9 => {
            let (Some(from), Some(to), Some(amount)) =
                (read_u64(cmd, 1), read_u64(cmd, 9), read_u64(cmd, 17))
            else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            if from == to || amount == 0 {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            }
            let (Some((fb, fc, fd)), Some((tb, tc, td))) = (get_account(from), get_account(to))
            else {
                return reject(write_reply_tag(reply, REPLY_NO_SUCH_ACCOUNT));
            };
            let Some(new_fb) = fb.checked_sub(amount) else {
                return reject(write_reply_u64(reply, REPLY_INSUFFICIENT, fb));
            };
            let (Some(new_fd), Some(new_tb), Some(new_tc)) =
                (fd.checked_add(amount), tb.checked_add(amount), tc.checked_add(amount))
            else {
                return reject(write_reply_tag(reply, REPLY_INVALID));
            };
            put_account(from, new_fb, fc, new_fd);
            put_account(to, new_tb, new_tc, td);
            write_reply_tag(reply, REPLY_OK)
        }
        _ => reject(write_reply_tag(reply, REPLY_INVALID)),
    }
}
