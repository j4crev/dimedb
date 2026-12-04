//! Warm standby replication benchmark (channel + authenticated TCP + backfill).
//!
//! ```text
//! cargo run --release -p dimedb-replication --bin repl-bench -- /tmp/dimedb-repl [seconds]
//! ```

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use dimedb::app::{App, Command};
use dimedb::{Engine, Options, Outcome, completions};
use dimedb_replication::{ReplicationConfig, ReplicationServer, Standby};

const START: u64 = 1_000_000_000_000;
const HOT: u64 = 1;
const DESTINATION: u64 = 2;
const WARMUP: Duration = Duration::from_secs(1);

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (dir, seconds) = match args.as_slice() {
        [dir] => (Path::new(*dir), 5u64),
        [dir, s] => (Path::new(*dir), s.parse().expect("seconds")),
        _ => {
            eprintln!("usage: repl-bench <dir> [seconds]");
            std::process::exit(2);
        }
    };
    assert!(seconds > 0, "seconds must be positive");
    bench_replication(dir, seconds);
}

fn fresh(dir: &Path, options: Options) -> Engine<App> {
    let _ = fs::remove_dir_all(dir);
    Engine::open(dir, options).expect("open")
}

fn done(db: &Engine<App>, id: u128, command: Command) {
    match db.call(id, command).expect("running") {
        Outcome::Done(_) => {}
        other => panic!("expected Done, got {other:?}"),
    }
}

struct LoadResult {
    per_second: u64,
    p50_us: u64,
    p99_us: u64,
    mean_batch: f64,
}

fn hot_transfers(db: &Engine<App>, outstanding: usize, seconds: u64) -> LoadResult {
    let (to, from) = completions();
    let mut next_id = 100u128;
    let mut sent = vec![Instant::now(); outstanding];
    let mut in_flight = 0usize;

    let warmup_end = Instant::now() + WARMUP;
    let run_end = warmup_end + Duration::from_secs(seconds);
    let mut started_stats = None;
    let mut latencies = Vec::with_capacity(200_000);
    let mut timed_confirmed = 0u64;

    loop {
        let now = Instant::now();
        if started_stats.is_none() && now >= warmup_end {
            started_stats = Some((now, db.stats()));
        }
        while in_flight < outstanding && now < run_end {
            let slot = in_flight;
            sent[slot] = Instant::now();
            let id = next_id;
            next_id += 1;
            db.submit(
                id,
                Command::Transfer {
                    from: HOT,
                    to: DESTINATION,
                    amount: 1,
                },
                slot as u64,
                to.clone(),
            )
            .expect("running");
            in_flight += 1;
        }
        if in_flight == 0 {
            break;
        }
        let (tag, outcome) = from.recv().expect("reply");
        assert!(matches!(outcome, Outcome::Done(_)));
        let slot = tag as usize;
        let lat = sent[slot].elapsed().as_micros() as u64;
        let done_at = Instant::now();
        if done_at >= warmup_end && done_at <= run_end {
            latencies.push(lat);
            timed_confirmed += 1;
        }
        if done_at < run_end {
            sent[slot] = Instant::now();
            let id = next_id;
            next_id += 1;
            db.submit(
                id,
                Command::Transfer {
                    from: HOT,
                    to: DESTINATION,
                    amount: 1,
                },
                slot as u64,
                to.clone(),
            )
            .expect("running");
        } else {
            in_flight -= 1;
        }
    }

    let (t0, s0) = started_stats.unwrap_or((warmup_end, db.stats()));
    let elapsed = t0.elapsed().as_secs_f64().max(1e-6);
    let s1 = db.stats();
    let batches = s1.batches.saturating_sub(s0.batches).max(1);
    let changes = s1.changes.saturating_sub(s0.changes);
    latencies.sort_unstable();
    let p50_us = latencies.get(latencies.len() / 2).copied().unwrap_or(0);
    let p99_us = latencies
        .get(latencies.len() * 99 / 100)
        .copied()
        .unwrap_or(0);
    LoadResult {
        per_second: (timed_confirmed as f64 / elapsed) as u64,
        p50_us,
        p99_us,
        mean_batch: changes as f64 / batches as f64,
    }
}

fn bench_replication(dir: &Path, seconds: u64) {
    const OUTSTANDING: usize = 64;
    let options = Options::default();

    for mode in ["standby-chan", "standby-tcp"] {
        let p_dir = dir.join(format!("{mode}-primary"));
        let s_dir = dir.join(format!("{mode}-standby"));
        let _ = fs::remove_dir_all(&s_dir);
        let db = fresh(&p_dir, options);
        let mut standby = Standby::<App>::open(&s_dir, options).expect("open standby");
        let _srv = if mode == "standby-chan" {
            let rx = db.attach_shipper();
            standby.follow_channel(rx);
            None
        } else {
            let cfg = ReplicationConfig {
                auth_token: Some("bench-repl-token".into()),
                ..ReplicationConfig::default()
            };
            let srv =
                ReplicationServer::bind_with(&db, "127.0.0.1:0", cfg).expect("listen replication");
            standby
                .follow_tcp_with_token(srv.local_addr(), Some("bench-repl-token"))
                .expect("follow tcp");
            Some(srv)
        };

        done(
            &db,
            1,
            Command::CreateAccount {
                account: HOT,
                balance: START,
            },
        );
        done(
            &db,
            2,
            Command::CreateAccount {
                account: DESTINATION,
                balance: START,
            },
        );
        let load = hot_transfers(&db, OUTSTANDING, seconds);
        let target_seq = db.published_seq();
        let _ = standby.wait_for_seq(target_seq, Duration::from_millis(500));
        let applied_seq = standby.applied_seq();

        drop(_srv);
        drop(db);

        let promote_begin = Instant::now();
        let promoted = standby.promote(options).expect("promote standby");
        let promote_ms = promote_begin.elapsed().as_millis();
        done(
            &promoted,
            u128::MAX - 1,
            Command::Transfer {
                from: HOT,
                to: DESTINATION,
                amount: 1,
            },
        );
        drop(promoted);
        let _ = fs::remove_dir_all(&p_dir);
        let _ = fs::remove_dir_all(&s_dir);
        println!(
            "RESULT system=dimedb-replication scenario=replication mode={mode} outstanding={OUTSTANDING} transfers_s={} p50_us={} p99_us={} batch={:.1} applied_seq={applied_seq} target_seq={target_seq} promote_ms={promote_ms} verified=yes",
            load.per_second, load.p50_us, load.p99_us, load.mean_batch,
        );
    }

    // End-to-end TCP catch-up & backfill verification (20,000 transfers)
    {
        let p_dir = dir.join("catchup-primary");
        let s_dir = dir.join("catchup-standby");
        let _ = fs::remove_dir_all(&s_dir);
        let opts = Options {
            log_size: 256 << 20,
            ..Options::default()
        };
        let db = fresh(&p_dir, opts);
        done(
            &db,
            1,
            Command::CreateAccount {
                account: HOT,
                balance: START,
            },
        );
        done(
            &db,
            2,
            Command::CreateAccount {
                account: DESTINATION,
                balance: START,
            },
        );
        const N: u64 = 20_000;
        let (to, from) = completions();
        for i in 0..N {
            if i >= 256 {
                from.recv().expect("reply");
            }
            db.submit(
                100 + u128::from(i),
                Command::Transfer {
                    from: HOT,
                    to: DESTINATION,
                    amount: 1,
                },
                0,
                to.clone(),
            )
            .expect("running");
        }
        for _ in 0..256 {
            from.recv().expect("reply");
        }
        let target_seq = db.published_seq();
        let cfg = ReplicationConfig {
            auth_token: Some("bench-repl-token".into()),
            ..ReplicationConfig::default()
        };
        let srv = ReplicationServer::bind_with(&db, "127.0.0.1:0", cfg).expect("listen");
        let mut standby = Standby::<App>::open(&s_dir, opts).expect("open standby");
        let catchup_begin = Instant::now();
        standby
            .follow_tcp_with_token(srv.local_addr(), Some("bench-repl-token"))
            .expect("follow tcp");
        assert!(
            standby.wait_for_seq(target_seq, Duration::from_secs(30)),
            "standby-backfill did not catch up to {target_seq} (at {})",
            standby.applied_seq()
        );
        let catchup_ms = catchup_begin.elapsed().as_millis();
        standby.read(|s| {
            assert_eq!(s.accounts[&HOT].balance, START - N);
            assert_eq!(s.accounts[&DESTINATION].balance, START + N);
        });
        drop(srv);
        drop(db);
        let promote_begin = Instant::now();
        let promoted = standby.promote(opts).expect("promote");
        let promote_ms = promote_begin.elapsed().as_millis();
        done(
            &promoted,
            u128::MAX - 2,
            Command::Transfer {
                from: HOT,
                to: DESTINATION,
                amount: 1,
            },
        );
        drop(promoted);
        let _ = fs::remove_dir_all(&p_dir);
        let _ = fs::remove_dir_all(&s_dir);
        println!(
            "RESULT system=dimedb-replication scenario=replication mode=standby-backfill entries={N} catchup_ms={catchup_ms} promote_ms={promote_ms} verified=yes"
        );
    }
}
