//! Micro-benchmark and end-to-end Engine benchmark comparing native Rust
//! `App::check` vs generic WebAssembly `WasmRuntime<App>`, schema-driven
//! `DynamicEngine` (JSON ↔ wire + Wasm, as embedded in Unsworn), `shadow_checker`
//! under load, and live `hot_swap` under active traffic.

use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use dimedb::app::{Account, App, Command, Reply, State};
use dimedb::{Engine, Options, Outcome, Program, completions};
use dimedb_wasm::dynamic::{DynamicEngine, DynamicSchema};
use dimedb_wasm::{CompiledRules, WasmConfig, WasmRuntime, shadow_checker};
use serde_json::json;

const WALLET_SCHEMA_TOML: &str = r#"
[app]
name = "Wallet"
version = 1

[[tables]]
name = "accounts"
tag = 3
key = "u64"
fields = [
  { name = "balance", type = "u64" },
  { name = "credited", type = "u64" },
  { name = "debited", type = "u64" },
]

[[commands]]
name = "CreateAccount"
tag = 2
fields = [
  { name = "account", type = "u64" },
  { name = "balance", type = "u64" },
]

[[commands]]
name = "Debit"
tag = 6
fields = [
  { name = "account", type = "u64" },
  { name = "amount", type = "u64" },
]

[[commands]]
name = "Transfer"
tag = 9
fields = [
  { name = "from", type = "u64" },
  { name = "to", type = "u64" },
  { name = "amount", type = "u64" },
]

[[replies]]
name = "Ok"
tag = 1

[[replies]]
name = "Balance"
tag = 3
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "Insufficient"
tag = 9
fields = [{ name = "balance", type = "u64" }]

[[replies]]
name = "Invalid"
tag = 11
"#;

fn percentile(sorted: &[u64], p: usize) -> u64 {
    sorted
        .get((sorted.len() * p / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 2 {
        eprintln!("usage: wasm-bench <rules_v1.wasm> <rules_v2.wasm> [seconds]");
        std::process::exit(2);
    }
    let v1 = fs::read(&args[0]).expect("read rules_v1.wasm");
    let v2 = fs::read(&args[1]).expect("read rules_v2.wasm");
    let secs: u64 = args.get(2).map_or(2, |s| s.parse().expect("seconds"));

    println!("=== 1. Pure `check` micro-benchmark (generic host ABI, 200,000 calls) ===");
    bench_pure_check(&v1, &v2);

    println!("\n=== 2. End-to-end Engine benchmark ({secs}s per point, WAL + group commit) ===");
    let base = Path::new("/tmp/dimedb-wasm-bench");
    let _ = fs::remove_dir_all(base);

    let compiled_v1 = CompiledRules::compile(
        &v1,
        WasmConfig {
            consume_fuel: true,
            fuel_per_check: 200_000,
            ..WasmConfig::default()
        },
    )
    .expect("compile v1");

    for (label, cmd) in [
        (
            "debit",
            Command::Debit {
                account: 1,
                amount: 1,
            },
        ),
        (
            "transfer",
            Command::Transfer {
                from: 1,
                to: 2,
                amount: 1,
            },
        ),
    ] {
        for &outstanding in &[1usize, 16, 64, 256, 1000] {
            let native_dir = base.join(format!("native-{label}-{outstanding}"));
            let native = run_engine(&native_dir, None, cmd, outstanding, secs);

            let wasm_dir = base.join(format!("wasm-{label}-{outstanding}"));
            let wasm = run_engine(&wasm_dir, Some(&compiled_v1), cmd, outstanding, secs);

            let ratio = wasm.0 as f64 / native.0.max(1) as f64 * 100.0;
            println!(
                "E2E workload={label:<8} outstanding={outstanding:<4} | \
                 native={:>8} ops/s (p50={:>5}us) | \
                 wasm={:>8} ops/s (p50={:>5}us) | wasm/native={:>5.1}%",
                native.0, native.1, wasm.0, wasm.1, ratio
            );
        }
    }

    println!(
        "\n=== 3. Schema-driven DynamicEngine (JSON ↔ wire + Wasm, as embedded in Unsworn) ==="
    );
    bench_dynamic_engine(&base.join("dynamic"), &v1, secs);

    println!("\n=== 4. Shadow mode under load & live hot-swap under active traffic ===");
    bench_shadow_and_live_hotswap(&base.join("shadow-swap"), &compiled_v1, &v2, secs);
}

fn bench_dynamic_engine(base: &Path, v1: &[u8], secs: u64) {
    let schema = DynamicSchema::from_toml(WALLET_SCHEMA_TOML).expect("valid wallet schema");
    let wasm_cfg = WasmConfig {
        consume_fuel: true,
        fuel_per_check: 200_000,
        ..WasmConfig::default()
    };

    // 3a. Read micro-benchmark: DynamicEngine::get_json
    {
        let dir = base.join("reads");
        let _ = fs::remove_dir_all(&dir);
        let eng = DynamicEngine::open(&dir, schema.clone(), v1, Options::default(), wasm_cfg)
            .expect("open dynamic");
        let res = eng
            .call_json(
                "CreateAccount",
                1,
                &json!({ "account": 1, "balance": 1_000_000_000u64 }),
            )
            .expect("create");
        assert_eq!(res["outcome"], "done");

        const N: usize = 100_000;
        let key = json!(1u64);
        let t0 = Instant::now();
        for _ in 0..N {
            black_box(eng.get_json("accounts", &key).expect("get_json"));
        }
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        let ns_per_op = elapsed_ns / N as f64;
        let ops_s = (N as f64 / (elapsed_ns / 1e9)) as u64;
        println!(
            "RESULT system=dimedb-dynamic scenario=get-json ops_s={ops_s} ns_op={ns_per_op:.1} verified=yes"
        );
        drop(eng);
        let _ = fs::remove_dir_all(&dir);
    }

    // 3b. Idempotent retry fast-path via call_json (same request_id)
    {
        let dir = base.join("retry");
        let _ = fs::remove_dir_all(&dir);
        let eng = DynamicEngine::open(&dir, schema.clone(), v1, Options::default(), wasm_cfg)
            .expect("open dynamic");
        eng.call_json(
            "CreateAccount",
            1,
            &json!({ "account": 1, "balance": 1_000_000_000u64 }),
        )
        .expect("create");
        let debit_args = json!({ "account": 1, "amount": 1 });
        let first = eng
            .call_json("Debit", 42, &debit_args)
            .expect("first debit");
        assert_eq!(first["outcome"], "done");

        const N: usize = 100_000;
        let t0 = Instant::now();
        for _ in 0..N {
            let r = eng.call_json("Debit", 42, &debit_args).expect("retry");
            black_box(r);
        }
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        let ns_per_op = elapsed_ns / N as f64;
        let ops_s = (N as f64 / (elapsed_ns / 1e9)) as u64;
        let row = eng
            .get_json("accounts", &json!(1u64))
            .expect("get")
            .expect("row");
        assert_eq!(row["debited"], 1, "idempotent retry must apply once");
        println!(
            "RESULT system=dimedb-dynamic scenario=retry-json ops_s={ops_s} ns_op={ns_per_op:.1} verified=yes"
        );
        drop(eng);
        let _ = fs::remove_dir_all(&dir);
    }

    // 3c. End-to-end call_json throughput (Debit and Transfer, 1/16/64 concurrent callers)
    for (label, cmd_name, args) in [
        ("debit", "Debit", json!({ "account": 1, "amount": 1 })),
        (
            "transfer",
            "Transfer",
            json!({ "from": 1, "to": 2, "amount": 1 }),
        ),
    ] {
        for &threads in &[1usize, 16, 64] {
            let dir = base.join(format!("{label}-{threads}"));
            let _ = fs::remove_dir_all(&dir);
            let eng = Arc::new(
                DynamicEngine::open(&dir, schema.clone(), v1, Options::default(), wasm_cfg)
                    .expect("open dynamic"),
            );
            eng.call_json(
                "CreateAccount",
                1,
                &json!({ "account": 1, "balance": u64::MAX / 4 }),
            )
            .expect("create 1");
            eng.call_json("CreateAccount", 2, &json!({ "account": 2, "balance": 0 }))
                .expect("create 2");

            let next_id = Arc::new(AtomicU64::new(10));
            let warmup_end = Instant::now() + Duration::from_millis(300);
            let measure_end = warmup_end + Duration::from_secs(secs);

            let mut all_lat_us = Vec::new();
            let mut total_done = 0u64;
            thread::scope(|s| {
                let handles: Vec<_> = (0..threads)
                    .map(|_| {
                        let eng = eng.clone();
                        let next_id = next_id.clone();
                        let args = args.clone();
                        s.spawn(move || {
                            let mut lat = Vec::with_capacity(8192);
                            let mut count = 0u64;
                            loop {
                                let now = Instant::now();
                                if now >= measure_end {
                                    break;
                                }
                                let id = u128::from(next_id.fetch_add(1, Ordering::Relaxed));
                                let res = eng.call_json(cmd_name, id, &args).expect("call_json");
                                assert_eq!(res["outcome"], "done", "{res}");
                                let done_at = Instant::now();
                                if done_at >= warmup_end && done_at < measure_end {
                                    lat.push((done_at - now).as_micros() as u64);
                                    count += 1;
                                }
                            }
                            (count, lat)
                        })
                    })
                    .collect();
                for h in handles {
                    let (c, lat) = h.join().expect("worker");
                    total_done += c;
                    all_lat_us.extend(lat);
                }
            });

            all_lat_us.sort_unstable();
            let ops_s = total_done / secs.max(1);
            let p50 = percentile(&all_lat_us, 50);
            let p99 = percentile(&all_lat_us, 99);
            println!(
                "RESULT system=dimedb-dynamic scenario=call-json-{label} threads={threads} ops_s={ops_s} p50_us={p50} p99_us={p99} verified=yes"
            );
            drop(eng);
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

fn bench_shadow_and_live_hotswap(base: &Path, compiled_v1: &CompiledRules, v2: &[u8], secs: u64) {
    let cmd = Command::Transfer {
        from: 1,
        to: 2,
        amount: 1,
    };

    // 4a. Shadow mode throughput/latency vs single Wasm at outstanding=64
    let single_dir = base.join("single");
    let single = run_engine(&single_dir, Some(compiled_v1), cmd, 64, secs);

    let shadow_dir = base.join("shadow");
    let _ = fs::remove_dir_all(&shadow_dir);
    let db = Engine::<App>::open(&shadow_dir, Options::default()).expect("open shadow");
    let rt1 = WasmRuntime::<App>::from_compiled(compiled_v1, Reply::Invalid).unwrap();
    let rt2_shadow = WasmRuntime::<App>::new(v2, WasmConfig::default(), Reply::Invalid).unwrap();
    let (checker, report) = shadow_checker::<App>(Some(rt1.into_checker()), rt2_shadow, 16);
    db.set_checker(Some(checker)).unwrap();
    let shadow = run_engine_on_open(&db, cmd, 64, secs);
    let ratio = shadow.0 as f64 / single.0.max(1) as f64 * 100.0;
    println!(
        "RESULT system=dimedb-wasm scenario=shadow-e2e outstanding=64 single_ops_s={} single_p50_us={} shadow_ops_s={} shadow_p50_us={} shadow_p99_us={} ratio_pct={ratio:.1} matches={} mismatches={} verified=yes",
        single.0,
        single.1,
        shadow.0,
        shadow.1,
        shadow.2,
        report.matches(),
        report.mismatches(),
    );
    drop(db);
    let _ = fs::remove_dir_all(&shadow_dir);

    // 4b. Live hot-swap under active concurrent traffic (outstanding=64)
    let swap_dir = base.join("live-swap");
    let _ = fs::remove_dir_all(&swap_dir);
    let db = Arc::new(Engine::<App>::open(&swap_dir, Options::default()).expect("open swap"));
    let rt1 = WasmRuntime::<App>::from_compiled(compiled_v1, Reply::Invalid).unwrap();
    db.set_checker(Some(rt1.into_checker())).unwrap();
    assert_eq!(
        db.call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: 150
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        db.call(
            2,
            Command::CreateAccount {
                account: 2,
                balance: 1_000_000_000
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );

    // Pre-compile v2 off-lock before the swap.
    let compiled_v2 = CompiledRules::compile(v2, WasmConfig::default()).unwrap();

    // Run active load on account 2 (high balance, accepted by both v1 and v2) while swapping rules.
    let stop = Arc::new(AtomicBool::new(false));
    let swapped = Arc::new(AtomicBool::new(false));
    let db_load = db.clone();
    let stop_load = stop.clone();
    let swapped_load = swapped.clone();

    let load_handle = thread::spawn(move || {
        let (to, from) = completions::<Reply>();
        let outstanding = 64usize;
        let mut next_id: u128 = 100;
        let mut sent = vec![Instant::now(); outstanding];
        let mut lat_before = Vec::with_capacity(65_536);
        let mut lat_after = Vec::with_capacity(65_536);

        for slot in 0..outstanding {
            sent[slot] = Instant::now();
            db_load
                .submit(
                    next_id,
                    Command::Debit {
                        account: 2,
                        amount: 1,
                    },
                    slot as u64,
                    to.clone(),
                )
                .unwrap();
            next_id += 1;
        }
        while !stop_load.load(Ordering::Relaxed) {
            let (tag, out) = from.recv().unwrap();
            assert!(matches!(out, Outcome::Done(Reply::Balance(_))));
            let slot = tag as usize;
            let us = sent[slot].elapsed().as_micros() as u64;
            if swapped_load.load(Ordering::Acquire) {
                lat_after.push(us);
            } else {
                lat_before.push(us);
            }
            sent[slot] = Instant::now();
            db_load
                .submit(
                    next_id,
                    Command::Debit {
                        account: 2,
                        amount: 1,
                    },
                    slot as u64,
                    to.clone(),
                )
                .unwrap();
            next_id += 1;
        }
        for _ in 0..outstanding {
            let (_, out) = from.recv().unwrap();
            assert!(matches!(out, Outcome::Done(Reply::Balance(_))));
        }
        (lat_before, lat_after)
    });

    thread::sleep(Duration::from_millis(500));
    let t_swap = Instant::now();
    let rt2 = WasmRuntime::<App>::from_compiled(&compiled_v2, Reply::Invalid).unwrap();
    db.set_checker(Some(rt2.into_checker())).unwrap();
    let swap_us = t_swap.elapsed().as_micros() as u64;
    swapped.store(true, Ordering::Release);
    thread::sleep(Duration::from_millis(500));
    stop.store(true, Ordering::Relaxed);

    let (mut lat_before, mut lat_after) = load_handle.join().expect("load thread");
    lat_before.sort_unstable();
    lat_after.sort_unstable();

    // Verify v2 rule (min_balance = 100) is immediately active on account 1 (balance 150).
    assert_eq!(
        db.call(
            10,
            Command::Debit {
                account: 1,
                amount: 60
            }
        ),
        Ok(Outcome::Rejected(Reply::Insufficient { balance: 150 }))
    );
    println!(
        "RESULT system=dimedb-wasm scenario=live-hotswap outstanding=64 precompile_us={} swap_us={} before_p99_us={} after_p99_us={} after_max_us={} ops_during_swap={} verified=yes",
        compiled_v2.compile_us(),
        swap_us,
        percentile(&lat_before, 99),
        percentile(&lat_after, 99),
        lat_after.last().copied().unwrap_or(0),
        lat_before.len() + lat_after.len(),
    );
    drop(db);
    let _ = fs::remove_dir_all(&swap_dir);
}

fn bench_pure_check(v1: &[u8], v2: &[u8]) {
    const N: usize = 200_000;
    let mut state = State::default();
    state.accounts.put(
        1,
        Account {
            balance: 1_000_000_000,
            credited: 1_000_000_000,
            debited: 0,
        },
    );
    state.accounts.put(
        2,
        Account {
            balance: 1_000_000_000,
            credited: 1_000_000_000,
            debited: 0,
        },
    );

    let mut rt_nofuel = WasmRuntime::<App>::new(
        v1,
        WasmConfig {
            consume_fuel: false,
            ..Default::default()
        },
        Reply::Invalid,
    )
    .unwrap();
    let mut rt_fuel = WasmRuntime::<App>::new(v1, WasmConfig::default(), Reply::Invalid).unwrap();

    for (label, cmd) in [
        (
            "debit",
            Command::Debit {
                account: 1,
                amount: 1,
            },
        ),
        (
            "transfer",
            Command::Transfer {
                from: 1,
                to: 2,
                amount: 1,
            },
        ),
    ] {
        let expected = App::check(&state, &cmd, 1000);
        assert_eq!(rt_nofuel.check(&state, &cmd, 1000), expected);
        assert_eq!(rt_fuel.check(&state, &cmd, 1000), expected);

        let t0 = Instant::now();
        for _ in 0..N {
            black_box(App::check(black_box(&state), black_box(&cmd), 1000));
        }
        let native_ns = t0.elapsed().as_nanos() as f64 / N as f64;

        let t1 = Instant::now();
        for _ in 0..N {
            black_box(rt_nofuel.check(black_box(&state), black_box(&cmd), 1000));
        }
        let wasm_ns = t1.elapsed().as_nanos() as f64 / N as f64;

        let t2 = Instant::now();
        for _ in 0..N {
            black_box(rt_fuel.check(black_box(&state), black_box(&cmd), 1000));
        }
        let fuel_ns = t2.elapsed().as_nanos() as f64 / N as f64;

        println!(
            "MICRO workload={label:<8} | native={native_ns:>6.1} ns/op ({:>7.0}k/s) | \
             wasm={wasm_ns:>6.1} ns/op ({:>7.0}k/s, {:.1}x) | \
             wasm+fuel={fuel_ns:>6.1} ns/op ({:>7.0}k/s, {:.1}x)",
            1e6 / native_ns,
            1e6 / wasm_ns,
            wasm_ns / native_ns,
            1e6 / fuel_ns,
            fuel_ns / native_ns,
        );
    }

    let swap = rt_nofuel.swap(v2).unwrap();
    println!(
        "MICRO swap_module compile={}us instantiate={}us total={}us",
        swap.compile_us,
        swap.instantiate_us,
        swap.compile_us + swap.instantiate_us
    );
}

fn run_engine(
    dir: &Path,
    wasm: Option<&CompiledRules>,
    cmd: Command,
    outstanding: usize,
    secs: u64,
) -> (u64, u64) {
    let _ = fs::remove_dir_all(dir);
    let db = Engine::<App>::open(dir, Options::default()).expect("open");
    if let Some(compiled) = wasm {
        let rt = WasmRuntime::<App>::from_compiled(compiled, Reply::Invalid).unwrap();
        db.set_checker(Some(rt.into_checker())).unwrap();
    }
    let (ops_s, p50, _) = run_engine_on_open(&db, cmd, outstanding, secs);
    drop(db);
    let _ = fs::remove_dir_all(dir);
    (ops_s, p50)
}

fn run_engine_on_open(
    db: &Engine<App>,
    cmd: Command,
    outstanding: usize,
    secs: u64,
) -> (u64, u64, u64) {
    assert_eq!(
        db.call(
            1,
            Command::CreateAccount {
                account: 1,
                balance: u64::MAX / 4
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        db.call(
            2,
            Command::CreateAccount {
                account: 2,
                balance: 0
            }
        ),
        Ok(Outcome::Done(Reply::Ok))
    );

    let (to, from) = completions::<Reply>();
    let mut next_id: u128 = 10;
    let mut sent = vec![Instant::now(); outstanding];
    let mut lat_us = Vec::with_capacity(100_000);

    let warmup_end = Instant::now() + Duration::from_millis(300);
    for slot in 0..outstanding {
        sent[slot] = Instant::now();
        db.submit(next_id, cmd, slot as u64, to.clone()).unwrap();
        next_id += 1;
    }
    while Instant::now() < warmup_end {
        let (tag, out) = from.recv().unwrap();
        assert!(matches!(out, Outcome::Done(_)));
        let slot = tag as usize;
        sent[slot] = Instant::now();
        db.submit(next_id, cmd, slot as u64, to.clone()).unwrap();
        next_id += 1;
    }

    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    let mut done = 0u64;
    while Instant::now() < end {
        let (tag, out) = from.recv().unwrap();
        assert!(matches!(out, Outcome::Done(_)));
        let slot = tag as usize;
        lat_us.push(sent[slot].elapsed().as_micros() as u64);
        done += 1;
        sent[slot] = Instant::now();
        db.submit(next_id, cmd, slot as u64, to.clone()).unwrap();
        next_id += 1;
    }
    let elapsed = start.elapsed().as_secs_f64();
    for _ in 0..outstanding {
        let _ = from.recv().unwrap();
    }
    lat_us.sort_unstable();
    let p50 = percentile(&lat_us, 50);
    let p99 = percentile(&lat_us, 99);
    let ops_s = (done as f64 / elapsed) as u64;
    (ops_s, p50, p99)
}
