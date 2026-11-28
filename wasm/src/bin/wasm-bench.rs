//! Micro-benchmark and end-to-end Engine benchmark comparing native Rust
//! `App::check` vs generic WebAssembly `WasmRuntime<App>` (plus hot-swap and
//! shadow mode).

use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use dimedb::app::{Account, App, Command, Reply, State};
use dimedb::{Engine, Options, Outcome, Program, completions};
use dimedb_wasm::{CompiledRules, WasmConfig, WasmRuntime, shadow_checker};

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
        ("debit", Command::Debit { account: 1, amount: 1 }),
        ("transfer", Command::Transfer { from: 1, to: 2, amount: 1 }),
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

    println!("\n=== 3. Live hot-swap & shadow verification (zero restart) ===");
    let swap_dir = base.join("hotswap");
    let db = Engine::<App>::open(&swap_dir, Options::default()).unwrap();
    let rt1 = WasmRuntime::<App>::from_compiled(&compiled_v1, Reply::Invalid).unwrap();
    let rt2_shadow =
        WasmRuntime::<App>::new(&v2, WasmConfig::default(), Reply::Invalid).unwrap();
    let (checker, report) = shadow_checker::<App>(Some(rt1.into_checker()), rt2_shadow, 16);
    db.set_checker(Some(checker)).unwrap();

    assert_eq!(
        db.call(1, Command::CreateAccount { account: 1, balance: 150 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        db.call(2, Command::Debit { account: 1, amount: 60 }),
        Ok(Outcome::Done(Reply::Balance(90)))
    );
    assert_eq!(report.matches(), 1);
    assert_eq!(report.mismatches(), 1);

    // Pre-compile v2 off-lock, then swap in under 100us.
    let compiled_v2 = CompiledRules::compile(&v2, WasmConfig::default()).unwrap();
    let t_swap = Instant::now();
    let rt2 = WasmRuntime::<App>::from_compiled(&compiled_v2, Reply::Invalid).unwrap();
    db.set_checker(Some(rt2.into_checker())).unwrap();
    let swap_us = t_swap.elapsed().as_micros();
    println!(
        "HOTSWAP precompile={}us swap_under_lock={}us shadow_matches={} shadow_mismatches={}",
        compiled_v2.compile_us(),
        swap_us,
        report.matches(),
        report.mismatches()
    );
    assert_eq!(
        db.call(3, Command::Debit { account: 1, amount: 10 }),
        Ok(Outcome::Rejected(Reply::Insufficient { balance: 90 }))
    );
    println!("HOTSWAP+SHADOW verified=yes");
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
    let mut rt_fuel =
        WasmRuntime::<App>::new(v1, WasmConfig::default(), Reply::Invalid).unwrap();

    for (label, cmd) in [
        ("debit", Command::Debit { account: 1, amount: 1 }),
        ("transfer", Command::Transfer { from: 1, to: 2, amount: 1 }),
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
    assert_eq!(
        db.call(1, Command::CreateAccount { account: 1, balance: u64::MAX / 4 }),
        Ok(Outcome::Done(Reply::Ok))
    );
    assert_eq!(
        db.call(2, Command::CreateAccount { account: 2, balance: 0 }),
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
    let p50 = lat_us.get(lat_us.len() / 2).copied().unwrap_or(0);
    let ops_s = (done as f64 / elapsed) as u64;
    drop(db);
    let _ = fs::remove_dir_all(dir);
    (ops_s, p50)
}
