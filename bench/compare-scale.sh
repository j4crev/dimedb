#!/usr/bin/env bash
# Transfers between accounts among millions: dimeDB inside the benchmark's own
# process, and TigerBeetle spoken to directly, with no HTTP.
#
#   bench/compare-scale.sh [repetitions] [seconds per measurement]
#
# ACCOUNTS_LIST says how many accounts ("1000000 10000000"), SYSTEMS what runs
# ("dimedb tigerbeetle"; "sqlite", "redb", "spacetimedb" and "tigerbeetle-own"
# can be added) and OUT where the raw results go. REPS and SECONDS_EACH may be
# set instead of the two arguments. Nothing is pinned to CPUs: each has the
# whole machine while it is measured.
#
# OUTSTANDING lists how many requests are kept in flight ("1 1000 10000"), and
# CONTENTION what share of transfers, in percent, go from a random account to
# one hot account, 0 ("0 10 50 90"). The rest go between distinct random accounts.
# TB_MODES is "plain", and "balance" adds a read of the balance to each
# TigerBeetle transfer. SQLite ignores OUTSTANDING and CONTENTION.
#
# TB_CACHE_GRID is TigerBeetle's block cache (4GiB). TB_CACHE_ACCOUNTS is its
# cache of accounts (2GiB, room for 16 million): by default it holds about a
# million, while dimeDB holds every account in memory. TigerBeetle calls that
# flag experimental; set it empty for the default.
#
# SQLITE_CACHE_MB is SQLite's page cache (2048; its default is 2 MB), and
# SQLITE_CHECKPOINT_PAGES how long its write-ahead log grows between checkpoints
# (16384 pages of 4 KiB, the 64 MiB of one dimeDB log). Set both empty for
# SQLite's defaults. REDB_CACHE_MB sets redb's page cache (2048; default 1024).
#
# tigerbeetle-own is the separate vendor peak benchmark on a fresh server,
# not a row of the application TPS comparison. TigerBeetle and SpacetimeDB need Docker.
set -euo pipefail

REPS=${1:-${REPS:-3}}
SECONDS_EACH=${2:-${SECONDS_EACH:-5}}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA="$ROOT/data"
WORK="$DATA/scale-$$"
OUT=${OUT:-"$ROOT/bench/results/$(date +%F)-scale-raw.txt"}
ACCOUNTS_LIST=${ACCOUNTS_LIST:-"1000000 10000000"}
SYSTEMS=${SYSTEMS:-"dimedb tigerbeetle"}
OUTSTANDING=${OUTSTANDING:-"1 1000 10000"}
CONTENTION=${CONTENTION:-"0 10 50 90"}
TB_MODES=${TB_MODES:-"plain"}
export OUTSTANDING CONTENTION
TB_CACHE_GRID=${TB_CACHE_GRID:-4GiB}
TB_CACHE_ACCOUNTS=${TB_CACHE_ACCOUNTS-2GiB}
tb_flags=(--cache-grid="$TB_CACHE_GRID")
if [ -n "$TB_CACHE_ACCOUNTS" ]; then
    tb_flags+=(--experimental --cache-accounts="$TB_CACHE_ACCOUNTS")
fi
# Must be the version of the client in bench/rivals/Cargo.toml.
TB_IMAGE=ghcr.io/tigerbeetle/tigerbeetle:0.17.9
TB_ADDRESS=127.0.0.1:3010
STDB_IMAGE=${STDB_IMAGE:-clockworklabs/spacetime:latest}
STDB_PORT=${STDB_PORT:-13012}
STDB_ADDRESS="127.0.0.1:$STDB_PORT"
STDB_WASM="$ROOT/bench/spacetimedb/target/wasm32-unknown-unknown/release/dimedb_bench_spacetimedb.wasm"
TB=
TB_SERVER=
STDB_BIN=
STDB_CLI=
STDB_SERVER=

stop_tigerbeetle() {
    if [ -n "$TB_SERVER" ]; then
        kill "$TB_SERVER" 2>/dev/null || true
        wait "$TB_SERVER" 2>/dev/null || true
        TB_SERVER=
    fi
}

stop_spacetimedb() {
    if [ -n "$STDB_SERVER" ]; then
        kill "$STDB_SERVER" 2>/dev/null || true
        wait "$STDB_SERVER" 2>/dev/null || true
        STDB_SERVER=
    fi
}

cleanup() {
    stop_tigerbeetle
    stop_spacetimedb
    rm -rf "$WORK"
    rmdir "$DATA" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

export SQLITE_CACHE_MB=${SQLITE_CACHE_MB-2048}
export SQLITE_CHECKPOINT_PAGES=${SQLITE_CHECKPOINT_PAGES-16384}
export REDB_CACHE_MB=${REDB_CACHE_MB-2048}

ulimit -n 65536
mkdir -p "$WORK" "$(dirname "$OUT")"
# From the root, where .cargo/config.toml says how to build SQLite.
need_tb=false
need_stdb=false
for system in $SYSTEMS; do
    case "$system" in
        dimedb) (cd "$ROOT" && cargo build --release -p dimedb --bin bench) ;;
        sqlite) (cd "$ROOT" && cargo build --release -p rivals --bin sqlite) ;;
        redb) (cd "$ROOT" && cargo build --release -p rivals --bin redb) ;;
        spacetimedb)
            (cd "$ROOT" && cargo build --release -p rivals --bin stload)
            cargo build --manifest-path "$ROOT/bench/spacetimedb/Cargo.toml" \
                --target wasm32-unknown-unknown --release
            need_stdb=true
            ;;
        tigerbeetle) (cd "$ROOT" && cargo build --release -p rivals --bin tbload); need_tb=true ;;
        tigerbeetle-own) need_tb=true ;;
        *) echo "unknown system: $system" >&2; exit 2 ;;
    esac
done
BIN=$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps |
    python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release

if "$need_tb"; then
    docker image inspect "$TB_IMAGE" >/dev/null 2>&1 || docker pull -q "$TB_IMAGE" >/dev/null
    copy=$(docker create "$TB_IMAGE")
    docker cp "$copy":/tigerbeetle "$WORK/tigerbeetle"
    docker rm "$copy" >/dev/null
    TB=$WORK/tigerbeetle
fi

if "$need_stdb"; then
    docker image inspect "$STDB_IMAGE" >/dev/null 2>&1 || docker pull -q "$STDB_IMAGE" >/dev/null
    copy=$(docker create "$STDB_IMAGE")
    docker cp "$copy":/opt/spacetime/spacetimedb-standalone "$WORK/spacetimedb-standalone"
    docker cp "$copy":/opt/spacetime/spacetimedb-cli "$WORK/spacetimedb-cli"
    docker rm "$copy" >/dev/null
    STDB_BIN=$WORK/spacetimedb-standalone
    STDB_CLI=$WORK/spacetimedb-cli
fi

{
    echo "# $(date -Is) reps=$REPS seconds=$SECONDS_EACH accounts=$ACCOUNTS_LIST, nothing pinned to CPUs"
    echo "# $(uname -sr), $(nproc) vCPUs, $(lscpu | sed -n 's/^Model name: *//p'), $(free -g | awk '/^Mem:/ {print $2}') GiB"
    echo "# $(findmnt -no FSTYPE,OPTIONS -T "$DATA")"
    echo "# $(cargo --version)"
    if "$need_tb"; then
        echo "# $("$TB" version | head -1), one replica, grid cache $TB_CACHE_GRID, accounts cache ${TB_CACHE_ACCOUNTS:-default};" \
            "net.core.rmem_max=$(cat /proc/sys/net/core/rmem_max) wmem_max=$(cat /proc/sys/net/core/wmem_max)"
    fi
    if "$need_stdb"; then
        echo "# $("$STDB_BIN" --version | tail -1), run directly (WebSocket BSATN)"
    fi
    echo "# outstanding=$OUTSTANDING contention=$CONTENTION tigerbeetle modes=$TB_MODES"
    echo "# sqlite: cache MB ${SQLITE_CACHE_MB:-default}, checkpoint pages ${SQLITE_CHECKPOINT_PAGES:-default}; redb: cache MB ${REDB_CACHE_MB:-default}"
} >"$OUT"

# A new, empty TigerBeetle, listening.
start_tigerbeetle() {
    rm -f "$WORK/file"
    "$TB" format --cluster=0 --replica=0 --replica-count=1 "$WORK/file" 2>"$WORK/log" ||
        { cat "$WORK/log" >&2; exit 1; }
    "$TB" start --addresses="$TB_ADDRESS" "${tb_flags[@]}" "$WORK/file" 2>>"$WORK/log" &
    TB_SERVER=$!
    for _ in $(seq 600); do
        grep -q 'listening on' "$WORK/log" && break
        sleep 0.1
    done
    if ! grep -q 'listening on' "$WORK/log" || ! kill -0 "$TB_SERVER" 2>/dev/null; then
        cat "$WORK/log" >&2
        exit 1
    fi
}

# Peak memory and file size of the running TigerBeetle, then stops it.
finish_tigerbeetle() {
    echo "# tigerbeetle $1 accounts=$2:" \
        "peak_rss_mb=$(awk '/^VmHWM:/ {print int($2 / 1024)}' "/proc/$TB_SERVER/status")" \
        "file_mb=$(du -m "$WORK/file" | cut -f1)" \
        "buffer_warnings=$(grep -c 'buffer is smaller than requested' "$WORK/log" || true)" | tee -a "$OUT"
    stop_tigerbeetle
}

dimedb() { # dimedb <accounts>
    "$BIN/bench" spread "$WORK/dimedb" "$1" "$SECONDS_EACH" | tee -a "$OUT"
}

sqlite() { # sqlite <accounts>
    "$BIN/sqlite" spread "$WORK/sqlite" "$1" "$SECONDS_EACH" | tee -a "$OUT"
}

redb() { # redb <accounts>
    "$BIN/redb" spread "$WORK/redb" "$1" "$SECONDS_EACH" | tee -a "$OUT"
}

spacetimedb() { # spacetimedb <accounts>
    local accounts=$1 began
    stop_spacetimedb
    rm -rf "$WORK/stdb"
    mkdir -p "$WORK/stdb"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$WORK/stdb/id_ecdsa" 2>/dev/null
    openssl pkey -in "$WORK/stdb/id_ecdsa" -pubout -out "$WORK/stdb/id_ecdsa.pub" 2>/dev/null
    "$STDB_BIN" start --listen-addr "$STDB_ADDRESS" --data-dir "$WORK/stdb" \
        --jwt-priv-key-path "$WORK/stdb/id_ecdsa" --jwt-pub-key-path "$WORK/stdb/id_ecdsa.pub" \
        --non-interactive >"$WORK/stdb.log" 2>&1 &
    STDB_SERVER=$!
    for _ in $(seq 120); do
        curl -sf "http://$STDB_ADDRESS/v1/ping" >/dev/null 2>&1 && break
        sleep 0.2
    done
    if ! kill -0 "$STDB_SERVER" 2>/dev/null; then
        cat "$WORK/stdb.log" >&2
        exit 1
    fi
    "$STDB_CLI" publish --server "http://$STDB_ADDRESS" \
        --anonymous --yes -b "$STDB_WASM" bench >/dev/null
    began=$SECONDS
    "$BIN/stload" seed "$STDB_ADDRESS" "$accounts"
    echo "# spacetimedb: $accounts accounts in $((SECONDS - began)) s" | tee -a "$OUT"
    sleep 2
    # shellcheck disable=SC2086 # word splitting joins the lists with one comma
    "$BIN/stload" run "$STDB_ADDRESS" "$accounts" spread "$(echo $OUTSTANDING | tr ' ' ,)" \
        "$SECONDS_EACH" "$(echo $CONTENTION | tr ' ' ,)" | tee -a "$OUT"
    local rss_mb
    rss_mb=$(awk '/^VmHWM:/ {print int($2 / 1024)}' "/proc/$STDB_SERVER/status" 2>/dev/null || echo 0)
    echo "# spacetimedb direct accounts=$accounts: peak_rss_mb=$rss_mb dir_mb=$(du -sm "$WORK/stdb" 2>/dev/null | cut -f1)" | tee -a "$OUT"
    stop_spacetimedb
    rm -rf "$WORK/stdb"
}

tigerbeetle() { # tigerbeetle <accounts>
    local accounts=$1 mode began
    start_tigerbeetle
    began=$SECONDS
    "$BIN/tbload" seed "$TB_ADDRESS" "$accounts"
    echo "# tigerbeetle: $accounts accounts in $((SECONDS - began)) s" | tee -a "$OUT"
    sleep 3
    # shellcheck disable=SC2086 # word splitting joins the lists with one comma
    for mode in $TB_MODES; do
        "$BIN/tbload" run "$TB_ADDRESS" "$accounts" spread "$(echo $OUTSTANDING | tr ' ' ,)" \
            "$SECONDS_EACH" "$mode" "$(echo $CONTENTION | tr ' ' ,)" | tee -a "$OUT"
    done
    finish_tigerbeetle direct "$accounts"
}

tigerbeetle-own() { # vendor peak batching, not the tbload workload
    local accounts=$1 result
    start_tigerbeetle
    result=$(cd "$WORK" && timeout 1800 "$TB" benchmark --addresses="$TB_ADDRESS" --account-count="$accounts" \
        --transfer-batch-count=8189 --transfer-count=2000000 --query-count=0 2>&1) ||
        { echo "$result" >&2; exit 1; }
    field() { sed -n "s/^$1 *= *\([0-9]*\).*/\1/p" <<<"$result"; }
    echo "RESULT system=tigerbeetle-own scenario=vendor-peak accounts=$accounts batch=8189 vendor_accepted_s=$(field 'load accepted')" \
        "batch_p50_ms=$(field 'batch latency p50') batch_p99_ms=$(field 'batch latency p99')" | tee -a "$OUT"
    finish_tigerbeetle own "$accounts"
}

for accounts in $ACCOUNTS_LIST; do
    for rep in $(seq "$REPS"); do
        echo "# accounts $accounts, repetition $rep, load before: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT"
        for system in $SYSTEMS; do
            "$system" "$accounts"
            sync
            sleep 5
        done
    done
done

python3 -I "$ROOT/bench/summarize.py" "$OUT"
echo "raw results: $OUT"
