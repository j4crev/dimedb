#!/usr/bin/env bash
# Runs dimeDB, SQLite, Postgres and Redis on the same disk, one at a time.
# dimeDB and SQLite run inside the benchmark's own process.
#
#   bench/compare.sh [repetitions] [seconds per measurement]
#
# SYSTEMS="dimedb sqlite postgres redis" picks what runs ("redb" can also be
# added); OUT=file picks where the raw results go.
#
# Needs cargo. Only the selected server backends need Docker; each runs in a
# throwaway container with no network and a private directory on the same disk.
set -euo pipefail

REPS=${1:-3}
SECONDS_EACH=${2:-5}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$ROOT/data"
DATA=$(mktemp -d "$ROOT/data/compare-XXXXXXXX")
OUT=${OUT:-"$ROOT/bench/results/$(date +%F)-raw.txt"}
SYSTEMS=${SYSTEMS:-"dimedb sqlite postgres redis"}
PG=dimedb-bench-pg-$$
REDIS=dimedb-bench-redis-$$
PG_IMAGE=postgres:18
REDIS_IMAGE=redis:8
START=1000000000000

cleanup() {
    clean_server "$PG" "$PG_IMAGE" pg
    clean_server "$REDIS" "$REDIS_IMAGE" redis
    rm -rf "$DATA"
}

clean_server() {
    # No Docker invocation (not even cleanup) for an unselected system.
    [[ -d $DATA/$3 ]] || return 0
    docker rm -f "$1" >/dev/null 2>&1 || true
    # Remove container-owned files using its own image, no extra dependency.
    docker run --rm --network none --entrypoint rm -v "$DATA":/run-data "$2" -rf "/run-data/$3"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$(dirname "$OUT")"
(cd "$ROOT" && cargo build --release --bin bench)
for system in $SYSTEMS; do
    case $system in
    dimedb) ;;
    sqlite) (cd "$ROOT" && cargo build --release -p rivals --bin sqlite) ;;
    redb) (cd "$ROOT" && cargo build --release -p rivals --bin redb) ;;
    postgres|redis) ;; # docker run pulls its selected image if missing
    *) echo "unknown system: $system" >&2; exit 2 ;;
    esac
done
BIN=$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps |
    python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release
BENCH=$BIN/bench

emit() { echo "RESULT $*" | tee -a "$OUT"; }
expect() { # expect <what> <got> <want>
    if [ "$2" != "$3" ]; then
        echo "verification failed: $1: got $2, want $3" >&2
        exit 1
    fi
}

{
    echo "# $(date -Is) reps=$REPS seconds=$SECONDS_EACH"
    echo "# $(uname -sr), $(nproc) vCPUs, $(lscpu | sed -n 's/^Model name: *//p')"
    echo "# $(findmnt -no FSTYPE,OPTIONS -T "$DATA")"
    echo "# $(cargo --version)"
} >"$OUT"

# ---- Postgres --------------------------------------------------------------

psql_() { docker exec "$PG" psql -U postgres -X -q -t -A -v ON_ERROR_STOP=1 "$@"; }

pg_reset() { psql_ -v start="$START" -f /bench/schema.sql >/dev/null; psql_ -c checkpoint >/dev/null; }

# pg_bench <script> <clients> <pgbench args...>: prints "tps p50_us p99_us n"
pg_bench() {
    local script=$1 clients=$2
    shift 2
    docker exec -e PGOPTIONS="${PGOPTIONS_EXTRA:-}" "$PG" sh -c '
        cd /tmp && rm -f lat.* && clients=$1 && shift &&
        pgbench -U postgres -n -M prepared -j 4 -f "/bench/$0" -c "$clients" -l --log-prefix=lat "$@" postgres >out 2>err ||
            { cat err >&2; exit 1; }
        grep "^tps" out && cat lat.*' "$script" "$clients" "$@" |
        python3 -I -c '
import sys
tps = None; lat = []
for line in sys.stdin:
    if line.startswith("tps"):
        tps = float(line.split()[2])
    else:
        lat.append(int(line.split()[2]))
if not tps or not lat:
    sys.exit("pgbench returned no completed transactions")
lat.sort()
print(tps, lat[len(lat)//2], lat[len(lat)*99//100], len(lat))'
}

# pg_hot <mode> <clients>: one hot pair, one independent transfer per call.
pg_hot() {
    local mode=$1 clients=$2 tps p50 p99 n warm stats
    pg_reset
    stats=$(pg_bench hot.sql "$clients" -D seq=0 -D stride="$clients" -D phase=-1 -T 1)
    read -r _ _ _ warm <<<"$stats"
    stats=$(pg_bench hot.sql "$clients" -D seq=0 -D stride="$clients" -D phase=1 -T "$SECONDS_EACH")
    read -r tps p50 p99 n <<<"$stats"
    expect "postgres warm-up receipts" "$(psql_ -c 'select count(*) from transfer where id < 0')" "$warm"
    expect "postgres measured receipts" "$(psql_ -c 'select count(*) from transfer where id > 0')" "$n"
    expect "postgres source" "$(psql_ -c 'select balance from account where id = 1')" "$((START - warm - n))"
    expect "postgres destination" "$(psql_ -c 'select balance from account where id = 2')" "$((START + warm + n))"
    # Each timed pgbench transaction has exactly one verified unique receipt.
    emit "system=postgres scenario=hot-transfer mode=$mode outstanding=$clients clients=$clients" \
        "accepted=$n transfers_s=$(python3 -I -c "print(round($tps))") p50_us=$p50 p99_us=$p99 verified=yes"
}

postgres() {
    docker run -d --name "$PG" --network none --shm-size 1g \
        -e POSTGRES_HOST_AUTH_METHOD=trust \
        -v "$DATA/pg":/var/lib/postgresql \
        -v "$ROOT/bench/postgres":/bench:ro \
        "$PG_IMAGE" -c max_connections=300 -c shared_buffers=1GB -c max_wal_size=8GB >/dev/null
    # Over TCP: the temporary server used during setup does not listen there.
    for _ in $(seq 120); do
        docker exec "$PG" pg_isready -q -h 127.0.0.1 && break
        sleep 0.5
    done
    echo "# postgres: $(psql_ -c 'show server_version'); fsync=$(psql_ -c 'show fsync')" \
        "synchronous_commit=$(psql_ -c 'show synchronous_commit') wal_sync_method=$(psql_ -c 'show wal_sync_method')" >>"$OUT"
    for c in 1 16 64 256; do pg_hot durable "$c"; done
    PGOPTIONS_EXTRA="-c synchronous_commit=off" pg_hot async-NOT-DURABLE 64

    local tps p50 p99 n winners
    pg_reset
    read -r tps p50 p99 n < <(pg_bench rush.sql 250 -t 40)
    winners=$(psql_ -c 'select count(*) from seat where buyer is not null')
    expect "postgres rush ledger" "$(psql_ -c 'select count(*) from request')" "$winners"
    emit "system=postgres scenario=rush outstanding=250 total_ms=$(python3 -I -c "print(round($n / $tps * 1000, 1))")" \
        "winners=$winners p50_us=$p50 p99_us=$p99 verified=yes"
    clean_server "$PG" "$PG_IMAGE" pg
}

# ---- Redis -----------------------------------------------------------------

rcli() { docker exec "$REDIS" redis-cli -e -s /tmp/redis.sock "$@"; }

# redis_bench <clients> <pipeline> <requests> <command...>: "rps p50_us p99_us"
redis_bench() {
    local clients=$1 pipeline=$2 requests=$3
    shift 3
    docker exec "$REDIS" redis-benchmark -s /tmp/redis.sock --csv \
        -c "$clients" -P "$pipeline" -n "$requests" -r 100000000000 "$@" |
        python3 -I -c '
import csv, sys
rows = list(csv.reader(l for l in sys.stdin if l.startswith("\"")))
r = dict(zip(rows[0], rows[-1]))
print(float(r["rps"]), round(float(r["p50_latency_ms"]) * 1000), round(float(r["p99_latency_ms"]) * 1000))'
}

redis_() {
    docker run -d --name "$REDIS" --network none \
        -v "$DATA/redis":/data \
        -v "$ROOT/bench/redis":/bench:ro \
        "$REDIS_IMAGE" redis-server --appendonly yes --appendfsync always --save '' \
        --auto-aof-rewrite-percentage 0 --unixsocket /tmp/redis.sock --unixsocketperm 777 >/dev/null
    for _ in $(seq 120); do
        rcli ping 2>/dev/null | grep -q PONG && break
        sleep 0.5
    done
    echo "# redis: $(rcli info server | tr -d '\r' | sed -n 's/^redis_version://p');" \
        "appendonly=$(rcli config get appendonly | tail -1) appendfsync=$(rcli config get appendfsync | tail -1)" \
        "io-threads=$(rcli config get io-threads | tail -1) (default)" >>"$OUT"
    local transfer rush rps p50 p99 load c p n applied rate stats
    transfer=$(docker exec "$REDIS" sh -c 'redis-cli -s /tmp/redis.sock script load "$(cat /bench/transfer.lua)"')
    local -a cmd=(evalsha "$transfer" 3 source destination req:__rand_int__)
    rush=$(docker exec "$REDIS" sh -c 'redis-cli -s /tmp/redis.sock script load "$(cat /bench/reserve.lua)"')
    for load in "1 1" "16 1" "64 1" "256 1" "1000 1" "1000 10" "100 100" "1000 100"; do
        read -r c p <<<"$load"
        rcli flushall >/dev/null
        rcli mset source "$START" destination "$START" >/dev/null
        # A short calibration; start the timed run with an empty receipt ledger.
        stats=$(redis_bench "$c" "$p" $((c * p + 2000)) "${cmd[@]}")
        read -r rps _ _ <<<"$stats"
        rcli flushall >/dev/null
        rcli mset source "$START" destination "$START" >/dev/null
        # redis-benchmark can send a full final pipeline even if -n ends mid-pipeline.
        n=$(python3 -I -c "import math; print(max($c, math.ceil($rps * $SECONDS_EACH / $p)) * $p)")
        rcli config resetstat >/dev/null
        stats=$(redis_bench "$c" "$p" "$n" "${cmd[@]}")
        read -r rps p50 p99 <<<"$stats"
        expect "redis completed calls" "$(rcli info commandstats | sed -n 's/^cmdstat_evalsha:calls=\([0-9]*\),.*/\1/p')" "$n"
        # Only the two balance keys and one receipt per unique accepted ID exist.
        applied=$(($(rcli dbsize) - 2))
        expect "redis source" "$(rcli get source)" "$((START - applied))"
        expect "redis destination" "$(rcli get destination)" "$((START + applied))"
        expect "redis unique receipts (of $n, applied $applied)" "$((applied > 0 && applied <= n && applied * 100 >= n * 99))" 1
        # rps includes replayed calls; only first-time accepts count as transfers.
        rate=$(python3 -I -c "print(round($rps * $applied / $n))")
        emit "system=redis scenario=hot-transfer mode=lua-always outstanding=$((c * p)) clients=$c pipeline=$p" \
            "attempted=$n accepted=$applied transfers_s=$rate p50_us=$p50 p99_us=$p99 verified=yes"
    done
    rcli flushall >/dev/null
    # redis-benchmark draws each placeholder from 0..-r, so the seat and the
    # buyer come from the same range; the script folds the seat into 500.
    # (With -r 999999999999, redis-benchmark 8.12 repeats a single value.)
    read -r rps p50 p99 < <(redis_bench 250 1 10000 evalsha "$rush" 0 __rand_int__ __rand_int__)
    local winners
    winners=$(rcli eval "return #redis.call('keys', 'seat:*')" 0)
    expect "redis rush ledger" "$(rcli eval "return #redis.call('keys', 'req:*')" 0)" "$winners"
    emit "system=redis scenario=rush outstanding=250 total_ms=$(python3 -I -c "print(round(10000 / $rps * 1000, 1))")" \
        "winners=$winners p50_us=$p50 p99_us=$p99 verified=yes"
    clean_server "$REDIS" "$REDIS_IMAGE" redis
}

for rep in $(seq "$REPS"); do
    echo "# repetition $rep, load before: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT"
    "$BENCH" flush "$DATA" | tee -a "$OUT"
    for system in $SYSTEMS; do
        case $system in
        dimedb)
            "$BENCH" run "$DATA/dimedb-$$" "$SECONDS_EACH" | tee -a "$OUT"
            rmdir "$DATA/dimedb-$$"
            ;;
        sqlite)
            "$BIN/sqlite" run "$DATA/sqlite-$$" "$SECONDS_EACH" | tee -a "$OUT"
            rm -rf "$DATA/sqlite-$$"
            ;;
        redb)
            "$BIN/redb" run "$DATA/redb-$$" "$SECONDS_EACH" | tee -a "$OUT"
            rm -rf "$DATA/redb-$$"
            ;;
        postgres) postgres ;;
        redis) redis_ ;;
        *) echo "unknown system: $system" >&2; exit 2 ;;
        esac
    done
done

python3 -I "$ROOT/bench/summarize.py" "$OUT"
echo "raw results: $OUT"
