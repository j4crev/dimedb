#!/usr/bin/env bash
# Runs dimeDB, SQLite, Postgres and Redis on the same disk, one at a time.
# dimeDB and SQLite run inside the benchmark's own process.
#
#   bench/compare.sh [repetitions] [seconds per measurement]
#
# SYSTEMS="dimedb sqlite postgres redis" picks what runs; OUT=file picks where
# the raw results go.
#
# Needs cargo and Docker. Postgres and Redis run in throwaway containers with
# no network; only the containers and data this script created are removed.
set -euo pipefail

REPS=${1:-3}
SECONDS_EACH=${2:-5}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA="$ROOT/data"
OUT=${OUT:-"$ROOT/bench/results/$(date +%F)-raw.txt"}
SYSTEMS=${SYSTEMS:-"dimedb sqlite postgres redis"}
PG=dimedb-bench-pg-$$
REDIS=dimedb-bench-redis-$$
PG_IMAGE=postgres:18
REDIS_IMAGE=redis:8
START=1000000000000

cleanup() {
    docker rm -f "$PG" "$REDIS" >/dev/null 2>&1 || true
    rm -rf "$DATA/dimedb-$$" "$DATA/sqlite-$$" "$DATA/flush-probe"
    if [ -d "$DATA" ]; then
        # The containers' files belong to other users.
        docker run --rm --network none -v "$DATA":/data busybox \
            rm -rf "/data/pg-$$" "/data/redis-$$" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$DATA" "$(dirname "$OUT")"
# From the root, where .cargo/config.toml says how to build SQLite.
(cd "$ROOT" && cargo build --release --workspace)
BIN=$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps |
    python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release
BENCH=$BIN/bench
docker pull -q "$PG_IMAGE" >/dev/null
docker pull -q "$REDIS_IMAGE" >/dev/null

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

pg_reset() { psql_ -f /bench/schema.sql >/dev/null; psql_ -c checkpoint >/dev/null; }

# pg_bench <script> <clients> <pgbench args...>: prints "tps p50_us p99_us n"
pg_bench() {
    local script=$1 clients=$2
    shift 2
    docker exec -e PGOPTIONS="${PGOPTIONS_EXTRA:-}" "$PG" sh -c '
        cd /tmp && rm -f lat.* && clients=$1 && shift &&
        pgbench -U postgres -n -M prepared -j 4 -f "/bench/$0" -c "$clients" -l --log-prefix=lat "$@" postgres >out 2>err ||
            { cat err >&2; exit 1; }
        grep "^tps" out; cat lat.*' "$script" "$clients" "$@" |
        python3 -I -c '
import sys
tps = None; lat = []
for line in sys.stdin:
    if line.startswith("tps"):
        tps = float(line.split()[2])
    else:
        lat.append(int(line.split()[2]))
lat.sort()
print(tps, lat[len(lat)//2], lat[len(lat)*99//100], len(lat))'
}

# pg_hot <mode> <script> <clients> <changes per transaction>
pg_hot() {
    local mode=$1 script=$2 clients=$3 per=$4 tps p50 p99 n
    pg_reset
    pg_bench "$script" "$clients" -T 1 >/dev/null
    read -r tps p50 p99 n < <(pg_bench "$script" "$clients" -T "$SECONDS_EACH")
    expect "postgres $mode balance" \
        "$(psql_ -c 'select sum(balance) from account')" \
        "$(psql_ -c "select 17 * $START - coalesce(sum(amount), 0) from request")"
    expect "postgres $mode applied" \
        "$(psql_ -c "select (count(*) >= $n * $per)::int from request")" 1
    emit "system=postgres scenario=hot mode=$mode outstanding=$((clients * per)) clients=$clients" \
        "ops_s=$(python3 -I -c "print(round($tps * $per))") p50_us=$p50 p99_us=$p99 verified=yes"
}

postgres() {
    docker run -d --name "$PG" --network none --shm-size 1g \
        -e POSTGRES_HOST_AUTH_METHOD=trust \
        -v "$DATA/pg-$$":/var/lib/postgresql \
        -v "$ROOT/bench/postgres":/bench:ro \
        "$PG_IMAGE" -c max_connections=300 -c shared_buffers=1GB -c max_wal_size=8GB >/dev/null
    # Over TCP: the temporary server used during setup does not listen there.
    for _ in $(seq 120); do
        docker exec "$PG" pg_isready -q -h 127.0.0.1 && break
        sleep 0.5
    done
    echo "# postgres: $(psql_ -c 'show server_version'); fsync=$(psql_ -c 'show fsync')" \
        "synchronous_commit=$(psql_ -c 'show synchronous_commit') wal_sync_method=$(psql_ -c 'show wal_sync_method')" >>"$OUT"
    for c in 1 16 64 256; do pg_hot naive hot.sql "$c" 1; done
    for c in 16 64 256; do pg_hot shards16 shards.sql "$c" 1; done
    for c in 1 16 64; do pg_hot batch100 batch100.sql "$c" 100; done
    for c in 1 16 64; do pg_hot batch1000 batch1000.sql "$c" 1000; done
    PGOPTIONS_EXTRA="-c synchronous_commit=off" pg_hot async-NOT-DURABLE hot.sql 64 1

    local tps p50 p99 n winners
    pg_reset
    read -r tps p50 p99 n < <(pg_bench rush.sql 250 -t 40)
    winners=$(psql_ -c 'select count(*) from seat where buyer is not null')
    expect "postgres rush ledger" "$(psql_ -c 'select count(*) from request')" "$winners"
    emit "system=postgres scenario=rush outstanding=250 total_ms=$(python3 -I -c "print(round($n / $tps * 1000, 1))")" \
        "winners=$winners p50_us=$p50 p99_us=$p99 verified=yes"
    docker rm -f "$PG" >/dev/null
}

# ---- Redis -----------------------------------------------------------------

rcli() { docker exec "$REDIS" redis-cli -s /tmp/redis.sock "$@"; }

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
print(round(float(r["rps"])), round(float(r["p50_latency_ms"]) * 1000), round(float(r["p99_latency_ms"]) * 1000))'
}

redis_() {
    docker run -d --name "$REDIS" --network none \
        -v "$DATA/redis-$$":/data \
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
    local debit rush rps p50 p99 load c p n applied
    debit=$(docker exec "$REDIS" sh -c 'redis-cli -s /tmp/redis.sock script load "$(cat /bench/debit.lua)"')
    rush=$(docker exec "$REDIS" sh -c 'redis-cli -s /tmp/redis.sock script load "$(cat /bench/reserve.lua)"')
    for load in "1 1" "16 1" "64 1" "256 1" "1000 1" "1000 10" "100 100" "1000 100"; do
        read -r c p <<<"$load"
        rcli flushall >/dev/null
        rcli set balance "$START" >/dev/null
        # A short run to learn the rate, so the real one lasts long enough.
        read -r rps _ _ < <(redis_bench "$c" "$p" $((c * p * 20 + 2000)) evalsha "$debit" 2 balance req:__rand_int__ 1)
        rcli flushall >/dev/null
        rcli set balance "$START" >/dev/null
        n=$((rps * SECONDS_EACH))
        read -r rps p50 p99 < <(redis_bench "$c" "$p" "$n" evalsha "$debit" 2 balance req:__rand_int__ 1)
        # One key per applied debit, plus the balance.
        applied=$(($(rcli dbsize) - 1))
        expect "redis balance" "$(rcli get balance)" "$((START - applied))"
        # Repeated IDs are answered without writing, so they must be rare.
        expect "redis distinct requests (of $n, applied $applied)" "$((applied >= n * 99 / 100))" 1
        emit "system=redis scenario=hot mode=lua-always outstanding=$((c * p)) clients=$c pipeline=$p" \
            "ops_s=$rps p50_us=$p50 p99_us=$p99 verified=yes"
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
    docker rm -f "$REDIS" >/dev/null
}

for rep in $(seq "$REPS"); do
    echo "# repetition $rep, load before: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT"
    "$BENCH" flush "$DATA" | tee -a "$OUT"
    for system in $SYSTEMS; do
        case $system in
        dimedb)
            "$BENCH" run-debit "$DATA/dimedb-$$" "$SECONDS_EACH" | tee -a "$OUT"
            rmdir "$DATA/dimedb-$$"
            ;;
        sqlite)
            "$BIN/sqlite" run "$DATA/sqlite-$$" "$SECONDS_EACH" | tee -a "$OUT"
            rm -rf "$DATA/sqlite-$$"
            ;;
        postgres) postgres ;;
        redis) redis_ ;;
        *) echo "unknown system: $system" >&2; exit 2 ;;
        esac
    done
    cleanup
done

python3 -I "$ROOT/bench/summarize.py" "$OUT"
echo "raw results: $OUT"
