#!/usr/bin/env bash
# The same HTTP API on dimeDB and TigerBeetle, one at a time. Postgres, batched
# Postgres and Redis can be added with SYSTEMS.
# The default writes are transfers: one request debits an account and credits
# another. The single-account loads, hot, spread, mixed, fee and fee-hot, are
# still there for LOADS.
#
#   bench/compare-http.sh [repetitions] [seconds per measurement]
#
# ACCOUNTS is how many accounts there are (10000). Above 10,000 the rivals are
# filled directly (`rival seed`); dimeDB is always filled over HTTP.
# DIMEDB_LOG_MB sets dimeDB's log size (64), and RETRY_WINDOW_S how long it
# keeps request IDs (600; 0 for ever).
# SYSTEMS picks what runs ("dimedb tigerbeetle"; also "postgres",
# "postgres-batch", "redis" and "spacetimedb"), LOADS what is measured
# ("scenario:connections:rate[:contention] ..."), OUT where raw results go.
# Contention is the share of spread-transfer transfers, in percent, from a
# random account to one hot account (0).
# PG_CONNECTIONS, PG_BATCHERS, REDIS_CONNECTIONS, TB_CLIENTS and TB_WRITERS tune
# the rivals. The first TB_WRITERS of the TB_CLIENTS TigerBeetle clients write,
# in turn, and the others read; if all write, all read too. The defaults come
# from sweeps (1 to 64, 1 to 4, 1 to 4 and 1 to 32); none was best at every load.
# TigerBeetle was swept again with transfers and 1 to 16 clients, all or one of
# them writing (results/2026-11-27-tb-writers-raw.txt): one client stayed best
# or close to it. TB_CACHE_GRID is TigerBeetle's block cache (4GiB):
# it reads its file without the operating system's cache, which Postgres uses.
# TB_CACHE_ACCOUNTS is its cache of accounts (2GiB, room for 16 million): by
# default it holds about a million, while dimeDB holds every account in memory.
# TigerBeetle calls that flag experimental; set it empty for the default.
#
# The server, and its database if that is another process, share CPUs 0 and 1
# (set inside the container: some Docker hosts ignore --cpuset-cpus).
# TigerBeetle is the exception: it speaks only TCP, which rootless Docker keeps
# to itself, so its binary is copied out of its image and run directly.
# The load generator has CPUs 2 and 3. Needs cargo, Docker and 4 CPUs.
set -euo pipefail

REPS=${1:-3}
SECONDS_EACH=${2:-5}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DATA="$ROOT/data"
OUT=${OUT:-"$ROOT/bench/results/$(date +%F)-http-raw.txt"}
SYSTEMS=${SYSTEMS:-"dimedb tigerbeetle"}
LOADS=${LOADS:-"read:256:0 mixed-transfer:256:0 write-heavy-transfer:256:0
    spread-transfer:1:0 spread-transfer:256:0 spread-transfer:256:0:10
    spread-transfer:256:0:50 spread-transfer:256:0:90
    hot-transfer:256:0 spread-transfer:256:10000"}
PG_CONNECTIONS=${PG_CONNECTIONS:-16}
PG_BATCHERS=${PG_BATCHERS:-2}
REDIS_CONNECTIONS=${REDIS_CONNECTIONS:-2}
STDB_CONNECTIONS=${STDB_CONNECTIONS:-16}
TB_CLIENTS=${TB_CLIENTS:-1}
TB_WRITERS=${TB_WRITERS:-1}
TB_CACHE_GRID=${TB_CACHE_GRID:-4GiB}
TB_CACHE_ACCOUNTS=${TB_CACHE_ACCOUNTS-2GiB}
tb_flags=(--cache-grid="$TB_CACHE_GRID")
if [ -n "$TB_CACHE_ACCOUNTS" ]; then
    tb_flags+=(--experimental --cache-accounts="$TB_CACHE_ACCOUNTS")
fi
ACCOUNTS=${ACCOUNTS:-10000}
# dimeDB's log size. A share of the state is saved each time a log fills.
DIMEDB_LOG_MB=${DIMEDB_LOG_MB:-64}
RETRY_WINDOW_S=${RETRY_WINDOW_S:-600}
ADDRESS=127.0.0.1:18080
PG=dimedb-bench-pg-$$
REDIS=dimedb-bench-redis-$$
STDB_IMAGE=${STDB_IMAGE:-clockworklabs/spacetime:latest}
STDB_PORT=${STDB_PORT:-13012}
STDB_ADDRESS="127.0.0.1:$STDB_PORT"
STDB_WASM="$ROOT/bench/spacetimedb/target/wasm32-unknown-unknown/release/dimedb_bench_spacetimedb.wasm"
# Must be the version of the client in bench/rivals/Cargo.toml.
TB_IMAGE=ghcr.io/tigerbeetle/tigerbeetle:0.17.9
TB_ADDRESS=127.0.0.1:3010
SERVER=
TB_SERVER=
STDB_SERVER=

stop_server() {
    if [ -n "$SERVER" ]; then
        kill "$SERVER" 2>/dev/null || true
        wait "$SERVER" 2>/dev/null || true
        SERVER=
    fi
    if [ -n "$TB_SERVER" ]; then
        kill "$TB_SERVER" 2>/dev/null || true
        wait "$TB_SERVER" 2>/dev/null || true
        TB_SERVER=
    fi
    if [ -n "$STDB_SERVER" ]; then
        kill "$STDB_SERVER" 2>/dev/null || true
        wait "$STDB_SERVER" 2>/dev/null || true
        STDB_SERVER=
    fi
}

cleanup() {
    stop_server
    docker rm -f "$PG" "$REDIS" >/dev/null 2>&1 || true
    rm -rf "$DATA/http-$$" "$DATA/tb-$$" "$DATA/stdb-$$"
    if [ -d "$DATA" ]; then
        # The containers' files belong to other users.
        docker run --rm --network none -v "$DATA":/data busybox \
            rm -rf "/data/pg-$$" "/data/redis-$$" "/data/sock-$$" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

ulimit -n 65536
mkdir -p "$DATA" "$(dirname "$OUT")"
# From the root, where .cargo/config.toml says how to build SQLite.
(cd "$ROOT" && cargo build --release --workspace)
BIN=$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps |
    python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release

{
    echo "# $(date -Is) reps=$REPS seconds=$SECONDS_EACH accounts=$ACCOUNTS"
    echo "# $(uname -sr), $(nproc) vCPUs, $(lscpu | sed -n 's/^Model name: *//p')"
    echo "# $(findmnt -no FSTYPE,OPTIONS -T "$DATA")"
    echo "# $(cargo --version)"
    echo "# PG_CONNECTIONS=$PG_CONNECTIONS PG_BATCHERS=$PG_BATCHERS REDIS_CONNECTIONS=$REDIS_CONNECTIONS TB_CLIENTS=$TB_CLIENTS TB_WRITERS=$TB_WRITERS DIMEDB_LOG_MB=$DIMEDB_LOG_MB RETRY_WINDOW_S=$RETRY_WINDOW_S"
} >"$OUT"

start_postgres() {
    docker run -d --name "$PG" --network none --shm-size 1g --entrypoint taskset \
        -e POSTGRES_HOST_AUTH_METHOD=trust \
        -v "$DATA/pg-$$":/var/lib/postgresql \
        -v "$DATA/sock-$$":/var/run/postgresql \
        postgres:18 -c 0,1 docker-entrypoint.sh postgres -c max_connections=300 -c shared_buffers=1GB -c max_wal_size=8GB >/dev/null
    # Over TCP: the temporary server used during setup does not listen there.
    for _ in $(seq 120); do
        docker exec "$PG" pg_isready -q -h 127.0.0.1 2>/dev/null && break
        sleep 0.5
    done
    local show="docker exec $PG psql -U postgres -XqtA -c"
    echo "# postgres $($show 'show server_version') fsync=$($show 'show fsync')" \
        "synchronous_commit=$($show 'show synchronous_commit') wal_sync_method=$($show 'show wal_sync_method')" >>"$OUT"
}

start_redis() {
    docker run -d --name "$REDIS" --network none --entrypoint taskset \
        -v "$DATA/redis-$$":/data -v "$DATA/sock-$$":/sock \
        redis:8 -c 0,1 docker-entrypoint.sh redis-server --appendonly yes --appendfsync always --save '' \
        --auto-aof-rewrite-percentage 0 --unixsocket /sock/redis.sock --unixsocketperm 777 >/dev/null
    for _ in $(seq 120); do
        docker exec "$REDIS" redis-cli -s /sock/redis.sock ping 2>/dev/null | grep -q PONG && break
        sleep 0.5
    done
    local get="docker exec $REDIS redis-cli -s /sock/redis.sock"
    echo "# redis $($get info server | tr -d '\r' | sed -n 's/^redis_version://p')" \
        "appendonly=$($get config get appendonly | tail -1) appendfsync=$($get config get appendfsync | tail -1)" \
        "io-threads=$($get config get io-threads | tail -1)" >>"$OUT"
}

start_tigerbeetle() {
    local dir=$DATA/tb-$$ file=$DATA/tb-$$/0_0.tigerbeetle copy
    mkdir -p "$dir"
    copy=$(docker create "$TB_IMAGE")
    docker cp "$copy":/tigerbeetle "$dir/tigerbeetle"
    docker rm "$copy" >/dev/null
    "$dir/tigerbeetle" format --cluster=0 --replica=0 --replica-count=1 "$file" 2>"$dir/log" ||
        { cat "$dir/log" >&2; exit 1; }
    taskset -c 0,1 "$dir/tigerbeetle" start --addresses="$TB_ADDRESS" "${tb_flags[@]}" "$file" 2>>"$dir/log" &
    TB_SERVER=$!
    for _ in $(seq 300); do
        grep -q 'listening on' "$dir/log" && break
        sleep 0.1
    done
    if ! grep -q 'listening on' "$dir/log" || ! kill -0 "$TB_SERVER" 2>/dev/null; then
        cat "$dir/log" >&2
        exit 1
    fi
    local got
    got=$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' "/proc/$TB_SERVER/status")
    if [ "$got" != 0-1 ]; then
        echo "tigerbeetle may use CPUs $got" >&2
        exit 1
    fi
    echo "# $("$dir/tigerbeetle" version | head -1), one replica, grid cache $TB_CACHE_GRID, accounts cache ${TB_CACHE_ACCOUNTS:-default}, run directly;" \
        "$(grep -o 'Allocated [0-9]*MiB during replica init' "$dir/log" || true);" \
        "net.core.rmem_max=$(cat /proc/sys/net/core/rmem_max)" >>"$OUT"
}

start_spacetimedb() {
    local dir=$DATA/stdb-$$ copy got
    mkdir -p "$dir/data"
    copy=$(docker create "$STDB_IMAGE")
    docker cp "$copy":/opt/spacetime/spacetimedb-standalone "$dir/spacetimedb-standalone"
    docker cp "$copy":/opt/spacetime/spacetimedb-cli "$dir/spacetimedb-cli"
    docker rm "$copy" >/dev/null
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$dir/id_ecdsa" 2>/dev/null
    openssl pkey -in "$dir/id_ecdsa" -pubout -out "$dir/id_ecdsa.pub" 2>/dev/null
    taskset -c 0,1 "$dir/spacetimedb-standalone" start \
        --listen-addr "$STDB_ADDRESS" --data-dir "$dir/data" \
        --jwt-priv-key-path "$dir/id_ecdsa" --jwt-pub-key-path "$dir/id_ecdsa.pub" \
        --non-interactive >"$dir/log" 2>&1 &
    STDB_SERVER=$!
    for _ in $(seq 120); do
        curl -sf "http://$STDB_ADDRESS/v1/ping" >/dev/null 2>&1 && break
        sleep 0.2
    done
    if ! kill -0 "$STDB_SERVER" 2>/dev/null; then
        cat "$dir/log" >&2
        exit 1
    fi
    got=$(sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' "/proc/$STDB_SERVER/status")
    if [ "$got" != 0-1 ]; then
        echo "spacetimedb may use CPUs $got" >&2
        exit 1
    fi
    "$dir/spacetimedb-cli" publish --server "http://$STDB_ADDRESS" \
        --anonymous --yes -b "$STDB_WASM" bench >/dev/null
    echo "# $("$dir/spacetimedb-standalone" --version | tail -1), run directly (WebSocket BSATN)" >>"$OUT"
}

pinned() { # pinned <container>: fails unless it really is confined
    local got
    got=$(docker exec "$1" sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/1/status)
    if [ "$got" != 0-1 ]; then
        echo "$1 may use CPUs $got" >&2
        exit 1
    fi
}

measure() { # measure <system>
    local system=$1 load scenario connections rate contention line window= store=
    mkdir -p "$DATA/http-$$" "$DATA/sock-$$"
    chmod 777 "$DATA/sock-$$"
    case $system in
    dimedb)
        taskset -c 0,1 "$BIN/dimedb-server" "$DATA/http-$$/db" \
            --listen "$ADDRESS" --workers 2 --log-mb "$DIMEDB_LOG_MB" \
            --retry-window "$RETRY_WINDOW_S" &
        # Only dimeDB's keys expire.
        window=$RETRY_WINDOW_S
        ;;
    postgres)
        start_postgres
        store=$DATA/sock-$$
        taskset -c 0,1 "$BIN/rival" "$ADDRESS" 2 postgres "$store" "$PG_CONNECTIONS" &
        ;;
    postgres-batch)
        start_postgres
        store=$DATA/sock-$$
        taskset -c 0,1 "$BIN/rival" "$ADDRESS" 2 postgres-batch "$store" "$PG_BATCHERS" &
        ;;
    redis)
        start_redis
        store=$DATA/sock-$$/redis.sock
        taskset -c 0,1 "$BIN/rival" "$ADDRESS" 2 redis "$store" "$REDIS_CONNECTIONS" &
        ;;
    tigerbeetle)
        start_tigerbeetle
        store=$TB_ADDRESS
        taskset -c 0,1 "$BIN/rival" "$ADDRESS" 2 tigerbeetle "$store" "$TB_CLIENTS" "$TB_WRITERS" &
        ;;
    spacetimedb)
        start_spacetimedb
        store=$STDB_ADDRESS
        taskset -c 0,1 "$BIN/rival" "$ADDRESS" 2 spacetimedb "$store" "$STDB_CONNECTIONS" &
        ;;
    *)
        echo "unknown system: $system" >&2
        exit 2
        ;;
    esac
    SERVER=$!
    case $system in
    postgres*) pinned "$PG" ;;
    redis) pinned "$REDIS" ;;
    esac
    for _ in $(seq 100); do
        curl -sf -o /dev/null "http://$ADDRESS/health" && break
        sleep 0.2
    done
    python3 -I "$ROOT/bench/check-api.py" "$ADDRESS" $window
    local filling=$SECONDS
    if [ "$system" = dimedb ] || ((ACCOUNTS <= 10000)); then
        "$BIN/load" setup "$ADDRESS" "$ACCOUNTS"
    else
        "$BIN/rival" seed "$system" "$store" "$ACCOUNTS"
    fi
    echo "# $system: $ACCOUNTS accounts in $((SECONDS - filling)) s" >>"$OUT"
    if [ "$system" = postgres ] || [ "$system" = postgres-batch ]; then
        docker exec "$PG" psql -U postgres -Xq -c 'vacuum analyze' -c checkpoint
    fi
    for load in $LOADS; do
        IFS=: read -r scenario connections rate contention <<<"$load"
        # Answered before any database is asked, so the same for all of them.
        if [ "$scenario" = health ] && [ "$system" != dimedb ]; then continue; fi
        sleep 1
        line=$(taskset -c 2,3 "$BIN/load" run "$ADDRESS" "$ACCOUNTS" \
            "$scenario" "$connections" "$SECONDS_EACH" "$rate" 0,1 "${contention:-0}")
        echo "RESULT system=$system accounts=$ACCOUNTS $line" | tee -a "$OUT"
    done
    cleanup
}

for system in $SYSTEMS; do
    case $system in
    tigerbeetle)
        docker image inspect "$TB_IMAGE" >/dev/null 2>&1 || docker pull -q "$TB_IMAGE" >/dev/null
        ;;
    spacetimedb)
        docker image inspect "$STDB_IMAGE" >/dev/null 2>&1 || docker pull -q "$STDB_IMAGE" >/dev/null
        cargo build --manifest-path "$ROOT/bench/spacetimedb/Cargo.toml" \
            --target wasm32-unknown-unknown --release
        ;;
    esac
done

for rep in $(seq "$REPS"); do
    echo "# repetition $rep, load before: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT"
    for system in $SYSTEMS; do measure "$system"; done
done

python3 -I "$ROOT/bench/summarize.py" "$OUT"
echo "raw results: $OUT"
