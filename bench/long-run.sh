#!/usr/bin/env bash
# Debits one account over HTTP for a while, so that logs fill up and are
# replaced many times, then kills the server and checks what it comes back with.
#
#   bench/long-run.sh [log MiB] [seconds]
#
# RETRY_WINDOW_S is how long request IDs are kept (600; 0 for ever), and ACCOUNTS
# how many accounts every snapshot has to hold (10000). One of them is debited.
# Writes RESULT lines and one SAMPLE line a second to OUT (or standard output).
# The server has CPUs 0 and 1, the load generator CPUs 2 and 3.
set -euo pipefail

LOG_MB=${1:-8}
SECONDS_EACH=${2:-60}
RETRY_WINDOW_S=${RETRY_WINDOW_S:-600}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-/dev/stdout}
DATA="$ROOT/data/long-$$"
ADDRESS=127.0.0.1:18080
ACCOUNTS=${ACCOUNTS:-10000}
SERVER=
SAMPLER=

cleanup() {
    [ -z "$SAMPLER" ] || kill "$SAMPLER" 2>/dev/null || true
    [ -z "$SERVER" ] || kill -9 "$SERVER" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -rf "$DATA"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

ulimit -n 65536
mkdir -p "$ROOT/data"
(cd "$ROOT" && cargo build -q --release --workspace)
BIN=$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps |
    python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release

start() {
    taskset -c 0,1 "$BIN/dimedb-server" "$DATA" --listen "$ADDRESS" --workers 2 \
        --log-mb "$LOG_MB" --retry-window "$RETRY_WINDOW_S" 2>>"$ROOT/data/long-$$.err" &
    SERVER=$!
    # Millions of accounts take a while to open.
    for _ in $(seq 15000); do
        curl -sf -o /dev/null "http://$ADDRESS/health" && return
        sleep 0.02
    done
    echo "the server did not start" >&2
    exit 1
}

# One line a second: the files there, and the server's memory.
sample() {
    exec python3 -I - "$DATA" "$1" "$LOG_MB" "$RETRY_WINDOW_S" "$ADDRESS" "$ACCOUNTS" <<'EOF'
import json, os, sys, time, urllib.request

data, pid, log_mb, window, address, accounts = sys.argv[1:]
begin = time.monotonic()
while True:
    sizes, logs, snapshot, snapshotted = 0, 0, 0, 0
    snapshot_files, snapshots = 0, 0
    for entry in os.scandir(data):
        try:
            size = entry.stat().st_size
        except FileNotFoundError:
            continue
        sizes += size
        logs += entry.name.startswith("log-")
        if entry.name.startswith("snapshot-"):
            snapshot = max(snapshot, size)
            snapshotted = max(snapshotted, int(entry.name[9:], 16))
            snapshot_files += 1
            snapshots += size
    newest = max((int(n[4:], 16) for n in os.listdir(data) if n.startswith("log-")), default=0)
    with open(f"/proc/{pid}/status") as status:
        rss = next(int(line.split()[1]) for line in status if line.startswith("VmRSS"))
    # Each debit takes 1 from account 0, so this counts the IDs accepted.
    with urllib.request.urlopen(f"http://{address}/accounts/0") as reply:
        debits = 10**12 - json.load(reply)["balance"]
    print(
        f"SAMPLE log_mb={log_mb} window_s={window} t={time.monotonic() - begin:.0f}"
        f" debits={debits} generation={newest} logs={logs}"
        f" snapshot_generation={snapshotted} snapshot_mb={snapshot >> 20}"
        f" snapshot_files={snapshot_files} snapshots_mb={snapshots >> 20}"
        f" disk_mb={sizes >> 20} rss_mb={rss >> 10} accounts={accounts}",
        flush=True,
    )
    time.sleep(1)
EOF
}

balance() { curl -sf "http://$ADDRESS/accounts/0"; }

start
"$BIN/load" setup "$ADDRESS" "$ACCOUNTS"
sample "$SERVER" >>"$OUT" &
SAMPLER=$!
# Checks every reply, and that the balances add up afterwards.
line=$(taskset -c 2,3 "$BIN/load" run "$ADDRESS" "$ACCOUNTS" hot 256 "$SECONDS_EACH" 0 0,1)
echo "RESULT system=dimedb accounts=$ACCOUNTS log_mb=$LOG_MB window_s=$RETRY_WINDOW_S seconds=$SECONDS_EACH $line" >>"$OUT"
kill "$SAMPLER"
wait "$SAMPLER" 2>/dev/null || true
SAMPLER=

before=$(balance)
kill -9 "$SERVER"
wait "$SERVER" 2>/dev/null || true
left=$(ls "$DATA" | grep -c '^log-')
begin=$(date +%s%N)
start
end=$(date +%s%N)
after=$(balance)
if [ "$before" != "$after" ]; then
    echo "after kill -9 the balance is $after, was $before" >&2
    exit 1
fi
echo "RESULT system=dimedb accounts=$ACCOUNTS scenario=reopen log_mb=$LOG_MB window_s=$RETRY_WINDOW_S logs_left=$left" \
    "open_ms=$(((end - begin) / 1000000)) balance_kept=yes" >>"$OUT"
if grep -q stopping "$ROOT/data/long-$$.err"; then
    cat "$ROOT/data/long-$$.err" >&2
    exit 1
fi
rm -f "$ROOT/data/long-$$.err"
