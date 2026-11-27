#!/usr/bin/env bash
# The benchmark suite: dimeDB against TigerBeetle, with transfers at several
# levels of contention, directly and then over HTTP.
#
#   bench/suite.sh [repetitions] [seconds per measurement]
#
# Runs compare-scale.sh and then compare-http.sh, whose settings (SYSTEMS,
# CONTENTION and so on) can be set in the environment. OUT is chosen here.
# Needs cargo, Docker and 4 CPUs, and a machine with nothing else to do.
set -euo pipefail

REPS=${1:-3}
SECONDS_EACH=${2:-5}
BENCH=$(cd "$(dirname "$0")" && pwd)
DAY=$(date +%F)
SCALE="$BENCH/results/$DAY-suite-scale-raw.txt"
HTTP="$BENCH/results/$DAY-suite-http-raw.txt"

SECONDS=0
OUT="$SCALE" "$BENCH/compare-scale.sh" "$REPS" "$SECONDS_EACH"
echo "# direct: ${SECONDS} s"
began=$SECONDS
OUT="$HTTP" "$BENCH/compare-http.sh" "$REPS" "$SECONDS_EACH"
echo "# http: $((SECONDS - began)) s, suite: ${SECONDS} s"
echo "raw results: $SCALE"
echo "raw results: $HTTP"
