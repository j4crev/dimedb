"""Medians across repetitions of the RESULT lines in a raw results file."""

import statistics
import sys

KEYS = ("system", "scenario", "mode", "outstanding", "clients", "pipeline", "accounts", "connections", "rate", "contention")

groups = {}
with open(sys.argv[1]) as raw:
    for line in raw:
        if not line.startswith("RESULT "):
            continue
        fields = dict(word.split("=", 1) for word in line.split()[1:])
        key = tuple((k, fields[k]) for k in KEYS if k in fields)
        values = {k: v for k, v in fields.items() if k not in KEYS and k != "verified"}
        groups.setdefault(key, []).append({k: float(v) for k, v in values.items()})


def show(x):
    return f"{x:,.0f}" if x >= 100 else f"{x:g}"


for key, runs in groups.items():
    parts = []
    for name in runs[0]:
        xs = [run[name] for run in runs]
        text = f"{name}={show(statistics.median(xs))}"
        if name in ("ops_s", "total_ms", "writes_s", "transfers_s"):
            text += f" [{show(min(xs))}..{show(max(xs))}]"
        parts.append(text)
    print(" ".join(v for _, v in key), "|", " ".join(parts), f"(n={len(runs)})")
