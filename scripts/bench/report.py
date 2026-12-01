#!/usr/bin/env python3
"""Markdown report of a bench.sh run: the median over runs of each
(server, load, value size, test), with rCache/Valkey ratios.

Usage: report.py <bench-out-dir>   (reads results.csv and env.txt)
"""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

LOAD_NAMES = {
    "c1": "1 client",
    "c50": "50 clients",
    "c50p16": "50 clients, pipeline 16",
}
SERVERS = ("rcache", "valkey", "valkey-io4")


def load_rows(path):
    """(server, load, size, test) -> [(rps, p50, p99)]"""
    rows = defaultdict(list)
    with open(path, newline="") as f:
        for r in csv.reader(f):
            if len(r) < 11:
                continue
            server, load, size, _run, test = r[:5]
            try:
                rps, p50, p99 = float(r[5]), float(r[8]), float(r[10])
            except ValueError:
                continue
            if test.lower().startswith("eval"):
                test = "EVAL (set+get)"
            rows[(server, load, size, test)].append((rps, p50, p99))
    return rows


def median(samples, i):
    return statistics.median(s[i] for s in samples)


def fmt_rps(v):
    return f"{v / 1000:.0f}k" if v >= 10000 else f"{v:.0f}"


def main():
    out = Path(sys.argv[1])
    rows = load_rows(out / "results.csv")
    med = {k: (median(v, 0), median(v, 1), median(v, 2), len(v)) for k, v in rows.items()}
    env = {}
    if (out / "env.txt").exists():
        for line in (out / "env.txt").read_text().splitlines():
            k, _, v = line.partition("=")
            env[k] = v
    servers = [s for s in SERVERS if any(k[0] == s for k in med)]

    print("# rCache vs Valkey (valkey-benchmark)\n")
    for k in ("date", "host", "cpus", "rcache", "valkey", "runs", "loadavg_start", "loadavg_end"):
        if k in env:
            print(f"- {k}: {env[k]}")
    print(
        "\nRequests per second (median of the runs) and latency percentiles in ms; "
        "`rc/vk` is rCache / Valkey (default config), `rc/io4` rCache / Valkey "
        "with `--io-threads 4`. Values above 1.00 mean rCache is faster.\n"
    )
    loads = sorted({k[1] for k in med}, key=lambda l: list(LOAD_NAMES).index(l) if l in LOAD_NAMES else 99)
    for load in loads:
        for size in sorted({k[2] for k in med if k[1] == load}, key=int):
            tests = sorted({k[3] for k in med if k[1] == load and k[2] == size},
                           key=lambda t: (t.startswith("EVAL"), t))
            print(f"## {LOAD_NAMES.get(load, load)}, {size}-byte values\n")
            head = ["test"] + [f"{s} rps" for s in servers]
            if "valkey" in servers:
                head.append("rc/vk")
            if "valkey-io4" in servers:
                head.append("rc/io4")
            head += [f"{s} p50/p99" for s in servers]
            print("| " + " | ".join(head) + " |")
            print("|" + "---|" * len(head))
            for test in tests:
                vals = {s: med.get((s, load, size, test)) for s in servers}
                cells = [test] + [fmt_rps(vals[s][0]) if vals[s] else "-" for s in servers]
                rc = vals.get("rcache")
                for other in ("valkey", "valkey-io4"):
                    if other in servers:
                        o = vals.get(other)
                        cells.append(f"{rc[0] / o[0]:.2f}" if rc and o and o[0] else "-")
                cells += [f"{vals[s][1]:.2f}/{vals[s][2]:.2f}" if vals[s] else "-" for s in servers]
                print("| " + " | ".join(cells) + " |")
            print()


if __name__ == "__main__":
    main()
