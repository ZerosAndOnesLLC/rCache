#!/usr/bin/env python3
"""Compare a suite run with a committed baseline (CI regression gate).

Usage: compare.py [--failed-units FILE] BASELINE.tsv RUN.tsv [RUN.tsv ...]

Each file has run-suite.sh's columns (unit, ok, err, exception, ignored,
skipped, crashed, seconds, timeouts). Fails (exit 1) when a unit passes fewer
tests than the baseline, a unit in the baseline is missing, or the server
crashed. Improvements are listed so the baseline can be raised.

A unit appearing in several runs (e.g. a retry) counts with its best result.
--failed-units writes the names of regressed units, one per line, so CI can
re-run them once: timing-sensitive tests can flake on a loaded runner.
"""
import sys


def load(path):
    rows = {}
    with open(path) as f:
        for line in f:
            cols = line.rstrip("\n").split("\t")
            if len(cols) < 9 or cols[0] == "unit" or not cols[1].isdigit():
                continue
            rows[cols[0]] = {
                "ok": int(cols[1]),
                "err": int(cols[2]),
                "exc": int(cols[3]),
                "crashed": cols[6] != "no",
                "timeouts": int(cols[8] or 0),
            }
    return rows


def main():
    args = sys.argv[1:]
    failed_out = None
    if args[:1] == ["--failed-units"]:
        failed_out, args = args[1], args[2:]
    base = load(args[0])
    run = {}
    for path in args[1:]:
        for unit, row in load(path).items():
            if unit not in run or row["ok"] > run[unit]["ok"]:
                run[unit] = row

    problems, better, failed = [], [], []
    for unit, b in sorted(base.items()):
        r = run.get(unit)
        if r is None:
            problems.append(f"{unit}: missing from this run")
            failed.append(unit)
            continue
        if r["crashed"]:
            problems.append(f"{unit}: server crashed")
            failed.append(unit)
        if r["ok"] < b["ok"]:
            problems.append(f"{unit}: {r['ok']} passing, baseline {b['ok']}")
            failed.append(unit)
        elif r["ok"] > b["ok"]:
            better.append(f"{unit}: {b['ok']} -> {r['ok']} passing")
    for unit in sorted(set(run) - set(base)):
        if run[unit]["ok"]:
            better.append(f"{unit}: new, {run[unit]['ok']} passing")

    total = lambda rows, k: sum(v[k] for v in rows.values())
    print(f"passing: {total(run, 'ok')} (baseline {total(base, 'ok')}), "
          f"failing: {total(run, 'err')}, aborted units: {total(run, 'exc')}, "
          f"timeouts: {total(run, 'timeouts')}")
    if better:
        print("\nImproved (raise the baseline):\n  " + "\n  ".join(better))
    if failed_out:
        with open(failed_out, "w") as f:
            f.write("".join(f"{u}\n" for u in sorted(set(failed))))
    if problems:
        print("\nRegressions:\n  " + "\n  ".join(problems))
        sys.exit(1)
    print("\nNo regressions against the baseline.")


if __name__ == "__main__":
    main()
