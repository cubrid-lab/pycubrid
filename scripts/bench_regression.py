#!/usr/bin/env python3
"""Detect performance regressions from pytest-benchmark JSON output (issue #357).

Compares a fresh ``--benchmark-json`` run against a stored baseline and reports,
per benchmark, the percentage change in median time. Microbenchmarks are noisy,
so this is a *trend* tool for nightly runs, not a hard PR gate: by default it
prints a report and exits 0. Pass ``--fail-threshold PCT`` to exit non-zero when
any benchmark regresses by more than PCT percent (used by the nightly trend
alert, e.g. >20% across consecutive runs).

Usage:
    # Produce a run:
    pytest tests/test_benchmarks.py --benchmark-enable \\
        --benchmark-json=current.json

    # Compare against a baseline:
    python scripts/bench_regression.py --baseline baseline.json --current current.json
    python scripts/bench_regression.py --baseline baseline.json --current current.json \\
        --fail-threshold 20

Exit codes:
    0 - report printed; no regression over the fail threshold (or none set)
    1 - a benchmark regressed beyond --fail-threshold
    2 - usage / input error, or --fail-threshold set and the two files share no
        benchmark names, so nothing could be compared
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import NoReturn


def _input_error(message: str) -> NoReturn:
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(2)


def _extract_benchmark_name(bench: dict[object, object], index: int, path: Path) -> str:
    raw_name = bench.get("name")
    if raw_name is not None and not isinstance(raw_name, str):
        _input_error(
            f"malformed benchmark JSON {path}: 'benchmarks[{index}].name' must be a string, "
            f"got {type(raw_name).__name__}"
        )
    raw_fullname = bench.get("fullname")
    if raw_fullname is not None and not isinstance(raw_fullname, str):
        _input_error(
            f"malformed benchmark JSON {path}: 'benchmarks[{index}].fullname' must be a string, "
            f"got {type(raw_fullname).__name__}"
        )
    name = raw_name or raw_fullname
    if not name:
        _input_error(
            f"malformed benchmark JSON {path}: 'benchmarks[{index}]' is missing a "
            "non-empty 'name' or 'fullname'"
        )
    return name


def _load_medians(path: Path) -> dict[str, float]:
    """Map benchmark name -> median seconds from a pytest-benchmark JSON file."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        _input_error(f"cannot read benchmark JSON {path}: {exc}")

    if not isinstance(data, dict):
        _input_error(
            f"malformed benchmark JSON {path}: top-level value must be an object, "
            f"got {type(data).__name__}"
        )

    if "benchmarks" not in data:
        _input_error(f"malformed benchmark JSON {path}: missing 'benchmarks' list")

    benchmarks = data["benchmarks"]
    if not isinstance(benchmarks, list):
        _input_error(
            f"malformed benchmark JSON {path}: 'benchmarks' must be a list, "
            f"got {type(benchmarks).__name__}"
        )

    medians: dict[str, float] = {}
    for index, bench in enumerate(benchmarks):
        if not isinstance(bench, dict):
            _input_error(
                f"malformed benchmark JSON {path}: 'benchmarks[{index}]' must be an object, "
                f"got {type(bench).__name__}"
            )

        name = _extract_benchmark_name(bench, index, path)
        if "stats" not in bench:
            continue

        stats = bench["stats"]
        if not isinstance(stats, dict):
            _input_error(
                f"malformed benchmark JSON {path}: 'benchmarks[{index}].stats' for benchmark "
                f"{name!r} must be an object, got {type(stats).__name__}"
            )

        median = stats.get("median")
        # bool subclasses int in Python; reject booleans instead of coercing True/False to 1.0/0.0.
        if isinstance(median, bool):
            _input_error(
                f"malformed benchmark JSON {path}: 'benchmarks[{index}].stats.median' for "
                f"benchmark {name!r} must be numeric, got bool ({median!r})"
            )
        if not isinstance(median, (int, float)):
            continue
        try:
            median_float = float(median)
        except OverflowError:
            _input_error(f"non-finite median for benchmark {name!r} in {path}: {median!r}")
        if not math.isfinite(median_float):
            _input_error(f"non-finite median for benchmark {name!r} in {path}: {median!r}")
        medians[name] = median_float
    return medians


def _pct_change(baseline: float, current: float) -> float:
    """Percentage change of current vs baseline; positive means slower."""
    if baseline <= 0:
        return 0.0
    return (current - baseline) / baseline * 100.0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--current", type=Path, required=True)
    parser.add_argument(
        "--fail-threshold",
        type=float,
        default=None,
        help="Exit 1 if any benchmark regresses by more than this percent.",
    )
    args = parser.parse_args(argv)

    baseline = _load_medians(args.baseline)
    current = _load_medians(args.current)

    common = sorted(set(baseline) & set(current))
    if not common:
        if args.fail_threshold is not None:
            # A gate that compared nothing must not pass: a renamed or missing suite
            # would otherwise slip through silently.
            print(
                "error: no benchmarks in common between baseline and current; "
                "cannot apply --fail-threshold",
                file=sys.stderr,
            )
            return 2
        print("warning: no benchmarks in common between baseline and current")
        return 0

    print(f"{'benchmark':45}  {'baseline(ms)':>12}  {'current(ms)':>12}  {'change':>8}")
    print("-" * 82)
    worst = 0.0
    regressions: list[tuple[str, float]] = []
    for name in common:
        b = baseline[name]
        c = current[name]
        delta = _pct_change(b, c)
        worst = max(worst, delta)
        flag = ""
        if args.fail_threshold is not None and delta > args.fail_threshold:
            flag = "  <-- REGRESSION"
            regressions.append((name, delta))
        print(f"{name:45}  {b * 1000:12.4f}  {c * 1000:12.4f}  {delta:+7.1f}%{flag}")

    only_baseline = sorted(set(baseline) - set(current))
    only_current = sorted(set(current) - set(baseline))
    if only_baseline:
        print(f"\nbenchmarks only in baseline (dropped?): {', '.join(only_baseline)}")
    if only_current:
        print(f"benchmarks only in current (new?): {', '.join(only_current)}")

    print(f"\nworst change: {worst:+.1f}%")

    if args.fail_threshold is not None and regressions:
        print(
            f"\nFAIL: {len(regressions)} benchmark(s) regressed beyond {args.fail_threshold:.0f}%",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
