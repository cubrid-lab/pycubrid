"""Offline tests for the benchmark regression report."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "bench_regression.py"
_SPEC = importlib.util.spec_from_file_location("_pycubrid_test_bench_regression", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
bench_regression = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(bench_regression)


def _write_benchmarks(path: Path, medians: dict[str, float]) -> None:
    path.write_text(
        json.dumps(
            {
                "benchmarks": [
                    {"name": name, "stats": {"median": median}} for name, median in medians.items()
                ]
            }
        )
    )


def _write_raw_benchmarks(path: Path, entries: list[dict[str, object]]) -> None:
    path.write_text(json.dumps({"benchmarks": entries}))


def _run_report(
    tmp_path: Path,
    baseline: dict[str, float],
    current: dict[str, float],
    *,
    threshold: float | None,
) -> int:
    baseline_path = tmp_path / "baseline.json"
    current_path = tmp_path / "current.json"
    _write_benchmarks(baseline_path, baseline)
    _write_benchmarks(current_path, current)
    argv = ["--baseline", str(baseline_path), "--current", str(current_path)]
    if threshold is not None:
        argv += ["--fail-threshold", str(threshold)]
    return bench_regression.main(argv)


def test_regression_strictly_above_threshold_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run_report(tmp_path, {"select": 0.1}, {"select": 0.121}, threshold=20) == 1

    captured = capsys.readouterr()
    assert "+21.0%  <-- REGRESSION" in captured.out
    assert "worst change: +21.0%" in captured.out
    assert "FAIL: 1 benchmark(s) regressed beyond 20%" in captured.err


@pytest.mark.parametrize(
    ("current_median", "expected_change"),
    [(0.08, "-20.0%"), (0.12, "+20.0%")],
)
def test_improvement_and_exact_threshold_pass(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    current_median: float,
    expected_change: str,
) -> None:
    assert _run_report(tmp_path, {"select": 0.1}, {"select": current_median}, threshold=20) == 0

    captured = capsys.readouterr()
    assert expected_change in captured.out
    assert "REGRESSION" not in captured.out
    assert captured.err == ""


def test_no_common_benchmarks_warn_without_regression(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run_report(tmp_path, {"select": 0.1}, {"insert": 0.2}, threshold=None) == 0

    captured = capsys.readouterr()
    assert captured.out == "warning: no benchmarks in common between baseline and current\n"
    assert "REGRESSION" not in captured.out
    assert captured.err == ""


@pytest.mark.parametrize(
    ("baseline", "current"),
    [
        pytest.param({"select": 0.1}, {"insert": 0.2}, id="disjoint"),
        pytest.param({}, {"insert": 0.2}, id="empty-baseline"),
        pytest.param({"select": 0.1}, {}, id="empty-current"),
        pytest.param({}, {}, id="both-empty"),
    ],
)
def test_strict_mode_fails_when_nothing_is_comparable(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    baseline: dict[str, float],
    current: dict[str, float],
) -> None:
    assert _run_report(tmp_path, baseline, current, threshold=20) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "no benchmarks in common" in captured.err
    assert "--fail-threshold" in captured.err


def test_strict_mode_still_compares_overlapping_benchmarks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline = {"select": 0.1, "old_only": 0.1}
    current = {"select": 0.1, "new_only": 0.1}

    assert _run_report(tmp_path, baseline, current, threshold=20) == 0

    captured = capsys.readouterr()
    assert "select" in captured.out
    assert captured.err == ""


def test_malformed_json_exits_with_input_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline_path = tmp_path / "baseline.json"
    current_path = tmp_path / "current.json"
    baseline_path.write_text("{not json")
    _write_benchmarks(current_path, {"select": 0.1})

    with pytest.raises(SystemExit) as excinfo:
        bench_regression.main(
            [
                "--baseline",
                str(baseline_path),
                "--current",
                str(current_path),
            ]
        )

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert f"error: cannot read benchmark JSON {baseline_path}:" in captured.err


@pytest.mark.parametrize("bad_median", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("slot", ["baseline", "current"])
def test_non_finite_median_is_an_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    bad_median: float,
    slot: str,
) -> None:
    good = {"select": 0.1}
    bad = {"select": bad_median}
    baseline, current = (bad, good) if slot == "baseline" else (good, bad)

    with pytest.raises(SystemExit) as excinfo:
        _run_report(tmp_path, baseline, current, threshold=20)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "error: non-finite median for benchmark 'select'" in captured.err
    assert "FAIL" not in captured.err


def test_load_medians_falls_back_to_fullname_and_skips_unusable_entries(
    tmp_path: Path,
) -> None:
    path = tmp_path / "bench.json"
    _write_raw_benchmarks(
        path,
        [
            {"name": "named", "stats": {"median": 0.1}},
            {"fullname": "tests/test_x.py::test_y", "stats": {"median": 0.2}},
            {"name": "", "fullname": "empty-name", "stats": {"median": 0.3}},
            {"name": "no_stats"},
            {"name": "string_median", "stats": {"median": "0.1"}},
            {"name": "null_median", "stats": {"median": None}},
            {"name": "zero_median", "stats": {"median": 0}},
        ],
    )

    assert bench_regression._load_medians(path) == {
        "named": 0.1,
        "tests/test_x.py::test_y": 0.2,
        "empty-name": 0.3,
        "zero_median": 0.0,
    }


@pytest.mark.parametrize("baseline_median", [0.0, -0.1])
def test_pct_change_with_non_positive_baseline_is_zero(baseline_median: float) -> None:
    assert bench_regression._pct_change(baseline_median, 0.5) == 0.0


def test_zero_baseline_never_reports_a_regression(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run_report(tmp_path, {"zero": 0.0}, {"zero": 0.5}, threshold=10) == 0

    captured = capsys.readouterr()
    assert "+0.0%" in captured.out
    assert "worst change: +0.0%" in captured.out
    assert "REGRESSION" not in captured.out
    assert captured.err == ""


def test_dropped_and_new_benchmarks_are_listed_sorted(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        _run_report(
            tmp_path,
            {"z_dropped": 0.1, "keep": 0.1, "a_dropped": 0.1},
            {"b_new": 0.1, "keep": 0.1, "a_new": 0.1},
            threshold=None,
        )
        == 0
    )

    captured = capsys.readouterr()
    assert "benchmarks only in baseline (dropped?): a_dropped, z_dropped" in captured.out
    assert "benchmarks only in current (new?): a_new, b_new" in captured.out
    assert "REGRESSION" not in captured.out
    assert captured.err == ""


def test_report_only_without_threshold_passes_large_slowdown(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run_report(tmp_path, {"select": 0.1}, {"select": 0.5}, threshold=None) == 0

    captured = capsys.readouterr()
    assert "+400.0%" in captured.out
    assert "worst change: +400.0%" in captured.out
    assert "REGRESSION" not in captured.out
    assert captured.err == ""


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param([], id="list-root"),
        pytest.param(None, id="null-root"),
        pytest.param(42, id="int-root"),
        pytest.param("not-an-object", id="str-root"),
        pytest.param(True, id="bool-root"),
    ],
)
@pytest.mark.parametrize("slot", ["baseline", "current"])
def test_wrong_json_root_type_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    payload: object,
    slot: str,
) -> None:
    baseline_path = tmp_path / "baseline.json"
    current_path = tmp_path / "current.json"
    bad_path = baseline_path if slot == "baseline" else current_path
    good_path = current_path if slot == "baseline" else baseline_path
    bad_path.write_text(json.dumps(payload), encoding="utf-8")
    _write_benchmarks(good_path, {"select": 0.1})

    with pytest.raises(SystemExit) as excinfo:
        bench_regression.main(["--baseline", str(baseline_path), "--current", str(current_path)])

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(bad_path) in captured.err
    assert "top-level value" in captured.err


@pytest.mark.parametrize(
    ("payload", "expected_fragment"),
    [
        pytest.param({}, "missing 'benchmarks' list", id="missing-benchmarks"),
        pytest.param({"benchmarks": None}, "'benchmarks' must be a list", id="null-benchmarks"),
        pytest.param({"benchmarks": {}}, "'benchmarks' must be a list", id="dict-benchmarks"),
        pytest.param({"benchmarks": "bad"}, "'benchmarks' must be a list", id="str-benchmarks"),
        pytest.param({"benchmarks": 123}, "'benchmarks' must be a list", id="int-benchmarks"),
    ],
)
def test_missing_or_non_list_benchmarks_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    payload: dict[str, object],
    expected_fragment: str,
) -> None:
    path = tmp_path / "bench.json"
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert expected_fragment in captured.err


@pytest.mark.parametrize(
    "entry",
    [
        pytest.param(None, id="null-entry"),
        pytest.param("bad", id="str-entry"),
        pytest.param(123, id="int-entry"),
        pytest.param([], id="list-entry"),
    ],
)
def test_non_dict_benchmark_entry_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    entry: object,
) -> None:
    path = tmp_path / "bench.json"
    path.write_text(json.dumps({"benchmarks": [entry]}), encoding="utf-8")

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert "benchmarks[0]" in captured.err


@pytest.mark.parametrize(
    ("entry", "expected_field"),
    [
        pytest.param({"stats": {"median": 0.1}}, "benchmarks[0]", id="missing-name-and-fullname"),
        pytest.param(
            {"name": "", "fullname": "", "stats": {"median": 0.1}},
            "benchmarks[0]",
            id="empty-name-and-fullname",
        ),
        pytest.param(
            {"name": 123, "stats": {"median": 0.1}},
            "benchmarks[0].name",
            id="non-string-name",
        ),
        pytest.param(
            {"fullname": ["x"], "stats": {"median": 0.1}},
            "benchmarks[0].fullname",
            id="non-string-fullname",
        ),
    ],
)
def test_malformed_benchmark_name_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    entry: dict[str, object],
    expected_field: str,
) -> None:
    path = tmp_path / "bench.json"
    path.write_text(json.dumps({"benchmarks": [entry]}), encoding="utf-8")

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert expected_field in captured.err


@pytest.mark.parametrize(
    "bad_stats",
    [
        pytest.param(None, id="null-stats"),
        pytest.param([], id="list-stats"),
        pytest.param("bad", id="str-stats"),
        pytest.param(42, id="int-stats"),
    ],
)
def test_non_dict_stats_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    bad_stats: object,
) -> None:
    path = tmp_path / "bench.json"
    path.write_text(
        json.dumps({"benchmarks": [{"name": "select", "stats": bad_stats}]}),
        encoding="utf-8",
    )

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert "benchmarks[0].stats" in captured.err
    assert "'select'" in captured.err


@pytest.mark.parametrize("bad_median", [True, False])
def test_bool_median_exits_with_input_error(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    bad_median: bool,
) -> None:
    path = tmp_path / "bench.json"
    path.write_text(
        json.dumps({"benchmarks": [{"name": "select", "stats": {"median": bad_median}}]}),
        encoding="utf-8",
    )

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert "benchmarks[0].stats.median" in captured.err
    assert "bool" in captured.err


def test_huge_int_median_overflow_exits_with_input_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "huge_median.json"
    path.write_text(
        json.dumps({"benchmarks": [{"name": "huge", "stats": {"median": 10**400}}]}),
        encoding="utf-8",
    )

    with pytest.raises(SystemExit) as excinfo:
        bench_regression._load_medians(path)

    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert str(path) in captured.err
    assert "non-finite median" in captured.err


def test_valid_pytest_benchmark_json_loads_and_compares(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline_path = tmp_path / "baseline.json"
    current_path = tmp_path / "current.json"
    baseline_payload = {
        "machine_info": {"node": "ci-runner"},
        "commit_info": {"id": "abc123"},
        "benchmarks": [
            {
                "group": None,
                "name": "test_bench_select_one_row_by_pk",
                "fullname": "tests/test_benchmarks.py::test_bench_select_one_row_by_pk",
                "extra_info": {"workload_revision": "micro-explicit-keys-v2"},
                "stats": {"min": 0.009, "max": 0.012, "mean": 0.0102, "median": 0.010},
            }
        ],
    }
    current_payload = {
        "machine_info": {"node": "ci-runner"},
        "commit_info": {"id": "def456"},
        "benchmarks": [
            {
                "group": None,
                "name": "test_bench_select_one_row_by_pk",
                "fullname": "tests/test_benchmarks.py::test_bench_select_one_row_by_pk",
                "extra_info": {"workload_revision": "micro-explicit-keys-v2"},
                "stats": {"min": 0.009, "max": 0.013, "mean": 0.0105, "median": 0.011},
            }
        ],
    }
    baseline_path.write_text(json.dumps(baseline_payload), encoding="utf-8")
    current_path.write_text(json.dumps(current_payload), encoding="utf-8")

    assert (
        bench_regression.main(
            [
                "--baseline",
                str(baseline_path),
                "--current",
                str(current_path),
                "--fail-threshold",
                "20",
            ]
        )
        == 0
    )

    captured = capsys.readouterr()
    assert "test_bench_select_one_row_by_pk" in captured.out
    assert "+10.0%" in captured.out
    assert captured.err == ""
