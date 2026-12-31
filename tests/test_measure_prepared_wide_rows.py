"""Offline tests for the wide-row prepared-batch measurement CLI."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "measure_prepared_wide_rows.py"
_SPEC = importlib.util.spec_from_file_location("_pycubrid_test_measure_prepared_wide_rows", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
measure_prepared_wide_rows = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = measure_prepared_wide_rows
_SPEC.loader.exec_module(measure_prepared_wide_rows)


@pytest.mark.parametrize("rows", ["0", "-1"])
def test_nonpositive_rows_fail_before_measurement(
    rows: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_measure(profile: str, mode: str, count: int) -> dict[str, Any]:
        raise AssertionError("measure must not run for a nonpositive row count")

    monkeypatch.setattr(measure_prepared_wide_rows, "measure", fail_measure)

    with pytest.raises(SystemExit) as excinfo:
        measure_prepared_wide_rows.main(
            ["--rows", rows, "--profiles", "text-1k", "--modes", "sync"]
        )

    assert excinfo.value.code == 2
    error = capsys.readouterr().err
    assert "usage:" in error
    assert "must be a positive integer" in error


def test_positive_rows_reach_measurement_without_database(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, str, int]] = []

    def fake_measure(profile: str, mode: str, count: int) -> dict[str, Any]:
        calls.append((profile, mode, count))
        return {"mode": mode, "profile": profile, "rows": count}

    monkeypatch.setattr(measure_prepared_wide_rows, "measure", fake_measure)

    assert (
        measure_prepared_wide_rows.main(["--rows", "3", "--profiles", "text-1k", "--modes", "sync"])
        == 0
    )
    assert calls == [("text-1k", "sync", 3)]
    assert capsys.readouterr().out == '{"mode": "sync", "profile": "text-1k", "rows": 3}\n'


def test_child_failure_writes_stderr_before_reraising(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    child_err = "OperationalError: failed to connect to CUBRID broker\n"

    def fail_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.CalledProcessError(1, cmd, output="", stderr=child_err)

    monkeypatch.setattr(measure_prepared_wide_rows.subprocess, "run", fail_run)

    with pytest.raises(subprocess.CalledProcessError):
        measure_prepared_wide_rows.measure("text-1k", "sync", 10)

    assert child_err in capsys.readouterr().err
