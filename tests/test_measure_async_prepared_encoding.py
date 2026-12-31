"""Offline tests for the async prepared-encoding measurement CLI."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "measure_async_prepared_encoding.py"
_SPEC = importlib.util.spec_from_file_location(
    "_pycubrid_test_measure_async_prepared_encoding", _SCRIPT
)
assert _SPEC is not None and _SPEC.loader is not None
measure_async_prepared_encoding = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = measure_async_prepared_encoding
_SPEC.loader.exec_module(measure_async_prepared_encoding)


@pytest.mark.parametrize("rows", ["0", "-1"])
def test_nonpositive_rows_fail_before_measurement(
    rows: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_endpoint() -> dict[str, Any]:
        raise AssertionError("endpoint must not be resolved for a nonpositive row count")

    monkeypatch.setattr(measure_async_prepared_encoding, "_endpoint_kwargs", fail_endpoint)

    with pytest.raises(SystemExit) as excinfo:
        measure_async_prepared_encoding.main(["--rows", rows])

    assert excinfo.value.code == 2
    error = capsys.readouterr().err
    assert "usage:" in error
    assert "must be a positive integer" in error


def test_positive_rows_reach_measurement_without_database(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, int]] = []

    async def fake_measure(kwargs: dict[str, Any], shape: str, count: int) -> dict[str, Any]:
        calls.append((shape, count))
        return {"shape": shape, "rows": count}

    monkeypatch.setattr(measure_async_prepared_encoding, "_endpoint_kwargs", lambda: {})
    monkeypatch.setattr(measure_async_prepared_encoding, "_measure", fake_measure)

    assert measure_async_prepared_encoding.main(["--rows", "3"]) == 0
    assert calls == [("list", 3), ("generator", 3)]
    assert (
        capsys.readouterr().out
        == '{"shape": "list", "rows": 3}\n{"shape": "generator", "rows": 3}\n'
    )
