"""Offline tests for the executemany batch example script."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any

import pytest

import pycubrid

BATCH_ROWS = [
    ("Alice", 30),
    ("Bob", 25),
    ("Carol", 28),
    ("Dave", 35),
    ("Eve", 31),
]


class FakeCursor:
    """Cursor that records SQL and batch rows for the example."""

    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection
        self.closed = False
        self.rowcount = -1
        self._last_result: list[tuple[Any, ...]] = []

    def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | None = None,
    ) -> FakeCursor:
        if self.closed:
            raise pycubrid.ProgrammingError("Cursor is closed")
        self.connection.log.append(("execute", operation.strip(), parameters))
        upper = operation.strip().upper()
        if upper.startswith("SELECT"):
            self._last_result = list(self.connection.committed_rows)
        return self

    def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any]],
    ) -> FakeCursor:
        if self.closed:
            raise pycubrid.ProgrammingError("Cursor is closed")
        rows = [tuple(row) for row in seq_of_parameters]
        self.connection.log.append(("executemany", operation.strip(), rows))
        self.connection.pending_rows.extend(rows)
        self.rowcount = len(rows)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        if self.closed:
            raise pycubrid.ProgrammingError("Cursor is closed")
        self.connection.log.append(("fetchall",))
        return list(self._last_result)

    def close(self) -> None:
        self.closed = True
        self.connection.log.append(("cursor.close",))


class FakeConnection:
    """Connection that records commits and cleanup for the example."""

    def __init__(self) -> None:
        self.closed = False
        self.log: list[tuple[Any, ...]] = []
        self.pending_rows: list[tuple[Any, ...]] = []
        self.committed_rows: list[tuple[Any, ...]] = []
        self.created_cursors: list[FakeCursor] = []

    def cursor(self) -> FakeCursor:
        if self.closed:
            raise pycubrid.ProgrammingError("Connection is closed")
        self.log.append(("cursor",))
        cur = FakeCursor(self)
        self.created_cursors.append(cur)
        return cur

    def commit(self) -> None:
        if self.closed:
            raise pycubrid.ProgrammingError("Connection is closed")
        self.log.append(("commit",))
        self.committed_rows.extend(self.pending_rows)
        self.pending_rows.clear()

    def close(self) -> None:
        self.closed = True
        self.log.append(("connection.close",))


def test_batch_example_sends_five_rows_and_commits_once_for_the_batch(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The example inserts all five sample rows through executemany and commits that batch."""
    fake_conn = FakeConnection()
    monkeypatch.setattr(pycubrid, "connect", lambda **kwargs: fake_conn)

    mod = importlib.import_module("examples.05_batch")
    mod.main()

    assert fake_conn.closed is True
    assert len(fake_conn.created_cursors) == 1
    assert fake_conn.created_cursors[0].closed is True

    actions = [entry[0] for entry in fake_conn.log]
    assert actions == [
        "cursor",
        "execute",  # CREATE TABLE
        "commit",
        "executemany",
        "commit",
        "execute",  # SELECT
        "fetchall",
        "cursor.close",
        "connection.close",
    ]

    batch_calls = [entry for entry in fake_conn.log if entry[0] == "executemany"]
    assert len(batch_calls) == 1
    sql, rows = batch_calls[0][1], batch_calls[0][2]
    assert "INSERT INTO example_batch_users" in sql
    assert "(name, age)" in sql
    assert "VALUES (?, ?)" in sql
    assert rows == BATCH_ROWS
    assert fake_conn.committed_rows == BATCH_ROWS
    assert actions.count("commit") == 2

    captured = capsys.readouterr()
    assert "Batch inserted rows: 5" in captured.out
    for name, age in BATCH_ROWS:
        assert str((name, age)) in captured.out


def test_batch_example_closes_cursor_and_connection_when_executemany_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure in executemany still closes the cursor and the connection."""

    class ErrorCursor(FakeCursor):
        def executemany(
            self,
            operation: str,
            seq_of_parameters: Sequence[Sequence[Any]],
        ) -> FakeCursor:
            self.connection.log.append(
                ("executemany", operation.strip(), [tuple(row) for row in seq_of_parameters])
            )
            raise pycubrid.DatabaseError("Simulated database failure")

    class ErrorConnection(FakeConnection):
        def cursor(self) -> FakeCursor:
            if self.closed:
                raise pycubrid.ProgrammingError("Connection is closed")
            self.log.append(("cursor",))
            cur = ErrorCursor(self)
            self.created_cursors.append(cur)
            return cur

    fake_conn = ErrorConnection()
    monkeypatch.setattr(pycubrid, "connect", lambda **kwargs: fake_conn)

    mod = importlib.import_module("examples.05_batch")
    with pytest.raises(pycubrid.DatabaseError, match="Simulated database failure"):
        mod.main()

    assert fake_conn.closed is True
    assert fake_conn.created_cursors[0].closed is True
    assert fake_conn.committed_rows == []
    actions = [entry[0] for entry in fake_conn.log]
    assert "executemany" in actions
    assert actions[-2:] == ["cursor.close", "connection.close"]
