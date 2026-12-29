"""Offline tests for examples/02_crud.py."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any

import pytest

import pycubrid

EXPECTED_STATEMENTS = [
    "CREATE TABLE IF NOT EXISTS example_users",
    "INSERT INTO example_users (name, age) VALUES (?, ?)",
    "SELECT id, name, age FROM example_users ORDER BY id",
    "UPDATE example_users SET age = ? WHERE name = ?",
    "DELETE FROM example_users WHERE name = ?",
]

EXPECTED_PARAMETERS: list[list[Any] | None] = [
    None,
    ["Alice", 30],
    None,
    [31, "Alice"],
    ["Alice"],
]


class FakeCursor:
    """Cursor that keeps one in-memory example_users table and logs every call."""

    def __init__(
        self,
        connection: FakeConnection,
        *,
        fail_on: str | None = None,
    ) -> None:
        self.connection = connection
        self.closed = False
        self.lastrowid: int | None = None
        self.rowcount = -1
        self._fail_on = fail_on
        self._last_result: list[tuple[Any, ...]] = []

    def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | None = None,
    ) -> FakeCursor:
        if self.closed:
            raise pycubrid.ProgrammingError("Cursor is closed")
        sql = " ".join(operation.split())
        self.connection.log.append(("execute", sql, parameters))
        if self._fail_on is not None and sql.startswith(self._fail_on):
            raise pycubrid.DatabaseError(f"simulated failure: {self._fail_on}")

        rows = self.connection.rows
        params = list(parameters) if parameters is not None else []
        if sql.startswith("INSERT"):
            name, age = params
            new_id = len(rows) + 1
            rows.append((new_id, name, age))
            self.lastrowid = new_id
            self.rowcount = 1
        elif sql.startswith("SELECT"):
            self._last_result = list(rows)
        elif sql.startswith("UPDATE"):
            age, name = params
            matched = [i for i, row in enumerate(rows) if row[1] == name]
            for i in matched:
                rows[i] = (rows[i][0], name, age)
            self.rowcount = len(matched)
        elif sql.startswith("DELETE"):
            (name,) = params
            kept = [row for row in rows if row[1] != name]
            self.rowcount = len(rows) - len(kept)
            rows[:] = kept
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
    """Connection that records cursor creation, commits and close() cleanup."""

    def __init__(self, *, fail_on: str | None = None) -> None:
        self.closed = False
        self.log: list[tuple[Any, ...]] = []
        self.rows: list[tuple[Any, ...]] = []
        self.created_cursors: list[FakeCursor] = []
        self._fail_on = fail_on

    def cursor(self) -> FakeCursor:
        if self.closed:
            raise pycubrid.ProgrammingError("Connection is closed")
        self.log.append(("cursor",))
        cur = FakeCursor(self, fail_on=self._fail_on)
        self.created_cursors.append(cur)
        return cur

    def commit(self) -> None:
        if self.closed:
            raise pycubrid.ProgrammingError("Connection is closed")
        self.log.append(("commit",))

    def close(self) -> None:
        self.closed = True
        self.log.append(("connection.close",))


def test_crud_example_runs_statements_in_order_commits_and_closes(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """main() runs CREATE, INSERT, SELECT, UPDATE, DELETE, commits each write and cleans up."""
    for var in ("CUBRID_HOST", "CUBRID_PORT", "CUBRID_DATABASE", "CUBRID_USER", "CUBRID_PASSWORD"):
        monkeypatch.delenv(var, raising=False)

    connect_calls: list[dict[str, Any]] = []
    fake_conn = FakeConnection()

    def fake_connect(**kwargs: Any) -> FakeConnection:
        connect_calls.append(kwargs)
        return fake_conn

    monkeypatch.setattr(pycubrid, "connect", fake_connect)

    mod = importlib.import_module("examples.02_crud")
    mod.main()

    assert connect_calls == [
        {
            "host": "localhost",
            "port": 33000,
            "database": "testdb",
            "user": "dba",
            "password": "",
        }
    ]

    assert [entry[0] for entry in fake_conn.log] == [
        "cursor",
        "execute",  # CREATE TABLE IF NOT EXISTS
        "execute",  # INSERT
        "commit",
        "execute",  # SELECT
        "fetchall",
        "execute",  # UPDATE
        "commit",
        "execute",  # DELETE
        "commit",
        "cursor.close",
        "connection.close",
    ]

    executed = [entry for entry in fake_conn.log if entry[0] == "execute"]
    assert len(executed) == len(EXPECTED_STATEMENTS)
    for (_, sql, parameters), statement, expected_parameters in zip(
        executed, EXPECTED_STATEMENTS, EXPECTED_PARAMETERS
    ):
        assert sql.startswith(statement)
        assert parameters == expected_parameters

    assert len(fake_conn.created_cursors) == 1
    assert fake_conn.created_cursors[0].closed is True
    assert fake_conn.closed is True
    # The example deletes the row it inserted, so the table ends empty.
    assert fake_conn.rows == []

    captured = capsys.readouterr()
    assert captured.out == (
        "Inserted ID: 1\nRows after insert: [(1, 'Alice', 30)]\nUpdated rows: 1\nDeleted rows: 1\n"
    )


@pytest.mark.parametrize(
    ("fail_on", "expected_actions"),
    [
        pytest.param(
            "CREATE TABLE",
            ["cursor", "execute"],
            id="create",
        ),
        pytest.param(
            "INSERT",
            ["cursor", "execute", "execute"],
            id="insert",
        ),
        pytest.param(
            "SELECT",
            ["cursor", "execute", "execute", "commit", "execute"],
            id="select",
        ),
        pytest.param(
            "UPDATE",
            ["cursor", "execute", "execute", "commit", "execute", "fetchall", "execute"],
            id="update",
        ),
        pytest.param(
            "DELETE",
            [
                "cursor",
                "execute",
                "execute",
                "commit",
                "execute",
                "fetchall",
                "execute",
                "commit",
                "execute",
            ],
            id="delete",
        ),
    ],
)
def test_crud_example_closes_cursor_and_connection_when_a_statement_fails(
    monkeypatch: pytest.MonkeyPatch,
    fail_on: str,
    expected_actions: list[str],
) -> None:
    """A failing statement stops the example, skips later commits and still closes both."""
    for var in ("CUBRID_HOST", "CUBRID_PORT", "CUBRID_DATABASE", "CUBRID_USER", "CUBRID_PASSWORD"):
        monkeypatch.delenv(var, raising=False)

    fake_conn = FakeConnection(fail_on=fail_on)
    monkeypatch.setattr(pycubrid, "connect", lambda **kwargs: fake_conn)

    mod = importlib.import_module("examples.02_crud")
    with pytest.raises(pycubrid.DatabaseError, match=f"simulated failure: {fail_on}"):
        mod.main()

    assert [entry[0] for entry in fake_conn.log] == [
        *expected_actions,
        "cursor.close",
        "connection.close",
    ]
    assert len(fake_conn.created_cursors) == 1
    assert fake_conn.created_cursors[0].closed is True
    assert fake_conn.closed is True
