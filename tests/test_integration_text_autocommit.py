"""Live check that an autocommitted text of several statements is committed."""

from __future__ import annotations

import gc
import uuid
from collections.abc import Iterator
from typing import cast

import pytest

import pycubrid
from tests._parity_helpers import ADAPTERS, ParityAdapter, connect_kwargs

pytestmark = [pytest.mark.integration, pytest.mark.no_escape_pin]

_INSERT = "INSERT INTO {t} VALUES (-1)"
# One FETCH returns these 512 rows. CUBRID 10.2 and 11.0 repeat rows of a text of several
# statements when they need more than one.
_LARGE = "SELECT a.i FROM {t} a, {t} b, {t} c WHERE a.i + b.i + c.i >= 0"
_TEXTS = [
    pytest.param(f"{_INSERT}; SELECT 1", 0, id="insert-select"),
    pytest.param(f"{_INSERT}; {_LARGE}", 0, id="insert-large-select"),
    pytest.param(f"{_INSERT}; EVALUATE 1", 0, id="insert-evaluate"),
    pytest.param(f"{_INSERT}; CALL find_user('dba') ON CLASS db_user", 0, id="insert-call"),
    pytest.param(f"UPDATE {{t}} SET i = i; {_INSERT}; SELECT 1", 0, id="update-insert-select"),
    pytest.param(f"SELECT 1; {_INSERT}", 1, id="select-insert"),
    pytest.param(f"SELECT i FROM {{t}} WHERE i = 99; {_INSERT}; SELECT 1", 0, id="empty-insert"),
    pytest.param(f"{_LARGE}; {_INSERT}", 512, id="large-select-insert"),
]


@pytest.fixture(params=ADAPTERS, ids=[adapter.kind for adapter in ADAPTERS])
def adapter(request: pytest.FixtureRequest) -> ParityAdapter:
    return cast(ParityAdapter, request.param)


@pytest.fixture
def table() -> Iterator[str]:
    name = "pycubrid_%s" % uuid.uuid4().hex[:12]
    with pycubrid.connect(**connect_kwargs(), autocommit=True) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE %s (i INT)" % name)
        try:
            cursor.executemany("INSERT INTO %s VALUES (?)" % name, [(i,) for i in range(8)])
            yield name
        finally:
            cursor.execute("DROP TABLE %s" % name)


def _added(table: str) -> int:
    with pycubrid.connect(**connect_kwargs(), autocommit=True) as observer:
        cursor = observer.cursor()
        cursor.execute("SELECT COUNT(*) FROM %s WHERE i = -1" % table)
        return int((cursor.fetchone() or (0,))[0])


@pytest.mark.asyncio
@pytest.mark.parametrize(("text", "rows"), _TEXTS)
async def test_the_work_of_a_text_is_committed_once_its_rows_are_read(
    adapter: ParityAdapter, table: str, text: str, rows: int
) -> None:
    connection = await adapter.connect()
    try:
        await adapter.set_autocommit(connection, True)
        cursor = adapter.cursor(connection)
        await adapter.execute(cursor, text.format(t=table))
        if rows:
            assert len(await adapter.fetchall(cursor)) == rows
        assert _added(table) == 1  # with the connection still open
    finally:
        await adapter.close_connection(connection)


@pytest.mark.asyncio
@pytest.mark.parametrize("autocommit", [True, False], ids=["autocommit", "manual"])
@pytest.mark.parametrize("close_cursor", [True, False], ids=["cursor", "connection"])
async def test_a_text_whose_rows_nobody_reads_is_committed_by_close(
    adapter: ParityAdapter, table: str, close_cursor: bool, autocommit: bool
) -> None:
    connection = await adapter.connect()
    try:
        await adapter.set_autocommit(connection, autocommit)
        cursor = adapter.cursor(connection)
        await adapter.execute(cursor, f"{_LARGE}; {_INSERT}".format(t=table))
        if close_cursor:
            await adapter.close_cursor(cursor)
            assert _added(table) == int(autocommit)
    finally:
        await adapter.close_connection(connection)
    assert _added(table) == int(autocommit)


@pytest.mark.asyncio
async def test_a_new_select_is_read_to_its_end_while_a_text_waits_for_its_commit(
    adapter: ParityAdapter, table: str
) -> None:
    connection = await adapter.connect()
    try:
        await adapter.set_autocommit(connection, True)
        cursor = adapter.cursor(connection)
        await adapter.execute(cursor, f"SELECT 1; {_INSERT}".format(t=table))
        del cursor  # collected without close(), which commits nothing
        gc.collect()
        assert _added(table) == 0
        reader = adapter.cursor(connection)
        # More rows than one reply holds. This session sees the row of the open text too.
        tables = ", ".join(f"{table} {alias}" for alias in "abcd")
        old_rows = " AND ".join(f"{alias}.i >= 0" for alias in "abcd")
        await adapter.execute(reader, f"SELECT a.i FROM {tables} WHERE {old_rows}")
        assert len(await adapter.fetchall(reader)) == 8**4
        assert _added(table) == 1
    finally:
        await adapter.close_connection(connection)
