"""Offline fetchall page assembly: correctness always, timings only with --benchmark-enable.

Pages contain already-decoded rows, so neither wire parsing nor fixture construction is
timed. The async fake broker never suspends; driving its coroutine directly excludes
event-loop startup/scheduling while exercising the real AsyncCursor.fetchall path.
"""

from __future__ import annotations

import sys
import tracemalloc
from typing import Any
from unittest.mock import MagicMock

import pytest

from pycubrid.aio.cursor import AsyncCursor
from pycubrid.cursor import Cursor
from pycubrid.protocol import FetchPacket


class _Broker:
    def __init__(self, pages: list[list[tuple[Any, ...]]]) -> None:
        self.pages: dict[int, list[tuple[Any, ...]]] = {}
        self.positions: list[int] = []
        offset = len(pages[0])
        for page in pages[1:]:
            self.pages[offset] = page
            offset += len(page)

    def reply(self, packet: FetchPacket, **kwargs: Any) -> FetchPacket:
        self.positions.append(packet.current_tuple_count)
        packet.rows = self.pages[packet.current_tuple_count]
        return packet

    async def async_reply(self, packet: FetchPacket, **kwargs: Any) -> FetchPacket:
        return self.reply(packet, **kwargs)


def _prepare(
    asynchronous: bool, pages: list[list[tuple[Any, ...]]], consumed: int
) -> tuple[Cursor | AsyncCursor, _Broker]:
    broker = _Broker(pages)
    connection = MagicMock()
    connection._timing = None
    connection._fetch_size = max(1, len(pages[0]))
    connection._decode_collections = False
    connection._json_deserializer = None
    connection._send_and_receive = broker.async_reply if asynchronous else broker.reply
    cursor = AsyncCursor(connection) if asynchronous else Cursor(connection)
    cursor._description = ()
    cursor._query_handle = 1
    cursor._rows = pages[0]
    cursor._row_index = consumed
    cursor._fetched_count = len(pages[0])
    cursor._total_tuple_count = sum(map(len, pages))
    return cursor, broker


def _fetchall(cursor: Cursor | AsyncCursor) -> list[tuple[Any, ...]]:
    if isinstance(cursor, Cursor):
        return cursor.fetchall()
    operation = cursor.fetchall()
    try:
        operation.send(None)
    except StopIteration as done:
        return done.value
    finally:
        operation.close()
    raise AssertionError("the pre-decoded fake broker must not suspend")


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("page_size", "page_count", "consumed"),
    [(0, 1, 0), (100_000, 1, 0), (25_000, 4, 0), (25_000, 4, 5_000)],
    ids=["empty", "single", "multiple", "partial-first"],
)
def test_fetchall_assembly(
    benchmark: Any,
    request: pytest.FixtureRequest,
    asynchronous: bool,
    page_size: int,
    page_count: int,
    consumed: int,
) -> None:
    pages = [
        [(i, f"row-{i}") for i in range(start, start + page_size)]
        for start in range(0, page_size * page_count, page_size or 1)
    ] or [[]]
    expected = [row for page in pages for row in page][consumed:]
    cursor, broker = _prepare(asynchronous, pages, consumed)
    rows = _fetchall(cursor)
    assert rows == expected
    assert all(rows is not page for page in pages)
    assert broker.positions == [page_size * i for i in range(1, page_count)]
    assert cursor._rows == [] and cursor._row_index == 0
    empty = _fetchall(cursor)
    assert empty == [] and empty is not rows and _fetchall(cursor) is not empty
    assert broker.positions == [page_size * i for i in range(1, page_count)]

    if not (
        request.config.getoption("benchmark_enable") or request.config.getoption("benchmark_only")
    ):
        return

    cursor, _ = _prepare(asynchronous, pages, consumed)
    tracemalloc.start()
    try:
        assert _fetchall(cursor) == expected
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    benchmark.extra_info.update(
        python=sys.version.split()[0],
        page_size=page_size,
        page_count=page_count,
        rows=len(expected),
        consumed=consumed,
        peak_alloc_bytes=peak,
    )

    def setup() -> tuple[tuple[Cursor | AsyncCursor], dict[str, Any]]:
        cursor, _ = _prepare(asynchronous, pages, consumed)
        return (cursor,), {}

    result = benchmark.pedantic(_fetchall, setup=setup, rounds=50, warmup_rounds=5)
    assert result == expected
