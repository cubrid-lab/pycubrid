"""AsyncConnection.terminate() closes a connection without awaiting (#1395)."""

from __future__ import annotations

import asyncio
import gc
import os
import socket
import types
import warnings
from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest

from pycubrid.aio.connection import AsyncConnection, _close_transport_socket


@pytest.fixture
def listener() -> Iterator[socket.socket]:
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen()
    try:
        yield srv
    finally:
        srv.close()


async def _open(srv: socket.socket) -> tuple[AsyncConnection, socket.socket, MagicMock]:
    """An AsyncConnection on a real asyncio transport, marked connected."""
    reader, writer = await asyncio.open_connection(*srv.getsockname())
    conn = AsyncConnection("127.0.0.1", 1, "testdb", "dba", "")
    conn._reader, conn._writer, conn._connected = reader, writer, True
    cursor = MagicMock()
    cursor._query_handle = 7
    conn._cursors.add(cursor)
    conn._schema_results[MagicMock()] = MagicMock()
    raw = writer.transport.get_extra_info("socket")
    return conn, raw, cursor


def _assert_retired(conn: AsyncConnection, cursor: MagicMock) -> None:
    assert conn._connected is False
    assert conn._writer is None
    assert conn._reader is None
    assert cursor._query_handle is None
    assert conn._schema_results == {}


def _assert_not_registered(loop: asyncio.AbstractEventLoop, fd: int) -> None:
    """Check that the loop's selector no longer watches ``fd``.

    Only a selector event loop has one: the proactor loop, the Windows
    default, waits on overlapped I/O instead and has nothing to check.
    """
    selector = getattr(loop, "_selector", None)
    if selector is not None:
        assert fd not in selector.get_map()


def _collect_unfinished_transport() -> None:
    """Collect a transport whose loop never ran the close it scheduled.

    Its socket is already closed, but asyncio still reports the transport as
    unclosed when it is collected. Collect it here, so that the
    ``ResourceWarning`` is not raised during a later test, and check that it
    is the only warning.
    """
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        gc.collect()
    others = [
        str(w.message)
        for w in caught
        if not (issubclass(w.category, ResourceWarning) and "unclosed transport" in str(w.message))
    ]
    assert not others, others


def test_terminate_is_not_a_coroutine_function() -> None:
    assert not asyncio.iscoroutinefunction(AsyncConnection.terminate)


def test_terminate_on_a_running_loop(listener: socket.socket) -> None:
    async def scenario() -> None:
        conn, raw, cursor = await _open(listener)
        conn.terminate()
        _assert_retired(conn, cursor)
        assert raw.fileno() == -1  # closed before terminate() returns
        await asyncio.sleep(0)  # the close abort() scheduled runs on the loop
        conn.terminate()  # a second call is a no-op
        _assert_retired(conn, cursor)

    asyncio.run(scenario())


def test_terminate_after_the_owning_loop_is_closed(listener: socket.socket) -> None:
    loop = asyncio.new_event_loop()
    try:
        conn, raw, cursor = loop.run_until_complete(_open(listener))
    finally:
        loop.close()
    assert raw.fileno() != -1

    conn.terminate()  # no loop to schedule on: the socket is closed directly

    _assert_retired(conn, cursor)
    assert raw.fileno() == -1
    conn.terminate()
    _assert_retired(conn, cursor)
    del conn, cursor
    _collect_unfinished_transport()


def test_terminate_on_a_stopped_loop_that_is_closed_next(listener: socket.socket) -> None:
    # The loop is stopped but open, so abort() can schedule its close but it
    # never runs: loop.close() follows with no further iteration.
    loop = asyncio.new_event_loop()
    try:
        conn, raw, cursor = loop.run_until_complete(_open(listener))
        fd = raw.fileno()

        conn.terminate()

        _assert_retired(conn, cursor)
        assert raw.fileno() == -1
        _assert_not_registered(loop, fd)
    finally:
        loop.close()
    del conn, cursor
    _collect_unfinished_transport()


def test_terminate_on_a_stopped_loop_that_runs_again(listener: socket.socket) -> None:
    loop = asyncio.new_event_loop()
    errors: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _loop, context: errors.append(context))
    try:
        conn, raw, cursor = loop.run_until_complete(_open(listener))
        fd = raw.fileno()

        conn.terminate()
        # The loop is reused: the close it scheduled finds the socket closed
        # and runs without error, and the descriptor is not registered.
        loop.run_until_complete(asyncio.sleep(0))

        _assert_retired(conn, cursor)
        assert raw.fileno() == -1
        _assert_not_registered(loop, fd)
        assert errors == []
    finally:
        loop.close()


def test_terminate_aborts_instead_of_a_graceful_close() -> None:
    # A graceful close would wait for a TLS close_notify from the peer.
    conn = AsyncConnection("127.0.0.1", 1, "testdb", "dba", "")
    writer = MagicMock()
    conn._reader, conn._writer, conn._connected = MagicMock(), writer, True

    conn.terminate()

    writer.transport.abort.assert_called_once_with()
    writer.close.assert_not_called()
    assert conn._writer is None
    assert conn._reader is None


def test_terminate_with_a_transport_that_exposes_no_socket() -> None:
    # Such a transport is only aborted: its loop closes the socket.
    conn = AsyncConnection("127.0.0.1", 1, "testdb", "dba", "")
    writer = MagicMock()
    writer.transport.get_extra_info.return_value = None
    conn._reader, conn._writer, conn._connected = MagicMock(), writer, True

    conn.terminate()

    writer.transport.abort.assert_called_once_with()
    writer.transport.get_extra_info.assert_called_once_with("socket")
    assert conn._connected is False
    assert conn._writer is None


def test_terminate_without_a_session() -> None:
    conn = AsyncConnection("127.0.0.1", 1, "testdb", "dba", "")
    conn.terminate()
    assert conn._connected is False
    assert conn._writer is None


def test_close_transport_socket_unwraps_the_transport_socket() -> None:
    # A TLS transport reports the underlying TCP socket the same way.
    sock = socket.socket()
    transport = MagicMock()
    transport.get_extra_info.return_value = asyncio.trsock.TransportSocket(sock)

    _close_transport_socket(transport)

    transport.get_extra_info.assert_called_once_with("socket")
    assert sock.fileno() == -1


@pytest.mark.parametrize(
    "transport",
    [None, types.SimpleNamespace(get_extra_info=lambda name: None)],
    ids=["no-transport", "no-socket"],
)
def test_close_transport_socket_without_a_socket(transport: Any) -> None:
    _close_transport_socket(transport)


def test_close_transport_socket_suppresses_os_errors() -> None:
    sock = MagicMock(spec=socket.socket)
    sock.close.side_effect = OSError("gone")
    transport: Any = types.SimpleNamespace(get_extra_info=lambda name: sock)

    _close_transport_socket(transport)

    sock.close.assert_called_once_with()


def test_close_transport_socket_releases_the_descriptor_when_close_fails() -> None:
    sock = socket.socket()
    os.close(sock.fileno())  # the close in the helper now fails with EBADF
    transport = MagicMock()
    transport.get_extra_info.return_value = asyncio.trsock.TransportSocket(sock)

    _close_transport_socket(transport)  # logged, not raised

    assert sock.fileno() == -1
