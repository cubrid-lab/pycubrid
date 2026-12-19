"""AsyncConnection.terminate() closes a connection without awaiting (#1395)."""

from __future__ import annotations

import asyncio
import socket
import types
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


def test_terminate_is_not_a_coroutine_function() -> None:
    assert not asyncio.iscoroutinefunction(AsyncConnection.terminate)


def test_terminate_on_a_running_loop(listener: socket.socket) -> None:
    async def scenario() -> None:
        conn, raw, cursor = await _open(listener)
        conn.terminate()
        _assert_retired(conn, cursor)
        await asyncio.sleep(0)  # the transport finishes closing on the loop
        assert raw.fileno() == -1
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
