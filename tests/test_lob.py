from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from pycubrid.constants import CUBRIDDataType
from pycubrid.exceptions import InterfaceError, NotSupportedError, OperationalError
from pycubrid.lob import Lob
from pycubrid.protocol import LOBNewPacket, LOBReadPacket, LOBWritePacket


@pytest.fixture
def mock_connection() -> MagicMock:
    connection = MagicMock()
    connection._ensure_connected = MagicMock()

    def send_and_receive(packet: object, **_kwargs: object) -> object:
        if isinstance(packet, LOBWritePacket):
            packet.bytes_written = len(packet.data)
        return packet

    connection._send_and_receive = MagicMock(side_effect=send_and_receive)
    return connection


def test_init_with_explicit_handle_and_properties(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"\x01\x02")
    assert lob.lob_type == CUBRIDDataType.BLOB
    assert lob.lob_handle == b"\x01\x02"


def test_init_raises_for_invalid_lob_type(mock_connection: MagicMock) -> None:
    with pytest.raises(ValueError, match="lob_type"):
        Lob(mock_connection, 999)


@pytest.mark.parametrize("invalid_type", [999, 0, -1, CUBRIDDataType.INT])
def test_create_rejects_invalid_lob_type_before_network(
    mock_connection: MagicMock, invalid_type: int
) -> None:
    with pytest.raises(ValueError, match="lob_type"):
        Lob.create(mock_connection, invalid_type)

    mock_connection._ensure_connected.assert_not_called()
    mock_connection._send_and_receive.assert_not_called()


def test_create_rejects_async_connection_before_lob_type_validation() -> None:
    async def _async_send(packet: object) -> object:
        return packet

    async_connection = MagicMock()
    async_connection._send_and_receive = _async_send
    async_connection._ensure_connected = MagicMock()

    with pytest.raises(NotSupportedError, match="async connections"):
        Lob.create(async_connection, 999)

    async_connection._ensure_connected.assert_not_called()


def test_create_sends_lob_new_and_returns_lob(mock_connection: MagicMock) -> None:
    def send_and_receive(packet: object) -> object:
        if isinstance(packet, LOBNewPacket):
            packet.lob_handle = b"server-handle"
        return packet

    mock_connection._send_and_receive.side_effect = send_and_receive

    lob = Lob.create(mock_connection, CUBRIDDataType.CLOB)

    sent_packet = mock_connection._send_and_receive.call_args.args[0]
    assert isinstance(sent_packet, LOBNewPacket)
    assert sent_packet.lob_type == CUBRIDDataType.CLOB
    assert lob.lob_type == CUBRIDDataType.CLOB
    assert lob.lob_handle == b"server-handle"
    mock_connection._ensure_connected.assert_called_once()


def test_create_propagates_connection_closed_error(mock_connection: MagicMock) -> None:
    mock_connection._ensure_connected.side_effect = InterfaceError("connection is closed")

    with pytest.raises(InterfaceError, match="connection is closed"):
        Lob.create(mock_connection, CUBRIDDataType.BLOB)


def test_create_propagates_server_error(mock_connection: MagicMock) -> None:
    mock_connection._send_and_receive.side_effect = OperationalError("server error")

    with pytest.raises(OperationalError, match="server error"):
        Lob.create(mock_connection, CUBRIDDataType.BLOB)


def test_write_sends_lob_write_packet_and_returns_written_length(
    mock_connection: MagicMock,
) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")

    written = lob.write(b"hello", offset=12)

    sent_packet = mock_connection._send_and_receive.call_args.args[0]
    assert isinstance(sent_packet, LOBWritePacket)
    assert sent_packet.packed_lob_handle == b"lob-handle"
    assert sent_packet.offset == 12
    assert sent_packet.data == b"hello"
    assert written == 5
    mock_connection._ensure_connected.assert_called_once()


def test_write_propagates_connection_closed_error(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    mock_connection._ensure_connected.side_effect = InterfaceError("connection is closed")

    with pytest.raises(InterfaceError, match="connection is closed"):
        lob.write(b"x")


def test_write_raises_on_partial_write(mock_connection: MagicMock) -> None:
    """Server writing fewer bytes than requested raises OperationalError."""
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")

    def partial_write(packet: object) -> object:
        if isinstance(packet, LOBWritePacket):
            packet.bytes_written = 2  # Only 2 of 5 bytes written
        return packet

    mock_connection._send_and_receive.side_effect = partial_write

    with pytest.raises(OperationalError, match="LOB write truncated"):
        lob.write(b"hello")


def test_write_raises_on_zero_bytes_written(mock_connection: MagicMock) -> None:
    """Server writing zero bytes raises OperationalError with count."""
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")

    # Override fixture: don't set bytes_written (stays 0 from __init__)
    mock_connection._send_and_receive.side_effect = lambda packet: packet

    with pytest.raises(OperationalError, match="wrote 0 of 5 bytes"):
        lob.write(b"hello")


def test_read_sends_lob_read_packet_and_returns_data(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.CLOB, b"lob-handle")

    calls: list[int] = []

    def send_and_receive(packet: object) -> object:
        if isinstance(packet, LOBReadPacket):
            # First response returns the data; a subsequent response signals EOF
            # (zero bytes) so the read loop terminates.
            if not calls:
                packet.bytes_read = 4
                packet.lob_data = b"data"
            else:
                packet.bytes_read = 0
                packet.lob_data = b""
            calls.append(1)
        return packet

    mock_connection._send_and_receive.side_effect = send_and_receive

    data = lob.read(10, offset=7)

    first_packet = mock_connection._send_and_receive.call_args_list[0].args[0]
    assert isinstance(first_packet, LOBReadPacket)
    assert first_packet.packed_lob_handle == b"lob-handle"
    assert first_packet.offset == 7
    assert first_packet.length == 10
    assert data == b"data"
    mock_connection._ensure_connected.assert_called_once()


def test_read_returns_empty_bytes_when_server_returns_no_data(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")

    data = lob.read(128)

    assert data == b""


def test_read_loops_over_capped_responses(mock_connection: MagicMock) -> None:
    # Regression guard for #362: the broker caps each LOB_READ response at a
    # fixed size, so read() must issue successive requests (advancing the
    # offset by the bytes returned) until the full length is collected.
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    full = bytes((i * 7) & 0xFF for i in range(250))
    cap = 100
    requests: list[tuple[int, int]] = []

    def send_and_receive(packet: object) -> object:
        if isinstance(packet, LOBReadPacket):
            requests.append((packet.offset, packet.length))
            chunk = full[packet.offset : packet.offset + min(packet.length, cap)]
            packet.bytes_read = len(chunk)
            packet.lob_data = chunk
        return packet

    mock_connection._send_and_receive.side_effect = send_and_receive

    data = lob.read(len(full))

    assert data == full
    # Three round-trips: 100 + 100 + 50 bytes, each advancing the offset.
    assert requests == [(0, 250), (100, 150), (200, 50)]


def test_read_propagates_server_error(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.CLOB, b"lob-handle")
    mock_connection._send_and_receive.side_effect = OperationalError("read failed")

    with pytest.raises(OperationalError, match="read failed"):
        lob.read(3)


@pytest.mark.parametrize("overlong", [False, True])
def test_read_keeps_errors_after_buffering_replies(
    mock_connection: MagicMock, overlong: bool
) -> None:
    """A later broker failure or oversized reply must not return partial data."""
    calls: list[tuple[int, int]] = []
    error = OperationalError("later server error")

    def reply(packet: LOBReadPacket) -> LOBReadPacket:
        calls.append((packet.offset, packet.length))
        if len(calls) == 3:
            if not overlong:
                raise error
            packet.lob_data = b"too long"
        else:
            packet.lob_data = b"abc"
        return packet

    mock_connection._send_and_receive.side_effect = reply
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    message = "exceeding requested" if overlong else "later server error"
    with pytest.raises(OperationalError, match=message) as raised:
        lob.read(9)
    if not overlong:
        assert raised.value is error
    assert calls == [(0, 9), (3, 6), (6, 3)]


def test_read_raises_when_server_returns_more_than_requested(
    mock_connection: MagicMock,
) -> None:
    """Overlong server response is a protocol violation -> OperationalError."""
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")

    def send_and_receive(packet: object) -> object:
        if isinstance(packet, LOBReadPacket):
            packet.bytes_read = 6
            packet.lob_data = b"toolong"[:6] + b"X"  # 7 bytes for a 5-byte request
        return packet

    mock_connection._send_and_receive.side_effect = send_and_receive

    with pytest.raises(OperationalError, match="exceeding requested 5"):
        lob.read(5)


@pytest.mark.parametrize("offset", [-1, -100])
def test_read_rejects_negative_offset(mock_connection: MagicMock, offset: int) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    with pytest.raises(InterfaceError, match="offset must be non-negative"):
        lob.read(10, offset=offset)
    mock_connection._send_and_receive.assert_not_called()


def test_read_rejects_negative_length(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    with pytest.raises(InterfaceError, match="length must be non-negative"):
        lob.read(-1)
    mock_connection._send_and_receive.assert_not_called()


def test_write_rejects_negative_offset(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    with pytest.raises(InterfaceError, match="offset must be non-negative"):
        lob.write(b"x", offset=-1)
    mock_connection._send_and_receive.assert_not_called()


def test_close_is_idempotent_and_network_free(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    lob.close()
    lob.close()  # idempotent, no error
    mock_connection._send_and_receive.assert_not_called()


def test_read_after_close_raises(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    lob.close()
    with pytest.raises(InterfaceError, match="LOB is closed"):
        lob.read(10)
    mock_connection._send_and_receive.assert_not_called()


def test_write_after_close_raises(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    lob.close()
    with pytest.raises(InterfaceError, match="LOB is closed"):
        lob.write(b"data")
    mock_connection._send_and_receive.assert_not_called()


def test_properties_remain_readable_after_close(mock_connection: MagicMock) -> None:
    lob = Lob(mock_connection, CUBRIDDataType.CLOB, b"lob-handle")
    lob.close()
    assert lob.lob_type == CUBRIDDataType.CLOB
    assert lob.lob_handle == b"lob-handle"


def test_context_manager_closes_on_exit(mock_connection: MagicMock) -> None:
    with Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle") as lob:
        assert lob.lob_handle == b"lob-handle"
    with pytest.raises(InterfaceError, match="LOB is closed"):
        lob.read(10)


def test_context_manager_does_not_suppress_exceptions(mock_connection: MagicMock) -> None:
    with pytest.raises(ValueError, match="boom"):
        with Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle") as lob:
            assert lob is not None
            raise ValueError("boom")


class _AsyncConnectionStub:
    """Stub with an async ``_send_and_receive`` to emulate ``AsyncConnection``.

    Tracks calls so tests can assert no packet is sent before the guard fires.
    """

    def __init__(self) -> None:
        self.ensure_connected_calls = 0
        self.send_calls = 0

    def _ensure_connected(self) -> None:
        self.ensure_connected_calls += 1

    async def _send_and_receive(self, packet: object) -> object:
        self.send_calls += 1
        return packet


def test_init_rejects_async_connection() -> None:
    conn = _AsyncConnectionStub()
    with pytest.raises(NotSupportedError, match="not supported on async connections"):
        Lob(conn, CUBRIDDataType.BLOB, b"lob-handle")
    assert conn.send_calls == 0


def test_create_rejects_async_connection_before_sending() -> None:
    conn = _AsyncConnectionStub()
    with pytest.raises(NotSupportedError, match="not supported on async connections"):
        Lob.create(conn, CUBRIDDataType.CLOB)
    # Guard must fire before any connection interaction (no un-awaited coroutine).
    assert conn.ensure_connected_calls == 0
    assert conn.send_calls == 0


# -- physical-session ownership (#932) -----------------------------------------


def test_init_ignores_a_non_int_physical_generation(mock_connection: MagicMock) -> None:
    # A MagicMock attribute (or any non-int) is not a session generation.
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    assert lob._generation is None
    lob.read(1)
    assert mock_connection._send_and_receive.call_args.kwargs == {}


@pytest.mark.parametrize("operation", ["read", "write"])
def test_stale_generation_raises_before_sending(mock_connection: MagicMock, operation: str) -> None:
    mock_connection._physical_generation = 4
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, b"lob-handle")
    mock_connection._physical_generation = 5  # ping(reconnect=True) or a failed probe

    with pytest.raises(InterfaceError, match="earlier physical session; create or fetch"):
        if operation == "read":
            lob.read(5)
        else:
            lob.write(b"hello")

    mock_connection._send_and_receive.assert_not_called()
    assert lob._generation == 4  # no adoption of the new session


def test_current_generation_sends_with_expected_generation(mock_connection: MagicMock) -> None:
    mock_connection._physical_generation = 4
    handle = b"\x00\x00\x00\x21" + b"\x00" * 8 + b"\x00\x00\x00\x02a\x00"
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, handle)

    written = lob.write(b"hello")
    assert written == 5
    assert mock_connection._send_and_receive.call_args.kwargs == {"expected_generation": 4}
    data = lob.read(5)
    assert data == b""
    assert mock_connection._send_and_receive.call_args.kwargs == {"expected_generation": 4}
    mock_connection._session_lock.__enter__.assert_called()


def test_current_generation_keeps_partial_write_handling(mock_connection: MagicMock) -> None:
    mock_connection._physical_generation = 4
    handle = b"\x00\x00\x00\x21" + b"\x00" * 8 + b"\x00\x00\x00\x02a\x00"

    def short_write(packet: object, **_kwargs: object) -> object:
        if isinstance(packet, LOBWritePacket):
            packet.bytes_written = 2
        return packet

    mock_connection._send_and_receive.side_effect = short_write
    lob = Lob(mock_connection, CUBRIDDataType.BLOB, handle)

    with pytest.raises(OperationalError, match="wrote 2 of 5"):
        lob.write(b"hello")
    assert lob.lob_handle[4:12] == b"\x00" * 7 + b"\x02"
