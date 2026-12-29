from __future__ import annotations

import inspect
import logging
import struct
from io import BytesIO
from types import TracebackType
from typing import Any, Literal, Protocol, Self

from .constants import CUBRIDDataType as CCI_U_TYPE
from .exceptions import DataError, InterfaceError, NotSupportedError, OperationalError
from .protocol import (
    LOBNewPacket,
    LOBReadPacket,
    LOBWritePacket,
    _packed_lob_handle_after_write,
)


class _ConnectionLike(Protocol):
    def _ensure_connected(self) -> None: ...

    def _send_and_receive(self, packet: Any) -> Any: ...


_LOGGER = logging.getLogger(__name__)


def _reject_async_connection(connection: _ConnectionLike) -> None:
    """Reject async connections, which ``Lob`` cannot drive.

    ``Lob`` calls ``_send_and_receive`` synchronously. An ``AsyncConnection``
    implements it as a coroutine, so a ``Lob`` bound to one would silently
    produce un-awaited coroutines. Async LOB support is not implemented; fail
    fast with a clear error instead.
    """
    if inspect.iscoroutinefunction(connection._send_and_receive):
        raise NotSupportedError(
            "LOB operations are not supported on async connections; "
            "async LOB support is not implemented"
        )


def _validate_lob_type(lob_type: int) -> None:
    """Reject unsupported LOB type codes consistently across ``Lob`` entry points."""
    if lob_type not in (CCI_U_TYPE.BLOB, CCI_U_TYPE.CLOB):
        raise ValueError("lob_type must be CCI_U_TYPE.BLOB or CCI_U_TYPE.CLOB")


def _require_non_negative_int(value: object, name: str) -> int:
    """Reject non-ints (including bool) and negative values before wire packing."""
    if type(value) is not int:
        raise InterfaceError(f"{name} must be an int, got {type(value).__name__}")
    if value < 0:
        raise InterfaceError(f"{name} must be non-negative, got {value}")
    return value


class Lob:
    """Represents a CUBRID Large Object (BLOB or CLOB).

    Lifecycle: LOB handles are connection/session-scoped. The CUBRID CAS wire
    protocol exposes no release/free opcode, so server-side resources are
    reclaimed only when the owning connection/session closes. :meth:`close`
    (and context-manager use) performs a purely client-side invalidation of
    this Python object; it issues no network request. Operating on a closed
    LOB raises :class:`InterfaceError`.
    """

    def __init__(self, connection: _ConnectionLike, lob_type: int, lob_handle: bytes = b"") -> None:
        """Initialize a LOB object bound to a connection."""
        _reject_async_connection(connection)
        _validate_lob_type(lob_type)
        self._connection = connection
        self._lob_type = lob_type
        self._lob_handle = lob_handle
        self._closed = False
        # Physical session the handle belongs to: a newly written LOB lives in
        # a temporary file of that session only (#839). read()/write() refuse
        # to send it on a later session (#932). A transport without a
        # generation is not fenced here.
        generation = getattr(connection, "_physical_generation", None)
        self._generation: int | None = generation if type(generation) is int else None

    @classmethod
    def create(cls, connection: _ConnectionLike, lob_type: int) -> Lob:
        """Create a new LOB object on the server."""
        _reject_async_connection(connection)
        _validate_lob_type(lob_type)
        connection._ensure_connected()
        packet = LOBNewPacket(lob_type)
        connection._send_and_receive(packet)
        _LOGGER.debug("LOB created: type=%d handle=%d bytes", lob_type, len(packet.lob_handle))
        return cls(connection, lob_type, packet.lob_handle)

    def write(self, data: bytes | bytearray | memoryview, offset: int = 0) -> int:
        """Write bytes to the LOB starting from ``offset``.

        ``data`` must be ``bytes``, ``bytearray`` or ``memoryview``; anything
        else raises ``InterfaceError`` (#898). Empty data returns zero without
        broker I/O after the existing checks and wire argument validation.
        Raises ``OperationalError`` if the server writes fewer bytes than
        requested (e.g. disk full, quota exceeded).
        """
        self._check_open()
        _require_non_negative_int(offset, "offset")
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise InterfaceError(
                f"data must be bytes, bytearray or memoryview, got {type(data).__name__}"
            )
        if type(data) is not bytes:
            # Count bytes, not memoryview items, and copy through the buffer
            # so a subclass __bytes__() is never called.
            data = bytes(memoryview(data))
        self._connection._ensure_connected()
        packet = LOBWritePacket(self._lob_handle, offset, data)
        if len(data) == 0:
            try:
                packet.write(b"\x00" * 4)  # Validate without broker I/O.
            except struct.error as exc:
                # Match Connection's existing request-serialization boundary.
                raise DataError("parameter value too large to serialize into CAS request") from exc
            return 0
        self._send_on_own_session(packet)
        if packet.bytes_written > len(data):
            # CCI rejects this reply without touching the handle's size.
            raise OperationalError(
                f"LOB write truncated: wrote {packet.bytes_written} of {len(data)} bytes"
            )
        # Keep the handle's size field current, as CCI does, so the handle
        # stays correct when it is sent back (for example as a bound value).
        self._lob_handle = _packed_lob_handle_after_write(
            self._lob_handle, offset + packet.bytes_written
        )
        if packet.bytes_written != len(data):
            raise OperationalError(
                f"LOB write truncated: wrote {packet.bytes_written} of {len(data)} bytes"
            )
        _LOGGER.debug("LOB write: offset=%d size=%d", offset, len(data))
        return len(data)

    def read(self, length: int, offset: int = 0) -> bytes:
        """Read up to ``length`` bytes from the LOB starting from ``offset``.

        The CUBRID broker caps a single ``LOB_READ`` response at a fixed size
        (~80 KB), so a naive one-shot request silently returns a short buffer
        for large reads. This loops, advancing the offset by the bytes the
        broker actually returned, until ``length`` bytes are collected or the
        broker signals end-of-LOB by returning zero bytes.
        """
        self._check_open()
        _require_non_negative_int(offset, "offset")
        _require_non_negative_int(length, "length")
        self._connection._ensure_connected()

        result = b""
        buffer: BytesIO | None = None
        remaining = length
        cursor = offset
        while remaining > 0:
            packet = LOBReadPacket(self._lob_handle, cursor, remaining)
            self._send_on_own_session(packet)
            got = len(packet.lob_data)
            if got > remaining:
                raise OperationalError(
                    f"LOB read returned {got} bytes exceeding requested {remaining}"
                )
            if got == 0:
                break  # end of LOB
            if buffer is not None:
                buffer.write(packet.lob_data)
            elif result:
                # Release earlier chunks as the buffer grows. Keep one-response
                # reads on the original bytes fast path without a buffer copy.
                buffer = BytesIO()
                buffer.write(result)
                buffer.write(packet.lob_data)
                result = b""
            else:
                result = packet.lob_data
            remaining -= got
            cursor += got

        if buffer is not None:
            result = buffer.getvalue()
        _LOGGER.debug("LOB read: offset=%d requested=%d got=%d", offset, length, len(result))
        return result

    @property
    def lob_handle(self) -> bytes:
        """Return the raw LOB handle bytes."""
        return self._lob_handle

    @property
    def lob_type(self) -> int:
        """Return the LOB type code."""
        return self._lob_type

    def _check_open(self) -> None:
        """Raise ``InterfaceError`` if this LOB has been closed."""
        if self._closed:
            raise InterfaceError("LOB is closed")

    def _send_on_own_session(self, packet: Any) -> None:
        """Send a LOB request only on the physical session that owns the handle.

        A replaced session (``ping(reconnect=True)``, a failed CHECK_CAS probe)
        knows nothing of the handle, so a stale ``Lob`` raises before any byte
        is sent and is never retried there (#932). The check holds the session
        lock, and ``expected_generation`` fences a replacement during the request.
        """
        generation = self._generation
        if generation is None:
            self._connection._send_and_receive(packet)
            return
        connection: Any = self._connection
        with connection._session_lock:
            if connection._physical_generation != generation:
                raise InterfaceError(
                    "LOB handle belongs to an earlier physical session; "
                    "create or fetch the LOB again on this connection"
                )
            connection._send_and_receive(packet, expected_generation=generation)

    def close(self) -> None:
        """Invalidate this LOB object (client-side only).

        This performs no network I/O: the CUBRID CAS protocol has no LOB-release
        opcode. Server-side LOB resources are connection/session-scoped and are
        reclaimed when the owning connection/session closes. After ``close``,
        :meth:`read`/:meth:`write` raise :class:`InterfaceError`. Idempotent.
        """
        self._closed = True

    def __enter__(self) -> Self:
        """Enter the runtime context and return this LOB."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        """Close the LOB on context-manager exit without suppressing exceptions."""
        self.close()
        return False
