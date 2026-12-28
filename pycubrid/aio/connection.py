"""Async connection implementation for pycubrid."""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl as ssl_module
import struct
import time
from typing import Any, Self

from pycubrid._connection_common import (
    ESCAPE_PROBE_FAILED,
    ESCAPE_PROBE_ROLLBACK_FAILED,
    ESCAPE_PROBE_SQL,
    ConnectionCommonMixin,
    no_backslash_escapes_from_probe,
    resolve_ssl_context,
    warn_unknown_connection_options,
    _check_prepared_batch_statement,
    _check_prepared_lobs,
    _note_context_rollback_failure,
)
from pycubrid.constants import CCIDbParam, DataSize
from pycubrid.exceptions import (
    DatabaseError,
    DataError,
    Error,
    InterfaceError,
    NotSupportedError,
    OperationalError,
)
from pycubrid.protocol import (
    BatchExecutePacket,
    CheckCasPacket,
    ClientInfoExchangePacket,
    CloseDatabasePacket,
    CloseQueryPacket,
    CommitPacket,
    ExecuteArrayPacket,
    FetchPacket,
    GetEngineVersionPacket,
    GetSchemaPacket,
    OpenDatabasePacket,
    PrepareAndExecutePacket,
    PreparePacket,
    RollbackPacket,
    SetDbParameterPacket,
    _PreparedBinding,
)

_LOGGER = logging.getLogger(__name__)


class AsyncConnection(ConnectionCommonMixin):
    """Async connection to a CUBRID broker via the CAS protocol.

    Mirrors the sync :class:`pycubrid.Connection` surface using
    :mod:`asyncio` streams. Supports the same ``ssl`` parameter
    (``None`` / ``False`` / ``True`` / :class:`ssl.SSLContext`) and the
    same STARTTLS-style upgrade flow as the sync driver — plaintext
    ``CUBRS`` handshake, optional port redirect, then
    :meth:`asyncio.AbstractEventLoop.start_tls` before ``OPEN_DATABASE``.

    Differences vs sync :class:`pycubrid.Connection`:

    - ``create_lob()`` raises :class:`~pycubrid.exceptions.NotSupportedError`;
      async LOB support is not implemented.
    - Autocommit changes go through :meth:`set_autocommit` (coroutine)
      rather than a property setter.
    - :meth:`ping` (added in 1.3.2) performs native ``CHECK_CAS`` and
      accepts ``reconnect=True/False`` to recover from a confirmed
      CAS/transport failure. OUT_TRAN alone never reconnects.
    """

    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
        ssl: bool | ssl_module.SSLContext | None = None,
        fetch_size: int = 100,
        *,
        autocommit: bool = False,
        **kwargs: Any,
    ) -> None:
        # Report typo'd/unsupported options before any socket work, so a
        # mis-spelled option is surfaced even when the connection then fails.
        warn_unknown_connection_options(kwargs)
        self._ssl_context = resolve_ssl_context(ssl)
        self._init_common_state(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password,
            fetch_size=fetch_size,
            connect_timeout=kwargs.get("connect_timeout"),
            read_timeout=kwargs.get("read_timeout"),
            decode_collections=kwargs.get("decode_collections", False),
            json_deserializer=kwargs.get("json_deserializer"),
            no_backslash_escapes=kwargs.get("no_backslash_escapes", None),
            enable_timing=kwargs.get("enable_timing"),
            charset=kwargs.get("charset", "utf-8"),
        )
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        # Whether the current request's reply was read in full (#556): an
        # exception after that comes from parsing, not from the transport.
        self._reply_complete = False
        self._lock = asyncio.Lock()
        # Applied in connect() (can't await a live SET_DB_PARAMETER round-trip
        # here — __init__ isn't a coroutine). See connect() below.
        self._pending_autocommit = autocommit
        # Setup readiness gate (issue #264): serialize first-time setup
        # (connect -> negotiate escapes -> apply autocommit) against public
        # operations without holding the non-reentrant _lock across the
        # cursor-based negotiation probe. Public _send_and_receive waits on
        # _setup_done; the task performing setup bypasses the wait so its own
        # probe query does not deadlock.
        self._setup_lock = asyncio.Lock()
        self._setup_done = asyncio.Event()
        self._setup_done.set()
        self._setup_owner: asyncio.Task[Any] | None = None
        self._setup_error: BaseException | None = None

    async def connect(self) -> None:
        """Establish a TCP CAS session with broker handshake and open database.

        Runs :meth:`_do_connect_handshake` under the connection's
        :class:`asyncio.Lock` so concurrent ``await conn.connect()`` calls
        do not race. The handshake itself is bounded by ``read_timeout``
        (passed to :func:`asyncio.wait_for`); a timeout surfaces as
        :class:`OperationalError`. ``wait_for`` rather than
        :func:`asyncio.timeout` keeps that classification on Python
        3.11.0-3.11.2 when the calling task was cancelled earlier
        (python/cpython#102780).

        See :class:`AsyncConnection` for the ``ssl`` parameter semantics.
        """
        async with self._setup_lock:
            did_connect = False
            previous_generation = self._physical_generation
            try:
                # Read the connecting edge and run the handshake under _lock so
                # two concurrent connect() calls can't both see "not connected"
                # and both drive setup (PR #226 review).
                async with self._lock:
                    if self._connected:
                        return  # Healthy no-op must not close the setup gate.
                    did_connect = True
                    self._setup_owner = asyncio.current_task()
                    self._setup_error = None
                    self._setup_done.clear()
                    await self._connect_locked()

                # Match the sync driver's setup order exactly: negotiate the
                # backslash-escape mode BEFORE applying pending autocommit.
                # The probe is a read-only SELECT issued via a cursor; it runs
                # without holding _lock (the cursor acquires it) but is fenced
                # from other tasks by the setup gate. Auto-detection is
                # repeated for every new physical session (#471).
                if did_connect and self._no_backslash_escapes is None:
                    await self._negotiate_backslash_escapes()

                # Finish session settings before releasing the setup gate.
                # The escape probe ends with a ROLLBACK, so this session may be
                # OUT_TRAN and its CAS already recycled: verify it once before
                # sending a setting. A replacement is configured by
                # _reconnect_after_failed_probe_locked itself.
                async with self._lock:
                    sends_setting = self._pending_autocommit or (
                        bool(previous_generation) and self._autocommit_explicitly_set
                    )
                    configured_by_recovery = (
                        self._physical_generation != previous_generation
                        and self._configured_generation == self._physical_generation
                    )
                    if configured_by_recovery:
                        pass  # a recovery nested in the escape probe configured it
                    elif sends_setting and await self._check_reconnect_locked():
                        pass
                    elif self._pending_autocommit:
                        await self._apply_pending_autocommit_locked()
                    elif previous_generation:
                        await self._restore_session_state_locked()
                    self._configured_generation = self._physical_generation
            except BaseException as exc:
                if did_connect:
                    self._setup_error = exc
                    # A failed/cancelled probe leaves the new session unsafe.
                    try:
                        self._drop_connection()
                    except BaseException:
                        _LOGGER.warning(
                            "Failed to discard connection after escape-mode probe", exc_info=True
                        )
                    finally:
                        self._connected = False
                        self._invalidate_query_handles()
                raise
            finally:
                if did_connect:
                    self._setup_owner = None
                    self._setup_done.set()

    async def _negotiate_backslash_escapes(self) -> None:
        """Async counterpart of
        :meth:`pycubrid.connection.Connection._negotiate_backslash_escapes`.

        Probes the live server with ``SELECT CHAR_LENGTH('\\')`` and pins
        ``self._no_backslash_escapes`` to ``True`` (literal mode, the CUBRID
        default) or ``False`` (backslash-escape processing on). A detection
        failure raises :class:`OperationalError` rather than guessing, since
        a wrong mode silently corrupts string escaping.
        """
        if self._no_backslash_escapes is not None:
            return
        # The probe SELECT runs in the default manual-commit mode, which opens
        # a driver-owned transaction before the constructor's autocommit
        # setting is applied. Roll it back on *every* exit path (success,
        # unexpected result, or probe error) so a freshly opened connection is
        # handed back with clean transaction state. Safe during setup: this
        # task owns the setup gate, so rollback() bypasses
        # _wait_for_setup_if_needed(). Passing no_backslash_escapes explicitly
        # skips the probe entirely (early return above) and opens no tx.
        try:
            try:
                cursor = self.cursor()
                cursor._timing = None  # a driver probe, not an application execute (#899)
                try:
                    await cursor.execute(ESCAPE_PROBE_SQL)
                    row = await cursor.fetchone()
                finally:
                    await cursor.close()
            except Exception as exc:  # noqa: BLE001 — re-raised as OperationalError
                raise OperationalError(ESCAPE_PROBE_FAILED) from exc
            self._no_backslash_escapes = no_backslash_escapes_from_probe(row[0] if row else None)
        except BaseException:
            probe_failed = True
            raise
        else:
            probe_failed = False
        finally:
            try:
                await self.rollback()
            except Exception as rollback_exc:  # noqa: BLE001
                # Rolling back the probe transaction failed, so it may still be
                # open and the connection is in an unknown transaction state.
                # Close it so it can never be handed back to a pool, then surface
                # the failure — unless a probe error is already propagating, in
                # which case that original error is preserved.
                try:
                    await self.close()
                except Exception:  # nosec B110 — best-effort close after rollback failure
                    pass
                if not probe_failed:
                    raise OperationalError(ESCAPE_PROBE_ROLLBACK_FAILED) from rollback_exc

    async def _connect_locked(self) -> None:
        if self._connected:
            return

        if not self._no_backslash_escapes_explicit:
            self._no_backslash_escapes = None

        self._last_insert_id = None
        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()
        hs_writer: asyncio.StreamWriter | None = None
        try:
            hs_reader, hs_writer = await self._open_connection(self._host, self._port)

            # wait_for, not asyncio.timeout(): see _send_and_receive_locked.
            coro = self._do_connect_handshake(hs_reader, hs_writer)
            if self._read_timeout is not None:
                await asyncio.wait_for(coro, timeout=self._read_timeout)
            else:
                await coro
            hs_writer = None  # ownership transferred to self or closed

            self._connected = True
            self._mark_cas_reply_verified()
            self._physical_generation += 1
            # Lost with the previous session: rollback() must not drop this one for it.
            self._text_uncommitted = False
        except TimeoutError as exc:
            raise OperationalError("read timeout during connect handshake") from exc
        except (OSError, ValueError, struct.error, IndexError, UnicodeDecodeError) as exc:
            raise OperationalError("failed to connect to CUBRID broker") from exc
        finally:
            if hs_writer is not None and hs_writer is not self._writer:
                try:
                    hs_writer.close()
                    await self._writer_wait_closed(hs_writer)
                except OSError:
                    pass
            if not self._connected:
                await self._close_streams()
            if _timing is not None:
                _timing.record_connect(time.perf_counter_ns() - _start)

    async def _apply_pending_autocommit_locked(self) -> None:
        """Apply the constructor's ``autocommit=True`` the first time
        ``connect()`` succeeds.  Must be called while ``self._lock`` is held,
        in the same hold that performed the connect.  Uses
        ``_send_and_receive_locked`` directly (like
        ``_restore_session_state_locked``) rather than the public
        ``set_autocommit`` — the latter would re-acquire ``self._lock`` and
        deadlock, and releasing the lock first would let a query on another
        task interleave before the SET_DB_PARAMETER round-trip completes
        (torn autocommit state).

        This bootstraps the explicit-autocommit state (``_autocommit`` +
        ``_autocommit_explicitly_set``). The public ``connect()`` setup path
        also runs during ping recovery, and uses this pending value before
        normal reconnect restore when an initial application failed.

        ``self._pending_autocommit`` is cleared only on success, so a
        transient failure leaves it set for the next ``connect()`` attempt to
        retry, and — once cleared — a later reconnect will never re-apply the
        constructor's original intent over an explicit ``set_autocommit(False)``
        the caller made in between.
        """
        try:
            await self._send_and_receive_locked(
                SetDbParameterPacket(parameter=CCIDbParam.AUTO_COMMIT, value=1),
                allow_reconnect=False,
            )
            await self._send_and_receive_locked(CommitPacket(), allow_reconnect=False)
        except Exception as exc:
            await self._retire_session_locked()
            raise OperationalError("failed to apply autocommit after connect") from exc
        self._autocommit = True
        self._autocommit_explicitly_set = True
        self._pending_autocommit = False

    async def _do_connect_handshake(
        self,
        hs_reader: asyncio.StreamReader,
        hs_writer: asyncio.StreamWriter,
    ) -> None:
        """Run broker handshake, optional redirect, TLS upgrade, and OPEN_DB exchange.

        Three-step STARTTLS-style flow, matching CUBRID JDBC's
        ``BrokerHandler.connectBroker``:

        1. **Plaintext handshake** — write the 10-byte
           :class:`ClientInfoExchangePacket` with magic ``"CUBRS"`` (TLS
           requested) or ``"CUBRK"`` (plaintext), then read the 4-byte
           broker status. ``< 0`` raises :class:`OperationalError`
           immediately; ``> 0`` closes the handshake stream and reopens
           on the redirected CAS worker port **without** repeating the
           handshake.
        2. **Optional TLS upgrade** — when ``ssl`` was supplied, hand off
           to :meth:`_upgrade_to_tls`, which calls
           :meth:`asyncio.AbstractEventLoop.start_tls` with
           ``ssl_handshake_timeout = read_timeout or 10.0`` so a stalled
           handshake cannot block the event loop indefinitely.
        3. **OPEN_DATABASE** — send :class:`OpenDatabasePacket` over the
           (now possibly TLS-wrapped) stream and parse the session
           response (``cas_info``, ``response_code``, ``broker_info``,
           ``session_id``).
        """
        use_ssl = self._ssl_context is not None
        client_info_packet = ClientInfoExchangePacket(use_ssl=use_ssl)
        hs_writer.write(client_info_packet.write())
        await hs_writer.drain()
        handshake_response = await self._recv_exact(hs_reader, DataSize.INT)
        client_info_packet.parse(handshake_response)

        if client_info_packet.new_connection_port < 0:
            raise OperationalError(
                f"CUBRID broker rejected handshake with status "
                f"{client_info_packet.new_connection_port} (ssl={use_ssl})"
            )
        # asyncio would raise a raw OverflowError for a port above 65535.
        if client_info_packet.new_connection_port > 65535:
            raise OperationalError(
                f"CUBRID broker redirected to invalid port {client_info_packet.new_connection_port}"
            )

        if client_info_packet.new_connection_port > 0:
            hs_writer.close()
            await self._writer_wait_closed(hs_writer)
            # See sync connect(): CUBRID redirects the client to a fresh
            # CAS worker port without expecting a second handshake.
            self._reader, self._writer = await self._open_connection(
                self._host, client_info_packet.new_connection_port
            )
        else:
            self._reader = hs_reader
            self._writer = hs_writer

        if use_ssl:
            await self._upgrade_to_tls()

        open_db_packet = OpenDatabasePacket(
            database=self._database,
            user=self._user,
            password=self._password,
            encoding=self._encoding,
        )
        if self._writer is None:
            raise InterfaceError("Connection not established: writer is None")
        self._writer.write(open_db_packet.write())
        await self._writer.drain()
        data_length_bytes = await self._recv_exact(self._reader, DataSize.DATA_LENGTH)
        data_length = struct.unpack(">i", data_length_bytes)[0]
        self._validate_data_length(data_length)
        response_body = await self._recv_exact(self._reader, data_length + DataSize.CAS_INFO)
        open_db_packet.parse(response_body)

        self._record_reply_cas_info(open_db_packet.cas_info)
        self._protocol_version = open_db_packet.broker_info["protocol_version"]
        self._statement_pooling = open_db_packet.broker_info.get("statement_pooling")
        self._broker_db_type = open_db_packet.broker_info.get("db_type")

    async def _upgrade_to_tls(self) -> None:
        """Upgrade the active stream from plaintext to TLS via ``loop.start_tls``.

        The new SSL transport is rebound onto the existing ``StreamReader``/
        ``StreamWriter`` via their private ``_transport`` attribute because
        the public alternatives (``StreamReader.set_transport`` + rebuilt
        ``StreamWriter``) desynchronise the shared ``StreamReaderProtocol``
        state and break subsequent reads after the upgrade. In the referenced
        CPython implementations, the high-level ``StreamWriter.start_tls``
        updates the writer and ``StreamReaderProtocol`` state, but does not
        rebind ``StreamReader._transport``. The protocol update uses
        ``_replace_writer`` in CPython 3.11/3.12 and ``_replace_transport`` in
        CPython 3.13. This driver therefore retains its manual reader/writer
        rebind instead of delegating to the high-level method.

        ``ssl_handshake_timeout`` is passed explicitly so a stalled
        handshake cannot block the event loop indefinitely, and the
        pre-TLS transport is ``abort()``ed on any failure so the next
        reconnect starts cleanly instead of leaking a half-upgraded SSL
        transport. The ``abort()`` + ``connection_lost(None)`` cleanup is
        kept too: the high-level ``StreamWriter.start_tls`` does not implement
        this driver's #513 workaround for the SSLProtocol that stops
        forwarding ``connection_lost`` mid-handshake.
        """
        ssl_context = self._ssl_context
        if ssl_context is None:
            raise InterfaceError("SSL context not configured")
        if self._writer is None:
            raise InterfaceError("Connection not established: writer is None")
        if self._reader is None:
            raise InterfaceError("Connection not established: reader is None")

        loop = asyncio.get_running_loop()
        old_transport = self._writer.transport
        protocol = old_transport.get_protocol()
        handshake_timeout = float(self._read_timeout) if self._read_timeout is not None else 10.0

        try:
            new_transport = await loop.start_tls(
                old_transport,
                protocol,
                ssl_context,
                server_hostname=self._host,
                ssl_handshake_timeout=handshake_timeout,
            )
        except BaseException:
            old_transport.abort()
            # start_tls() moved the transport onto an SSLProtocol, which does
            # not forward connection_lost to the stream protocol while still in
            # DO_HANDSHAKE (peer reset, ssl_handshake_timeout, or cancellation
            # by read_timeout). Its close future would then never resolve and
            # the cleanup's StreamWriter.wait_closed() would hang forever
            # (#513). abort() already released the socket; deliver the missing
            # notification (a no-op if asyncio delivers it too).
            protocol.connection_lost(None)
            raise

        if new_transport is None:
            old_transport.abort()
            protocol.connection_lost(None)  # see the except branch above (#513)
            raise OperationalError("TLS upgrade returned no transport")
        self._writer._transport = new_transport  # type: ignore[attr-defined]
        self._reader._transport = new_transport  # type: ignore[attr-defined]
        # The stream protocol was built for the plaintext transport and still
        # has _over_ssl = False, so its eof_received() returns True and
        # SSLProtocol logs "returning true from eof_received() has no effect
        # when using ssl" on every TLS peer close (#514). The high-level
        # StreamWriter.start_tls would set this via _replace_writer (3.11/3.12)
        # or _replace_transport (3.13); because this driver uses the low-level
        # loop.start_tls directly, it must record the upgrade manually.
        setattr(protocol, "_over_ssl", True)

    async def close(self) -> None:
        """Close the connection and all tracked cursors."""
        if not self._connected:
            return

        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()

        # Closing never reconnects: a CAS that already went away needs no
        # CLOSE_REQ or CLOSE_DATABASE, and failures here are best effort.
        self._implicit_reconnect_suspended += 1
        commit_error: Exception | None = None
        try:
            if self._text_uncommitted:
                await self._wait_for_setup_if_needed()
                async with self._lock:
                    try:
                        await self._commit_text_locked(closing=True)
                    except Exception as exc:  # raised below, once the socket is closed
                        commit_error = exc
            for cursor in list(self._cursors):
                try:
                    await cursor.close()
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    _LOGGER.debug(
                        "Suppressed error while closing cursor during shutdown", exc_info=True
                    )
                finally:
                    self._cursors.discard(cursor)

            await self._wait_for_setup_if_needed()
            async with self._lock:
                try:
                    if self._connected:
                        await self._close_schema_results_locked()
                        await self._send_and_receive_locked(
                            CloseDatabasePacket(), allow_reconnect=False
                        )
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    _LOGGER.debug(
                        "Suppressed error sending CloseDatabasePacket during shutdown",
                        exc_info=True,
                    )
                finally:
                    await self._close_streams()
                    self._connected = False
                    if _timing is not None:
                        _timing.record_close(time.perf_counter_ns() - _start)
        finally:
            self._implicit_reconnect_suspended -= 1
        if commit_error is not None:
            raise commit_error

    def terminate(self) -> None:
        """Close the connection immediately, without awaiting anything (#1395).

        For cleanup code that cannot await :meth:`close`, such as garbage
        collection after the event loop that owns the connection has stopped.
        ``CLOSE_DATABASE`` is not sent: the server releases the session's
        handles when the session ends. The connection is marked disconnected
        and its cursor and schema result handles are invalidated, as after a
        connection failure; :meth:`connect` can open a new session afterwards.

        The transport is aborted, as asyncio's ``Transport.abort()`` does:
        unsent data is discarded and no TLS ``close_notify`` is exchanged, so
        an unresponsive peer cannot delay it. With asyncio's own event loops,
        whose TCP and TLS transports expose their socket, the socket is closed
        before ``terminate()`` returns, whether the owning loop is running,
        stopped or closed. An error from that close is not raised: the
        descriptor is released even then. If that loop never runs again,
        asyncio still reports the transport object as unclosed (a
        ``ResourceWarning``) when it is collected; the socket itself is
        closed. A transport that exposes no socket, as one of another event
        loop implementation may not, is only aborted: its socket closes when
        its loop runs the close, and may stay open if the loop is closed first.
        It can be called more than once, and does not raise for a closed or
        half-closed transport.
        It is not a graceful shutdown (use :meth:`close`) and must not race
        with an operation running on the same connection.
        """
        writer, self._writer, self._reader = self._writer, None, None
        self._connected = False
        self._invalidate_query_handles()
        self._close_streams_sync()  # clears the session state; streams are detached
        if writer is None:
            return
        transport = writer.transport
        try:
            transport.abort()
        except RuntimeError:
            pass  # the owning loop is closed and cannot schedule the close
        # abort() removes the socket from the loop's selector at once, but
        # closes it only on a later iteration of the owning loop, which may
        # never come: the loop can be stopped and then closed. Release the
        # socket now; the scheduled close finds it already closed.
        _close_transport_socket(transport)

    async def commit(self) -> None:
        """Commit the current transaction."""
        await self._wait_for_setup_if_needed()
        async with self._lock:
            self._ensure_connected()
            await self._end_transaction_or_drop_locked(CommitPacket())

    async def rollback(self) -> None:
        """Roll back the current transaction."""
        try:
            await self._wait_for_setup_if_needed()
            async with self._lock:
                self._ensure_connected()
                await self._end_transaction_or_drop_locked(RollbackPacket())
        except BaseException:
            # Interrupted before it was sent: close() must not commit the work.
            self._text_uncommitted = False
            raise

    async def _close_open_query_handles_locked(self) -> None:
        """Async counterpart of ``Connection._close_open_query_handles`` (#485)."""
        # Read each handle only when its turn comes: a probe-verified reconnect
        # during an earlier CLOSE_REQ invalidates every remaining handle.
        for cursor in list(self._cursors):
            handle = cursor._query_handle
            if handle is None:
                continue
            cursor._query_handle = None
            await self._close_handle_at_boundary_locked(handle)
        # Handles of cursors collected without close() and queued (#488).
        generation = self._physical_generation
        initial_count = len(self._deferred_closes)
        for _ in range(initial_count):
            if self._physical_generation != generation:
                break  # replaced during an earlier CLOSE_REQ: nothing left to close
            if not self._deferred_closes:
                break  # retirement may have cleared the batch without replacing generation
            head = self._deferred_closes[0]
            handle = self._peek_boundary_deferred_close()
            if handle is None:
                self._consume_deferred_closes(1)  # stale or pooling-off: no wire ownership
                continue
            await self._close_handle_at_boundary_locked(handle)
            if self._deferred_closes and self._deferred_closes[0] is head:
                break  # a handled pre-send error left the head unsent

    async def _close_handle_at_boundary_locked(self, handle: int) -> None:
        try:
            await self._send_and_receive_locked(CloseQueryPacket(handle))
        except Error:
            if not self._connected:
                raise
            _LOGGER.debug("CLOSE_REQ for handle %d failed", handle, exc_info=True)

    def cursor(self) -> Any:
        """Create and return a new async cursor bound to this connection."""
        self._ensure_connected()
        from pycubrid.aio.cursor import AsyncCursor

        cur = AsyncCursor(self)
        self._cursors.add(cur)
        return cur

    @property
    def autocommit(self) -> bool:
        self._ensure_connected()
        return self._autocommit

    async def set_autocommit(self, value: bool) -> None:
        """Set auto-commit mode on the server.

        Same contract as the sync ``Connection.autocommit`` setter (#551):
        ``SET_DB_PARAMETER`` and its ``COMMIT`` take effect on one CAS session,
        a CAS recycled between them is replaced at most once with the new value
        restored before the ``COMMIT``, and a failed ``COMMIT`` retires the
        session, keeps the previous value and raises :class:`OperationalError`.
        """
        await self._wait_for_setup_if_needed()
        async with self._lock:
            self._ensure_connected()
            enabled = bool(value)
            generation = self._physical_generation
            await self._close_schema_results_locked()
            await self._send_and_receive_locked(
                SetDbParameterPacket(
                    parameter=CCIDbParam.AUTO_COMMIT,
                    value=1 if enabled else 0,
                ),
                allow_reconnect=self._physical_generation == generation,
            )
            previous = (self._autocommit, self._autocommit_explicitly_set)
            self._autocommit = enabled
            self._autocommit_explicitly_set = True
            try:
                await self._send_and_receive_locked(
                    CommitPacket(), allow_reconnect=self._physical_generation == generation
                )
            except BaseException as exc:
                self._autocommit, self._autocommit_explicitly_set = previous
                self._drop_connection()
                if isinstance(exc, Exception):
                    raise OperationalError("failed to commit the autocommit change") from exc
                raise

    async def get_server_version(self) -> str:
        self._ensure_connected()
        packet = await self._send_and_receive(GetEngineVersionPacket(auto_commit=self._autocommit))
        version: str = packet.engine_version
        return version

    async def get_last_insert_id(self) -> str | None:
        """Return the cached broker-reported auto-increment id as a string.

        Corresponds to the cursor's integer ``lastrowid`` snapshot, without
        querying the broker here. Commit/rollback and non-INSERT statements
        preserve the observation. A non-auto-increment INSERT may still
        report an earlier broker identity; this is not proof the latest
        INSERT generated an identity or that a row exists after rollback.
        Only cursor operations with an INSERT server response refresh this
        snapshot; CALL, stored-procedure INSERTs, and out-of-band SQL do not.

        Returns:
            The captured id as a string, or ``None`` when unavailable.
            INSERT attempts, nonempty batches, and physical connection
            changes clear the previous id; commit and rollback preserve it.
        """
        self._ensure_connected()
        return self._last_insert_id

    async def ping(self, reconnect: bool = True) -> bool:
        """Contract: reconnect+session-restore is attempted at most once per
        call.  A restore failure tears the connection down and returns
        ``False`` rather than retrying. Recovery uses the public connect()
        setup gate, which probes escape mode and restores settings before any
        other task may send SQL on the new physical session. Subclass overrides
        of connect() cannot bypass that recovery invariant."""
        while True:
            try:
                await self._wait_for_setup_if_needed()
            except (OSError, Error, struct.error):
                return False
            async with self._lock:
                if (
                    not self._setup_done.is_set()
                    and self._setup_owner is not asyncio.current_task()
                ):
                    # Setup began after the outer wait. Release _lock and wait;
                    # this is not evidence that the new session is broken.
                    continue
                if self._connected:
                    try:
                        packet = await self._send_and_receive_locked(
                            CheckCasPacket(), allow_reconnect=False
                        )
                        healthy = packet.response_code >= 0
                    except (OSError, Error, struct.error):
                        healthy = False
                    if healthy:
                        self._mark_cas_reply_verified()
                        return True
                elif not reconnect:
                    return False
                await self._retire_session_locked(for_reconnect=True)
                if not reconnect:
                    return False
            break

        try:
            _LOGGER.debug("ping: recovering through a fully configured connection")
            # An override of connect() can establish transport without the
            # escape-mode probe or session restore. Recovery must run the base
            # setup protocol; its _connect_locked hook remains overridable.
            await AsyncConnection.connect(self)
            return True
        except (OSError, Error):
            return False

    def create_lob(self, lob_type: int) -> Any:
        """Reject LOB creation on async connections.

        Async LOB support is not implemented: :class:`~pycubrid.Lob` drives its
        connection synchronously, so it cannot operate over an
        :class:`AsyncConnection`. This method exists to make the unsupported
        behavior fail loudly and discoverably instead of raising
        ``AttributeError``.
        """
        raise NotSupportedError(
            "LOB operations are not supported on async connections; "
            "async LOB support is not implemented"
        )

    async def get_schema_info(
        self,
        schema_type: int,
        table_name: str = "",
        pattern_match_flag: int = 1,
        *,
        arg2: str | None = None,
    ) -> GetSchemaPacket:
        """Create an owned schema result; consume or explicitly close its packet."""
        await self._wait_for_setup_if_needed()
        async with self._lock:
            self._ensure_connected()
            # Refuse before the broad handler below can drop the new session.
            self._refuse_during_other_setup_locked()
            # An unencodable argument fails here, before the request can drop
            # the session below (#86).
            self._check_encodable("schema argument", table_name)
            self._check_encodable("schema argument", arg2)
            packet = GetSchemaPacket(
                schema_type=schema_type,
                table_name=table_name,
                pattern_match_flag=pattern_match_flag,
                arg2=arg2,
                protocol_version=self._protocol_version,
            )
            try:
                await self._send_and_receive_locked(packet)
            except BaseException:
                self._drop_connection()
                raise
            self._register_schema_result(packet)
            return packet

    async def fetch_schema_info(self, packet: GetSchemaPacket) -> list[tuple[Any, ...]]:
        """Eagerly read schema rows and close within one connection-lock scope."""
        await self._wait_for_setup_if_needed()
        async with self._lock:
            result = self._active_schema_result(packet)
            self._refuse_during_other_setup_locked()
            rows: list[tuple[Any, ...]] = []
            try:
                while len(rows) < result.count:
                    fetched = FetchPacket(
                        result.handle,
                        len(rows),
                        self._fetch_size,
                        columns=result.columns,
                        decode_collections=self._decode_collections,
                        json_deserializer=self._json_deserializer,
                    )
                    try:
                        await self._send_and_receive_locked(fetched, allow_reconnect=False)
                    except OperationalError as exc:
                        if exc.code == 0:
                            # An unread/malformed frame is not a native error:
                            # discard it instead of writing FC6 on this stream.
                            self._drop_connection()
                        raise
                    if (
                        not fetched.rows
                        or fetched.tuple_count != len(fetched.rows)
                        or len(rows) + len(fetched.rows) > result.count
                    ):
                        raise OperationalError("inconsistent schema FETCH row count")
                    rows.extend(fetched.rows)
            except asyncio.CancelledError:
                # The response may still be unread: FC6 here would desynchronize
                # the stream. Retire synchronously before propagating cancellation.
                self._drop_connection()
                raise
            except BaseException as exc:
                if not isinstance(exc, Exception):
                    self._drop_connection()
                    raise
                try:
                    await self._close_schema_info_locked(packet)
                except Exception:
                    _LOGGER.warning(
                        "Failed to close schema result after FETCH failure", exc_info=True
                    )
                raise
            await self._close_schema_info_locked(packet)
            return rows

    async def close_schema_info(self, packet: GetSchemaPacket) -> None:
        """Abandon an owned result; a same-owner retired result is a no-op."""
        await self._wait_for_setup_if_needed()
        async with self._lock:
            await self._close_schema_info_locked(packet)

    async def _close_schema_info_locked(self, packet: GetSchemaPacket) -> None:
        result = self._owned_schema_result(packet)
        if result is None:
            return
        self._refuse_during_other_setup_locked()
        try:
            await self._send_and_receive_locked(
                CloseQueryPacket(result.handle), allow_reconnect=False
            )
        except BaseException:
            self._drop_connection()
            raise
        self._schema_results.pop(packet, None)

    async def _close_schema_results_locked(self) -> None:
        for packet in list(self._schema_results):
            await self._close_schema_info_locked(packet)

    async def __aenter__(self) -> Self:
        self._ensure_connected()
        return self

    async def __aexit__(self, *args: Any) -> None:
        """Commit on success, rollback on exception, then close the connection.

        A body exception, including :class:`asyncio.CancelledError`, always
        propagates unchanged (#951): a session the failure already retired is
        not rolled back, and a failed rollback is logged and noted on the body
        exception instead of replacing it. A new cancellation during cleanup
        still propagates as cancellation; a commit failure on a successful body
        still propagates.
        """
        exc_type, exc = args[0], args[1]
        try:
            if exc_type is None:
                await self.commit()
            elif self._connected:
                try:
                    await self.rollback()
                except Exception as rollback_error:
                    _note_context_rollback_failure(exc, rollback_error)
                finally:
                    # Interrupted before it was sent: close() must not commit the work.
                    self._text_uncommitted = False
        finally:
            await self.close()

    # -- internal I/O --------------------------------------------------------

    async def _open_connection(
        self, host: str, port: int
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        try:
            # wait_for, not asyncio.timeout(): see _send_and_receive_locked.
            coro = asyncio.open_connection(host, port)
            if self._connect_timeout is not None:
                reader, writer = await asyncio.wait_for(coro, timeout=self._connect_timeout)
            else:
                reader, writer = await coro

            sock = writer.transport.get_extra_info("socket")
            if sock is not None:
                import socket as _socket_mod

                sock.setsockopt(_socket_mod.IPPROTO_TCP, _socket_mod.TCP_NODELAY, 1)
                sock.setsockopt(_socket_mod.SOL_SOCKET, _socket_mod.SO_KEEPALIVE, 1)

            return reader, writer
        except OSError as exc:
            raise OperationalError(f"could not connect to {host}:{port}") from exc

    async def _wait_for_setup_if_needed(self) -> None:
        """Block public operations until first-time setup finishes (#264).

        While ``connect()`` runs its ``connect -> negotiate -> autocommit``
        sequence, ``_setup_done`` is cleared so a query on another task cannot
        execute before the backslash-escape mode is pinned. The task that owns
        setup bypasses the wait so its own cursor-based probe does not deadlock
        against itself. If setup failed, the recorded error is re-raised here
        so waiters do not proceed against a half-initialized connection.

        Each waiter raises its own exception (#554): the recorded error belongs
        to the setup owner, so re-raising that one instance would cancel every
        waiter when the owner is cancelled and append their frames to a shared
        traceback. A cancelled or interrupted setup becomes
        :class:`OperationalError`; a pycubrid error is copied with its class
        (or the nearest :mod:`pycubrid.exceptions` class when a subclass
        constructor differs), code, errno, sqlstate and ``error_source``; any
        other error is wrapped in :class:`OperationalError`. Non-cancellation
        originals are chained as ``__cause__``. A waiter's own cancellation
        still propagates unchanged.
        """
        if self._setup_owner is asyncio.current_task():
            return
        if not self._setup_done.is_set():
            await self._setup_done.wait()
            error = self._setup_error
            if error is None:
                return
            if not isinstance(error, Exception):
                raise OperationalError(
                    "connection setup was cancelled or interrupted in another task; retry operation"
                ) from None
            if isinstance(error, Error):
                raise self._copy_setup_error(error) from error
            raise OperationalError(f"connection setup failed in another task: {error!r}") from error

    @staticmethod
    def _copy_setup_error(error: Error) -> Error:
        """Build a fresh instance of a setup owner's pycubrid error (#554).

        A subclass whose constructor differs from ``Error``/``DatabaseError``
        is rebuilt as the nearest class defined in :mod:`pycubrid.exceptions`.
        A ``DatabaseError`` copy keeps the read-only ``error_source`` (#952).
        """
        msg = getattr(error, "msg", str(error))
        code = getattr(error, "code", 0)
        errno = getattr(error, "errno", None)
        sqlstate = getattr(error, "sqlstate", None)
        for cls in type(error).__mro__:
            if not issubclass(cls, Error):
                break
            if cls is not type(error) and cls.__module__ != Error.__module__:
                continue
            try:
                if issubclass(cls, DatabaseError):
                    copy = cls(msg, code, errno, sqlstate)
                    copy._error_source = getattr(error, "error_source", None)
                    return copy
                return cls(msg, code)
            except Exception:  # noqa: BLE001 - fall back to a pycubrid base class
                _LOGGER.debug("Cannot rebuild setup error as %s", cls.__name__, exc_info=True)
        return Error(msg, code)  # pragma: no cover - the loop always reaches Error

    async def _send_and_receive(
        self,
        packet: Any,
        *,
        allow_reconnect: bool = True,
        expected_escape_generation: int | None = None,
        handle_owner: Any = None,
    ) -> Any:
        await self._wait_for_setup_if_needed()
        async with self._lock:
            if handle_owner is not None and handle_owner._query_handle != packet.query_handle:
                # Another task's commit/rollback or reconnect released this
                # handle while the request waited; its id may name a new result.
                return self._stale_handle_request(packet, handle_owner)
            if expected_escape_generation is None:
                await self._send_and_receive_locked(packet, allow_reconnect=allow_reconnect)
            else:
                await self._send_and_receive_locked(
                    packet,
                    allow_reconnect=allow_reconnect,
                    expected_escape_generation=expected_escape_generation,
                )
            await self._finish_autocommit_call_locked(packet)
            await self._commit_text_locked(packet)
            return packet

    @staticmethod
    def _stale_handle_request(packet: Any, owner: Any) -> Any:
        """Resolve a cursor's FETCH/CLOSE_REQ for a handle it no longer owns (#485)."""
        if isinstance(packet, CloseQueryPacket):
            return packet  # Already released by the boundary or the reconnect.
        if owner._invalidated_by_reconnect:
            raise OperationalError(
                "result set lost due to broker reconnect mid-fetch; "
                "re-execute the query to continue"
            )
        raise InterfaceError(
            "result set invalidated before all rows were fetched; re-execute the query to continue"
        )

    def _validate_escape_generation(self, expected: int | None) -> None:
        if expected is not None and (
            expected != self._physical_generation or self._no_backslash_escapes is None
        ):
            raise OperationalError("CAS session replaced after parameter binding; retry operation")

    def _refuse_during_other_setup_locked(self) -> None:
        """Raise before anything is sent while another task sets up a session.

        A caller may have passed the outer gate before recovery began, then
        taken the lock while the setup owner released it around its escape
        probe. Never send its prebuilt SQL while the new mode is unverified,
        and raise before any request-scoped cleanup can drop or replace the
        session the owner is still setting up (#894).
        """
        if not self._setup_done.is_set() and self._setup_owner is not asyncio.current_task():
            raise OperationalError("connection setup in progress; retry operation")

    async def _finish_autocommit_call_locked(self, packet: Any) -> None:
        """Fetch the value of an autocommitted CALL, so that the CAS commits it.

        This runs under the same lock hold as the CALL, so no other task can
        end the transaction in between. If the server refuses the FETCH, the
        CALL is rolled back. If that fails too, or the COMMIT does, or an
        interrupt ends the work halfway, the session is retired and the server
        rolls the CALL back: the next autocommit statement would otherwise
        commit a CALL that ``execute()`` reported as failed.
        """
        failures: list[Exception] = []
        fetch = self._autocommit_call_fetch(packet, failures)
        if fetch is None:
            return
        try:
            if not self._call_value_is_closed(packet):
                try:
                    await self._send_and_receive_locked(fetch, allow_reconnect=False)
                except DataError as exc:
                    failures.append(exc)
                except DatabaseError:
                    if self._connected and self._transaction_is_open():
                        await self._end_transaction_locked(RollbackPacket())
                    raise
            if self._transaction_is_open():
                await self._end_transaction_locked(CommitPacket())
        except BaseException:
            if self._transaction_is_open():
                self._drop_connection()
            else:
                self._defer_call_close(packet)
            raise
        self._keep_call_value(packet, fetch, failures[0] if failures else None)

    async def _commit_text_locked(self, packet: Any = None, *, closing: bool = False) -> None:
        """Commit an autocommitted text that the server left uncommitted, once it is read.

        This runs under the same lock hold as ``packet``, so no other task can
        end the transaction in between. If the COMMIT fails, the session is
        retired: a later statement could otherwise commit work that was
        reported as failed.
        """
        if not self._text_needs_commit(packet, closing=closing):
            return
        try:
            await self._end_transaction_locked(CommitPacket())
        except BaseException:
            if self._transaction_is_open():
                self._drop_connection()
            elif isinstance(packet, PrepareAndExecutePacket):
                self._defer_call_close(packet)
            raise
        if isinstance(packet, PrepareAndExecutePacket):
            self._retire_reply_handle(packet)

    async def _commit_read_text(self) -> None:
        """Commit such a text after a cursor gave up its result."""
        await self._wait_for_setup_if_needed()
        async with self._lock:
            await self._commit_text_locked()

    async def _end_transaction_or_drop_locked(self, packet: CommitPacket | RollbackPacket) -> None:
        """End the transaction for ``commit()`` or ``rollback()``.

        With autocommit on, a text of several statements can still wait for its
        COMMIT. If the request fails and the text is still open, the connection is
        closed: the next statement or ``close()`` would otherwise commit work that
        was reported as failed or that the caller wanted undone.
        """
        try:
            await self._end_transaction_locked(packet)
        except BaseException:
            if self._text_uncommitted:
                self._drop_connection()
            raise

    async def _end_transaction_locked(self, packet: CommitPacket | RollbackPacket) -> None:
        # Verify an OUT_TRAN CAS first: a replaced session has no schema or
        # query handles left to close on the dead transport.
        await self._check_reconnect_locked()
        await self._close_schema_results_locked()
        await self._close_open_query_handles_locked()
        await self._send_and_receive_locked(packet)
        self._invalidate_query_handles()

    async def _send_and_receive_locked(
        self,
        packet: Any,
        *,
        allow_reconnect: bool = True,
        expected_escape_generation: int | None = None,
    ) -> Any:
        if isinstance(packet, PrepareAndExecutePacket):
            packet._query_handle_retired = False
        self._refuse_during_other_setup_locked()
        self._validate_escape_generation(expected_escape_generation)
        if await self._preflight_locked(packet, allow_reconnect):
            return packet
        if self._writer is None or self._reader is None:
            raise InterfaceError("connection is closed")
        self._validate_escape_generation(expected_escape_generation)
        if (
            self._schema_results
            and isinstance(
                packet,
                (
                    PrepareAndExecutePacket,
                    BatchExecutePacket,
                    ExecuteArrayPacket,
                    GetEngineVersionPacket,
                ),
            )
            and packet.auto_commit
        ):
            await self._close_schema_results_locked()
            # FC6 replies OUT_TRAN; verify the CAS again before auto-committing.
            if await self._preflight_locked(packet, allow_reconnect):
                return packet
            if self._writer is None or self._reader is None:
                raise InterfaceError("connection is closed")
            self._validate_escape_generation(expected_escape_generation)

        # The deadline raises the built-in TimeoutError, an OSError subclass a
        # transport or a parse callback can raise too (ETIMEDOUT): record
        # whether one came from inside the round trip instead of inferring the
        # read_timeout deadline from its type.
        transport_timeout = False
        self._reply_complete = False

        async def round_trip() -> Any:
            nonlocal transport_timeout
            try:
                return await self._do_send_and_receive(packet)
            except TimeoutError:
                transport_timeout = True
                raise

        # The driver deadlines use asyncio.wait_for(), not asyncio.timeout(),
        # while Python 3.11.0-3.11.2 stay supported: there, a timeout() entered
        # by a task that was already cancelled (e.g. cleanup after a caught
        # CancelledError) re-raises CancelledError instead of TimeoutError when
        # it expires (python/cpython#102780, fixed in 3.11.3), which would turn
        # a read timeout into the cancellation branch below. 3.11's wait_for()
        # does not depend on the task's cancellation count. A caller's own
        # cancellation still propagates as CancelledError either way.
        try:
            if self._read_timeout is not None:
                return await asyncio.wait_for(round_trip(), timeout=self._read_timeout)
            return await round_trip()
        except OSError as exc:
            deadline = (
                self._read_timeout is not None
                and isinstance(exc, TimeoutError)
                and not transport_timeout
            )
            if self._reply_complete and not deadline:
                # Raised by a parse callback (json_deserializer) after the whole
                # reply was read: not a transport failure, the session is intact.
                raise
            await self._retire_session_locked()
            if deadline:
                raise OperationalError(
                    "read timeout: no complete round trip within "
                    f"read_timeout={self._read_timeout}s"
                ) from exc
            if isinstance(exc, TimeoutError):
                raise OperationalError("socket communication timed out") from exc
            raise OperationalError("socket communication failed") from exc
        except asyncio.CancelledError:
            # The reply may arrive after cancellation and poison the next read.
            self._drop_connection()
            raise

    async def _do_send_and_receive(self, packet: Any) -> Any:
        writer = self._writer
        reader = self._reader
        if writer is None or reader is None:
            raise InterfaceError("connection is closed")
        # Every request on this connection uses its charset (#86); encoding
        # happens in write(), so an unencodable value sends nothing.
        packet.encoding = self._encoding
        deferred_count = 0
        if isinstance(packet, PrepareAndExecutePacket) or (
            isinstance(packet, PreparePacket) and packet.carries_deferred_closes
        ):
            # Release queued handles of this session with this request (#488).
            deferred_count, packet.deferred_close_handles = self._peek_deferred_closes()
        elif (
            isinstance(packet, CloseQueryPacket)
            and self._peek_boundary_deferred_close() == packet.query_handle
        ):
            # Consume one FIFO boundary CLOSE at the existing send boundary.
            deferred_count = 1
        try:
            request_data = packet.write(self._cas_info)
        except struct.error as exc:
            raise DataError("parameter value too large to serialize into CAS request") from exc
        # Sent (or uncertain, which retires the session): never send them again.
        self._consume_deferred_closes(deferred_count)
        writer.write(request_data)
        await writer.drain()

        try:
            data_length_bytes = await self._recv_exact(reader, DataSize.DATA_LENGTH)
            data_length = struct.unpack(">i", data_length_bytes)[0]
            self._validate_data_length(data_length)
            response_body = await self._recv_exact(reader, data_length + DataSize.CAS_INFO)
        except OperationalError:
            # A partial frame is not a usable stream. Parse-layer server
            # errors below remain separate and do not close a healthy session.
            self._drop_connection()
            raise

        self._record_reply_cas_info(response_body[: DataSize.CAS_INFO])
        self._reply_complete = True
        self._retire_pooling_off_reply_handles(packet, response_body)
        try:
            packet.parse(response_body)
        except (ValueError, struct.error, IndexError, UnicodeDecodeError) as exc:
            # The session is uncertain again: a deadline or transport error
            # while it shuts down is not a parse callback's exception.
            self._reply_complete = False
            await self._retire_session_locked()
            raise OperationalError("malformed response from broker") from exc
        return packet

    async def _recv_exact(
        self,
        reader: asyncio.StreamReader,
        size: int,
    ) -> bytes:
        """Receive exactly *size* bytes from the stream."""
        try:
            return await reader.readexactly(size)
        except asyncio.IncompleteReadError as exc:
            raise OperationalError("connection lost during receive") from exc

    async def _preflight_locked(self, packet: Any, allow_reconnect: bool) -> bool:
        """Run the OUT_TRAN reconnect check; return whether to skip the request.

        SQL bound under the replaced generation keeps that generation, so the
        caller's ``_validate_escape_generation`` rejects it before send (#471).
        """
        if not await self._check_reconnect_locked(allow_reconnect=allow_reconnect):
            return False
        return self._skip_request_after_reconnect(packet)

    async def _generation_for_binding(self) -> int:
        """Verify an OUT_TRAN CAS before SQL is bound, then return its generation.

        Probing (and, if needed, reconnecting) before binding lets the literals
        be rendered for the session they will be sent on; the send-time
        generation fence then only rejects a replacement that raced the bind.
        """
        await self._wait_for_setup_if_needed()
        async with self._lock:
            await self._check_reconnect_locked()
            return self._physical_generation

    async def _prepare_and_execute_array(
        self,
        owner: Any,
        sql: str,
        rows: tuple[tuple[_PreparedBinding, ...], ...],
        generation: int,
    ) -> ExecuteArrayPacket:
        """Send ``PREPARE`` and one ``EXECUTE_ARRAY`` under one lock hold (#839).

        Holding the lock across both requests keeps another task's commit,
        rollback or reconnect from freeing the handle in between. The cursor
        ``owner`` takes the handle as soon as ``PREPARE`` returns, so every
        exit leaves it to the usual release paths (#488, #584).
        """
        await self._wait_for_setup_if_needed()
        async with self._lock:
            auto_commit = self._autocommit
            _check_prepared_lobs(rows, self, generation, auto_commit)
            if auto_commit and self._schema_results:
                # Close them before PREPARE: FC21 would otherwise send their
                # CLOSE_REQ between the two, where no CHECK_CAS may run. A
                # reconnect here makes PREPARE fail its generation fence.
                await self._close_schema_results_locked()
            prepare = PreparePacket(sql, auto_commit=auto_commit)
            prepare.carries_deferred_closes = True
            await self._send_and_receive_locked(prepare, expected_escape_generation=generation)
            owner._query_handle = prepare.query_handle
            owner._handle_generation = generation
            owner._statement_type = prepare.statement_type
            _check_prepared_batch_statement(prepare, len(rows[0]))
            packet = ExecuteArrayPacket(
                prepare.query_handle,
                rows,
                auto_commit=auto_commit,
                bind_count=prepare.bind_count,
                protocol_version=self._protocol_version,
            )
            # No CHECK_CAS between the two: the handle exists only on this CAS.
            await self._send_and_receive_locked(
                packet, allow_reconnect=False, expected_escape_generation=generation
            )
            return packet

    async def _check_reconnect(self, *, allow_reconnect: bool = True) -> bool:
        async with self._lock:
            return await self._check_reconnect_locked(allow_reconnect=allow_reconnect)

    async def _check_reconnect_locked(self, *, allow_reconnect: bool = True) -> bool:
        """Async counterpart of ``Connection._check_reconnect`` (#485).

        Probes an OUT_TRAN CAS with CHECK_CAS; only a failed probe replaces the
        session, once per request, under this same lock hold so no other task
        can observe the new session before its setup is complete.
        """
        self._ensure_connected()
        # A refused probe is not a dead CAS: never replace the session that
        # another task is still setting up (#894).
        self._refuse_during_other_setup_locked()
        if self._writer is None or not self._needs_cas_probe(allow_reconnect):
            return False
        try:
            probe = await self._send_and_receive_locked(CheckCasPacket(), allow_reconnect=False)
            if probe.response_code >= 0:
                self._mark_cas_reply_verified()
                return False
            _LOGGER.debug("CHECK_CAS returned %d", probe.response_code)
        except (Error, OSError, struct.error) as exc:
            # No answer: the CAS closed or reset this socket after OUT_TRAN.
            _LOGGER.debug("CHECK_CAS got no answer: %r", exc)
        await self._reconnect_after_failed_probe_locked()
        return True

    async def _reconnect_after_failed_probe_locked(self) -> None:
        """Replace a CAS session that failed its OUT_TRAN probe, exactly once.

        Runs the same setup as ``connect()`` (handshake, escape-mode probe,
        autocommit restore) while ``self._lock`` stays held; the public
        ``connect()`` cannot be used here because it takes that lock.
        """
        _LOGGER.debug(
            "CAS did not answer CHECK_CAS out of transaction; reconnecting to %s:%d",
            self._host,
            self._port,
        )
        await self._retire_session_locked(for_reconnect=True)
        self._implicit_reconnect_suspended += 1
        try:
            await self._connect_locked()
            await self._negotiate_backslash_escapes_locked()
            if self._pending_autocommit:
                await self._apply_pending_autocommit_locked()
            else:
                await self._restore_session_state_locked()
            # Setup may itself end OUT_TRAN (the escape probe's rollback), and
            # that CAS may be recycled too: verify it before the pending request.
            if self._cas_status_unverified():
                probe = await self._send_and_receive_locked(CheckCasPacket(), allow_reconnect=False)
                if probe.response_code < 0:
                    raise OperationalError("replacement CAS session failed CHECK_CAS")
                self._mark_cas_reply_verified()
            self._configured_generation = self._physical_generation
        except BaseException as exc:
            self._drop_connection()
            if isinstance(exc, Exception):
                raise OperationalError(
                    "CAS did not answer CHECK_CAS out of transaction and reconnecting failed"
                ) from exc
            raise
        finally:
            self._implicit_reconnect_suspended -= 1

    async def _negotiate_backslash_escapes_locked(self) -> None:
        """Lock-held twin of :meth:`_negotiate_backslash_escapes`.

        Sends the same ``CHAR_LENGTH`` probe through ``_send_and_receive_locked``
        instead of a cursor, then closes its handle and rolls back.
        """
        if self._no_backslash_escapes is not None:
            return
        try:
            # Same request as the cursor-based probe of connect(), in both
            # drivers: it carries the connection's autocommit flag.
            probe = PrepareAndExecutePacket(
                sql=ESCAPE_PROBE_SQL,
                auto_commit=self._autocommit,
                protocol_version=self._protocol_version,
            )
            await self._send_and_receive_locked(probe, allow_reconnect=False)
            await self._send_and_receive_locked(
                CloseQueryPacket(probe.query_handle), allow_reconnect=False
            )
            await self._send_and_receive_locked(RollbackPacket(), allow_reconnect=False)
        except Exception as exc:  # noqa: BLE001 — re-raised as OperationalError
            raise OperationalError(ESCAPE_PROBE_FAILED) from exc
        self._no_backslash_escapes = no_backslash_escapes_from_probe(
            probe.rows[0][0] if probe.rows else None
        )

    async def _restore_session_state_locked(self) -> None:
        """Re-emit explicit session settings after explicit ping recovery.

        Must be called while ``self._lock`` is held.  Uses
        ``_send_and_receive_locked`` with ``allow_reconnect=False`` to
        avoid both the public lock (deadlock) and a recursive reconnect.

        **Any** exception raised by ``_send_and_receive_locked`` — including
        parse-layer errors such as ``ValueError``, ``struct.error``,
        ``IndexError``, or ``UnicodeDecodeError`` — is treated as a restore
        failure: the streams are closed, the connection is marked
        disconnected, and ``OperationalError`` is raised with the original
        cause chained via ``from exc``. This guarantees the connection is
        never left in a half-restored state, matching the sync
        ``Connection._restore_session_state`` contract.
        """
        if not self._autocommit_explicitly_set:
            return
        try:
            await self._send_and_receive_locked(
                SetDbParameterPacket(
                    parameter=CCIDbParam.AUTO_COMMIT,
                    value=1 if self._autocommit else 0,
                ),
                allow_reconnect=False,
            )
        except Exception as exc:
            await self._retire_session_locked()
            raise OperationalError("failed to restore session state after reconnect") from exc

    async def _retire_session_locked(self, *, for_reconnect: bool = False) -> None:
        """Retire the physical session after an uncertain I/O failure (#556).

        Connection state and every cursor/schema handle are retired *before*
        the stream shutdown is awaited, so a ``wait_closed()`` that fails or is
        cancelled cannot leave live-looking handles on a dead session. A
        shutdown failure is logged rather than replacing the caller's error;
        cancellation still propagates as :class:`asyncio.CancelledError`.
        """
        self._connected = False
        if for_reconnect:
            self._invalidate_query_handles_for_reconnect()
        else:
            self._invalidate_query_handles()
        try:
            await self._close_streams()
        except Exception:  # noqa: BLE001 - the session is already retired
            _LOGGER.debug("Stream shutdown failed while retiring the session", exc_info=True)

    async def _close_streams(self) -> None:
        """Close the stream writer, await TLS shutdown, and clear references."""
        self._last_insert_id = None
        self._schema_results.clear()
        self._deferred_closes.clear()
        self._statement_pooling = None
        self._broker_db_type = None
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except OSError:
                pass
            finally:
                self._writer = None
                self._reader = None

    def _close_streams_sync(self) -> None:
        """Sync fallback for _close_streams (used by mixin's _safe_close_socket)."""
        self._last_insert_id = None
        self._schema_results.clear()
        self._deferred_closes.clear()
        self._statement_pooling = None
        self._broker_db_type = None
        if self._writer is not None:
            try:
                self._writer.close()
            except OSError:
                pass
            finally:
                self._writer = None
                self._reader = None

    def _safe_close_socket(self) -> None:
        """Override mixin to close streams instead of raw socket."""
        self._close_streams_sync()

    @staticmethod
    async def _writer_wait_closed(writer: asyncio.StreamWriter) -> None:
        try:
            await writer.wait_closed()
        except OSError:
            pass


def _close_transport_socket(transport: asyncio.BaseTransport | None) -> None:
    """Close the socket under ``transport`` without its event loop (#1395).

    A transport that exposes no ``socket.socket`` is left to its loop. A
    failed close is only logged: ``socket.close()`` releases the descriptor
    before it reports the error.
    """
    if transport is None:
        return
    raw = transport.get_extra_info("socket")
    # asyncio exposes the socket wrapped in ``asyncio.trsock.TransportSocket``,
    # which has no ``close()``; for TLS this is the underlying TCP socket.
    raw = getattr(raw, "_sock", raw)
    if isinstance(raw, socket.socket):
        try:
            raw.close()
        except OSError:
            _LOGGER.debug("Socket close failed while terminating", exc_info=True)
