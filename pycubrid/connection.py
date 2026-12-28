"""Synchronous PEP 249 connection implementation for pycubrid.

Defines :class:`Connection`, the object ``pycubrid.connect()`` returns. It
holds the socket to the CAS broker, sends each request and reads its reply
under a session lock, and tracks the transaction state and query handles of
the current CAS session. The asyncio counterpart is ``pycubrid.aio.connection``.
"""

from __future__ import annotations

import logging
import socket
import ssl as ssl_module
import struct
import time
from threading import RLock
from typing import TYPE_CHECKING, Any, Self

from ._connection_common import (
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
from .constants import CCIDbParam, DataSize
from .exceptions import DatabaseError, DataError, Error, InterfaceError, OperationalError
from .protocol import (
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

# Re-export for backwards compatibility.
_resolve_ssl_context = resolve_ssl_context

# TLS handshake bound when ``read_timeout`` is unset; the async driver passes
# the same value as ``ssl_handshake_timeout`` (#535).
_DEFAULT_TLS_HANDSHAKE_TIMEOUT = 10.0


class Connection(ConnectionCommonMixin):
    """PEP 249 DB-API connection for the CUBRID CAS protocol."""

    # The constructor's autocommit=True until it is applied on a session.
    _pending_autocommit: bool = False

    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str,
        autocommit: bool = False,
        decode_collections: bool = False,
        json_deserializer: Any = None,
        ssl: bool | ssl_module.SSLContext | None = None,
        fetch_size: int = 100,
        **kwargs: Any,
    ) -> None:
        # The first connect() runs during construction, and its failure cleanup
        # calls _drop_connection() on this partial object.
        self._session_lock = RLock()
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
            decode_collections=decode_collections,
            json_deserializer=json_deserializer,
            no_backslash_escapes=kwargs.get("no_backslash_escapes", None),
            enable_timing=kwargs.get("enable_timing"),
            charset=kwargs.get("charset", "utf-8"),
        )
        # OPEN_DATABASE advertises statement pooling per physical broker
        # session (``_statement_pooling``, set up by _init_common_state). A
        # prepared handle may be reused only on a measured pooling-on lane.

        # Applied by connect() on the session it opens (async parity).
        self._pending_autocommit = bool(autocommit)
        self.connect()

    def _configure_new_session(self, previous_generation: int) -> None:
        """Apply the constructor's autocommit or restore explicit session state.

        Async ``connect()`` parity. Runs on every newly opened physical session.
        The escape-mode probe ends with a ROLLBACK, so the session may be
        OUT_TRAN and that CAS may already be recycled: verify it once before
        sending any setting. A replacement session is configured by the nested
        ``connect()`` of that recovery, so nothing is sent twice.
        """
        sends_setting = self._pending_autocommit or (
            bool(previous_generation) and self._autocommit_explicitly_set
        )
        if sends_setting and self._check_reconnect():
            return
        if self._pending_autocommit:
            self._apply_pending_autocommit()
        elif previous_generation:
            self._restore_session_state()
        self._configured_generation = self._physical_generation

    def _apply_pending_autocommit(self) -> None:
        """Apply the constructor's ``autocommit=True`` on the current session.

        Mirrors the async ``_apply_pending_autocommit_locked``: ``SET_DB_PARAMETER``
        and its ``COMMIT`` are sent on this session with implicit reconnect
        disabled, so a CAS recycled between them cannot split the two across
        sessions (which left the new session at the broker default while
        ``autocommit`` reported ``True``). Any failure retires the session and
        raises :class:`OperationalError` with the cause chained.
        """
        try:
            self._send_and_receive(
                SetDbParameterPacket(parameter=CCIDbParam.AUTO_COMMIT, value=1),
                allow_reconnect=False,
            )
            self._send_and_receive(CommitPacket(), allow_reconnect=False)
        except BaseException as exc:
            self._drop_connection()
            if isinstance(exc, Exception):
                raise OperationalError("failed to apply autocommit after connect") from exc
            raise
        self._autocommit = True
        self._autocommit_explicitly_set = True
        self._pending_autocommit = False

    def _negotiate_backslash_escapes(self) -> None:
        """Detect the server's backslash-escape mode when not pinned.

        CUBRID's ``no_backslash_escapes`` system parameter defaults to
        ``yes``: a backslash is an ordinary literal character, not an
        escape marker.  When the caller has not set ``no_backslash_escapes``
        explicitly, probe the live server with ``SELECT CHAR_LENGTH('\\')``
        (the SQL literal ``'\\'`` — two backslash characters):

        * result ``2`` — literal mode (the server default); the driver must
          NOT double backslashes, so ``self._no_backslash_escapes`` is
          ``True``.
        * result ``1`` — the server unescaped the pair, i.e. backslash-escape
          processing is on, so ``self._no_backslash_escapes`` is ``False``.
        * any other value or any error — raise :class:`OperationalError`.
          Guessing the escape mode is unsafe: a wrong value silently
          corrupts string escaping (and can enable SQL injection), so a
          detection failure fails loud rather than falling back. Pass
          ``no_backslash_escapes`` explicitly to skip the probe entirely.
        """
        if self._no_backslash_escapes is not None:
            return
        # From here the probe SELECT runs in the default manual-commit mode,
        # which opens a driver-owned transaction before the constructor's
        # autocommit setting or recovered session state is applied. Roll it
        # back on *every* exit path
        # (success, unexpected result, or probe error) so a freshly opened
        # connection is handed back with clean transaction state (e.g.
        # SQLAlchemy setting isolation_level on a new pooled connection can be
        # rejected mid-transaction). Passing no_backslash_escapes explicitly
        # skips the probe entirely (early return above) and opens no tx.
        try:
            try:
                cursor = self.cursor()
                cursor._timing = None  # a driver probe, not an application execute (#899)
                try:
                    cursor.execute(ESCAPE_PROBE_SQL)
                    row = cursor.fetchone()
                finally:
                    cursor.close()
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
                self.rollback()
            except Exception as rollback_exc:  # noqa: BLE001
                # Rolling back the probe transaction failed, so it may still be
                # open and the connection is in an unknown transaction state.
                # Close it so it can never be handed back to a pool, then surface
                # the failure — unless a probe error is already propagating, in
                # which case that original error is preserved.
                try:
                    self.close()
                except Exception:  # nosec B110 — best-effort close after rollback failure
                    pass
                if not probe_failed:
                    raise OperationalError(ESCAPE_PROBE_ROLLBACK_FAILED) from rollback_exc

    def connect(self) -> None:
        """Establish a TCP CAS session with broker handshake and open database.

        Performs CUBRID's STARTTLS-style upgrade when ``ssl`` was supplied:

        1. Open a plaintext TCP socket to ``(host, port)``.
        2. Send the 10-byte ``ClientInfoExchange`` handshake. The magic string
           is ``"CUBRS"`` when TLS is requested (``ssl=True`` / custom
           ``SSLContext``) and ``"CUBRK"`` when not.
        3. Read the broker status int32: ``0`` proceeds, ``> 0`` redirects to
           a new CAS worker port (reconnect without re-handshaking), ``< 0``
           raises :class:`OperationalError` immediately.
        4. If TLS was requested, upgrade the live socket via
           :func:`ssl.SSLContext.wrap_socket` *before* sending ``OPEN_DB``.
        5. Send ``OPEN_DATABASE`` and parse the session response.

        The ``ssl`` constructor argument accepts:

        - ``None`` / ``False`` — plaintext (default)
        - ``True`` — :func:`ssl.create_default_context` with
          ``minimum_version = TLSv1_2`` (see :mod:`pycubrid._connection_common`)
        - :class:`ssl.SSLContext` — caller-owned context used as-is

        Sync TLS uses blocking :meth:`ssl.SSLContext.wrap_socket`, which
        raises :class:`ssl.SSLCertVerificationError` synchronously on
        verification failure.

        When this opens a new physical session after an earlier one (``close()``
        then ``connect()``, ``ping()`` recovery, or a failed ``CHECK_CAS``
        probe), an explicitly set ``autocommit`` is re-applied on it, as the
        async driver does (#520).
        """
        with self._session_lock:
            previous_generation = self._physical_generation
            self._connect_locked()
            if self._physical_generation == previous_generation:
                return
            # A recovery nested in the escape probe already configured its
            # replacement session; do not send its settings twice.
            if self._configured_generation == self._physical_generation:
                return
            try:
                self._configure_new_session(previous_generation)
            except BaseException:
                self._drop_connection()
                raise

    def _connect_locked(self) -> None:
        if self._connected:
            return

        self._last_insert_id = None
        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()
        handshake_socket: socket.socket | None = None
        try:
            use_ssl = self._ssl_context is not None
            handshake_socket = self._create_socket(self._host, self._port)
            client_info_packet = ClientInfoExchangePacket(use_ssl=use_ssl)
            handshake_socket.sendall(client_info_packet.write())
            handshake_response = self._recv_exact(handshake_socket, DataSize.INT)
            client_info_packet.parse(handshake_response)

            # Negative status from the broker indicates rejection (e.g. SSL
            # disabled on broker but CUBRS sent, or vice versa).  Fail fast
            # before any TLS upgrade or OPEN_DB so callers see a clear error.
            if client_info_packet.new_connection_port < 0:
                raise OperationalError(
                    f"CUBRID broker rejected handshake with status "
                    f"{client_info_packet.new_connection_port} (ssl={use_ssl})"
                )
            # The resolver would silently reduce a port above 65535 to 16 bits
            # and connect elsewhere; report it as a bad broker reply instead.
            if client_info_packet.new_connection_port > 65535:
                raise OperationalError(
                    f"CUBRID broker redirected to invalid port "
                    f"{client_info_packet.new_connection_port}"
                )

            if client_info_packet.new_connection_port > 0:
                handshake_socket.close()
                handshake_socket = None
                # Per CUBRID JDBC BrokerHandler.connectBroker, the redirected
                # CAS worker does NOT expect a second CUBRK/CUBRS handshake —
                # the client reconnects to the new port and proceeds directly
                # to the TLS upgrade (if SSL) followed by OPEN_DATABASE.
                self._socket = self._create_socket(
                    self._host, client_info_packet.new_connection_port
                )
            else:
                self._socket = handshake_socket
                handshake_socket = None  # ownership transferred

            if use_ssl:
                self._socket = self._wrap_ssl(self._socket, self._host)

            open_db_packet = OpenDatabasePacket(
                database=self._database,
                user=self._user,
                password=self._password,
                encoding=self._encoding,
            )
            self._socket.sendall(open_db_packet.write())
            data_length_bytes = self._recv_exact(self._socket, DataSize.DATA_LENGTH)
            data_length = struct.unpack(">i", data_length_bytes)[0]
            self._validate_data_length(data_length)
            response_body = self._recv_exact(self._socket, data_length + DataSize.CAS_INFO)
            open_db_packet.parse(response_body)

            self._record_reply_cas_info(open_db_packet.cas_info)
            self._protocol_version = open_db_packet.broker_info["protocol_version"]
            self._statement_pooling = open_db_packet.broker_info.get("statement_pooling")
            self._broker_db_type = open_db_packet.broker_info.get("db_type")
            self._connected = True
            self._mark_cas_reply_verified()
            self._physical_generation += 1
            if not self._no_backslash_escapes_explicit:
                self._no_backslash_escapes = None
            _LOGGER.debug(
                "Connected to %s:%d/%s (protocol_version=%d, tls=%s)",
                self._host,
                self._port,
                self._database,
                self._protocol_version,
                use_ssl,
            )
        except (OSError, ValueError, struct.error, IndexError, UnicodeDecodeError) as exc:
            _LOGGER.debug(
                "Connection failed to %s:%d/%s",
                self._host,
                self._port,
                self._database,
            )
            raise OperationalError("failed to connect to CUBRID broker") from exc
        finally:
            if handshake_socket is not None:
                try:
                    handshake_socket.close()
                except OSError:
                    pass
            if not self._connected:
                self._safe_close_socket()
            if _timing is not None:
                _timing.record_connect(time.perf_counter_ns() - _start)

        # Every newly opened physical session may have a different server
        # escape mode. Do not expose it to callers (or restore autocommit)
        # until this session has been probed. An explicit option remains pinned.
        try:
            self._negotiate_backslash_escapes()
        except BaseException:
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

    def close(self) -> None:
        """Close the connection and all tracked cursors."""
        with self._session_lock:
            self._close_locked()

    def _close_locked(self) -> None:
        if not self._connected:
            return

        _LOGGER.debug("Closing connection to %s:%d/%s", self._host, self._port, self._database)

        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()

        # Closing never reconnects: a CAS that already went away needs no
        # CLOSE_REQ or CLOSE_DATABASE, and failures here are best effort.
        self._implicit_reconnect_suspended += 1
        commit_error: Exception | None = None
        try:
            try:
                self._commit_text_locked(closing=True)
            except Exception as exc:  # raised below, once the socket is closed
                commit_error = exc
            for cursor in list(self._cursors):
                try:
                    cursor.close()
                except Exception:  # nosec B110 — best-effort cursor cleanup
                    pass
                finally:
                    self._cursors.discard(cursor)

            self._close_schema_results()
            self._send_and_receive(CloseDatabasePacket())
        except Exception:  # nosec B110 — best-effort socket cleanup on close
            pass
        finally:
            self._implicit_reconnect_suspended -= 1
            self._safe_close_socket()
            self._connected = False
            self._statement_pooling = None
            if _timing is not None:
                _timing.record_close(time.perf_counter_ns() - _start)
        if commit_error is not None:
            raise commit_error

    def _drop_connection(self) -> None:
        """Retire a physical session under the same lock as prepared sends."""
        with self._session_lock:
            super()._drop_connection()
            self._statement_pooling = None

    def commit(self) -> None:
        """Commit the current transaction."""
        self._ensure_connected()
        _LOGGER.debug("commit")
        with self._session_lock:
            self._end_transaction_or_drop_locked(CommitPacket())

    def rollback(self) -> None:
        """Roll back the current transaction."""
        try:
            self._ensure_connected()
            _LOGGER.debug("rollback")
            with self._session_lock:
                self._end_transaction_or_drop_locked(RollbackPacket())
        except BaseException:
            # Interrupted before it was sent: close() must not commit the work.
            self._text_uncommitted = False
            raise

    def _close_open_query_handles(self) -> None:
        """Send CLOSE_REQ for query handles still held by tracked cursors (#485).

        The CAS session survives END_TRAN, so a handle that is only forgotten
        locally stays allocated in the CAS until disconnect. Buffered rows and
        delivered/advertised counts are kept, so an unfinished result still
        raises ``InterfaceError`` at its next required FETCH (#395). A native
        CLOSE_REQ error is ignored; a transport failure is raised, since the
        transaction boundary itself can no longer be delivered.
        """
        # Read each handle only when its turn comes: a probe-verified reconnect
        # during an earlier CLOSE_REQ invalidates every remaining handle.
        for cursor in list(self._cursors):
            handle = cursor._query_handle
            if handle is None:
                continue
            cursor._query_handle = None
            self._close_handle_at_boundary(handle)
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
            self._close_handle_at_boundary(handle)
            if self._deferred_closes and self._deferred_closes[0] is head:
                break  # a handled pre-send error left the head unsent

    def _close_handle_at_boundary(self, handle: int) -> None:
        try:
            self._send_and_receive(CloseQueryPacket(handle))
        except Error:
            if not self._connected:
                raise
            _LOGGER.debug("CLOSE_REQ for handle %d failed", handle, exc_info=True)

    def _check_reconnect(self, *, allow_reconnect: bool = True) -> bool:
        """Probe an OUT_TRAN CAS with CHECK_CAS and reconnect only if it is gone.

        CAS_INFO status 0 means out of transaction; normally the CAS keeps this
        physical session, and its settings, across END_TRAN (#468). The CAS may
        still close the socket after replying (memory restart, broker reset,
        CHANGE CLIENT), so before the next request a CHECK_CAS probe verifies it
        (JDBC ``UClientSideConnection.checkReconnect`` parity, #485). Only a
        failed probe replaces the session: once per request, restoring
        driver-owned state and never replaying SQL. Returns ``True`` when the
        session was replaced.
        """
        self._ensure_connected()
        if self._socket is None or not self._needs_cas_probe(allow_reconnect):
            return False
        try:
            probe = self._send_and_receive_locked(
                CheckCasPacket(), allow_reconnect=False, expected_generation=None
            )
            if probe.response_code >= 0:
                self._mark_cas_reply_verified()
                return False
            _LOGGER.debug("CHECK_CAS returned %d", probe.response_code)
        except (Error, OSError, struct.error) as exc:
            # No answer: the CAS closed or reset this socket after OUT_TRAN.
            _LOGGER.debug("CHECK_CAS got no answer: %r", exc)
        self._reconnect_after_failed_probe()
        return True

    def _reconnect_after_failed_probe(self) -> None:
        """Replace a CAS session that failed its OUT_TRAN probe, exactly once."""
        _LOGGER.debug(
            "CAS did not answer CHECK_CAS out of transaction; reconnecting to %s:%d",
            self._host,
            self._port,
        )
        self._drop_connection()
        self._invalidate_query_handles_for_reconnect()
        self._implicit_reconnect_suspended += 1
        try:
            self.connect()  # also restores explicit session state
            # Setup may itself end OUT_TRAN (the escape probe's rollback), and
            # that CAS may be recycled too: verify it before the pending request.
            if self._cas_status_unverified():
                probe = self._send_and_receive_locked(
                    CheckCasPacket(), allow_reconnect=False, expected_generation=None
                )
                if probe.response_code < 0:
                    raise OperationalError("replacement CAS session failed CHECK_CAS")
                self._mark_cas_reply_verified()
        except BaseException as exc:
            self._drop_connection()
            if isinstance(exc, Exception):
                raise OperationalError(
                    "CAS did not answer CHECK_CAS out of transaction and reconnecting failed"
                ) from exc
            raise
        finally:
            self._implicit_reconnect_suspended -= 1

    def _restore_session_state(self) -> None:
        """Re-emit session-level settings on a replacement physical session.

        Re-applies any session state that the caller has explicitly set
        on this connection (currently only ``autocommit``).  Settings the
        caller has never touched are left at the broker default to
        avoid spurious round-trips on reconnect.

        On failure the connection is torn down and the original cause is
        chained via ``raise ... from exc`` so the caller can diagnose
        the restore failure. **Any** exception raised by
        ``_send_and_receive`` — including parse-layer errors such as
        ``ValueError``, ``struct.error``, ``IndexError``, or
        ``UnicodeDecodeError`` — is treated as a restore failure so the
        connection is never left in a half-restored state.
        """
        if not self._autocommit_explicitly_set:
            return
        try:
            self._send_and_receive(
                SetDbParameterPacket(
                    parameter=CCIDbParam.AUTO_COMMIT,
                    value=1 if self._autocommit else 0,
                ),
                allow_reconnect=False,
            )
        except Exception as exc:
            self._drop_connection()
            raise OperationalError("failed to restore session state after reconnect") from exc

    def cursor(self) -> _cursor_module.Cursor:
        """Create and return a new cursor bound to this connection."""
        self._ensure_connected()
        from .cursor import Cursor

        cursor = Cursor(self)
        self._cursors.add(cursor)
        return cursor

    @property
    def autocommit(self) -> bool:
        """Return the current auto-commit mode."""
        self._ensure_connected()
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        """Set auto-commit mode and flush transaction state on the server.

        ``SET_DB_PARAMETER`` and its ``COMMIT`` must take effect on one CAS
        session (#551). The new value is recorded once ``SET_DB_PARAMETER``
        succeeds, so if the CAS is recycled before the ``COMMIT`` the
        reconnect restores the new value on the replacement session before the
        ``COMMIT`` is sent there. At most one session is replaced per call: a
        CAS already replaced for this call is not replaced again. If the
        ``COMMIT`` fails, the session is retired, the previous value is kept,
        and :class:`OperationalError` is raised with the cause chained.
        """
        self._ensure_connected()
        enabled = bool(value)
        with self._session_lock:
            generation = self._physical_generation
            self._close_schema_results()
            self._send_and_receive(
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
                self._send_and_receive(
                    CommitPacket(), allow_reconnect=self._physical_generation == generation
                )
            except BaseException as exc:
                self._autocommit, self._autocommit_explicitly_set = previous
                self._drop_connection()
                if isinstance(exc, Exception):
                    raise OperationalError("failed to commit the autocommit change") from exc
                raise
        _LOGGER.debug("autocommit=%s", enabled)

    def get_server_version(self) -> str:
        """Return the server engine version string."""
        self._ensure_connected()
        packet = self._send_and_receive(GetEngineVersionPacket(auto_commit=self._autocommit))
        version: str = packet.engine_version
        return version

    def get_last_insert_id(self) -> str | None:
        """Return the cached broker-reported auto-increment id as a string.

        Captured after INSERT, corresponding to the cursor's integer
        ``lastrowid`` snapshot, without querying the broker here. Commit,
        rollback, and non-INSERT statements preserve this observation; it
        does not prove that a row still exists or that the latest INSERT
        generated an identity. The broker may retain an earlier identity
        after an INSERT into a table without an auto-increment column.
        Only cursor operations with an INSERT server response refresh this
        snapshot; CALL, stored-procedure INSERTs, and out-of-band SQL do not.

        Returns:
            The captured id as a string, or ``None`` when unavailable.
            A new INSERT attempt or nonempty batch clears the previous id,
            as does discarding or replacing the physical connection.
        """
        self._ensure_connected()
        return self._last_insert_id

    def ping(self, reconnect: bool = True) -> bool:
        """Check if the CAS broker connection is alive.

        Uses the native ``CHECK_CAS`` function code (FC=32) which
        performs a lightweight network-level ping without executing SQL.

        Args:
            reconnect: If ``True`` and the connection is dead, attempt
                to reconnect before returning ``False``.

        Returns:
            ``True`` if the connection is alive, ``False`` otherwise.

        Contract: reconnect+session-restore is attempted **at most once**
        per ``ping()`` call. A restore failure tears the connection down
        and returns ``False`` rather than retrying. A negative ``CHECK_CAS``
        response closes the broken session even with ``reconnect=False``,
        as the async driver does.
        """
        with self._session_lock:
            return self._ping_locked(reconnect)

    def _ping_locked(self, reconnect: bool) -> bool:
        if not self._connected:
            if not reconnect:
                return False
            try:
                self._invalidate_query_handles_for_reconnect()
                _LOGGER.debug("ping: reconnecting")
                self.connect()  # also restores explicit session state
                return True
            except (OSError, Error):
                return False
        # OUT_TRAN is not a release signal. Probe this socket before deciding
        # whether an explicit recovery attempt is needed.
        try:
            packet = self._send_and_receive(CheckCasPacket(), allow_reconnect=False)
            healthy = packet.response_code >= 0
        except (InterfaceError, OperationalError, OSError, struct.error):
            healthy = False
        if healthy:
            self._mark_cas_reply_verified()
            return True
        # A failed CHECK_CAS confirms this session is broken: retire it even
        # without reconnect, as the async driver does, so no later request is
        # sent on it and nothing reconnects behind the caller's back.
        self._drop_connection()
        self._invalidate_query_handles_for_reconnect()
        if not reconnect:
            return False
        try:
            _LOGGER.debug("ping: reconnecting after CHECK_CAS failure")
            self.connect()  # also restores explicit session state
            return True
        except (OSError, Error):
            return False

    def create_lob(self, lob_type: int) -> Any:
        """Create a new LOB object on the server."""
        self._ensure_connected()
        from .lob import Lob

        return Lob.create(self, lob_type)

    def get_schema_info(
        self,
        schema_type: int,
        table_name: str = "",
        pattern_match_flag: int = 1,
        *,
        arg2: str | None = None,
    ) -> GetSchemaPacket:
        """Create an owned schema result; consume or explicitly close its packet."""
        self._ensure_connected()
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
            self._send_and_receive(packet)
        except BaseException:
            # A failed FC9 may already have allocated a handle whose metadata
            # could not be parsed. Never reuse that uncertain CAS session.
            self._drop_connection()
            raise
        self._register_schema_result(packet)
        return packet

    def fetch_schema_info(self, packet: GetSchemaPacket) -> list[tuple[Any, ...]]:
        """Eagerly read all schema rows and release their original CAS handle."""
        result = self._active_schema_result(packet)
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
                    self._send_and_receive(fetched, allow_reconnect=False)
                except OperationalError as exc:
                    if exc.code == 0:
                        # Driver-local framing/transport failures may leave an
                        # unread reply. Native errors have a negative CAS code.
                        self._drop_connection()
                    raise
                if (
                    not fetched.rows
                    or fetched.tuple_count != len(fetched.rows)
                    or len(rows) + len(fetched.rows) > result.count
                ):
                    raise OperationalError("inconsistent schema FETCH row count")
                rows.extend(fetched.rows)
        except BaseException as exc:
            if not isinstance(exc, Exception):
                self._drop_connection()
                raise
            try:
                self.close_schema_info(packet)
            except Exception:
                _LOGGER.warning("Failed to close schema result after FETCH failure", exc_info=True)
            raise
        self.close_schema_info(packet)
        return rows

    def close_schema_info(self, packet: GetSchemaPacket) -> None:
        """Abandon an owned schema result; closing a retired result is a no-op."""
        result = self._owned_schema_result(packet)
        if result is None:
            return
        try:
            self._send_and_receive(CloseQueryPacket(result.handle), allow_reconnect=False)
        except BaseException:
            self._drop_connection()
            raise
        self._schema_results.pop(packet, None)

    def _close_schema_results(self) -> None:
        for packet in list(self._schema_results):
            self.close_schema_info(packet)

    def __enter__(self) -> Self:
        """Enter context manager scope and return this connection."""
        self._ensure_connected()
        return self

    def __exit__(self, *args: Any) -> None:
        """Commit on success, rollback on exception, then close the connection.

        A body exception always propagates unchanged (#951): a session the
        failure already retired is not rolled back, and a failed rollback is
        logged and noted on the body exception instead of replacing it. A
        commit failure on a successful body still propagates.
        """
        exc_type, exc = args[0], args[1]
        try:
            if exc_type is None:
                self.commit()
            elif self._connected:
                try:
                    self.rollback()
                except Exception as rollback_error:
                    _note_context_rollback_failure(exc, rollback_error)
                finally:
                    # Interrupted before it was sent: close() must not commit the work.
                    self._text_uncommitted = False
        finally:
            self.close()

    def _create_socket(self, host: str, port: int) -> socket.socket:
        sock = socket.create_connection(
            (host, port),
            timeout=self._connect_timeout,
        )
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if self._read_timeout is not None:
            sock.settimeout(self._read_timeout)
        elif self._connect_timeout is not None:
            sock.settimeout(None)
        return sock

    def _wrap_ssl(self, sock: socket.socket, host: str) -> socket.socket:
        """Upgrade a plaintext CAS socket to TLS after the CUBRS handshake.

        CUBRID uses STARTTLS-style negotiation: the 10-byte handshake with
        the ``CUBRS`` magic is sent in plaintext, and only on a ``0`` reply
        is the same socket wrapped in TLS.  Wrapping earlier (TLS from
        byte 0) is rejected by the broker.

        The handshake is bounded by ``read_timeout``, or by 10 seconds when
        ``read_timeout`` is unset (the async ``ssl_handshake_timeout``
        default); the socket is blocking again afterwards in that case.
        """
        ssl_context = self._ssl_context
        if ssl_context is None:
            return sock
        bound_by_default = self._read_timeout is None
        try:
            if bound_by_default:
                # A peer that stalls mid-handshake must not block forever (#535).
                sock.settimeout(_DEFAULT_TLS_HANDSHAKE_TIMEOUT)
            ssl_sock = ssl_context.wrap_socket(sock, server_hostname=host)
        except (OSError, ssl_module.SSLError):
            try:
                sock.close()
            except OSError:
                pass
            raise
        if bound_by_default:
            # Requests after the handshake stay unbounded, as without TLS.
            ssl_sock.settimeout(None)
        return ssl_sock

    def _send_and_receive(
        self,
        packet: Any,
        *,
        allow_reconnect: bool = True,
        expected_generation: int | None = None,
        bound_generation: int | None = None,
    ) -> Any:
        """Send a framed CAS request and parse the framed response into ``packet``.

        CAS_INFO status 0 is OUT_TRAN, not a release signal. Keep the physical
        session after normal transaction boundaries; do not replay arbitrary
        requests on a different session after an uncertain transport failure.
        ``bound_generation`` is the physical generation parameterized SQL was
        rendered for; if the session changed since, the request is rejected
        before send so the caller can retry it (#471, #485).
        """
        with self._session_lock:
            self._send_and_receive_locked(
                packet,
                allow_reconnect=allow_reconnect,
                expected_generation=expected_generation,
                bound_generation=bound_generation,
            )
            self._finish_autocommit_call_locked(packet)
            self._commit_text_locked(packet)
            return packet

    def _finish_autocommit_call_locked(self, packet: Any) -> None:
        """Fetch the value of an autocommitted CALL, so that the CAS commits it.

        This runs under the same lock hold as the CALL, so no other thread can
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
                    self._send_and_receive_locked(
                        fetch, allow_reconnect=False, expected_generation=None
                    )
                except DataError as exc:
                    failures.append(exc)
                except DatabaseError:
                    if self._connected and self._transaction_is_open():
                        self._end_transaction_locked(RollbackPacket())
                    raise
            if self._transaction_is_open():
                self._end_transaction_locked(CommitPacket())
        except BaseException:
            if self._transaction_is_open():
                self._drop_connection()
            else:
                self._defer_call_close(packet)
            raise
        self._keep_call_value(packet, fetch, failures[0] if failures else None)

    def _commit_text_locked(self, packet: Any = None, *, closing: bool = False) -> None:
        """Commit an autocommitted text that the server left uncommitted, once it is read.

        This runs under the same lock hold as ``packet``, so no other thread can
        end the transaction in between. If the COMMIT fails, the session is
        retired: a later statement could otherwise commit work that was
        reported as failed.
        """
        if not self._text_needs_commit(packet, closing=closing):
            return
        try:
            self._end_transaction_locked(CommitPacket())
        except BaseException:
            if self._transaction_is_open():
                self._drop_connection()
            elif isinstance(packet, PrepareAndExecutePacket):
                self._defer_call_close(packet)
            raise
        if isinstance(packet, PrepareAndExecutePacket):
            self._retire_reply_handle(packet)

    def _commit_read_text(self) -> None:
        """Commit such a text after a cursor gave up its result."""
        with self._session_lock:
            self._commit_text_locked()

    def _end_transaction_or_drop_locked(self, packet: CommitPacket | RollbackPacket) -> None:
        """End the transaction for ``commit()`` or ``rollback()``.

        With autocommit on, a text of several statements can still wait for its
        COMMIT. If the request fails and the text is still open, the connection is
        closed: the next statement or ``close()`` would otherwise commit work that
        was reported as failed or that the caller wanted undone.
        """
        try:
            self._end_transaction_locked(packet)
        except BaseException:
            if self._text_uncommitted:
                self._drop_connection()
            raise

    def _end_transaction_locked(self, packet: CommitPacket | RollbackPacket) -> None:
        # Verify an OUT_TRAN CAS first: a replaced session has no schema or
        # query handles left to close on the dead transport.
        self._check_reconnect()
        self._close_schema_results()
        self._close_open_query_handles()
        self._send_and_receive(packet)
        self._invalidate_query_handles()

    def _validate_bound_generation(self, bound: int | None) -> None:
        """Reject SQL rendered for an earlier physical session before send."""
        if bound is not None and bound != self._physical_generation:
            raise OperationalError("CAS session replaced after parameter binding; retry operation")

    def _generation_for_binding(self) -> int:
        """Verify an OUT_TRAN CAS before SQL is bound, then return its generation.

        Probing (and, if needed, reconnecting) before binding renders literals
        for the session they will be sent on; the send-time ``bound_generation``
        fence then only rejects a replacement between bind and send.
        """
        with self._session_lock:
            self._check_reconnect()
            return self._physical_generation

    def _prepare_and_execute_array(
        self,
        owner: Any,
        sql: str,
        rows: tuple[tuple[_PreparedBinding, ...], ...],
        generation: int,
    ) -> ExecuteArrayPacket:
        """Send ``PREPARE`` and one ``EXECUTE_ARRAY`` on one session (#839).

        ``generation`` is the session the caller probed before resetting its
        state; a replacement since then rejects either request before send.
        The cursor ``owner`` takes the handle as soon as ``PREPARE`` returns,
        so every exit leaves it to the usual release paths (#488, #584).
        """
        with self._session_lock:
            auto_commit = self._autocommit
            _check_prepared_lobs(rows, self, generation, auto_commit)
            if auto_commit and self._schema_results:
                # Close them before PREPARE: FC21 would otherwise send their
                # CLOSE_REQ between the two, where no CHECK_CAS may run. A
                # reconnect here makes PREPARE fail its generation fence.
                self._close_schema_results()
            prepare = PreparePacket(sql, auto_commit=auto_commit)
            prepare.carries_deferred_closes = True
            self._send_and_receive(prepare, bound_generation=generation)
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
            self._send_and_receive(packet, allow_reconnect=False, bound_generation=generation)
            return packet

    def _send_and_receive_locked(
        self,
        packet: Any,
        *,
        allow_reconnect: bool,
        expected_generation: int | None,
        bound_generation: int | None = None,
    ) -> Any:
        if isinstance(packet, PrepareAndExecutePacket):
            packet._query_handle_retired = False
        self._validate_prepared_generation(expected_generation)
        self._validate_bound_generation(bound_generation)
        if self._check_reconnect(
            allow_reconnect=allow_reconnect
        ) and self._skip_request_after_reconnect(packet):
            return packet
        if self._socket is None:
            raise InterfaceError("connection is closed")
        self._validate_bound_generation(bound_generation)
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
            self._close_schema_results()
            # FC6 replies OUT_TRAN; verify the CAS again before auto-committing.
            if self._check_reconnect(
                allow_reconnect=allow_reconnect
            ) and self._skip_request_after_reconnect(packet):
                return packet
            if self._socket is None:
                raise InterfaceError("connection is closed")
            self._validate_bound_generation(bound_generation)

        request_socket = self._socket
        attempted_send = False
        response_complete = False
        deferred_count = 0
        try:
            # Every request on this connection uses its charset (#86); encoding
            # happens in write(), so an unencodable value sends nothing.
            packet.encoding = self._encoding
            if isinstance(packet, PrepareAndExecutePacket) or (
                isinstance(packet, PreparePacket) and packet.carries_deferred_closes
            ):
                # Release queued handles of this session with this request (#488).
                deferred_count, packet.deferred_close_handles = self._peek_deferred_closes()
            elif (
                isinstance(packet, CloseQueryPacket)
                and self._peek_boundary_deferred_close() == packet.query_handle
            ):
                # Like the PREPARE_AND_EXECUTE (FC41) branch above, the queued
                # handle leaves the queue only when this request is sent, so a
                # failure before sending keeps it. Here it is the oldest queued
                # handle, sent as an ordinary CLOSE_REQ at a transaction
                # boundary, so no extra wire argument is added.
                deferred_count = 1
            try:
                request_data = packet.write(self._cas_info)
            except struct.error as exc:
                raise DataError("parameter value too large to serialize into CAS request") from exc
            # RLock permits a same-thread packet.write() callback to reconnect.
            # Re-check immediately before bytes can leave this socket.
            self._validate_prepared_session(expected_generation, request_socket)
            attempted_send = True
            # Sent (or uncertain, which retires the session): never send them again.
            self._consume_deferred_closes(deferred_count)
            request_socket.sendall(request_data)
            self._validate_prepared_session(expected_generation, request_socket)
            if _LOGGER.isEnabledFor(logging.DEBUG):
                _LOGGER.debug("send: %d bytes", len(request_data))

            try:
                data_length_bytes = self._recv_exact(request_socket, DataSize.DATA_LENGTH)
                data_length = struct.unpack(">i", data_length_bytes)[0]
                self._validate_data_length(data_length)
                response_body = self._recv_exact(request_socket, data_length + DataSize.CAS_INFO)
            except OperationalError:
                # Incomplete framing leaves the next response boundary unknown.
                # Server-reported packet.parse errors do not retire a valid CAS.
                if expected_generation is None:
                    self._drop_connection()
                raise

            self._validate_prepared_session(expected_generation, request_socket)
            response_complete = True
            response_cas_info = response_body[: DataSize.CAS_INFO]
            if expected_generation is None:
                self._record_reply_cas_info(response_cas_info)
            self._retire_pooling_off_reply_handles(packet, response_body)

            try:
                packet.parse(response_body)
            except (ValueError, struct.error, IndexError, UnicodeDecodeError) as exc:
                if expected_generation is None:
                    self._drop_connection()
                elif self._prepared_session_is_current(expected_generation, request_socket):
                    self._discard_uncertain_prepared_session()
                raise OperationalError("malformed response from broker") from exc
            except Error as exc:
                if expected_generation is None:
                    raise
                if getattr(exc, "_cas_server_error", False):
                    self._validate_prepared_session(expected_generation, request_socket)
                    self._record_reply_cas_info(response_cas_info)
                    raise
                if self._prepared_session_is_current(expected_generation, request_socket):
                    self._discard_uncertain_prepared_session()
                raise OperationalError("malformed response from broker") from exc
            except Exception as exc:
                if expected_generation is None:
                    raise  # Preserve the ordinary parser's existing contract.
                if self._prepared_session_is_current(expected_generation, request_socket):
                    self._discard_uncertain_prepared_session()
                raise OperationalError("malformed response from broker") from exc
            self._validate_prepared_session(expected_generation, request_socket)
            if expected_generation is not None:
                self._record_reply_cas_info(response_cas_info)
            if _LOGGER.isEnabledFor(logging.DEBUG):
                _LOGGER.debug("recv: %d bytes", data_length + DataSize.CAS_INFO)
            return packet
        except OSError as exc:
            if response_complete and expected_generation is None:
                # Raised by a parse callback (json_deserializer) after the whole
                # reply was read: not a transport failure, the session is intact.
                raise
            if expected_generation is not None and not attempted_send:
                raise  # Local pre-byte failure cannot corrupt the broker reply.
            if expected_generation is None:
                if self._socket is request_socket:  # never a replacement session
                    self._drop_connection()
            elif self._prepared_session_is_current(expected_generation, request_socket):
                self._discard_uncertain_prepared_session()
            raise OperationalError("socket communication failed") from exc
        # Fail closed for any BaseException subclass after an attempted send.
        # codeql[py/catch-base-exception]
        except BaseException as exc:
            if (
                expected_generation is None
                and attempted_send
                and not response_complete
                and not isinstance(exc, Exception)
                and self._socket is request_socket
            ):
                # An interrupt while the reply is outstanding leaves it unread.
                self._discard_uncertain_prepared_session()
            elif (
                expected_generation is not None
                and attempted_send
                and (not response_complete or not isinstance(exc, Exception))
                and self._prepared_session_is_current(expected_generation, request_socket)
            ):
                self._discard_uncertain_prepared_session()
            raise

    def _prepared_session_is_current(self, expected: int, request_socket: socket.socket) -> bool:
        return (
            self._connected
            and expected == self._physical_generation
            and self._socket is request_socket
        )

    def _validate_prepared_session(
        self, expected: int | None, request_socket: socket.socket
    ) -> None:
        self._validate_prepared_generation(expected)
        if expected is not None and not self._prepared_session_is_current(expected, request_socket):
            raise OperationalError("prepared physical session changed during request")

    def _discard_uncertain_prepared_session(self) -> None:
        """Best-effort retirement without replacing the request's primary error."""
        try:
            self._drop_connection()
        # Preserve the primary request failure even for nonstandard BaseException.
        # codeql[py/catch-base-exception]
        except BaseException:
            _LOGGER.warning("Failed to discard uncertain prepared session", exc_info=True)
            self._connected = False
            try:
                self._safe_close_socket()
            # codeql[py/catch-base-exception]
            except BaseException:
                _LOGGER.warning("Failed to close uncertain prepared socket", exc_info=True)
            try:
                self._invalidate_query_handles()
            # codeql[py/catch-base-exception]
            except BaseException:
                _LOGGER.warning(
                    "Failed to invalidate cursors after prepared failure", exc_info=True
                )

    def _validate_prepared_generation(self, expected: int | None) -> None:
        if expected is None:
            return
        if type(expected) is not int:
            raise InterfaceError("invalid prepared session generation")
        if expected != self._physical_generation:
            raise OperationalError("prepared handle belongs to an earlier physical session")

    def _recv_exact(self, sock: socket.socket, size: int) -> bytearray:
        """Receive exactly ``size`` bytes from the socket."""
        buf = bytearray(size)
        view = memoryview(buf)
        pos = 0
        while pos < size:
            n = sock.recv_into(view[pos:], size - pos)
            if n == 0:
                raise OperationalError("connection lost during receive")
            pos += n
        return buf


# Define Connection before its type-only cursor dependency.
if TYPE_CHECKING:
    from . import cursor as _cursor_module
