"""PEP 249 cursor implementation for pycubrid."""

from __future__ import annotations

import contextlib
import logging
import re
import time
from typing import TYPE_CHECKING, Any, Sequence, Self

from .constants import CUBRIDStatementType
from ._cursor_common import (
    CALL_STATEMENT_TYPES,
    CursorParamsMixin,
    DescriptionItem,
    DML_BATCH_VERBS,
    check_prepared_batch_operation,
    extract_first_keyword,
    _batch_failure,
    split_on_placeholders,
    warn_nonpositive_fetch_size,
)
from .exceptions import (
    DataError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)

from .protocol import (
    BatchExecutePacket,
    CloseQueryPacket,
    ColumnMetaData,
    FetchPacket,
    GetLastInsertIdPacket,
    PrepareAndExecutePacket,
    _PreparedLob,
    _encode_prepared_rows,
)
from .lob import Lob

if TYPE_CHECKING:
    from .connection import Connection

    _CursorBase = CursorParamsMixin[Connection]
else:
    _CursorBase = CursorParamsMixin

# Backward-compatible aliases for external imports.
_DML_BATCH_VERBS = DML_BATCH_VERBS
_extract_first_keyword = extract_first_keyword
_split_on_placeholders = split_on_placeholders

_LOGGER = logging.getLogger(__name__)

# Identifier validation for stored procedure names (prevents SQL injection in callproc).
_IDENTIFIER_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)*")


class Cursor(_CursorBase):
    """Database cursor implementing the DB-API 2.0 cursor interface."""

    _connection: Connection

    def __init__(self, connection: Connection) -> None:
        """Initialize a cursor bound to a connection."""
        self._connection = connection
        self._closed = False
        self._description: tuple[DescriptionItem, ...] | None = None
        self._rowcount: int = -1
        self._arraysize: int = 1
        self._query_handle: int | None = None
        # Physical session generation the query handle was opened on (#488).
        self._handle_generation = 0
        self._columns: list[ColumnMetaData] = []
        self._rows: list[tuple[Any, ...]] = []
        self._row_index: int = 0
        self._fetched_count: int = 0  # total rows fetched from server (absolute position)
        # DataError raised by a fetch page of the current result set (#507).
        self._page_error: DataError | None = None
        self._statement_type: int = 0
        self._total_tuple_count: int = 0
        self._lastrowid: int | None = None
        self._fetch_size: int = connection._fetch_size
        self._timing = connection._timing
        self._invalidated_by_reconnect: bool = False
        # Ordered (count, error code, message) per row of the last
        # executemany(prepared=True); kept for per-row reporting (#839, #841).
        self._batch_row_results: tuple[tuple[int, int, str], ...] | None = None

    @property
    def description(self) -> tuple[DescriptionItem, ...] | None:
        """Return result-set metadata for the last executed statement."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Return number of rows affected by the last execute call."""
        return self._rowcount

    @property
    def lastrowid(self) -> int | None:
        """Return the last generated identifier for an INSERT statement."""
        return self._lastrowid

    @property
    def arraysize(self) -> int:
        """Return the default number of rows for fetchmany."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        """Set the default number of rows for fetchmany."""
        if type(value) is not int or value < 1:
            raise ProgrammingError("arraysize must be a positive integer")
        self._arraysize = value

    @property
    def fetch_size(self) -> int:
        """Return the server-side fetch batch size for this cursor.

        This controls how many rows are requested from the CAS broker per
        network round-trip.  Defaults to the connection-level setting.
        """
        return self._fetch_size

    @fetch_size.setter
    def fetch_size(self, value: int) -> None:
        """Set the server-side fetch batch size for this cursor.

        Args:
            value: Number of rows per server fetch (must be >= 1).
        """
        if type(value) is not int or value < 1:
            raise ProgrammingError("fetch_size must be an integer >= 1")
        self._fetch_size = value

    def __del__(self) -> None:
        # A cursor dropped without close() releases its handle later (#488).
        connection = getattr(self, "_connection", None)
        if connection is None:
            return
        try:
            connection._defer_dropped_cursor_close(self)
        except Exception:  # noqa: BLE001 - e.g. interpreter shutdown; never raise from __del__
            with contextlib.suppress(Exception):  # logging may be torn down too
                _LOGGER.debug("Could not queue a collected cursor's handle", exc_info=True)

    def _release_handle(self) -> None:
        """Release the current result's handle before a new request (#488).

        Deferred to the next ``PREPARE_AND_EXECUTE`` when the connection allows
        it, otherwise closed now with ``CLOSE_REQ``.
        """
        handle = self._query_handle
        if handle is None:
            return
        if not self._connection._defer_close(handle, self._handle_generation):
            self._connection._send_and_receive(CloseQueryPacket(handle))
        self._query_handle = None

    def close(self) -> None:
        """Close the cursor and release the active query handle if present."""
        if self._closed:
            return
        _LOGGER.debug("cursor.close (handle=%s)", self._query_handle)
        try:
            handle = self._query_handle
            if handle is not None:
                self._connection._ensure_connected()
                if not self._connection._defer_close(handle, self._handle_generation):
                    self._connection._send_and_receive(CloseQueryPacket(handle))
        except (InterfaceError, OperationalError, OSError):
            pass
        finally:
            self._query_handle = None
            self._closed = True
            self._invalidated_by_reconnect = False
            self._connection._cursors.discard(self)

    def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | None = None,
    ) -> Cursor:
        """Prepare and execute a SQL statement."""
        self._check_closed()
        self._connection._ensure_connected()

        if re.match(r"INSERT\b", extract_first_keyword(operation)):
            self._connection._last_insert_id = None
            self._lastrowid = None

        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()

        # In autocommit the CLOSE_REQ rides on this execute's request (#488).
        self._release_handle()

        # Once the previous query is closed, a failed execute has no result set.
        self._description = None
        self._columns = []
        self._rows = []
        self._row_index = 0
        self._fetched_count = 0
        self._page_error = None
        self._total_tuple_count = 0
        self._rowcount = -1
        self._lastrowid = None
        self._batch_row_results = None

        sql = operation
        bound_generation = None
        if parameters is not None:
            bound_generation = self._connection._generation_for_binding()
            sql = self._bind_parameters(operation, parameters)

        packet = PrepareAndExecutePacket(
            sql=sql,
            auto_commit=self._connection.autocommit,
            protocol_version=self._connection._protocol_version,
            decode_collections=self._connection._decode_collections,
            json_deserializer=self._connection._json_deserializer,
        )
        try:
            if bound_generation is None:
                self._connection._send_and_receive(packet)
            else:
                self._connection._send_and_receive(packet, bound_generation=bound_generation)
        except DataError:
            # A row value failed to decode after the whole reply was read, so
            # the session is intact (#492). Own the reply's handle only if an
            # automatic transaction boundary did not already free it (#584).
            self._query_handle = (
                None if packet._query_handle_retired else packet.query_handle or None
            )
            self._handle_generation = self._connection._physical_generation
            raise
        # Cleared only now: a reconnect before this send flags every cursor.
        self._invalidated_by_reconnect = False
        if _LOGGER.isEnabledFor(logging.DEBUG):
            _LOGGER.debug(
                "execute: type=%d cols=%d rows=%d",
                packet.statement_type,
                packet.column_count,
                packet.total_tuple_count,
            )

        self._query_handle = None if packet._query_handle_retired else packet.query_handle
        self._handle_generation = self._connection._physical_generation
        self._statement_type = packet.statement_type
        self._columns = list(packet.columns)
        self._description = self._build_description(self._columns)
        self._total_tuple_count = packet.total_tuple_count
        self._rows = list(packet.rows)
        self._row_index = 0
        self._fetched_count = len(packet.rows)
        self._page_error = None
        self._lastrowid = None

        if packet.statement_type == CUBRIDStatementType.SELECT:
            self._rowcount = -1
        elif packet.result_infos:
            self._rowcount = packet.result_infos[0].result_count
        else:
            self._rowcount = -1

        if packet.statement_type in CALL_STATEMENT_TYPES and self._connection.autocommit:
            self._finish_autocommit_call()

        if packet.statement_type == CUBRIDStatementType.INSERT:
            self._connection._last_insert_id = None
            try:
                lid_packet = GetLastInsertIdPacket()
                self._connection._send_and_receive(lid_packet)
                if lid_packet.last_insert_id:
                    self._lastrowid = int(lid_packet.last_insert_id)
                    self._connection._last_insert_id = lid_packet.last_insert_id
            except (InterfaceError, OperationalError, OSError, TypeError, ValueError) as exc:
                _LOGGER.debug("lastrowid retrieval failed: %s", exc)
                self._lastrowid = None

        if _timing is not None:
            _timing.record_execute(time.perf_counter_ns() - _start)

        return self

    def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any]],
        *,
        prepared: bool = False,
    ) -> Cursor:
        """Execute the same operation repeatedly with multiple parameter sets.

        For DML statements (INSERT, UPDATE, DELETE, MERGE) the driver renders
        all parameter sets into complete SQL strings and sends them as a
        single batch request via ``BatchExecutePacket``, reducing N network
        round-trips to one.  SELECT statements fall back to the per-row loop
        to preserve cursor result-set semantics.

        With ``prepared=True`` an INSERT, UPDATE, DELETE or MERGE is sent as
        one ``PREPARE`` and one ``EXECUTE_ARRAY`` request carrying every row's
        values as typed host variables (#839). Every row is encoded before
        anything is sent; other statements raise ``NotSupportedError``. See
        ``docs/API_REFERENCE.md`` for the accepted types and semantics.
        """
        _timing = self._timing
        if _timing is None:
            return self._executemany(operation, seq_of_parameters, prepared)
        # One successful call is one execute in TimingStats, whatever the path
        # (#899): the per-row execute() calls of the loop path are part of it.
        _start = time.perf_counter_ns()
        self._timing = None
        try:
            self._executemany(operation, seq_of_parameters, prepared)
        finally:
            self._timing = _timing
        _timing.record_execute(time.perf_counter_ns() - _start)
        return self

    def _executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any]],
        prepared: bool,
    ) -> Cursor:
        self._check_closed()
        if type(prepared) is not bool:
            raise ProgrammingError("prepared must be True or False")
        if prepared:
            self._executemany_prepared(operation, seq_of_parameters)
            return self
        if not seq_of_parameters:
            self._release_handle()
            self._description = None
            self._columns = []
            self._rows = []
            self._row_index = 0
            self._fetched_count = 0
            self._page_error = None
            self._statement_type = 0
            self._total_tuple_count = 0
            self._invalidated_by_reconnect = False
            self._rowcount = 0
            self._lastrowid = None
            self._batch_row_results = None
            return self

        # Use DML whitelist: only batch for known DML verbs.
        first_word = _extract_first_keyword(operation)
        is_dml = first_word in _DML_BATCH_VERBS

        if not is_dml:
            return self._executemany_loop(operation, seq_of_parameters)

        # --- DML batch path: render + single RPC --------------------------
        # Release the previous result first (as execute() does): its CLOSE_REQ
        # can end OUT_TRAN, and the pre-bind check must run after it (#485).
        self._release_handle()
        bound_generation = self._connection._generation_for_binding()
        sql_list = self._bind_parameter_sets(operation, seq_of_parameters)
        _LOGGER.debug("executemany: batch_size=%d", len(sql_list))
        self._executemany_batch(sql_list, None, bound_generation=bound_generation)
        return self

    def _bind_prepared_lob(self, value: Any) -> _PreparedLob | None:
        """Return a ``Lob`` of this connection as a typed bind, else ``None``."""
        if not issubclass(type(value), Lob):
            return None
        # getattr: a subclass that skipped Lob.__init__() is refused, not crashed on.
        if getattr(value, "_closed", True):
            raise InterfaceError("LOB is closed")
        if getattr(value, "_connection", None) is not self._connection:
            raise InterfaceError("LOB binding belongs to another connection")
        if self._connection._autocommit:
            raise NotSupportedError(
                "LOB values require autocommit off in executemany(prepared=True)"
            )
        generation = getattr(value, "_generation", None)
        if type(generation) is not int:
            raise InterfaceError("LOB binding belongs to another physical session")
        lob_type = getattr(value, "_lob_type", None)
        handle = getattr(value, "_lob_handle", None)
        if not isinstance(lob_type, int) or not isinstance(handle, bytes):
            raise InterfaceError("invalid LOB handle")
        # _PreparedLob checks the type code and the handle framing.
        return _PreparedLob(lob_type, handle, self._connection, generation)

    def _executemany_prepared(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any]],
    ) -> None:
        """Run ``executemany(prepared=True)``: PREPARE + EXECUTE_ARRAY (#839)."""
        connection = self._connection
        sql = check_prepared_batch_operation(operation)
        connection._check_encodable("SQL", sql)
        rows = _encode_prepared_rows(
            seq_of_parameters, connection._encoding, self._bind_prepared_lob
        )
        if not rows:
            self.executemany(sql, ())
            return
        connection._ensure_connected()
        # Release the previous result first, then probe, as the literal batch does (#485).
        self._release_handle()
        generation = connection._generation_for_binding()
        self._clear_result_for_batch()
        connection._last_insert_id = None
        _LOGGER.debug("executemany(prepared=True): batch_size=%d", len(rows))
        packet = connection._prepare_and_execute_array(self, sql, rows, generation)
        self._invalidated_by_reconnect = False
        self._batch_row_results = packet.row_results
        if packet.errors:
            # A reply that stops early ends with the ER_INTERRUPTED row; raise
            # that, so the caller learns the later rows did not run.
            raise _batch_failure(
                packet.row_results,
                packet.errors,
                packet.errors[-1] if packet.interrupted else packet.errors[0],
                packet.protocol_version,
            )
        self._rowcount = sum(count for count, _code, _message in packet.row_results)

    def _executemany_loop(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any]],
    ) -> Cursor:
        """Fallback per-row execution loop (used for SELECT in executemany)."""
        total_rowcount = 0
        has_non_select = False

        for params in seq_of_parameters:
            self.execute(operation, params)
            if self._statement_type != CUBRIDStatementType.SELECT and self._rowcount >= 0:
                total_rowcount += self._rowcount
                has_non_select = True

        if has_non_select:
            self._rowcount = total_rowcount

        return self

    def executemany_batch(
        self,
        sql_list: list[str],
        auto_commit: bool | None = None,
    ) -> list[tuple[int, int]]:
        """Execute multiple SQL statements in a single batch request."""
        return self._executemany_batch(sql_list, auto_commit, bound_generation=None)

    def _executemany_batch(
        self,
        sql_list: list[str],
        auto_commit: bool | None,
        *,
        bound_generation: int | None,
    ) -> list[tuple[int, int]]:
        self._check_closed()
        self._connection._ensure_connected()

        self._release_handle()

        if sql_list:
            self._connection._last_insert_id = None

        if auto_commit is None:
            auto_commit = self._connection.autocommit

        packet = BatchExecutePacket(
            sql_list=sql_list,
            auto_commit=auto_commit,
            protocol_version=self._connection._protocol_version,
        )
        self._clear_result_for_batch()

        # A failed transport or response parse must not expose prior results.
        if bound_generation is None:
            self._connection._send_and_receive(packet)
        else:
            self._connection._send_and_receive(packet, bound_generation=bound_generation)

        # Raise on per-statement batch failures (issue #186), with every
        # row's outcome attached to the exception (#841).
        if packet.errors:
            raise _batch_failure(
                packet.row_results, packet.errors, packet.errors[0], packet.protocol_version
            )

        if packet.results:
            self._rowcount = sum(count for _, count in packet.results)
        else:
            self._rowcount = 0

        return packet.results

    def fetchone(self) -> tuple[Any, ...] | None:
        """Fetch the next row of a query result set."""
        self._check_closed()
        self._check_result_set()

        if self._row_index >= len(self._rows):
            if not self._next_page([]):
                return None

        row = self._rows[self._row_index]
        self._row_index += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Fetch the next set of rows of a query result."""
        self._check_closed()
        self._check_result_set()
        fetch_size = self.arraysize if size is None else size
        if type(fetch_size) is not int:
            raise ProgrammingError("size must be an integer")
        if fetch_size <= 0:
            warn_nonpositive_fetch_size()
            return []

        rows: list[tuple[Any, ...]] = []
        remaining = fetch_size
        while remaining > 0:
            available = len(self._rows) - self._row_index
            if available <= 0:
                if not self._next_page(rows):
                    break
                available = len(self._rows) - self._row_index

            take = min(available, remaining)
            end = self._row_index + take
            rows.extend(self._rows[self._row_index : end])
            self._row_index = end
            remaining -= take
        return rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Fetch all remaining rows of a query result."""
        self._check_closed()
        self._check_result_set()

        rows: list[tuple[Any, ...]] = []
        while True:
            available = len(self._rows) - self._row_index
            if available > 0:
                # A wholly unread page needs no temporary slice of row references.
                if self._row_index == 0:
                    rows.extend(self._rows)
                else:
                    rows.extend(self._rows[self._row_index :])
                self._row_index = len(self._rows)
            if not self._next_page(rows):
                break
        # All rows consumed — release the buffer to free memory.
        self._rows = []
        self._row_index = 0
        return rows

    def setinputsizes(self, sizes: Any) -> None:
        """DB-API no-op for input size hints."""
        _ = sizes

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """DB-API no-op for output size hints."""
        _ = (size, column)

    def callproc(self, procname: str, parameters: Sequence[Any] = ()) -> Sequence[Any]:
        """Call a stored procedure and return the original parameters."""
        if not _IDENTIFIER_RE.fullmatch(procname):
            raise ProgrammingError(f"Invalid stored procedure name: {procname!r}")
        placeholders = ", ".join(["?"] * len(parameters))
        if placeholders:
            sql = "CALL %s(%s)" % (procname, placeholders)
        else:
            sql = "CALL %s()" % procname
        self.execute(sql, parameters)
        return parameters

    def nextset(self) -> None:
        """Not supported — CUBRID does not have multiple result sets."""
        self._check_closed()
        raise NotSupportedError("CUBRID does not support multiple result sets")

    def __iter__(self) -> Self:
        """Return the cursor itself as an iterator over rows."""
        return self

    def __next__(self) -> tuple[Any, ...]:
        """Return the next row or raise StopIteration."""
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> Self:
        """Enter context manager scope with this cursor."""
        self._check_closed()
        return self

    def __exit__(self, *args: object) -> None:
        """Close the cursor when leaving context manager scope."""
        _ = args
        self.close()

    def _check_closed(self) -> None:
        if self._closed:
            raise InterfaceError("Cursor is closed")

    def _check_result_set(self) -> None:
        if self._description is None:
            raise InterfaceError("No result set available")

    def _finish_autocommit_call(self) -> None:
        """Fetch the value of a CALL or EVALUATE, so that its work is committed.

        The CAS commits an autocommitted CALL only when its value has been sent,
        and it sends the value only in reply to a FETCH. Without this request the
        work of a procedure whose value nobody fetches is rolled back when the
        connection closes. A value that cannot be decoded raises from the caller's
        own fetch, because the CALL itself succeeded.
        """
        try:
            self._next_page([])
        except DataError:
            _LOGGER.debug("the value of an autocommitted CALL cannot be decoded")
        connection = self._connection
        if connection._cas_info[0] != connection._CAS_INFO_STATUS_INACTIVE:
            connection.commit()

    def _next_page(self, collected: list[tuple[Any, ...]]) -> bool:
        """Load the next page for a fetch call that has ``collected`` rows so far.

        A page that raises ``DataError`` was read in full, so the session stays
        usable and the cursor keeps its handle (#492, #512), but the page
        cannot be returned. The fetch call raises, and the rows it had
        collected stay buffered: the next fetch calls return them without
        contacting the server. After that every fetch raises the same
        ``DataError`` until the cursor executes again or closes, so no row
        past the failing page is returned (#507). The page is not requested
        again: in autocommit mode the CAS may already have closed the result
        after sending its last page.
        """
        if self._page_error is not None:
            if collected:
                return False
            raise self._page_error.with_traceback(None)
        try:
            return self._fetch_more_rows()
        except DataError as exc:
            self._rows = collected
            self._row_index = 0
            self._page_error = exc
            raise

    def _fetch_more_rows(self) -> bool:
        if self._query_handle is None:
            if self._invalidated_by_reconnect and self._fetched_count < self._total_tuple_count:
                raise OperationalError(
                    "result set lost due to broker reconnect mid-fetch; "
                    "re-execute the query to continue"
                )
            if self._fetched_count < self._total_tuple_count:
                raise InterfaceError(
                    "result set invalidated before all rows were fetched; "
                    "re-execute the query to continue"
                )
            return False

        if self._fetched_count >= self._total_tuple_count:
            return False

        _timing = self._timing
        _start = 0
        if _timing is not None:
            _start = time.perf_counter_ns()

        packet = FetchPacket(
            self._query_handle,
            self._fetched_count,
            fetch_size=self._fetch_size,
            columns=self._columns,
            statement_type=self._statement_type,
            decode_collections=self._connection._decode_collections,
            json_deserializer=self._connection._json_deserializer,
        )
        self._connection._send_and_receive(packet)

        if _timing is not None:
            _timing.record_fetch(time.perf_counter_ns() - _start)

        if not packet.rows:
            return False

        # Replace the buffer entirely instead of extending.
        # _fetch_more_rows is only called when all buffered rows have been
        # consumed (verified in fetchone/fetchmany/fetchall), so replacing
        # is safe and keeps memory bounded by the fetch page size.
        self._rows = list(packet.rows)
        self._row_index = 0
        self._fetched_count += len(packet.rows)
        if _LOGGER.isEnabledFor(logging.DEBUG):
            _LOGGER.debug(
                "fetch: got %d rows (fetched=%d/%d)",
                len(packet.rows),
                self._fetched_count,
                self._total_tuple_count,
            )
        return True
