"""An autocommitted text of several statements is committed once it is read.

The CAS leaves the transaction open after a text such as ``INSERT ...; SELECT 1``
or ``SELECT 1; INSERT ...``, also when the last row has been fetched.
"""

from __future__ import annotations

import asyncio
import gc
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from pycubrid.constants import CUBRIDDataType as T
from pycubrid.constants import CUBRIDStatementType
from pycubrid.exceptions import DatabaseError, InterfaceError, OperationalError

from .helpers.cas_reply import Column, ResultSet, int_
from .helpers.fault_broker import build_open_db_body, framed
from .helpers.replay_broker import (
    IN_TRAN,
    OPEN_DB,
    OUT_TRAN,
    ReplayBroker,
    Reply,
    Request,
    Result,
    Session,
    cas_info,
    error_body,
    execute_body,
    ok_body,
    run_replay_broker,
    with_status,
)
from .test_deferred_close import _Driver

_INSERT_FIRST = "INSERT INTO t VALUES (1); SELECT 1"
_SELECT_FIRST = "SELECT i FROM n; INSERT INTO t VALUES (1)"
_EMPTY_FIRST = "SELECT i FROM n WHERE i < 0; INSERT INTO t VALUES (1)"
_LARGE = "SELECT i FROM large"
_INT = (Column("i", T.INT, precision=10),)
_INSERT = ResultSet("insert", (), ((),), statement_type=CUBRIDStatementType.INSERT)
_ROWS = ResultSet("rows", _INT, tuple((int_(i),) for i in range(5)))
_EXPECTED = [(i,) for i in range(5)]
_TEXTS = {
    _INSERT_FIRST: (_INSERT, CUBRIDStatementType.SELECT),
    _SELECT_FIRST: (_ROWS, CUBRIDStatementType.INSERT),
    _EMPTY_FIRST: (ResultSet("empty", _INT, ()), CUBRIDStatementType.INSERT),
}
_COMMIT, _ROLLBACK = b"\x01", b"\x02"

ASYNC = pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
POOLING = pytest.mark.parametrize("pooling", [True, False], ids=["pooling", "no_pooling"])
ENDINGS = pytest.mark.parametrize("ending", ["execute", "fetch", "cursor", "reuse", "connection"])


def _script(end_tran: Reply | None = None) -> Callable[[Request, Session], Reply | None]:
    """Answer like CAS: only a COMMIT ends the transaction of one of ``_TEXTS``."""

    def script(request: Request, session: Session) -> Reply | None:
        if request.function == "PREPARE_AND_EXECUTE" and request.sql in _TEXTS:
            rs, later = _TEXTS[request.sql]
            handle = session.allocate_handle()
            session.results[handle] = Result(rs, 0)
            session.status = IN_TRAN
            body = execute_body(rs, handle=handle, inline=0, later_statements=[later])
            return Reply(with_status(body, IN_TRAN))
        if request.function == "END_TRAN" and session.status == IN_TRAN:
            return end_tran
        if request.function == "GET_LAST_INSERT_ID":
            return Reply(ok_body(session.status) + b"\x00\x00\x00\x00")  # no value
        return None

    return script


def _broker(
    end_tran: Reply | None = None, *, pooling: bool = True, lose_close: bool = False
) -> Any:
    """``lose_close``: the first session ends at CLOSE_REQ, and OPEN_DATABASE is IN_TRAN, as live."""
    answer = _script(end_tran)

    def script(request: Request, session: Session) -> Reply | None:
        if lose_close and request.function == OPEN_DB:
            body = build_open_db_body(cas_info=cas_info(IN_TRAN), statement_pooling=int(pooling))
            return Reply(raw=framed(body))
        if lose_close and session.number == 0 and request.function == "CLOSE_REQ_HANDLE":
            return Reply(close=True)
        return answer(request, session)

    return run_replay_broker(
        script,
        results={_LARGE: (_ROWS, 2)},
        statement_pooling=int(pooling),
        free_on_autocommit=True,
    )


def _ends(broker: ReplayBroker) -> list[bytes]:
    """The END_TRAN requests since the first statement."""
    requests = broker.requests
    first = next(i for i, r in enumerate(requests) if r.function == "PREPARE_AND_EXECUTE")
    return [r.args[0] for r in requests[first:] if r.function == "END_TRAN"]


def _finish(d: _Driver, ending: str) -> None:
    """Run a text and give up its result in one of the ways that must commit it."""
    cursor = d.cursor()
    d.execute(cursor, _INSERT_FIRST if ending == "execute" else _SELECT_FIRST)
    if ending == "fetch":
        d.run(cursor.fetchall())
    elif ending == "cursor":
        d.close(cursor)
    elif ending == "reuse":
        d.execute(cursor, "SELECT 1")
    elif ending == "connection":
        d.run(d.conn.close())


@ASYNC
@POOLING
def test_a_text_without_rows_is_committed_by_execute(asynchronous: bool, pooling: bool) -> None:
    with _broker(pooling=pooling) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            for count, sql in enumerate((_INSERT_FIRST, _EMPTY_FIRST), 1):
                d.execute(cursor, sql)
                assert _ends(broker) == [_COMMIT] * count
            assert d.run(cursor.fetchall()) == []
            assert d.select(d.cursor()) == [(1,)]
            assert len(_ends(broker)) == 2
        finally:
            d.teardown()


@ASYNC
@POOLING
def test_a_text_with_rows_is_committed_after_the_last_page(
    asynchronous: bool, pooling: bool
) -> None:
    with _broker(pooling=pooling) as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            cursor = d.cursor()
            d.execute(cursor, _SELECT_FIRST)
            assert d.run(cursor.fetchmany(4)) == _EXPECTED[:4]
            assert _ends(broker) == []
            assert d.run(cursor.fetchone()) == _EXPECTED[4]
            assert _ends(broker) == [_COMMIT]
            assert d.run(cursor.fetchone()) is None
            assert _ends(broker) == [_COMMIT]
        finally:
            d.teardown()


@ASYNC
@ENDINGS
def test_each_way_to_finish_a_text_commits_it_once(asynchronous: bool, ending: str) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            _finish(d, ending)
        finally:
            d.teardown()
        assert _ends(broker) == [_COMMIT]
        functions = [r.function for r in broker.requests]
        if ending == "reuse":  # the next statement could fail and roll the text back
            statements = [i for i, r in enumerate(broker.requests) if r.sql]
            assert functions.index("END_TRAN", statements[0]) < statements[1]


@ASYNC
@ENDINGS
@pytest.mark.parametrize(
    "reply",
    [Reply(error_body(IN_TRAN, -10, "refused")), Reply(close=True)],
    ids=["refused", "lost"],
)
def test_a_failed_commit_reaches_the_caller(asynchronous: bool, ending: str, reply: Reply) -> None:
    with _broker(reply) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            with pytest.raises(DatabaseError if reply.body else OperationalError):
                _finish(d, ending)
            # A later statement could commit work that was reported as failed.
            with pytest.raises(InterfaceError):
                d.cursor()
        finally:
            d.teardown()
        assert _ends(broker) == [_COMMIT]
        sql = [r.sql for r in broker.requests if r.sql]
        assert len(sql) == 1  # nothing is sent again


@ASYNC
def test_a_connection_lost_while_closing_the_cursor_reaches_the_caller(asynchronous: bool) -> None:
    # Without pooling, cursor.close() sends a CLOSE_REQ before the COMMIT.
    with _broker(pooling=False, lose_close=True) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor, other = d.cursor(), d.cursor()
            d.execute(cursor, _SELECT_FIRST)
            with pytest.raises(OperationalError):
                d.close(cursor)
            d.close(cursor)  # closed, and the loss is reported once
            d.close(other)
        finally:
            d.teardown()
        assert _ends(broker) == []


@ASYNC
def test_a_connection_lost_while_closing_a_cursor_with_no_open_text_is_ignored(
    asynchronous: bool,
) -> None:
    with _broker(pooling=False, lose_close=True) as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            cursor = d.cursor()
            d.execute(cursor, _LARGE)
            d.close(cursor)
        finally:
            d.teardown()
        assert broker.requests[-1].function == "CLOSE_REQ_HANDLE"


@ASYNC
def test_a_commit_that_the_server_answered_with_a_rollback_keeps_the_session(
    asynchronous: bool,
) -> None:
    with _broker(Reply(error_body(OUT_TRAN, -10, "refused"))) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            with pytest.raises(DatabaseError, match="refused"):
                d.execute(d.cursor(), _INSERT_FIRST)
        finally:
            d.teardown()


@ASYNC
def test_the_commit_waits_for_another_cursor_that_still_reads(asynchronous: bool) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            reader, writer = d.cursor(), d.cursor()
            d.execute(reader, _SELECT_FIRST)
            assert d.run(reader.fetchone()) == (0,)
            d.execute(writer, _INSERT_FIRST)
            assert _ends(broker) == []
            assert d.run(reader.fetchall()) == _EXPECTED[1:]
            assert _ends(broker) == [_COMMIT]
        finally:
            d.teardown()


@ASYNC
def test_a_result_that_the_server_closed_does_not_delay_the_commit(asynchronous: bool) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            reader, writer = d.cursor(), d.cursor()
            d.execute(reader, _LARGE)  # two of five rows
            d.select(writer)  # commits, and closes the result of reader
            d.execute(writer, _INSERT_FIRST)
            assert _ends(broker) == [_COMMIT]
        finally:
            d.teardown()


@ASYNC
@POOLING
@pytest.mark.parametrize("pending", ["collected cursor", "schema result"])
def test_the_commit_waits_for_a_new_select_that_has_rows_to_fetch(
    asynchronous: bool, pooling: bool, pending: str
) -> None:
    with _broker(pooling=pooling) as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            cursor = d.cursor()
            d.execute(cursor, _SELECT_FIRST)
            if pending == "schema result":  # it delays the COMMIT until the next statement
                d.run(d.conn.get_schema_info(1))
                d.run(cursor.fetchall())
            del cursor
            gc.collect()
            assert _ends(broker) == []
            reader = d.cursor()
            d.execute(reader, _LARGE)  # two of five rows
            assert _ends(broker) == []
            assert d.run(reader.fetchall()) == _EXPECTED  # the last page commits both
            assert _ends(broker) == []
            assert d.conn._cas_info[0] == OUT_TRAN
        finally:
            d.teardown()


@ASYNC
def test_a_large_select_sends_no_commit(asynchronous: bool) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, True, {"fetch_size": 2})
        try:
            cursor = d.cursor()
            assert d.select(cursor, _LARGE) == _EXPECTED
            d.execute(cursor, _LARGE)
            d.close(cursor)  # three rows unread
        finally:
            d.teardown()
        functions = [r.function for r in broker.requests if r.function != "CHECK_CAS"]
        assert functions[functions.index("PREPARE_AND_EXECUTE") :] == [
            "PREPARE_AND_EXECUTE",
            "FETCH",
            "FETCH",
            "PREPARE_AND_EXECUTE",
            "CON_CLOSE",
        ]


@ASYNC
def test_rollback_undoes_a_text_that_is_not_read(asynchronous: bool) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            d.execute(d.cursor(), _SELECT_FIRST)
            d.run(d.conn.rollback())
        finally:
            d.teardown()
        assert _ends(broker) == [_ROLLBACK]


@ASYNC
@pytest.mark.parametrize("request_", [_COMMIT, _ROLLBACK], ids=["commit", "rollback"])
@pytest.mark.parametrize("ending", ["statement", "connection", "context"])
def test_nothing_commits_a_text_after_a_refused_commit_or_rollback(
    asynchronous: bool, ending: str, request_: bytes
) -> None:
    commits = request_ == _COMMIT
    with _broker(Reply(error_body(IN_TRAN, -10, "refused"))) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, _SELECT_FIRST)
            if ending == "context":
                exit_ = d.conn.__aexit__ if asynchronous else d.conn.__exit__
                if commits:
                    with pytest.raises(DatabaseError, match="refused"):
                        d.run(exit_(None, None, None))
                else:
                    error = ValueError("body")
                    d.run(exit_(ValueError, error, None))
                    assert "rollback" in str(error.__notes__)
            else:
                with pytest.raises(DatabaseError, match="refused"):
                    d.run(d.conn.commit() if commits else d.conn.rollback())
            if ending == "statement":  # with autocommit on, the server would commit both
                with pytest.raises(InterfaceError):
                    d.execute(cursor, "SELECT 1")
            d.run(d.conn.close())
        finally:
            d.teardown()
        assert _ends(broker) == [request_]
        assert len([r.sql for r in broker.requests if r.sql]) == 1


@pytest.mark.parametrize("context", [True, False], ids=["context", "rollback"])
def test_nothing_commits_when_a_rollback_is_cancelled_before_it_is_sent(context: bool) -> None:
    with _broker() as broker:
        d = _Driver(True, broker.port, True)

        async def leave() -> None:
            async with d.conn._lock:  # another task uses the connection
                task = asyncio.create_task(
                    d.conn.__aexit__(ValueError, ValueError("body"), None)
                    if context
                    else d.conn.rollback()
                )
                await asyncio.sleep(0)
                task.cancel()
                await asyncio.sleep(0)
            with pytest.raises(asyncio.CancelledError):
                await task

        try:
            d.execute(d.cursor(), _SELECT_FIRST)
            d.run(leave())
        finally:
            d.teardown()
        assert _ends(broker) == []
        assert broker.requests[-1].function == "CON_CLOSE"


def test_a_cancelled_rollback_does_not_hide_a_commit_that_is_refused_meanwhile() -> None:
    refused = Reply(error_body(IN_TRAN, -10, "refused"), fragments=2, fragment_interval=0.2)
    with _broker(refused) as broker:
        d = _Driver(True, broker.port, True)

        async def both() -> None:
            commit = asyncio.create_task(d.conn.commit())
            await asyncio.sleep(0.05)  # it waits for the reply and holds the connection
            rollback = asyncio.create_task(d.conn.rollback())
            await asyncio.sleep(0)
            rollback.cancel()
            with pytest.raises(asyncio.CancelledError):
                await rollback
            with pytest.raises(DatabaseError, match="refused"):
                await commit

        try:
            d.execute(d.cursor(), _SELECT_FIRST)
            d.run(both())
            with pytest.raises(InterfaceError):  # with autocommit on, it would commit the text
                d.cursor()
            d.run(d.conn.close())
        finally:
            d.teardown()
        assert _ends(broker) == [_COMMIT]


@pytest.mark.parametrize("context", [True, False], ids=["context", "rollback"])
def test_nothing_commits_when_a_rollback_is_interrupted_before_it_is_sent(context: bool) -> None:
    with _broker() as broker:
        d = _Driver(False, broker.port, True)
        lock = MagicMock(wraps=d.conn._session_lock)
        lock.__enter__.side_effect = [KeyboardInterrupt, *[None] * 50]
        lock.__exit__.return_value = None
        try:
            d.execute(d.cursor(), _SELECT_FIRST)
            d.conn._session_lock = lock
            with pytest.raises(KeyboardInterrupt):
                if context:
                    d.conn.__exit__(ValueError, ValueError("body"), None)
                else:
                    d.conn.rollback()
        finally:
            d.teardown()
        assert _ends(broker) == []
        assert broker.requests[-1].function == "CON_CLOSE"


def test_a_rollback_refused_by_the_setup_gate_keeps_the_new_session() -> None:
    with _broker(pooling=False, lose_close=True) as broker:
        d = _Driver(True, broker.port, True, {"no_backslash_escapes": None})

        async def other_task_during_setup() -> None:
            d.conn._wait_for_setup_if_needed = AsyncMock()  # it passed before the setup began
            with pytest.raises(OperationalError, match="setup in progress"):
                await asyncio.create_task(d.conn.rollback())
            del d.conn._wait_for_setup_if_needed
            d.conn._no_backslash_escapes = True

        try:
            cursor = d.cursor()
            d.execute(cursor, _SELECT_FIRST)
            with pytest.raises(OperationalError):
                d.close(cursor)
            d.conn._negotiate_backslash_escapes = other_task_during_setup
            d.connect()
            assert d.select(d.cursor()) == [(1,)]
        finally:
            d.teardown()


@ASYNC
def test_a_refused_rollback_keeps_the_connection_in_manual_commit_mode(asynchronous: bool) -> None:
    refusals = iter([Reply(error_body(IN_TRAN, -10, "refused"))])

    def script(request: Request, session: Session) -> Reply | None:
        ends = request.function == "END_TRAN" and session.status == IN_TRAN
        return next(refusals, None) if ends else answer(request, session)

    answer = _script()
    with run_replay_broker(script, statement_pooling=1) as broker:
        d = _Driver(asynchronous, broker.port, False)
        try:
            d.execute(d.cursor(), _INSERT_FIRST)
            with pytest.raises(DatabaseError, match="refused"):
                d.run(d.conn.rollback())
            d.run(d.conn.rollback())
        finally:
            d.teardown()
        assert _ends(broker) == [_ROLLBACK, _ROLLBACK]


@ASYNC
def test_manual_commit_mode_leaves_the_text_to_the_caller(asynchronous: bool) -> None:
    with _broker() as broker:
        d = _Driver(asynchronous, broker.port, False)
        try:
            cursor = d.cursor()
            d.execute(cursor, _INSERT_FIRST)
            assert d.select(cursor, _SELECT_FIRST) == _EXPECTED
            d.close(cursor)
        finally:
            d.teardown()
        assert _ends(broker) == []
