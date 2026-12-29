"""An autocommitted CALL is committed even when nobody fetches its value.

The CAS commits an autocommitted CALL or EVALUATE only when its value has been
sent, and it sends the value only in reply to a FETCH.
"""

from __future__ import annotations

import asyncio
import struct
from dataclasses import replace
from typing import Any

import pytest

import pycubrid.aio

from pycubrid.constants import CUBRIDDataType as T
from pycubrid.constants import CUBRIDStatementType
from pycubrid.exceptions import DatabaseError, DataError, InterfaceError, OperationalError

from .helpers.cas_reply import Column, ResultSet, int_, json_
from .helpers.replay_broker import (
    IN_TRAN,
    OUT_TRAN,
    Reply,
    Request,
    Result,
    Session,
    cas_info,
    error_body,
    execute_body,
    run_replay_broker,
    with_status,
)
from .test_deferred_close import _Driver

_CALL = "CALL add_row(7)"
_VALUE = ResultSet(
    "call", (Column("v", T.NULL),), ((int_(7),),), statement_type=CUBRIDStatementType.CALL_SP
)
ASYNC = pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
CALLS = pytest.mark.parametrize(
    "statement_type",
    [CUBRIDStatementType.CALL, CUBRIDStatementType.CALL_SP, CUBRIDStatementType.EVALUATE],
    ids=["call", "call_sp", "evaluate"],
)

POOLING = pytest.mark.parametrize("pooling", [True, False], ids=["pooling", "no_pooling"])


def _script(rs: ResultSet, fetch: Reply | None = None) -> Any:
    """Answer like CAS: the CALL stays IN_TRAN, and its FETCH ends the transaction."""

    def script(request: Request, session: Session) -> Reply | None:
        if request.function == "PREPARE_AND_EXECUTE" and request.sql == _CALL:
            handle = session.allocate_handle()
            session.results[handle] = Result(rs, 0, request.args[3] == b"\x01")
            session.status = IN_TRAN
            return Reply(with_status(execute_body(rs, handle=handle, inline=0), IN_TRAN))
        if request.function == "FETCH":
            return fetch
        return None

    return script


def _after_call(broker: Any) -> list[str]:
    functions = [request.function for request in broker.requests]
    calls = [i for i, r in enumerate(broker.requests) if r.sql == _CALL]
    return functions[calls[-1] + 1 :]


@ASYNC
@CALLS
def test_execute_reads_the_value_so_that_the_call_commits(
    asynchronous: bool, statement_type: int
) -> None:
    rs = replace(_VALUE, statement_type=statement_type)
    with run_replay_broker(_script(rs), free_on_autocommit=True) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, _CALL)
            assert _after_call(broker) == ["FETCH"]
            assert d.run(cursor.fetchall()) == [(7,)]
            assert d.run(cursor.fetchone()) is None
            assert _after_call(broker) == ["FETCH"]
        finally:
            d.teardown()


@ASYNC
def test_callproc_commits_without_a_fetch(asynchronous: bool) -> None:
    with run_replay_broker(_script(_VALUE), free_on_autocommit=True) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            d.run(d.cursor().callproc("add_row", (7,)))
            assert _after_call(broker) == ["FETCH"]
        finally:
            d.teardown()


@ASYNC
def test_an_open_transaction_after_the_value_is_committed(asynchronous: bool) -> None:
    with run_replay_broker(_script(_VALUE)) as broker:  # FETCH leaves it IN_TRAN
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, _CALL)
            assert _after_call(broker)[0] == "FETCH"
            assert _after_call(broker)[-1] == "END_TRAN"
            assert d.run(cursor.fetchall()) == [(7,)]
        finally:
            d.teardown()


@ASYNC
def test_manual_commit_mode_leaves_the_value_to_the_caller(asynchronous: bool) -> None:
    with run_replay_broker(_script(_VALUE), free_on_autocommit=True) as broker:
        d = _Driver(asynchronous, broker.port, False)
        try:
            cursor = d.cursor()
            d.execute(cursor, _CALL)
            assert _after_call(broker) == []
            assert d.run(cursor.fetchall()) == [(7,)]
            assert _after_call(broker) == ["FETCH"]
        finally:
            d.teardown()


@ASYNC
def test_a_value_that_cannot_be_decoded_raises_from_fetch(asynchronous: bool) -> None:
    # A DATETIME of month 13: the reply is well formed, its value is not.
    cell = b"\x80" + bytes([T.DATETIME]) + struct.pack(">7h", 2026, 13, 1, 0, 0, 0, 0)
    page = struct.pack(">iii", 0, 1, 1) + b"\x00" * 8 + struct.pack(">i", len(cell)) + cell
    fetch = Reply(cas_info(0) + page)
    with run_replay_broker(_script(_VALUE, fetch)) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, _CALL)
            for _ in range(2):
                with pytest.raises(DataError):
                    d.run(cursor.fetchone())
            assert _after_call(broker) == ["FETCH"]
        finally:
            d.teardown()


@ASYNC
def test_a_failing_json_deserializer_raises_from_fetch(asynchronous: bool) -> None:
    def decode(text: str) -> Any:
        raise RuntimeError(f"cannot decode {text}")

    value = replace(_VALUE, rows=((json_('{"a": 1}', None),),))
    with run_replay_broker(_script(value)) as broker:  # FETCH leaves it IN_TRAN
        d = _Driver(asynchronous, broker.port, True, {"json_deserializer": decode})
        try:
            cursor = d.cursor()
            d.execute(cursor, _CALL)
            assert "END_TRAN" in _after_call(broker)
            with pytest.raises(RuntimeError, match="cannot decode"):
                d.run(cursor.fetchone())
        finally:
            d.teardown()


def test_another_task_cannot_end_the_call_before_its_value_is_read() -> None:
    async def run(port: int) -> list[Any]:
        connection = await pycubrid.aio.connect(
            host="127.0.0.1",
            port=port,
            database="testdb",
            user="dba",
            password="",
            autocommit=True,
            no_backslash_escapes=True,
        )
        cursor = connection.cursor()
        await asyncio.gather(cursor.execute(_CALL), connection.commit())
        rows = list(await cursor.fetchall())
        await connection.close()
        return rows

    with run_replay_broker(_script(_VALUE), free_on_autocommit=True) as broker:
        assert asyncio.run(run(broker.port)) == [(7,)]
        assert _after_call(broker)[0] == "FETCH"


@ASYNC
@POOLING
def test_a_refused_fetch_rolls_the_call_back(asynchronous: bool, pooling: bool) -> None:
    refused = Reply(error_body(IN_TRAN, -10, "refused"))
    with run_replay_broker(_script(_VALUE, refused), statement_pooling=int(pooling)) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            with pytest.raises(DatabaseError, match="refused"):
                d.execute(d.cursor(), _CALL)
            end = [r for r in broker.requests if r.function == "END_TRAN"][-1]
            assert end.args[0] == b"\x02"  # ROLLBACK
            assert d.conn._cas_info[0] == OUT_TRAN
            # No cursor owns the handle, and it outlives the ROLLBACK only with pooling.
            d.select(d.cursor())
            released = [r.deferred_closes for r in broker.requests if r.sql == "SELECT 1"]
            assert released == [(1,) if pooling else ()]
        finally:
            d.teardown()


@ASYNC
def test_a_lost_fetch_reply_raises_and_never_runs_the_call_again(asynchronous: bool) -> None:
    with run_replay_broker(_script(_VALUE, Reply(close=True))) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            with pytest.raises(OperationalError):
                d.execute(d.cursor(), _CALL)
            assert [r.sql for r in broker.requests].count(_CALL) == 1
        finally:
            d.teardown()


@ASYNC
@pytest.mark.parametrize("still_open", [True, False], ids=["open", "committed"])
def test_an_interrupt_while_the_value_is_decoded_ends_an_open_call(
    asynchronous: bool, still_open: bool
) -> None:
    def interrupt(text: str) -> Any:
        raise KeyboardInterrupt

    value = replace(_VALUE, rows=((json_('{"a": 1}', None),),))
    with run_replay_broker(_script(value), free_on_autocommit=not still_open) as broker:
        # Without a read timeout, so that Python 3.11 has no extra task for the FETCH. With
        # one, the connection is closed only when the loop runs the cleanup.
        options = {"json_deserializer": interrupt, "read_timeout": None}
        d = _Driver(asynchronous, broker.port, True, options)
        try:
            with pytest.raises(KeyboardInterrupt):
                d.execute(d.cursor(), _CALL)
            assert _after_call(broker) == ["FETCH"]
            if still_open:  # the next autocommit statement would have committed it
                with pytest.raises(InterfaceError):
                    d.cursor()
            else:
                d.select(d.cursor())
        finally:
            d.teardown()


@ASYNC
@POOLING
def test_a_call_that_the_same_text_rolled_back_is_not_fetched(
    asynchronous: bool, pooling: bool
) -> None:
    """After ``CALL ...; ROLLBACK`` a FETCH can read the result of a later statement."""
    sql = f"{_CALL}; ROLLBACK"

    def script(request: Request, session: Session) -> Reply | None:
        if request.function == "PREPARE_AND_EXECUTE" and request.sql == sql:
            session.status = IN_TRAN
            body = execute_body(
                _VALUE, handle=1, inline=0, later_statements=[CUBRIDStatementType.ROLLBACK_WORK]
            )
            return Reply(with_status(body, IN_TRAN))
        if request.function == "FETCH":
            return Reply(error_body(session.status, -1012, "closed"))
        return None

    with run_replay_broker(script, statement_pooling=int(pooling)) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, sql)
            assert broker.requests[-1].function == "END_TRAN"
            assert broker.requests[-1].args[0] == b"\x01"  # COMMIT
            assert "FETCH" not in [r.function for r in broker.requests]
            with pytest.raises(DatabaseError if pooling else InterfaceError):
                d.run(cursor.fetchone())
        finally:
            d.teardown()


@ASYNC
@CALLS
@POOLING
def test_a_call_that_the_server_committed_is_not_fetched(
    asynchronous: bool, statement_type: int, pooling: bool
) -> None:
    """``CALL ...; INSERT ...`` is committed as one, and its reply is OUT_TRAN."""
    sql = f"{_CALL}; INSERT INTO t VALUES (1)"
    rs = replace(_VALUE, statement_type=statement_type)

    def script(request: Request, session: Session) -> Reply | None:
        if request.function == "PREPARE_AND_EXECUTE" and request.sql == sql:
            session.status = OUT_TRAN
            return Reply(with_status(execute_body(rs, handle=1, inline=0), OUT_TRAN))
        if request.function == "FETCH":  # CAS closed the result with the commit
            return Reply(error_body(OUT_TRAN, -1012, "closed"))
        return None

    with run_replay_broker(script, statement_pooling=int(pooling)) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            d.execute(cursor, sql)
            assert broker.requests[-1].sql == sql
            with pytest.raises(DatabaseError if pooling else InterfaceError):
                d.run(cursor.fetchone())
        finally:
            d.teardown()


@ASYNC
@pytest.mark.parametrize("refused_request", ["FETCH", "COMMIT"])
def test_a_call_that_cannot_be_ended_retires_the_session(
    asynchronous: bool, refused_request: str
) -> None:
    refused = Reply(error_body(IN_TRAN, -10, "refused"))
    call = _script(_VALUE, refused if refused_request == "FETCH" else None)

    def script(request: Request, session: Session) -> Reply | None:
        if request.function == "END_TRAN" and session.status == IN_TRAN:
            return refused
        return call(request, session)

    with run_replay_broker(script) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            cursor = d.cursor()
            with pytest.raises(DatabaseError, match="refused"):
                d.execute(cursor, _CALL)
            assert _after_call(broker)[-1] == "END_TRAN"
            # The next autocommit statement would have committed the failed CALL.
            with pytest.raises(InterfaceError):
                d.execute(cursor, "SELECT 1")
            assert _after_call(broker)[-1] == "END_TRAN"
        finally:
            d.teardown()
