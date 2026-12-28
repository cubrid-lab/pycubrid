"""An autocommitted CALL is committed even when nobody fetches its value.

The CAS commits an autocommitted CALL or EVALUATE only when its value has been
sent, and it sends the value only in reply to a FETCH.
"""

from __future__ import annotations

import struct
from dataclasses import replace
from typing import Any

import pytest

from pycubrid.constants import CUBRIDDataType as T
from pycubrid.constants import CUBRIDStatementType
from pycubrid.exceptions import DataError, OperationalError

from .helpers.cas_reply import Column, ResultSet, int_
from .helpers.replay_broker import (
    IN_TRAN,
    Reply,
    Request,
    Result,
    Session,
    cas_info,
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
def test_a_lost_fetch_reply_raises_and_never_runs_the_call_again(asynchronous: bool) -> None:
    with run_replay_broker(_script(_VALUE, Reply(close=True))) as broker:
        d = _Driver(asynchronous, broker.port, True)
        try:
            with pytest.raises(OperationalError):
                d.execute(d.cursor(), _CALL)
            assert [r.sql for r in broker.requests].count(_CALL) == 1
        finally:
            d.teardown()
