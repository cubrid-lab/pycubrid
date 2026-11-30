"""Offline LOB assembly checks; timing is opt-in with --benchmark-enable.

The fake broker allocates a fresh bytes object for every nonempty reply. It
retains request metadata only, so peak memory includes chunk retention and the
final immutable result rather than preloaded input chunks.
"""

from __future__ import annotations

import sys
import tracemalloc
from typing import Any

import pytest

from pycubrid.constants import CUBRIDDataType
from pycubrid.lob import Lob
from pycubrid.protocol import LOBReadPacket


class _Broker:
    def __init__(self, available: int, chunk_size: int, start: int) -> None:
        self.available = available
        self.chunk_size = chunk_size
        self.start = start
        self.calls: list[tuple[int, int]] = []

    def _ensure_connected(self) -> None:
        pass

    def _send_and_receive(self, packet: Any) -> Any:
        assert isinstance(packet, LOBReadPacket)
        position = packet.offset - self.start
        size = max(0, min(packet.length, self.chunk_size, self.available - position))
        self.calls.append((packet.offset, packet.length))
        packet.lob_data = bytes([packet.offset % 251]) * size
        return packet


def _prepare(available: int, chunk_size: int, start: int) -> tuple[Lob, _Broker]:
    broker = _Broker(available, chunk_size, start)
    return Lob(broker, CUBRIDDataType.BLOB, b"handle"), broker


@pytest.mark.parametrize(
    ("requested", "available", "chunk_size"),
    [(4096, 4096, 81920), (8 * 1024**2, 8 * 1024**2, 81920), (1024**3, 163857, 81920)],
    ids=["one-response", "multi-megabyte", "early-eof"],
)
def test_lob_read_assembly(
    benchmark: Any,
    request: pytest.FixtureRequest,
    requested: int,
    available: int,
    chunk_size: int,
) -> None:
    start = 13
    expected_parts = []
    expected_calls = []
    consumed = 0
    while consumed < min(requested, available):
        size = min(chunk_size, requested - consumed, available - consumed)
        expected_calls.append((start + consumed, requested - consumed))
        expected_parts.append(bytes([(start + consumed) % 251]) * size)
        consumed += size
    if consumed < requested:
        expected_calls.append((start + consumed, requested - consumed))
    expected = b"".join(expected_parts)
    del expected_parts

    lob, broker = _prepare(available, chunk_size, start)
    result = lob.read(requested, start)
    assert type(result) is bytes and result == expected
    assert broker.calls == expected_calls

    if not (
        request.config.getoption("benchmark_enable") or request.config.getoption("benchmark_only")
    ):
        return

    lob, _ = _prepare(available, chunk_size, start)
    tracemalloc.start()
    try:
        result = lob.read(requested, start)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert result == expected
    benchmark.extra_info.update(
        python=sys.version.split()[0],
        requested=requested,
        returned=len(result),
        chunk_size=chunk_size,
        requests=len(expected_calls),
        peak_bytes=peak,
    )

    def setup() -> tuple[tuple[Lob], dict[str, Any]]:
        fresh_lob, _ = _prepare(available, chunk_size, start)
        return (fresh_lob,), {}

    def read(fresh_lob: Lob) -> bytes:
        return fresh_lob.read(requested, start)

    assert (
        benchmark.pedantic(read, setup=setup, rounds=30, iterations=1, warmup_rounds=3) == expected
    )
