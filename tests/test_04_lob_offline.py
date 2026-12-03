"""Offline checks for examples/04_lob.py.

These tests exercise the LOB example logic against a fully mocked CUBRID
stack: no broker, no wire protocol and no Docker. We assert that the
CLOB example shape is correct (write/read call shape, commits) and that
resources are always closed, even when an exception is raised inside the
try block.

Live-CUBRID checks are deliberately out of scope here.
"""

from __future__ import annotations

import importlib
from unittest.mock import MagicMock, patch

import pytest

from pycubrid.constants import CUBRIDDataType

# Load the example module without executing ``main()`` (main() is guarded by
# ``if __name__ == "__main__"`` but also reads environment variables and
# opens a (mocked) connection). The module is loaded once, at import time.
EXAMPLE = importlib.import_module("examples.04_lob")


def _mock_stack():
    """Build a fully mocked CUBRID connection/cursor/LOB stack.

    Returns (mock_conn, mock_cursor, mock_lob) so callers can assert on
    exactly the calls the example performs.
    """
    mock_cursor = MagicMock()
    mock_cursor.execute.return_value = None
    mock_cursor.fetchone.return_value = ("1", "README", "CLOB_TEXT", b"\x00\xff")
    mock_cursor.close = MagicMock()

    mock_lob = MagicMock()
    mock_lob.write.return_value = None
    mock_lob.read.return_value = b"mocked lob read"
    mock_lob.close = MagicMock()

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    mock_conn.commit = MagicMock()
    mock_conn.close = MagicMock()
    mock_conn.create_lob.side_effect = lambda lob_type: (
        mock_lob if lob_type == CUBRIDDataType.CLOB else MagicMock()
    )
    return mock_conn, mock_cursor, mock_lob


def test_example_lob_normal_path_commits_and_closes():
    """Happy path: the example commits, wraps LOB I/O and closes every handle.

    This is the ``examples/04_lob.py`` happy path, exercised offline.
    """
    mock_conn, mock_cursor, mock_lob = _mock_stack()
    with patch("pycubrid.connect", return_value=mock_conn):
        EXAMPLE.main()

    # Structured SQL is sent in the documented order. Compare on the
    # statement text (whitespace-insensitive) so future reflows do not
    # break the regression, while the markers stay precise.
    def toks(s: str | None) -> str:
        return " ".join((s or "").split())

    executed = [call.args[0] for call in mock_cursor.execute.call_args_list]

    assert toks(executed[0]).startswith("CREATE TABLE IF NOT EXISTS example_documents")
    assert "CREATE TABLE IF NOT EXISTS example_documents" in executed[0]
    assert "    content CLOB," in executed[0]
    assert "    raw_payload BLOB" in executed[0]
    assert toks(executed[1]).endswith("VALUES (?, ?, ?)")
    assert "INSERT INTO example_documents (title, content, raw_payload)" in executed[1]
    assert toks(executed[2]).startswith("SELECT id, title, content, raw_payload")
    assert "example_documents" in executed[2]
    assert toks(executed[2]).endswith("ORDER BY id")

    # Committed exactly as written in the example: twice.
    assert mock_conn.commit.call_count == 2
    mock_conn.commit.assert_called()

    # One LOB (CLOB) created and used for write + read.
    mock_conn.create_lob.assert_called_once_with(CUBRIDDataType.CLOB)
    mock_lob.write.assert_called_once_with(b"LOB object write example")
    mock_lob.read.assert_called_once_with(length=1024, offset=0)

    # Every handle is closed exactly once, even on the happy path.
    mock_cursor.close.assert_called_once_with()
    mock_conn.close.assert_called_once_with()


def test_example_lob_failure_path_closes_resources():
    """Injected failure still runs the example's cleanup (finally) block.

    The example relies on a ``try``/``finally`` around the SQL + LOB block.
    If the INSERT fails, the connection must still be closed and committed at
    least once (the CREATE was committed), and the exception must propagate.
    """
    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = [None, RuntimeError("boom"), None]
    mock_cursor.fetchone.return_value = ("1", "README", "CLOB_TEXT", b"\x00\xff")
    mock_cursor.close = MagicMock()

    mock_lob = MagicMock()
    mock_lob.write.return_value = None
    mock_lob.read.return_value = b"mocked lob read"
    mock_lob.close = MagicMock()

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    mock_conn.commit = MagicMock()
    mock_conn.close = MagicMock()
    mock_conn.create_lob.side_effect = lambda lob_type: (
        mock_lob if lob_type == CUBRIDDataType.CLOB else MagicMock()
    )

    with patch("pycubrid.connect", return_value=mock_conn):
        with pytest.raises(RuntimeError, match="boom"):
            EXAMPLE.main()

    # Failure must not leak handles: cursor and connection are always closed.
    mock_cursor.close.assert_called_once_with()
    mock_conn.close.assert_called_once_with()

    # Only the CREATE statement committed (the INSERT raised).
    assert mock_conn.commit.call_count == 1
    # LOB was never created because the fetch/select never ran.
    mock_conn.create_lob.assert_not_called()
