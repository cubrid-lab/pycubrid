<!-- CUBRID-LAB-ICON:START -->
<p align="center">
  <a href="https://github.com/cubrid-lab/brand"><img src="https://raw.githubusercontent.com/cubrid-lab/brand/e55990a6a0b2c3b0d133985951d41e42b62a8588/dist/icons/pycubrid.svg" alt="pycubrid icon (CUBRID Lab brand repository)" width="120"></a>
</p>
<!-- CUBRID-LAB-ICON:END -->

# pycubrid

**Pure Python DB-API 2.0 driver for the CUBRID database** — no C extensions, no compilation, implements the PEP 249 (DB-API 2.0) interface.

[🇰🇷 한국어](https://github.com/cubrid-lab/pycubrid/blob/main/docs/README.ko.md) · [🇺🇸 English](https://github.com/cubrid-lab/pycubrid/blob/main/README.md) · [🇨🇳 中文](https://github.com/cubrid-lab/pycubrid/blob/main/docs/README.zh.md) · [🇮🇳 हिन्दी](https://github.com/cubrid-lab/pycubrid/blob/main/docs/README.hi.md) · [🇩🇪 Deutsch](https://github.com/cubrid-lab/pycubrid/blob/main/docs/README.de.md) · [🇷🇺 Русский](https://github.com/cubrid-lab/pycubrid/blob/main/docs/README.ru.md)

<!-- BADGES:START -->
[![PyPI version](https://img.shields.io/pypi/v/pycubrid)](https://pypi.org/project/pycubrid)
[![python version](https://img.shields.io/pypi/pyversions/pycubrid)](https://www.python.org)
[![ci workflow](https://github.com/cubrid-lab/pycubrid/actions/workflows/ci.yml/badge.svg)](https://github.com/cubrid-lab/pycubrid/actions/workflows/ci.yml)
[![integration-full workflow](https://github.com/cubrid-lab/pycubrid/actions/workflows/integration-full.yml/badge.svg)](https://github.com/cubrid-lab/pycubrid/actions/workflows/integration-full.yml)
[![coverage](https://codecov.io/gh/cubrid-lab/pycubrid/branch/main/graph/badge.svg)](https://codecov.io/gh/cubrid-lab/pycubrid)
[![license](https://img.shields.io/github/license/cubrid-lab/pycubrid)](https://github.com/cubrid-lab/pycubrid/blob/main/LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/cubrid-lab/pycubrid)](https://github.com/cubrid-lab/pycubrid)
[![docs](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://cubrid-lab.github.io/pycubrid/)
<!-- BADGES:END -->

[![2026 Open Source Developer Contest - Bronze Award](https://img.shields.io/badge/2026_Open_Source_Developer_Contest-Bronze_Award-93602F?style=flat)](https://www.oss.kr/pages/10/4716)

Part of the CUBRID Lab Python ecosystem, recognized with the Bronze Award at Korea's 2026 Open Source Developer Contest.

---

> **Status: Stable DB-API (1.x); evolving extensions.** The PEP 249
> interface and essential data, transaction and session correctness remain
> protected throughout 1.x. Project-specific public extensions are normally
> compatible but may change in a MINOR following an individual maintainer
> decision, user-impact assessment and clear migration notes. Earlier
> deprecation warnings are preferred when practical; there is no universal
> 28-day wait for ordinary extensions. The former `pycubrid.compat` namespaces
> were removed; see the [migration guide](https://github.com/cubrid-lab/pycubrid/blob/main/docs/COMPAT_MIGRATION.md).
> PATCH releases remain compatible except narrow security exceptions.
> This prospectively revises the earlier broader 1.x extension guarantee:
> a `<2.0` dependency range alone cannot prevent a disclosed breaking MINOR.
> Review [Upgrade notes](https://github.com/cubrid-lab/pycubrid/blob/main/CHANGELOG.md) and the [release policy](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASE_POLICY.md).

## Start here

pycubrid lets a Python program talk to a CUBRID database. CUBRID itself is a
separate database server that must already be running; installing pycubrid
does not install CUBRID or create a database. New to CUBRID? Follow
[Your First CUBRID Connection](https://github.com/cubrid-lab/pycubrid/blob/main/docs/quickstart.md): it shows what to prepare
when you already have a database, how to start a disposable local one with
Docker, and walks you to a first query and a first saved row.

### Requirements

- Python 3.11 or later
- CUBRID database server 10.2+ (CI validates 10.2, 11.0, 11.2, 11.4)

### Installation

```bash
pip install pycubrid
```

### Your first query

With a database to connect to, save this as `first_query.py` and run
`python first_query.py`:

```python
import pycubrid

conn = pycubrid.connect(host="localhost", port=33000, database="testdb", user="dba", password="")
cur = conn.cursor()
cur.execute("SELECT 1 + 1")
print(cur.fetchone())  # (2,)
cur.close()
conn.close()
```

The connection values are those of the [local Docker lab](https://github.com/cubrid-lab/pycubrid/blob/main/docs/quickstart.md#option-b-i-need-a-disposable-local-database);
use your own for any other database. If the connection fails, see
[If the first connection fails](https://github.com/cubrid-lab/pycubrid/blob/main/docs/quickstart.md#if-the-first-connection-fails).

<img src="https://raw.githubusercontent.com/cubrid-lab/pycubrid/main/docs/demo.gif" alt="pycubrid in action" width="100%"/>

## Usage

Task-oriented examples, once your first connection works.

### Quick Start

#### Basic Connection

```python
import pycubrid

conn = pycubrid.connect(
    host="localhost",
    port=33000,
    database="testdb",
    user="dba",
    password="",
)

cur = conn.cursor()
cur.execute("SELECT 1 + 1")
print(cur.fetchone())  # (2,)

cur.close()
conn.close()
```

#### Context Manager

```python
import pycubrid

with pycubrid.connect(host="localhost", port=33000, database="testdb", user="dba") as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 + 1")
        for row in cur:
            print(row)  # (2,)
```

#### Async

```python
import asyncio
import pycubrid.aio

async def main():
    conn = await pycubrid.aio.connect(
        host="localhost", port=33000, database="testdb", user="dba"
    )
    cur = conn.cursor()
    await cur.execute("SELECT 1 + 1")
    print(await cur.fetchone())  # (2,)
    await cur.close()
    await conn.close()

asyncio.run(main())
```

#### Practical Examples

Run the setup, the three examples and cleanup **in order in the same Python session** against a scratch database. Adjust the connection settings for your server. The dedicated table must not already exist: setup deliberately fails rather than reusing or deleting an existing table. Manual commit mode and the initial DDL commit keep rollback focused on the DML below.

##### Setup

```python
import pycubrid

conn = pycubrid.connect(host="localhost", port=33000, database="testdb", user="dba")
conn.autocommit = False
cur = conn.cursor()
cur.execute("CREATE TABLE pycubrid_quickstart_327 (id INT PRIMARY KEY, name VARCHAR(100))")
conn.commit()
```

##### Basic CRUD

```python
cur.execute("INSERT INTO pycubrid_quickstart_327 (id, name) VALUES (?, ?)", (1, "Alice"))
cur.execute("SELECT name FROM pycubrid_quickstart_327 WHERE id = ?", (1,))
print(cur.fetchone())  # ('Alice',)
cur.execute("UPDATE pycubrid_quickstart_327 SET name = ? WHERE id = ?", ("Alicia", 1))
cur.execute("SELECT name FROM pycubrid_quickstart_327 WHERE id = ?", (1,))
print(cur.fetchone())  # ('Alicia',)
cur.execute("DELETE FROM pycubrid_quickstart_327 WHERE id = ?", (1,))
conn.commit()
```

##### Transactions: commit and rollback

```python
cur.execute("INSERT INTO pycubrid_quickstart_327 (id, name) VALUES (?, ?)", (2, "Bob"))
conn.commit()
cur.execute("UPDATE pycubrid_quickstart_327 SET name = ? WHERE id = ?", ("Temporary", 2))
conn.rollback()
cur.execute("SELECT name FROM pycubrid_quickstart_327 WHERE id = ?", (2,))
print(cur.fetchone())  # ('Bob',)
conn.rollback()
```

##### Error handling

```python
from pycubrid.exceptions import ProgrammingError

try:
    cur.execute("SELECT missing_column FROM pycubrid_quickstart_327 WHERE id = ?", (2,))
except ProgrammingError as exc:
    conn.rollback()
    print(f"Query failed: {exc}")
```

##### Cleanup

After setup succeeds, run this cleanup even if an example fails; it removes only the table created above. For more examples, see [EXAMPLES.md](https://github.com/cubrid-lab/pycubrid/blob/main/docs/EXAMPLES.md).

```python
conn.rollback()
cur.execute("DROP TABLE pycubrid_quickstart_327")
conn.commit()
cur.close()
conn.close()
```

### SQLAlchemy Integration

pycubrid works as a driver for [sqlalchemy-cubrid](https://github.com/cubrid-lab/sqlalchemy-cubrid) — the SQLAlchemy 2.0 dialect for CUBRID:

```bash
pip install "sqlalchemy-cubrid[pycubrid]"
```

```python
from sqlalchemy import create_engine, text

engine = create_engine("cubrid+pycubrid://dba@localhost:33000/testdb")

with engine.connect() as conn:
    result = conn.execute(text("SELECT 1"))
    print(result.scalar())
```

SQLAlchemy features (ORM, Core, Alembic migrations, schema reflection) are accessible through the pycubrid driver when used with sqlalchemy-cubrid.

## Reference

What pycubrid implements and supports, in detail.

### Why pycubrid?

CUBRID is a high-performance open-source relational database, widely adopted in
Korean public-sector and enterprise applications. The existing C-extension driver
(`CUBRIDdb`) had build dependencies and platform compatibility issues.

**pycubrid** solves these problems:

- **Pure Python implementation** — no C build dependencies, install with `pip install` only
- **Implements PEP 249 (DB-API 2.0)** — standard exception hierarchy, type objects, cursor interface
- **Offline regression suite** with a **95% coverage floor on full coverage runs** — see [measured coverage](https://codecov.io/gh/cubrid-lab/pycubrid) and the [CI execution policy](https://github.com/cubrid-lab/pycubrid/blob/main/docs/CI_POLICY.md); routine PR smoke does not measure coverage
- **TLS/SSL for sync and async connections** — opt-in `ssl=True` (verified context, TLS 1.2 minimum) or custom `ssl.SSLContext` on `connect()` and `pycubrid.aio.connect()`.
- **Native asyncio support** — async/await API via `pycubrid.aio` for high-concurrency applications
- **PEP 561 typed package** — `py.typed` marker for modern IDE and static analysis support
- **Direct CUBRID CAS protocol** implementation — no additional middleware required
- **LOB (CLOB/BLOB) support** — handle large text and binary data

### PEP 249 Compliance

| Attribute | Value |
|---|---|
| `apilevel` | `"2.0"` |
| `threadsafety` | `1` (connections cannot be shared between threads) |
| `paramstyle` | `"qmark"` (positional parameters `?`) |

- Full standard exception hierarchy: `Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError` — also exposed as attributes on `Connection`/`AsyncConnection` (PEP 249 optional extension), e.g. `conn.IntegrityError is pycubrid.IntegrityError`
- Standard type objects: `STRING`, `BINARY`, `NUMBER`, `DATETIME`, `ROWID`
- Standard constructors: `Date()`, `Time()`, `Timestamp()`, `Binary()`, `DateFromTicks()`, `TimeFromTicks()`, `TimestampFromTicks()`
- `nextset()` raises `NotSupportedError` (CUBRID does not support multiple result sets)

### Features

- **Pure Python** — no C extensions, no compilation, works everywhere Python runs
- **Complete DB-API 2.0** — `connect()`, `Cursor`, `fetchone/many/all`, `executemany`, `callproc`
- **Parameterized queries** — `cursor.execute(sql, params)` with driver-side parameter binding (`?` placeholders escaped and interpolated locally)
- **Batch operations** — `executemany()` and `executemany_batch()` for bulk inserts
- **LOB support** — `create_lob()`, read/write CLOB and BLOB columns
- **Owned schema introspection** — `get_schema_info()` plus eager `fetch_schema_info()` or explicit `close_schema_info()`; the #457 live matrix verifies CLASS/VCLASS/ATTRIBUTE/CONSTRAINT/PRIMARY_KEY/IMPORTED_KEYS/EXPORTED_KEYS on CUBRID 10.2/11.4, not all schema codes or native-driver parity
- **Auto-commit control** — `connection.autocommit` property for transaction management
- **Server version detection** — `connection.get_server_version()` returns version string (e.g., `"11.2.0.0378"`)
- **Iterator protocol** — iterate over cursor results with `for row in cursor`
- **Context managers** — `with` statements for both connections and cursors
- **Async support** — `pycubrid.aio.connect()` with `AsyncConnection` and `AsyncCursor` for asyncio event loops
- **Per-cursor fetch size** — `cursor.fetch_size` property to tune server-side fetch batch size per cursor

### Supported CUBRID Versions

The project targets CUBRID 10.2+ (protocol-compatible). CI validates against:

- 10.2
- 11.0
- 11.2
- 11.4

### Compatibility

**Python 3.10 support retirement:** Python 3.10 reached upstream end of life on
2026-10-01 ([PEP 619](https://peps.python.org/pep-0619/#310-lifespan)).
The 1.8.x and 1.9.x lines support Python 3.10; 1.9.0 carried the advance notice.
From 1.10.0 the package requires Python 3.11 or newer, so `pip` on Python 3.10
keeps installing 1.9.x. Upgrade your interpreter, recreate your virtual
environment and validate your application before upgrading.

Supported: Python 3.11–3.15 and CUBRID 10.2, 11.0, 11.2, 11.4.
Ordinary PRs use one Ubuntu/Python 3.12 offline smoke lane; high-risk changes add
Python 3.14/CUBRID 11.4. Main/changed-weekly validation also runs Python
3.11/CUBRID 10.2 live and the full offline suite on Python 3.11 and 3.15. The full
5 × 4 live matrix runs on explicit dispatch and every release.
See [CI execution policy](https://github.com/cubrid-lab/pycubrid/blob/main/docs/CI_POLICY.md) and [support matrix](https://github.com/cubrid-lab/pycubrid/blob/main/docs/SUPPORT_MATRIX.md).

### Documentation

| Guide | Description |
|---|---|
| [Your First CUBRID Connection](https://github.com/cubrid-lab/pycubrid/blob/main/docs/quickstart.md) | Start here: prepare a database, first query, first saved row, first-connection problems |
| [Connection](https://github.com/cubrid-lab/pycubrid/blob/main/docs/CONNECTION.md) | Connection strings, URL format, configuration |
| [Type Mapping](https://github.com/cubrid-lab/pycubrid/blob/main/docs/TYPES.md) | Full type mapping, CUBRID-specific types, collection types |
| [Parameter Binding](https://github.com/cubrid-lab/pycubrid/blob/main/docs/PARAMETER_BINDING.md) | Driver-side literal-binding contract: per-type SQL mapping, escaping rules, non-guarantees |
| [API Reference](https://github.com/cubrid-lab/pycubrid/blob/main/docs/API_REFERENCE.md) | Complete API documentation — modules, classes, functions |
| [Protocol](https://github.com/cubrid-lab/pycubrid/blob/main/docs/PROTOCOL.md) | CAS wire protocol reference |
| [CAS Concepts](https://github.com/cubrid-lab/pycubrid/blob/main/docs/CAS_OVERVIEW.md) | Advanced: Broker, CAS process, CAS wire protocol and CCI, and how DB-API calls map to them |
| [Development](https://github.com/cubrid-lab/pycubrid/blob/main/docs/DEVELOPMENT.md) | Dev setup, testing, Docker, coverage, CI/CD |
| [Examples](https://github.com/cubrid-lab/pycubrid/blob/main/docs/EXAMPLES.md) | Practical usage examples with code |
| [Troubleshooting](https://github.com/cubrid-lab/pycubrid/blob/main/docs/TROUBLESHOOTING.md) | Connection errors, query problems, LOB handling, debugging |

### Architecture

```mermaid
graph TD
    app[Application]
    pycubrid[pycubrid Connection/Cursor]
    cas[CAS Protocol]
    server[CUBRID Server]

    app --> pycubrid
    pycubrid --> cas
    cas --> server
```

```mermaid
graph TD
    root[pycubrid/]
    init["__init__.py - Public API connect(), types, exceptions, __version__"]
    connection[connection.py - Connection class connect/commit/rollback/cursor/LOB]
    cursor[cursor.py - Cursor class execute/fetch/executemany/callproc/iterator]
    types[types.py - DB-API 2.0 type objects and constructors]
    exceptions[exceptions.py - PEP 249 exception hierarchy]
    constants[constants.py - CAS function codes, data types, protocol constants]
    protocol["protocol.py - CAS wire protocol packet classes (20 packet types)"]
    packet[packet.py - Low-level packet reader/writer]
    lob[lob.py - LOB support]
    typed[py.typed - PEP 561 marker]

    root --> init
    root --> connection
    root --> cursor
    root --> types
    root --> exceptions
    root --> constants
    root --> protocol
    root --> packet
    root --> lob
    root --> typed
    root --> aio
    aio["aio/ - AsyncConnection, AsyncCursor, async connect()"]
```

### FAQ

#### How do I connect to CUBRID with Python?

```python
import pycubrid
conn = pycubrid.connect(host="localhost", port=33000, database="testdb", user="dba")
```

#### How do I install pycubrid?

`pip install pycubrid` — no C extensions or build tools required.

#### What parameter style does pycubrid use?

Question mark (`qmark`) style: `cursor.execute("SELECT * FROM users WHERE id = ?", (1,))`

Parameters are bound **driver-side** — pycubrid escapes and interpolates values into the SQL string locally before sending the final query to the server. This is **not** server-side prepared statement binding, except for the opt-in `executemany(..., prepared=True)`, which sends typed values with one `PREPARE` and one `EXECUTE_ARRAY` request (see [docs/API_REFERENCE.md](https://github.com/cubrid-lab/pycubrid/blob/main/docs/API_REFERENCE.md)). The escaping logic is type-aware (strings, bytes, dates, decimals, None → NULL) and safe against SQL injection when used correctly via `?` placeholders. **Never use f-strings or `%` formatting to inject untrusted parameter *values* into SQL** — always pass them through `?` placeholders. Using f-strings to assemble the SQL *structure itself* from trusted inputs (for example, expanding an `IN`-clause with `','.join('?' * len(ids))`) is fine. See [docs/PARAMETER_BINDING.md](https://github.com/cubrid-lab/pycubrid/blob/main/docs/PARAMETER_BINDING.md) for the full 1.x contract — per-type mapping, escaping modes, and explicit non-guarantees.

#### Does pycubrid work with SQLAlchemy?

Yes. Install `pip install "sqlalchemy-cubrid[pycubrid]"` and use the connection URL `cubrid+pycubrid://dba@localhost:33000/testdb`.

#### What Python versions are supported?

Python 3.11, 3.12, 3.13, 3.14, and 3.15 (standard GIL builds).

#### Does pycubrid support LOBs (CLOB/BLOB)?

Yes. Insert strings/bytes directly into CLOB/BLOB columns. For reading, LOB columns return data that can be accessed through the cursor.

#### Is pycubrid thread-safe?

pycubrid has `threadsafety = 1`, meaning connections cannot be shared between threads. Create a separate connection per thread.

#### What CUBRID versions are supported?

CUBRID 10.2, 11.0, 11.2, and 11.4 are tested in CI.

#### Does pycubrid support async/await?

Yes. Use `pycubrid.aio.connect()` for native asyncio support. The async surface is similar to the sync API: `await conn.ping(reconnect=...)` performs the same native `CHECK_CAS` health check as sync `Connection.ping()`, `create_lob()` remains sync-only, and auto-commit changes use `await conn.set_autocommit(...)` instead of a property setter.

## Getting help

- **Start with the docs:** [Your First CUBRID Connection](https://cubrid-lab.github.io/pycubrid/quickstart/) and its
  [first-connection problems](https://cubrid-lab.github.io/pycubrid/quickstart/#if-the-first-connection-fails) section,
  [Troubleshooting](https://cubrid-lab.github.io/pycubrid/TROUBLESHOOTING/) and the [FAQ](https://cubrid-lab.github.io/pycubrid/faq/).
- **Questions about using pycubrid:** [GitHub Discussions](https://github.com/cubrid-lab/pycubrid/discussions).
- **Reproducible defects:** the [bug report template](https://github.com/cubrid-lab/pycubrid/issues/new?template=bug_report.yml).
  Include the pycubrid, Python and CUBRID server versions, your OS, how you connect (Docker or
  remote), the full traceback and a minimal reproduction, with passwords, hostnames and data
  redacted.
- **Security problems:** report privately, never in a public issue; see
  [SECURITY.md](https://github.com/cubrid-lab/pycubrid/blob/main/SECURITY.md).

See [SUPPORT.md](https://github.com/cubrid-lab/pycubrid/blob/main/SUPPORT.md) for the full checklist.

## Development

### Contributing

See [CONTRIBUTING.md](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md) for guidelines and [docs/DEVELOPMENT.md](https://github.com/cubrid-lab/pycubrid/blob/main/docs/DEVELOPMENT.md) for development setup.

#### First contribution

New to CUBRID? Pick the repository that matches what you want to work on:

- Documentation and runnable examples: [cubrid-cookbook-python](https://github.com/cubrid-lab/cubrid-cookbook-python)
- Pure-Python driver fixes: [pycubrid](https://github.com/cubrid-lab/pycubrid)
- SQLAlchemy dialect fixes: [sqlalchemy-cubrid](https://github.com/cubrid-lab/sqlalchemy-cubrid)

Most first issues can be developed and tested with the offline checks in CONTRIBUTING.md — no Docker or CUBRID server needed. Live CUBRID verification can be completed by CI and maintainers.

Browse open [`good first issue`](https://github.com/cubrid-lab/pycubrid/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22+no%3Aassignee) tasks.

### Roadmap

See [`ROADMAP.md`](https://github.com/cubrid-lab/pycubrid/blob/main/ROADMAP.md) for this project's direction and next milestones.


### Related Projects

- [sqlalchemy-cubrid](https://github.com/cubrid-lab/sqlalchemy-cubrid) — SQLAlchemy 2.0 dialect for CUBRID
- [cubrid-cookbook-python](https://github.com/cubrid-lab/cubrid-cookbook-python) — Production-ready Python examples for CUBRID

## Security

Report vulnerabilities privately through GitHub's private vulnerability reporting (email is the fallback) — see [SECURITY.md](https://github.com/cubrid-lab/pycubrid/blob/main/SECURITY.md). Do not open public issues for security concerns.

## Acknowledgments

During pycubrid's initial development, the official CUBRID Node.js driver — [node-cubrid](https://github.com/CUBRID/node-cubrid) (© 2008–2012 Search Solution Corporation, BSD-3-Clause) — was consulted as a reference implementation to understand CUBRID's CAS (Common Application Server) wire protocol: its packet structure and function codes. pycubrid is an independent pure-Python implementation; see [NOTICE](https://github.com/cubrid-lab/pycubrid/blob/main/NOTICE) for details.

We also thank the maintainers and contributors of [CUBRID/cubrid-python](https://github.com/CUBRID/cubrid-python). Its `tests3` suite informed the SQL-feature and type/data regression scenarios added in #409, #410 and #433: INDEX, PARTITION, VIEW, TRIGGER, collections, ENUM and LOB round-trips. These scenarios were adapted to pycubrid's APIs and documented differences, not a claim of full CUBRIDdb API parity. See [NOTICE](https://github.com/cubrid-lab/pycubrid/blob/main/NOTICE) for the source files and [third-party notes](https://github.com/cubrid-lab/pycubrid/blob/main/THIRD_PARTY_LICENSES.md#reference-test-suite) for provenance and licensing limits.

## Disclaimer

> This project is part of [CUBRID Lab](https://github.com/cubrid-lab), an independent open-source initiative for CUBRID developer tooling, and is not affiliated with, sponsored by, or endorsed by CUBRID Corporation or the official CUBRID project.

## License

MIT — see [LICENSE](https://github.com/cubrid-lab/pycubrid/blob/main/LICENSE).
