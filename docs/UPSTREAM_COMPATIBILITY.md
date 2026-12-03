# Official driver API inventory and compatibility design

> **Historical.** `pycubrid.compat` was removed. See the [migration guide](COMPAT_MIGRATION.md). This page records the former contract; the files it names are at the [`v1.17.0` tag](https://github.com/cubrid-lab/pycubrid/tree/v1.17.0).

The [machine-readable catalog](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/tests/fixtures/official_api_inventory.json)
accounts for driver-declared public operations in the official
[CUBRID/cubrid-python snapshot](https://github.com/CUBRID/cubrid-python/tree/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b).
It records source references, signatures, defaults, return/error observations,
pycubrid counterparts at pinned baseline 7e0aad8, and explicit gaps. It is the inventory deliverable
for [#436](https://github.com/cubrid-lab/pycubrid/issues/436), within
[#396](https://github.com/cubrid-lab/pycubrid/issues/396).

This is source accounting. It does not certify functional parity, successful
official-driver execution, or a complete API superset. Similar names and existing
packet classes are insufficient evidence. The selected additive design for
[#438](https://github.com/cubrid-lab/pycubrid/issues/438) is recorded below;
its explicit namespaces now provide the bounded delivered slices described
below (#465/#439/#440/#441/#442/#467). The catalog does not certify the
remaining APIs or complete native parity; ordinary 1.x defaults stay
unchanged.
The catalog's target mappings remain a historical baseline; later #465
construction is described here without rewriting that source snapshot.

## Reading the catalog

Each operation has a stable `id`. `CUBRIDdb` identifies wrapper operations;
`documented_cubrid` identifies the native `_cubrid` module's documented/exported
surface. These namespaces are distinct: the wrapper's `execute(query, args)`
is not the native prepared cursor's `execute(option, max_col_size)`.

`sources` refer to paths and lines at the fixed upstream revision. Every row has
a signature/default map, an observable return/error description, and a current
pycubrid target or explicit absence. A target is a source-level counterpart,
**not** a passing comparison. `internal_analogue` specifically means a matching
protocol enum exists internally, without a compatible public export.
`tracking` references existing work; compatibility decisions do not themselves
implement the capabilities they discuss.
The native error profile separately records code/facility conversion and the
two-element exception argument tuple; matching exception names do not certify
equal error codes, arguments, or Python argument-validation behavior.

The wrapper imports native public names. Native rows' `aliases` and the top-level
reexport rule account for this without counting aliases as new capabilities.
The wrapper replaces the native module's `connection` name with its factory;
native connection operations are reached through the wrapper's `connection`
attribute, not through nonexistent `CUBRIDdb.connection.<method>` aliases.
Shared wrapper cursor methods are recorded on `cursors.BaseCursor`; both
`cursors.Cursor` and `cursors.DictCursor` inherit them. Standard library classes
reexported by the wrapper retain their Python constructor behavior; the catalog
does not enumerate every inherited built-in method as a new driver operation.

## Differences requiring decisions or implementation

| Surface | Existing pycubrid path or outstanding work |
| --- | --- |
| Constructors, autocommit, threading | Native initialization enables autocommit; ordinary pycubrid defaults to manual commit and declares `threadsafety=1`. Explicit CUBRID/UTF-8 construction and aliases are available in #465; sharing, settings and CCI URL/HA options remain separate work. |
| Charset, dict cursors, converters | Since #86 the ordinary, async and explicit compatibility constructors accept a selected codec, verified live against EUC-KR; no `charset` attribute is retained. #466 adds qualified tuple/dict cursors and a connection-local converter over the existing native scalar subset. UTF-8 defaults remain unchanged. |
| Prepare/typed binding | Ordinary cursors have no public prepare/bind/execute. The explicit `compat.native` cursor delivers sync scalar binding (#439), collection binding (#440) and fetched LOB handle fetch/bind (#441). |
| LOB cursor/file behavior | Ordinary pycubrid retains explicit-offset byte reads/writes. The opt-in native namespace provides the bounded #442 position/stream and #443 raw-file contracts, with explicit safety differences rather than universal CCI parity. |
| Result navigation and metadata | #444 adds native-only absolute/relative seek and shadow-counter tell on a live current SELECT. Measured cross-page cases explicitly set manual autocommitFalse before preparation; defaultTrue can release the broker result after its last batch. #445 supplies cached15-field metadata. Native next_result and wrapper nextset remain separate capabilities. |
| Schema rows | #412 retains schema result-consumption/handle-cleanup work. A returned protocol packet is not the native schema-row return contract. |
| Batch facade and option flags | `Cursor.executemany_batch(sql_list, auto_commit=None)` already batches arbitrary SQL. A connection-level facade and native per-statement error records differ from its tuple results/first-error raising. Execute flags/query-plan options and connection member setters require focused follow-up under #438. |

## Selected additive contract (#438)

Maintainer-selected design, 2026-09-28: preserve ordinary pycubrid and add separate
`pycubrid.compat.cubriddb` (wrapper) and `pycubrid.compat.native` (native) namespaces.
Construction/close (#465), native prepared scalars (#439), collection binding
(#440), LOB handle/stream operations (#441/#442) and cached/effective settings
(#467) are delivered; other rows below remain targets, not delivered capabilities.
This reversible additive design
does not authorize replacing 1.x defaults, adopting a
2.0 replacement, or publishing a release. A global switch,
shadowing `CUBRIDdb`/`_cubrid`, and overloading ordinary `Cursor.execute` are rejected:
the wrapper and native execution shapes cannot be unified without changing meaning.
Both surfaces must reuse the pure-Python transport, not introduce a second driver.
Later compatibility features must extend the same native connection owner; its
ordinary-driver handle is private and is not a new public transport API.

Ordinary connect/aio, user=`dba`, autocommit=False, threadsafety=1, execute-return-self,
cached string/None identity, None size fields, Boolean null_ok, normalized collection
codes 16/17/18, raw/opt-in typed values and explicit-offset bytes LOB APIs stay
unchanged. Ordinary SQLAlchemy imports and its current `pycubrid>=1.3.2,<2.0`
requirement stay unchanged. No new dependency or import-time native driver is needed.

The following are selected **target contracts**; `/` marks positional-only arguments,
and an omitted optional argument is not interchangeable with explicit None.

| Surface | Selected contract / delivery boundary |
| --- | --- |
| Connection utilities (#666) | Native zero-argument server_version returns fresh full FC15 text; client_version returns its own frozen package ID without I/O, even after close; ping returns a query-based int1/0, not ordinary CHECK_CAS bool. The wrapper delegates server_version/ping once. Exact-owner/effective-mode guards prohibit retry/reconnect and reject active private schema results under autocommit. Ping validates pages and cleans up only owned, non-retired handles; cleanup-only errors propagate and primary errors survive. The required healthy default/manual case is separate from raw differing client-ID observations, not full C-buffer/regex/error/recovery or thread-sharing parity. |
| Wrapper transactions (#662) | Zero-argument `Connection.commit()/rollback()` each call the exact native owner once and return None, without new wrapping/retry/recovery logic. Manual mode is explicit. Existing native success callbacks apply; wrapper rowcount/description snapshots may remain after rollback invalidates fetching. The one required scalar case uses fresh DML cursors, independent observer visibility and fresh actor queries before/after rollback, not remote-result lifetime, default-mode, fault or thread-sharing parity. |
| Factories (#465) | Wrapper `Connect/connect/connection(*args, **kwargs)` delegate to `Connection(dsn='', user='public', password='', charset='utf8')`; up to three positional values override dsn/user/password keywords. Native `connect(url, user='public', passwd='')` and lower-case connection construction start with autocommit=True. Wrapper `.connection` is the exact compatibility native object, not the ordinary object. Construction/close, #467 autocommit access, #86 selectable charset and #466 bounded row cursors are delivered; HA and unsupported DSN options remain rejected. |
| Sharing / globals (future) | Wrapper apilevel='2.0', paramstyle='qmark', threadsafety=2 require wrapper cursor support and explicit-object per-connection request/lifecycle serialization with two-thread tests first. The compatibility modules export none of these globals. Ordinary unlocked objects/global threadsafety=1 remain unchanged. The native subset's private RLock is not a general thread-sharing promise. |
| Settings (#467) | Delivered as writable raw native snapshots (`autocommit`, `isolation_level`, `lock_timeout`, `max_string_len`) and separate effective `set_autocommit(mode, /)` / `set_isolation_level(level, /)`. Raw assignment accepts objects and sends nothing. The bool autocommit setter changes local CCI-equivalent mode; only a changed mode during an active transaction commits. Isolation SET (4/5/6) does not commit and skips an already effective level on the same physical session. The wrapper `.autocommit` property delegates its bool setter but its getter reads the raw native cache. Constructor reads actual lock/max/isolation; a complete max-string server error alone falls back to 0, and initial numeric level 4 retains the pinned official `CUBRID_TRAN_UNKNOWN_ISOLATION` text quirk. No effective lock/max setters, ordinary-default change or unsafe native parser parity. |
| Wrapper cursor (#466) | Delivered as qualified `pycubrid.compat.cursors.Cursor/DictCursor` and `Connection.cursor(dictCursor=None)`. `execute(query, args=None, set_type=None) -> int` delegates native `int`/string/NULL scalar binding (an `int` past signed 32-bit binds BIGINT or NUMERIC since #840) and, since #610, collection arguments (row below); mappings fail before I/O. SELECT seven-field description, exact-name tuple/dict rows (last duplicate wins), and the current per-connection converter are supported. Falsey converter results stop bulk fetch after consuming a row; iteration stops only on None. LOB args and mapping/default_cursor docstrings are not delivered. Non-SELECT description remains stable None rather than the official extension's possibly missing attribute after reprepare. |
| Native prepared cursor (#439) | Delivered sync-only: `prepare(sql) -> None`; `bind_param(index, value, bind_type=0, /) -> None`, index one-based; `execute(option=0, max_col_size=0, /) -> int`; `fetch_row(how=0, /)` returns a tuple or None. Only INT32, UTF-8 strings, SQL NULL and default flags worked in #439; #840 adds typed `bool`, BIGINT, DOUBLE, NUMERIC, DATE, TIME, DATETIME, DATETIMETZ and VARBIT scalars ([mapping](PARAMETER_BINDING.md#prepared-host-variable-mapping)); their bytes are not compared with the official extension. Dict rows/converters are #466. Physical-session ownership, pooling-on gate, commit/rollback result behavior and guarded FC2/FC3/FC6/FETCH are part of this subset. No ordinary FC41 or public async change. |
| Native collection binding (#440) | Delivered sync-only: `connection.set() -> set`, `set(connection, /)`, `set.imports(data, type, /, *, kind=SET) -> None` and `cursor.bind_set(index, set, /) -> None`. `data` is a tuple (else InterfaceError); `type` is any int type code except BIT/VARBIT (NotSupportedError), only labelling the import as in the official driver. Like the official driver every element is sent as STRING (2) whatever `type` is, and the default kind SET sends the official bytes; `kind=MULTISET` keeps duplicates (it is sent as SEQUENCE, because the broker rejects MULTISET with -454, and the column does not keep order) and `kind=SEQUENCE` keeps duplicates and order. None is the NULL element; `'NULL'`, `''`, Python int elements (INT only), NUL rejection and the #439 error classes are deliberate classified deviations. A never-imported set binds SQL NULL. The wrapper collection call shapes build on it (#610, next row). |
| Wrapper collection arguments (#610) | Delivered sync-only on the qualified wrapper cursors: `execute(query, args, set_type)` binds `list`/`tuple`/`set`/`frozenset` arguments through native `set()`/`imports()`/`bind_set()`, with one `set_type` code for every collection, a per-position list/tuple (missing or None entries inferred) or upstream inference (int/bool INT, float FLOAT, Decimal NUMERIC, date/datetime DATE, time TIME, str STRING; empty STRING; mixed TypeError). Elements are sent as their `str()` text with the SET kind; for supported non-None elements these are the official bytes. `executemany(query, args_list) -> None` checks every group before one prepare, checks every group's value count after the prepare but before any execute, and keeps the last rowcount; an empty list leaves -1/None (pycubrid's own choice, not compared). Errors before the prepare discard the previous result and snapshot. A None element is a NULL element (official text 'None' or UnboundLocalError), BIT/VARBIT elements raise NotSupportedError, other iterables raise ProgrammingError and server -494 is ProgrammingError; these are classified deviations. Offline tests only: a later-group error runs no group (official runs earlier groups), and unsupported elements raise even with an explicit set_type (official sends str()). The scalar subset is unchanged. |
| Description | `(name, native_type, 0, 0, precision, scale, null_ok)`, with integer 0/1 null_ok, query-specific precision and native flagged types. Preserve value AND Python type; no unconditional collection 16→32 conversion. |
| Extended metadata (#445) | Delivered native-only `cursor.result_info([n])` reads cached successful-execution metadata, returning tuple-of-15-tuples (one outer entry for a one-based selector), or None for executed zero-column statements. It uses measured CCI types, integer flags and actual strings in the implemented official order. Supported CUBRID producers encode absent text as an empty string, not None; no attribute/default value is inferred. Ordinary/wrapper description and row position are unchanged. |
| Collections | Stored SET targets mutable set, MULTISET/SEQUENCE list; validated type-aware textual non-NULL elements, preserving duplicates/order/empty values. Whole SQL NULL and NULL elements remain None by the safety deviation below. A brace literal is not evidence for stored SET; native typed import/bind is the #440 row above. The ordinary-cursor `pycubrid.types.Set`/`Multiset`/`Sequence` parameters (#567) have no official equivalent: official wrapper `execute(query, args, set_type)` binds plain lists through native prepared `bind_set`, which pycubrid delivers only on the compatibility wrapper (#610), so no differential claim is made for these ordinary-cursor parameters. |
| Identity / schema | Native `insert_id() -> int \| None` queries current broker identity, not a cast of the ordinary cached INSERT snapshot. Native `schema_info(schema_type, class_name, attr_name omitted, /)` is delivered for CLASS/VCLASS (flag 1) and ATTRIBUTE/CLASS_ATTRIBUTE (flag 2) only (#1011, below): no keywords or explicit None, first row as list or None, CCI-masked DOMAIN, owned handle always closed. The other in-range types raise NotSupportedError; ordinary schema consumption still returns all rows. |
| Native LOB handle fetch/bind (#441) | Delivered sync-only: `connection.lob() -> lob`, `lob(connection, /)`, `lob.close() -> None` (local only; no server free request; a binding made before it stays valid), `cursor.fetch_lob(col, lob, /) -> None` and `cursor.bind_lob(index, lob, /) -> None`. `fetch_lob` consumes the next row like `fetch_row` and takes the BLOB/CLOB type from `col` (official reads column 1; the stored copy is the same on 10.2/11.4). A non-int `col` raises TypeError first, as the official argument parser does. At the end of the result it returns None before the column range or type or the lob's state is checked, as official; otherwise a non-LOB or out-of-range column raises ProgrammingError without consuming the row, and a NULL cell consumes the row and leaves the lob empty, as official. `bind_lob` raises TypeError for a non-lob, as official, and binds a fetched handle of a committed row again, on another connection and after its own connection closed or reconnected, as official (the server stores a copy). A closed or empty lob raises InterfaceError before any request (official binds NULL); `fetch_lob` into a closed lob or another connection's lob raises InterfaceError (official fills it); a non-int index raises TypeError before the lob is checked, as official, and an out-of-range index raises ProgrammingError. A complete reply whose cell is not a handle of the column's LOB type raises DataError without consuming the row; damaged handle framing raises OperationalError and retires the session. Each lob records its origin (fetched/created) so #442 can keep created temp handles on their own session, and whether it was fetched in effective autocommit mode; a manually fetched holder remains non-transferable after a later commit until re-fetched in autocommit mode. Stream operations are delivered in #442 below; raw file transfer is documented separately in #443. |
| Native LOB stream (#442) | Delivered sync-only: `lob.write(data, type="B", /) -> None`, `read(length=0, /) -> str`, `seek(offset, whence=SEEK_CUR, /) -> int`, plus exported `SEEK_*` constants. Position and size count bytes; UTF-8 text is returned for BLOB and CLOB. SEEK_END computes size-offset. Writes create a BLOB/CLOB lazily and append only at the end. Safe deviations: non-end writes and invalid resulting positions fail before I/O, while empty/EOF and oversized reads return available text instead of reproducing unsafe CCI behavior. The native holder's close remains terminal; created handles stay on their original session and first autocommit bind consumes their temp file. Ordinary absolute-offset `Lob` is unchanged; additive native file operations are documented below (#443). |
| Exceptions | Namespace-specific PEP 249 adapters retain `(numeric_code, formatted_message)` args and code/errno/SQLSTATE evidence without changing ordinary exception identities/args. The delivered result_info local errors retain pycubrid message-only args as classified below; broader adapters remain separate. Exact unstable messages and native argument-parser crashes are not targets. |

The #662 comparison selects explicit manual mode before any INSERT on both
wrappers. It checks commit visibility through an independent autocommit observer
and rollback through fresh actor queries as well, so an empty wrapper method
followed by close's implicit rollback cannot satisfy the proof. The
[pinned wrapper](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/CUBRIDdb/connections.py#L66-L85)
delegates both methods with implicit None. Required comparisons at immutable code
`3da3ecb2fba1a62334d35385a059580b686b1241` used Python 3.10.12 and owned
10.2.18.9024/11.4.6.1963, with manual actors and an autocommit observer.
Maintainer-local `official662-3da3ecb-combined.jsonl` records the observations;
the evidence validator recomputes agreement. This subset does not certify cache
resetting, fault recovery or every upstream transaction assertion; its claim
keeps an explicit scenario gap and the source ledger/aliases remain unchanged.

### Native utility verification (#666)

Required comparisons at immutable code
`ffab52c61abcb4118a1cbeed07f7ebce876404ca` used Python 3.10.12 and owned
10.2.18.9024/11.4.6.1963, with the pinned e75ec36/CCI7d1eb8f oracle. The healthy
native/wrapper utility case matched full server text and exact integer ping1
in constructor-default True and explicit manual False modes on both builds.
Maintainer-local `official666-ffab52c-combined.jsonl` records the complete
catalog and separate raw client identities; the evidence validator recomputes
the results. Each driver's own identity is a stable string after close and
matches its package/manifest, not the other driver's ID or a four-component regex.
No source assertion, fault/recovery, transaction-neutrality or full-feature
parity certificate follows from this healthy case; earlier claims and ledger
assessments remain unchanged.

### Native schema_info contract (#1011)

Pinned from the [native source](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/cubrid_ext/python_cubrid.c#L1323)
(`PyArg_ParseTuple(args, "is|s", ...)`, `METH_VARARGS`) and CCI
`confirm_schema_type_info`, then observed live with the pinned e75ec36/CCI 7d1eb8f
oracle built by `build_official_oracle.py` (Python 3.12.13 locally) on
owned CUBRID 10.2.18.9024 and 11.4.6.1963 containers:

| Aspect | Official (pinned and observed) | pycubrid `compat.native` |
| --- | --- | --- |
| Arguments | positional only; `class_name` required `str`, `attr_name` optional `str`; keywords, `None`, `bytes`, NUL, non-integer or >32-bit types fail in the parser | same exception classes (`TypeError`, `ValueError`, `OverflowError`); messages are pycubrid's |
| Schema type range | outside 1–20 (`CCI_SCH_FIRST`..`CCI_SCH_LAST`): `InterfaceError` -30015 | `InterfaceError`, message-only args |
| Supported types | all of 1–20 are sent to the broker | CLASS 1, VCLASS 2 (flag 1) and ATTRIBUTE 4, CLASS_ATTRIBUTE 5 (flag 2) only; 3 and 6–20 raise `NotSupportedError` before I/O |
| `attr_name` | sent as FC9 arg2 only when given, for every type | same |
| Result | first row as a `list`; INT/SHORT columns `int`, other columns `str`, NULL `None`; no row: `None` | same values and types; a column other than STRING/SHORT/INT raises `NotSupportedError` |
| ATTRIBUTE DOMAIN | CCI strips the collection (0x60) and protocol (0x80) bits of the first type byte, so `SET(INT)` is `8` | same mask |
| Unencodable text | `UnicodeEncodeError` (UTF-8 conversion) | `DataError` before I/O, in the connection charset |
| Handle lifetime | closed only after a fetched row; left open on the no-row and error paths | always closed before return on the current session; a failed close retires it |
| Session | CCI may reconnect and resend FC9 while OUT_TRAN | fixed physical session, no retry/reconnect/replay; closed: `InterfaceError` |

The `native-schema-info` claim compares 63 calls and a keyword call per mode (default autocommit
True and explicit manual False) against the oracle on both servers: exact and
pattern table names, views, missing names, explicit attribute names and patterns,
class attributes and DOMAIN for scalar, NUMERIC, SET/SEQUENCE/MULTISET, BLOB,
JSON, ENUM and CHAR columns, plus the argument errors and a closed connection.
It matched on both servers; the local evidence validator rejected only the
Python version (3.12.13 instead of the lane's 3.11), so the CI lane re-runs it.
Live tests also show that each call reuses the same CAS handle id (no leak) and
leaves an open prepared result usable. Types 3 and 6–20 (which the oracle does
answer), error messages and argument tuples, fault/recovery, thread sharing and
the upstream `test_schema_info` assertions are not compared or claimed.

### Native LOB file scope and safety differences (#443)

The explicit sync native holder provides `imports(file, type="B", /)` and
`export(file, /)`, both returning `None`, transferring raw BLOB/CLOB bytes in
bounded chunks and preserving its byte position. The three positive claim
families use generated all-byte BLOBs and 175000-byte BLOB/UTF-8 CLOB values in
the real import→prepared bind→stored column→fresh fetch→export workflow. They
also cover successful populated-holder replacement and existing output overwrite.
Fixture generation and comparison do not themselves prove driver streaming.
Only the modern source file-byte equality assertion at line637 is assessed;
the PNG fixture, whole source function and legacy aliases are not certified.

The required pinned differential ran the complete claim catalog on owned
CUBRID 10.2.18.9024 and 11.4.6.1963 with Python 3.10.12 at immutable code
`33031d41d6ca49294f4fab3d93b1591efda144b3`. The maintainer-local
`official443-33031d4-combined.jsonl` records both drivers' observations; the
existing evidence validator recomputed their agreement. The scenario ledger
pins only the modern637 assertion, not the entire declaration or file API.

Separate candidate-only stored-column workflows on owned CUBRID 10.2.18.9024
and 11.4.6.1963 verified empty BLOB/CLOB output and preserved import/export
positions. They never loaded the C oracle and do not add a matched claim.
Official empty-export behavior remains source-only, not measured parity.

The pinned [C import](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/cubrid_ext/python_cubrid.c#L3331-L3420)
mutates the holder before opening its input; this implementation opens first and
adopts a staged fixed-session handle only after complete input close. The pinned
[C export](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/cubrid_ext/python_cubrid.c#L3503-L3587)
truncates/writes the destination directly and can unlink it on failure; this
implementation uses an exclusive sibling temporary file and replace-on-success.
Exact-string argument policy, populated-empty output, local error causes and
message-only `args` are deliberate differences. Invalid C creation, local I/O
faults and empty C exports are not executed differential claims. There is no
filesystem sandbox, old inode/permissions preservation, fsync guarantee or
database/filesystem transaction; staged server files retain session-owned lifetime.
See the [native file API](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/docs/API_REFERENCE.md#native-lob-files).

### Native positioning lifetime and evidence (#444)

`data_seek`, `row_seek` and `row_tell` retain the safe official physical/shadow
counter distinction, re-execute shadow and failed-relative clamps. The selected
comparison uses explicit `set_autocommit(False)` **before prepare/execute** on
both drivers and wrappers, not an inferred factory default. Root's original
257-row official-only baseline used that manual mode; its initial artifact's
omitted mode was corrected transparently. A separate official-only1537 defaultTrue
diagnosis failed after consume1205 and backward3 with CAS no-more-data -10012.
The candidate's default-mode failure retains legacy -1012; these are diagnostic
lifetime observations, not a default full-scroll match or a flag-change mandate.

Seeks are local; a later out-of-page fetch depends on the broker still owning the
same result. EOF, transaction boundaries, disconnection and stale/foreign owners
do not imply unconditional recreation. New local guards reject unsafe selector `__index__` callback
changes and undefined signed overflow while keeping message-only InterfaceError
args; `.code` is truthful client evidence, not an invented errno.

Completed candidate FC3/FC8 positions/rows and streaming/page observations are
supplemental candidate-only evidence. Requested fetch100 is not an observed page
cap; CUBRID's response sizing may return larger pages. C-extension page storage
is unexposed, and wrapper.fetchall's caller-owned list is not an internal cache
bound. Only the original seek assertions393/406/409 are mapped, not upstream
num_fields/num_rows or whole functions. See the
[native API scope](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/docs/API_REFERENCE.md#native-cursor-positioning-data_seek-row_seek-row_tell).

The #445 metadata slice follows the pinned
[tuple construction](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/cubrid_ext/python_cubrid.c#L2119-L2213),
not its differing docstring. Fresh/prepare-only and invalid-index errors carry
`.code == -30006`; closed-cursor errors carry `-30019`. Their existing pycubrid
message-only `args` differ from the native integer/message pair, as the separate
differential claim records. Integer conversion and closed/keyword precedence
are measured separately without parsing codes out of messages or inventing errno.
Cached metadata survives EOF and same-owner commit/rollback even when rows are
invalidated. Failed execution attempts hide old metadata; disconnected/foreign/
stale owners fail closed rather than risking CCI pointers. Metadata text retains
the connection codec; the pinned UTF-8 comparison is not non-UTF-8 parity.
See [API details](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/docs/API_REFERENCE.md#extended-column-metadata-result_info).

The reviewed [typed CAS design for #418](PREPARED_BINDING_DESIGN.md) defines
the first sync-only prepared scalar slice (#439), its FC2/FC3/FC6 bytes,
handle/result/transaction ownership, measured pooling-on boundary, and
failing-first test IDs. It is a design, not an available execution API or
proof of full official-driver parity. Ordinary 1.x literal binding remains
[unchanged](PARAMETER_BINDING.md).

The #611 prepared-handle correction is deliberately narrower than CCI's
same-call invalid-plan retry: only after a complete broker execution error,
the *next explicit user execute* refreshes a non-LOB handle on its original
session and sends one FC3. The original error is still visible. This avoids
replaying a statement that might have taken effect; transport errors and LOB
bindings are not automatically retried. The legacy `-1024` wire error is
CCI's normalized `CAS_ER_STMT_POOLING=-10024`, not this project's older
`ER_STMT_POOLING=-15` constant; neither integer alone authorizes replay.
See the pinned [CCI retry path](https://github.com/CUBRID/cubrid-cci/blob/7d1eb8f40f04089b8218d08e36e2c24a2de11b24/src/cci/cas_cci.c#L1411-L1424)
and the [10.2](https://github.com/CUBRID/cubrid/blob/v10.2.13.8953/src/broker/cas_execute.c#L1265-L1275)
and [11.4](https://github.com/CUBRID/cubrid/blob/v11.4.6.1963/src/broker/cas_execute.c#L1647-L1689)
broker paths that can surface pooling errors after entering execution.

### Evidence and intentional safety deviations

Source contracts follow the pinned wrapper/native implementations, not conflicting
docstrings: [wrapper construction](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/CUBRIDdb/connections.py#L15),
[cursor adaptation](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/CUBRIDdb/cursors.py#L234),
and [native implementation](https://github.com/CUBRID/cubrid-python/blob/e75ec36b2a92b8829a49a967a29a1fbb9d7c322b/cubrid_ext/python_cubrid.c#L1323),
with CCI gitlink `7d1eb8f40f04089b8218d08e36e2c24a2de11b24`.

Maintainer-local evidence `native-e75-oracle.y5UnxU` contains README,
`observations.jsonl` and `verify_observations.py`: exact e75+7d build, Python 3.10.12,
33 typed records from static SELECTs on CUBRID 10.2.18.9024/11.4.6.1963. It measured
scalar tuple rows, integer null_ok, metadata containers and initial autocommit=True.
Collection literals returned lists of strings and codes 104/96 or 72/64, not stored
SET proof or query-independent precision. Stored columns, LOBs, schema_info,
charset/HA and fault behavior remain unverified by that oracle; #446 tracks wider
portable differential evidence. That earlier observation does not certify native parity.

For #439 P11, the **implemented** sync scalar cursor was compared after its
public owner was built, using official `cubrid-python`
`e75ec36b2a92b8829a49a967a29a1fbb9d7c322b` and its CCI gitlink
`7d1eb8f40f04089b8218d08e36e2c24a2de11b24`. The isolated Python 3.10.12
native extension had SHA-256
`53861f3a058addb6131dab0796281ae9783209916cb6f6bfc3d26ae097114a84`;
the pycubrid implementation head was `f917a97b5095da826db4a0b0f6883ab5c1d35eb8`.
The upstream build wrapper needed a **temporary local-only** fix for its
obsolete static-library path and Bash invocation; CCI and extension C source
were not changed. The reproducible probe ran on CUBRID 10.2.18.9024 and
11.4.6.1963: four non-NULL case families on each server matched exactly
(INT min/zero/max repeated SELECT, quoted/backslash/Korean and empty string
SELECT, repeated two-bind INSERT with autocommit on and off and independent
visibility checks). Its verifier reported 8 matching cases and 4 classified
deviations: official native `bind_param(None)` raised `SystemError` for INT and
VARCHAR on both servers, whereas pycubrid returned SQL NULL. The native NULL
failure is **not** a parity pass. This selected comparison does not certify
collections, LOBs, arbitrary server settings or full official-driver parity;
\#446 owns the broader differential gate.

- Native direct `bind_param(None)` raises `SystemError`; later execution of an
  unbound slot is not explicit NULL-binding success. The #439 compatibility
  cursor safely binds explicit SQL NULL and rejects an incomplete slot before
  FC3. This is a deliberate deviation, not identical native behavior.
- Native collection NULL became ''. Preserve None versus genuine empty text; do not
  reconstruct native text by `str()` of ordinary decoded values. Typed import needs
  explicit element type and None for SQL NULL, not a lossy string sentinel.
- Advance LOB position by actual transferred bytes; short writes raise. Do not copy
  requested-length advancement or unsafe short-read buffers; retain ordinary #394 safety.
- Reject excess factory arguments and unsupported mapping calls instead of silently
  discarding them or treating mapping keys as bound values.

These are explicit differential classifications, not blanket waivers or
"unsupported therefore complete" entries. Unaffected behavior needs exact comparisons;
NULL/data preservation needs tests. Missing stored-type evidence blocks that dimension's
certification, not independent prepared-core work.

### Official driver differential gate (#446)

Each official behavior pycubrid claims is recorded in
[`tests/fixtures/official_differential_claims.json`](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/tests/fixtures/official_differential_claims.json).
A claim is either `match` (same Python type and value as the official driver) or
`deviation` (a reason, an owning issue and the exact observations of both
drivers). It names the inventory operations and upstream scenario ids it
exercises. Each claim has one live case in `tests/test_official_differential.py`,
which runs the same SQL, values and autocommit settings through pycubrid and
the official driver on one server. A mismatch fails, and so does a classified
deviation whose observed values change on either side.

**Oracle provenance.** `build_official_oracle.py` fetches cubrid-python
`e75ec36b2a92b8829a49a967a29a1fbb9d7c322b`, checks that its `cci-src` gitlink is
`7d1eb8f40f04089b8218d08e36e2c24a2de11b24` and fetches that CCI commit. It builds
the CCI static library with CMake directly, using CCI's tracked bundled OpenSSL
1.1.1f libraries, and compiles the unchanged `cubrid_ext/python_cubrid.c`. The
upstream `setup.py`/`build_cci.sh` wrapper is not run and no upstream file is
patched, unlike the earlier maintainer-local #439 build. Only the upstream
`version.h` template is rendered outside the source tree. The script records
both commits, the toolchain and the extension SHA-256 in `oracle.json`. It
supports Linux x86_64 only. TLS is not exercised through the oracle.

**Required lanes.** The `official-differential` job in regular CI is part of the
CI Gate. It is skipped only for docs-only changes. It runs Python 3.11 against
CUBRID 10.2 and 11.4 and caches the oracle build, keyed by the build script
hash, which contains both pins. The same job gates the nightly and release full
matrix. With `PYCUBRID_OFFICIAL_ORACLE_REQUIRED=1`, the following fail instead of
skipping:

- a missing driver or manifest, or an extension hash that differs from the manifest;
- zero cases, or a claim without a result on either server;
- a mismatch, or an unclassified divergence.

The lane audit (`check_integration_lanes.py --lane official`) rejects every
skip. The per-case JSON Lines evidence and its summary are uploaded as the
`official-differential-evidence` artifact. The evidence records Python, server
and driver versions, the pycubrid commit and every observation. Without
`PYCUBRID_OFFICIAL_ORACLE_REQUIRED=1` (offline, other integration lanes, local
runs) the module skips even if some other `CUBRIDdb` build is importable. Such
runs never certify a claim. The evidence check recomputes each outcome from
the recorded observations and the ledger. It does not trust a recorded outcome
label.

The counts below are generated from the ledger. Do not edit them by hand. Run
`python check_official_differential.py --write-docs` after changing a
claim. The offline check fails on stale counts, unknown inventory or scenario ids,
claims without cases and oracle pins that differ from the build script.

<!-- official-differential-summary:start (generated by check_official_differential.py --write-docs) -->

| Surface | Match | Classified deviation | Total |
| --- | ---: | ---: | ---: |
| Wrapper (`CUBRIDdb`) | 18 | 4 | 22 |
| Native (`_cubrid`) | 34 | 13 | 47 |
| **Total** | **52** | **17** | **69** |

- Oracle: cubrid-python `e75ec36b2a92`, CCI `7d1eb8f40f04`, Python 3.11
- Required servers: CUBRID 10.2, CUBRID 11.4
- Classified deviations: `fetch-monetary` (#344), `description-size-and-null-ok` (#438), `prepared-bind-null` (#439), `bind-multiset-duplicates` (#440), `bind-sequence-order` (#440), `bind-set-null-text` (#440), `bind-set-empty-string` (#440), `bind-set-python-int` (#440), `bind-set-nul-truncation` (#440), `bind-set-error-classes` (#440), `wrapper-collection-null-element` (#610), `wrapper-collection-errors` (#610), `lob-bind-without-value` (#441), `lob-error-classes` (#441), `lob-fetch-into-closed-or-foreign` (#441), `native-result-info-error-args` (#445), `native-position-error-args` (#444)

<!-- official-differential-summary:end -->

These claims cover the bounded measured slices: stored scalar fetches, a static scalar
row and description, the #466 qualified wrapper row-conversion subset, #662 manual
commit/rollback visibility, the #439 prepared INT/string subset, #440 native
collection binding, #441/#442 native LOB handle/stream behavior, the bounded #443
successful raw-file workflow and #467 cached settings with safe effective setter
values. Wrapper collection shapes, broader LOB file/fault behavior, HA and every
other inventory operation remain uncertified
until they have claims here. The claim counts are not a parity percentage.

### Migration targets and small delivery acceptance

> **Removed in 1.18.0.** The `pycubrid.compat` import recipes below now raise `ImportError`; see the [migration guide](COMPAT_MIGRATION.md).

For ordinary queries keep existing imports unchanged. The explicit native
namespace now supports bounded sync scalar, collection and LOB prepared execution
plus the #467 settings and #666 utility subsets; the wrapper constructs/closes connections and
delegates autocommit, explicit commit/rollback and server version/query ping, and offers the bounded #466 row cursor over native scalar binding.
For callers within that subset, wrapper migration is
`import CUBRIDdb` → `from pycubrid.compat import cubriddb as CUBRIDdb`; native migration
is `import _cubrid` → `from pycubrid.compat import native as _cubrid`.
For manual transactions, wrapper callers use `conn.autocommit = False`; native
callers must use `conn.set_autocommit(False)`—native member assignment changes only
a snapshot. NULL consumers replace ''-as-NULL tests with `is None`, retaining actual
empty strings. Binary LOB users retain ordinary bytes APIs, not compatibility Unicode reads.

| Provisional leaf | Acceptance / dependency |
| --- | --- |
| M factories / M sharing | #465 delivers explicit construction/close, aliases, DSN/user/autocommit defaults and native-wrapper identity without changing ordinary behavior. Sharing/lifecycle serialization remains separate and gates threadsafety=2; no prepared engine or global switch is implied. |
| M prepared / typed binding | #439 after #418 and this contract: exact count/return/positional/NULL/error checks; #440 native collection binding and #441 native LOB handle fetch/bind are delivered with live differential claims. |
| M conversion / charset / HA | #466 delivers tuple/dict rows and connection-local converters over the scalar subset; #86 delivers charset encoding (without a retained wrapper `charset` attribute). HA/URL options remain a separate leaf requiring failover evidence. Parsing options or upstream default_cursor stubs alone are incomplete. |
| S batch / errors / identity | Separate native batch records using existing arbitrary-SQL transport, namespace exception/export adapters, and broker-driven identity leaf with fresh/transaction/CALL/non-auto controls. Preserve ordinary first-error and cached-string behavior. |
| M settings / navigation | Effective server operations versus four cached members; #444 seek/position; separate next_result/execute-option/query-plan leaves. Stubs/flags do not complete capabilities. |
| S/M metadata / schema / LOB | #445 value/type/15-field metadata; #412/#455–457 owned schema reuse; #442 actual byte-position/short transfers; #443 files. Each is a focused slice, not a monolithic facade PR. |
| M differential evidence | #446/#351 compare each delivered slice at pinned native revisions, including stored collection NULL/empty/order/duplicates, LOB UTF-8 failures and ordinary SQLAlchemy smoke compatibility. Source accounting is not passing parity. |

The #465 foundation declares explicit submodule `__all__`, extends the existing
public-API checker's tracked modules/classes and RELEASE_POLICY §1, and regenerates
the baseline in the same PR. Future API slices must update that baseline again.
There are no new root aliases or async changes. New explicit APIs are MINOR
additions; ordinary promise corrections remain PATCH. #438 selected the design,
while #465 delivers construction only, not the remaining leaf capabilities.
\#396 remains open until its scoped capabilities and verification are complete.

## Source discrepancies are not parity targets

The catalog retains discrepancies instead of silently normalizing them:

- Wrapper `callproc()` and `nextset()` are stubs despite descriptive docstrings.
- `result_info()` implements a different ordering of its first fields than its
  docstring; the recorded order follows tuple construction in the pinned source.
- Native execute parses option default `0`; its docstring describes QUERY_ALL.
  `bind_param` parses integer default `0`, not its documented `None` default.
- Native schema_info requires class_name; Set.imports requires the type argument,
  despite optional/default wording in their documentation.
- Schema-info constructs a row list despite tuple wording in its documentation;
  native insert_id returns an integer, unlike pycubrid's string convenience API.
- Package `__all__` advertises names without established package assignments;
  the catalog distinguishes advertised exports from functioning operations.
- Wrapper charset conversion, collection element inference, LOB short-transfer
  accounting/text decoding, and selected LOB-column handling need independent
  contract evidence. Source observation is not a new executed defect claim.

Genuinely internal details have explicit exclusion rationales. For example,
`_set_charset_name` says it is internal and must not be called by users; the
wrapper's public charset capability remains included as a gap. Native ABI layout,
CCI pointers, allocators/destructors and memory-address formatting are not copied.
An operation is never excluded simply because it is implemented in C.

## Verification and provenance

Run the offline consistency checks with:

```bash
python -m pytest tests/test_official_api_inventory.py -q
```

They validate accounting and currently named targets, without importing the
native driver, opening a database, or converting a mapping into parity proof.
Source-scenario accounting (#437) is a separate deliverable. Official comparison
evidence comes only from the live differential gate described above (#446):

```bash
python check_official_differential.py   # offline claims/docs structure
```

We acknowledge the official driver's maintainers and contributors. Descriptions
here are independently paraphrased from the pinned source; no upstream source
or docstrings are copied wholesale. Existing [NOTICE](https://github.com/cubrid-lab/pycubrid/blob/main/NOTICE) and
[third-party reference notes](https://github.com/cubrid-lab/pycubrid/blob/main/THIRD_PARTY_LICENSES.md#reference-test-suite)
remain authoritative for provenance and licensing limits. This catalog adds no
license inference, runtime dependency, or permission to reuse upstream source.
