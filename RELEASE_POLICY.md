# Release Policy

This document specifies the versioning, compatibility, and release rules that
the pycubrid project follows starting from version 1.0.0. It exists so that
users, downstream integrators (e.g. `sqlalchemy-cubrid`), and contributors can
make decisions with predictable expectations about backward compatibility.

The policy is enforced both by human review and by an automated CI gate
(`scripts/check_public_api.py` + `api-baseline.json`). Any change to the
declared public API surface fails CI unless the baseline is regenerated and
committed in the same change, which forces every surface change to surface
explicitly in pull-request review.

Every release ships the same way: a reviewed release-please PR (generated commits plus curated
`CHANGELOG.md` section, including the Upgrade notes and the classification in
§7) is merged, and `publish.yml` releases it. There is no manual tag or publish
step; see [`RELEASING.md`](RELEASING.md).

**Release cadence:** pycubrid aims to review and publish meaningful releases
approximately every two weeks, but skips empty cycles. Critical fixes may be
released earlier after the normal reviews and checks. The cadence never
overrides compatibility requirements, release gates, or the existing
`pycubrid.compat` published-warning/28-day retirement period. See
[Release cadence](RELEASING.md#release-cadence) for operational details.

## 1. Public API Surface

The **public API** of pycubrid is exactly the union of:

1. Every name listed in `pycubrid.__all__`.
2. Every name listed in `pycubrid.aio.__all__`.
3. The following classes, which users receive as return values from public
   factory functions and therefore depend on transitively:
   - `pycubrid.connection.Connection`
   - `pycubrid.cursor.Cursor`
   - `pycubrid.aio.connection.AsyncConnection`
   - `pycubrid.aio.cursor.AsyncCursor`
   - `pycubrid.lob.Lob`
4. For each public class, every public attribute (name not starting with `_`),
   every public method, and the user-facing dunder allow-list:
   `__init__`, `__enter__`, `__exit__`, `__aenter__`, `__aexit__`, `__iter__`,
   `__aiter__`, `__next__`, `__anext__`, `__repr__`, `__str__`.

`pycubrid.compat` is not public API. It was removed through §3 and remains only as an
error-only import tombstone (#1130).

The exact, machine-checkable definition is encoded in `scripts/check_public_api.py`
and serialized as `api-baseline.json` at the repository root.

### Out of Scope

Nothing else is part of the public API. In particular, the following are
explicitly excluded and may change in any release, including patch releases,
without notice:

- Any name starting with an underscore, anywhere.
- Any module under `pycubrid` whose name starts with `_` (e.g. `_cursor_common`,
  `_connection_common`).
- The wire protocol classes in `pycubrid.protocol` and `pycubrid.packet`.
  They implement the CAS wire protocol and may evolve as CUBRID itself
  evolves; users must not import from them directly.
- `pycubrid.constants` (CAS function codes, data-type codes, framing constants).
  These are tied to the wire protocol and are not a user-facing surface.
- The data in the `pycubrid.error_codes` tables: `CUBRID_ERROR_CODES` (the
  descriptions that `get_error_description()` returns) and
  `CAS_ERROR_TO_SQLSTATE` (SQLSTATE metadata). It may grow over time, and an
  entry that does not match CUBRID `src/base/error_code.h` is corrected or
  removed. Which exception class a native code raises is not covered by this
  exclusion; see the exception-class rule below.
- The `pycubrid.timing` module beyond the `TimingStats` re-export from the top
  level. The internal accumulator implementation may change.
- Type annotations on public methods. Refining a type (e.g. `Any` → a more
  specific union, or adding `| None` to make a previously implicit case
  explicit) is not considered a breaking change.
- Exception messages and SQLSTATE codes returned in error metadata. The
  exception **class** is part of the public surface; the textual message
  attached to an instance is not.
- Behavior that is not documented in `docs/` or covered by an offline test.

<a id="2-semantic-versioning-rules"></a>

## 2. Versioning Rules

pycubrid 1.x protects its **PEP 249 / DB-API core**, including ordinary data,
transaction and session correctness. The project also publishes Python/CUBRID-
specific **extension APIs** that may evolve or be retired in a later 1.x MINOR,
but **only after an individual, reviewed decision and proportionate migration
disclosure under §3**. The opt-in Compat tier retains its separately promised,
stricter published-warning and 28-day retirement process.
This is a documented departure from strict [Semantic Versioning
2.0](https://semver.org/) for non-core interfaces, not permission to break the
standard DB-API contract or to make unannounced removals.

The earlier 1.x guarantee for ordinary public extensions was broader. This is
a **prospective policy change** (#1144): those published promises are not
retroactively reinterpreted, and no existing extension is automatically
approved for removal. A version range such as `<2.0` can still select an
announced breaking MINOR. Read the Upgrade notes of every MINOR release.

Starting from **1.0.0**, version components have the following meaning:

- **MAJOR** (`x.0.0`) — Required for breaking changes to the protected
  PEP 249 / DB-API core (apart from the narrow PATCH security exception),
  and for broad API restructuring without an approved extension retirement.
  An individually approved non-core extension can instead change in a MINOR
  under the safeguards below.
  The next major version is `2.0.0`.
- **MINOR** (`1.x.0`) — Normally adds backward-compatible functionality.
  May also change an individually approved **non-core extension** under the
  proportional review, migration and disclosure process in §3; no universal
  28-day wait applies to ordinary extensions. The already-deprecated
  **Compat tier has a stricter, separate 28-day rule**. A MINOR must not
  break the DB-API core, silently change a signature, or treat this policy
  itself as a deprecation warning for every extension.
- **PATCH** (`1.x.y`) — Backward-compatible bug fixes only. Must not add new
  public API, and never retires or removes anything, whatever its tier. The only
  exception is a security fix that cannot be made compatibly: it may change the
  affected behavior under §5, must change no more than the fix requires, and
  must say so in a `CHANGELOG.md` Upgrade note. A PATCH release may add a
  deprecation warning only to correct a warning that a MINOR release already
  announced (see the notice rule in §3).

### Stability tiers

The tiers say what kind of change a name can receive. They do not rank the
quality of its implementation.

| Tier | Covers | Breaking change allowed in |
|---|---|---|
| **DB-API core** | PEP 249 module constants and exception/type contracts, standard connection/cursor methods (including `connect`, `cursor`, `execute`, `executemany`, `fetch*`, `commit`, `rollback`), their sync/async equivalents, and essential data, transaction and session correctness | MAJOR only, apart from the PATCH security exception above |
| **Project extensions** | Public pycubrid-specific options, methods and types beyond the protected DB-API core, for example the opt-in `executemany(..., prepared=True)` mode; classification of any particular change requires an explicit, reviewed issue decision | MINOR **only** after the §3 extension-specific review and migration process; MAJOR otherwise |
| **Compat (optional)** | The `pycubrid.compat` namespaces and returned classes while they remain published; see the specific retirement in #1120 | MINOR, after the §3 retirement process; MAJOR otherwise |

**The Compat tier is empty after the release that removed `pycubrid.compat`
(#1130).** The row above records what §3 retired.

Do not infer that a public API can be removed just because PEP 249 does not
name it. **Existing ordinary-driver extensions were previously covered by a
strict 1.x guarantee; §4 acknowledges the prospective withdrawal of that
promise.** Each proposed change must independently identify the affected
extension, explain why the DB-API/core semantics remain intact, compare
alternatives, assess consumers and obtain a maintainer decision **before**
approving its migration plan. Absent that decision and release disclosure, the
published API remains supported. A previously published warning for
`pycubrid.compat` does **not** count as notice for another API.

Existing stricter domain contracts still apply. In particular,
[`docs/PARAMETER_BINDING.md`](docs/PARAMETER_BINDING.md#compatibility-policy-1x)
continues to reserve its documented parameter-style, mapping, literal and
error-class changes for a MAJOR release. The new extension option does not
silently reclassify these correctness contracts as optional. Any proposal
to revise such a guarantee is a separate compatibility-policy decision,
not an API-refactor side effect.

Deprecating a DB-API core name remains a MINOR announcement, but its breaking
phase still requires a MAJOR release.

A "structural signature change" includes any of the following on any public
callable:

- Adding a required parameter (one without a default).
- Removing any parameter (positional or keyword).
- Renaming any keyword-accepting parameter.
- Changing a parameter's kind (e.g. positional-or-keyword → keyword-only, or
  positional-only → positional-or-keyword).
- Reordering positional parameters, or inserting an optional positional
  parameter before any existing positional parameter (binding by position
  silently changes).
- Removing the default value from an existing parameter (turns an optional
  parameter into a required one for callers that did not supply it).
- Removing or renaming a method, property, classmethod, or staticmethod on
  a public class.
- Removing an entry from `__all__` of a tracked module.
- Changing the value of a public scalar constant such as `paramstyle`,
  `apilevel`, or `threadsafety`. These are part of the PEP 249 contract; the
  `compat-check` gate captures their values, not just their types.

Adding optional parameters with defaults *at the end of the parameter list*,
adding new methods, adding new exception subclasses, and adding new public
modules are all permitted in minor releases.

### Staged explicit compatibility namespaces (#438, #465, #439, #440, #441, #442, #467, #466, #445, #444, #610, #1011)

The selected [additive design](docs/UPSTREAM_COMPATIBILITY.md#selected-additive-contract-438)
includes `pycubrid.compat.cubriddb` construction (#465) and autocommit access
(#467), plus the bounded
sync prepared INT32/string/NULL cursor in `pycubrid.compat.native` (#439;
#840 widens its scalar binds to `bool`, BIGINT, DOUBLE, NUMERIC, DATE, TIME,
DATETIME, DATETIMETZ and VARBIT),
with its SET/MULTISET/SEQUENCE binding (`connection.set()`, `native.set`,
`set.imports()`, `cursor.bind_set()`, #440) and BLOB/CLOB handle fetch and bind
(`connection.lob()`, `native.lob`, `lob.close()`, `cursor.fetch_lob()`,
`cursor.bind_lob()`, #441), followed by the native-only LOB byte-position
stream (`lob.write()`/`read()`/`seek()` and `SEEK_*`, #442).
Native cached settings and separate effective autocommit/isolation setters
are the additional #467 subset. #466 adds qualified
`pycubrid.compat.cursors.Cursor/DictCursor` row cursors and connection-local
conversion over the existing native scalar prepared path; #610 adds their
collection arguments over the #440 binding and `executemany()`. Abandoned
wrapper cursors receive best-effort same-session cleanup; deterministic
resource release still requires explicit close.
#445 adds native-only `cursor.result_info([n])` over measured cached 15-field
metadata without changing ordinary/wrapper descriptions, row position or APIs.
#444 adds native-only absolute/relative seek and shadow-counter tell over a live
current SELECT; explicit manual mode before preparation is the measured cross-page
prerequisite. No wrapper forwarding or default-mode lifetime promise is added.
#1011 adds native-only first-row `connection.schema_info()` for
CLASS/VCLASS/ATTRIBUTE/CLASS_ATTRIBUTE; other schema types fail explicitly.
Only their implemented factories, connection and cursor methods are public;
no wrapper LOB execute, public async prepared API, threadsafety declaration or
complete native/DB-API parity is promised. The checker and baseline cover
both explicit modules and returned classes.

**Stability: provisional from 1.9.0.** Official-driver parity (#396) is still
being built, and its shape follows measurements of the official driver rather
than a finished design. Until this policy and `CHANGELOG.md` declare the
namespaces stable:

- Names under `pycubrid.compat` (including `compat.cubriddb`, `compat.native`
  and `compat.cursors` and the classes they return) that were first released in
  1.9.0 or later are exempt from the MINOR guarantee above. A MINOR release may
  rename, remove or change the signature or behavior of such a name, and must
  say so in a `CHANGELOG.md` Upgrade note. PATCH releases stay backward
  compatible for them.
- Names already in the 1.8.0 baseline (`git show v1.8.0:api-baseline.json`)
  keep the full guarantee of this section until they are retired through §3.
  They are not provisional and never were; §4 records that the promise to keep
  them for the rest of 1.x is withdrawn.
- This Compat work does not change `pycubrid` or `pycubrid.aio`.
  Their other extensions can evolve only under the separate #1144 policy and
  an API-specific §3 decision and notice.
- The checker and baseline tracked every compat name until the removal, so a
  provisional change appeared as an explicit baseline diff in review.
These are **MINOR** additions while ordinary behavior stays unchanged;
documented ordinary bug corrections remain **PATCH**. The staged work does not
authorize a default replacement, 2.0 migration, new dependency, version/tag/PyPI
publication or a security-support change.

**Retired (#1120, #1130).** The functional `pycubrid.compat` layer was removed in a
1.x MINOR release through §3, after the 1.17.0 warning. `pycubrid/compat/__init__.py`
remains only to raise `ImportError` with the [migration guide](docs/COMPAT_MIGRATION.md).
The text above in this subsection is the historical contract.

### Typed collection parameters (#567)

`pycubrid.types.Set`, `Multiset` and `Sequence` (also exported from
`pycubrid`) are a **MINOR** addition: new public classes and `__all__` entries
that ordinary sync and async cursors render as `SET{...}`, `MULTISET{...}` and
`SEQUENCE{...}` literals. Every input that binds or fails today keeps its
literal and its exception class (plain `set`/`list`/`tuple` parameters still
raise `ProgrammingError`; only the message now names the typed classes), and
fetched collections keep their `decode_collections` containers. Changing a
rendered keyword, element rendering or the rejection of nested collections is
governed by the [parameter binding policy](docs/PARAMETER_BINDING.md#compatibility-policy-1x).
Unreleased follow-up hardening (immutability against re-`__init__`,
`copy`/`pickle` support, a `ProgrammingError` instead of a leaked
`AttributeError` for a bypassed-`__new__` instance, and rejecting `dict`/
unordered-`Sequence` constructor arguments) stays part of this same
unreleased **MINOR** entry rather than a separate release note, since #567
has not shipped in a release yet.

### What the gate does *not* detect

The `compat-check` CI gate captures the structural surface — names,
descriptor kinds, parameter shapes, and scalar constant values. It
intentionally does **not** detect, and therefore the reviewer must catch
in code review:

- Behavioral changes that keep the signature intact (e.g. `commit()` now
  rolls back on certain errors that previously raised).
- Default *value* changes on parameters (e.g. `fetch_size=100` → `fetch_size=200`).
- Type annotation changes (these are routinely refined without affecting
  behavior; the gate ignores them by design).
- Identity changes of public type objects such as `STRING`/`BINARY`/`NUMBER`/
  `DATETIME`/`ROWID` (the gate records the type tag, not the value identity).
- Exception message text or SQLSTATE values returned at runtime.

## 3. Breaking-Change Process

Breaking changes to the protected DB-API core require a MAJOR release, apart
from the existing narrow security exception. A non-core project extension
may be retired or incompatibly changed in a MINOR **only** through the
project-extension process below. Compat uses a separate, stricter process. The pre-existing Compat exception also allows
provisional Compat names first released in 1.9.0 or later to change in a MINOR,
as documented in §2. That historical provisional exception does not apply to
ordinary `pycubrid` or `pycubrid.aio` extensions. It still requires an
auditable `api-baseline.json` diff and an Upgrade note, even when no prior
warning is required for those provisional Compat names.

The full process for a MAJOR-version breaking change is:

1. Open an issue tagged `breaking-change` describing the motivation and
   migration path before any code is written.
2. Implement the change on a topic branch.
3. Regenerate the API baseline:

   ```bash
   python scripts/check_public_api.py --update
   ```

4. Commit `api-baseline.json` together with the source change so the surface
   diff is auditable in pull-request review.
5. Add an entry to the `### Upgrade notes` section of the relevant `CHANGELOG.md`
   version, the only allowed heading for this (`scripts/lint_changelog.py`),
   describing what changed, why, and how users migrate. The entry must include
   concrete before/after code under a bold `Migration` label.
6. Land the change on `main`, then prepare the release PR with
   `gh workflow run release-please.yml` after a reviewed breaking commit or `Release-As: X.0.0` override: it proposes
   `__version__` in `pycubrid/__init__.py` (the single source that
   `pyproject.toml` reads) and dates the CHANGELOG section.
7. Merging the reviewed release PR releases `vX.0.0` automatically
   (tag, GitHub Release, PyPI, cookbook verification; see `RELEASING.md`).

The CI gate (`compat-check` job) will fail any pull request that changes the
public surface without also updating `api-baseline.json`, which is exactly
how this policy is enforced in practice.

### Project-extension changes in a MINOR release

This exception is for an individual, **already published non-core API** in
`pycubrid` or `pycubrid.aio`. It is not a license to break the DB-API
contract or to label existing exports experimental after publication.
There is no blanket 28-day wait for ordinary extensions; the appropriate
migration notice depends on actual consumer impact.

1. **Decision before implementation:** the maintainer records the exact API,
   existing caller scenarios, alternatives, downstream/consumer assessment and
   why retaining compatibility is impractical. A green test or updated API
   baseline is not product approval.
2. **Practical migration:** the breaking MINOR's Upgrade notes describe the
   change plainly, explain the reason and give concrete before/after code or
   a documented absence of a substitute. For removal/rename, provide English
   and Korean migration guidance. If an earlier deprecation warning is
   feasible, normally ship it first; if omitted, explain why and record the
   chosen notice in the issue. Avoid warning on bare `import pycubrid`.
   There is **no fixed release-count or calendar-day requirement** for these
   ordinary extensions.
3. **Version and user risk:** review the resulting public API baseline diff,
   full CI and release checks; retain the `BREAKING CHANGE` marker and an
   intentional `Release-As: X.Y.0` override under `RELEASING.md`.
   Disclose that `<2.0` dependency ranges can select this release
   automatically; callers needing a fixed legacy API must constrain versions.
4. **Safety:** core PEP 249 semantics, data precision, transaction/session
   correctness and stricter documented binding guarantees cannot be
   reclassified as optional by this procedure. PATCH releases remain
   backward compatible apart from §5.

The decision and migration plan can be recorded in **one issue and one PR**.
Do not create an extra approval workflow, a universal deprecation timetable
or a new CI gate. This policy revision alone does **not** announce or
authorize removal of any specific extension.

<a id="deprecation-based-retirement-in-a-minor-release"></a>

### Compat retirement in a MINOR release

A published `pycubrid.compat` name may be removed in a MINOR only when
**all** of the following hold. This narrower process preserves the
existing published warning, user notice and explicit decision in #1120.
It cannot be used to shorten that notice or to break the protected
DB-API core; a removal PR cannot grant itself an exception.

1. **A warning has shipped.** At least one earlier **published** MINOR release
   emits a warning that users can see when they actually use the name. The
   warning names the migration guide. Importing `pycubrid` or `pycubrid.aio`
   must not warn. Because Python hides `DeprecationWarning` outside `__main__` by
   default (PEP 565), the warning uses `FutureWarning` unless the deprecating
   pull request documents and tests why a hidden-by-default category is enough.
2. **The announcement has shipped.** That same release has a `### Deprecated`
   entry in `CHANGELOG.md`, says in its Upgrade notes that a later MINOR release
   will remove the identified Compat name, and publishes an English
   migration guide with its Korean counterpart. The guide gives before/after
   examples and says plainly when no equivalent exists. A documentation-only
   announcement does not satisfy this rule or rule 1.
3. **The notice period has elapsed.** At least **28 calendar days** pass between
   the notice start (below) and the merge of the release pull request of the
   affected version. Both this period and rule 1 are required: a number of
   releases does not replace the time, and the time does not replace a release.
   28 days is a floor. The maintainer sets a longer period when the affected-user
   assessment calls for it, and records it before the warning release ships.
4. **The decision is recorded.** An issue labelled `breaking-change` records the
   explicit maintainer decision, an affected-user assessment based on evidence
   (never an assumption that there are no users), the correction plan if the
   release causes a regression (for example yanking under §5 and a replacement
   release), and the accepted residual risk from rule 6.
5. **The change is reviewed in full.** The Compat retirement is its own
   pull request. It regenerates `api-baseline.json` with the tracked removal
   (steps 3–4 above), and its `CHANGELOG.md` entry follows step 5 above. The release is called an intentional breaking
   MINOR release in its Upgrade notes. No required check, `compat-check` or
   release gate is skipped or loosened to land it. A `compat-check` failure is
   fixed with the reviewed baseline diff. [`RELEASING.md`](RELEASING.md#breaking-minor-release)
   defines the version mechanics.
6. **The upgrade risk is disclosed.** The Upgrade notes state that a compatible
   version range such as `pycubrid>=1.8.0,<2.0` can install the breaking MINOR
   automatically. Warnings and notes reduce this risk but cannot remove it: only
   an upper bound below the affected version protects a consumer that has not
   migrated.

**When the notice period starts.** The clock starts at the PyPI upload time of
the first release that satisfies rules 1 and 2, in UTC, read from the PyPI JSON
API (`urls[].upload_time_iso_8601`). Merging, tagging or a GitHub Release does
not start it. A delayed, failed or abandoned release does not start it. If the
warning release is yanked, or the warning turns out not to reach users (it does
not fire on actual use, or its link is dead), the clock restarts at the PyPI
upload of the release that corrects it. That correction may be a PATCH release,
and the MINOR release requirement in rule 1 stays satisfied by the original
release if it was not yanked.

Security exceptions (§5) do not shorten the notice: a vulnerability in an
optional-tier name is fixed in that name, or handled as a PATCH under §2, rather
than used as a reason to remove the name early.

## 4. Acknowledged Historical Violation

Version **1.2.0** (2026-04-19) removed dict (mapping) parameter style from
`_bind_parameters()` in a minor release, in violation of the policy declared
in 1.0.0. The change was documented in the changelog with a `**BREAKING**`
marker but no major version bump occurred.

This release policy and the `compat-check` CI gate are introduced specifically
to prevent any further occurrences of this pattern. The 1.2.0 violation is
acknowledged in `CHANGELOG.md` and not silently rewritten.

The project remains on the 1.x line; this violation is not a precedent for
unannounced breaks. The protected DB-API core retains its 1.x compatibility
guarantee. The deliberate, separately announced withdrawals below concern
opt-in Compat and independently approved project extensions, not arbitrary
breaking changes.

### Prospective revision of ordinary-driver extension guarantees (#1144)

Earlier 1.x releases and this policy guaranteed that even pycubrid-specific
extensions on ordinary `pycubrid` and `pycubrid.aio` surfaces would not
break before 2.0. That guarantee was a real user-facing commitment, and
changing it has compatibility and trust costs. Starting when this amended
policy is published, the project instead gives **PEP 249/core behavior**
the strongest protection and permits a *particular* non-core extension to
change in a future 1.x MINOR only after the separate §3
project-extension decision and migration process.

This change **does not** claim that existing extensions were experimental or
unsupported when released, and it is not itself the warning release or
permission to remove any specific API. A reviewed issue must first identify
the exact extension and justify its classification and user migration. The
maintainer then chooses proportionate notice and documents the migration in
the release. Earlier published warnings are recommended where practical,
but the fixed 28-day Compat period does **not** apply to ordinary extensions.
Consumers using `<2.0` ranges can receive that breaking MINOR automatically;
release notes and advance warnings cannot eliminate that risk.

### Withdrawn 1.x guarantee for 1.8.0 Compat names

The **1.9.0 Upgrade note** (2026-10-04) and earlier revisions of §2 and §3 promised
that the `pycubrid.compat` names released in 1.8.0
(`git show v1.8.0:api-baseline.json`) "keep the normal 1.x guarantee", which means
they would stay for the rest of the 1.x line. **#1124 withdraws that promise.** The change is a deliberate
reversal, not a clarification:

- Those names were not provisional, and this document does not say that they were.
  The 1.9.0 note stays as published and is not rewritten.
- Removing them in 1.x breaks a commitment that consumers could reasonably have
  relied on. That costs trust, and the project accepts that cost openly instead of
  releasing 2.0 only to retire a non-core API.
- Consumers with a compatible range such as `<2.0` can receive the removal release
  automatically, and no release note prevents that (§3, rule 6).
- The #1124 withdrawal covers only the Compat optional tier and does
  not itself alter ordinary-driver APIs. The separate, prospective #1144
  policy above allows independently approved project-specific extension
  retirements while retaining the protected DB-API core. PATCH releases
  remain compatible apart from the security exception in §2.
- The withdrawal removes nothing by itself. Every §3 rule still applies, so these
  names stay supported until a release that satisfies them.

## 5. Yanking and Security Releases

- A release containing a serious bug or security regression may be yanked from
  PyPI via `pip yank`. A yanked release remains discoverable but pip refuses
  to install it by default; a replacement patch release is published.
- Security fixes are released as soon as a fix is available, on whichever
  patch line of the current `1.x` series is affected. Older minor lines are
  not back-ported automatically; users should track the latest minor release
  on the current major.
- Vulnerability reports go through `SECURITY.md`, not public issues.

## 6. Python and CUBRID Support Windows

- **Python**: pycubrid supports the Python versions declared in
  `pyproject.toml` `requires-python` and tested in CI. Dropping a Python
  version is considered a breaking change and requires a major version bump,
  with one exception: a Python version may be dropped in a minor release if
  **all three** conditions are satisfied:
    1. The Python Software Foundation has marked the version end-of-life.
    2. The drop is announced at least one minor release in advance in
       `CHANGELOG.md` (under a `### Deprecated` heading) and in
       `docs/SUPPORT_MATRIX.md`.
    3. `docs/SUPPORT_MATRIX.md` records the drop schedule before the deprecating release
       ships.
Python 3.10 was dropped under this exception: it reached end of life on
2026-10-01, the notice shipped in 1.9.0 (`### Deprecated`, the support matrix and
the roadmap page of that time), and 1.10.0 requires Python >=3.11. The 1.8.x and 1.9.x lines retain
Python >=3.10. The drop is a MINOR release, not a breaking-change version bump. See
[docs/SUPPORT_MATRIX.md](docs/SUPPORT_MATRIX.md).

- **CUBRID**: pycubrid targets the CUBRID CAS protocol version 8 (CUBRID 10.2
  and newer). Adding support for a future CAS protocol version is additive
  and lands in a minor release. Removing support for a CUBRID version
  currently exercised in CI is a breaking change.

## 7. Documentation Contract

For every change that affects user-visible behavior, the following must be
updated in the same pull request or as an immediate follow-up:

- `CHANGELOG.md` — entry under `[Unreleased]`.
- The relevant document under `docs/` (e.g. `CONNECTION.md`, `API_REFERENCE.md`,
  `TYPES.md`, `SUPPORT_MATRIX.md`).
- If the change affects the public surface, `api-baseline.json` (regenerated).
- If the change affects the wire protocol or handshake, `docs/PROTOCOL.md` and
  `AGENTS.md`.

Code without a corresponding documentation update is considered incomplete.

### Behavior-change classifications

Backward-compatible bug fixes ship in a **PATCH** release (§2). Recorded here so
the documented release contract stays complete alongside `CHANGELOG.md`:

- **`AsyncConnection.terminate()` (#1395)** — MINOR / additive. A new
  synchronous method closes an async connection without awaiting, for cleanup
  that cannot await `close()`. It does not send `CLOSE_DATABASE`, aborts the
  transport without a TLS `close_notify`, closes the socket before it returns
  with asyncio's own event loops (a transport that exposes no socket is left
  to its loop), whether that loop is running, stopped or closed, and invalidates
  the connection's cursor and schema result handles. It is not a graceful
  shutdown and must not race with an operation on the same connection. The
  public API baseline gains one method; `close()` and other behavior are
  unchanged.

- **Unsupported parameter type diagnostics (#1378)** — PATCH / error-message
  correction. Generic literal and prepared binding errors identify the actual
  Python type without including SQL or parameter values. `ProgrammingError`,
  accepted/rejected inputs, specialized diagnostics and wire encodings are
  unchanged. No public API or runtime dependency is added.

- **`pycubrid.compat` removed (#1130)** — MINOR / breaking, under the optional-tier retirement
  in §3. The namespaces and their classes leave the public surface, importing them raises
  `ImportError` with the migration guide, and `api-baseline.json` drops only optional-tier
  names. `pycubrid`, `pycubrid.aio` and `executemany(..., prepared=True)` are unchanged. The
  official-differential lane leaves CI with them, because its only subject was the removed
  layer; ordinary sync and async semantics stay covered by tests with their own expected values
  (#1123).
- **Unused FC3 and FC4 packets removed (#1130)** — no release effect of their own. `ExecutePacket`,
  `GetDbParameterPacket` and `PacketWriter.add_cache_time()` had no production caller after the
  Compat removal, and `pycubrid.protocol` and `pycubrid.packet` are outside the public API (§1).
  `api-baseline.json` and every wire request the driver sends are unchanged.
- **`pycubrid.compat` deprecated (#1120)** — MINOR / deprecation. Creating a connection
  through any Compat factory emits one `FutureWarning` at the caller's line, before any socket
  work, with the migration guide URL. `FutureWarning` is used under the default in §3 because
  it is shown by default from imported modules. Importing these modules and using `pycubrid` or
  `pycubrid.aio` do not warn. Behavior is otherwise unchanged and no public name is removed.
  An application with warnings as errors sees a raised `FutureWarning` until it migrates or
  filters that message. The first PyPI upload of a release containing this entry starts the
  §3 notice period, unless the guide link or the warning proves defective.
- **Deprecation-based retirement policy (#1124)** — policy change; no runtime
  change and no release on its own. Adds the core and optional stability tiers
  (§2), the optional-tier retirement process with a published warning release and
  a 28-day notice floor (§3), the withdrawal of the 1.x guarantee for 1.8.0
  `pycubrid.compat` names (§4), and the [breaking MINOR release](RELEASING.md#breaking-minor-release)
  procedure. `pycubrid.compat` stops receiving new features. Driver APIs, the
  public API baseline and wire behavior are unchanged, and this entry starts no
  notice period.
- **`make verify` writes an aggregate summary (#1053)** — development-tooling change; no
  release on its own. `make verify` runs its phases through `scripts/run_verify.py` and always
  writes `test-results/verify/` (`summary.json`, masked `junit/<lane>.xml` and
  `environment.json` copies); `make integration` and `make integration-tls` also clean up on
  SIGHUP. Driver APIs, connection semantics, package dependencies and CI jobs are unchanged.
- **`make verify` runs the live integration lane (#1022)** — development-tooling
  change; no release on its own. `make verify` is `make check`, `make test`, then the managed
  `make integration` lane, which supersedes the offline-only `make verify` of #1007. `make test`
  stays offline. Driver APIs, connection semantics, package dependencies and CI jobs are
  unchanged.
- **Non-destructive `make docker-down` and loopback Compose broker (#1006)** —
  development-tooling change; no release on its own. `make docker-down` keeps the
  named test-data volumes and the new `make docker-clean` is the only target that
  deletes them, which supersedes "`make docker-down` remains destructive" (#501)
  and "`make docker-down` deletes both" (#1002) below. `docker-compose.yml`
  publishes the broker only on `127.0.0.1`. Driver APIs, connection semantics,
  package dependencies, `make integration` cleanup and CI service containers are
  unchanged.

- **Empty `BIT`/`BIT VARYING` collection elements (#998)** — PATCH / bug fix to
  the documented collection decoding (`docs/PROTOCOL.md`, `docs/TYPES.md`). With
  `decode_collections=True`, a `BIT`/`VARBIT` element of length `0` (an empty
  value, `X''`) decodes as `b""` instead of `None`; a NULL element (length `-1`)
  is still `None`. This follows the #994 row-cell rule and is covered by the same
  `CHANGELOG.md` Upgrade note. Other element types, raw collection bytes
  (`decode_collections=False`), public signatures, the wire format and supported
  versions are unchanged.

- **Empty `BIT`/`BIT VARYING` values (#994)** — PATCH / bug fix to the
  documented row decoding (`docs/PROTOCOL.md`, `docs/TYPES.md`). A `BIT`/`VARBIT`
  cell of size `0` (an empty value, `X''`) decodes as `b""` instead of `None`, as
  the official JDBC driver reads it; `NULL` (size `-1`) is still `None`. Code that
  checks `v is None` on such a column now sees `b""` for an empty value (see the
  `CHANGELOG.md` Upgrade note). Decoded collection elements are covered by the
  #998 entry above. The prepared-path `b""` rejection, public signatures, the
  wire format and supported versions are unchanged.

- **`error_source` of copied async setup failures (#952)** — PATCH / bug fix
  to the documented setup-waiter contract (`docs/API_REFERENCE.md`, #554) and
  the `error_source` attribute (#903). The `DatabaseError` copy each waiting
  task raises keeps the setup owner's `error_source`. Exception classes,
  constructors, public signatures, the wire format and supported versions are
  unchanged.

- **Context exit after a retired session (#951)** — PATCH / bug fix to the
  documented context-manager contract (`docs/CONNECTION.md`,
  `docs/API_REFERENCE.md`). Leaving `with conn:` / `async with conn:` after a
  body failure that already retired the physical session only closes the
  connection, so the original `OperationalError` or `asyncio.CancelledError`
  propagates instead of `InterfaceError('connection is closed')`. A rollback
  failure on a live session is logged and noted on the body exception instead
  of replacing it. Commit on success, commit failures, public signatures, the
  wire format and supported versions are unchanged.

- **Packed LOB handle framing (#933)** — PATCH / correction of a
  protocol-robustness defect, extending #383 (`docs/PROTOCOL.md`). A fetched
  BLOB/CLOB cell must be one packed handle exactly: a 16-byte header, a
  locator filling the rest of the cell, and the server DB_TYPE `33`/`34` that
  matches the cell type. Anything else raises `OperationalError('malformed
  response from broker')` and closes the connection. The CUBRID 10.2 and 11.4
  broker source and live handles from both versions show that a normal server
  does not send such cells. Valid handles, size `-1` handles, public
  signatures, dependencies and supported versions are unchanged.

- **Stale `Lob` handles after a session replacement (#932)** — PATCH / bug fix
  to the documented session ownership of `Lob` (`docs/API_REFERENCE.md`,
  `docs/CONNECTION.md`). `Lob.read()` and `Lob.write()` on a `Lob` whose
  physical session was replaced raise `InterfaceError` before any request,
  instead of sending the old handle to the new CAS. A `Lob` of the current
  session sends the same bytes as before. Public signatures, the wire format,
  async connections, `compat.native` lobs and supported versions are unchanged.

- **Error source and authentication error class (#903)** — MINOR / additive
  attribute and exception-class change, decided by the maintainer on #903.
  `DatabaseError` gains the read-only `error_source` (`"cas"`, `"server"` or
  `None`), taken from the reply indicator. The public API baseline gains it as
  a property of every `DatabaseError` class. `-165` and `-171` change from
  `DatabaseError` to its subclass `OperationalError`, and from SQLSTATE `HY000`
  to `28000`. The exception class is public (§1), so this is not a PATCH;
  every `except DatabaseError` handler still catches them, so it is not
  breaking either. The CHANGELOG upgrade note lists the affected checks. Error
  numbers, messages, the handshake bytes and every other code's class and
  SQLSTATE are unchanged.

- **Async batch cancellation during encoding (#882)** — PATCH / bug fix to the
  async `executemany()` cancellation behavior, now documented in
  `docs/API_REFERENCE.md`. A cancellation requested while rows are encoded is
  raised before any request with the session kept, instead of after the first
  request with the session retired. The async batch yields once to the event
  loop after encoding; nothing else changes: encoding before any I/O, one-shot
  iterators, errors before send, transaction outcomes, the sync driver, public
  signatures and the wire bytes are unchanged.

- **`TimingStats` counts (#899)** — PATCH / bug fix to the documented
  `TimingStats` counters (`docs/API_REFERENCE.md`). The new-session escape
  probe is no longer counted as an execute, and one successful
  `executemany()` call counts once on every path in both drivers. The
  `fetch_count` code is unchanged; its documentation now says it counts server
  `FETCH` requests. The diagnostic counters change value for the same
  workload; public signatures, timing-disabled behavior and the wire bytes are
  unchanged.

- **Sub-minute offsets, comment after a verb, `Lob.write()` input (#898)** —
  PATCH / bug fix to the documented parameter-binding, prepared-batch and
  `Lob.write()` contracts (`docs/PARAMETER_BINDING.md`,
  `docs/API_REFERENCE.md`). A UTC offset that is not a whole number of minutes
  raises `DataError` instead of being truncated, which silently stored a
  different instant. `INSERT/*x*/INTO` is detected as `INSERT`, so it is
  batched and accepted by `prepared=True`. `Lob.write()` raises
  `InterfaceError` for data that is not bytes-like, where it raised a raw
  `TypeError` (`str`, `None`) or sent a request (an empty `str` or list); an
  empty `bytearray` or `memoryview` no longer sends I/O; a multi-byte
  `memoryview` reports its byte count. Whole-minute offsets, regions,
  public signatures (the `Lob.write()` annotation now names the accepted
  types) and the wire bytes of valid requests are unchanged.

- **Malformed FC20/FC40 replies and undecodable JSON (#897, #900)** — PATCH /
  bug fix to the documented reply-bounds contract (`docs/PROTOCOL.md`, AGENTS.md
  wire protocol summary). A negative or overrunning FC20 row error length and an
  FC40 type header longer than its value raise `ValueError`, reported as
  `OperationalError('malformed response from broker')`, as FC21 and row cells
  already did. JSON text that `json.loads` reads in full but cannot decode
  (int-digit limit, recursion limit) raises `DataError` and keeps the session,
  under the existing #492/#512/#543 complete-reply rule; before, it raised
  `OperationalError` and closed the session, or let a raw `RecursionError`
  escape. Valid replies, invalid JSON text, caller-supplied deserializers,
  public signatures and the wire bytes are unchanged. Documenting the
  `CUBRIDDataType.NULL` alias changes no behavior.

- **Failed `ping()` reconnect and invalid redirect port (#896)** — PATCH / bug
  fix to the documented `ping()` contract (`docs/API_REFERENCE.md`), which
  returns a bool. A sync reconnect rejected by the server at `OPEN_DATABASE`
  now returns `False` instead of raising `DatabaseError`, matching the async
  driver. A broker redirect port above `65535` raises `OperationalError` in
  both drivers, which is the documented class for connection failures, instead
  of a raw `OverflowError` (async) or a connection to the port reduced to 16
  bits (sync). Public signatures, successful pings and redirects, and the wire
  bytes are unchanged.

- **Native error code mapping corrected (#895)** — PATCH / bug correction of
  misnumbered error dispatch. Every entry of the `pycubrid.error_codes` tables
  now matches CUBRID `src/base/error_code.h`. Descriptions and SQLSTATEs are
  error metadata that §1 excludes from the stable surface, and so is
  `pycubrid.constants`, whose `ErrorCode` members take the server names. `-4`
  (`ER_INTERRUPTED`) is `HY008` / `'Interrupted'` instead of `08S01` /
  `'Communication error'`. `-1`, `-111`, `-13`, `-14` and `-15` are
  re-described. The misnumbered `-5` to `-12`, `-394`, `-21001` and `-21003` are
  removed, so they become `HY000` without a description.

  The exception class is public (§1), and it changes for some codes. Each old
  class was chosen for a different, client-side meaning that the server never
  sends under that number, so it was a dispatch defect, not a contract. The
  same reasoning made earlier class corrections PATCH, for example #543 and
  #555:
  - `-6`, `-11` and `-12` were `OperationalError` and `-7` and `-8` were
    `DataError` for CCI conditions (transaction type, closed handle, isolation
    level, string parameter, type conversion). On the wire they are server
    hash-table and volume errors and are now `DatabaseError`, the class of every
    unlisted code.
  - `-394` was `ProgrammingError` as "Column not found". It is
    `ER_TX_ENDPOINT_TOO_LARGE`, and a real unknown column is `-494`, which stays
    `ProgrammingError`.
  - `-21001` and `-21003` are JDBC client codes that no broker reply carries.
    Their removal changes no raised exception.
  - `-14` (`ER_IO_WRITE`) becomes `OperationalError` like `-13` and `-15`, which
    already were.
  - `-4` stays `OperationalError`.

  Callers that matched the old `-4` SQLSTATE or descriptions see the new values;
  the CHANGELOG upgrade note lists them. Public signatures, `errno`/`code`
  values, the `-1` text fallback, every other mapped code and the wire bytes are
  unchanged.

- **Async request refused during another task's setup (#894)** — PATCH / bug
  fix to the documented async setup contract (`docs/API_REFERENCE.md`). A
  request that passed the setup wait before setup began and took the lock
  during the escape probe already raised the retryable `OperationalError`
  ("connection setup in progress; retry operation"); it now raises it before
  any cleanup or `CHECK_CAS` recovery, so it no longer drops or replaces the
  session being set up. The error class and message, the setup task's own
  requests, the sync driver, public signatures and the wire bytes of every
  sent request are unchanged.

- **Negative literal after a minus sign (#893)** — PATCH / security correction
  to the documented parameter-binding contract (`docs/PARAMETER_BINDING.md`).
  When a rendered literal starts with `-` and the SQL text right before its
  placeholder ends with `-`, one space is inserted, so `x-?` with `-5` is sent as
  `x- -5` instead of the `x--5` line comment that dropped the rest of the
  statement. Every other rendered statement is byte-identical; the prepared
  paths, public signatures, dependencies and supported versions are unchanged.

- **`fetchmany(size)` with `size <= 0` deprecated (#678)** — MINOR /
  deprecation, the first phase of the positive-only fetch-size migration. Sync
  and async `fetchmany()` emit a `DeprecationWarning` at the caller's line when
  an explicit integer `size` is 0 or negative; the result is unchanged (`[]`,
  no row consumed, no FETCH sent), so no 1.x caller breaks. Omitted/`None`
  sizes, positive integers, the type check and the closed-cursor and
  missing-result precedence are unchanged, and the `pycubrid.compat` wrapper
  keeps its separate `[]` contract without a warning. Public signatures are
  unchanged. This follows the deprecation flow in `docs/PARAMETER_BINDING.md`
  (a `### Deprecated` entry with the replacement, at least one minor release
  before removal). The breaking second phase, raising
  `ProgrammingError("size must be a positive integer")`, is reserved for
  pycubrid 2.0 under §3 and stays tracked in
  [#678](https://github.com/cubrid-lab/pycubrid/issues/678).

- **Opt-in prepared `executemany()` batch (#839)** — MINOR / additive. `Cursor`
  and `AsyncCursor` `executemany()` gain a keyword-only `prepared: bool = False`.
  With the default, `executemany()` sends the same literal `EXECUTE_BATCH`
  request and behaves exactly as before. `prepared=True` sends INSERT, UPDATE,
  DELETE and MERGE as `PREPARE` + `EXECUTE_ARRAY` with typed host variables,
  keeps the literal batch's transaction, partial-failure, error-mapping and
  `rowcount` semantics, and raises `NotSupportedError` for other statements and
  for `Lob` values under autocommit. New behaviour is reachable only through the
  new keyword; the public API baseline gains one keyword-only parameter per
  cursor.

- **Failed `executemany()` batch rows reported (#841)** — MINOR / additive.
  `DatabaseError` instances gain `batch_index`, `batch_errors` and
  `batch_rowcounts`, which are `None` except on an exception raised for a failed
  row of `executemany()` (literal or `prepared=True`) or `executemany_batch()`,
  sync and async. The raised exception's class, message, `code`, `errno` and
  `sqlstate`, the choice of the raised row, `str()`/`repr()` and `rowcount`
  (still `-1` after a partial failure) are unchanged. `BatchExecutePacket`
  gains `row_results` and an `index` key in each `errors` entry, and now treats an
  executed count that is negative or larger than the batch, a short reply that
  does not end with an interrupted statement, or a V3+ error row without
  `DBMS_ERROR_INDICATOR`, as a malformed reply (`OperationalError`); CAS
  `ux_execute_batch` sends none of these.

- **Wider typed prepared parameters (#840)** — MINOR / additive, within the
  provisional `pycubrid.compat` namespace. `pycubrid.compat.native`
  `cursor.bind_param()` accepts `bool`, 64-bit and up to 38-digit `int`,
  `float`, `Decimal`, `date`, `time`, `datetime` and `bytes`/`bytearray`, which
  raised `ProgrammingError` or `DataError` before; existing INT32, string and
  NULL binds keep their exact bytes. New errors are confined to values that
  were rejected before (`nan`/`inf` and more than 38 digits as in the literal
  path; an empty `bytes` value raises `NotSupportedError`). As a consequence the
  `pycubrid.compat.cubriddb` wrapper binds an `int` past signed 32-bit as BIGINT
  or NUMERIC instead of raising `DataError`. The ordinary `pycubrid` and
  `pycubrid.aio` cursors and the literal binding contract in
  `docs/PARAMETER_BINDING.md` are unchanged; no signature changes.

- **Python 3.15 support** — MINOR / additive supported-version change. The
  package declares the `Programming Language :: Python :: 3.15` classifier
  (`requires-python` stays `>=3.11`), and the full compatibility matrix runs
  Python 3.11–3.15 × CUBRID 10.2/11.0/11.2/11.4 on manual dispatch and every
  release. The newest offline endpoint moves from 3.14 to 3.15. Standard GIL
  builds only; free-threaded builds are not supported. No driver API change.

- **`charset="ksc5601"` keeps meaning EUC-KR on Python 3.15** — PATCH /
  compatibility fix. Python 3.15 maps its `ksc5601` codec alias to CP949, which
  pycubrid rejects as not ASCII-transparent, so `charset="ksc5601"` raised
  `ValueError` there. pycubrid now maps `ksc5601` to EUC-KR itself, as on
  Python 3.11–3.14. Other Python KS C 5601 aliases (such as `ks_c_5601` and
  `korean`) follow the running Python's codec table. No signature change.

- **Registered PyPI publisher identity** — PATCH / CI configuration correction.
  The sole guarded release orchestrator uses `publish-pypi.yml`, matching the
  existing `cubrid-lab/pycubrid` Trusted Publisher and `pypi` environment. Its
  release triggers, exact-SHA validation, full matrix, build/hash checks,
  immutable tags, duplicate-upload guard and cookbook verification remain the
  same. Recovery commands and publication-label reconciliation use that filename;
  no driver behavior, version, dependency or supported-version change.

- **Async deadlines handle the built-in `TimeoutError` and keep
  `asyncio.wait_for()` (#687, #744)** — internal change, no behavior change from
  1.9.x. The deadline handlers catch the built-in `TimeoutError`, the same class
  as `asyncio.TimeoutError` on every supported Python. The deadlines stay
  `asyncio.wait_for()` calls: the `asyncio.timeout()` blocks merged for #687
  were reverted before release because on CPython 3.11.0–3.11.2 an expired
  `timeout()` entered by an already-cancelled task re-raises `CancelledError`
  (python/cpython#102780), which would have turned a driver deadline into a
  cancellation instead of `OperationalError`. Positive and `None` timeouts,
  messages, the read-timeout versus socket-failure classification and caller
  cancellation are unchanged. A zero async `connect_timeout` or `read_timeout`
  keeps its 1.9.x meaning: `wait_for()` cancels the fresh, not-yet-started
  operation, so neither the TCP connect nor the first handshake bytes are
  issued and the connect fails with `OperationalError`. No public API changes;
  the sync driver is unaffected.

- **Contributor tools in dependency groups (#784)** — packaging metadata /
  PATCH eligible. The `dev` and `mutation` extras, which only installed test,
  lint, release and mutation tools, are removed from the published metadata and
  replaced by PEP 735 dependency groups in `pyproject.toml`. Installing
  `pycubrid[dev]` from PyPI now installs only the driver and its runtime
  dependency; contributors use `pip install -e . --group dev`. No driver
  behavior, public API, runtime dependency or supported-version change.

- **README Quick Start examples (#327)** — documentation-only / PATCH eligible.
  Parameterized CRUD, DML commit/rollback and `ProgrammingError` examples use a
  dedicated scratch table with explicit setup and cleanup; no driver behavior,
  public API, dependency, default or supported-version change.

- **Differential session isolation and conditional exclusion (#614)** — PATCH /
  test corrections. The follow-up documentation retains the existing
  `OperationalError` contract for CAS transport loss; it introduces no driver,
  API, dependency or supported-version change. The upstream SIGSEGV remains
  unfixed; its reporting is tracked separately in
  [#675](https://github.com/cubrid-lab/pycubrid/issues/675). A passing mitigated
  matrix must not be described as an upstream crash fix.

- **Timeout configuration validation (#367)** — PATCH / bug correction. Invalid
  negative or non-finite timeouts fail before transport acquisition; incompatible
  types raise `TypeError`. Existing `None`, zero and valid finite values retain
  their behavior. No public API is added.

- **Automatic integration cleanup preserves Docker volumes (#501)** — PATCH /
  development-tooling correction. Normal and signal cleanup retain named volumes;
  explicit `make docker-down` remains destructive. Driver APIs, connection
  semantics, package dependencies and existing readiness/audit gates are unchanged.

- **Stable Docker test database host (#1000, #1003)** — PATCH /
  development-tooling correction. `docker-compose.yml` registers `testdb` for
  `CUBRID_DB_HOST: localhost`, so a recreated container opens the kept database.
  `make docker-fix-db-host` repairs an older volume in place and keeps its first
  backup. The readiness probe fails fast only on a -353 whose hosts the Compose
  container cannot resolve. Driver APIs, connection semantics, package
  dependencies and CI service containers are unchanged.

- **CUBRID 11.4 Docker test database volume (#1002)** — PATCH /
  development-tooling correction. The `cubrid-databases` named volume keeps 11.4's
  `/home/cubrid/CUBRID/databases`, as `cubrid-data` keeps `/var/lib/cubrid` for
  images up to 11.3, so `docker compose down` keeps the test database on every
  supported version. `make docker-down` deletes both. Reusing one volume across
  CUBRID versions is not verified, so the guides reset it before a version switch.
  Driver APIs, package dependencies and CI service containers are unchanged.

- **TLS preflight alerts and timeout context (#592)** — PATCH / diagnostic
  and error-path correction. Fatal alert bytes use only the existing probe
  deadline, and best-effort alert-send failures retain the original TLS error.
  Probe I/O timeouts retain their identity, message and errno with internal
  WantRead context suppressed in displayed traces. Sync deadline coverage and
  the larger-`read_timeout` workaround are clarified; defaults, successful TLS
  behavior, socket ownership, public APIs and dependencies are unchanged.

- **Hostile timezone and pure-Python temporal parameters (#530)** — PATCH /
  error-normalization and fallback safety correction in the shared literal
  binder. Ordinary timezone callback, key lookup and offset-field exceptions
  become `ProgrammingError` with the original cause and fixed safe message.
  Without the active C `_datetime` implementation, temporal subclasses and
  returned `timedelta` subclasses are rejected before driver field reads can
  consume forged attributes. Exact fallback values, C-backed subclasses,
  valid timezone keys, naive rendering and ordinary literal results remain
  unchanged. No new public API, wire, dependency or supported-version change.

- **Reserved-word diagnostic hint (#509)** — PATCH / error-message correction.
  The appended hint treats the unexpected token as a diagnostic location and
  suggests that an identifier at or before it may be reserved, without naming
  an offending identifier. Original server text, exception class, error code,
  SQLSTATE, hint triggers, public API and SQL execution are unchanged.

- **Interrupted deferred CLOSE flush (#601)** — PATCH / resource-ownership
  correction in both drivers. A boundary consumes each queued same-session
  handle at the existing attempted-send point, not before the whole flush.
  A pre-send interrupt retains unsent FIFO entries on the live session;
  completed or uncertain sends are never replayed, and a retired physical
  session never lends its IDs to a replacement. No public signature, SQL
  result, wire format, dependency or supported-version change.

- **Native prepared handle refresh after a complete execute error (#611)** —
  PATCH / correction in the opt-in sync compatibility cursor. The failed
  caller receives its original redacted server error; no SQL is retried in
  that call. On a later explicit user execution, a non-LOB handle is refreshed
  on the same physical session and its current bindings are sent once, fixing
  the repeated `-1024` instead of the conversion `-494`. Uncertain transport,
  changed sessions, failed close/prepare and LOB snapshots do not trigger
  automatic replay. No ordinary/async API or public signature changes.

- **`Lob.read()`/`Lob.write()` reject non-int and boolean offset/length
  (#449)** — MINOR / behavior change, not a PATCH. `offset` (`read`/`write`)
  and `length` (`read`) must now be a concrete Python `int`
  (`type(value) is not int` is rejected); the pre-existing non-negative check
  is unchanged. This is classified MINOR rather than PATCH because it changes
  observable results for inputs that previously completed without error:
  before this change, `lob.write(b"", offset=True)` silently returned `0`
  (`bool`, a subclass of `int`, satisfied the old `offset < 0` check and then
  the #394 empty-write shortcut), and a `float` offset passed that same check
  and only failed later, inside wire serialization, with `DataError`. Both
  now raise `InterfaceError` before `_ensure_connected()` or any packet is
  built, i.e. before any I/O — a stricter, earlier and differently-typed
  failure than before for those two cases. Accepting `bool` as an offset was
  a bug (the cursor `arraysize` contract already requires `type(value) is
  int`), and the old behavior for both cases was itself pinned by the #394
  test suite, which this change updates. Valid non-negative `int` arguments,
  the empty-write shortcut's return value, and the existing `DataError` for
  an in-range `int` too large to serialize (e.g. `offset=2**63`) are
  unchanged. No public signature, dependency or supported-version change.

- **Native collection binding (#440)** — MINOR / additive. New
  `pycubrid.compat.native.set` class (and `__all__` entry),
  `connection.set()`, `set.imports(data, type, /, *, kind=SET)` and
  `cursor.bind_set(index, s, /)`. The default `kind=SET` sends the official
  driver's request bytes (STRING elements whatever the element type); the
  `kind` keyword and the classified deviations (`None` NULL element, literal
  `'NULL'`, empty string and Python `int` elements, NUL rejection, error
  classes) are pinned by official differential claims. Ordinary sync/async
  cursors, FC41 rendering, fetched collection decoding, `bind_param()`,
  dependencies and supported versions are unchanged; no async prepared API.

- **Wrapper collection arguments (#610)** — MINOR / additive. The opt-in
  `pycubrid.compat.cursors.Cursor/DictCursor.execute(query, args, set_type)`
  binds `list`/`tuple`/`set`/`frozenset` arguments through the #440 native set
  with scalar, per-position or inferred `set_type`, and the cursors gain
  `executemany(query, args_list)`. A non-`None` `set_type` no longer raises
  `NotSupportedError`; it is ignored without a collection argument, as
  upstream. Unsupported positional values now raise `ProgrammingError` before
  the statement is prepared rather than at bind time, and such errors discard
  the previous result and snapshot. For collections of supported non-`None`
  elements the request bytes equal the official wrapper's; the `None` NULL
  element, BIT/VARBIT rejection, exact collection
  types and -494 error class are classified deviations pinned by official
  differential claims. Two more differences are covered by offline tests: an
  invalid later `executemany()` group runs no group (official runs earlier
  groups), and unsupported elements raise even with an explicit `set_type`
  (official sends their `str()` text). The scalar subset, ordinary
  sync/async cursors, dependencies and supported versions are unchanged.

- **Native LOB handle fetch and bind (#441)** — MINOR / additive. New
  `pycubrid.compat.native.lob` class (and `__all__` entry), `connection.lob()`,
  `lob.close()`, `cursor.fetch_lob(col, lob, /)` and
  `cursor.bind_lob(index, lob, /)`, sync only. Bind bytes equal the official
  driver's when its lob type matches the column, and fetched handles bind
  across connections as in the official driver. The classified deviations
  (binding an empty or closed lob, filling a closed or another connection's
  lob, and the error classes raise instead of binding NULL or filling the
  lob) are pinned by official differential claims. Ordinary
  sync/async cursors, the ordinary `Lob` class and fetched LOB dicts,
  dependencies and supported versions are unchanged; no async LOB API.

- **Native LOB stream (#442)** — MINOR / additive. The explicit sync-only
  `pycubrid.compat.native.lob` gains positional `write(data, type="B") -> None`,
  `read(length=0) -> str`, `seek(offset, whence=SEEK_CUR) -> int` and exported
  `SEEK_SET`/`SEEK_CUR`/`SEEK_END`. Position and packed size count bytes; str
  writes and both BLOB/CLOB reads use strict UTF-8, matching the official
  Python 3 extension on valid in-range values. Safe documented differences
  include append-only preflight, EOF/empty-string and bounded short-read
  handling, and rejection of negative resulting positions. A closed native
  lob remains terminal. Created LOB_NEW handles still depend on their original
  physical session and their temp file is consumed by the first autocommit
  bind; fetched committed handles retain #441 cross-connection bind behavior.
  Ordinary `pycubrid.lob.Lob` offsets, signatures and byte return values,
  ordinary cursors, async, file operations, dependencies and supported versions
  do not change. No tag/PyPI publication follows automatically from this entry.

- **Native LOB file transfer (#443)** — MINOR / additive. The explicit
  sync-only `pycubrid.compat.native.lob` gains positional `imports(file,
  type="B") -> None` and `export(file) -> None`. Raw BLOB/CLOB bytes use
  bounded chunks and preserve position. Imports stage before adoption;
  exports publish a sibling temporary file after complete write/flush/close.
  Exact string paths, populated-empty output, same-session ownership and
  local message-only InterfaceError codes are documented safety differences,
  not full C parser/failure or filesystem parity. Atomic replacement does not
  promise fsync durability, a sandbox, old inode/metadata preservation or
  transactional server-file reclamation. Ordinary/async/wrapper APIs,
  dependencies, defaults, supported versions and release/tag/publication
  policy are unchanged.

- **Native first-row `schema_info()` (#1011)** — MINOR / additive, under the
  provisional `pycubrid.compat` namespace. The opt-in sync
  `pycubrid.compat.native.connection` gains positional-only
  `schema_info(schema_type, class_name[, attr_name])`, returning the first
  CLASS/VCLASS/ATTRIBUTE/CLASS_ATTRIBUTE row as a list or `None` with the
  official pattern flags and CCI DOMAIN mask. Other in-range schema types raise
  `NotSupportedError` before I/O; the owned FC9 handle is always closed on the
  fixed physical session (no retry/reconnect). Unencodable text raises
  `DataError`, not the official `UnicodeEncodeError`. The ordinary
  `get_schema_info()`/`fetch_schema_info()`/`close_schema_info()`, the wrapper,
  async APIs, defaults, dependencies and supported versions are unchanged.

- **Native connection utilities (#666)** — MINOR / additive. The opt-in sync
  native facade gains zero-argument fresh full `server_version()`, frozen own
  package `client_version()` (also after close, no I/O) and query-based int1/0
  `ping()`. The wrapper gains one-call server/ping delegates. Fixed driver/socket/
  generation and effective-mode guards prohibit retry/reconnect and reject active
  private schema results under autocommit. Ping validates pages and cleans up only
  still-owned handles; cleanup-only errors propagate without replacing primary
  errors. Full text differs from the official C buffer, and own client IDs are not
  matching strings or a four-component-format promise. No ordinary/async, default,
  dependency, thread-sharing, security-support or publication change; healthy
  comparisons are not full error/recovery parity.

- **Wrapper transaction delegates (#662)** — MINOR / additive. The opt-in
  sync `pycubrid.compat.cubriddb.Connection` gains zero-argument `commit()` and
  `rollback()`, each forwarding once to its exact native owner with implicit
  `None` and unchanged exception propagation. Existing native successful-boundary
  callbacks apply; wrapper metadata stays a snapshot even when rollback
  invalidates native fetch. Manual-mode scalar visibility is a bounded comparison,
  not universal recovery, cursor-lifetime or error parity. No ordinary/async,
  default, dependency, support-policy, thread-sharing or release/tag change.

- **Native cached settings and effective setters (#467)** — MINOR / additive.
  `pycubrid.compat.native.connection` gains four writable snapshot members
  (`autocommit`, `isolation_level`, `lock_timeout`, `max_string_len`) and
  positional-only `set_autocommit(bool)` / `set_isolation_level(4|5|6)` methods.
  Direct member assignment never changes effective mode. The bool setter
  changes the local prepared-execution mode and conditionally commits only
  when changing mode during an active transaction; isolation SET changes the
  current session without an implicit commit and its effective cache is
  physical-session owned. Initial snapshot reads are fail-closed except for
  the official complete-server-error max-string fallback to 0. The pinned
  official extension's initial level-4 `UNKNOWN` text quirk is retained and
  repaired by `set_isolation_level(4)`. The wrapper adds keyword-capable
  bool-validated autocommit getter/setter/property. Unsupported native input
  classes and legacy levels fail safely before I/O, rather than invoking the
  extension's unsafe parser path. Fetched LOBs keep their fetch-time committed
  provenance; a manual fetch does not become cross-connection transferable
  merely because of a later commit. Ordinary sync/async defaults and setters,
  cursor APIs, dependencies and supported versions are unchanged. This entry
  does not authorize a release or tag.

- **Native extended column metadata (#445)** — MINOR / additive.
  `pycubrid.compat.native.cursor.result_info([n])` adds zero/one positional
  selection over the last successful execution's 15-field column metadata.
  CCI types are measured, flags are integers and absent textual metadata is
  the actual empty string. The getter performs no wire request, row movement
  or description mutation. C-int32 conversion, fresh/prepared/DML/closed states
  and owner fences are explicit; local InterfaceError codes preserve the
  existing message-only args rather than introducing global native adapters.
  Row invalidation at rollback is separate from cached metadata availability;
  failed execution attempts hide old metadata. UTF-8 comparisons do not certify
  non-UTF-8 parity. Ordinary/async/wrapper APIs, dependencies and supported
  versions are unchanged; no version bump, tag or publication is authorized.

- **Native cursor positioning (#444)** — MINOR / additive.
  `data_seek(n)`, `row_seek(offset)` and `row_tell()` are native-only, with
  source-compatible safe physical/shadow counters, relative boundary clamping
  and one retained response page. Seeks are local; cache misses use existing
  absolute FC8 without reprepare/replay/reconnect. Broker-backed movement needs
  a live same-owner result and explicit `set_autocommit(False)` before prepare/
  execute; the autocommitTrue default and its result-release limitation remain.
  Integer conversion, selector `__index__` callbacks, undefined C overflow and stale/invalidated
  results have explicit safe guards; message-only args remain a native difference.
  Candidate page/memory observations do not certify C-extension buffer parity or
  a requested-size packet cap. No ordinary/async/wrapper public API, metadata,
  dependency, version/tag/publication or support-policy change is authorized.

- **`Lob.write()` size field and internal LOB-handle binding (#441)** —
  PATCH / correction plus internal wire work. After a write, the packed
  handle exposed by `Lob.lob_handle` carries the written size (as CCI keeps
  it) instead of the size at creation, and later `write()`/`read()` requests
  carry that handle as CCI's do. Return values, exception classes, public
  signatures, dependencies and supported versions are unchanged. The BLOB/CLOB
  FC3 binding is internal; no public LOB binding API is added by this change.

- **Placeholder tokenisation cached per `executemany()` call (#837)** — PATCH /
  internal performance change with no behavior change. The SQL that
  `executemany()` renders, its errors and the parameter set that raises them,
  request bytes and public signatures are unchanged; the `PARAMETER_BINDING.md`
  contract is untouched. The escape mode is read once per call, before the first
  set is checked, instead of once per set; the two differ only if iterating the
  parameter sets reconnects the connection, and the send-time generation check
  rejects such SQL either way.

- **Faster FETCH row parsing (#559)** — PATCH / internal performance change
  with no behavior change. Row values, `DataError` / malformed-reply
  classification, connection lifetime, request bytes, public signatures,
  dependencies and supported versions are unchanged. The new offline
  benchmark times nothing in required CI.

- **Collection element validation continues after conversion errors (#595)** —
  PATCH / malformed-response correction. A complete first element `DataError`
  cannot hide a malformed later typed element. Complete collections retain
  the first error and its cause; ordinary values, NULL-only diagnostics and
  opaque/unsupported decoding contracts are unchanged. No new public surface.

- **FC41/refreshed FC3 metadata errors wait for tail validation (#591)** —
  PATCH / malformed-response correction. Framing faults after undecodable
  metadata retire the connection rather than reporting a recoverable
  `DataError`. Error-path validation excludes application hooks and continues
  past unrepresentable cells. Complete replies retain the first metadata error;
  normal decoding/hooks, absent optional inline headers and unused trailing
  bytes are unchanged. Reader marks are internal, not public DB-API additions.

- **Pooling-off autocommit result ownership (#584)** — PATCH / cursor safety
  correction. Known transaction-ending OUT_TRAN replies retire ordinary
  cursor/schema IDs already freed by direct CUBRID CAS before they can be reused.
  The current FC41 result cannot adopt a freed ID, including after DataError.
  Buffered rows/counts, completed EOF, physical generation and liveness checks
  remain unchanged; an unfinished invalidated result uses the existing
  InterfaceError contract. Pooling-on/manual/schema/proxy behavior and batch
  replies are excluded. No public signature, dependency or support-matrix change.

- **Column metadata framing checked before `DataError`; FC41 counts (#581)** —
  PATCH / correction of a protocol-robustness defect completing #555, #523 and
  #383. A reply whose column metadata has undecodable text and framing damage
  in a later column, or an FC41 reply with a negative bind, total or inline
  tuple count or an impossible column count (or an FC3 reply with a negative
  inline tuple count), now raises `OperationalError('malformed response from
  broker')` and closes the connection instead of `DataError` with the session
  kept, or being accepted. Valid replies, the `DataError` classification of
  complete replies (#492, #512), public signatures, dependencies and supported
  versions are unchanged; sync and async behave the same.

- **Sync TLS handshake bound without `read_timeout`; 3.10 probe socket closed
  (#535)** — PATCH / correction of a hang and a resource leak. Without
  `read_timeout`, the sync TLS handshake now fails with `OperationalError` after
  10 seconds instead of waiting forever, matching the async
  `ssl_handshake_timeout` default; requests after the handshake are still
  unbounded. The Python 3.10 async preflight probe closes its socket on a peer
  reset instead of leaving it to the garbage collector. Its BIO sends, reads
  and completion use one total deadline (#593); final-flight transport failures
  propagate, while optional shutdown remains inside the budget. `read_timeout` and
  `connect_timeout` semantics, successful TLS connects, public signatures,
  dependencies and supported versions are unchanged.

- **Deferred CLOSE_REQ for released cursor handles (#488)** — PATCH /
  performance and resource-leak correction in both drivers, with no public API,
  dependency or supported-version change. On a broker with statement pooling,
  an autocommit `close()`/re-`execute()` and a cursor collected without
  `close()` no longer send their own `CLOSE_REQ`. The handle is freed by the
  next `PREPARE_AND_EXECUTE`, which is wire-visible (extra prepare arguments,
  fewer requests) but does not change transaction or session state: CAS frees
  the handle exactly as `CLOSE_REQ` does. Until that next statement the handle
  stays allocated a little longer, until the next statement, `commit()` or
  `rollback()` (which close queued ids with `CLOSE_REQ`), or the session end.
  Connections no longer keep
  unreferenced cursors alive. In manual-commit mode with pooling off, a cursor
  dropped without `close()` is no longer closed by an explicit `CLOSE_REQ` at
  the next `commit()`/`rollback()`: CAS frees it in that `END_TRAN`.

- **Transport failures retire cursor handles; async timeout messages (#556)** —
  PATCH / bug correction in both drivers. After an uncertain transport failure
  the connection was already closed and raised `OperationalError`; now every
  cursor and schema handle of that session is retired with it, so later cursor
  calls fail with the existing invalidated-result errors instead of reaching a
  closed connection with a stale handle id. A sync interrupt while a reply is
  outstanding now closes the session (previously it stayed open with an unread
  reply). The async `OperationalError` message for a `read_timeout` expiry
  changes from `read timeout` to `read timeout: no complete round trip within
  read_timeout=<n>s` (still starting with `read timeout`), and a transport
  `TimeoutError` now reads `socket communication timed out`. An `OSError`
  raised by a `json_deserializer` callback after a complete reply now
  propagates unwrapped with the session kept, instead of `OperationalError`
  with the session closed; a `ValueError`-family callback error is still a
  malformed reply that retires the session. Python 3.10's distinct
  `asyncio.TimeoutError` follows the same transport/callback distinction.
  Other exception classes,
  `__cause__`, `CancelledError` propagation and the no-replay rule are
  unchanged; no public signature, dependency or supported-version change.

- **Async setup failure isolated per waiting task (#554)** — PATCH / bug
  correction of cancellation and error propagation. Tasks waiting on
  `AsyncConnection.connect()` setup no longer re-raise the owner's exception
  instance: a cancelled setup surfaces in waiters as `OperationalError` instead
  of `CancelledError`, pycubrid errors are re-raised as fresh instances of the
  same class (or nearest `pycubrid.exceptions` class) and codes, and other
  errors as `OperationalError`. The setup
  owner's exception and a waiter's own cancellation are unchanged. No public
  signature, dependency or supported-version change.

- **Sync `connect()` after `close()` restores explicit autocommit (#520)** — PATCH /
  bug correction and sync/async parity. A new physical session opened by
  `connect()` after an earlier one (also on `ping(reconnect=True)` and
  `CHECK_CAS` recovery) re-sends an explicitly set `autocommit`, once, as
  `pycubrid.aio` already did. Nothing extra is sent when `autocommit` was never
  set explicitly. No public signature, dependency or supported-version change.

- **Negative FC41 column metadata lengths and column counts are rejected
  (#555)** — PATCH / correction of a protocol-robustness defect completing
  #383. A `PREPARE_AND_EXECUTE` reply with a negative column name, real-name,
  table-name or default length, or a negative column count, now raises
  `OperationalError('malformed response from broker')` and closes the
  connection instead of decoding an empty string or a result with no columns,
  matching FC2/FC3 metadata. A normal server does not send such replies. Valid
  replies, zero-length metadata, the `DataError` classification of complete
  replies (#492, #512), public signatures, dependencies and supported versions
  are unchanged.

- **Invalid JSON text in a complete reply raises `DataError` (#543)** — PATCH /
  correction of error classification, extending #492 and #512. A `JSON` column
  value that is not valid JSON, decoded with the built-in
  `json_deserializer=json.loads`, now raises `DataError` (the
  `json.JSONDecodeError` chained as its `__cause__`) instead of
  `OperationalError('malformed response from broker')`, and an ordinary
  connection and cursor stay usable, on `execute()` and on later fetch pages,
  exactly as for invalid UTF-8 and unrepresentable temporal values. The
  row-data completeness check (#383) still applies first, so a short reply
  stays a fail-closed `OperationalError`. The explicit prepared API
  (`pycubrid.compat.native`), which threads the same `json_deserializer`,
  keeps its documented fail-closed behavior: it raises `OperationalError` and
  retires the session, as for invalid UTF-8 and zero dates. A caller-supplied
  `json_deserializer` is unaffected: its own exceptions are not wrapped. No
  public signature, dependency or supported-version change.

- **Autocommit setter keeps its two requests on one CAS session (#551)** — PATCH
  / bug correction in both drivers. When the CAS is recycled between
  `SET_DB_PARAMETER` and `COMMIT`, the replacement session now receives the new
  value before the `COMMIT` instead of only the `COMMIT`; each call reconnects
  at most once. A failed `COMMIT` in the setter now closes the connection, keeps
  the previous `autocommit` value and raises `OperationalError` with the native
  error as `__cause__`, instead of raising the native error with the session
  open and the value unchanged while the server had already applied it. Code
  that caught `DatabaseError` still catches it. A healthy session sends nothing
  extra; no public signature, dependency or supported-version change.

- **Sync constructor autocommit applied on one session (#521)** — PATCH / bug
  correction and sync/async parity. `connect(autocommit=True)` sends
  `SET_DB_PARAMETER` and `COMMIT` on the session it opened without implicit
  reconnect between them, as async does. A failure there now closes the
  connection and raises `OperationalError` with the native error as
  `__cause__`, instead of raising the native `DatabaseError` with the socket
  left open. Code that caught `DatabaseError` still catches it
  (`OperationalError` is a `DatabaseError` subclass).

- **Sync `ping(reconnect=False)` closes a session whose `CHECK_CAS` failed
  (#521)** — PATCH / bug correction and sync/async parity. It still returns
  `False` without reconnecting, but the confirmed-broken session is closed, as
  async already did, so later calls raise `InterfaceError` until `connect()` or
  `ping(reconnect=True)` instead of silently reconnecting on the next request.
  Healthy pings and `ping(reconnect=True)` are unchanged.

- **`connect()` verifies an OUT_TRAN session before applying autocommit
  (#521)** — PATCH / bug correction in both drivers. With automatic escape
  detection, a CAS recycled right after the probe's `ROLLBACK` is replaced once
  by a `CHECK_CAS` check before autocommit is applied or restored, instead of
  failing `connect()`; each session is configured once. The async escape probe
  of a `CHECK_CAS` replacement session carries the connection's autocommit flag
  like every other escape probe. A healthy session sends nothing extra.

- **`CALL`/`EVALUATE` values and `NULL`-typed cells are decoded (#542)** — PATCH /
  bug correction. A value returned by `CALL` (stored function, method call,
  `callproc()`) or `EVALUATE`, and a non-NULL value in a column whose metadata
  type is `NULL`, is now decoded to its Python type (`int`, `str`, `datetime`,
  OID string, collection, ...) instead of being returned as raw `bytes` that
  included part of the protocol 8 type header. Code that decoded those bytes by
  hand must use the value directly. A type header longer than its cell raises
  `OperationalError('malformed response from broker')` and closes the
  connection, like other framing damage (#383, #523). `description`, SQL `NULL`
  cells, public signatures, dependencies and supported versions are unchanged;
  sync and async behave the same.

- **Rows before a failing fetch page are kept (#507)** — PATCH / correction of
  data loss in error handling. When a later FETCH page raises a data-level
  `DataError` (#492, #413, #512), rows the failing `fetchmany()`/`fetchall()`
  call had already collected are returned by the next fetch calls instead of
  being dropped, and every fetch after them raises the same `DataError` without
  requesting the page again until `execute()` or `close()`, instead of
  re-requesting it on every retry (which in autocommit mode could raise CAS
  error `-1012` once the broker had closed the result). No row of or past the
  failing page is returned. The error class, connection and cursor-handle
  lifetime, successful fetches, public signatures, dependencies and supported
  versions are unchanged; sync and async behave the same.

- **No asyncio `eof_received` warning when a TLS broker closes (#514)** —
  PATCH / correction of spurious log output. `pycubrid.aio` connections using
  `ssl=` no longer make asyncio log a WARNING each time the broker closes the
  TLS session. Errors, reconnect behavior, the sync driver, public signatures,
  dependencies and supported versions are unchanged.

- **Async TLS connect no longer hangs after an interrupted handshake (#513)** —
  PATCH / correction of a hang in error handling. When the broker stalls or
  resets the connection before the TLS handshake completes,
  `pycubrid.aio.connect(..., ssl=...)` now raises `OperationalError` within
  `read_timeout` (or the 10-second `ssl_handshake_timeout` when `read_timeout`
  is unset) and closes the socket, instead of never returning on Python 3.11+.
  Timeout semantics (`connect_timeout` bounds only the TCP connect), the sync
  driver, successful TLS connects, public signatures, dependencies and
  supported versions are unchanged.

- **Row cells whose value does not use exactly their declared size are rejected
  (#523)** — PATCH / correction of a protocol-robustness defect completing #383.
  A FETCH or inline execute row cell whose fixed-width value (`INT`, `DATE`,
  `OBJECT`, ...) does not use exactly the bytes its size word declares, including
  a size past the end of the reply, now raises `OperationalError('malformed
  response from broker')` and closes the connection instead of returning the
  value; so does a negative FETCH tuple count, which used to end the result set
  early. A normal server always sends the exact size. Valid replies, SQL `NULL`
  cells, the `DataError` classification of complete replies (#492, #512), public
  signatures, dependencies and supported versions are unchanged.

- **Reads past the end of a broker reply are rejected (#383)** — PATCH /
  correction of a protocol-robustness defect. A length field that is negative
  or runs past the end of a complete reply (row values, collections, LOB
  handles, `LOB_READ` byte counts), or collection elements that do not fill
  their declared size, now raise `OperationalError('malformed response from
  broker')` and close the connection instead of returning a shortened value
  and keeping it. A normal server does not send such replies. Valid replies,
  short `LOB_READ` results, the `DataError` classification of complete replies
  (#492, #512), public signatures, dependencies and supported versions are
  unchanged.

- **Zero temporal values raise `DataError` and keep the session (#512)** —
  PATCH / correction of error classification and connection lifetime, extending
  #492 and #413. A zero `DATE`, `DATETIME`, `TIMESTAMP` or TZ/LTZ value (year 0,
  which Python's `datetime` cannot hold) in a complete reply raises `DataError`
  instead of `OperationalError('malformed response from broker')`, and the
  session is kept, on `execute()` and on later fetch pages. A row value that
  raises `DataError` (#492, #413, #512) is now reported only after the rest of
  the row data is checked against the reply length, so a short reply stays a
  fail-closed `OperationalError`, as does a temporal field of the wrong size or
  a collection element past the collection's size. Any other temporal value Python cannot hold
  (for example a `TIME` hour of 25 or a month of 13, which a normal server does
  not send) is classified the same way. The explicit prepared API stays
  fail-closed. Valid temporal values, public signatures, dependencies and
  supported versions are unchanged.

- **Repeated DST hour binds its own occurrence (#819)** — PATCH /
  data-corruption correction to the documented parameter-binding contract
  (`docs/PARAMETER_BINDING.md`). An aware `datetime` with a region `tzinfo` in a
  repeated wall time was sent with the region alone and stored as the first
  occurrence; for `fold=1` the literal now adds the alphabetic zone
  abbreviation (`America/New_York EST`), or carries the `±HH:MM` offset alone
  when the abbreviation is numeric, invalid or shared by both occurrences. A
  `fold=0` value keeps the region-only literal, which CUBRID resolves to the
  first occurrence. The abbreviation is checked against `[A-Za-z]{3,6}`
  before it reaches the SQL, and a failing `tzname()` callback raises
  `ProgrammingError`. Every other value, including every `fold=0` value and a
  skipped spring-forward wall time (still rejected by CUBRID), renders
  byte-identically; public signatures, dependencies and
  supported versions are unchanged.

- **`str`, `bytes`, date and time parameters render by value; years are
  zero-padded (#528, #519)** — PATCH / security and data-corruption correction
  to the documented parameter-binding contract (`docs/PARAMETER_BINDING.md`).
  Subclasses of `str`, `bytes`, `bytearray`, `date`, `datetime` and `time` are
  rendered from their stored value through base-class methods and descriptors,
  so overridden `replace()`/`__contains__()`/`hex()`/`strftime()` or field
  properties can no longer change or inject SQL text. Years below 1000 are
  zero-padded to four digits (`DATE'0099-01-02'`), which CUBRID previously
  misread (`'99-01-02'` as 1999). A non-empty `tzinfo.key` that is not a plain
  `str` matching `[A-Za-z0-9_+/-]+`, an object that only claims a supported
  type through `__class__`, and a `Decimal` subclass without the C `decimal`
  module now raise `ProgrammingError`; these inputs were unsafe or failed
  with raw exceptions before. Plain-value output other than the year padding,
  public signatures, dependencies and supported versions are unchanged.

- **Numeric subclasses render by value (#518)** — PATCH / security
  correction to the documented parameter-binding contract
  (`docs/PARAMETER_BINDING.md`). Subclasses of `int`, `float` and `Decimal`
  (including `enum.IntEnum`/`enum.IntFlag`) are rendered from their numeric
  value via the base-class methods instead of `str()`/`format()` on the object,
  so an overridden `__str__`/`__repr__`/`__format__` can no longer change or
  inject SQL text. Plain `int`/`float`/`Decimal` output, `bool` rendering,
  `NaN`/`Infinity` rejection, public signatures, dependencies and supported
  versions are unchanged.

- **Decimal parameters render in plain notation (#517)** — PATCH / correction
  to the documented parameter-binding contract (`docs/PARAMETER_BINDING.md`).
  A finite `Decimal` is sent as a fixed-point literal instead of `str(value)`,
  whose E notation CUBRID parses as `DOUBLE`; the value now stays `NUMERIC`
  with its scale. A `Decimal` whose plain literal exceeds 38 digits raises
  `DataError` before send (previously `DOUBLE` for E notation, or server error
  `-494` for a long plain literal). An integral `Decimal` in exponent form
  (`Decimal("1E+5")`) is now sent as the integer literal `100000`, typed by
  CUBRID as `INTEGER`/`BIGINT`/`NUMERIC(p,0)` by magnitude, instead of a
  `DOUBLE`. `NaN`/`Infinity` rejection, integral values written without an
  exponent, public signatures, dependencies and supported versions are
  unchanged.

- **Qualified `callproc()` names reject empty segments (#372)** — PATCH /
  backward-compatible validation fix. Sync and async cursors reject malformed
  names before executing SQL; valid single and dot-qualified identifiers and
  public signatures are unchanged.

- **Unresolved TZ zones raise `DataError` (#413)** — PATCH / correction to the
  documented type contract (`TIMESTAMPTZ`/`LTZ` and `DATETIMETZ`/`LTZ` return
  timezone-aware values). A region the client's IANA database cannot resolve
  raises `DataError` instead of returning a naive `datetime`, as does an offset
  outside ±24 hours; the fully read session is kept, and the explicit prepared
  API stays fail-closed, as in #492. The zone abbreviation now selects `fold` in the
  repeated DST hour. Offsets, resolvable regions and an empty suffix are
  unchanged. Adds a Windows-only runtime dependency on `tzdata`
  (`sys_platform == 'win32'`); no public signature or supported-version change.

- **Connection `charset` option (#86)** — MINOR / additive keyword option on
  `pycubrid.connect()`, `pycubrid.aio.connect()` and `compat.native.connect()`,
  and a relaxation of `cubriddb.Connection(charset=...)`, which rejected
  anything but `"utf8"`. Invalid values raise `TypeError`/`ValueError` before
  socket work, like other connection options. With the default `"utf-8"` the
  request bytes are unchanged (golden-byte test) except that an
  `OPEN_DATABASE` name longer than its 32-byte field is now cut on a character
  boundary rather than mid-character. On the reply side, a column/table name
  or default value that cannot be decoded now raises `DataError`, and an
  ordinary cursor keeps the fully read session instead of `OperationalError`
  with a closed connection, matching #492 for values (schema requests and the
  explicit prepared API stay fail-closed). No dependency or supported-version change.

- **Invalid UTF-8 in a complete reply keeps the session (#492)** — PATCH /
  correction of error classification and connection lifetime. Server error text
  is decoded with replacement, so the native class, `errno` and `sqlstate`
  surface. An undecodable character or JSON column value raises `DataError`
  instead of `OperationalError`, and the fully read session is kept. Framing
  failures, invalid protocol metadata and the explicit prepared API keep their
  fail-closed behavior. No public signature, dependency or supported-version
  change.

- **Foreign-key restrict classification (#493)** — PATCH / correction to the
  documented PEP 249 integrity-error contract, extending #390. Codes `-924`
  (`ER_FK_RESTRICT`) and `-1284` (`ER_TRUNCATE_PK_REFERRED`) raise the existing
  `IntegrityError` with SQLSTATE `23000`; batch failures keep the original code
  in `errno`. `-923` stays `DatabaseError`. Public names/signatures, transaction
  semantics, runtime dependencies and supported versions are unchanged.

- **CAS OUT_TRAN preserves the physical session (#468)** — PATCH / correction
  to the transaction and connection-lifecycle contract, not a new public API.
  `CAS_INFO[0]=0` reports OUT_TRAN rather than released CAS: normal commit,
  rollback and autocommit requests keep the same session and its settings.
  Confirmed CAS/transport failure can be repaired by explicit
  `ping(reconnect=True)` once, including a negative `CHECK_CAS` response;
  uncertain application SQL is not replayed. Incomplete/malformed framing
  or async cancellation retires the transport.

- **Probe-verified reconnect and END_TRAN handle release (#485)** — PATCH /
  correction of an unreleased #468 regression; supersedes the #468 wording that
  only explicit `ping(reconnect=True)` may recover. Normal boundaries still keep
  the same CAS session. When the last reply was OUT_TRAN, the next request is
  preceded by one `CHECK_CAS` (JDBC `checkReconnect` parity); only a failed probe
  replaces the session, once per request, before that request is first sent,
  re-probing an automatic escape mode and restoring explicit autocommit. A failed
  replacement raises `OperationalError`. SQL-level session state of a lost CAS is
  not carried over and no SQL is replayed. Commit/rollback send `CLOSE_REQ` for
  handles held by unclosed cursors first. No public signature, dependency or
  supported-version change.

- **Re-probe automatic escape mode on a new physical session (#471)** — PATCH /
  correction to #468 recovery behavior. An unset `no_backslash_escapes` is
  detected again before the replacement session is usable; explicit `True` or
  `False` remains pinned. A healthy same-session ping does not probe. Failed
  detection makes direct connect raise, or retires a ping replacement and
  returns `False`; no escape mode is guessed and no SQL is replayed. Async
  parameterized SQL bound against a prior session generation is rejected before
  send, leaving retry to the caller. This does not establish a dynamic
  per-session parameter toggle or heterogeneous-failover certification.

- **Owned schema rows (#456)** — MINOR / additive methods and optional keyword-only
  `arg2=None`. The three existing getter positional arguments/defaults and raw
  packet return/query_handle/tuple_count remain. Correct FC9 layout is activated
  together with owning eager fetch and explicit abandonment, immutable original
  handle metadata, and deterministic retirement. Schema FETCH/CLOSE do not
  reconnect, replay or implicitly commit; transaction boundaries close active
  schema handles, including before auto-committing cursor/batch statements and
  connection-level version lookup with autocommit enabled.
  Non-`Exception` interruptions during async schema FETCH discard the uncertain
  session without sending CLOSE over a pending response.
  No holdability/native-profile choice or new dependencies.
  Initial #456 CLASS/ATTRIBUTE coverage is extended by the #457 seven-family
  live matrix on CUBRID 10.2/11.4; it still does not certify all schema codes.
- **Empty bytes LOB writes avoid broker I/O (#394)** — PATCH / correction to the
  documented bytes-written contract, matching the existing zero-length read
  precedent. Open-LOB, negative-offset, connection and wire argument validation
  still run before returning `0`; nonempty ACK checks and other data-type paths
  retain existing behavior. No public signatures, strict argument policy (#449),
  async LOB support, dependencies or supported versions change.

- **Unfinished-result invalidation reports an error (#395)** — PATCH / correction
  of silent partial fetch success after a transaction boundary. A missing handle
  with broker-delivered rows below the advertised total raises `InterfaceError`
  at the next required FETCH. Cached rows and fully received/exhausted results
  retain their behavior; reconnect-specific `OperationalError` is unchanged.
  No new public surface, replay, holdability, transaction policy, dependency or
  supported-version change is introduced.

- **Native NOT NULL and foreign-key error classification (#390)** — PATCH /
  correction to the documented PEP 249 integrity-error contract. Codes `-631`
  and `-922` raise the existing `IntegrityError` with SQLSTATE `23000`, and
  batch failures retain the original code in `errno` as single statements do.
  Public names/signatures, transaction semantics, generic-code text fallback,
  runtime dependencies and supported versions are unchanged.

- **Native syntax/semantic/communication meanings (#391)** — PATCH / correction
  of verified error-code metadata and classification. `-493` and `-494` remain
  `ProgrammingError` with generic `42000`; `-671` becomes `OperationalError` /
  `08S01`, not a foreign-key error. Batch errors reuse the existing known-code
  SQLSTATE lookup, preserving unknown-code defaults and native identities.
  Callers must not infer missing tables from generic parser codes; downstream
  reflection is tracked separately in sqlalchemy-cubrid #454. No API signatures,
  defaults, transaction semantics or dependencies change.

- **Description nullability (#431, #398)** — PATCH / bug correction. The broker's
  non-null flag is inverted when deriving the documented PEP 249 `null_ok` value.
  Public signatures, optional size fields, collection codes and default return
  shapes are unchanged; this is not a new native-driver compatibility profile.

- **Collection metadata decoding (#403, #410)** — PATCH / bug correction restoring
  the documented collection types and opt-in decoding behavior. Default raw bytes,
  public signatures and unsupported collection parameter binding are unchanged.

- **NULL-only collection decoding (#483)** — PATCH / bug correction. With
  `decode_collections=True`, nonempty collections of only SQL NULL decode like
  other collections instead of falling back to raw bytes; malformed NULL-only
  headers are rejected. Default raw bytes, empty/mixed collections, public
  signatures and unsupported collection parameter binding are unchanged.

- **Quality-tool pin and scope consistency (#416, #497)** — PATCH / development
  and CI maintenance. Shared lint/format targets include maintained scripts/demos,
  and declared pins, installed versions, and scopes are checked together. Ruff and
  Mypy pre-commit hooks run as `repo: local` / `language: system` hooks against
  the active `.[dev]` environment, so `pyproject.toml` is the single source of
  truth for their versions and there is no separate hook revision to check or
  drift (#497). Strict typechecking remains package-only; no driver behavior,
  public API, runtime dependency, or supported-version changes.

- **Marker-based integration lane coverage (#397)** — PATCH / CI bug correction.
  Normal, TLS, and slow workloads have executable workflow paths and a dynamic
  collection/skip audit. Missing optional native-comparison dependencies and
  unsupported `/proc` platforms are explicitly classified. No driver public API,
  SQL behavior, dependency, or supported-version changes.

- **Integration readiness gates fail closed (#411)** — PATCH / CI bug correction.
  Regular and full workflows reuse the bounded shared probe; failed SELECT or
  exhausted retries prevents the test step. Probe resources close on every exit.
  No driver public API, SQL behavior, or supported-version changes.

- **Cached broker insert identity survives transaction boundaries (#381)** — PATCH /
  bug correction to the documented identity convenience method. Successful return
  values remain `str`; unavailable identities now explicitly return `None` instead
  of the ambiguous empty string. This is a runtime unavailable-result correction,
  not merely an annotation refinement. Migration: replace `value == ""` with
  `value is None` and guard `int(value)`; `cursor.lastrowid` stays `int | None`.
  The cache is an observation of broker state, not proof that the latest INSERT
  generated an identity or that a row exists after rollback. INSERT attempts,
  nonempty batches, and physical connection changes invalidate it. No public
  names or structural signatures change; the API baseline remains unchanged.
  This cursor-INSERT snapshot does not observe CALL, stored-procedure INSERTs,
  or out-of-band operations; callers must return/query those identities explicitly.

- **Empty `executemany()` clears prior result state (#376)** — PATCH /
  backward-compatible bug fix. Public signatures are unchanged. Empty input
  executes no SQL, closes an active query handle, and leaves `rowcount=0`,
  `description=None`, `lastrowid=None`, and no fetchable rows, matching the
  existing empty-batch row-count convention. A failed query close preserves
  the tracked handle and propagates its exception.

- Failed batch execution clears stale cursor result state (#375) — PATCH / backward-compatible bug fix. Public signatures are unchanged; per-statement, transport, and response-parse error paths no longer expose result metadata, row counts, or last-insert IDs from the previous operation. Failure to close the previous query handle aborts the batch without discarding that handle.

- **Failed `execute()` calls clear previous result state (#373)**: PATCH /
  backward-compatible bug fix. After the previous query handle closes, binding
  or request failures leave no result metadata, row count, last inserted ID
  or fetchable rows from that query, and discard any held fetch-page error.
  If closing the previous query fails, both cursor implementations keep the
  buffered result and its page error; connection invalidation or reconnect
  handling may still retire the handle. Handles opened by undecodable replacement
  replies remain tracked for cleanup. Public signatures are unchanged.

- **`Cursor.arraysize` rejects non-integer values in sync and async cursors (#370)** —
  PATCH / backward-compatible bug fix. The public signatures are unchanged;
  validation now enforces the documented positive-integer row-count contract,
  including rejection of floats and booleans. Valid positive integers retain
  their behavior, and invalid assignments leave the previous value unchanged.

- **`fetchmany(size)` requires a plain integer in sync and async cursors
  (#371)** — MINOR / behavior correction, following
  the type-tightening precedent in #449. Floats, booleans and integer
  subclasses now raise `ProgrammingError` before row consumption or a FETCH
  request. This is not PATCH: booleans and nonpositive floats previously
  completed without error, while positive floats could fetch a page before
  leaking `TypeError`. Omitted/`None` uses the validated `arraysize`; positive
  integers retain their behavior, and the offline-tested zero/negative integer
  `[]` contract is preserved. Closed-cursor and missing-result errors retain
  precedence. The separate `pycubrid.compat` wrapper and public signatures
  are unchanged. Positive-only sizes would change the preserved 1.x
  nonpositive-integer contract and are reserved for a future MAJOR release
  in [#678](https://github.com/cubrid-lab/pycubrid/issues/678); the 1.x
  contract is deprecated with a `DeprecationWarning` (see the #678 entry above).

- **`executemany_batch()` now closes an active query handle before the batch (#374)** — PATCH /
  backward-compatible bug fix. Public signatures are unchanged; batch execution now matches
  `execute()` by releasing a previous result-set handle before starting another operation.

- **Large integer parameter formatting no longer raises `OverflowError` (#368)** —
  PATCH / backward-compatible bug fix. Integers are rendered directly as decimal
  strings, restoring the documented binding contract without float conversion.
  Float NaN/infinity rejection, boolean formatting, and public signatures are unchanged.

- **`Lob.read(n)` now returns the full requested length (#362)** — PATCH /
  backward-compatible bug fix. The public signature is unchanged; the method
  previously under-returned (silently capped at ~81908 bytes) and now loops to
  satisfy the request, and `read(0)` returns `b""` without a server round-trip.
  Callers that already worked receive strictly more-correct data; no caller
  relying on the documented "read up to `length` bytes" contract is broken.

- **Unknown connection options now emit `UnknownConnectionOptionWarning`
  (#377)** — MINOR / additive. Adds one `__all__` entry
  (`UnknownConnectionOptionWarning`) and no required parameter, so the surface
  change is purely additive (§2). The behavior change is confined to keywords
  that were previously *silently discarded*: they are still discarded, they now
  additionally warn. No supported option changes meaning, and no previously
  working call starts failing under the default warning filters.

  Rejecting unknown options with a `TypeError` was considered and deliberately
  deferred: it would break wrapper layers that forward keywords (connection
  pools, ORM dialects such as `sqlalchemy-cubrid`) and therefore qualifies as a
  breaking change under §3 — it may only land on a major version, via an issue
  tagged `breaking-change` with a migration path. Until then, callers who want
  that strictness opt in per-process with
  `warnings.simplefilter("error", pycubrid.UnknownConnectionOptionWarning)`.

## 8. How to Update the Baseline

The baseline is intentionally checked into the repository so that surface
changes appear as a reviewable diff. Workflow:

```bash
# After an intentional surface change:
python scripts/check_public_api.py --update
git add api-baseline.json
git diff --cached api-baseline.json   # sanity-check the diff
git commit
```

If `compat-check` fails on a pull request that did not intend to change the
surface, the failure is signaling an accidental break — fix the code, do not
update the baseline.

## Routine CI selection

The [CI execution policy](docs/CI_POLICY.md) reduces routine execution frequency
and representative matrix cells. This CI-only maintenance changes no runtime API,
supported-version declaration or release publisher; it does not require a MINOR
version by itself. Candidate releases still invoke the full compatibility workflow
at their immutable SHA before publication. That workflow also repeats the `ci.yml`
lint, type check, public API check and repository tooling tests at the same SHA
and requires them in its fail-closed gate (#750), so publication never depends on
a `main` push run of `ci.yml`.

Locked CI dependency installs and the repository-only Python 3.15 PyYAML wheel
are CI maintenance. They change no published runtime dependency or API and do
not require a version bump by themselves.
