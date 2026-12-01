# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

### Changed

- **Unused protocol internals removed** — Dead writer helpers, header functions and constants in `pycubrid.packet` and `pycubrid.constants`, plus unread connection state, are gone; these are internal, non-public names and runtime behavior is unchanged ([#1326](https://github.com/cubrid-lab/pycubrid/issues/1326), [PR #1334](https://github.com/cubrid-lab/pycubrid/pull/1334)) by @yeongseon.

### Fixed

- **Readiness command validates its retry arguments** — `scripts/wait_for_cubrid.py` now rejects a non-positive attempt count and a negative, `nan` or infinite sleep at parsing (exit code 2), and no longer sleeps after the last failed probe, so one failed attempt with a long delay returns at once; CI/maintainer tooling only, the driver is unchanged ([#1338](https://github.com/cubrid-lab/pycubrid/issues/1338)).
- **Strict benchmark comparison fails when nothing can be compared** — `scripts/bench_regression.py --fail-threshold PCT` now exits 2 with an error when the baseline and current files share no benchmark name (including empty files), so a renamed or missing suite can no longer pass a regression gate unchecked; the report-only run without a threshold still prints the warning and exits 0, and comparisons with overlapping names behave as before ([#1294](https://github.com/cubrid-lab/pycubrid/issues/1294))
- **`TimingStats` uses singular wording for one call** — `repr(TimingStats())` now prints `1 call` instead of `1 calls`; zero and multi-call output is unchanged ([#1292](https://github.com/cubrid-lab/pycubrid/issues/1292), [PR #1293](https://github.com/cubrid-lab/pycubrid/pull/1293)) by @RiccardoBifulco (first contribution 🎉).
- **Demo recorder rejects a non-numeric `DEMO_PORT` clearly** — `demos/record_demo.py` now reports a missing, non-numeric, blank or out-of-range `DEMO_PORT` with its own `DEMO_HOST and a valid DEMO_PORT are required` message instead of a raw `int()` error, before any connection is opened; maintainer demo tooling only, the driver is unchanged ([#1311](https://github.com/cubrid-lab/pycubrid/issues/1311), [PR #1317](https://github.com/cubrid-lab/pycubrid/pull/1317)) by @yeongseon.
- **Select-only execute profile reads seeded rows** — `scripts/profile_execute.py --operation select` now inserts 20 rows into its scratch table before the profiled SELECT instead of measuring an empty result; `--operation all` is unchanged. Contributor profiling tool only, the driver is unchanged ([#1310](https://github.com/cubrid-lab/pycubrid/issues/1310), [PR #1318](https://github.com/cubrid-lab/pycubrid/pull/1318)) by @yeongseon.

### Performance

- **`fetchall()` avoids a temporary copy of wholly unread pages (#1305)** — sync and async cursors extend the result directly from those pages, retaining the slice for a partially consumed first page. Row order, fresh result lists, buffer release and recovery of rows before a later `DataError` are unchanged. An opt-in offline benchmark isolates pre-decoded page assembly; no live CUBRID throughput improvement is claimed.

### Documentation

- **Roadmap points at the issue tracker** — `ROADMAP.md` is now a short page that links to the open issues, the `priority:` and `size:` labels, milestones, `good first issue` and `help wanted` lists, so it no longer lists dated plans that can go stale ([#1330](https://github.com/cubrid-lab/pycubrid/issues/1330), [PR #1335](https://github.com/cubrid-lab/pycubrid/pull/1335)) by @yeongseon.

- **Lesson screenshots** — the first-query and commit-and-rollback lessons each show a terminal screenshot of the real program output, in English and Korean; the text outputs are unchanged ([#1307](https://github.com/cubrid-lab/pycubrid/issues/1307), [PR #1319](https://github.com/cubrid-lab/pycubrid/pull/1319)) by @yeongseon.

- **Commit type and release version** — `CONTRIBUTING.md` and its Korean page explain which commit types request a release, and that changes confined to tooling outside the published wheel use `test`, `ci`, `chore` or `docs` ([PR #1322](https://github.com/cubrid-lab/pycubrid/pull/1322)) by @yeongseon.

### CI

- **Manual Python 3.15 packaging check removed** — The `python-canary.yml` workflow is gone because Python 3.15 is supported and `integration-full.yml` already tests it; the related policy docs and workflow-pin test are updated ([#1331](https://github.com/cubrid-lab/pycubrid/issues/1331), [PR #1336](https://github.com/cubrid-lab/pycubrid/pull/1336)) by @yeongseon.

- Standardize the package publisher as `publish.yml` with job `publish-production` and environment `production`, including release tooling and recovery documentation ([#1313](https://github.com/cubrid-lab/pycubrid/issues/1313)).

- **Official-driver oracle builds with GCC 14 and later** — The differential's CUBRIDdb oracle build now passes two flags that keep GCC 14+ from rejecting the unchanged upstream C source ([#1302](https://github.com/cubrid-lab/pycubrid/issues/1302)) by @yeongseon.

- **Example-only pull requests run the live integration job** — A pull request that changes only `examples/**` now selects the live CUBRID lane, so the example smoke test runs against a real server before merge ([PR #1321](https://github.com/cubrid-lab/pycubrid/pull/1321)) by @yeongseon.

- **Unused release and maintenance tooling removed** — The release-prep script that Release Please replaced, the weekly `maintenance.yml` workflow that other CI already covers and the unreachable agent-review bootstrap path are gone, and CI path filters now list only existing files ([#1328](https://github.com/cubrid-lab/pycubrid/issues/1328), [PR #1333](https://github.com/cubrid-lab/pycubrid/pull/1333)) by @yeongseon.

### Tests

- **Offline tests pin the executemany batch example (#1284)** — `tests/test_example_batch.py` runs `examples/05_batch.py` against a fake connection. It checks the `VALUES (?, ?)` placeholders, the five sample rows, the single batch commit, printed output, and that the cursor and connection still close when `executemany` raises. Offline only; the driver and the example script are unchanged.
- **Live smoke test for the example scripts** — A new integration test runs `examples/01_connect.py`, `02_crud.py`, `04_lob.py` and `05_batch.py` against a real CUBRID and checks their results through a separate connection; it refuses to touch pre-existing `example_*` tables ([#1312](https://github.com/cubrid-lab/pycubrid/issues/1312), [PR #1320](https://github.com/cubrid-lab/pycubrid/pull/1320)) by @yeongseon.

- **Timing-disabled tests now assert something** — The cursor execute and fetch tests for disabled timing check that no timing stats exist, so recording timing while it is off now fails them; three unused test helpers are removed. Test-only; the driver is unchanged ([#1327](https://github.com/cubrid-lab/pycubrid/issues/1327), [PR #1332](https://github.com/cubrid-lab/pycubrid/pull/1332)) by @yeongseon.

## [1.17.1] - 2026-11-19

This maintenance release fixes source builds and improves setup, troubleshooting and migration guidance. Ordinary sync/async DB-API runtime behavior is unchanged.

### Changed

- **benchmarks:** Move the dated 2026-10-14 live benchmark data to [its original commit](https://github.com/cubrid-lab/pycubrid/commit/88d2c5b) and document `cubrid-benchmark` as the owner of comparisons; keep weekly trend tooling ([#1250](https://github.com/cubrid-lab/pycubrid/pull/1250)) by @yeongseon.

- **release tooling:** Remove `make changelog` and `cliff.toml` to prevent overwriting curated release notes ([#1225](https://github.com/cubrid-lab/pycubrid/pull/1225)) by @yeongseon.

- **developer tools:** Remove unused internal packet/cursor helpers, `tox`/`wheel` development dependencies, GIF/Mermaid helpers, and `make check-all` (use `make check`). Public API and driver behavior are unaffected ([#1228](https://github.com/cubrid-lab/pycubrid/pull/1228), [#1229](https://github.com/cubrid-lab/pycubrid/pull/1229)) by @yeongseon.

### Fixed

- **source builds:** Require `setuptools>=77` for SPDX license metadata; no separate `wheel` build requirement. Installing an existing published wheel is unaffected ([#1148](https://github.com/cubrid-lab/pycubrid/pull/1148)) by @yeongseon.

### Documentation

- **getting started:** Fix PyPI project links, use a read-only `SELECT 1 + 1` demo, and improve Quick Start and translated README entry points ([#1251](https://github.com/cubrid-lab/pycubrid/pull/1251), [#1215](https://github.com/cubrid-lab/pycubrid/pull/1215), [#1226](https://github.com/cubrid-lab/pycubrid/pull/1226), [#1214](https://github.com/cubrid-lab/pycubrid/pull/1214)) by @yeongseon.

- **support:** Consistently route usage questions to Discussions, bugs to Issues, and private security reports to the security policy ([#1227](https://github.com/cubrid-lab/pycubrid/pull/1227), [#1221](https://github.com/cubrid-lab/pycubrid/pull/1221)) by @yeongseon.

- **docker:** Wait for a real `testdb` login, bind port 33000 locally, and show quickstart-lab alternatives and database creation locale in first-connection troubleshooting ([#1146](https://github.com/cubrid-lab/pycubrid/pull/1146), [#1219](https://github.com/cubrid-lab/pycubrid/pull/1219), [#1218](https://github.com/cubrid-lab/pycubrid/pull/1218)) by @yeongseon.

- **connection errors:** Show the actual broker/host/port and handshake-timeout `OperationalError` messages in Troubleshooting ([#1212](https://github.com/cubrid-lab/pycubrid/pull/1212)) by @Mr-Neutr0n.

- **compat migration:** Explain reading isolation and lock settings with SQL, and avoid promising an `InterfaceError` when rewrapping a LOB across connections. Copy bytes into a new LOB instead ([#1136](https://github.com/cubrid-lab/pycubrid/pull/1136), [#1141](https://github.com/cubrid-lab/pycubrid/pull/1141)) by @yeongseon.

- **performance:** Show two tested ways to batch large inputs with `executemany(prepared=True)` ([#1152](https://github.com/cubrid-lab/pycubrid/pull/1152)) by @yeongseon.

- **windows:** Add PowerShell/cmd virtual-environment activation examples, explicitly marked unverified on Windows ([#1159](https://github.com/cubrid-lab/pycubrid/pull/1159)) by @srijavuppala.

- **examples:** Document five runnable example scripts, environment variables, side-effect tables and `DROP TABLE` cleanup ([#1208](https://github.com/cubrid-lab/pycubrid/pull/1208)) by @CloudCorpRecords (first contribution 🎉).

- **site links and licenses:** Fix published-documentation 404s and check links in strict MkDocs builds. Inventory docs-theme/remote asset licenses, marking unverified terms; wheel/sdist contents are unchanged ([#1147](https://github.com/cubrid-lab/pycubrid/pull/1147), [#1220](https://github.com/cubrid-lab/pycubrid/pull/1220)) by @yeongseon.

- **contributing:** Clarify issue handoff, release-candidate review freezes, community attribution and temporary tooling without changing the runtime ([#1224](https://github.com/cubrid-lab/pycubrid/pull/1224), [#1237](https://github.com/cubrid-lab/pycubrid/pull/1237)) by @yeongseon.

- **release history:** Curate older release notes for readability, verified inline credits, tagged evidence and published-vs-unpublished boundaries; v0.1.0–v0.4.0 were not published to PyPI ([#1259](https://github.com/cubrid-lab/pycubrid/pull/1259), [#1277](https://github.com/cubrid-lab/pycubrid/pull/1277), [#1278](https://github.com/cubrid-lab/pycubrid/pull/1278)) by @yeongseon.

### CI

- **release notes:** Deduplicate only unambiguous generated and curated entries that describe the same PR/squash commit; preserve ambiguous cases and run focused tests for release-script-only PRs ([#1182](https://github.com/cubrid-lab/pycubrid/pull/1182), [#1238](https://github.com/cubrid-lab/pycubrid/pull/1238), [#1158](https://github.com/cubrid-lab/pycubrid/pull/1158)) by @yeongseon.

- **test lanes:** Keep cookbook AI-agent checks and restore mutation baseline collection in mutmut's sandbox ([#1223](https://github.com/cubrid-lab/pycubrid/pull/1223), [#1217](https://github.com/cubrid-lab/pycubrid/pull/1217)) by @yeongseon.

### Tests

- **DB-API regressions:** Extend standalone sync/async coverage for metadata, transaction visibility, isolation, collections and multibyte CLOBs. Keep Compat-specific suites until a separately approved removal ([#1131](https://github.com/cubrid-lab/pycubrid/pull/1131)) by @yeongseon.

- **integration inventory:** Test the classification of integration lanes in offline CI ([#1201](https://github.com/cubrid-lab/pycubrid/pull/1201)) by @Noah-Mengesha (first contribution 🎉).

## [1.17.0] - 2026-11-05

Compat connections now emit a `FutureWarning`. This release explicitly reverses the v1.8.0 promise of Compat support throughout 1.x; removal is possible in a future MINOR, but **no removal version or date has been announced**.

### Upgrade notes

- **compat policy:** The v1.8.0 `pycubrid.compat` names were **not provisional**; their 1.x support guarantee is deliberately withdrawn. Removal requires an earlier published MINOR with a warning and migration guide, plus **at least 28 calendar days after its PyPI publication**. A `pycubrid>=1.8.0,<2.0` range could automatically install a future removing release; pin below it if removal is announced and you still depend on Compat. Until then Compat remains supported for bug/security fixes. Ordinary `pycubrid`/`pycubrid.aio` retain MAJOR-only breaking changes; PATCH remains compatible except a narrowly scoped, documented security fix ([#1124](https://github.com/cubrid-lab/pycubrid/issues/1124), [policy](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/RELEASE_POLICY.md#deprecation-based-retirement-in-a-minor-release)) by @yeongseon.

- **compat warning and migration:** Opening a Compat connection warns **once per calling line** by default, before socket work; importing Compat or using ordinary APIs does not warn. With `-W error` or pytest `filterwarnings = error`, connection creation raises `FutureWarning` unless you migrate or narrowly filter it. Compat starts with autocommit enabled; `pycubrid.connect()` does not, so migration without `commit()` can lose writes. Check the [migration guide](https://github.com/cubrid-lab/pycubrid/blob/v1.17.0/docs/COMPAT_MIGRATION.md) for APIs without direct replacements ([#1120](https://github.com/cubrid-lab/pycubrid/issues/1120), [#1128](https://github.com/cubrid-lab/pycubrid/issues/1128), [24c4518](https://github.com/cubrid-lab/pycubrid/commit/24c4518fd848876d2da3b8998c4c9e7116584f01)) by @yeongseon.

### Deprecated

- **compat:** `pycubrid.compat.native`, `pycubrid.compat.cubriddb` and `pycubrid.compat.cursors` are deprecated in favor of `pycubrid`/`pycubrid.aio`; see the Upgrade notes for timing and migration risks ([#1120](https://github.com/cubrid-lab/pycubrid/issues/1120)) by @yeongseon.

### Documentation

- **release policy:** Document the warning-based MINOR retirement process for Compat ([#1125](https://github.com/cubrid-lab/pycubrid/issues/1125), [2c52d45](https://github.com/cubrid-lab/pycubrid/commit/2c52d459999ac5a2332f2de51921bd01e4775ab1)) by @yeongseon.

## [1.16.0] - 2026-11-05

Opt-in `pycubrid.compat.native` connections now support first-row schema lookup for four schema types, verified against the official driver on CUBRID 10.2 and 11.4. The ordinary driver’s schema APIs are unchanged.

### Added

- **Native compatibility:** `schema_info(schema_type, class_name[, attr_name])` accepts positional arguments and returns the first CLASS, VCLASS, ATTRIBUTE or CLASS_ATTRIBUTE row as a list, or `None` for no match. Other in-range types raise `NotSupportedError`, invalid schema types raise `InterfaceError`, and unencodable text raises `DataError`. [#1057](https://github.com/cubrid-lab/pycubrid/pull/1057) by @yeongseon.

### Documentation

- **Python support:** The FAQ documents standard GIL builds of Python 3.11–3.15 and points Python 3.10 users to pycubrid 1.9.x. [#1099](https://github.com/cubrid-lab/pycubrid/pull/1099) by @goktugekin (first contribution 🎉).

- **Troubleshooting:** The logging example runs on a fresh database and closes its resources ([#1104](https://github.com/cubrid-lab/pycubrid/pull/1104) by @goktugekin). The guide also identifies errors raised after closing a connection ([232c15e](https://github.com/cubrid-lab/pycubrid/commit/232c15ebd3129dbe345da8d3bb426f7eb6dc4c04) by @bfs2021).

- **Bug reports:** The issue template specifies which environment details to include ([e588438](https://github.com/cubrid-lab/pycubrid/commit/e588438a7a8e004f4fdda430ca1f746e7b59344b)) by @Vamsi-2581 (first contribution 🎉).

- **Documentation site:** The README and documentation use the transparent driver icon, and the site theme uses the project's Python yellow. [#1097](https://github.com/cubrid-lab/pycubrid/pull/1097) and [c18d35a](https://github.com/cubrid-lab/pycubrid/commit/c18d35a3057e879989868163481068a351bdcbaa) by @yeongseon.

### Tests

- **Profiling and release scripts:** Offline tests cover profiler termination and DML calls, benchmark report-only output, release-note extraction failures, and inventory lookups. [#1075](https://github.com/cubrid-lab/pycubrid/pull/1075), [#1074](https://github.com/cubrid-lab/pycubrid/pull/1074), [#1073](https://github.com/cubrid-lab/pycubrid/pull/1073), [#1100](https://github.com/cubrid-lab/pycubrid/pull/1100), [#1101](https://github.com/cubrid-lab/pycubrid/pull/1101) by @kcncb (first contribution 🎉).

## [1.15.0] - 2026-10-27

`make verify` now records an overall outcome and per-phase results, including failures and interruptions. The driver’s query behavior is unchanged.

### Added

- **Verification results:** Find `summary.json`, per-lane JUnit copies and live environment metadata under `test-results/verify/`. Phases that never started are marked NOT_RUN; missing, unreadable or incomplete evidence cannot produce PASS. Configured test passwords are masked in the copies. [#1054](https://github.com/cubrid-lab/pycubrid/pull/1054) by @yeongseon.

### Documentation

- **Profiling:** The profilers now warn that they write to the target database. [#1063](https://github.com/cubrid-lab/pycubrid/pull/1063) by @paikend and @yeongseon.

- **Brand icon:** The README and documentation site use the updated CUBRID Lab Driver icon. [#1072](https://github.com/cubrid-lab/pycubrid/pull/1072) by @yeongseon.

### CI

- **Dependencies:** CI uses hash-checked wheels from `uv.lock` and builds the trusted checkout separately with its locked backend. A documented pure-Python PyYAML wheel covers Python 3.15. [#981](https://github.com/cubrid-lab/pycubrid/pull/981) by @ryanduguid and @yeongseon.

### Tests

- **Makefile:** Tests isolate their make environment and result files from the caller’s checkout. [#1056](https://github.com/cubrid-lab/pycubrid/pull/1056) by @yeongseon.

## [1.14.0] - 2026-10-25

`make verify` now requires Docker and a working CUBRID test broker. To keep the previous offline-only verification, run `make check test`.

### Changed

- **Local verification:** After static and offline checks pass, `make verify` runs the managed live integration lane. It fails if the broker never becomes ready or every live test skips. Driver behavior is unchanged. [#1050](https://github.com/cubrid-lab/pycubrid/pull/1050) by @yeongseon.

### CI

- **Issue triage:** Every new issue receives the needs-triage label; maintainers classify it and set priority and size. [#1035](https://github.com/cubrid-lab/pycubrid/pull/1035) by @yeongseon.

## [1.13.5] - 2026-10-25

This documentation-only release clarifies contributor attribution and the validation evidence expected for repository changes. No driver runtime or public API change is recorded for this release.

### Documentation

* **agents:** clarify commit attribution and validation evidence ([#1048](https://github.com/cubrid-lab/pycubrid/issues/1048)) ([48d8d0e](https://github.com/cubrid-lab/pycubrid/commit/48d8d0eeca8341422d29622a8bb2148e0327a2ed)) by @yeongseon.

## [1.13.4] - 2026-10-24

Stored integration test results now mask common command-line credentials. Keep real credentials off command lines because the masking is best effort.

### Fixed

- **Test artifacts:** `environment.json` masks passwords in authenticated URLs and values assigned to common password, token, secret and API-key options. Reporting statuses, exit codes and the metadata schema are unchanged. [#1046](https://github.com/cubrid-lab/pycubrid/pull/1046) by @yeongseon.

### Documentation

- **Prepared batches:** A runnable example demonstrates bounded opt-in `executemany(prepared=True)` batches. [#1039](https://github.com/cubrid-lab/pycubrid/pull/1039) by @WilliamK112 and @yeongseon.

## [1.13.3] - 2026-10-24

Upgrade directly from 1.13.1 to 1.13.3. The 1.13.2 candidate failed cookbook verification and was never tagged or published to GitHub Releases or PyPI; this release includes its intended changes. [#1016](https://github.com/cubrid-lab/pycubrid/pull/1016), [#1040](https://github.com/cubrid-lab/pycubrid/pull/1040) by @yeongseon.

### Added

- **Verification:** At this tag, `make verify` runs static checks and offline tests without Docker. `make format-check` checks formatting without editing. `make test` and `make integration` write structured results under `test-results/<lane>/`; a skipped lane cannot report PASS. [#1008](https://github.com/cubrid-lab/pycubrid/pull/1008), [#1028](https://github.com/cubrid-lab/pycubrid/pull/1028) by @yeongseon.

### Changed

- **Docker lab:** The broker binds to loopback. `make docker-down` retains the named database volumes; `make docker-clean` deletes them and their data. Managed integration runs use isolated Compose projects and clean only their own resources. [#1020](https://github.com/cubrid-lab/pycubrid/pull/1020), [#1027](https://github.com/cubrid-lab/pycubrid/pull/1027) by @yeongseon.

### Deprecated

- **Static checks:** Replace `make check-all` with `make check`. The alias now warns and was scheduled for removal after the next minor release. [#1008](https://github.com/cubrid-lab/pycubrid/pull/1008) by @yeongseon.

### Documentation

- **Architecture:** The advanced guide explains CUBRID CAS architecture and protocol concepts. [#1019](https://github.com/cubrid-lab/pycubrid/pull/1019) by @yeongseon.

### CI

- **Test results:** Each live CUBRID CI job documents why it does not use `make integration`, and a test enforces this; CI uploads per-lane test summaries. Type checking runs once on code changes and skips documentation-only PRs. [#1036](https://github.com/cubrid-lab/pycubrid/pull/1036), [#1032](https://github.com/cubrid-lab/pycubrid/pull/1032), [#1010](https://github.com/cubrid-lab/pycubrid/pull/1010) by @yeongseon.

### Tests

- **Repository tools:** Added offline coverage for benchmark reports, profiling, readiness retries and documentation checks. [#1029](https://github.com/cubrid-lab/pycubrid/pull/1029) by @WilliamK112 (first contribution 🎉), with [#1030](https://github.com/cubrid-lab/pycubrid/pull/1030), [#1031](https://github.com/cubrid-lab/pycubrid/pull/1031), [#1034](https://github.com/cubrid-lab/pycubrid/pull/1034), [#1037](https://github.com/cubrid-lab/pycubrid/pull/1037) co-authored by @yeongseon as was [#1029](https://github.com/cubrid-lab/pycubrid/pull/1029). [#1038](https://github.com/cubrid-lab/pycubrid/pull/1038) by @WilliamK112.

## [1.13.1] - 2026-10-21

This patch distinguishes empty bit strings from SQL NULL, preserves errors across session loss, and rejects invalid LOB handles. Applications that classify exceptions by SQLSTATE or depend on literal float conversions should check the changes below.

### Upgrade notes

- **Bit strings:** Empty BIT/VARBIT cells now decode as `b""`, including individual collection elements with `decode_collections=True`. Test for `None` only to detect SQL NULL. The prepared path still rejects an empty bytes parameter. [#995](https://github.com/cubrid-lab/pycubrid/pull/995) by @paikend and [#999](https://github.com/cubrid-lab/pycubrid/pull/999) by @yeongseon.

- **Bind errors:** A CAS `-1007` from a question mark in a quoted identifier now raises `ProgrammingError` with SQLSTATE `42000` (previously `HY000`). The broker still rejects the statement. [#991](https://github.com/cubrid-lab/pycubrid/pull/991) by @paikend.

- **Literal floats:** Subnormal floats and negative zero round-trip. Binding `-0.0` to a string column now stores `-0`; `SELECT ?` returns a float negative zero instead of `Decimal('0.0')`. [#989](https://github.com/cubrid-lab/pycubrid/pull/989) by @paikend, documented in [#993](https://github.com/cubrid-lab/pycubrid/pull/993) by @yeongseon.

### Changed

- **Profilers:** Execute and fetch profilers create per-run scratch tables and clean up only tables they own. A killed run or disconnected session can leave its table behind. [#962](https://github.com/cubrid-lab/pycubrid/pull/962) by @yeongseon.

### Fixed

- **Connection errors:** Sync and async context exit preserve the original error or cancellation when a session has retired. Async tasks waiting on connection setup receive the original database error source. [#959](https://github.com/cubrid-lab/pycubrid/pull/959), [#961](https://github.com/cubrid-lab/pycubrid/pull/961) by @yeongseon.

- **LOB handles:** After reconnecting, recreate the LOB or fetch it again. Old handles now raise `InterfaceError` locally. Receiving a malformed packed handle closes the connection with `OperationalError`. [#934](https://github.com/cubrid-lab/pycubrid/pull/934), [#935](https://github.com/cubrid-lab/pycubrid/pull/935) by @yeongseon.

### Documentation

- **Getting started:** New lessons cover server setup through the first saved row. The site identifies its development revision. The Docker lab removal instructions also remove its database volume. [#956](https://github.com/cubrid-lab/pycubrid/pull/956), [#963](https://github.com/cubrid-lab/pycubrid/pull/963), [#965](https://github.com/cubrid-lab/pycubrid/pull/965), [#966](https://github.com/cubrid-lab/pycubrid/pull/966), [#967](https://github.com/cubrid-lab/pycubrid/pull/967) by @yeongseon.

- **Timeouts:** The troubleshooting guide distinguishes synchronous per-socket-operation timeouts from asynchronous whole-request deadlines. [#957](https://github.com/cubrid-lab/pycubrid/pull/957) by @petrovicistefan (first contribution 🎉).

### CI

- **Docker tests:** Database registration now survives container recreation, preserves the initial backup, and uses a named database volume on CUBRID 11.4. [#1001](https://github.com/cubrid-lab/pycubrid/pull/1001), [#1003](https://github.com/cubrid-lab/pycubrid/pull/1003), [#1004](https://github.com/cubrid-lab/pycubrid/pull/1004) by @yeongseon.

- **Repository checks:** CI detects deterministic documentation defects, runs affected tooling tests and checks release baseline overrides. Contributors can run task evaluations offline and inspect review evidence. [#937](https://github.com/cubrid-lab/pycubrid/pull/937), [#946](https://github.com/cubrid-lab/pycubrid/pull/946), [#970](https://github.com/cubrid-lab/pycubrid/pull/970), [#979](https://github.com/cubrid-lab/pycubrid/pull/979), [#982](https://github.com/cubrid-lab/pycubrid/pull/982), [#984](https://github.com/cubrid-lab/pycubrid/pull/984) by @yeongseon.

## [1.13.0] - 2026-10-14

This release distinguishes broker errors from server errors and fixes SQL literal binding after a minus sign. Review retry and rollback logic that depends on native error codes.

### Upgrade notes

- **Authentication:** Wrong-password and unknown-user errors (−171/−165) now raise `OperationalError` with SQLSTATE `28000`. Avoid retrying invalid credentials as a transient connection failure. `except DatabaseError` still catches them; check `errno` or `sqlstate == "28000"` instead of `type(exc) is DatabaseError` or `HY000`. [#915](https://github.com/cubrid-lab/pycubrid/pull/915) by @yeongseon.

- **Interrupted transactions:** Error −4 is still an `OperationalError` but now means an interrupted statement (`HY008`); previously it was reported as `08S01` (communication error), which made pools discard healthy sessions. The session remains open, but the server may have aborted its transaction; roll back before reuse. Codes −5 through −12, −394, −21001 and −21003 now use generic `DatabaseError`/`HY000`, and −14 is an `OperationalError`. [#904](https://github.com/cubrid-lab/pycubrid/pull/904) by @yeongseon.

- **Error code constants:** `pycubrid.constants.ErrorCode` now uses CUBRID server names (`ER_FAILED`, `ER_GENERIC_ERROR`, `ER_OUT_OF_VIRTUAL_MEMORY`, `ER_INTERRUPTED`, `ER_IO_READ`, `ER_IO_WRITE`, `ER_IO_WRITE_OUT_OF_SPACE`); client-style members such as `ER_COMMUNICATION`, `ER_DBMS` and `ER_TRAN_TYPE` were removed. Compare `errno` numerically if you used a removed member. [#904](https://github.com/cubrid-lab/pycubrid/pull/904) by @yeongseon.

### Added

- **Error origin:** Read `DatabaseError.error_source` to distinguish colliding CAS and server error numbers. Values are `"cas"`, `"server"`, or `None` for driver-generated errors, including on async connections. [#915](https://github.com/cubrid-lab/pycubrid/pull/915) by @yeongseon.

### Deprecated

- **Fetching zero rows:** Explicit nonpositive `fetchmany(size)` warns on ordinary sync/async cursors and still returns an empty list in 1.x. Skip the call when size is nonpositive to prepare for the announced 2.0 `ProgrammingError`. The compatibility wrapper continues returning an empty list without warning. [#876](https://github.com/cubrid-lab/pycubrid/pull/876), [#879](https://github.com/cubrid-lab/pycubrid/pull/879) by @yeongseon.

### Fixed

- **Async sessions:** Cancelling prepared or literal DML batches during row encoding now takes effect before the first request. A competing operation during connection setup returns a retryable error without discarding the setup task's session. [#909](https://github.com/cubrid-lab/pycubrid/pull/909), [#902](https://github.com/cubrid-lab/pycubrid/pull/902) by @yeongseon.

- **Network and decoding:** A reconnect rejected during `ping(reconnect=True)` returns false, and invalid redirect ports fail before reconnect. Malformed batch or last-insert-ID replies close the session. Complete JSON values that the default decoder cannot represent raise `DataError` and keep the session usable. [#905](https://github.com/cubrid-lab/pycubrid/pull/905), [#906](https://github.com/cubrid-lab/pycubrid/pull/906) by @yeongseon.

- **Parameters and LOBs:** Sub-minute UTC offsets raise `DataError` to avoid storing a different instant. DML verbs followed immediately by comments now select the correct batch path. `Lob.write()` requires bytes-like input, reports bytes written and sends nothing for empty input. [#907](https://github.com/cubrid-lab/pycubrid/pull/907) by @yeongseon.

- **Timing statistics:** One successful batch counts as one execute; the internal escape-mode probe is excluded. Fetch counts reflect server FETCH requests. [#908](https://github.com/cubrid-lab/pycubrid/pull/908) by @yeongseon.

### Security

- **Literal binding:** A negative numeric parameter right after a minus sign (`x-?` with `-5`) was sent as `x--5`, which CUBRID reads as a line comment, so the rest of the statement, including `WHERE`, was dropped and an `UPDATE`/`DELETE` could affect every row. Literal paths now send `x- -5`. Prepared paths were not affected. [#901](https://github.com/cubrid-lab/pycubrid/pull/901) by @yeongseon.

### Documentation

- **Developer guides:** Updated the repository architecture diagrams and the Python requirement in the German, Hindi and Russian READMEs. [#880](https://github.com/cubrid-lab/pycubrid/pull/880), [#870](https://github.com/cubrid-lab/pycubrid/pull/870), [#871](https://github.com/cubrid-lab/pycubrid/pull/871), [#873](https://github.com/cubrid-lab/pycubrid/pull/873) by @yeongseon.

### Tests

- **Timeouts and batch execution:** Tests cover slow reply streams, large and wide prepared batches, transport failures and independent connections. Live microbenchmarks now verify that operations actually affect rows. [#859](https://github.com/cubrid-lab/pycubrid/pull/859), [#858](https://github.com/cubrid-lab/pycubrid/pull/858), [#910](https://github.com/cubrid-lab/pycubrid/pull/910), [#916](https://github.com/cubrid-lab/pycubrid/pull/916), [#923](https://github.com/cubrid-lab/pycubrid/pull/923) by @yeongseon.

## [1.12.0] - 2026-10-12

Ordinary sync and async cursors can opt into prepared DML batches and identify exactly which rows failed. The default remains literal batch execution.

### Added

- **Prepared batches:** Use `executemany(..., prepared=True)` for INSERT, UPDATE, DELETE or MERGE. Rows are encoded before I/O; invalid rows fail before execution. The server can apply other rows after a row fails, and autocommit commits each success. Sync LOB parameters require autocommit off; async LOBs and unsupported statements raise `NotSupportedError`. [#848](https://github.com/cubrid-lab/pycubrid/pull/848) by @yeongseon.

- **Partial failures:** Inspect `batch_index`, `batch_errors` and `batch_rowcounts` on the raised exception for the affected rows. Failed rows have count −1; cursor `rowcount` remains −1 after partial failure. Available on sync and async literal and prepared DML batch paths. [#852](https://github.com/cubrid-lab/pycubrid/pull/852) by @yeongseon.

- **Prepared parameters:** Native binds accept BIGINT, NUMERIC up to 38 digits, DOUBLE, temporal values and binary data. Empty bytes are rejected because the broker would treat them as SQL NULL. Wrapper cursors now accept wider integer values; their other scalar restrictions remain. [#846](https://github.com/cubrid-lab/pycubrid/pull/846) by @yeongseon.

- **Static typing:** Context managers and iterators retain their subclass type through `typing.Self`, without changing runtime behavior. [a441d70](https://github.com/cubrid-lab/pycubrid/commit/a441d7092ab254b47aa4ae052d15238e669861de) by @Jah-yee and @yeongseon.

### Performance

- **Literal batches:** Sync and async cursors tokenize placeholders once per batch, reducing client-side rendering work while preserving generated SQL and failures. [#853](https://github.com/cubrid-lab/pycubrid/pull/853) by @yeongseon.

### Documentation

- **Chinese README:** Updated the minimum supported Python version. [#847](https://github.com/cubrid-lab/pycubrid/pull/847) by @Vieta100-omo.

### CI

- **Issue references:** Release notes and release PRs use references instead of accidental auto-closures, and PR checks reject foreign issue closures while respecting Markdown structure. [#834](https://github.com/cubrid-lab/pycubrid/pull/834), [#850](https://github.com/cubrid-lab/pycubrid/pull/850), [#851](https://github.com/cubrid-lab/pycubrid/pull/851) by @yeongseon.

## [1.11.0] - 2026-10-11

Python 3.15 standard GIL builds are supported, and the opt-in CUBRIDdb wrapper gains collection binding and batch execution. This release also fixes repeated-hour timestamp storage and improves redaction in contributor reports.

### Upgrade notes

- **Contributor installation:** Replace `pip install -e ".[dev]"` with `pip install -e . --group dev` (pip 25.1+) or `make install`. The former dev and mutation extras are now dependency groups. Mutation testing requires Python 3.12 or later. [#830](https://github.com/cubrid-lab/pycubrid/pull/830), [#814](https://github.com/cubrid-lab/pycubrid/pull/814) by @yeongseon.

### Added

- **Python:** Supports standard GIL builds of Python 3.11–3.15. Free-threaded builds are unsupported; binding a Decimal subclass requires the C `_decimal` module. The release matrix covers CUBRID 10.2, 11.0, 11.2 and 11.4. [#831](https://github.com/cubrid-lab/pycubrid/pull/831) by @yeongseon.

- **CUBRIDdb wrapper:** `execute(query, args, set_type)` accepts list, tuple, set and frozenset collection arguments. `executemany()` validates all parameter groups before executing and retains the last row count. A None element binds SQL NULL; BIT/VARBIT elements are unsupported. Argument errors now clear the old result, and a supplied `set_type` without a collection is ignored. [#813](https://github.com/cubrid-lab/pycubrid/pull/813) by @yeongseon.

### Fixed

- **Korean charset:** On Python 3.15, `charset="ksc5601"` again selects EUC-KR. Other aliases that Python resolves to CP949, such as `korean`, remain rejected. [#831](https://github.com/cubrid-lab/pycubrid/pull/831) by @yeongseon.

- **Time zones:** Sync and async bindings of `fold=1` keep the correct instant in the second occurrence of a repeated DST hour. When the region abbreviation cannot distinguish the occurrences, the bound value preserves the offset but loses the region name. [#820](https://github.com/cubrid-lab/pycubrid/pull/820) by @yeongseon.

### Security

- **Reproduction reports:** The contributor script redacts more malformed test URLs and stops echoing resolver errors. Before sharing a report, check for transformed passwords and JDBC-style URLs without an at-sign, which can escape redaction unless the exact password is also supplied through `CUBRID_TEST_PASSWORD`. [#776](https://github.com/cubrid-lab/pycubrid/pull/776), [#778](https://github.com/cubrid-lab/pycubrid/pull/778) by @yeongseon.

### Documentation

- **Performance:** The guide presents measured pycubrid results on CUBRID and the prepared batch evaluation. The default `executemany()` still uses literal batches. [#802](https://github.com/cubrid-lab/pycubrid/pull/802), [#838](https://github.com/cubrid-lab/pycubrid/pull/838), [#843](https://github.com/cubrid-lab/pycubrid/pull/843) by @yeongseon.

- **Python requirements:** Updated the LLM index and async TLS docstrings to reflect supported versions. [#804](https://github.com/cubrid-lab/pycubrid/pull/804) by @randomcodeross (first contribution 🎉) and [#824](https://github.com/cubrid-lab/pycubrid/pull/824) by @Vieta100-omo (first contribution 🎉), both co-authored by @yeongseon.

### CI

- **Release validation:** The cookbook verifies the built wheel before PyPI publication. Candidate checks run again on resumed builds, including lint, typing, public API and tooling tests. Offline tests cover the oldest and newest supported Python; documentation changes trigger a site build. [#835](https://github.com/cubrid-lab/pycubrid/pull/835), [#842](https://github.com/cubrid-lab/pycubrid/pull/842), [#817](https://github.com/cubrid-lab/pycubrid/pull/817), [#774](https://github.com/cubrid-lab/pycubrid/pull/774), [#788](https://github.com/cubrid-lab/pycubrid/pull/788) by @yeongseon.

## [1.10.0] - 2026-10-08

This release requires **Python 3.11 or later**. Python 3.10 applications remain on the 1.9.x line until their interpreter is upgraded; the release also removes a Python 3.10-only TLS workaround and updates async deadline, documentation and CI behavior.

### Upgrade notes

- **Python 3.11 or newer is required (#684).** Python 3.10 reached upstream end
  of life on 2026-10-01 and its retirement was announced in 1.9.0. On Python 3.10
  `pip` keeps installing 1.9.x, the last line that supports it; only the latest
  release line receives fixes, so 1.9.x gets no further releases. Upgrade Python,
  recreate your virtual environment and validate your application before upgrading. ([#708](https://github.com/cubrid-lab/pycubrid/pull/708)) ([5b3d9ec](https://github.com/cubrid-lab/pycubrid/commit/5b3d9ecfe8632c5194d1201e9540e4fdf8b8d98e)) by @yeongseon.

### Changed

- **The Python 3.10-only async TLS preflight probe is removed (#685)** —
  `AsyncConnection` no longer carries the blocking certificate-verification probe
  that ran before `loop.start_tls()` on Python 3.10 (#156). It already returned
  immediately on Python 3.11 and newer, so nothing changes there: the async TLS
  upgrade, its handshake bound and its error surface are the same. The private
  helpers `_maybe_probe_tls_verification`, `_probe_tls_verification_sync` and
  `_recv_exact_sync` are gone with their Python 3.10-only tests. Contributed by @yeongseon.
- **Async deadlines handle the built-in `TimeoutError` and keep
  `asyncio.wait_for()` (#687, #744)** — the async TCP connect, connect handshake
  and request deadlines catch the built-in `TimeoutError` (`asyncio.TimeoutError`
  is the same class since Python 3.11). They stay `asyncio.wait_for()` calls
  rather than `asyncio.timeout()` blocks while Python 3.11.0–3.11.2 are
  supported: there, a `timeout()` block entered by a task that was already
  cancelled (for example cleanup after a caught `CancelledError`) re-raises
  `CancelledError` instead of `TimeoutError` when it expires
  ([python/cpython#102780](https://github.com/python/cpython/issues/102780),
  fixed in 3.11.3), so a driver deadline would have surfaced as a cancellation
  instead of `OperationalError`. Behavior is the same as 1.9.x: a driver deadline
  raises `OperationalError` with the same messages, a transport-raised
  `TimeoutError` is still a socket failure that retires the session, a
  `TimeoutError` from a callback after a complete reply still propagates
  unchanged, and a new caller cancellation still raises `asyncio.CancelledError`
  after retiring the session. `None` means no deadline. Zero keeps its
  `wait_for()` meaning: the fresh, not-yet-started operation is cancelled before
  it runs, so `connect_timeout=0` fails before the TCP connect is attempted and
  `read_timeout=0` fails before any handshake bytes are sent, both with
  `OperationalError`. ([#754](https://github.com/cubrid-lab/pycubrid/pull/754)) ([1a44790](https://github.com/cubrid-lab/pycubrid/commit/1a44790cd5e3a6c37357fa42783ef86533106fab)) Contributed by @yeongseon.
- **Ruff and mypy target Python 3.11 (#688)** — `target-version = "py311"` and
  `python_version = "3.11"` in `pyproject.toml`, matching the minimum supported
  version. The rule selection is unchanged and no source needed a fix. Contributed by @yeongseon.

### Removed

- **Python 3.10 support (#684)** — `requires-python` is `>=3.11` and the 3.10
  classifier is gone. CI no longer tests 3.10: the oldest integration pair is
  Python 3.11 × CUBRID 10.2, the full matrix covers Python 3.11–3.14 and the TLS
  lanes run on 3.11 and 3.14. No driver behavior changes on Python 3.11 or newer. Contributed by @yeongseon.

### Documentation

- **License inventory check tolerates exact-pin bumps (#771 follow-up)** —
  `tests/test_third_party_licenses.py` now checks exact `==` dev pins for
  presence only, so a Dependabot bump such as `ruff==0.16.11` no longer fails
  the repository-tooling tests until `THIRD_PARTY_LICENSES.md` is regenerated;
  declared ranges (e.g. `mutmut>=3.8,<4`) are still enforced, and the reviewed
  docutils row must keep its "Needs review" category. Contributed by @yeongseon.
- **Reproducible third-party license inventory (#735)** — `THIRD_PARTY_LICENSES.md`
  is regenerated from fresh `.[dev]` and `.[mutation]` environments at a recorded
  commit, Python and OS by the new standard-library
  `scripts/generate_third_party_licenses.py`. MPL-2.0 packages (`certifi`,
  `hypothesis`, `pathspec`) are now classified separately from permissive
  licenses instead of under a blanket "no copyleft" statement, GPL-family
  metadata and any partly unrecognised license expression are flagged for review
  (docutils is resolved from its own `COPYING`),
  and the document separates what pycubrid uses from what it distributes. The
  Windows-only `tzdata` runtime dependency stays explicit.
  `tests/test_third_party_licenses.py` fails when a declared dependency is missing,
  a recorded version falls outside its declared range, or a row's category
  disagrees with the generator. No runtime change. ([#771](https://github.com/cubrid-lab/pycubrid/pull/771)) ([aacb5b5](https://github.com/cubrid-lab/pycubrid/commit/aacb5b588be7a15f4126a76a20f77334828fd5a4)) Contributed by @yeongseon.
- **The README and quickstart state Python 3.11 or later (#699)** — the
  requirement lines, the supported range (3.11–3.14) and the FAQ answer in
  `README.md` and `docs/README.ko.md`, and the prerequisites in
  `docs/quickstart.md` and `docs/ko/quickstart.md`. The Python 3.10 retirement
  notice in both READMEs now describes the requirement as in effect from 1.10.0. ([#739](https://github.com/cubrid-lab/pycubrid/pull/739)) ([27e35be](https://github.com/cubrid-lab/pycubrid/commit/27e35be9eee6518c1c673e51195fa25954dd5da4)) Contributed by @yeongseon.
- **Python 3.10 async TLS probe guidance is removed (#686)** — the preflight
  probe is gone (#685), so the README, `SECURITY.md`, the connection, protocol,
  development, example, API, PRD and support-matrix pages and their Korean
  counterparts no longer describe it or the Python 3.10 `start_tls()` hang it
  worked around. The troubleshooting section "Async TLS Handshake Hangs on
  Python 3.10" is deleted, with the links to it in the translated READMEs; the
  sync driver's Python 3.10 `wrap_socket()` reset note goes with it. ([#737](https://github.com/cubrid-lab/pycubrid/pull/737)) ([4df5db0](https://github.com/cubrid-lab/pycubrid/commit/4df5db0331c2072440d22b0b08ed20323ecaec93)) Contributed by @yeongseon.
- **In-page links work on the documentation site (#728)** — the site used the
  default heading slugifier, which drops non-ASCII characters, so Korean
  headings got ids such as `_2` and every Korean table of contents entry was
  dead; English links written for GitHub's slugs (`#tls--ssl`) missed as well
  (198 broken anchors). `mkdocs.yml` now uses the Unicode-aware slugifier from
  `pymdown-extensions`, the two anchors that were still wrong are fixed, and
  `validation.links.anchors: warn` makes the strict build fail on a new broken
  anchor. ([#729](https://github.com/cubrid-lab/pycubrid/pull/729)) ([c2a4f1d](https://github.com/cubrid-lab/pycubrid/commit/c2a4f1db875c65a3c497daf6427711d643401dec)) Contributed by @yeongseon.
- **Korean pages reviewed against the English wording (#726)** — the structure
  check cannot see a missing or outdated sentence. A sentence-level review of
  seven Korean guides corrected 72 passages: `API_REFERENCE` (21, including the
  missing `Lob.read()` paragraph on repeated `LOB_READ` round-trips),
  `UPSTREAM_COMPATIBILITY` (20), `DEVELOPMENT` (13, including the async TLS
  matrix tests), `PROTOCOL` (8), `PARAMETER_BINDING` (6, replacing an outdated
  description of escape-mode negotiation), `TROUBLESHOOTING` (4) and
  `CONNECTION` (2). The translations of `PRD` and `PREPARED_BINDING_DESIGN`
  added in this release were reviewed the same way (1 and 15 corrections,
  mostly literal renderings that read ambiguously). The banner on every Korean
  page now says CI checks the structure. English is unchanged. ([#727](https://github.com/cubrid-lab/pycubrid/pull/727)) ([ed6e7d9](https://github.com/cubrid-lab/pycubrid/commit/ed6e7d934e2931ebd286761e5b9a69e327ce9db9)) Contributed by @yeongseon.
- **PRD no longer quotes figures that every release makes false (#724)** —
  `docs/PRD.md` said version 1.8.0, "770 offline tests / 811 total", "97.29%
  coverage", "10 modules", "6 guide files" and "release workflow on tag". The
  version, test and coverage figures now link to PyPI, the test tree and
  Codecov, the per-file test counts are dropped, and the release row describes
  the release-PR flow. The documentation home page states SQLAlchemy 2.0–2.1 for
  sqlalchemy-cubrid, as that project does. English and Korean. ([#725](https://github.com/cubrid-lab/pycubrid/pull/725)) ([8a3304b](https://github.com/cubrid-lab/pycubrid/commit/8a3304bc7acebeb4368e24d3275940e6ef3839ed)) Contributed by @yeongseon.
- **PRD and the typed CAS binding design are available in Korean (#715)** —
  `docs/ko/PRD.md` and `docs/ko/PREPARED_BINDING_DESIGN.md` are added, both PRD
  pages join the site navigation, and the Korean home page and CI policy carry
  the same translation header as the other Korean pages. With these, every
  document under `docs/` has a Korean counterpart and the structure check has no
  exception left. ([#722](https://github.com/cubrid-lab/pycubrid/pull/722)) ([328720d](https://github.com/cubrid-lab/pycubrid/commit/328720d4044d53db8288f95f74f8f9e5894b6a36)) Contributed by @yeongseon.
- **Korean documentation home page and one Korean navigation section (#714)** —
  `docs/ko/index.md` is the Korean landing page, linked from the English home
  page and back. The Korean guides were spread over three navigation groups;
  they are now one "한국어" section with the same grouping as the English
  navigation, and every Korean page is reachable from it. ([#720](https://github.com/cubrid-lab/pycubrid/pull/720)) ([73e4ea7](https://github.com/cubrid-lab/pycubrid/commit/73e4ea756a1efda3d09e43e22b6ff13aa585174a)) Contributed by @yeongseon.
- **Korean support matrix and CI policy match the English documents (#713)** —
  `docs/ko/SUPPORT_MATRIX.md` gains the CI matrix table, the "Server Behavior
  Differences Between CUBRID Versions" table and the unknown-option row, and
  loses a Korean-only closing section; `docs/ko/CI_POLICY.md` is a full
  translation instead of a summary. Both CI policy pages are in the site
  navigation. The full-integration count in the support matrix is corrected to
  16 (four Python versions × four CUBRID versions) in both languages. ([#719](https://github.com/cubrid-lab/pycubrid/pull/719)) ([66e2c5e](https://github.com/cubrid-lab/pycubrid/commit/66e2c5e346c3f270bff3cfc0c0b2797648bccc2a)) Contributed by @yeongseon.
- **Korean connection, development and troubleshooting guides are in sync again
  (#712)** — four sections existed only in English: unknown connection options
  (`docs/ko/CONNECTION.md`), "Connection Option Has No Effect"
  (`docs/ko/TROUBLESHOOTING.md`), and the backslash-escape-mode pin and mutation
  testing (`docs/ko/DEVELOPMENT.md`). They are translated; the English text is
  unchanged. ([#718](https://github.com/cubrid-lab/pycubrid/pull/718)) ([16a0665](https://github.com/cubrid-lab/pycubrid/commit/16a06659597ea9a93b899291a480d0a2e1050d8b)) Contributed by @yeongseon.
- **`get_error_description()` is documented, and the Korean API reference is
  complete again (#711)** — `docs/API_REFERENCE.md` covered every public name
  except `pycubrid.get_error_description`; it now has its own section in English
  and Korean. The Korean reference also gains the sections it was missing:
  unknown connection options, `UnknownConnectionOptionWarning`, the native
  prepared example and the wrapper cursor's `next()` alias (also added to the
  English text). No behavior change. ([#717](https://github.com/cubrid-lab/pycubrid/pull/717)) ([221339e](https://github.com/cubrid-lab/pycubrid/commit/221339eec34912ec0a0adec665673a25541fccdf)) Contributed by @yeongseon.

**Additional commit references (generated at release time):**

* **agents:** align contributor ownership and good-first-issue guardrails ([#752](https://github.com/cubrid-lab/pycubrid/issues/752)) ([fb3da8c](https://github.com/cubrid-lab/pycubrid/commit/fb3da8c94b86cf1ad576989f84c6ba465b9e0894)), closes [#743](https://github.com/cubrid-lab/pycubrid/issues/743) by @yeongseon.
* **ci:** correct what enable-cache auto does on the release path ([#764](https://github.com/cubrid-lab/pycubrid/issues/764)) ([e0e475b](https://github.com/cubrid-lab/pycubrid/commit/e0e475b62741f22a3d6deeed56c7e8ba1cbf3007)), closes [#759](https://github.com/cubrid-lab/pycubrid/issues/759) by @yeongseon.

### Tests

- **CI fails when a Korean document drifts from its English source (#716)** —
  `scripts/check_docs_translation.py` compares every `docs/<name>.md` with
  `docs/ko/<name>.md` and fails on a missing Korean file or a different number
  of headings (levels 2-4), fenced code blocks or table rows; the lint job runs
  it on every event. Until now only README drift was checked, and six guides
  had drifted unnoticed. Documents that are deliberately English-only are
  listed in the script with a reason. The check compares structure, not wording. Contributed by @yeongseon.
- **The official-driver differential lane runs on Python 3.11 (#683)** — the
  pinned CUBRIDdb oracle (cubrid-python `e75ec36`, CCI `7d1eb8f`) was built and
  compared on Python 3.10 only. The `official-differential` job in `ci.yml` and
  `integration-full.yml`, the claims fixture and the generated compatibility
  summaries now use Python 3.11, so the lane no longer depends on the
  interpreter that 1.10.0 retires. Claims, source pins and the required servers
  (10.2 and 11.4) are unchanged; earlier evidence recorded on Python 3.10.12
  stays in `docs/UPSTREAM_COMPATIBILITY.md` as history. Contributed by @yeongseon.

## [1.9.0] - 2026-10-04

This release adds connection character sets, typed collection parameters and opt-in synchronous compatibility APIs. It also changes error handling and hardens SQL parameter rendering.

### Upgrade notes

- **Compatibility guarantees:** Under the [policy at v1.9.0](https://github.com/cubrid-lab/pycubrid/blob/v1.9.0/RELEASE_POLICY.md), compatibility names introduced from 1.9.0 may change or be removed in a later announced MINOR. At publication, names already present in v1.8.0 were kept stable for 1.x; v1.17.0 later withdrew that guarantee for all `pycubrid.compat` names (see its Upgrade notes). Ordinary `pycubrid` and `pycubrid.aio` keep the 1.x guarantee. By @yeongseon.

- **Python 3.10:** The 1.8.x and 1.9.x lines still support it. The next minor was planned to require Python 3.11 or later. Upgrade Python and recreate the virtual environment before moving off 1.9.x. [ba58b80](https://github.com/cubrid-lab/pycubrid/commit/ba58b80f5cc7af26f664f06a4b5c5e78bade827b) by @yeongseon.

- **Foreign keys:** Deleting or updating a referenced parent row (−924), or truncating its table (−1284), raises `IntegrityError` with SQLSTATE `23000`. [95a34e6](https://github.com/cubrid-lab/pycubrid/commit/95a34e6fcb6dcca27ed10a11e24aadb18cb34c2d) by @yeongseon.

- **Result decoding:** Complete ordinary sync/async replies with undecodable character data, zero dates, unresolved time zones or invalid JSON with the default deserializer raise `DataError` and keep the session usable. User deserializer exceptions retain their type. A damaged reply or a native prepared response that fails decoding still closes the session with `OperationalError`. [#532](https://github.com/cubrid-lab/pycubrid/pull/532), [#571](https://github.com/cubrid-lab/pycubrid/pull/571), [#596](https://github.com/cubrid-lab/pycubrid/pull/596) by @yeongseon.

- **Stricter arguments:** `fetchmany(size)` on ordinary cursors requires a plain `int` or `None`; negative, NaN and infinite connect/read timeouts are rejected; sync `Lob.read()`/`Lob.write()` require plain-integer offsets and lengths; and `DBAPIType` no longer compares equal to `bool` values. See Fixed.

- **Result and parameter values:** CALL, `callproc()`, EVALUATE and NULL-typed columns return decoded values instead of raw `bytes`. `Decimal` parameters are sent in fixed-point notation, so values such as `Decimal("1E-7")` stay NUMERIC instead of coming back as `float`. A failed `execute()` no longer leaves the previous result on the cursor.

- **Sync TLS:** Without `read_timeout`, a stalled handshake now fails after 10 seconds with `OperationalError`; set a larger `read_timeout` (for example `30.0`) to allow longer. [#586](https://github.com/cubrid-lab/pycubrid/pull/586) by @yeongseon.

- **Time zones:** An unresolvable region now raises `DataError` instead of returning a naive `datetime`. pycubrid depends on `tzdata` on Windows; install it in other minimal environments that lack a time zone database.

### Added

- **Character sets:** Ordinary sync/async and compatibility connections accept `charset` (default UTF-8), including CUBRID UTF-8, EUC-KR and ISO-8859-1 names. Match the database charset because the broker does no conversion. Invalid codecs or credentials fail before socket I/O; unencodable SQL/parameters fail before sending. Fetched JSON stays UTF-8. [#510](https://github.com/cubrid-lab/pycubrid/pull/510) by @yeongseon.

- **Collection parameters:** Bind `Set`, `Multiset` and `Sequence` with ordinary sync/async `execute()` and `executemany()`. Plain containers and nested collections remain unsupported. MULTISET retains duplicates, and SEQUENCE retains order. [#568](https://github.com/cubrid-lab/pycubrid/pull/568) by @yeongseon.

- **Sync native LOBs and collections:** Fetch/bind LOB handles, read or append at byte positions, import/export files in chunks and bind typed sets. LOB transfer depends on handle provenance and session ownership. BIT/VARBIT collection binding is unsupported; native MULTISET binds as SEQUENCE on CUBRID 10.2/11.4. [#616](https://github.com/cubrid-lab/pycubrid/pull/616), [bebef4d](https://github.com/cubrid-lab/pycubrid/commit/bebef4d3b9abdc65feef62d770d014e8ececff4c), [#653](https://github.com/cubrid-lab/pycubrid/pull/653), [#607](https://github.com/cubrid-lab/pycubrid/pull/607) by @yeongseon.

- **Sync native cursors and settings:** Seek rows and inspect cached extended column metadata. For cross-page seeks, disable autocommit before preparing the query. Assigning cached connection attributes sends nothing; use the mode setters to change the effective transaction settings. Version and ping utilities stay on the same physical session. [ff8eee7](https://github.com/cubrid-lab/pycubrid/commit/ff8eee7fd4c8c403b48000747293bf55af3bb3c3), [#642](https://github.com/cubrid-lab/pycubrid/pull/642), [7a22678](https://github.com/cubrid-lab/pycubrid/commit/7a226783103136fa518f5a479622799b2bea8b4d), [#667](https://github.com/cubrid-lab/pycubrid/pull/667) by @yeongseon.

- **CUBRIDdb-style wrapper:** Use tuple or exact-name dictionary cursors and explicit transaction delegates. The parameter bridge accepts INT32, string and NULL. It does not implement mapping, LOB or collection arguments, a non-None `set_type`, or `executemany()`. [2215d0a](https://github.com/cubrid-lab/pycubrid/commit/2215d0a739252a25e93a399a9e3fc84a96501f48), [#664](https://github.com/cubrid-lab/pycubrid/pull/664) by @yeongseon.

### Fixed

- **Cursor validation:** An explicit `fetchmany(size)` must be a plain integer or `None`. Zero and negative integers still return an empty list. Malformed qualified `callproc()` names fail before SQL runs. [#679](https://github.com/cubrid-lab/pycubrid/pull/679) by @yeongseon and [#515](https://github.com/cubrid-lab/pycubrid/pull/515) by @yotam1001 (first contribution 🎉).

- **Failed execution:** Once the old handle closes, a failed `execute()` clears the previous description, row count and rows. A failure closing the old handle retains the buffered result. [#531](https://github.com/cubrid-lab/pycubrid/pull/531) by @ryanduguid (first contribution 🎉).

- **Argument types:** DB-API type objects no longer equate booleans with integer type codes. Sync LOB offsets and lengths require plain integers, including for empty writes; invalid types raise `InterfaceError`. [#479](https://github.com/cubrid-lab/pycubrid/pull/479) by @Mr-Neutr0n (first contribution 🎉) and [dad392e](https://github.com/cubrid-lab/pycubrid/commit/dad392e8396ae82c7db962671c1c714b3dfe2dd5) by @HarshRajSinghania, @heyadhithya and @yeongseon.

- **Timeouts and TLS:** Negative, NaN and infinite connect/read timeouts fail before a socket opens. A stalled sync TLS handshake defaults to ten seconds without `read_timeout`; later ordinary reads remain unbounded. Async failed TLS upgrades clean up without hanging; Python 3.10 async preflight uses one deadline. [#646](https://github.com/cubrid-lab/pycubrid/pull/646) by @yeongseon with @blackmore-technology-group, [#586](https://github.com/cubrid-lab/pycubrid/pull/586) and [#534](https://github.com/cubrid-lab/pycubrid/pull/534) by @yeongseon.

- **Returned values:** CALL, `callproc()`, EVALUATE and NULL-typed columns return decoded values. NULL-only collections decode correctly. On a failed FETCH page, a later fetch can recover buffered rows before the cursor repeats the error. [#549](https://github.com/cubrid-lab/pycubrid/pull/549), [c588055](https://github.com/cubrid-lab/pycubrid/commit/c588055f9bbe31ae6872430bd75aede26060cbec), [#536](https://github.com/cubrid-lab/pycubrid/pull/536) by @yeongseon.

- **Bound values:** Decimals use plain fixed-point notation to preserve NUMERIC results. Years below 1000 use four digits; time-zone conversion honors DST folds. Invalid time-zone callbacks raise `ProgrammingError`. [a7a3563](https://github.com/cubrid-lab/pycubrid/commit/a7a3563e4ee2fecc06c9208ecbe42392f575749f), [180dd56](https://github.com/cubrid-lab/pycubrid/commit/180dd56b1b48c9fb6649285b109d8d7dbfaa752b), [4fcd9c8](https://github.com/cubrid-lab/pycubrid/commit/4fcd9c82be27e56fcdf1ab8d992c56d1d8b0c994) by @yeongseon.

- **LOB writes:** `Lob.write()` now updates the size in the packed handle, so binding a written handle stores its full length. ([35d4e2c](https://github.com/cubrid-lab/pycubrid/commit/35d4e2cbedbea85bbdac0d76d047572e5cffb6ff)) by @yeongseon.

- **Session integrity:** Truncated or structurally damaged broker replies retire the connection even if an earlier data error was detected. Autocommit changes are applied to a single physical session; transport loss retires cursor handles without replay. Deferred releases cannot close another cursor's recycled handle. [#533](https://github.com/cubrid-lab/pycubrid/pull/533), [#552](https://github.com/cubrid-lab/pycubrid/pull/552), [#588](https://github.com/cubrid-lab/pycubrid/pull/588), [#598](https://github.com/cubrid-lab/pycubrid/pull/598) by @yeongseon.

### Security

- **SQL parameters:** The sync/async literal renderer uses base values for numeric, string, binary and date/time subclasses, validates timezone keys and rejects unsupported types. This prevents overridden formatting or escaping methods from injecting SQL. [#527](https://github.com/cubrid-lab/pycubrid/pull/527), [#529](https://github.com/cubrid-lab/pycubrid/pull/529) by @yeongseon.

### Performance

- **Fetching and handles:** Faster FETCH parsing avoids unnecessary collection conversions. Abandoned autocommit cursors release server handles; explicit cursor close remains deterministic. [#602](https://github.com/cubrid-lab/pycubrid/pull/602), [fe222fb](https://github.com/cubrid-lab/pycubrid/commit/fe222fb51ebb6fccf69f4d88941a1ecff9d82479) by @yeongseon.

### Documentation

- **Usage and support:** Updated runnable examples, English and Korean guidance, session-loss contracts and TLS maintenance guidance. [#676](https://github.com/cubrid-lab/pycubrid/pull/676), [#677](https://github.com/cubrid-lab/pycubrid/pull/677) by @yeongseon and [ac63fd3](https://github.com/cubrid-lab/pycubrid/commit/ac63fd38fc946b6ad3cfab91333784cafc76a45f) by @yeongseon with @chenzeyan54-commits.

### CI

- **Release and integration checks:** Reviewed release PRs and artifact hash checks support publication recovery. Integration cleanup preserves Docker volumes, and startup waits for database readiness. [3c57bb9](https://github.com/cubrid-lab/pycubrid/commit/3c57bb9ffab347f5c57e27d080d4a9b205c64083) by @yeongseon with @chenzeyan54-commits, [f3b2e69](https://github.com/cubrid-lab/pycubrid/commit/f3b2e6983e62ae3d5d72149188d3357de96e5445) by @yeongseon with @HarshRajSinghania, and [#461](https://github.com/cubrid-lab/pycubrid/pull/461) by @nightcityblade (first contribution 🎉).

### Tests

- **Driver coverage:** Sync/async replay, protocol fuzzing and official-driver differential tests cover session behavior and reply framing. Nightly mutation testing runs again; a fatal differential statement is isolated to its test. [#541](https://github.com/cubrid-lab/pycubrid/pull/541) by @yeongseon and [#618](https://github.com/cubrid-lab/pycubrid/pull/618) by @paikend.

## [1.8.0] - 2026-09-29

This release improves transaction/session behavior, result safety and the opt-in official-driver compatibility surface. **Review the upgrade notes before deploying:** exception types, nullable metadata, collection decoding, unfinished SELECT behavior and session time-zone retention may change application-visible results; reconnect does not replay SQL or guarantee session state preservation.

### Upgrade notes

Behavior changes you may notice (details in the entries below):
- Native NOT NULL (`-631`) and invalid foreign-key (`-922`) violations now raise
  `IntegrityError` (SQLSTATE `23000`, still a `DatabaseError` subclass) instead
  of a generic `DatabaseError`. (#390)
- Fetching from an unfinished SELECT result after `commit()`/`rollback()`
  invalidated its handle now raises `InterfaceError` instead of silently
  returning a partial result as if exhausted. Already received rows remain
  readable; no replay or holdable-result guarantee is added. (#395)
- `cursor.description` `null_ok` was inverted and is now correct: `True` for
  nullable columns, `False` for NOT NULL/primary-key columns. (#431)
- SET/MULTISET/SEQUENCE columns report their collection type codes and decode
  as collections with `decode_collections=True` (raw bytes when disabled). (#430)
- Normal `commit()`, `rollback()` and autocommit requests keep the same CAS
  session, so isolation level and session variables survive transaction
  boundaries. (#468, #472)
- A session time zone set with `SET TIME ZONE` now also survives
  `commit()`/`rollback()`. On 1.7.x a transaction boundary could transparently
  reconnect and silently fall back to the server default zone, so
  `DATETIMELTZ`/`TIMESTAMPLTZ` values read after a commit came back in that
  zone (often `+00:00`). On 1.8.0 they come back in the session zone you set:
  the same instant with a different UTC offset. Compare instants rather than
  offsets or wall-clock fields if your code or expected output relied on the
  old offset. If the CAS itself closes the socket, the zone is lost like other
  SQL session state (see the next note). (#468, #472)
- If the CAS closed the socket after a transaction boundary (CAS restart,
  CHANGE CLIENT, `cubrid broker reset`), the driver probes with `CHECK_CAS`
  and reconnects once before the next request. Driver-owned settings (escape
  mode unless pinned, explicit autocommit) are restored; session state set with
  SQL (isolation, session variables) is not, so re-apply it. SQL bound for a
  replaced session is never sent to the new one; a retryable `OperationalError`
  is raised instead. Requests after a boundary cost one extra round trip. (#485)
- `commit()`/`rollback()` now close server handles held by unclosed cursors. In
  autocommit mode there is no such boundary: close cursors yourself, or their
  handles stay open until commit/rollback/close. (#485)
- `get_last_insert_id()` returns `None` instead of `""` when no identity is
  available; replace `value == ""` with `value is None` and check for `None`
  before `int(value)`. (#381)
- Unknown connection keyword arguments now emit
  `pycubrid.UnknownConnectionOptionWarning` (still ignored otherwise). Use
  `warnings.simplefilter("error", pycubrid.UnknownConnectionOptionWarning)` to
  reject them; `"ignore"` silences them. (#377)

New opt-in compatibility factories, a prepared scalar cursor and schema-info
methods are additive; ordinary 1.x connect/cursor behavior is unchanged (see
Added).

### Added

- **Official-driver compatibility factories (#465)** — explicit
  `pycubrid.compat.native` and `pycubrid.compat.cubriddb` namespaces validate
  CUBRID/UTF-8 DSNs, preserve the source's public/empty credential defaults and
  start one owned pure-Python sync connection with autocommit enabled. Wrapper
  aliases and close are available; cursor execution (`compat.cubriddb` has none),
  prepared binding, sharing, configurable charset and HA are not. Not full
  official-driver/DB-API parity. Ordinary 1.x defaults and async behavior are
  unchanged. MINOR/additive public surface, protected by the API baseline.
  Contributed by @yeongseon.

- **`compat.native` prepared scalar cursor (#439)** — a sync cursor where one
  physical-session-owned FC2 handle supports repeated typed FC3 execution of
  INT32, UTF-8 CHAR and SQL NULL, tuple-only row fetch, current-generation FC6
  close, and connection commit/rollback result hooks. Pooling-off/unknown
  sessions fail before FC2. HOLDABLE SELECT results continue across commit and
  invalidate across rollback; ordinary sync/async FC41 execution is unchanged and
  there is no async preparation. Live scalar, DML and 130-row multi-FETCH gates
  pass on CUBRID 10.2, 11.0, 11.2 and 11.4. Pinned official-native comparisons
  on 10.2/11.4 match the selected non-NULL scalar/DML results; native
  `bind_param(None)` crashes and is a documented safety deviation, not a NULL
  parity pass. This is an additive MINOR subset, not full native/DB-API parity,
  public async preparation, effective settings, or a release. Supporting work
  that shipped alongside it and changes nothing for ordinary use: FC2/FC3
  scalar packet serialization and refreshed-column-metadata parsing, with error
  records failing closed (#475), and fencing prepared FC3/FC6 requests to their
  owning physical CAS generation, so a stale handle is rejected before send even
  if a replacement server reuses its number and an uncertain post-send failure
  retires the session without replay (#478); the declared `threadsafety=1`
  contract is unchanged. Contributed by @yeongseon.

- **Owned schema rows (#456, #457)** — sync/async eager
  `Connection.fetch_schema_info(packet)` and idempotent `close_schema_info(packet)`
  (corrected FC9 requests/condensed metadata). Existing getter positional
  arguments and raw packet fields remain; keyword-only `arg2=None` adds the
  second filter. Immutable original-session ownership prevents forged/retired
  handle RPCs. Handles are closed at explicit transaction boundaries, at
  auto-committing cursor statements/batches and at version lookup with
  connection autocommit enabled; connection teardown and I/O failures retire
  them. Schema FETCH/CLOSE never reconnect, replay, implicitly commit or return
  partial rows as success. Live coverage on CUBRID 10.2 and 11.4 spans
  CLASS/VCLASS/ATTRIBUTE/CONSTRAINT/PRIMARY_KEY/IMPORTED_KEYS/EXPORTED_KEYS with
  real multi-FETCH/close evidence in both sync and async modes, not all schema
  codes or native parity. Schema examples now consume/close results and supply
  ATTRIBUTE's second filter; row-order, qualifier and index-family boundaries are
  documented. MINOR/additive surface; API baseline regenerated. Contributed by
  @yeongseon.

- **Unknown connection options are now surfaced instead of silently ignored (#377)** — `Connection.__init__`/`AsyncConnection.__init__` read a fixed set of options out of `**kwargs` and discarded everything else, so a typo such as `read_timout=30` or `connectTimeout=5` was accepted, had no effect, and gave no signal. Any keyword outside the supported set now emits `pycubrid.UnknownConnectionOptionWarning` (a `UserWarning` subclass, **not** part of the PEP 249 exception hierarchy) naming the option, suggesting the closest supported spelling when there is one, and listing the supported set. Known options behave exactly as before, and the warning is emitted before any socket work, so it is reported even when the connection then fails. It covers `pycubrid.connect()`, `pycubrid.aio.connect()` and direct `Connection(...)`/`AsyncConnection(...)` construction, and points at the caller's own line. Contributed by @Parth-Vasave (first contribution 🎉).

  A warning rather than a hard `TypeError` is deliberate: wrapper layers (connection pools, ORM dialects such as `sqlalchemy-cubrid`) legitimately forward extra keywords, so rejecting them would be a breaking change under `RELEASE_POLICY.md` §3 and cannot land on the 1.x line. Additive surface change (`api-baseline.json` regenerated).

### Fixed

- **Sessions survive transaction boundaries, and a CAS that closes the socket is recovered (#468, #485)** — `CAS_INFO[0]=0` is now treated as OUT_TRAN, not a released CAS session, so normal commit, rollback and autocommit requests keep the physical connection and session state. The CAS can still close the socket right after an OUT_TRAN reply (CAS memory restart at `APPL_SERVER_MAX_SIZE`, `cubrid broker reset`, CHANGE CLIENT with more clients than CAS processes), which used to fail the next request with `OperationalError: connection lost during receive`. Sync and async connections now send one `CHECK_CAS` before a request that follows an OUT_TRAN reply, like JDBC `checkReconnect`; only a failed probe replaces the session, once per request and before that request is first sent. No SQL is replayed, and requests tied to the lost session are not sent to the new one: a CLOSE_REQ is skipped; FETCH, last-insert-id, LOB read/write and native prepared requests fail; a `lastrowid` lost after an autocommit INSERT is `None` and logged at WARNING; cursors probe before rendering parameters, so SQL rendered for a replaced session is rejected with the retryable `OperationalError`; async FETCH/CLOSE_REQ whose handle another task's boundary released are no longer sent. Layers that set session state with SQL must keep re-applying it on a new session (sqlalchemy-cubrid#527). A failed replacement raises `OperationalError` and leaves the connection disconnected for `ping(reconnect=True)`; `ping(reconnect=False)` still reports failure without reconnecting, and `ping(reconnect=True)` also recovers from a disconnected socket or a failed `CHECK_CAS`. Commit and rollback now close the server handles of unclosed cursors, so handles no longer accumulate until the CAS exceeds its memory limit. This supersedes the earlier statement that only an explicit `ping(reconnect=True)` may recover. Contributed by @yeongseon.

- Re-probe automatically detected `no_backslash_escapes` on each new physical
  session, including explicit ping recovery (#471). Explicit `True`/`False`
  remains pinned; healthy same-session ping does not probe. Probe failure
  retires the replacement and returns `False` from ping, while direct connect
  raises. Async parameterized SQL bound against an older session generation is
  rejected before send, not silently rebound or replayed. PATCH correction;
  no dynamic `SET` or heterogeneous-failover guarantee. This supersedes the
  historical #264 note that recovery never re-probes. Contributed by @yeongseon.

- Async schema FETCH now discards the session without sending CLOSE when
  `KeyboardInterrupt` or `SystemExit` interrupts a pending reply; the original
  interruption is preserved. Ordinary FETCH errors retain their cleanup behavior. Contributed by @yeongseon.

- Unfinished SELECT results invalidated by commit/rollback no longer silently look exhausted: sync and async fetch methods raise `InterfaceError` when another broker FETCH is required without a valid handle. Fully buffered/exhausted results retain normal EOF, and the reconnect-specific `OperationalError` stays distinct. (#395) by @yeongseon.

- Native NOT NULL (`-631`) and invalid foreign-key (`-922`) errors raise `IntegrityError` by error code, independent of message language. Single-statement and batch paths preserve the native value in `code` and `errno`; the shared batch error helper no longer drops errno. (#390) by @yeongseon.

- Native syntax (`-493`), semantic (`-494`) and communication (`-671`) errors now carry their verified meanings: generic `ProgrammingError` / `42000` for parser errors, `OperationalError` / `08S01` for communication. Batch dispatch reuses known-code SQLSTATE lookup rather than discarding it in favor of a class default; unknown-code defaults are unchanged. Missing-table inference from `-493` alone is unsupported. (#391) by @yeongseon.

- `cursor.description` reports `null_ok=True` for nullable columns and `False` for NOT NULL/primary-key columns; the CAS byte is an `is_non_null` flag that was previously interpreted backwards. Size fields and collection codes are preserved. (#431, #398, #408) by @yeongseon.

- Collection column metadata retains CAS collection-kind flags instead of treating the element type as the column type. SET/MULTISET/SEQUENCE, including empty collections with a NULL element-type header, return their documented containers with `decode_collections=True`, or raw bytes when disabled, in both sync and async queries, for initial and subsequent fetches. (#403, #410) by @yeongseon.

- **`Connection.get_last_insert_id()` / `AsyncConnection.get_last_insert_id()` no longer return an ambiguous empty string after `commit()` (#381)** — the broker identity captured after INSERT is cached so it survives commit/rollback and SELECT. Successful values remain strings; unavailable identities return `None`. A new INSERT attempt, nonempty batch, or physical connection change clears the cache; failed, empty, or malformed identity retrieval leaves it unavailable. The broker can report an earlier identity after a non-auto-increment INSERT, so an ID does not prove the current statement generated it or that a row exists after rollback. `cursor.lastrowid` remains `int | None`. This is a documented bug correction, not an annotation-only change. Contributed by @srijavuppala (first contribution 🎉).

- Empty `bytes` LOB writes return `0` without a broker request after existing object, offset, connection and wire argument checks. BLOB/CLOB data and handles stay unchanged; nonempty ACK checks and existing bool/other-data paths are preserved. No new strict type policy or async LOB feature is introduced. (#394) by @yeongseon.

- **Empty `executemany()` clears previous results (#376)** — sync and async cursors
  release the previous query handle and reset result state to `description=None`,
  `rowcount=0`, and `lastrowid=None`. No SQL is executed; immediate query-close
  failures propagate without discarding the handle. With deferred close (#488),
  an eligible previous handle is queued without a request and an empty call
  does not flush the queue; FC20 batches likewise do not carry queued IDs (#585) by @HarshRajSinghania (first contribution 🎉).

- Failed batch execution no longer exposes stale cursor result state (#375): sync and async executemany_batch clear prior result metadata, row counts, and last-insert IDs before the batch request, including per-statement, transport, and response-parse failure paths. If closing the previous query handle fails, no batch is sent and the handle remains tracked. Contributed by @tayfuryldz.

- **Batch execution closes an existing query handle (#374)** — `executemany_batch()` now releases an active server-side query handle before sending a batch request, matching `execute()` and preventing the prior result-set handle from leaking. Sync and async cursors keep the same behavior. Contributed by @tayfuryldz (first contribution 🎉).

- **`Cursor.arraysize` now rejects non-integer values in sync and async cursors (#370).** Floats, booleans, and other non-integers raise `ProgrammingError` without changing the previous value; positive integers remain valid. Contributed by @MugdhoAI (first contribution 🎉).

- Format very large integer parameters as decimal strings without converting them to floats, avoiding `OverflowError`. Float NaN/infinity rejection and boolean formatting are unchanged. (#368) by @varshith84 (first contribution 🎉).

### Documentation

- **Official-driver compatibility design (#438, #418)** — a conservative additive design with separate wrapper/native namespaces, unchanged ordinary 1.x/SQLAlchemy contracts, classified safe deviations and focused migration/acceptance boundaries. It preceded the construction-only #465 slice and does not authorize a 2.0/default or release migration. A bounded typed-CAS prepared binding design for the sync scalar slice (#439) adds exact FC2/FC3/FC6 framing, session-owned handle/result states, explicit pooling-on evidence limits and failing-first test IDs. This is design evidence, not a shipped prepared API, ordinary 1.x behavior change, or full native-parity claim. Contributed by @yeongseon.

- **Official-driver inventories (#436, #437, #455)** — a source-referenced public API inventory and compatibility guide (#436), and a pinned declaration inventory with reviewed assertion subcases in a scenario ledger that keeps unknown/duplicate candidates and execution evidence separate (#437). Private FC9 request/condensed-column groundwork (#455) preceded the getter activation and owned row consumption in #456; its wire fixtures alone were not live-getter or native-parity certification. Catalog consistency checks do not certify functional parity. Contributed by @yeongseon.

- Added a README "First contribution" guide (with Korean translation) pointing newcomers to the right sibling repo for their first PR, documented the `good first issue` → `status: in progress` label lifecycle in AGENTS.md, and clarified contributor and maintainer review/label/translation responsibilities. Contributed by @yeongseon.

- Acknowledge CUBRID/cubrid-python's reference test scenarios in the README, NOTICE and third-party provenance notes, with source links and explicit licensing-verification limits. Contributed by @yeongseon.

### CI

- Development quality checks synchronize Ruff/Mypy hook revisions with the exact dev pins, reject installed-tool/configuration drift, and lint/format maintained scripts and demos through shared local/CI Make targets; the Mypy hook now checks the package. (#416) by @yeongseon.

- Full integration validation selects current pytest markers instead of filename globs, so the normal, TLS and nightly slow lanes cover the declared integration inventory, including concurrency stress; unknown skips and missing workflow paths fail the lane audit, and TLS provisioning runs broker commands as the service owner. (#397) by @yeongseon.

- Integration CI uses the shared CUBRID readiness probe with host/port connection fields and fails before running tests when all retries are exhausted. (#411) by @yeongseon.

- Docs exceptions in pull requests are validated with executable event-JSON checks, and the two verified shared workflow callers are pinned. CI code/security/release gates and security support policy are unchanged. Contributed by @yeongseon.

## [1.7.1] - 2026-09-18

This maintenance release fixes silent truncation when reading large LOB values and expands the documentation with Korean pages and a reorganized site. Callers using `Lob.read(n)` now receive the requested bytes up to end-of-LOB rather than a silently short first broker packet.

### Fixed

- **`Lob.read(n)` no longer silently truncates large reads (#362)** — the CUBRID broker caps each `LOB_READ` response at a fixed size (~81908 bytes), so a single request returned a short buffer for any LOB larger than that, with no error (silent partial-read data loss). `Lob.read` now loops, advancing the offset by the bytes the broker actually returned, until the full requested length is collected or the broker signals end-of-LOB. As a side benefit, `read(0)` now short-circuits with no server round-trip (previously it triggered a server-side transaction abort) by @yeongseon.

### Documentation

- **Demo GIF embedded in README** — auto-generated terminal demo showing pip install → connect → query → zero dependencies. Rendered from `demos/pycubrid-demo.json` via `demos/render_gif.py`. Contributed by @yeongseon.
- **Korean translations of 13 documentation pages (#317, #318)** — added Korean pages under `docs/ko/`: quickstart, connection guide, examples and FAQ; parameter binding, type system, CAS protocol and API reference; support matrix, architecture, performance guide, development guide and troubleshooting. The pages are reachable from the documentation site navigation. Keeping them in sync with the English pages is advisory, while the `README.ko.md` sync check remains a hard gate. Documentation only; no code or runtime behavior change. Contributed by @yeongseon.
- **Korean/multi-language docs governance** — every `docs/README.<lang>.md` translation now carries a sync marker, and docs-sync gained a `translation-sync` job that fails a PR when `README.md` changes without any translation changing (escape hatch: the `translations-deferred` label) by @yeongseon.
- **Docs site information architecture unified across the ecosystem** — nav reorganized to the shared six-tab skeleton (Home / Getting Started / Usage / Reference / Operations / Project), the five README translations (ko/de/hi/ru/zh) are now reachable via Project → Translations (previously URL-only), palette unified to blue with search-suggest, and the homepage gains an Ecosystem section linking the three sibling sites. Contributed by @yeongseon.
- **CUBRID server license relationship documented; copyright notice unified (#309)** — `docs/ARCHITECTURE.md` gains a section stating the verified upstream licensing (server engine Apache-2.0, APIs/connectors BSD per CUBRID's `COPYING`; the often-cited GPL v2+ no longer applies) and that pycubrid is an independent wire-protocol client with no server code included or linked. `THIRD_PARTY_LICENSES.md` carries the same one-paragraph statement. LICENSE/NOTICE copyright lines now read `Yeongseon Choe, Gyeongjun Paik` (2025-2026), reflecting the two primary authors. Contributed by @yeongseon.
- **Added `THIRD_PARTY_LICENSES.md`** — pip-licenses-generated inventory of the development toolchain's licenses. pycubrid itself has zero runtime dependencies, so nothing in the table ships in the wheel. Documentation only. Contributed by @yeongseon.

## [1.7.0] - 2026-09-02

This release expands DB-API connection compatibility, LOB lifecycle safeguards, time-zone parsing and public parameter-binding behavior. **Applications calling the escape helpers directly should review the new `no_backslash_escapes=True` default (see Upgrade notes);** ordinary driver-mediated binding passes its negotiated value explicitly.

### Upgrade notes

- **The escape helpers now default to literal-backslash mode (#293).** `escape_string()`, `format_parameter()`, `bind_parameters()` and `CursorParamsMixin._escape_string()` in `pycubrid._cursor_common` took `no_backslash_escapes=False` by default before 1.7.0; they now default to `True`, matching CUBRID's server default (`no_backslash_escapes=yes`, where a backslash is an ordinary literal character). `split_on_placeholders()` in the same module gains the same keyword in 1.7.0, also defaulting to `True`. Ordinary use through `Cursor` and `AsyncCursor` is not affected, because they pass the connection's negotiated value explicitly. Only code that calls these helpers directly without the keyword changes: a backslash that was doubled before is now left as is. To keep the previous behavior, pass `no_backslash_escapes=False`. A regression test pins the shared default. See [docs/PARAMETER_BINDING.md](https://github.com/cubrid-lab/pycubrid/blob/v1.7.0/docs/PARAMETER_BINDING.md) by @yeongseon.

### Added

- **DB-API 2.0 exception classes are now exposed as attributes on `Connection`/`AsyncConnection` (#282)** — PEP 249's optional extension recommends that the standard exception classes (`Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError`) be accessible as attributes of the `Connection` object, so multi-connection code can catch errors specific to a driver without importing its module. All ten classes are now set as class attributes on the shared `ConnectionCommonMixin`, so both sync `Connection` and `AsyncConnection` (and their instances) expose them with identity preserved — e.g. `conn.IntegrityError is pycubrid.IntegrityError`. Additive, backward-compatible surface change (`api-baseline.json` regenerated) by @yeongseon.
- **`Lob` now supports client-side lifecycle management — `close()`, context-manager (`with`), and a closed-state guard (#268)** — the CUBRID CAS wire protocol has **no** LOB release/free/close opcode (function codes are contiguous: `LOB_NEW=35`, `LOB_WRITE=36`, `LOB_READ=37`, `END_SESSION=38`), and the reference JDBC driver's `Blob.free()` is likewise purely client-side. LOB handles are therefore connection/session-scoped and reclaimed only when the owning connection/session closes. `Lob.close()` mirrors this: it is idempotent, performs **no** network I/O, and simply invalidates the Python object so subsequent `read()`/`write()` raise `InterfaceError("LOB is closed")`. `Lob` is now usable as a context manager (`__exit__` closes without suppressing exceptions). The `lob_handle`/`lob_type` properties remain readable after close for introspection. The class docstring documents the connection-scoped semantics. Contributed by @yeongseon.
- **`Lob` now rejects async connections instead of silently producing un-awaited coroutines (#266)** — `Lob` drives its connection *synchronously* (`_send_and_receive` with no `await`), but `AsyncConnection._send_and_receive` is a coroutine. A `Lob` bound to an `AsyncConnection` (via direct construction — `Lob` is exported) therefore called an async method without awaiting it, silently getting a coroutine object back and emitting "coroutine was never awaited" warnings. `Lob.__init__` and `Lob.create()` now detect an async connection (`inspect.iscoroutinefunction`) and raise `NotSupportedError` *before* any packet is sent; async LOB support is not implemented. `AsyncConnection.create_lob()` (previously absent, raising `AttributeError`) now exists and raises the same `NotSupportedError` for a clear, discoverable failure. Contributed by @yeongseon.

### Changed

- **Ruff lint rule selection now declared explicitly (#247)** — `pyproject.toml` configured ruff but never set `[tool.ruff.lint] select`, so `ruff check` inherited ruff's implicit defaults. Ruff expanded that default set in 0.16 (59 → 413 rules against this repo's config), which is why #245 (`0.15.22 → 0.16.1`) failed lint with 237 errors in untouched code. Pinning the ruff *version* in #236 stopped unpinned installs from drifting, but could not survive the bump itself — the rule set is now pinned too, via `select = ["E4", "E7", "E9", "F"]`, which is exactly what ruff selected by default through 0.15.x (same 59 rules under both versions) by @paikend.
- **Corrected the `Documentation` project URL and added a `Changelog` URL in packaging metadata (#269)** — `[project.urls].Documentation` pointed at the GitHub source tree (`.../tree/main/docs`) rather than the published docs site; it now points to `https://cubrid-lab.github.io/pycubrid/` (matching the README badge and `mkdocs.yml`). A `Changelog` URL (`.../blob/main/CHANGELOG.md`) was also added, mirroring sqlalchemy-cubrid. Packaging metadata only; no code or runtime behavior change. Contributed by @yeongseon.
- **Renamed the example table `cookbook_users` to `users` consistently across all documentation surfaces (#270)** — the placeholder name appeared in 81 places across `README.md`, all five translated READMEs (`docs/README.{ko,zh,hi,de,ru}.md`), `docs/CONNECTION.md`, `docs/EXAMPLES.md`, `docs/TYPES.md`, and the generated `docs/llms-full.txt`. Documentation only; no code or runtime behavior change. Contributed by @yeongseon.
- **Binding a Python collection as a single parameter now raises an actionable error message (#287)** — passing a `list`, `tuple`, `set`, `frozenset`, or `dict` as one bound value previously raised the generic `ProgrammingError("unsupported parameter type")`. It now raises `ProgrammingError` with a message that names the collection case and points at the fix: pycubrid does **not** auto-expand `IN (?, ?, ...)`, so placeholders must be expanded explicitly in the SQL. The exception class is unchanged (still `ProgrammingError`) and the message text remains non-contractual; other unsupported types keep the generic message. See [docs/PARAMETER_BINDING.md](https://github.com/cubrid-lab/pycubrid/blob/v1.7.0/docs/PARAMETER_BINDING.md#type-mapping-guarantees) by @yeongseon.

### Fixed

- **Backslash-escape mode is now auto-negotiated from the server, fixing silent string corruption (#255, #263, #264, #292, #300)** — CUBRID's `no_backslash_escapes` system parameter defaults to `yes` (a backslash is an ordinary literal character), but pycubrid defaulted its client-side flag to `False` and unconditionally doubled backslashes. Against a stock server this silently corrupted data: `C:\temp\file` (12 chars) was stored as `C:\\temp\\file` (14 chars), and `regex \d+` became `regex \\d+`. LIKE metacharacters (`%`, `_`) were never escaped and remain untouched. When `no_backslash_escapes` is not passed explicitly, `Connection`/`AsyncConnection` now probe the live server once at connect time with `SELECT CHAR_LENGTH('\\')` (#255): a result of `2` selects literal mode (`True`, no doubling) and `1` selects escape-processing mode (`False`). Passing `no_backslash_escapes=True|False` explicitly skips the probe, and then no probe transaction is opened. If the probe raises or returns any other length, connect now raises `OperationalError` instead of silently falling back to `False` with a logged warning (#263); that fallback could pick the wrong escaping mode and corrupt string literals or enable SQL injection. **Behavior change:** connections that previously succeeded with a mis-detected mode now raise at connect time, so pass `no_backslash_escapes` explicitly when the probe cannot run. Three follow-ups make the negotiation safe in practice. `AsyncConnection.connect()` now runs the sync order (connect, negotiate escapes, apply autocommit) behind a one-time setup gate, so another task's query can no longer run before the escape mode is pinned (#264); the setup task's own probe bypasses the gate, a setup failure propagates to waiting tasks, and transparent reconnect never re-probes. The probe transaction is now rolled back on every exit path (success, unexpected result or probe error), so a new connection, including one created with `autocommit=True`, is no longer handed over with a lingering driver-started transaction that could make CUBRID reject a follow-up operation such as SQLAlchemy setting `isolation_level` on a new pooled connection (#292). If that rollback itself fails, the connection is closed and `OperationalError` is raised so it can never be reused in an unknown transaction state, unless a probe error is already propagating, in which case that original error is preserved and the connection is still closed (#300). No public API change beyond the connect-time error. See [docs/PARAMETER_BINDING.md](https://github.com/cubrid-lab/pycubrid/blob/v1.7.0/docs/PARAMETER_BINDING.md#escape-mode-negotiation) by @yeongseon.
- **`TIMESTAMPTZ`/`TIMESTAMPLTZ` reads no longer crash with "malformed response from broker" (#289)** — `PacketReader._parse_timestamptz` decoded the timezone-aware timestamp types using the 7-short / 14-byte `DATETIMETZ` layout (which carries a millisecond field). But `TIMESTAMPTZ`/`TIMESTAMPLTZ` are **second-precision**: their wire layout is 6 shorts (12 bytes, no millisecond field) followed by the timezone string. The parser therefore over-read the first 2 bytes of the timezone string as a `ms` value and computed `ms * 1000`, which overflowed `datetime`'s "microsecond must be in 0..999999" range whenever those bytes were non-trivial (e.g. a leading `"As"` from `Asia/Seoul` = 16755 → 16755000 µs). The resulting `ValueError` surfaced as `OperationalError("malformed response from broker")`, making any `SELECT` of a `TIMESTAMPTZ`/`TIMESTAMPLTZ` column unreadable. `_parse_timestamptz` now reads the correct 12-byte second-precision layout (microsecond fixed to 0), and `DATETIMETZ`/`DATETIMELTZ` get their own `_parse_datetimetz` reader that keeps the 14-byte millisecond layout; a shared `_attach_timezone_suffix` helper parses the trailing timezone string for both. See [docs/TYPES.md](https://github.com/cubrid-lab/pycubrid/blob/v1.7.0/docs/TYPES.md) by @yeongseon.
- **`CUBRIDIsolationLevel.DEFAULT` corrected from `0x01` to `0x04` (READ COMMITTED) (#285)** — the enum advertised `DEFAULT = 0x01`, which aliases the lowest legacy pre-MVCC level (`COMMIT_CLASS_UNCOMMIT_INSTANCE`), not CUBRID's actual server default. CUBRID's default transaction isolation is **READ COMMITTED**, i.e. `REP_CLASS_COMMIT_INSTANCE = 0x04` (verified on live CUBRID 11.2: `GET TRANSACTION ISOLATION LEVEL` returns `4` on a fresh connection). `DEFAULT` now aliases `0x04`. The accompanying test that asserted `DEFAULT == 0x01` was fossilizing the wrong value and is corrected. A class-docstring note also records that CUBRID's MVCC engine (10.0+) only accepts levels `0x04`/`0x05`/`0x06`; the lower codes remain for protocol/back-compat reference only. This is a constant used for reference; the driver's connection logic does not consume it, so no runtime path changes. Contributed by @yeongseon.
- **Placeholder tokenizer is now CUBRID-dialect-aware (#265)** — `split_on_placeholders()` (which `bind_parameters()` uses to locate `?` placeholders) only understood ANSI single-quoted strings (`''` doubling), double-quoted identifiers, `--` line comments, and `/* */` block comments. A `?` inside CUBRID-specific lexical contexts was mis-detected as a real placeholder, throwing `wrong number of parameters` or interpolating into the wrong position. The tokenizer now also honours: backslash escapes inside single-quoted strings when the connection's `no_backslash_escapes` is `False` (so `\'` does not terminate the literal and `\\` is a literal backslash — `''` doubling stays valid in both modes; the standalone default `no_backslash_escapes=True` preserves the previous behaviour and matches CUBRID's server default), `//` C++-style line comments, and backtick (`` `id` ``) and bracket (`[id]`) quoted identifiers (first closing delimiter terminates). `bind_parameters()` now threads the connection's `no_backslash_escapes` through to the tokenizer for consistency with `escape_string()`. **Known limitation:** double quotes are treated as identifier delimiters, correct for CUBRID's default `ansi_quotes=yes`; SQL relying on `ansi_quotes=no` (where `"` delimits strings) is not specially handled, as pycubrid does not track that parameter. Contributed by @yeongseon.
- **Closed a `bool | None` type hole around the negotiated escape mode (#267)** — the cursor parameter-binding mixin declared `_connection: Any`, which masked from mypy that `Connection._no_backslash_escapes` is `bool | None` (unset until negotiated) while `bind_parameters()`/`format_parameter()` require a concrete `bool`. `CursorParamsMixin` is now `Generic` over the concrete connection type (bound to a minimal `_EscapeModeSource` protocol), `Cursor`/`AsyncCursor` specialise it (`CursorParamsMixin[Connection]` / `[AsyncConnection]`), and a new `_resolve_escape_mode()` narrows the value — raising `InterfaceError` if the mode is read before negotiation instead of silently mis-escaping. `AsyncCursor.__init__` is also tightened from `connection: Any` to `AsyncConnection`. No public behaviour change; mypy now catches misuse. Contributed by @yeongseon.
- **`Lob.read()` now rejects overlong server responses and invalid arguments (#268)** — `read()` returned `packet.lob_data` without checking it against the requested `length`, so a misbehaving server or corrupted transport could hand back more bytes than asked for. `read()` now raises `OperationalError` when the returned length exceeds the requested length, and both `read()`/`write()` validate that `offset` (and, for `read`, `length`) are non-negative, raising `InterfaceError` before any packet is sent. Contributed by @yeongseon.
- **`format_parameter` now rejects the Ctrl-Z (`0x1A`) byte in string parameters instead of emitting a raw control byte (#271)** — `escape_string()` previously prefixed `0x1A` with a backslash while leaving the raw control byte in the literal, even though CUBRID's SQL grammar defines **no** safe literal escape for it (there is no MySQL-style `\Z`, and the escape had no effect under CUBRID's default `no_backslash_escapes=yes`). Embedding `0x1A` is now rejected with `ProgrammingError("string parameter contains Ctrl-Z (0x1A) byte")` in **both** escape modes, consistent with the existing null-byte rejection. **Behavior change:** strings containing `0x1A` that previously produced a (malformed) literal now raise at bind time. The issue's two other claims were investigated and **rejected as invalid** against the CUBRID manual: `TIME` has second resolution (its literal grammar allows only `'HH:MI:SS'`), so dropping microseconds is correct; and CUBRID accepts scientific/exponential numeric literals (an `E`-form number is parsed as `DOUBLE`), so `str()`'s exponent output (e.g. `1e+20`) is a valid literal. Both are now pinned by tests. Contributed by @yeongseon.
- **`_extract_first_keyword()` now strips CUBRID C++-style `//` line comments (#256)** — the leading-comment stripper used by `executemany()` to detect the statement's DML verb only skipped `/* */` block comments and `--` ANSI line comments, so a statement prefixed with a `//` line comment (a valid CUBRID comment style) had its verb mis-detected and could be excluded from batch execution. `_RE_LEADING_COMMENTS` now also skips `//` line comments to EOL/EOF, keeping it consistent with the comment styles already honoured by `split_on_placeholders()` (#265) by @yeongseon.

### Documentation

- **Added an Acknowledgments section and a `NOTICE` file crediting the CUBRID Node.js driver ([node-cubrid](https://github.com/CUBRID/node-cubrid), © 2008–2012 Search Solution Corporation, BSD-3-Clause)** — during pycubrid's initial development, node-cubrid was consulted as a reference implementation to understand CUBRID's CAS wire protocol (packet structure and function codes). This is recorded as an acknowledgment in `README.md`, `docs/README.ko.md`, and the new `NOTICE` file. Documentation only; no code or runtime behavior change. Contributed by @yeongseon.

## [1.6.2] - 2026-08-06

This patch release hardens outgoing serialization and incoming numeric parsing, fixes direct async autocommit initialization and rejects non-finite Decimal parameters consistently.

### Fixed

- **Write-path serialization overflow now raises `DataError`, not raw `struct.error` (#223)** — `_send_and_receive` (sync) and `_do_send_and_receive` (async) called `packet.write(self._cas_info)` inside a block that only caught `OSError`. An oversized outbound value (e.g. a huge LOB offset/length, or a large `executemany` batch) trips `struct.pack`'s int32 range check and raised a bare `struct.error`, escaping the PEP 249 contract entirely — the write-side counterpart of the parse-side hardening already done in #201/#205. Both `packet.write()` call sites now catch `struct.error` and raise `DataError("parameter value too large to serialize into CAS request")`; since nothing was sent to the socket yet, the connection is left open and usable rather than torn down. Contributed by @yeongseon, co-authored by @paikend.
- **`AsyncConnection(autocommit=True)` no longer silently dropped (#224)** — constructing `AsyncConnection` directly (bypassing the `pycubrid.aio.connect()` factory) with `autocommit=True` swallowed the flag into `**kwargs` with no error and no effect, unlike sync `Connection`, which has always accepted `autocommit` in its own constructor. `AsyncConnection.__init__` now accepts a keyword-only `autocommit: bool = False` parameter, applied via `await self.set_autocommit(True)` the first time `connect()` completes. The `pycubrid.aio.connect()` factory no longer needs its own separate `set_autocommit()` call — `autocommit` just flows straight through to the constructor now. Contributed by @yeongseon, co-authored by @paikend.
- **`Decimal('NaN')`/`Decimal('Infinity')` now rejected like their `float` equivalents (#225)** — `format_parameter()`'s `Decimal` branch returned `str(value)` unconditionally, before ever reaching the NaN/Inf guard that already protects the `int`/`float` branch below it. A `Decimal('NaN')` or `Decimal('Infinity')` parameter was silently formatted as the bare token `NaN`/`Infinity` and sent straight to the server instead of raising the documented `ProgrammingError("nan and inf are not supported by CUBRID")`. The `Decimal` branch now checks `value.is_nan() or value.is_infinite()` first. Contributed by @yeongseon, co-authored by @paikend.
- **NUMERIC field parsing no longer leaks `decimal.InvalidOperation` (#231)** — `PacketReader._parse_numeric` constructed a `Decimal` straight from the wire string with no guard. An empty or corrupt NUMERIC field raised `decimal.InvalidOperation` (an `ArithmeticError`, not a `ValueError`), slipping past the malformed-response handlers in both sync and async `_send_and_receive`. This left the socket open and desynced for reuse. `_parse_numeric` now catches `InvalidOperation` and re-raises as `ValueError`, so parse errors flow through the existing handler: socket closed, `_connected = False`, `OperationalError` raised with cause chained. Contributed by @yeongseon.
- **CI lint now uses pinned ruff version (#236)** — the lint job used `pip install ruff` (unpinned), which installed the latest ruff. When ruff 0.16.x introduced new rules, every PR started failing lint. Now installs from `.[dev]` extras to match the pinned `ruff==0.15.22` in `pyproject.toml`. Contributed by @yeongseon.

## [1.6.1] - 2026-07-18

This patch release surfaces per-statement errors in batch execution and rejects invalid or oversized broker response lengths before allocating a response buffer.

### Fixed

- **`executemany()` batch error handling (#186)** — `executemany_batch()` in both sync `Cursor` and `AsyncCursor` consumed `packet.results` but never checked `packet.errors`, silently swallowing per-statement batch failures. Partial failures (e.g. one INSERT in a batch of 10 hits a unique constraint violation) were invisible to the caller — data integrity risk. Now raises the first batch error using the same CAS error code dispatch as `protocol._raise_error()` (PR #208), mapping to the correct PEP 249 exception class (IntegrityError, ProgrammingError, OperationalError, etc.) by @yeongseon.
- **DATA_LENGTH broker response validation (#188)** — `_send_and_receive()` in both sync `Connection` and `AsyncConnection` unpacked the 4-byte `DATA_LENGTH` header and immediately allocated `bytearray(data_length)` without bounds checking. A malformed or hostile broker response with a negative value would raise a raw `ValueError` from `bytearray()`, and an oversized value could trigger unbounded memory allocation (OOM). Added `_validate_data_length()` that rejects negative values and values exceeding `DataSize.MAX_PACKET_SIZE` (256 MiB) with a clean `OperationalError`, applied at both the handshake and main send/receive paths. Contributed by @yeongseon.

## [1.6.0] - 2026-07-18

This release bounds the memory retained by sync and async cursors while reading large results, and classifies broker errors using CAS error codes rather than relying mainly on message text.

### Fixed

- **Cursor memory bounding for large result sets (#203, PR #207)** — both sync `Cursor` and `AsyncCursor` previously accumulated the entire result set in `_rows` via `_rows.extend(packet.rows)` on every server fetch. Iterating a 10K-row result set via `fetchone()` would buffer all 10K rows in memory even though only one row was needed at a time. Fixed by decoupling the server-side fetch position (`_fetched_count`, tracking total rows received) from the local buffer cursor (`_row_index`, indexing into `_rows`). `_fetch_more_rows()` now REPLACES the buffer with the new batch instead of extending it, keeping memory bounded by the configurable `fetch_size` (default 100). `fetchall()` additionally clears the buffer after consuming all rows. This fixes a latent dual-purpose bug where `_row_index` was used both as buffer index AND server fetch position, which would have caused infinite re-fetching if any naive trim scheme had been applied. Contributed by @yeongseon.
- **CAS error code dispatch (#204)** — `_raise_error()` in `protocol.py` previously classified exceptions by text substring matching (looking for keywords like "unique", "syntax", "duplicate" in the error message). This was fragile across CUBRID versions. Replaced with deterministic CAS error code dispatch: `CAS_ERROR_TO_EXCEPTION` mapping in `error_codes.py` maps 16 specific codes to the correct PEP 249 exception class (IntegrityError, ProgrammingError, OperationalError, InternalError, DataError). Text heuristics are now only used as a fallback for code -1 (ER_DBMS passthrough), where CAS wraps server-engine errors with a generic code. Also fixed a duplicate `return error_message` statement in `_add_error_hints()`. Contributed by @yeongseon.

## [1.5.1] - 2026-07-18

This maintenance release handles malformed CAS responses safely in synchronous connections and checks LOB write acknowledgments, preventing a partial server write from silently appearing successful.

### Fixed

- **Sync `_send_and_receive` parse-error exception parity (#201)** — the sync connection path at `connection.py:_send_and_receive` previously caught only `OSError`, meaning malformed CAS broker responses that raised `struct.error`, `ValueError`, `IndexError`, or `UnicodeDecodeError` would bypass socket cleanup and leave the connection in a dirty state for reuse. The async path at `aio/connection.py:615-621` already handled these. Ported the full exception catch list to the sync path so parse errors now close the socket, mark `_connected = False`, and raise `OperationalError("malformed response from broker")` with the original cause chained. Contributed by @yeongseon.
- **LOB write server ACK verification (#202)** — `Lob.write()` returned `len(data)` unconditionally without checking whether the server actually wrote all the bytes. Under disk-full / quota-exceeded conditions, the server could write fewer bytes and the caller would never know — silent data truncation. `LOBWritePacket.parse()` now extracts `bytes_written` from the CAS response (the response code doubles as the byte count on success, matching `LOBReadPacket`'s existing pattern). `Lob.write()` compares `bytes_written` against `len(data)` and raises `OperationalError` on mismatch. Contributed by @yeongseon.

## [1.5.0] - 2026-05-23

This release documents and CI-checks the 1.x public API compatibility contract, fixes TLS handshake and reconnect behavior, and expands cross-platform and live TLS validation. Parameter binding remains client-side SQL-literal formatting rather than server-side prepared execution; the detailed caveats below remain important.

### Upgrade notes

- **A fetch after a transparent reconnect now raises `OperationalError` instead of returning fewer rows (#167).** When the broker releases the CAS worker and pycubrid reconnects on its own, a cursor that still has rows waiting on the server loses its server-side result set. Before 1.5.0, `fetchone()`, `fetchmany()` and `fetchall()` then quietly reported the end of the data, so the caller received a short result with no error. From 1.5.0, once the rows already buffered in the cursor are used up, the fetch raises `OperationalError` (`result set lost due to broker reconnect mid-fetch; re-execute the query to continue`). This applies to both `Cursor` and `AsyncCursor`. Commit and rollback keep their previous PEP 249 behavior. If your code reads large result sets across long pauses, catch `OperationalError` and run the query again, or fetch the whole result before the pause. Calling `execute()` or `close()` on the cursor clears the condition. Contributed by @yeongseon.

### Added

- **Session state restoration on transparent reconnect (#167)** — When the broker signals `CAS_INFO_STATUS_INACTIVE` and pycubrid reconnects transparently (matching JDBC's `UClientSideConnection.checkReconnect`), any session setting the caller has **explicitly** set on the connection (currently `autocommit`) is re-sent to the new CAS worker with `SetDbParameterPacket`. Settings the caller never touched stay at the broker default. The `ping(reconnect=True)` recovery path restores the same way. If the restore fails, the connection is torn down and the transport error is chained as `__cause__`. Sync `Connection.ping()` and async `AsyncConnection.ping()` attempt the reconnect and restore at most once per call by @yeongseon.
- **Mid-fetch reconnect raises `OperationalError` (#167)** — When the broker releases the CAS worker while a cursor still has rows pending on the server, the server-side query handle is no longer valid. `fetchone()`, `fetchmany()` and `fetchall()` raise `OperationalError` (`result set lost due to broker reconnect mid-fetch`) once the buffered rows are exhausted, instead of silently returning a truncated result set. Rows already buffered stay accessible, and `execute()` and `close()` reset the condition. See Upgrade notes by @yeongseon.

### Changed

- **`RELEASE_POLICY.md` added; public API surface is now CI-gated.** The project's previously implicit 1.x semantic-versioning contract is now an explicit, machine-checkable document at the repository root. The CI workflow gains a `compat-check` job that runs `scripts/check_public_api.py` against the committed `api-baseline.json`; any change to the public surface (functions, classes, methods, parameters of `pycubrid.connect`, `pycubrid.aio.connect`, `Connection`, `Cursor`, `AsyncConnection`, `AsyncCursor`, `Lob`, exception classes, and the PEP 249 contract constants `paramstyle`/`apilevel`/`threadsafety`) fails CI unless the developer regenerates the baseline in the same change. Type objects (e.g. `STRING`, `BINARY`) are tracked by presence and type name only, per `RELEASE_POLICY.md` §2 "What the gate does *not* detect". The 1.2.0 minor-release breaking change (removal of `Mapping` parameter style from `_bind_parameters`) is acknowledged in `RELEASE_POLICY.md` §4 as a historical violation rather than silently rewritten. README status line updated from "Beta" to "Stable (1.x)" across English and all five translated READMEs, matching the `Production/Stable` PyPI classifier shipped since 1.0.0. Contributed by @yeongseon.

### Fixed

- **Async TLS verification failures now surface promptly on Python 3.10** — On Python 3.10 only, `AsyncConnection` first probes TLS verification on a separate socket to the same endpoint, using the same `SSLContext` and `server_hostname`, immediately before `loop.start_tls()`. Any `ssl.SSLError` surfaces as `OperationalError`, as on 3.11+. This works around a known CPython 3.10 `asyncio` bug (fixed in 3.13/3.14) where `loop.start_tls()` hangs indefinitely on certificate-verification failures. It is a no-op on Python 3.11+; on 3.10 each connect costs one extra TCP round-trip (closes #156) by @yeongseon.
- **TLS handshake now matches CUBRID's STARTTLS-style upgrade** — both sync and async `connect()` previously wrapped the socket in TLS before any bytes were exchanged, which never worked against a real `SSL=ON` CUBRID broker. The driver now (1) opens a plaintext TCP socket, (2) sends the 10-byte ClientInfoExchange handshake using the SSL magic string `"CUBRS"` (vs `"CUBRK"` for plain), (3) reads the 4-byte broker status (negative codes now raise `OperationalError` instead of silently falling through), (4) reconnects to the redirected CAS worker on `new_connection_port > 0` without re-handshaking (matches upstream JDBC `BrokerHandler.connectBroker`), and (5) upgrades the connection to TLS before sending `OPEN_DATABASE`. The async path uses `loop.start_tls()` for Python 3.10 compatibility. Validated end-to-end against CUBRID 11.4 with `SSL=ON` and a self-signed broker certificate (#154) by @yeongseon.
- **Exception chaining preserved on async transport timeouts (#167)** — `AsyncConnection` handshake and read timeouts now raise `OperationalError ... from exc` instead of `from None`, so the underlying `asyncio.TimeoutError` stays available as `__cause__` for diagnostics by @yeongseon.

### Performance

- **Native `Connection.ping()` causally validated at application layer** — Tier 2 ORM benchmark in [cubrid-benchmark `2026-04-22_native-ping-hotpath`](https://github.com/cubrid-lab/cubrid-benchmark/tree/main/experiments/orm-overhead/runs/2026-04-22_native-ping-hotpath) (paired same-version A/B vs forced `SELECT 1`, 7 trials, bootstrap 95% CI) confirms native CHECK_CAS ping is **+279.9% throughput** on raw ping_only [+278.0, +283.9] and **+587.8% on SQLAlchemy `checkout_only`** [+581.8, +603.8] with `pool_pre_ping=True`. Performance Loop ping propagation gap closed. Contributed by @yeongseon.

### Documentation

- **Parameter binding contract documented** — new `docs/PARAMETER_BINDING.md` describes the driver-side literal binding for 1.x: the SQL literal used for each Python type, the `escape_string` and `no_backslash_escapes` modes, how placeholders are found around quoted strings, identifiers and comments, and what is not guaranteed (no server-side prepared statements, identifiers are not escaped, no `IN`-clause expansion, exception-message text is not contract). Linked from `README.md` and `docs/index.md`. Contributed by @yeongseon.
- **TLS and handshake documentation corrected and extended** — fixed factual errors in the protocol, connection and architecture docs (protocol version, OpenDatabase field order, the `MAGIC_STRING_SSL` name, the CAS reconnection diagram), listed the TLS 1.2 minimum in `SUPPORT_MATRIX.md`, added TLS examples, a Transport Security section in `SECURITY.md` and local TLS test instructions in `CONTRIBUTING.md`, and a `make integration-tls` target (#160, #161, #162, #163) by @yeongseon.
- **Async TLS handshake hang on Python 3.10 documented as a known limitation** — a known CPython asyncio TLS handshake bug on Python 3.10 causes `loop.start_tls()` to hang on certificate-verification failures on 3.10 only (fixed in 3.13/3.14); the docs describe the workaround and the negative-path test is skipped on 3.10 (#156) by @yeongseon.
- **Reconnect behavior documented** — `docs/CONNECTION.md` lists which session settings are restored on a transparent reconnect and which are not, and corrects the `autocommit` default note: pycubrid sends `auto_commit` with every `PrepareAndExecute`, so the broker's own `CUBRID_AUTO_COMMIT` setting is effectively overridden. `docs/API_REFERENCE.md` documents the `OperationalError` raised by `fetchone`/`fetchmany`/`fetchall` after a reconnect invalidates a partly read result set. Contributed by @yeongseon.
- **Python 3.10 async-TLS caveat citation corrected** — the upstream issue reference (`gh-142352`) was removed from the READMEs, docs, `SECURITY.md` and source comments because it describes a different `start_tls()` regression on 3.13/3.14/3.15, not the 3.10 certificate-verification hang pycubrid sees. The caveat is now described as a known CPython async-TLS handshake bug on Python 3.10, tracked as pycubrid #156. Contributed by @yeongseon.

### CI

- **Cross-platform CI**: offline tests now run on Ubuntu, Windows and macOS (Python 3.10–3.14, 15 combinations). Contributed by @yeongseon.
- **TLS regressions are caught before merge** — a per-PR `integration-tls` job (Python 3.14 × CUBRID 11.4) runs for changes to the async or sync connection code or the workflows, and `ci-gate` accepts it being skipped when none of those changed (closes #159) by @yeongseon.
- **TLS readiness probes now verify the broker certificate** — the probes in `integration-full.yml` used to disable hostname and certificate checks and so accepted any endpoint; they now use the verified default context with `CUBRID_TLS_TEST_CA_FILE`, so an untrusted broker certificate fails loudly (closes #157) by @yeongseon.
- **The expected-skip list now uses the full pytest node id** (`tests/test_aio_ssl_integration.py::test_aio_ssl_handshake_failure`), so renaming the test can no longer hide an unexpected skip (closes #159) by @yeongseon.
- **Nightly runs provision an `SSL=ON` CUBRID broker automatically** — `integration-full.yml` gains an `integration-tls` job (Python 3.10 and 3.14 × CUBRID 11.4) that enables `SSL=ON` with a self-signed certificate and runs `tests/test_aio_ssl_integration.py`, failing if any TLS test is skipped (closes #147, #155) by @yeongseon.

### Tests

- **Async TLS upgrade and handshake paths covered offline** — new `tests/test_aio_ssl_offline.py` runs 7 mocked tests, with no broker needed, for TLS upgrade argument forwarding (including `server_hostname` and the 10-second default handshake timeout), cleanup when `loop.start_tls()` fails, truncated broker status responses, and async parity for the redirect case that must not repeat the handshake (closes #158) by @yeongseon.
- **Sync/async lifecycle parity coverage expanded** — integration tests share scenarios across both drivers and cover `ping()`, CAS-inactive reconnect, auto-commit transitions, insert identity helpers, batch rowcount, close ordering, and the `AsyncConnection` `create_lob` `AttributeError` contract (closes #140) by @yeongseon.
- **Async TLS integration coverage** — new `tests/test_aio_ssl_integration.py` covers live async TLS success, failure, reconnect and shutdown against an explicitly configured TLS-enabled broker (#155) by @yeongseon.
- **Reconnect and exception-chaining tests** — 12 new tests in `tests/test_network_edge_cases.py` cover `__cause__` chaining on timeouts, session-state restore, mid-fetch `OperationalError` (sync and async) and `CancelledError` propagation when closing async streams (#167). Contributed by @yeongseon.

## [1.4.0] - 2026-05-13

This release adds **async TLS configuration and transport plumbing**, improves consistency between synchronous and asynchronous implementations, and strengthens type checking. **Working SSL=ON broker TLS was not yet available in this tag:** the transport upgraded too early in the handshake; the v1.5.0 release fixes the broker TLS sequence.

### Added

- **Async TLS options (not yet a working broker handshake)** — `AsyncConnection` accepts `ssl=True`, `ssl=False`, or an `ssl.SSLContext` with `asyncio.open_connection()` streams (#129, #136), but the v1.4.0 implementation starts TLS before the required broker handshake. SSL=ON connections require the corrected v1.5.0 protocol sequence. Contributed by @yeongseon.
- **`mypy --strict` CI gate** — typecheck job added to CI workflow to enforce strict typing (#130) by @yeongseon.
- **Sync/async parity integration tests** — expanded test coverage for bytes, datetime, fetch_size, JSON, and edge-case scenarios (#134) by @yeongseon.

### Changed

- **`ConnectionCommonMixin` extracted** — deduplicated ~70% of shared logic between `Connection` and `AsyncConnection` into a common mixin (#133, #135) by @yeongseon.
- **`CursorParamsMixin` extracted** — eliminated sync/async cursor parameter-handling duplication (#123, #127) by @yeongseon.
- **Driver-side binding semantics documented** — README, ARCHITECTURE, and PRD updated to clarify that `?` placeholders are interpolated locally, not via server-side prepared statements (#131) by @yeongseon.

### Fixed

- **`fetch_size` validation** — `Connection` and `AsyncConnection` constructors now reject non-positive `fetch_size` values (#132) by @yeongseon.
- **Dead `backports.zoneinfo` fallback removed** — eliminated unused Python 3.8 compatibility code. Contributed by @yeongseon.
- **Typed locals in async module** — replaced `str()` coercion with properly typed local variables. Contributed by @yeongseon.
- **`mypy --strict` errors resolved** — full strict-mode compliance across the codebase. Contributed by @yeongseon.
- **`asyncio.run()` for Python 3.14** — replaced deprecated `get_event_loop()` usage. Contributed by @yeongseon.

## [1.3.2] - 2026-04-21

This release adds an asynchronous CAS health check and makes the reconnect setting explicit for synchronous and asynchronous ping operations. With `reconnect=False`, ping does not initiate an implicit broker-handoff reconnect.

### Added

- **Native async `AsyncConnection.ping()`** using `CHECK_CAS` (FC=32) for lightweight CAS-level liveness checks, mirroring the sync `Connection.ping()` (#95) by @yeongseon.

### Fixed

- **Sync `Connection.ping(reconnect=False)` now honors broker handoff correctly** — native `CHECK_CAS` runs regardless of `CAS_INFO` status, while `reconnect=False` suppresses implicit broker-handoff reconnect via the new `_send_and_receive(..., allow_reconnect=False)` flag (#70) by @yeongseon.

## [1.3.1] - 2026-04-21

This is a documentation-focused update that makes timing instrumentation, bulk-execution guidance and sync/async capability differences easier to find. No driver runtime or public API change is recorded for this release.

### Documentation

- **Oracle audit fixes completed** — documentation gaps from the Oracle review were closed across the main guides, with no runtime or public API changes in `pycubrid/`. Contributed by @yeongseon.
- **Driver-level timing hooks documented** — `enable_timing=True` keyword and `PYCUBRID_ENABLE_TIMING` environment variable, `Connection.timing_stats` property, and the `TimingStats` accumulator are now covered in `docs/API_REFERENCE.md` and `docs/PERFORMANCE.md` (closes #16). The implementation has shipped since 1.0.0; this completes the "API documented" acceptance criterion. Contributed by @yeongseon.
- **Async parity wording clarified** — sync vs. async capability differences are now described consistently, including async-specific wording cleanups in the Korean docs. Contributed by @yeongseon.
- **`executemany()` guidance expanded** — bulk operation documentation now explains `executemany()` behavior and usage more clearly. Contributed by @yeongseon.
- **README translations synchronized** — Korean, German, Russian, Chinese, and Hindi READMEs were refreshed to match the current English documentation. Contributed by @yeongseon.

## [1.3.0] - 2026-04-20

This release adds TLS configuration options for synchronous connections and expands network and concurrency tests. **The tagged TLS implementation wraps the socket before the CUBRID broker handshake and does not establish a working TLS session with SSL=ON brokers; this was corrected in v1.5.0.** Async TLS is not supported in v1.3.0. The connection guide also documents the UTF-8-only encoding contract.

### Upgrade notes

- **Async TLS limitation** — SSL/TLS for async connections raises `NotSupportedError` — `asyncio.loop.sock_*` APIs reject `SSLSocket`. Neither the synchronous nor asynchronous interface in this release provides a verified working TLS connection to an SSL=ON CUBRID broker. Use a later version containing the v1.5.0 broker-handshake correction for encrypted connections; otherwise async connections remain unencrypted. Tracked for future asyncio integration. Contributed by @yeongseon.

### Added

- **Sync TLS configuration API introduced (not yet functional end-to-end)** — Added `ssl=True`, `ssl=False`/`None` and custom `ssl.SSLContext` options to `pycubrid.connect()` (#85). On an SSL=ON CUBRID broker, this implementation begins TLS before the initial broker handshake, so encrypted connections are not yet operational. See the v1.5.0 handshake fix. Contributed by @yeongseon.
- **Reconnect / network edge case test suite** — 17 tests covering connection reset, timeout, broken pipe, partial reads, reconnect-after-failure (#87) by @yeongseon.
- **Concurrency stress tests** — threaded (16 workers × 25 inserts, 32 readers) and asyncio.gather (16 workers, 32 readers) with own-Connection isolation. Contributed by @yeongseon.
- **Standalone version check script** — `scripts/check_version.py` AST-based pyproject/`__init__.py` consistency check, replaces fragile inline grep in CI (#88) by @yeongseon.
- **PyPI classifiers** — `Operating System :: OS Independent`, `Typing :: Typed`, `Programming Language :: Python :: 3 :: Only` (#89) by @yeongseon.
- **Character encoding documentation** — UTF-8-only contract documented in `docs/CONNECTION.md` (#86) by @yeongseon.

### Fixed

- **PEP 639 license conflict** — removed redundant `License ::` classifier; SPDX `license = "MIT"` is the single source of truth (follow-up #89) by @yeongseon.
- **`test_ping_reconnect_also_fails` dual-stack fragility** — patches `socket.create_connection` instead of `socket.socket`. Contributed by @yeongseon.

### Documentation

- **Deferred implementation work (#90): Sync/async deduplication** — refactor deferred per Oracle review (high regression risk vs. maintainability gain) by @yeongseon.

## [1.2.0] - 2026-04-19

This release adds opt-in JSON and collection decoding, richer error details, connection health checks and improved sync/async behavior. **Compatibility note:** dictionary-style parameter binding is no longer accepted; use positional `?` parameters and a tuple or list.

### Upgrade notes

- **Positional parameters required** — The internal `_bind_parameters()` path now accepts `Sequence` parameters rather than `Mapping` values. Applications using dictionary-style bindings must switch to positional `?` placeholders and ordered tuple/list parameters before upgrading ([release commit 5f6e255](https://github.com/cubrid-lab/pycubrid/commit/5f6e255a20)) by @yeongseon.

### Added

- **Connection health and error details** — Added `Connection.ping()` using the CAS `CHECK_CAS` operation, plus `errno` and `sqlstate` metadata on `DatabaseError` with an error-to-SQLSTATE mapping table ([commit 3e0a330](https://github.com/cubrid-lab/pycubrid/commit/3e0a3305c8)) by @yeongseon.

- **Opt-in decoded values** — Added `json_deserializer` for JSON values and `decode_collections` for SET, MULTISET and SEQUENCE rather than requiring applications to handle raw wire data. The CAS protocol definition advanced from v7 to v8 ([commit 3e0a330](https://github.com/cubrid-lab/pycubrid/commit/3e0a3305c8)) by @yeongseon.

- **Cursor and network options** — Added `cursor.nextset()`, configurable `fetch_size`, timezone-aware `DATETIMETZ`/`TIMESTAMPTZ` wire decoding and `DATETIMETZ` SQL literal formatting (IANA timezone key when available, UTC offset fallback), `bytearray` parameters alongside `bytes`, async `read_timeout`, IPv4/IPv6 fallback and aligned sync/async binding ([commit f4a31e1](https://github.com/cubrid-lab/pycubrid/commit/f4a31e18f0)) by @yeongseon.

### Fixed

- **Cursor lifecycle and connection handling** — Removed duplicate cursor registration, narrowed best-effort close handling and improved sync timeout behavior and test isolation ([commit f4a31e1](https://github.com/cubrid-lab/pycubrid/commit/f4a31e18f0), [dce902a](https://github.com/cubrid-lab/pycubrid/commit/dce902ada6)) by @yeongseon.

### Security

- **Safer parameter interpolation** — Escapes backslashes and control characters, rejects embedded null bytes, and rejects non-finite floating-point values in formatted parameters. These changes harden SQL literal handling but do not introduce server-side prepared binding ([commits 3e0a330](https://github.com/cubrid-lab/pycubrid/commit/3e0a3305c8), [dce902a](https://github.com/cubrid-lab/pycubrid/commit/dce902ada6)) by @yeongseon.

## [1.1.0] - 2026-04-18

This release adds native `asyncio` database operations without introducing a separate runtime dependency. It also includes opt-in connection timing measurements and protocol memory-use improvements; existing synchronous applications can keep using the regular `pycubrid` API.

### Added

- **Native async connections and queries** — Added `pycubrid.aio.connect()`, `AsyncConnection` and `AsyncCursor` with async context managers, transaction methods, SQL execution, row fetching and iteration. The implementation uses nonblocking `asyncio` socket operations while sharing the existing CAS packet protocol ([commit 2ec57fe](https://github.com/cubrid-lab/pycubrid/commit/2ec57fe8d9e767e9ace12199d662288900e58a81)) by @yeongseon.

- **Optional timing statistics** — `enable_timing=True` or `PYCUBRID_ENABLE_TIMING=1` enables connection-level timing counters for connect, execute, fetch and close through `TimingStats`. Timing is off by default ([commit 0a04866](https://github.com/cubrid-lab/pycubrid/commit/0a04866d3258a974e71da11ee3fe36fef58cdb45)) by @yeongseon.

### Fixed

- **Short CAS type fields** — Corrected parsing of one-byte and two-byte CAS type values as part of the protocol handling improvements ([commit f01ea96](https://github.com/cubrid-lab/pycubrid/commit/f01ea96e50c8fa23f8ee7a82aa757b960c9bd84d)) by @yeongseon.

### Performance

- **Reduce packet allocation overhead** — Updated packet skipping, connection reads, buffer handling and result metadata layout to reduce intermediate allocations; `lastrowid` uses a dedicated insert-ID packet while retaining its integer-or-`None` result contract ([commit f01ea96](https://github.com/cubrid-lab/pycubrid/commit/f01ea96e50c8fa23f8ee7a82aa757b960c9bd84d)) by @yeongseon.

### Tests

- **Async regression coverage** — Added 30 offline tests for the new async connection and cursor functionality ([commit 2ec57fe](https://github.com/cubrid-lab/pycubrid/commit/2ec57fe8d9e767e9ace12199d662288900e58a81)) by @yeongseon.

## [1.0.0] - 2026-04-11

This is pycubrid's first release designated Production/Stable. At the time, the project announced a stable 1.x public API contract for Python 3.10–3.13 and listed CUBRID 11.2 and 11.4 as supported environments. The tagged driver uses **CAS protocol version 7**; the old canonical notes incorrectly said version 8.

### Upgrade notes

- **1.x stability commitment** — This release announced that incompatible changes to the public API would be reserved for a later major version. This describes the published commitment at v1.0.0; any subsequent changes to that policy are documented in their respective later releases ([release commit 0eb299c](https://github.com/cubrid-lab/pycubrid/commit/0eb299cae81bdff049d1865723b19bb56edf3bdc)) by @yeongseon.

### Changed

- **Stable package classification** — Updated the project's published development-status classifier from Beta to Production/Stable ([release commit 0eb299c](https://github.com/cubrid-lab/pycubrid/commit/0eb299cae81bdff049d1865723b19bb56edf3bdc)) by @yeongseon.

### Fixed

- **Static typing checks** — Fixed mypy and pyright errors by initializing response fields in prepare/execute packets, clarifying connection helper return types, and guarding cursor class initialization. These changes concern type safety, not an expanded database feature set ([release commit 0eb299c](https://github.com/cubrid-lab/pycubrid/commit/0eb299cae81bdff049d1865723b19bb56edf3bdc)) by @yeongseon.

### Documentation

- **Getting started and architecture** — Added architecture diagrams, a MkDocs documentation site, updated examples and quickstart/FAQ material in the changes leading up to the first stable version ([docs commit 3e8f162](https://github.com/cubrid-lab/pycubrid/commit/3e8f16251f)) by @yeongseon.

## [0.7.0] - 2026-04-04

This stabilization release documents the intended support boundary for the upcoming 1.0 series. It adds no new database runtime API: its main changes are support guidance and a correction to the connection documentation.

### Fixed

- **README connection guide description** — Removed an incorrect claim that pycubrid itself supplies a connection pool ([commit 4f7caf2](https://github.com/cubrid-lab/pycubrid/commit/4f7caf26)) by @yeongseon.

### Documentation

- **Supported versions and feature limits** — Added a Support Matrix describing the then-documented Python 3.10–3.13 and CUBRID 10.2–11.4 range, DB-API support, data-type behavior and known limitations. At this version, collection values are returned as raw bytes, JSON decoding and native async are unavailable, and there is no built-in connection pool ([commit 4f7caf2](https://github.com/cubrid-lab/pycubrid/commit/4f7caf26)) by @yeongseon.

- **External connection pooling** — The Connection guide now explains that each `pycubrid.connect()` establishes a connection and suggests SQLAlchemy's pool or an external pooling library when an application needs reuse ([commit 4f7caf2](https://github.com/cubrid-lab/pycubrid/commit/4f7caf26)) by @yeongseon.

## [0.6.0] - 2026-03-28

This release improves recovery when the broker releases a CAS session and reduces overhead for query fetching and batch DML. **Reconnection applies when the broker explicitly marks the CAS inactive**, not to every network failure.

### Added

- **Broker-signaled CAS reconnection** — Before requests, the driver checks `CAS_INFO_STATUS=INACTIVE` and reconnects when the broker has released the CAS. It also invalidates stale query handles across transaction boundaries to avoid using them on a replacement session ([commit eb5765d](https://github.com/cubrid-lab/pycubrid/commit/eb5765d2faefaa83ff837f8bad231ce892ee007d)) by @paikend (first contribution 🎉).

### Changed

- **Track current CAS state** — The request path now checks for broker-directed reconnection and updates `CAS_INFO` from each server response for the next operation ([commit eb5765d](https://github.com/cubrid-lab/pycubrid/commit/eb5765d2faefaa83ff837f8bad231ce892ee007d)) by @paikend.

### Fixed

- **DDL followed by DML** — Fixed the connection-lost receive error that could occur after CREATE or ALTER TABLE followed by DML on the same connection ([issue #23](https://github.com/cubrid-lab/pycubrid/issues/23), [commit eb5765d](https://github.com/cubrid-lab/pycubrid/commit/eb5765d2faefaa83ff837f8bad231ce892ee007d)) by @paikend.

- **Fetching subsequent results** — Passed column metadata to subsequent fetch packets, avoiding incomplete result decoding after the initial fetch ([commit bb687dc](https://github.com/cubrid-lab/pycubrid/commit/bb687dc37a4403804c7dfe36b1b096672a239d6d)) by @yeongseon.

### Performance

- **Faster buffered fetching and protocol handling** — Reused binary struct parsers, type-reader dispatch, direct slices of buffered rows, preallocated receive buffers and cached cursor lookup. Connections also set `TCP_NODELAY` and `SO_KEEPALIVE` ([commits 16a8634](https://github.com/cubrid-lab/pycubrid/commit/16a863497177d697179105f97b0869bc99f7aedd), [e348288](https://github.com/cubrid-lab/pycubrid/commit/e34828897ddab28acf0459bc2deb889a81f9c205)) by @yeongseon.

- **Batch DML** — `executemany()` sends a single batch request for data-changing SQL instead of a separate request for each parameter set. SELECT statements retain the per-row fallback so cursor results are handled separately ([commit e348288](https://github.com/cubrid-lab/pycubrid/commit/e34828897ddab28acf0459bc2deb889a81f9c205)) by @yeongseon.

- **Historical benchmark observations** — Original release measurements reported fetching 10,000 SELECT rows in 78 ms versus 96 ms previously, connecting in 1.66 ms versus 2.24 ms, and inserting in 7.10 ms versus 7.81 ms. These results depend on their original test environment and are not universal guarantees.

## [0.5.0] - 2026-03-12

This release documents using pycubrid with the separately installed SQLAlchemy dialect and fixes several CUBRID protocol and result-handling problems. **Compatibility note:** `Cursor.lastrowid` now returns `int | None` instead of `str | None`; callers expecting a string should adapt.

### Changed

- **Inserted-row ID type** — `Cursor.lastrowid` now obtains `LAST_INSERT_ID()` through SQL and returns an integer or `None`, rather than the previous string form. Code that parses or compares the value as text may need to change ([commit cc8753b](https://github.com/cubrid-lab/pycubrid/commit/cc8753b38722969ed9954758bf52995994ff762e)) by @yeongseon.

### Fixed

- **CAS responses and batch execution** — Corrected reply-frame length handling and broker protocol-version fields, and updated batch execution for newer protocol versions, including timeout and per-result parsing ([commit cc8753b](https://github.com/cubrid-lab/pycubrid/commit/cc8753b38722969ed9954758bf52995994ff762e)) by @yeongseon.

- **Data decoding and DB-API errors** — Corrected date/time wire-format handling and differentiated integrity-constraint and SQL-programming errors from general database errors ([commit cc8753b](https://github.com/cubrid-lab/pycubrid/commit/cc8753b38722969ed9954758bf52995994ff762e)) by @yeongseon.

### Documentation

- **SQLAlchemy connection setup** — Added README installation and usage examples for the separately installed `sqlalchemy-cubrid` dialect (identified as v2.1.0 at the time) with `cubrid+pycubrid://`. SQLAlchemy ORM and engine features come from that dialect, not a new pycubrid API ([commit 1d6c74c](https://github.com/cubrid-lab/pycubrid/commit/1d6c74c310fe188c176a599cb922279f60fa8496)) by @yeongseon.

### Tests

- **Live database coverage** — Added integration tests exercising the connection, cursor and data-handling behavior with CUBRID 11.2 ([commit cc8753b](https://github.com/cubrid-lab/pycubrid/commit/cc8753b38722969ed9954758bf52995994ff762e)) by @yeongseon.

## [0.4.0] - 2026-03-12

This release adds ways to work with CUBRID large objects, inspect database schema information and execute batches of SQL statements. It builds on the connection and cursor support introduced in v0.3.0. This version exists only as a Git tag and GitHub Release: it was never uploaded to PyPI, where the first available release is 0.5.0.

### Added

- **Read and write large objects** — Added the `Lob` API for BLOB and CLOB values, with creation, reading and writing. `Connection.create_lob()` creates a server-side LOB; `Lob` is also available from the package's top-level imports ([commit f3fd1ca](https://github.com/cubrid-lab/pycubrid/commit/f3fd1cac17a678a647c889d9c2d2870b29dbd36a)) by @yeongseon.

- **Inspect database structure** — Added `Connection.get_schema_info()` to retrieve schema information through the CAS protocol ([commit f3fd1ca](https://github.com/cubrid-lab/pycubrid/commit/f3fd1cac17a678a647c889d9c2d2870b29dbd36a)) by @yeongseon.

- **Execute SQL batches** — Added `Cursor.executemany_batch()` to send multiple SQL statements in one batch request, with an optional auto-commit setting ([commit f3fd1ca](https://github.com/cubrid-lab/pycubrid/commit/f3fd1cac17a678a647c889d9c2d2870b29dbd36a)) by @yeongseon.

## [0.3.0] - 2026-03-12

This release adds the first usable DB-API connection and cursor implementation on top of the CUBRID CAS protocol. It supports basic SQL queries and transactions; later versions expand the driver's capabilities. This version exists only as a Git tag and GitHub Release: it was never uploaded to PyPI, where the first available release is 0.5.0.

### Added

- **Connect to a database** — Added `Connection` with the CUBRID broker handshake, TCP socket handling and session setup, enabling the package's `connect()` function to establish a database connection ([commit 12974e3](https://github.com/cubrid-lab/pycubrid/commit/12974e396c75e7dd8c19e839b54789c3e2daf0d2)) by @yeongseon.

- **Execute SQL and read results** — Added `Cursor` with `execute()`, `executemany()`, `fetchone()`, `fetchmany()`, `fetchall()`, result `description` and `rowcount`. Client-side binding covers common Python values, including strings, numbers, bytes and date/time values ([commit 12974e3](https://github.com/cubrid-lab/pycubrid/commit/12974e396c75e7dd8c19e839b54789c3e2daf0d2)) by @yeongseon.

- **Manage transactions and resources** — Added `commit()`, `rollback()`, `autocommit` and `close()`, cursor/connection context managers, server-version and last-insert-ID helpers. `callproc()` executes a basic `CALL` with positional arguments but does not handle output parameters; `setinputsizes()` and `setoutputsize()` are no-op size hints ([commit 12974e3](https://github.com/cubrid-lab/pycubrid/commit/12974e396c75e7dd8c19e839b54789c3e2daf0d2)) by @yeongseon.

### Fixed

- **CAS reply parsing** — Corrected a double-parsing error by passing the response body without its length prefix to the packet parser ([commit 12974e3](https://github.com/cubrid-lab/pycubrid/commit/12974e396c75e7dd8c19e839b54789c3e2daf0d2)) by @yeongseon.

## [0.2.0] - 2026-03-12

This release introduces the binary protocol building blocks for communicating with a CUBRID broker, including packet formats and decoded result values. It is not yet a working database connector: the v0.2.0 tag still has no `pycubrid.connection` implementation. This version exists only as a Git tag and GitHub Release: it was never uploaded to PyPI, where the first available release is 0.5.0.

### Added

- **Binary packet framing** — Added `PacketWriter` and `PacketReader` for the length-prefixed, big-endian CAS wire format used by later database operations ([commit 8340a03](https://github.com/cubrid-lab/pycubrid/commit/8340a03acde19bfa954748bcb0ae996c639d2271)) by @yeongseon.

- **CAS request and response packets** — Implemented 19 packet classes for connection handshakes, statement preparation and execution, fetching rows, transaction operations, schema queries and large-object handling. These are protocol building blocks, not a new usable connection API ([commit 3846d98](https://github.com/cubrid-lab/pycubrid/commit/3846d98a7d541a914e7adb83e4cd6cd86b1934a7)) by @yeongseon.

- **Result decoding and metadata** — Added response-parsing helpers and the `ColumnMetaData` and `ResultInfo` types to represent query metadata and decode CUBRID wire values, including the supported data-type families ([commit 3846d98](https://github.com/cubrid-lab/pycubrid/commit/3846d98a7d541a914e7adb83e4cd6cd86b1934a7)) by @yeongseon.

## [0.1.0] - 2026-03-12

This first release establishes the pycubrid package and its DB-API 2.0 foundations, including error types and CUBRID protocol constants. The v0.1.0 tag does not yet contain the database connection implementation; usable connections and queries arrived in later releases. This version exists only as a Git tag and GitHub Release: it was never uploaded to PyPI, where the first available release is 0.5.0.

### Added

- **Python package setup** — Introduced the `pycubrid` package, installable from a source checkout, and its DB-API module attributes `apilevel`, `threadsafety` and `paramstyle`. Although `connect()` is exported, the v0.1.0 tag has no `pycubrid.connection` module, so it cannot open a working connection ([commit 9e4041a](https://github.com/cubrid-lab/pycubrid/commit/9e4041a22edee7a9ca8396f86c618240016a53b5)) by @yeongseon.

- **DB-API errors and type helpers** — Added the PEP 249 exception hierarchy, the `STRING`, `BINARY`, `NUMBER`, `DATETIME` and `ROWID` type objects, and standard date, time, timestamp and binary constructors ([commit 9e4041a](https://github.com/cubrid-lab/pycubrid/commit/9e4041a22edee7a9ca8396f86c618240016a53b5)) by @yeongseon.

- **CUBRID protocol definitions** — Added CAS function-code, database-type and isolation-level constants to support subsequent connection and query implementations ([commit 9e4041a](https://github.com/cubrid-lab/pycubrid/commit/9e4041a22edee7a9ca8396f86c618240016a53b5)) by @yeongseon.
