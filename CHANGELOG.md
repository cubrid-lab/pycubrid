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

This release requires Python 3.11 or later. Applications on Python 3.10 must upgrade their interpreter before moving beyond the 1.9.x line.

### Upgrade notes

- **Python 3.10:** pip continues to select 1.9.x for Python 3.10. That line receives no further fixes. Recreate the virtual environment and validate the application on Python 3.11 or newer before upgrading pycubrid. ([#708](https://github.com/cubrid-lab/pycubrid/pull/708)) by @yeongseon.

### Changed

- **Async TLS:** Removed the certificate preflight used only on Python 3.10. Supported Python versions keep their existing TLS handshake and verification behavior. ([#736](https://github.com/cubrid-lab/pycubrid/pull/736)) by @yeongseon.
- **Async timeouts:** Connect, handshake and request deadlines retain `asyncio.wait_for()` so timeout and cancellation handling continues to work on Python 3.11.0–3.11.2. ([#754](https://github.com/cubrid-lab/pycubrid/pull/754)) by @yeongseon.

### Documentation

- **Documentation site:** In-page links resolve against the generated headings. Translation checks now detect structural drift between English and Korean documents. ([#729](https://github.com/cubrid-lab/pycubrid/pull/729), [#721](https://github.com/cubrid-lab/pycubrid/pull/721)) by @yeongseon.
- **Licenses:** The third-party inventory documents how to regenerate the dependency license list. ([#771](https://github.com/cubrid-lab/pycubrid/pull/771)) by @yeongseon.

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

Large LOB reads now continue across broker packets instead of returning a silently truncated value.

### Fixed

- **LOBs:** `Lob.read(n)` advances by the bytes actually returned until it collects the requested length or reaches end-of-LOB. `read(0)` returns immediately without a server request; previously it aborted the server-side transaction. ([#364](https://github.com/cubrid-lab/pycubrid/pull/364)) by @yeongseon.

### Documentation

- **Korean guides:** Thirteen Korean pages cover setup, binding, operations and the API. The documentation site links to the translated material. ([#318](https://github.com/cubrid-lab/pycubrid/pull/318)) by @yeongseon.
- **Licensing:** The documentation clarifies the relationship between the driver and the CUBRID server license. ([#310](https://github.com/cubrid-lab/pycubrid/pull/310)) by @yeongseon.

### CI

- **Release assets:** The release workflow attaches an SPDX software bill of materials. ([#307](https://github.com/cubrid-lab/pycubrid/pull/307)) by @yeongseon.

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

Directly constructed async connections honor autocommit, and numeric and serialization failures now surface through DB-API exceptions.

### Fixed

- **Async connections:** `AsyncConnection(autocommit=True)` applies the setting when the connection opens. ([#236](https://github.com/cubrid-lab/pycubrid/pull/236)) by @yeongseon and @paikend.
- **Request encoding:** An outbound value too large for the CAS packet raises `DataError` before transmission. The connection remains usable. Non-finite Decimal parameters are rejected consistently with non-finite floats. ([#236](https://github.com/cubrid-lab/pycubrid/pull/236)) by @yeongseon and @paikend.
- **Numeric results:** A malformed NUMERIC field now closes the connection with `OperationalError` instead of leaking `decimal.InvalidOperation` and leaving the socket desynchronized for reuse. ([#236](https://github.com/cubrid-lab/pycubrid/pull/236)) by @yeongseon and @paikend.

### Security

- **Stored procedures:** Sync and async `callproc()` validate procedure names before constructing a CALL statement. Invalid names raise `ProgrammingError`. ([#222](https://github.com/cubrid-lab/pycubrid/pull/222)) by @yeongseon, co-authored by Sean (as credited in the merge commit).

## [1.6.1] - 2026-07-18

Sync and async batch execution now reports statement failures. Broker response sizes are checked before the driver allocates a buffer.

### Fixed

- **Batch writes:** `executemany_batch()` raises the first failed statement’s DB-API exception so partial failures are visible to the caller. ([#209](https://github.com/cubrid-lab/pycubrid/pull/209)) by @yeongseon.
- **Broker responses:** The handshake and normal request paths reject negative lengths and responses over 256 MiB with `OperationalError`. ([#209](https://github.com/cubrid-lab/pycubrid/pull/209)) by @yeongseon.

## [1.6.0] - 2026-07-18

Streaming a large result now keeps only the current fetch batch in the cursor. Applications also receive more consistent DB-API exception types across broker versions.

### Fixed

- **Sync and async cursors:** Iteration releases consumed batches and advances the server fetch position separately. The driver's buffer is bounded by the configured fetch size. Calling `fetchall()` still returns all remaining rows to the caller. ([#207](https://github.com/cubrid-lab/pycubrid/pull/207)) by @yeongseon.
- **Error handling:** Known CAS error codes select the corresponding DB-API exception. The generic DBMS error code still uses message text where the code alone cannot distinguish the failure. ([#208](https://github.com/cubrid-lab/pycubrid/pull/208)) by @yeongseon.

## [1.5.1] - 2026-07-18

Malformed broker replies now retire synchronous connections, and incomplete large-object writes are reported to callers.

### Fixed

- A malformed synchronous response closes the socket and raises `OperationalError` with the decoding exception as its cause, matching async behavior. ([#205](https://github.com/cubrid-lab/pycubrid/pull/205)) by @yeongseon.
- `Lob.write()` checks the server's acknowledged byte count and raises `OperationalError` on a short write. ([#205](https://github.com/cubrid-lab/pycubrid/pull/205)) by @yeongseon.

## [1.5.0] - 2026-05-23

Sync and async connections now negotiate TLS with SSL=ON brokers. Reconnects restore explicitly configured autocommit, and lost result sets raise an error instead of silently returning fewer rows.

### Upgrade notes

- After a reconnect during fetch, buffered rows remain available. Once exhausted, `fetchone()`, `fetchmany()` and `fetchall()` raise `OperationalError`; re-execute the query. `execute()` or `close()` clears the lost-result state. ([#167](https://github.com/cubrid-lab/pycubrid/pull/167)) by @yeongseon.
- `?` parameters remain client-formatted SQL literals. They do not quote identifiers, expand IN lists or create server-side prepared statements. ([#166](https://github.com/cubrid-lab/pycubrid/pull/166)) by @yeongseon.

### Fixed

- Send the broker handshake before upgrading to TLS. Default TLS contexts require TLS 1.2 or newer. Python 3.10 async connections probe certificate verification on a second socket, costing one extra connection attempt. ([#154](https://github.com/cubrid-lab/pycubrid/pull/154), [#145](https://github.com/cubrid-lab/pycubrid/pull/145), [#170](https://github.com/cubrid-lab/pycubrid/pull/170)) by @yeongseon.
- Serialize async connection I/O. After a reconnect, reapply explicitly set autocommit, leave untouched settings at broker defaults and discard the connection if restoration fails. Async transport timeouts preserve the underlying cause. ([#141](https://github.com/cubrid-lab/pycubrid/pull/141), [#167](https://github.com/cubrid-lab/pycubrid/pull/167)) by @yeongseon.

### CI

- Check the 1.x API against the public baseline and exercise verified broker TLS on CUBRID 11.4 in the designated TLS lanes. ([#165](https://github.com/cubrid-lab/pycubrid/pull/165), [#155](https://github.com/cubrid-lab/pycubrid/pull/155), [#168](https://github.com/cubrid-lab/pycubrid/pull/168)) by @yeongseon.

## [1.4.0] - 2026-05-13

Sync and async clients gain a per-cursor fetch size and safer SQL placeholder handling. Async TLS configuration is available, but SSL=ON brokers require the handshake correction in v1.5.0.

### Upgrade notes

- Both connection constructors reject non-positive `fetch_size`. Async `ssl=True` and custom `SSLContext` configure the transport but cannot complete the required broker handshake in this tag. ([caa5a65](https://github.com/cubrid-lab/pycubrid/commit/caa5a65dd8e1495218ad4f21d03d12fd7ad012a9), [#136](https://github.com/cubrid-lab/pycubrid/pull/136)) by @yeongseon.

### Added

- Adjust `cursor.fetch_size` for subsequent fetches. Reserved-word and CARDINALITY errors now include diagnostic hints. ([#120](https://github.com/cubrid-lab/pycubrid/pull/120), [3c8e6ba](https://github.com/cubrid-lab/pycubrid/commit/3c8e6ba8c78c5a495bee170458289a49a1772cdb)) by @yeongseon.

### Fixed

- Recognize actual `?` placeholders when formatting parameters as SQL literals locally; no server-side binding is introduced. Close sockets on non-OS exceptions during connection setup. ([#117](https://github.com/cubrid-lab/pycubrid/pull/117), [#125](https://github.com/cubrid-lab/pycubrid/pull/125)) by @yeongseon.

### Tests

- Exercise sync/async parity for bytes, datetime, fetch sizing and JSON. CI now checks strict mypy typing. ([3dfd549](https://github.com/cubrid-lab/pycubrid/commit/3dfd54950afb9a1e59f02cc76a94bcc3e01d7d67), [29ffa2f](https://github.com/cubrid-lab/pycubrid/commit/29ffa2f0405600d96cee1995f1d0efb48466fec2)) by @yeongseon.

## [1.3.2] - 2026-04-21

Async applications can check connection health using the native CAS operation. Both sync and async callers can explicitly suppress reconnects.

### Added

- Use `AsyncConnection.ping()` to check liveness with native `CHECK_CAS`. ([cb39c63](https://github.com/cubrid-lab/pycubrid/commit/cb39c63f45d1abe1cba86551a097373d646e18f4)) by @yeongseon.

### Fixed

- With `reconnect=False`, a broker handoff no longer triggers an implicit reconnect in the ping request path. ([cb39c63](https://github.com/cubrid-lab/pycubrid/commit/cb39c63f45d1abe1cba86551a097373d646e18f4)) by @yeongseon.

## [1.3.1] - 2026-04-21

Documentation now describes timing counters, bulk execution and sync/async differences. The tagged update leaves the driver runtime and public API unchanged.

### Documentation

- Find `enable_timing`, `PYCUBRID_ENABLE_TIMING` and `Connection.timing_stats` in the API and performance guides. ([9f6d69b](https://github.com/cubrid-lab/pycubrid/commit/9f6d69bdada7439b9c07c2634063b24a8f9bf28b)) by @yeongseon.
- Use the corrected `executemany()` guidance, updated feature support matrix and synchronized Korean, German, Russian, Chinese and Hindi READMEs. ([15d6057](https://github.com/cubrid-lab/pycubrid/commit/15d6057438642e1b4193655affcedcd36cbbecf2), [076fc6f](https://github.com/cubrid-lab/pycubrid/commit/076fc6fc593d9df9ffdf4f78c038d2b8b81eb698), [622b37e](https://github.com/cubrid-lab/pycubrid/commit/622b37ec24689c76a7f9845cc23008e34878dbe7)) by @yeongseon.

## [1.3.0] - 2026-04-20

Sync connections accept TLS configuration, but v1.3.0 cannot establish encrypted sessions with SSL=ON brokers. Use v1.5.0 or a later release containing the corrected broker handshake for TLS.

### Upgrade notes

- Sync TLS starts before the required broker handshake. Async TLS is unsupported and raises `NotSupportedError`; ordinary async connections remain unencrypted. ([3a552f1](https://github.com/cubrid-lab/pycubrid/commit/3a552f1d0f9ee51b8b14a88635fb02edd5d8d892)) by @yeongseon.

### Added

- Enable diagnostic logging for connection, cursor and large-object operations, and consult the connection guide for the UTF-8-only encoding contract. ([349d736](https://github.com/cubrid-lab/pycubrid/commit/349d7361fd61723ed4ab96e295e4c2f95fff0acc), [f36cf0c](https://github.com/cubrid-lab/pycubrid/commit/f36cf0ccccd3e5871760fdc15a9d1a048a53644c)) by @yeongseon.

### Tests

- Exercise network failures, reconnects and concurrent workloads using separate connections in threaded and asyncio callers. ([a13a582](https://github.com/cubrid-lab/pycubrid/commit/a13a5827ee94af7b752eace604beddcd254b38c1), [19b00fc](https://github.com/cubrid-lab/pycubrid/commit/19b00fc514752a8150ec272c5cae812a06a573e8)) by @yeongseon.

## [1.2.0] - 2026-04-19

Use positional parameters when upgrading. This release adds native connection health checks, richer database errors and opt-in decoding.

### Upgrade notes

- Replace dictionary bindings with ordered tuples or lists for `?` placeholders. Both `execute()` and `executemany()` now reject mappings. ([f4a31e1](https://github.com/cubrid-lab/pycubrid/commit/f4a31e18f03074402f8da36a0b5b6c1ba10b5fe3)) by @yeongseon.

### Added

- Check connection health with `ping()`, inspect `DatabaseError.errno` and `sqlstate`, and opt into decoded JSON and collections. ([3e0a330](https://github.com/cubrid-lab/pycubrid/commit/3e0a3305c86c075256ec1589550b908b3829e424)) by @yeongseon.
- Use `nextset()`, configurable fetch sizes, timezone-aware values, `bytearray` parameters, async read timeouts and IPv4/IPv6 fallback. ([f4a31e1](https://github.com/cubrid-lab/pycubrid/commit/f4a31e18f03074402f8da36a0b5b6c1ba10b5fe3)) by @yeongseon.

### Security

- Parameters are formatted as SQL literals on the client. Strings escape backslashes and control characters; embedded NUL and non-finite floats are rejected. ([dce902a](https://github.com/cubrid-lab/pycubrid/commit/dce902ada6cbde8cb898546b61e71f717d2c77ea), [3e0a330](https://github.com/cubrid-lab/pycubrid/commit/3e0a3305c86c075256ec1589550b908b3829e424)) by @yeongseon.

## [1.1.0] - 2026-04-18

Applications can run queries using native asyncio sockets or keep the synchronous DB-API. Timing counters are opt-in.

### Added

- Use `pycubrid.aio.connect()`, async transactions, cursors, row iteration and context managers without another runtime dependency. ([2ec57fe](https://github.com/cubrid-lab/pycubrid/commit/2ec57fe8d9e767e9ace12199d662288900e58a81)) by @yeongseon.
- Enable `TimingStats` with `enable_timing=True` or `PYCUBRID_ENABLE_TIMING=1` to measure connect, execute, fetch and close. ([#54](https://github.com/cubrid-lab/pycubrid/pull/54)) by @yeongseon.

### Performance

- Reduce packet and result metadata allocations, fix short CAS type decoding and retrieve `lastrowid` with the dedicated insert-ID packet. ([#55](https://github.com/cubrid-lab/pycubrid/pull/55)) by @yeongseon.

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
