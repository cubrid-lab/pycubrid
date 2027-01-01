# Releasing pycubrid

## Publisher naming and configuration migration

The package publisher is `.github/workflows/publish.yml`. Its
`publish-production` job uses the `production` GitHub Environment.
Release PR preparation uses `release-please.yml`, tests use `ci.yml`,
and documentation deployment uses `docs.yml` when present.
An optional test-index publisher uses job `publish-test` and environment
`test`; candidate artifact checks require no test-index publication.

Before merging the naming migration, configure `production` with the
existing publisher environment's deployment ref restrictions, protection
rules and applicable settings. Update the registry Trusted Publisher to
authorize this repository, `publish.yml` and `production`, and verify
the saved identity. Keep the previous configuration available until the
replacement is verified. After cutover, verify the normal release and
recovery route before retiring the obsolete configuration.

Merging a reviewed release PR is the only normal way to release `pycubrid`.
Nobody pushes tags or runs a publish workflow by hand, and ordinary PR merges
never deploy. The guarded release procedure is shared with the sibling cubrid-lab
repositories; workflow filenames match each project's registered Trusted
Publisher. This repository uses `publish.yml` with environment `production`.

Key invariants:

- The version is single-sourced from `pycubrid/__init__.py` (`__version__`).
- `CHANGELOG.md` combines curated notes with generated Conventional Commit notes and is the only source of published release notes,
  including the Upgrade notes and the [`RELEASE_POLICY.md`](RELEASE_POLICY.md)
  classification. Upgrade notes and history are preserved by the composer.
- User-facing Release text follows [RELEASE_NOTES_STYLE.md](RELEASE_NOTES_STYLE.md): an impact summary, existing standard sections, readable changes, verified inline human credit and one compare link when a previous tag exists. Review the final extracted `CHANGELOG.md` body, not just the generated release-please PR body.
- A release is decided from git facts on `main`, never from a PR title.
- The workflows never delete PyPI files, never move a tag and never create a
  version that was not merged through a release PR.
- A GitHub Release title is exactly its tag `vX.Y.Z`, drafts included. Release
  notes use the standard `###` sections. Both rules, and the handling of stale
  drafts, are in the "GitHub Release Policy" section of the [release guide](docs/agents/release.md#github-release-policy).

## Release cadence

Aim for **one reviewed release about every two weeks**, provided there are
meaningful user-facing changes or worthwhile fixes ready to ship. This is a
planning cadence, **not** an automatic publishing schedule, a release deadline,
or a reason to generate an empty version. Skip a cycle when nothing warrants
publication; defer a candidate rather than relaxing any test or approval gate.

Critical correctness bugs, security fixes and urgent regressions may justify an
earlier **reviewed** release. Verify the exact candidate contents so an emergency
release does not accidentally include unrelated breaking or unfinished work.
All normal release-policy, compatibility, candidate-validation and publish
controls still apply. In particular, the published Compat retirement notice
and its 28-day minimum are not shortened by the cadence.

`release-please.yml` may continue to prepare/update an open release PR whenever
`main` changes. **The maintainer controls when that candidate is reviewed and
merged**; only merging the reviewed release PR triggers publication. Do not add a
timer, force a version bump, merge a draft/unverified candidate, or push a tag
to meet a calendar date.

## Normal flow

`release-please.yml` prepares a release PR on pushes to `main` or manual dispatch.
Reviewed squash merge starts the unchanged guarded `publish.yml` publisher.
The old `prepare-release.yml` entry point is removed in the same cutover.

### 1. Prepare and regenerate

```bash
gh workflow run release-please.yml
```

The official action is pinned at v5.0.0 commit
`45996ed1f6d02564a971a2fa1b5860e934307cf7` (bundled core 17.6.0).
`always-update: true` forces output even when commit-derived notes are unchanged, so curated-note-only updates and failed composition retries are rebuilt.
Root manifest `.` starts at 1.8.0, bootstrapped from published `v1.8.0`
commit `aaaef71deb4f1475f2f6d0dd9d49b146a6d44366`. This bootstrap SHA is a
first-adoption fallback; later published releases determine the next boundary.
A top-level `last-release-sha`, when present, is a temporary override for an
abandoned version that has no tag (see [Failure and recovery](#failure-and-recovery)).
Python strategy updates `pycubrid/__init__.py` and leaves dynamic
`pyproject.toml` version metadata unchanged. Tags remain `vX.Y.Z`.

Conventional `fix` proposes patch, `feat` minor, breaking changes major
unless a specifically approved, previously deprecated non-core API is retired
through the [Breaking MINOR release](#breaking-minor-release) process. Protected
PEP 249/core API changes still require a MAJOR (apart from the security
exception in `RELEASE_POLICY.md`).
Python strategy also treats `docs` as a patch release; hidden `chore` alone
creates no candidate. Review these proposals against RELEASE_POLICY §7;
commit spelling does not replace compatibility review. A maintainer-approved
Conventional Commit body containing `Release-As: X.Y.Z` overrides a proposal;
remove/correct an erroneous override through a reviewed commit, never by
editing the manifest on main. Historical versions and tags are immutable.

release-please writes linked headings in `RELEASE_CHANGELOG.md`.
`changelog-sections` in `release-please-config.json` maps commit types to the
standard headings: `feat` → Added, `fix` → Fixed, `perf` → Performance,
`docs` → Documentation, `deps`/`revert` → Changed; `ci` → CI, `test` → Tests and
`refactor`/`chore`/`build`/`style` → Changed are hidden, as before, so they still
create no candidate on their own and appear only with a breaking change. The
composer rebuilds canonical `CHANGELOG.md` from the generator's main SHA: it
moves all curated Unreleased text, including Upgrade notes, under the strict
dated `## [X.Y.Z] - YYYY-MM-DD` header and merges the generated notes into the
same standard `###` headings in the standard order (curated entries first,
release-please's `⚠ BREAKING CHANGES` under Upgrade notes), so the candidate
passes `scripts/lint_changelog.py`. Historical notes are copied unchanged.
Generated issue references are written as `, refs [#N](…)`: release-please
17.6.0 turns any `Refs #N` or `Closes #N` trailer in a commit's final footer
block into a reference and renders every reference as `, closes [#N](…)`,
which is false for `Refs`. The rewrite applies only to generated `* ` entry
lines, only right after the commit link, never inside code blocks.
`RELEASE_CHANGELOG.md` keeps the raw generator output; `CHANGELOG.md`, the
publication source, has the rewritten form.
Unknown format or heading, candidate mismatch, invalid date, or stale main fail
closed.
Main is checked before generation, composition and push. The old preparer
script/tests remain as historical offline utilities; they have no workflow
entry point and must not be used to open a second production release PR.

### 2. Freeze, review and validate the release PR

- Before editing candidate notes, add **`autorelease: review`** to the release
  PR (create that label once if absent). The generator checks this label before
  invoking release-please and before pushing composed notes. Wait for any
  in-flight preparation run to finish before editing. Removing the label
  authorizes regeneration; unfrozen branch-only edits can be overwritten.
- Freeze only when the maintainer starts reviewing that candidate for release
  (see [Release cadence](#release-cadence)), not days ahead. A frozen candidate
  is not regenerated, so each later merge to `main` leaves it out of date, and
  branch protection on `main` requires a pull request to be up to date before
  it merges.
  Between releases, keep it unfrozen and merge ordinary PRs normally; once the
  review starts, hold ordinary merges until the release PR merges or the review
  is dropped. An agent may regenerate, freeze, curate and validate a candidate,
  but merging the release PR, which publishes, is the maintainer's decision.
- While unfrozen, put curated Upgrade/policy notes in main's Unreleased section
  through ordinary reviewed PRs. At a fixed main/generated input, composition
  is deterministic; a new upstream generation may change its generated date.
- Check manifest, `__version__`, classification, generated notes and curated
  Upgrade notes together. Do not merge incomplete/uncomposed candidates.
- The release PR body is release-please's raw notes. GitHub reads a
  `, closes [#N](…)` there as a closing keyword and would close issue N on
  merge, even when the commit only said `Refs #N`. Right after release-please
  updates the PR, the **Rewrite generated references in the release PR body**
  step runs the composer from `main` with `--pr-body` and applies the same
  rewrite to the body, with the job's existing `pull-requests: write` token.
  It runs before composition, so a failed composition does not leave the body
  unrewritten; an edit someone makes to the body while that step runs can be
  overwritten. Before merging, confirm that GitHub lists no closing issue the
  release must not close; normally the list is empty:
  `gh api graphql -f query='{repository(owner:"cubrid-lab",name:"pycubrid"){pullRequest(number:<N>){closingIssuesReferences(first:50){nodes{number state}}}}}'`.
  Anything listed (for example a link added by hand in the Development
  sidebar) has to be handled before the merge.
- **Start CI after the final bot update.** A push made with GITHUB_TOKEN does
  not start an ordinary CI run. Check what actually happened at the final head
  (see the [release review checklist](#release-review-checklist)): observed on
  2026-10-16 for candidate #931 (`20162f5`), every `pull_request` workflow
  created a run that ended `action_required` and no check runs exist, which
  means the runs wait for a maintainer, not that CI passed. Start CI with your
  own account: approve the waiting runs where GitHub offers that (the run page
  in the Actions tab), or push a reviewed commit. Close/reopen the candidate
  only when the checklist shows no run at all. No
  PAT/App credential is introduced. Require all usual PR checks at the final
  head and run `make release-check VERSION=X.Y.Z` after edits.

#### Release review checklist

Before merging a release PR, record these in the candidate's PR (one
maintainer comment is enough). A generated candidate is a proposal: generating
it is neither a bug nor approval to release.

1. **Candidate identity.** The release PR number, its base (`main` at the
   generator's SHA) and its final head SHA. Every later item refers to that
   head; evidence for an earlier head is stale, unless the PR's change
   against `main` is identical at both.
2. **CI state at the final head.** For each required check, which of these it
   is, from `gh api repos/cubrid-lab/pycubrid/commits/<head>/check-runs` and
   `gh api "repos/cubrid-lab/pycubrid/actions/runs?head_sha=<head>"`:
   - *missing*: no run and no check run exists for the head;
   - *approval required*: the run exists with conclusion `action_required`;
   - *running* or *queued*;
   - *failed*, *cancelled* or *timed out*;
   - *successful*.

   Only *successful* at the final head counts. The others are not a pass and
   never a reason to loosen a gate, add a PAT, rename the registered
   `publish.yml` or close and reopen the PR without checking first.
3. **Review evidence.** The submitted review of the final head that the
   repository requires, and the disposition of every finding.
4. **Impact classification.** What actually changed for users since the last
   published tag: public API, behavior, dependencies and supported versions,
   classified under [`RELEASE_POLICY.md`](RELEASE_POLICY.md) (not by commit
   type alone). The curated Upgrade notes match that classification.
5. **Release purpose.** Whether there is a user-facing reason to publish now.
   A candidate with only documentation or internal changes may stay pending;
   a documentation-only release is still possible when it helps users (for
   example, corrected install or safety instructions).

After the merge, the release is complete when the publisher evidence shows
both publication and post-publication verification for the same tag, release
SHA and version:

- the `publish.yml` run at the merge SHA (or a `resume` dispatch for that
  tag) reports `published and verified`; or
- that run reports `published; post-release verification failed`, and a later
  [`verify-only` dispatch](#recovery-dispatch-the-only-manual-entry-point) for
  the same tag reports `verification only of vX.Y.Z: success`. Such a recovery
  run can come from a newer workflow commit; its summary has no artifact
  hashes or publication URLs, so pair it with the original run's.

Record from those summaries (do not rebuild or re-verify by another tool):
the tag and the SHA it points at, the exact package version, the verified
wheel file name and SHA-256 and the PyPI and GitHub Release URLs (from the
publishing run), and the successful cookbook verification run. Any other
final state is not a completed release: follow
[Failure and recovery](#failure-and-recovery). A version that will not be
published is recorded there as abandoned, never as released. `main` showing a
different version than the latest published release is a normal development
state, not something to fix by tagging.

### Breaking MINOR release

Use this only for a **specific, maintainer-approved change to a non-core
project extension** under [`RELEASE_POLICY.md` §3](RELEASE_POLICY.md#project-extension-changes-in-a-minor-release),
or for an optional Compat retirement under its
[stricter published-warning rule](RELEASE_POLICY.md#deprecation-based-retirement-in-a-minor-release).
The protected PEP 249 / DB-API core cannot use this route. A published
extension is not eligible merely because PEP 249 does not list its name:
its classification, real callers, alternatives, migration and impact must be
reviewed in its own issue **before implementation**. There is no fixed
28-day notice for ordinary extensions; Compat retirement retains its
published 28-day minimum. All existing tests and release gates still apply.

**Before the breaking release,** record the extension-specific decision,
consumer impact, migration guidance, reason for any skipped early warning,
and target MINOR in its issue. For **Compat retirement**, additionally record
all the previously promised facts in its `breaking-change` issue:

- the **published** warning release, and its notice start from PyPI:
  `curl -s https://pypi.org/pypi/pycubrid/X.Y.Z/json | jq -r '.urls[].upload_time_iso_8601'`
  (use the earliest value; apply the restart rules for yanked/corrected releases);
- the earliest release-PR merge date: notice start plus **at least 28 calendar
  days**, as required for Compat only;
- the target version: the next MINOR after the latest published release.
  Merge the change only when ready to ship, because every later candidate
  retains the break until it is released.

**Keep the break visible and pin the version.** The removal keeps its `!`, and its
commit message has both footers:

```text
feat(compat)!: remove the pycubrid.compat namespaces

BREAKING CHANGE: pycubrid.compat is removed; see the migration guide.
Release-As: X.Y.0
```

Without `Release-As`, release-please proposes `2.0.0`. Do not remove `!` or
`BREAKING CHANGE` to get a MINOR: that hides the break from the generated notes.
The above is the Compat example, **not** blanket approval for any other
extension. Use a change-specific commit title and footers only when that
extension's independently reviewed decision and practical migration plan
are complete. The strict published-warning/28-day clock still applies to
Compat. Updating policy text or README alone does not authorize any specific
breaking API change.
Do not edit `.release-please-manifest.json` on main. Keep the pull request at **one
commit** carrying both footers, and do not retype the message at merge: nothing
checks a squash message edited there. A squash of several commits ends in the commit
list and a `Co-authored-by` block, so `Release-As` is no longer in the final footers
and release-please proposes `2.0.0`, whichever commit carried it. Squash any fixup
commit into the one commit before merging, and confirm the release PR says `X.Y.0`.

Pinned release-please 17.6.0 behaves as follows (`scripts/check_release_please.cjs`
covers the first and last-added rows; the rest were measured against the same core for #1124):

| Commits since the last release | Result |
|---|---|
| `feat!` with `BREAKING CHANGE` and `Release-As: 1.20.0` | `1.20.0`, with `⚠ BREAKING CHANGES` in the notes |
| The footers in either order, in separate blocks, or above a `Co-Authored-By` trailer | `1.20.0` |
| The same `feat!` without `Release-As` | `2.0.0` |
| Another commit on main, older or newer, carries `Release-As: 1.20.0` | `1.20.0` for the whole candidate |
| One squashed pull request of several commits, with `Release-As` in the commit list | `2.0.0` |
| Two commits carry different overrides | The newest wins |

Because an override applies to the whole candidate, a later `feat!` on top of it
stays MINOR without any warning. Reviewing a candidate that has an override
therefore includes reading every commit in it for another breaking change.

**Review the candidate.** In addition to the
[release review checklist](#release-review-checklist), confirm and record:

1. The manifest, `__version__` and CHANGELOG all say the intended `X.Y.0`, not
   `2.0.0`. If the candidate says anything else, correct the override with a
   reviewed commit; do not edit the release PR's version.
2. For Compat, the candidate's merge date is on or after the recorded
   earliest allowed date. For other extensions, the individually approved
   user-notice and migration requirements are satisfied.
3. `compat-check` passes because `api-baseline.json` carries the reviewed
   API diff. Audit each removed or changed entry against the **specific**
   approved extension/Compat scope; an unrelated change
   or any protected PEP 249/core break stops the release. A green baseline
   check does not independently approve the change.
4. The curated Upgrade notes call this an intentional breaking MINOR release, link
   the migration guide and disclose the automatic-upgrade risk.
5. A clean install of the built wheel still passes the ordinary sync and async
   smoke checks, as the existing candidate verification requires.

An override that is wrong or no longer wanted is corrected through a reviewed
commit, as above. Historical versions, tags and release notes stay immutable.

### 3. Squash-merge and next-candidate lifecycle

Merge only the reviewed candidate. Git version facts, rather than its title,
start `publish.yml`. release-please is **PR-only** (`skip-github-release: true`);
it cannot tag, create a Release or publish to PyPI.

Before another generation, `reconcile_release_labels.py` changes a merged PR
from `autorelease: pending` to `autorelease: tagged` only when the manifest at
its merge SHA matches a published nondraft GitHub Release, the dereferenced
tag points at that SHA, and a successful `publish.yml` run at that SHA has
both **Tag, GitHub Release and PyPI** and **Require a verified release** jobs
successful. A dry run or partial publication cannot clear pending. Until
publication completes, upstream release-please blocks a subsequent candidate.
If preparation happened before the publisher finished, dispatch preparation
again after success. A publisher that failed or never ran turns preparation
red; see [When preparation is blocked](#when-preparation-is-blocked). Recovery runs dispatched at a different workflow head
are intentionally not automatically reconciled: after checking the release
summary, exact tag SHA, artifact hashes and cookbook success, a maintainer
may apply tagged/remove pending manually. Never clear pending merely to
unblock automation while verification is failing; the only exception is a
deliberately abandoned version (see [Failure and recovery](#failure-and-recovery)).

### Offline migration validation

Install upstream outside this Python repository, without lifecycle scripts:

```bash
npm install --prefix /tmp/release-please-check --ignore-scripts release-please@17.6.0
node scripts/check_release_please.cjs /tmp/release-please-check/node_modules/release-please
python scripts/compose_release_changelog.py --base-changelog CHANGELOG.md \
  --generated-changelog /tmp/pycubrid-release-please-candidate/RELEASE_CHANGELOG.md \
  --version 1.9.0 --output /tmp/pycubrid-release-please-candidate/CHANGELOG.md
pytest tests/test_compose_release_changelog.py tests/test_reconcile_release_labels.py \
  tests/test_release_workflows.py tests/test_release_detect.py tests/test_release_summary.py \
  tests/test_pypi_duplicate_guard.py tests/test_check_release_title.py \
  tests/test_extract_release_notes.py tests/test_lint_changelog_subsections.py \
  tests/test_release_please_config.py -q
```

The upstream check parses the real manifest/config and invokes the pinned
upstream Python strategy/updaters against synthetic commits and read-only
local SCM. It verifies fix/feature/breaking/docs/perf/hidden-chore/ci/test/refactor/override
behavior and the standard `###` heading each releasable commit type produces,
and writes an actual generated candidate into `/tmp`; it never calls GitHub
or publishes. This proves strategy/file generation, not authenticated live
GitHub PR creation, repository settings or a full broker matrix. Test-generated
1.9.0 is a fixture, not the approved next release version. The existing full
publisher dry-run evidence below covers unchanged publisher code only.
Fresh wheel/sdist metadata/install smoke and the full live matrix remain
required publisher gates. Since cubrid-cookbook-python#240 the cookbook also
verifies the unpublished `release-dist` wheel of the run (`verify-candidate`)
before `publish`, in addition to the published version afterwards.

### 4. Automatic release (`publish.yml`)

Every push to `main` runs the cheap **detect** job
(`scripts/release_detect.py`). It is a release only when all of these hold at
the pushed commit:

1. `__version__` differs from the first parent,
2. the version is `MAJOR.MINOR.PATCH` and `CHANGELOG.md` has a dated
   `## [X.Y.Z] - YYYY-MM-DD` section,
3. tag `vX.Y.Z` does not exist, or already points at this commit (resume).

Otherwise the run ends with **"no release"** (an ordinary merge shows
`__version__ unchanged (…) compared with the first parent`). A version change
without a dated section, or with a tag at another commit, also ends as "no
release" and adds a warning annotation.

For a release, the jobs run in one workflow run, pinned to the merge commit SHA
and chained with explicit `needs:` (tags and Releases created with
`GITHUB_TOKEN` start no other workflow):

| Job | What it does |
| --- | --- |
| `consistency` | `make release-check VERSION=X.Y.Z` at the SHA: `__version__`, CHANGELOG lint and dated section, `build` + `twine check`. |
| `matrix` | The full Python × CUBRID matrix, TLS, EUC-KR and version-differential lanes, and the Python 3.11/3.15 offline suite with the 95% coverage floor (`offline-endpoints`), and copies of the `ci.yml` `lint`, `typecheck`, `compat-check` (public API) and `repo-tooling-tests` jobs (#750): `integration-full.yml` called through `workflow_call` at the SHA. Its `full-matrix-result` job fails unless every one of these jobs succeeds. |
| `build` | Builds the wheel and sdist **once**, `twine check`, wheel/sdist install smoke tests, extracts the release notes (the CHANGELOG section byte for byte plus one `**Full Changelog**` link to the previous CHANGELOG version; none for the first release or when the section already has a compare link), generates the SPDX SBOM and records SHA-256 hashes. Artifacts `release-dist` and `release-meta` are kept for 14 days. |
| `verify-candidate` | Calls the same pinned cookbook smoke test in **candidate mode** before anything is published: `mode: candidate`, `candidate_artifact: release-dist`, `candidate_hashes` = the `build` job's `sha256` output, `candidate_source_sha` = the release SHA, and `request_id: pycubrid-rc-vX.Y.Z-<run id>` (no run attempt, so `gh run rerun --failed` replaces only the failed cells). The cookbook checks the artifact's file set and every SHA-256, installs only that wheel and runs the release smoke on it. It runs after every successful build, `resume` included; there is no skip. |
| `require-candidate` | Fails unless the call succeeded and its outputs report `status == success`, `evidence == candidate artifact`, `installed_version == requested_version == X.Y.Z` and `candidate_sha256` equal to the wheel's entry in the `build` job's `sha256` map. It also downloads the candidate report `release-candidate-verification-<request_id>` of this run (the download itself must succeed; a failed one does not stop the check, so every failed reason is listed) and requires it to name this package, `request_id`, version, run and calling repository, the artifact `release-dist`, the release commit as `source_sha`, exactly the `build` job's file map, and the same verified wheel and digest. Every value reaches the check through `env:` or the downloaded file, never through shell interpolation. It holds no permission. `publish-production` needs this job. |
| `publish-production` | In the `production` environment: checks `dist/` and `release-meta/` against the `build` job outputs `sha256` and `meta_sha256` (`scripts/verify_dist.py`: exact file set, every digest) and re-checks `SHA256SUMS`, creates the annotated tag `vX.Y.Z` at the SHA (or accepts one already there), creates a **draft** GitHub Release titled exactly `vX.Y.Z` with the notes and `sbom.spdx.json` (an existing Release found on resume must already carry that title, or the job fails closed; it is never renamed), uploads the same artifact to PyPI through `scripts/pypi_duplicate_guard.py` and Trusted Publishing (OIDC), then publishes the Release. |
| `verify-cookbook` | Calls the cookbook smoke test (`smoke-test.yml` of cubrid-cookbook-python) as a **reusable workflow** with `package=pycubrid`, `version=X.Y.Z` and a `request_id`; its jobs run inside this release run. |
| `require-cookbook` | Fails unless the called workflow succeeded and its outputs report `status == success` with `installed_version == requested_version == X.Y.Z`. |
| `summary` | Always runs; one table with SHA, tag, version, artifact hashes, matrix result, candidate verification, PyPI and Release URLs, cookbook run and the final state. |

Only `publish` has write access (`contents: write` for the tag and Release,
`id-token: write` for PyPI); every other job reads (`require-candidate` and
`require-cookbook` hold no permission at all). `publish` runs only when
`consistency`, `matrix`, `build` and `require-candidate` all succeeded
in this run (`!cancelled()` plus each explicit result). It uploads the same
`release-dist` bytes this run's cookbook candidate call verified, never another
build's: the trust anchor is the `build` job's outputs, which no later job of
the run can change, not the artifacts.

#### Candidate verification (before publish)

`verify-candidate` uses the candidate mode of the cookbook's release
verification contract
([`docs/internal/rc-verification-design.md`, section 13](https://github.com/cubrid-lab/cubrid-cookbook-python/blob/main/docs/internal/rc-verification-design.md#13-implemented-cookbook-contract-c1-c2)):

```yaml
uses: cubrid-lab/cubrid-cookbook-python/.github/workflows/smoke-test.yml@<40-hex cookbook main commit> # main
with:
  package: pycubrid
  version: X.Y.Z
  request_id: pycubrid-rc-vX.Y.Z-<run id>
  mode: candidate
  candidate_artifact: release-dist
  candidate_hashes: <build job sha256 output>
  candidate_source_sha: <release SHA>
```

The jobs appear as `Cookbook candidate verification / …` in the release run
and upload `release-candidate-part-…` parts and the report
`release-candidate-verification-<request_id>`, so they never mix with the
post-publication report. The cookbook fails before any install on a missing
or extra file, a wrong digest, a wheel of another package or version, or a
corrupt wheel, and after installing when the wheel was replaced by another
copy. The other drivers come from PyPI, so a candidate that needs an
unpublished release of another cubrid-lab package fails here: release
dependent packages one after the other.

The candidate gate is never skipped once `build` succeeded, whatever the tag
state. Builds are not reproducible (the same commit gives a wheel with another
SHA-256), so a `resume` dispatch, which rebuilds, must verify its own bytes
before it can upload them. To finish a partial publish with the bytes that
were already verified, use `gh run rerun <run-id> --failed` of the **same**
run within the 14-day artifact retention: it keeps the earlier `build`,
`verify-candidate` and `require-candidate` results and the same `release-dist`
artifact, and only re-runs what failed. A `verify-only` dispatch builds
nothing and publishes nothing, so it has no candidate.

#### Cookbook verification

`verify-cookbook` (after `publish`, with `mode` unset) uses the release verification contract of
[cubrid-cookbook-python](https://github.com/cubrid-lab/cubrid-cookbook-python/blob/main/CONTRIBUTING.md)
("Calling the smoke test from a release workflow"):

```yaml
uses: cubrid-lab/cubrid-cookbook-python/.github/workflows/smoke-test.yml@<40-hex cookbook main commit> # main
with:
  package: pycubrid
  version: X.Y.Z
  request_id: pycubrid-vX.Y.Z-<run id>-<run attempt>
```

The cookbook jobs (`Cookbook release verification / Smoke Tests (CUBRID 11.2)`,
`… (CUBRID 11.4)`, `Cookbook release verification / Smoke Tests (CUBRID 11.4, Python 3.11)`
and `… / Release verification report`) run as jobs of the
release run with its own `GITHUB_TOKEN`: the calling job grants only
`contents: read`, and **no token, secret or polling** is involved. They install
exactly `pycubrid==X.Y.Z` from PyPI (with a bounded retry for publication
delay, never a fallback to the latest release) and upload the report artifact
`release-verification-<request_id>` to the release run. The called workflow's
outputs `status`, `requested_version`, `installed_version` and `artifact` are
checked by `require-cookbook` and shown in the summary. A failed or cancelled
called workflow is a failed verification.

The verification now waits up to 10 minutes for PyPI to serve the exact version before installing, and reports what PyPI served if it times out.

The release verification report needs all three cells (CUBRID 11.2 / Python 3.12,
CUBRID 11.4 / Python 3.12 and CUBRID 11.4 / Python 3.11) to succeed; a missing or
failed cell fails the report and therefore the verification.

`verify-candidate` and `verify-cookbook` use the **same** pin; the release
workflow tests require one SHA for every `smoke-test.yml@` reference. The pin
is a full commit SHA of the cookbook's `main` branch. Dependabot
(`github-actions` ecosystem) updates it: the cookbook's version tags do not
contain the pinned commit, so Dependabot proposes the newest `main` commit.
To bump it by hand, replace the SHA with the current
`gh api repos/cubrid-lab/cubrid-cookbook-python/commits/main --jq .sha` and keep
the `# main` comment.

#### Final states in the summary

| Final state | Meaning |
| --- | --- |
| `no release: …` | Ordinary push; nothing ran after `detect`. |
| `failed before publish in <job> …` | `consistency`, `matrix`, `build` or `require-candidate` failed. No tag, no Release, no upload. |
| `publish failure; … may be partial` | Failed inside `publish`; see recovery below. |
| `published and verified` | Done. |
| `published; post-release verification failed` | On PyPI, but the called cookbook workflow failed or was cancelled, or its outputs do not report `status == success` with `installed_version == X.Y.Z`. |
| `dry run …` / `verification only …` | Recovery dispatch results (below). |

## Failure and recovery

| Situation | What happened | What to do |
| --- | --- | --- |
| `detect` says "no release" on a release merge | Version unchanged, CHANGELOG section not dated, or the tag exists at another commit (see the warning). | Fix through a new PR. If the tag is at another commit, that version is taken: prepare `X.Y.(Z+1)`. |
| `consistency`, `matrix` or `build` failed | Nothing published; no tag, no Release. | Transient (flaky lane, runner error): `gh run rerun <run-id> --failed`. Real defect at that commit: `X.Y.Z` stays unpublished. Fix it in a normal PR (no version change, so no release), unblock preparation (see "A merged `X.Y.Z` is abandoned" below), then prepare `X.Y.(Z+1)`; in that release PR fold the unpublished `## [X.Y.Z]` entries into the new section. A skipped version number on PyPI is harmless. |
| A merged `X.Y.Z` is abandoned (it will not be published) | The merged release PR stays `autorelease: pending`, so reconciliation reports it as blocked (or release-please aborts while it is still in progress) and no newer candidate can be prepared. | Record on the release PR why `X.Y.Z` is abandoned, then remove `autorelease: pending` from it. Do **not** add `autorelease: tagged`: nothing was published. Merge the fix. Then set the base, because `X.Y.Z` has no tag: release-please cannot find it as a release, falls back to `bootstrap-sha` and lists every commit since then again, including `feat` commits that already shipped (cubrid-lab/sqlalchemy-cubrid's abandoned 1.11.1 first produced a 1.12.0 candidate this way, refs cubrid-lab/sqlalchemy-cubrid#910). Through a normal PR, set the top-level `last-release-sha` in `release-please-config.json` to the full 40-character `X.Y.Z` merge SHA; release-please 17.6.0 stops collecting commits at exactly that SHA, with or without a tag. Use the `X.Y.Z` merge, not the last published tag: the composed `## [X.Y.Z]` section already lists every releasable commit up to that merge, so an earlier base would list them twice. Then dispatch **Prepare release**. The next version is computed from the commits after the `X.Y.Z` merge (normally `X.Y.(Z+1)`; a `feat` gives `X.(Y+1).0`, and hidden types alone open no candidate). In that release PR fold the unpublished `## [X.Y.Z]` entries into the new section; the composer does not do this, so apply `autorelease: review` first and edit the branch as in [Freeze, review and validate the release PR](#2-freeze-review-and-validate-the-release-pr). After the next release is published and verified, **Prepare release** reports the override obsolete and stops; remove `last-release-sha` through a normal PR (see [Baseline override lifecycle](#baseline-override-lifecycle)). The newer release commit is reached first, so the override is already inert by then; removing it keeps a later recovery from starting from a stale base. |
| `verify-candidate` or `require-candidate` failed | Nothing published; no tag, no Release. The cookbook rejected the built wheel, or the call failed, was cancelled or reported other bytes. | Read the candidate report artifact (`release-candidate-verification-<request_id>`). Infrastructure flake (runner, Docker, CUBRID start): `gh run rerun <run-id> --failed`; `build` is not re-run, so the same artifact and digests are verified again under the same `request_id`. A driver defect: as for a real defect above, abandon `X.Y.Z` and release the fix as the next version. A cookbook defect: fix the cookbook, bump the pin through a PR, then abandon `X.Y.Z` and release the next version (an untagged `resume` of `X.Y.Z` is not supported yet). |
| `publish` failed (tag/Release/PyPI error, partial upload) | The tag and a draft Release may exist; PyPI may hold some files. | `gh run rerun <run-id> --failed` of the **same** run. It reuses the verified artifact, accepts the tag at the same SHA, reuses the draft Release, and the duplicate guard drops files PyPI already serves byte for byte. |
| `publish` fails with `the title must be exactly 'vX.Y.Z'` | The existing Release for the tag (draft or published) has another title. | Fix only the title by hand, keeping notes, assets, published and prerelease state; for a draft, resend `tag_name` (`gh api -X PATCH repos/cubrid-lab/pycubrid/releases/<id> -f name=vX.Y.Z -f tag_name=vX.Y.Z`). Then rerun. Never delete or recreate the Release or the tag. |
| release-please preparation fails with `unsupported generated section` | The composer met a generated heading outside the standard list, for example from a breaking commit of a type that `changelog-sections` does not map (`foo!:`). | Add the commit type to `changelog-sections` in `release-please-config.json` with a standard section (hidden if it should not create a release by itself) through a reviewed PR, then regenerate. |
| Same version rebuilt (new run instead of rerun) | The rebuild's bytes differ from files already on PyPI. | The guard fails on the hash mismatch, by design. Use `rerun --failed` within the 14-day artifact retention; otherwise treat it as a broken release. |
| `verify-cookbook` or `require-cookbook` failed | **Published**; the cookbook verification failed, was cancelled or did not start. | Fix the cause. If the cookbook call itself (`verify-cookbook`) failed or was cancelled, `gh run rerun <run-id> --failed` re-runs it with a new `request_id` (a new run attempt). If the call succeeded but `require-cookbook` rejected its outputs, `--failed` only re-runs that gate against the same outputs; in that case, or if the call never started, use the `verify-only` dispatch below, which requests a new cookbook run. Never republish. |
| Broken release on PyPI | Versions are immutable. | Yank it on PyPI (project settings → Releases → Yank) and release `X.Y.(Z+1)` through a new release PR. Never delete a version or move a tag. |

The duplicate guard (`scripts/pypi_duplicate_guard.py`) reads
`https://pypi.org/pypi/pycubrid/X.Y.Z/json` and compares each file in the
verified `dist/` with the file PyPI serves under the same name: not on PyPI
(HTTP 404) → uploaded; same SHA-256 → skipped; different SHA-256, a PyPI file
the build did not produce, or PyPI unreachable → the job fails and nothing is
uploaded. Only an explicit "every file already on PyPI" skips the upload step.
If PyPI's JSON API lags right after an upload and does not list a file yet,
that file goes to the upload step, which is still safe: PyPI answers a
byte-identical re-upload of an existing filename with success and rejects
different bytes with `400 File already exists`. Before treating that rejection
as a broken release, re-query `https://pypi.org/pypi/pycubrid/X.Y.Z/json` and
compare the published SHA-256 with the run's `SHA256SUMS` (artifact
`release-meta`): a match means the file is fine and `gh run rerun --failed`
completes the release; a mismatch is a broken release.

### When preparation is blocked

While a merged release PR stays `autorelease: pending`, upstream release-please
only logs "There are untagged, merged release PRs outstanding - aborting" and
opens no new release PR. To keep that from passing silently,
`reconcile_release_labels.py` (the first step of **Prepare release**) classifies
every pending PR it could not mark tagged, using the newest `publish.yml`
run at the merge SHA:

| State | When | Prepare release run |
| --- | --- | --- |
| In progress | Any publisher run at that SHA is queued, waiting or in progress (including a re-run of an older run), or the merge is under 2 hours old (`PUBLISHER_START_GRACE`) and no run exists yet. | `::notice::`, stays green. Dispatch preparation again after the publisher succeeds. |
| Blocked | All runs are completed and the newest concluded with anything other than `success`; it succeeded but the publication proof is missing; no run exists 2 hours or more after the merge; or the run state cannot be read. | `::error::` and a step-summary section with the PR number, merge SHA, run URL, conclusion and recovery; the run fails, so release-please is skipped (it would abort anyway). |

The error includes the `rerun-failed-jobs` command only for `failure`,
`cancelled` and `timed_out`; other conclusions (for example `action_required`)
need a look at the run first. For "succeeded but not proven", the proof read
itself may have failed transiently: if the run summary shows a complete
publication, re-run Prepare release. Every error ends with "If recovery ran as
a dispatch at another SHA, label the PR manually per RELEASING.md."

A red Prepare release run with "Release preparation is blocked" therefore
means: a release was merged, and its publication is not proven. To recover:

1. Open the run URL from the message and find the failed job; fix the cause
   (for example a cookbook or PyPI CDN lag).
2. For a failed, cancelled or timed-out run, re-run its failed jobs with
   `gh api -X POST repos/cubrid-lab/pycubrid/actions/runs/<id>/rerun-failed-jobs`
   (the same as `gh run rerun <id> --failed`), or follow the matching row in
   the table above (`verify-only` dispatch, or abandoning `X.Y.Z` and preparing `X.Y.(Z+1)` for a
   real defect).
3. When the publisher run at the merge SHA is green, dispatch **Prepare
   release** again. Reconciliation marks the PR tagged and release-please opens
   the next candidate. If you abandoned `X.Y.Z` instead, skip this step: there
   is no green run to wait for and the PR must not be tagged; follow the
   abandoned-release row (remove `autorelease: pending`, merge the fix, set
   `last-release-sha` to the abandoned merge SHA, then dispatch).

If no publisher run exists, check whether the push started `publish.yml`
and what `detect` decided. If recovery ran as a dispatch at another SHA
(`resume` or `verify-only` from the current `main` head), the run at the merge
SHA stays failed and the PR stays blocked: label it manually (add
`autorelease: tagged`, then remove `autorelease: pending`) only after the
checks in step 3 of the normal flow.
The script never relabels a blocked PR, reruns or dispatches anything; never
clear `autorelease: pending` just to turn the run green; the only exception is a
deliberately abandoned version (see the recovery table above). The 1.10.0 release
(PR #709) is the reference case: its publisher run failed in cookbook
verification after PyPI publication and preparation stayed silently green
until its failed jobs were re-run.

### Baseline override lifecycle

The same reconciliation step checks a top-level `last-release-sha` in
`release-please-config.json` on every **Prepare release** run (#969, mirrored
from cubrid-lab/sqlalchemy-cubrid#945). Nothing is edited: the step never
changes the configuration, a tag or a label.

| State | When | Prepare release run |
| --- | --- | --- |
| None | No `last-release-sha` is configured. | Nothing reported. |
| Active | The SHA is a full 40-character commit on `main` and the squash merge of a release PR (`release-please--branches--main…`) with neither `autorelease: pending` nor `autorelease: tagged`, a recorded abandonment (a comment by a person containing "abandon"; up to 1000 comments are read, more is unresolved), and no `vX.Y.Z` tag for the version in its manifest. No later release containing it is proven yet; a merged replacement that is still publishing or only partly published stays active. | `::notice::` naming the abandoned version and release PR; preparation continues. |
| Obsolete | A later published GitHub Release whose tag commit contains the SHA passes the same publication proof as the pending transition (published Release, tag at the merge commit, successful `publish.yml` with publication and cookbook verification), or, after a recovery dispatch at another SHA, its release PR merged at the tag commit carries the `autorelease: tagged` label a maintainer set after verifying the release. | `::error::`, the run fails before release-please. |
| Blocked | The SHA is malformed, not on `main`, not a release merge, still `autorelease: pending`, already published or tagged, has no recorded abandonment, or any of these facts cannot be read (an API error is "unresolved", never "absent"). | `::error::`, the run fails before release-please. |

The release maintainer who set the override owns its removal. When the run
reports **obsolete**, open a normal PR that only deletes `last-release-sha` from
`release-please-config.json`, link the abandoned release PR and the verified
replacement's publisher run in its body, and dispatch **Prepare release** after
it merges. The newer release is found first, so removing the override does not
change which commits the next candidate lists. Leaving it in place does: if a
later version is abandoned too, a stale override silently lists commits that
already shipped (cubrid-lab/sqlalchemy-cubrid#945 records the pinned-core
sequence), which is why preparation stops until it is removed. A new
abandonment needs a new override at its own merge SHA, set by the same
procedure as the abandoned-release row above.

### Correcting a published Release body

A published Release body is corrected only through the review-gated, body-only
procedure in [`HISTORICAL_RELEASE_BODY_REPAIRS.md`](HISTORICAL_RELEASE_BODY_REPAIRS.md);
never edit it by hand.

### Recovery dispatch (the only manual entry point)

`publish.yml` has one `workflow_dispatch` with an `action` input. It never
creates a new version, never moves a tag and never deletes anything.

| `action` | Allowed when | Runs |
| --- | --- | --- |
| `resume` | Dispatched from `main`; tag `vX.Y.Z` exists; its commit is on `main`; `__version__` and a dated CHANGELOG section at that commit equal `X.Y.Z`. | consistency → matrix → build → publish-production → verify at the tag commit (the rebuilt wheel goes through the candidate gate like any other build). For an interrupted release whose run can no longer be rerun (for example the artifacts expired before anything reached PyPI). A rebuilt file that differs from one already on PyPI fails the guard. |
| `verify-only` | Same conditions as `resume`. | Only `verify-cookbook`, `require-cookbook` and `summary` for the already-published version, through the same reusable cookbook workflow. |
| `dry-run` | Any branch; `X.Y.Z` must equal `__version__` at the dispatched commit and have a dated CHANGELOG section. | consistency → matrix → build → verify-candidate → require-candidate, **no** tag, Release or upload (`publish-production` needs `detect`'s `publish == true`, which a dry run never sets, and the `production` environment allows only `main`). The cookbook verifies the wheel this run built; the post-publication `verify-cookbook` does not run. |

```bash
gh workflow run publish.yml -f action=resume -f version=X.Y.Z
gh workflow run publish.yml -f action=verify-only -f version=X.Y.Z
gh workflow run publish.yml --ref <branch> -f action=dry-run -f version=X.Y.Z
```

### Dry-run evidence

Before dispatching, audit `gh run list -R cubrid-lab/pycubrid --workflow=publish.yml`
for an existing `dry-run`/`resume`/`verify-only` run at the current `publish.yml`
revision (including `scripts/release_detect.py`, `scripts/release_summary.py`
and the other scripts the jobs check out from the workflow's own commit): a
run against an older revision of those scripts does not cover code paths
changed since. An ordinary push whose `detect` finds "no release" (`build`,
`matrix`, `publish` and `verify-cookbook` all `skipped`) proves detection
only, not the full dry-run path below.

The following historical dry-run evidence used the former `release.yml`
filename. It predates the rename to the earlier `publish-pypi.yml` identity
and does not prove an upload through that identity.

Last full dry run: [run 36862670587](https://github.com/cubrid-lab/pycubrid/actions/runs/36862670587),
dispatched `-f action=dry-run -f version=1.8.0` from `main` at commit
[`bf53d2c`](https://github.com/cubrid-lab/pycubrid/commit/bf53d2ca45290533ad8d6b47cbb54c4a9ba533c5)
(workflow file and scripts unchanged since
[`45f3374`](https://github.com/cubrid-lab/pycubrid/commit/45f3374b4cfa9d191316c935b3801e827aa94b1b),
#548, which updated `scripts/release_summary.py` after
[`834ae96`](https://github.com/cubrid-lab/pycubrid/commit/834ae96e8612dcaf2b3dd4dde08db4eac1fc440b)/#546
first wired the cookbook call into `release.yml`). No earlier recorded run
had exercised the full path: the only prior
run, [36778024615](https://github.com/cubrid-lab/pycubrid/actions/runs/36778024615),
was an ordinary push on which `detect` found "no release", so `consistency`,
`matrix`, `build`, `publish` and `verify-cookbook` were all skipped.

Job conclusions for 36862670587: `detect` success (mode `dry-run`, tag
`v1.8.0` reported `different` — it already exists at the published commit,
untouched by this dry run), `consistency` success, `matrix` (full
compatibility matrix) success, `build` success, `publish` **skipped** (no
tag, Release or PyPI upload — verified: nothing changed on PyPI or in this
repository's tags/Releases), `verify-cookbook` success, `require-cookbook`
success (installed `1.8.0` == requested `1.8.0`), `summary` success with
final state `dry run passed; nothing published; cookbook verification
success`.

Build artifact SHA-256 (built fresh by this run and uploaded only as the
14-day `release-dist` run artifact, never to PyPI; recorded here as
dry-run evidence):

```
d1c32a3ea22d0be2e52345976c0d30e280347260305d16b726dc342b9cc01ca6  pycubrid-1.8.0-py3-none-any.whl
c13207dae94aaf239bc84325ae0bfe986c5123b3dc00b841e39a630bedcbd04e  pycubrid-1.8.0.tar.gz
```

**Limit (before the candidate gate):** the `build` job's own smoke tests do install the freshly built
wheel and sdist into clean virtual environments and check their imports and
metadata, so a passing dry run proves the fresh artifacts install cleanly.
What it does not prove is that those fresh artifacts pass the cookbook
suite: `verify-cookbook` on a `dry-run` installs the already-published
`pycubrid==1.8.0` from PyPI (the cookbook's release verification contract
only ever installs from PyPI), never the wheel this dry run just built.
Only `publish` followed by its own `verify-cookbook` verified the newly
built artifact through the cookbook. Since the candidate gate, a dry run
verifies the freshly built wheel through the cookbook (`verify-candidate`)
instead of the published version. A dry run never reaches `publish`, so the
`scripts/verify_dist.py` steps first run on a real release; they run before the
tag step, so a failure there leaves nothing tagged or uploaded.

## Repository settings this relies on

- Squash merge only; the PR title becomes the commit title.
- Settings → Actions → General: "Allow GitHub Actions to create and approve
  pull requests" (for `release-please.yml`).
- Environment `production`: deployment branches limited to `main`; PyPI Trusted
  Publisher for `cubrid-lab/pycubrid`, workflow `publish.yml`, environment
  `production` (<https://pypi.org/manage/project/pycubrid/settings/publishing/>).
- No secret for the cookbook verification: the smoke test runs as a reusable
  workflow inside the release run.
- No tag protection rule that blocks `github-actions[bot]` from creating
  `v*` tags.
