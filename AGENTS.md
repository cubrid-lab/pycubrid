# AGENTS.md

## Pull request preparation and writing

- Before starting, verify the repository's current default branch (`main`), the owning issue/assignee, and existing open or recently merged PRs. Keep one coherent, independently reviewable change; coordinate overlap instead of duplicating work or rewriting a contributor's branch.
- Open ready PRs against the current default branch. A maintainer-approved release/backport or other integration branch is an explicit, documented exception. If work depends on an unmerged PR, keep it local or draft, name the prerequisite, and rebuild/rebase on the updated target after it merges (including squash merges); check the actual diff and rerun applicable final-head checks before requesting review.
- Follow this repository's existing PR title convention. Describe the concrete behavior or outcome in plain English, not a vague update, internal task ID, unexplained acronym, or agent narration.
- Write a concise, self-contained body: problem and before/after behavior, why the approach is needed, focused changes and non-goals, related issue/acceptance criteria and dependencies, and user-facing compatibility/risk when relevant. Use a closing keyword only when the change actually completes its linked issue.
- Report commands actually run, observed results (including failures/skips), applicable versions and final-head CI links; identify unrun checks and remaining limitations. Distinguish offline/mock checks from real system evidence. Never invent test, review, or approval results, or mark pending work complete. Disclose material agent involvement and actual human verification without generated boilerplate.
- For feature proposals, claimed gaps or significant design changes, separate observed behavior from inference. Test the strongest plausible existing alternative or counterexample, using the actual supported environment for environment-dependent claims where feasible. Prefer the least new contract; stop implementation and correct the issue if its premise is disproved.
- For maintainer-directed changes that add a stable public contract, runtime dependency, or material compatibility/support commitment, record the user need, alternatives, continuing maintenance cost and an explicit local product decision before implementation. Triage or green CI is not product approval; research is not implementation authorization. This does not restrict human-led outside contributors from proposing changes under local contribution rules or add a blanket approval gate for ordinary fixes.
- For a bug fix, include the minimal reproduction and a durable regression check when feasible, or explain why not. Report the environment and classify product, upstream/server or environment limitations; do not hide failures through broad skips or suppressions. For claims about another project, link its evidence as context; keep acceptance, validation and ownership local.
- If adding temporary tooling, identify its purpose, owner, local issue, evidence location and removal/review trigger. Prefer one-off manual execution over permanent CI for one-off work; justify new ongoing CI/test cost. Preserve stable supported tools and existing required checks.
- Before readiness and merge, recheck the base, head, focused diff, dependencies, actual CI/review results and unresolved findings. A skipped/stale/rate-limited bot review is not evidence of review. Preserve the repository's existing CI, security, contributor, independent review and release requirements; this guidance adds no new required check or merge authority.

**Verify the PR on GitHub.** Compare the base selector with the repository's
current default branch and inspect Files changed. With GitHub CLI, use
`gh repo view OWNER/REPO --json defaultBranchRef` and
`gh pr view NUMBER --repo OWNER/REPO --json baseRefName,headRefOid,isDraft`.
If the base differs, stop and confirm the documented exception. If the PR is
a draft or a prerequisite is open, wait. Repeat after retargeting or a new
commit and verify the diff, checks and review on the displayed commit.

## Issue, PR, and commit writing (pycubrid)

**Issue titles** use only a type prefix (for example, `feat: ...` or `bug: ...`); do not require a module scope. Describe the problem or goal in plain English, with reproducible evidence and verifiable acceptance criteria appropriate to the issue. **Triage** validates scope, duplicates, type, priority and size; **PRs and commits** retain the existing Conventional Commits format and PR CI validators. Keep issue goals distinct from implementation/PR evidence and avoid internal IDs, personal comments or agent bookkeeping in the title/body.

Project knowledge base for AI coding agents.

## Project Overview

**pycubrid** is a Pure Python DB-API 2.0 (PEP 249) driver for the CUBRID relational database.
It communicates with CUBRID via the CAS wire protocol over TCP/IP, requiring no C extensions
or native CCI library.

- **Language**: Python; minimum version is `requires-python` in [`pyproject.toml`](pyproject.toml).
  Supported Python and CUBRID versions are listed in the
  [support matrix](docs/SUPPORT_MATRIX.md); do not copy them here.
- **APIs**: sync `pycubrid.connect()` and asyncio `pycubrid.aio.connect()`.
  `pycubrid.compat` was removed; importing it raises `ImportError` with the
  [migration guide](docs/COMPAT_MIGRATION.md)
- **Protocol**: CUBRID CAS binary protocol (version 8, since CUBRID 10.2+)
- **License**: MIT
- **Version source**: `pycubrid.__version__` in [`pycubrid/__init__.py`](pycubrid/__init__.py)

## Task Routing

Every section of this file applies to every change. Task-specific detail lives in the
guides under `docs/agents/`, listed in the table below. Agent tools load this file but
not the documents it links, so open the guide for your task before editing. The guides are
English-only contributor guidance: `scripts/check_docs_translation.py` checks only the pages
directly under `docs/`, and `scripts/check_agents_docs.py` checks their links and commands.

| Task | Read before editing | Run before review |
|---|---|---|
| CAS protocol: packets, reply parsing, binds, LOB handles | [Wire protocol guide](docs/agents/protocol.md), [docs/PROTOCOL.md](docs/PROTOCOL.md), [Architecture guide](docs/agents/architecture.md) | `make test`, `make check`, `make integration` |
| Connection, reconnect, transactions, async | [Wire protocol guide](docs/agents/protocol.md#packet-format) (CAS_INFO, reconnect, handle release), [docs/CONNECTION.md](docs/CONNECTION.md), [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | `make test`, `make check`, `make integration` |
| Public API, types, parameter binding | [Architecture guide](docs/agents/architecture.md), [docs/API_REFERENCE.md](docs/API_REFERENCE.md), [docs/TYPES.md](docs/TYPES.md), [docs/PARAMETER_BINDING.md](docs/PARAMETER_BINDING.md), [RELEASE_POLICY.md](RELEASE_POLICY.md) | `make test`, `make check` |
| Tests and CI workflows | [Testing and CI guide](docs/agents/testing-ci.md), [docs/CI_POLICY.md](docs/CI_POLICY.md), [docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) | `make test`, `make check` |
| Documentation and contributor guidance | [Documentation guide](docs/agents/documentation.md), [Documentation definition of done](#documentation-definition-of-done), [CONTRIBUTING.md](CONTRIBUTING.md) | `python scripts/generate_llms_full.py`, `mkdocs build --strict`, `python scripts/check_docs_links.py`, `python scripts/check_agents_docs.py` |
| Release | [Release Process](#release-process), [GitHub Release Policy](#github-release-policy), [RELEASING.md](RELEASING.md) | `make release-check VERSION=x.y.z` (read-only; never release by hand) |
| Agent task evaluations (`agent-evals/`) | [Agent evaluation guide](agent-evals/README.md) | `make agent-eval-check` |
| Performance and roadmap | [Performance guide](docs/agents/performance.md), [docs/PERFORMANCE.md](docs/PERFORMANCE.md) | the measurement steps in docs/PERFORMANCE.md |

## Development

### Setup

```bash
git clone https://github.com/cubrid-lab/pycubrid.git
cd pycubrid
make install          # pip install -e . --group dev (pip 25.1+)
```

### Key Commands

```bash
make test             # Offline tests with 95% coverage threshold; no Docker, no database
make verify           # Full verification: check, test, then the live integration lane (Docker)
make doctor           # Required tools present and working (fails otherwise)
make check            # Static gate: lint, format-check, typecheck, security, docs-reason-check
make lint             # ruff check only; make format-check for ruff format --check
make format           # Auto-fix lint/format (the only mutating quality target)
make integration      # scripts/run_integration.py: Docker → readiness → tests → skip audit → cleanup
make help             # Every target, grouped by purpose
```

### Test Commands (manual)

```bash
# Offline (no DB needed)
pytest tests/ -v -m "not integration" \
  --cov=pycubrid --cov-report=term-missing --cov-fail-under=95

# Integration (requires Docker; waits for readiness, always cleans up)
make integration CUBRID_TEST_PORT=33522   # any free port; default 33000
# Existing server: CUBRID_TEST_HOST/CUBRID_TEST_PORT (win over CUBRID_TEST_URL).
# Configured but unreachable -> tests error; unconfigured -> tests skip.
```

### Test Stats

- Use `make test` for the current marker-selected offline regression suite.
- [Measured coverage](https://codecov.io/gh/cubrid-lab/pycubrid) is reported per run;
  the enforced floor is 95% on full coverage runs, not routine PR smoke.
- Selection and full versus representative validation: [CI execution policy](docs/CI_POLICY.md).

## Try it on a real CUBRID

Before you change SQL, connections, types or transactions, reproduce the current behavior on a real server. Run the same thing again after the change.

```bash
make try                             # start CUBRID in Docker and wait for it
make csql SQL="SELECT VERSION()"     # run one statement; without SQL it opens the shell
```

Reproduce with a short pycubrid script, and use `make csql` to look at the data.

- If a command fails, for example because port 33000 is taken, stop and report it. Do not test another server instead.
- Start both runs from the same data: use tables of your own, and recreate them in between. Check first which tables your run drops or rewrites, because the database may already hold the person's tables.
- Show the person you work with the command, the CUBRID version and both results, and suggest that they run it themselves.
- While the server is running, also try the cases next to your change: NULL, empty and Korean values, the smallest and largest values, and a second run on the same connection. For a problem outside your task, follow "Report problems you find along the way" below.
- If Docker is not available, say that this was not run. Offline tests do not replace it.
- Changes to documentation only do not need it.
- When both runs are done, `make docker-down` stops CUBRID and keeps the data. If CUBRID was already running before you started, leave it running. Do not delete the Docker volumes unless the person asks: the data may be theirs.

## Report problems you find along the way

When you find a problem outside your current task, do not fix it in the same pull request, and do not leave it only in the chat. Reproduce it on a real CUBRID, then file an issue in the repository whose code or documentation must change.

1. **Ask once, before the first issue.** Ask the person you work with whether you may file the problems you find in this task as issues from their account. A yes covers the whole task. If they already asked you to file issues, do not ask again.
2. **Reproduce it on a real server.** Use the commands in "Try it on a real CUBRID", and run the reproduction twice, each time from fresh tables of your own.
3. **Search for duplicates.** Look at open and closed issues and pull requests, including merged ones. If it is already open, show the person that link instead. If a fixed problem is back, file a new issue that links the old one.
4. **File it and show the link.** Use the fields of the bug report form: a minimal reproduction, the expected and actual results, and the CUBRID, Python and pycubrid versions you used. Say that an AI agent found it and that it was reproduced on a real server.

Show a draft instead of filing when the person has not said yes, when you could not run CUBRID, or when the two runs differ. Mark what you did not run as "not verified". If nobody can answer, put the draft in your final report.

- Worth an issue: a bug, documentation that does not match the real behavior, or something that works differently on a supported CUBRID version. Style preferences, guesses and general refactoring ideas are not.
- File at most three issues per task, the ones that affect users most. List the others in your final report.
- Never put a vulnerability in a public issue, including a server crash or a way around a safety check; follow [SECURITY.md](SECURITY.md).
- Leave out passwords, connection details, and private code or data.

## Verify before you claim

"Reproduced", "fixed" and "works" need output from a real CUBRID in the current task. Reading the code or passing offline tests is not enough for a claim about database behavior.

### Check an issue

Someone other than the finder should do this: another person, or an agent in a new session.

1. **Use only what the issue says.** Run its reproduction on fresh tables. If you need a step that is not written there, note it.
2. **Find where it goes wrong.** Run the same SQL with `make csql`. If the result is wrong there too, look at the server or the SQL itself. If it is right, look at how pycubrid sends the values or reads the reply. First check that the script and `make csql` use the same server and database: `make csql` ignores settings such as `CUBRID_TEST_URL`.
3. **Check what is expected.** Compare with this repository's documentation and with a supported CUBRID version. A documented limit is not a bug.
4. **Give one result:** reproduced, not reproduced, or not enough information, with the evidence below. Comment on the issue only if the person agreed. For an existing `good first issue`, give the result to the person instead.

A maintainer decides what happens next. Do not close, relabel or prioritize the issue because of your result.

### Check a fix

- Show that the new test fails without the fix and passes with it. Run both.
- Write the value, commit, and read it back on a new connection.
- Cause the error once, then show that the same connection still works after a rollback.
- Run the cases next to the change again, not only the one from the issue.

### Evidence

Give the commit, the exact commands, the output of `SELECT VERSION()`, the package versions, and the output of both runs. Copy the output as it is. You may cut it with `...`, and you must remove passwords and private data. For anything that you did not run, write "not verified" and why.

### A separate server for checking

Use this for another CUBRID version or a clean database, so that the person's database is not touched. Never open existing data with another CUBRID version.

Choose a random number for this check and write it instead of `NNNN` in every command below, so that two checks at the same time never share a server. Docker Compose rejects the name if you leave `NNNN` in it. If port 33114 is taken, use another free port everywhere.

Then check that the name is free. Both commands must print nothing; otherwise choose another number.

```bash
docker ps -aq --filter label=com.docker.compose.project=pycubrid-verify-NNNN
docker volume ls -q --filter label=com.docker.compose.project=pycubrid-verify-NNNN
```

Start it, and repeat the settings on every command:

```bash
make try COMPOSE_PROJECT_NAME=pycubrid-verify-NNNN CUBRID_TEST_PORT=33114 CUBRID_VERSION=11.4
make csql COMPOSE_PROJECT_NAME=pycubrid-verify-NNNN CUBRID_TEST_PORT=33114 CUBRID_VERSION=11.4 SQL="SELECT VERSION()"
```

For scripts and tests, set the whole connection, because a value left in the shell can point to another server: `CUBRID_TEST_URL= CUBRID_TEST_HOST=127.0.0.1 CUBRID_TEST_PORT=33114 CUBRID_TEST_DB=testdb CUBRID_TEST_USER=dba CUBRID_TEST_PASSWORD=`.

When all checks are done, remove the server that you started, and only that one. This deletes its data:

```bash
docker compose -p pycubrid-verify-NNNN down -v
```

## Code Conventions

### Style

- **Linter/Formatter**: Ruff
- **Line length**: 100 characters
- **Target Python**: the `requires-python` minimum (Ruff `target-version` matches it)
- **Imports**: `from __future__ import annotations` in every module
- **Type hints**: Full typing; PEP 561 compliant (`py.typed`)
- **super()**: Always `super().__init__()`, never `super(ClassName, self)`

### Anti-Patterns (Never Do)

- No type suppression (`as any`, `@ts-ignore`, etc.)
- No f-string interpolation in SQL queries
- No `super(ClassName, self)` — use `super()` only
- No Python 2 constructs
- No empty `except` blocks

## Development Workflow (pycubrid)

Every contribution follows the **same review criteria**, whether implemented
by a person, OpenCode, Codex, Claude Code, ChatGPT, Copilot, or another tool.
No particular AI reviewer or pre/post-review sequence is a prerequisite.
See [CONTRIBUTING.md](CONTRIBUTING.md) for this repository's validation commands.

1. **Scope and implement:** keep the PR focused, add relevant tests, update
   affected documentation, and identify unrun checks and remaining risks.
2. **GitHub CI:** use required GitHub Actions checks as the authoritative
   validation of the final PR head, including lint, unit, integration/live,
   security, docs and release checks wherever applicable. Local checks are
   encouraged but are not an additional mandatory merge gate.
3. **Code review:** examine functionality, tests, security, regression risk,
   and maintainability. Oracle, Copilot and `agent-review` are optional,
   **advisory** inputs—not approval or alternate gates based on coding tool.
4. **Final decision:** address or disposition findings, verify the final
   source and required CI, and leave merging to the responsible maintainer.
   Preserve independent approval for high-risk security, CI permissions
   and release/publishing paths under existing project safeguards.

Do not weaken branch protections, live CUBRID checks, protected code paths,
security constraints or release/publishing controls through a documentation
simplification.

## Verify the premise before implementing a proposed solution

For maintainer-directed agent work, **first test the reason the change is needed**,
not just whether the proposed implementation passes tests. Apply this especially
to new features, reported capability gaps, public API or architectural changes,
and agent-generated follow-up issues. Keep this step proportionate to the risk;
a clearly reproduced routine bug fix does not require a separate design study.

1. **Separate observation from inference.** Record the current revision,
   relevant Python/CUBRID versions, exact failing input and result. A failed
   SQL form, one negative code search or a missing method does **not** prove
   that the capability is unavailable through another supported path.
2. **Try to disprove the gap.** Inspect ordinary driver APIs, tests, local
   recipes/docs and relevant CUBRID documentation and downstream integrations.
   Exercise the strongest plausible existing API or SQL alternative and a
   counterexample to the proposed explanation. For server-dependent claims,
   use a live server when available; mark untested versions and hypotheses
   honestly, rather than reporting source inspection as execution.
3. **Choose the least new contract.** Prefer correcting documentation,
   configuration, usage or a localized defect over adding a permanent public
   API. Record why each credible alternative does not address the use case.
   If the premise is false, **stop implementation**, correct the issue and
   disposition it as not planned or already supported; preserve useful
   evidence, but do not merge an unnecessary implementation.
4. **Keep scope bounded.** Work only within the recorded issue contract.
   New exports, official-driver parity, unrelated refactors, speculative
   abstractions and release commitments require their own decision. A
   test-green PR is not permission to broaden scope.

**Example (issues #1129 and PR #1133):** `SELECT @iso` failing after
`GET TRANSACTION ISOLATION LEVEL TO iso` did not establish that the server
lacks an ordinary read-back path. `SELECT iso` works; the existing SQL
path made two proposed core connection methods unnecessary. Check the actual
alternative before treating an apparent gap as a feature requirement.

At review, the responsible maintainer must separately challenge the problem
statement, alternatives and scope for material API/architecture/support
changes, **even when the implementation and CI are correct**. A reviewer or
different agent may supply independent counterevidence as advisory input; a
second mandated reviewer, specific AI product or self-review sign-off is not
introduced. Existing technical gates remain authoritative for code quality
but do not decide product necessity.

## Public API and product-scope decisions before implementation

**Issue triage is not implementation approval.** Priority/size labels, a proposed
solution, a successful test run, and an updated `api-baseline.json` do not decide
whether a new stable API belongs in pycubrid. A research issue that asks *whether*
to expose a capability is still an investigation, even if an implementation is
technically feasible.

For maintainer-directed work (including autonomous agents), record an explicit
maintainer decision **in the relevant issue before implementing** a new public
function, method or export, a material existing-API behavior/compatibility change,
a new runtime dependency, or a change to supported environments. The issue must
state:

1. **Independent user need:** a concrete ordinary-driver scenario and evidence;
   "the official driver/Compat has it" or "Compat removal would lose it" is not
   sufficient by itself.
2. **Existing alternatives:** why documented `pycubrid` / `pycubrid.aio`
   behavior, an application-side approach, or no change is insufficient.
3. **Long-term contract:** stable surface, behavior across transactions and
   reconnects, compatibility/support burden, non-goals and validation.
4. **Disposition:** `implement` with a bounded contract, `investigate further`
   with a decision deliverable, or `not planned`. No decision means
   investigation only; it does not authorize an implementation PR.

Do not use a PR or a passing CI run as a substitute for this issue decision.
An implementation PR that precedes the decision must remain draft/not ready
for merge until the maintainer records and reviews the product decision; retain
work and evidence rather than discarding it automatically. The PR links the
decision and accurately identifies remaining unknowns; unapproved features
must not claim a specific future release version.

**Compat retirement boundary:** #1120 / #1130 remove official-driver
emulation, not automatically port it to the ordinary 1.x API. Any proposed
ordinary replacement requires its own independent use case and decision.
The retirement itself must not depend on speculative replacement APIs.

**1.x extension policy (#1144):** protect the PEP 249 DB-API contract and
essential data/transaction/session correctness. Do not assume every
project-specific public extension is permanently frozen until 2.0, but do
not treat any shipped extension as automatically experimental either.
An intentional 1.x MINOR break to a **specifically approved non-core
extension** requires a recorded impact/risk decision, usable migration
guidance and explicit Upgrade notes. An earlier warning is preferred when
practical; no universal 28-day delay applies to ordinary extensions.
The preannounced Compat retirement alone retains its published-warning and
minimum 28-day conditions. Keep the existing release/compatibility checks.
PATCH remains compatible except the documented narrow security exception.
A policy README edit alone does not authorize a particular API change.

This is a *targeted product-scope review*, not a new blanket sign-off for
routine bug fixes within an already approved contract, tests or documentation.
Human-led outside contributors may continue to submit proposals and PRs
without prior assignment or approval; maintainers evaluate the decision before
merging. Existing code review, compatibility baseline and release/CI controls
remain in force; this section does not create a new automated merge gate.

## Bounded autonomous contribution pilot

Human-only contributions and AI assistance directed by a human contributor
remain equally welcome. Follow the normal unclaimed-issue path; no extra
authorization, model or AI reviewer is required for human-led work.

An externally or maintainer-operated autonomous agent may participate in a
bounded, opt-in local pilot only after a maintainer explicitly authorizes the
specific issue, expected result, allowable files and non-goals, names the
accountable human operator, and records the actual GitHub assignee. Check
assignees, discussion and open PRs. Do not take over claimed work. Autonomous agents (including externally or maintainer-operated agents) must never claim, comment on, edit, assign, relabel, close, implement, submit PRs for, or otherwise take over or bypass an existing `good first issue`; there are no exceptions, including specific maintainer authorization. Such work is exclusively human-led, including human-directed AI assistance. Agents may discover and report new newcomer opportunities without taking ownership. Stop on uncertain scope, permission, evidence or safety.
This is not authorization for privileged workflows, merges, releases or
public API/product-scope changes.

Choose a non-reserved documentation task, offline regression or isolated
historical evaluation. Follow the relevant [task guides](#task-routing) and
existing validation; actual driver, protocol, CAS/LOB/TLS and database claims
need the applicable live evidence. An offline or mocked result is not live
verification. [Agent evaluations](agent-evals/README.md) are opt-in evidence
about an attempt, not a merge gate or proof of driver correctness.
Record the task, observed outcomes, limitations and review before widening
participation.

For material agent involvement, describe the agent's role and human
verification honestly; tool names are optional unless needed to reproduce
results. Preserve verified authorship and never represent agent review as
human approval. The existing public API, security, CI and release rules apply.

## Agent PR scope and review guardrails

These guardrails apply regardless of the implementation tool:
- Define the acceptance criteria, affected files, non-goals and validation
  before substantial implementation; keep changes independently reviewable.
- Evaluate review findings against reproduced behavior, risk and impact.
  AI-generated severity labels alone never justify scope expansion.
- Fix verified issues and run relevant checks on the final code state.
  AI review rounds are optional; avoid duplicate review requests and bot spam.
- Maintain contributor credit and preserve existing PR discussion history.
  For external contributions, request a new review after the author updates
  the relevant head.
- Do not merge unresolved critical/security defects or failed required CI.

## PR review outcomes (common decision rules)

Apply the same outcome rules to human-authored and AI-assisted PRs. Review the actual diff, linked issue, compatibility, tests, documentation, safety and risks on the **current head commit**.

- **`APPROVE`** when the reviewed code has no substantive blocking finding. An optional improvement may be suggested in the approval; do not leave a clean external PR at `COMMENT` solely because of non-blocking polish. Re-evaluate if the head changes.
- **`REQUEST_CHANGES`** for a concrete must-fix correctness, regression, test, compatibility, security, safety or policy finding. Point to the affected code and an observable failure/acceptance condition; re-review after a fix.
- **`COMMENT`** for a question, preliminary/undecided review, or a non-decisional note. For a PR authored by the same GitHub account, GitHub self-approval is unavailable: record review findings honestly instead of manufacturing an independent approval.
- **Approval is not CI or workflow authorization.** A code review may be approved before CI finishes, but `action_required`, pending, failed, stale, skipped required checks or a workflow awaiting an external-contributor run authorization are **not** passing CI. The workflow-run authorization is separate from a PR `APPROVE`.
- **Merge only after all applicable gates.** Check required statuses on the final head, unresolved threads, repository-specific integration/security/independent-review requirements, protected paths and the maintainer's explicit merge decision. AI/bot output is advisory, never human approval or executed-test evidence. An approval never waives a release/publishing gate, permits admin bypass of failing checks, or authorizes automatic merging of security/workflow changes.

This section standardizes review **outcomes**, not branch protection, required reviewer counts, contributor reservations, release cadence or project-specific safety gates.

## Organization PR review standard

This repository follows the CUBRID Lab [PR review standard](https://github.com/cubrid-lab/.github/blob/main/docs/PR_REVIEW_STANDARD.md): check the automated review results (CodeRabbit, Greptile and, where enabled, CodeQL) and reply to every review comment, including late ones, before merging; get an independent (agent or human) review for library code, public API, CI/publish workflows and release notes; the author does not approve their own PR. AI and bot findings stay advisory, but each one still gets a reply. The other review rules in this file apply in addition; where one of them asks for less, the standard applies.

## Review disposition and merge evidence

- Record the tested head, required GitHub CI results, checks not run,
  remaining risks, reviewer findings and maintainer merge decision.
- Resolve each actionable finding by a focused fix plus verification,
  a reasoned rejection, or an explicitly tracked follow-up. Maintain
  separate handling for confidential security findings.
- Add one final reply per relevant inline thread. Reviewers/maintainers
  confirm the updated code before marking threads resolved; a reply,
  outdated diff or bot verdict is not proof of resolution.
- Keep one concise, editable status comment when automated agents assist.
  Treat Oracle, Copilot and `agent-review` output as optional context only.
- The responsible maintainer checks the final relevant head, required CI
  and any independent high-risk approval before merging.

## Release Process

**Cadence:** plan to review meaningful release candidates about every two
weeks; skip empty cycles. Publish urgent security or correctness fixes sooner
only after the normal review and release gates. This timing applies to
**merging** the reviewed release PR, not generating Release Please candidates
or running a scheduled publish. Never rush an unchecked candidate or shorten
the already published Compat retirement notice to meet a date. See
[`RELEASING.md`](RELEASING.md#release-cadence) for the authoritative policy.

Version is single-sourced from `pycubrid/__init__.py` → `__version__ = "x.y.z"`
(`pyproject.toml` reads it dynamically). Merging a reviewed release PR is the only
normal way to release: `release-please.yml` opens it (curated + Conventional Commit dated CHANGELOG section +
version bump, checked by `make release-check VERSION=x.y.z`), and after the
squash-merge `publish.yml` detects the version change and runs consistency → full
matrix → build → candidate verification (the cookbook smoke test in candidate mode on
the built wheel; `publish-production` needs it) → tag/Release/PyPI → cookbook verification (the
cookbook smoke test called as a pinned reusable workflow, no token) → summary on its own.
Freeze a release candidate with `autorelease: review` before branch-only note edits; wait for in-flight preparation to finish. Freeze only when the maintainer starts reviewing that candidate for release (at the planned cadence or for an urgent fix), not days ahead: a frozen candidate is not regenerated, so every later merge to `main` leaves it out of date (branch protection on `main` requires a PR to be up to date before it merges), and removing the label lets regeneration discard the branch-only edits. Between releases, leave the candidate unfrozen and merge ordinary PRs normally; once the review starts, hold ordinary merges until the release PR merges or the review is dropped. Agents may regenerate, freeze, curate and validate a candidate, but never merge a release PR: merging publishes to PyPI, which is the maintainer's decision. Unfrozen notes come from main Unreleased. GITHUB_TOKEN updates require maintainer-triggered CI at the final head; before merging a release PR, complete the release review checklist in `RELEASING.md` (candidate head, per-check CI state, impact, release purpose). Pending labels are reconciled only after successful publication and cookbook verification.
Ordinary PRs never change `__version__` or date a CHANGELOG section. Never push
tags or publish by hand; the only manual entry point is the narrow recovery
dispatch of `publish.yml`. A `last-release-sha` override is temporary:
Prepare release stops once a later release containing it is verified, and a
normal PR must remove it (never edit it away inside a release PR). Procedure, failure matrix and recovery:
[`RELEASING.md`](RELEASING.md).

## GitHub Release Policy

These rules add to the release procedure above; the procedures and gates in
`RELEASING.md` stay authoritative.

### Titles

- A Release title equals its tag exactly. Stable tags and titles are `vMAJOR.MINOR.PATCH`.
- No package name, feature, date or suffix in a title (not `pycubrid 1.2.3`,
  `v1.2.3 — Foo`, `v1.2.3 (corrected)` or `Release v1.2.3`). Drafts follow the same rule.
- Never move, delete or recreate a tag to fix a title. Never delete and recreate a
  published Release.
- Metadata edits keep the notes, assets, published state and prerelease state. When
  editing a draft through the API, always resend `tag_name`: a PATCH without it resets
  the draft's tag to `untagged-…`. `gh release edit` resends `tag_name` automatically;
  raw `gh api` PATCHes must include it.
- Automation enforces these rules: `publish.yml` creates Releases with
  `--title "$TAG"` and, on resume or recovery, fails closed through
  `scripts/check_release_title.py` when an existing Release has another title. It never
  renames one. Agents verify these rules whenever they touch release automation.

### Stale drafts

- Inspect drafts before preparing a release. Never assume a draft is pending.
- Classify each draft against its tag and the PyPI history:
  - Already shipped (tag and PyPI version both exist): publish it with
    `make_latest=false`, or remove it, only after maintainer approval.
  - Never shipped: never publish it. Delete it only after maintainer approval.
- Never delete drafts automatically. Preserve their notes and assets.

### Release notes

- Follow [pycubrid's release-note style](RELEASE_NOTES_STYLE.md): a short user-impact summary, readable result-first entries, verified human credits inline, and no extra Highlights or Contributors gallery. Keep `CHANGELOG.md` as the single publication source.

- `CHANGELOG.md` is the single source of truth. The Release body is the extracted
  CHANGELOG section and, where a previous release tag exists, exactly one `**Full Changelog**`
  compare link (`scripts/extract_release_notes.py`). The first release has no compare link.
- Allowed `###` sections, in this order, only when they have content: Upgrade notes,
  Added, Changed, Deprecated, Removed, Fixed, Security, Performance, Documentation, CI,
  Tests. `scripts/lint_changelog.py` enforces this for `[Unreleased]` and for releases
  after 1.10.0.
- Use `Documentation`, not `Docs`. Put release automation and tooling entries under
  `CI` or `Changed`.
- Never bulk-rewrite historical notes or regenerate them from current `main`. A
  selective fix needs a dry-run diff and maintainer approval. Never invent PR or commit
  references. Note formatting never changes tags, dates, artifacts or publish state.

## PR overlap and execution precedence

- Before opening a PR, inspect the linked issue's current decision and
  dependencies, open PRs on the same behavior/files and relevant changes
  merged to `main`. Describe `Supersedes #N`, `Depends on #N` or
  `Parallel to #N` with a reason, or state `None`.
- Compare accepted behavior, scope and evidence to choose the canonical PR;
  neither the newest PR nor the earliest issue wins automatically. Recheck
  overlap and prerequisites against current `main` before merge. Passing CI
  cannot waive an unresolved design decision, protected-path approval or a
  breaking-release boundary.
- After the canonical PR merges, reconcile displaced open PRs and linked issues
  in the same review cycle. Explain and close truly superseded work with a
  replacement link, or record why independent work remains. Keep external
  contributors' discussions and coordinate ownership rather than silently
  replacing their contributions.
- When contributor policy changes, check active issue/PR descriptions and
  templates for contradictions, and amend them or record a narrow follow-up.
- Issue `priority: ...` expresses urgency and `size: ...` effort, not merge
  readiness. Choose the next executable work by severity, satisfied
  dependencies, risk, final-head validation and maintainer release decisions.
  Record exceptional reordering in the relevant issue. Preserve the required
  CI, protocol/connection security and major-release safeguards.

No new workflow, bot or merge gate is implied by this coordination check.

## Issue specification and ownership

Issues and implementation acceptance are repository-local: file work in the
repository whose code, workflow, or documentation must change. Each repository
owns its scope, priority, assignee, validation, release decision and closure.
Every issue must be understandable without opening another repository's issue.
When several repositories need changes, create a separate, self-contained issue
and PR in each repository. Never use an issue here as an organization-wide
tracker, a shared implementation contract or an approval gate for other projects.
Link another repository's issue only when its concrete technical behavior is
essential evidence for local reproduction or verification; do not cross-link
implementation issues by default or inherit another repository's acceptance
criteria, ownership or closure requirements.

Before publishing or editing an issue, inspect its title and full body:
- Describe this repository's problem, evidence, affected files and actual Make
  targets, expected behavior and checkable completion criteria.
- Exclude contest/judging, assessment, submission, presentation rehearsal,
  evaluation-tag/SHA freezes and event-timed implementation gates. Commit or
  release identifiers belong only where needed to reproduce technical behavior.
- Do not invent `make spec-*` targets, assume a sibling project's commands apply
  here or prescribe a universal command/report format without checking this
  repository's Makefile and CI.
- Search for duplicate issues and conflicting target semantics before posting;
  reread the saved title/body and correct misplaced scope or references.
Never use issue auto-closing keywords with another repository's issue; its
maintainer controls closure. The existing required PR title check rejects
direct foreign-repository closing references in the PR body, the PR title and
commit messages while allowing Refs links. `main` is squash-merged with the PR
title and the commit messages; an edit to the squash message at merge time is
not checked, so do not add foreign closing keywords there.

An issue body is the current work specification, not a session transcript.
Before implementation, maintainers/agents must ensure it states the problem
and impact, evidence with a revision/environment, reproducible steps or the
investigation question, expected behavior, scope/non-goals, relevant files,
verifiable completion criteria, validation method and actual dependencies.
Say "not verified" when evidence is missing; never invent a reproduction,
server result, release availability or test command. Small docs tasks need
only the applicable fields. Research issues close on a recorded decision;
implementation follows the agreed contract.

- Keep priority/size in canonical labels and execution order in the backlog
  tracker. Do not prepend repeated triage banners to individual issue bodies.
- Put dated progress, pause/resume instructions and review outcomes in issue
  comments. Keep historical reproductions and source links in the body with
  their original revision/date and clear evidence limits.
- Reconcile completed work and closed dependencies when scope changes, a
  related PR merges, work is handed over or the issue is closed. Closed work
  is reference evidence, not a blocker. A merged upstream PR is not proof
  that a compatible release is available.
- **Maintainer-owned work and autonomous agents:** assign the actual implementer in GitHub Assignees before starting; a comment alone does not constitute an assignment. Autonomous agents never take or modify newcomer-reserved `good first issue` work.
- **Human-led outside contributions (including AI-assisted work):** do not require assignment rights or prior maintainer permission to work on an unclaimed issue or open a PR. Check existing Assignees, comments and PRs first; a coordination comment is welcome but optional. Maintainers handle assignment and label changes, and contributors must coordinate before overlapping someone else's claimed work.
- Preserve a contributor's work and evidence on handoff; maintainers update Assignees and unassign returned work. Release-blocker handoffs require explicit maintainer decisions.

- Before saving an issue edit, check for contradictory current statuses,
  stale dependency/checklist entries, duplicate criteria and unproven claims.
  Re-read the issue after saving. Never mark a tracker complete just because
  its children merged; confirm its integration acceptance separately.

## Issue triage lifecycle

All newly opened issues in **this repository** begin with `status: needs triage`,
including maintainer- or agent-created issues. Issue forms add the status
immediately; the `issues: opened` workflow covers external submissions.
GitHub Actions using `GITHUB_TOKEN` must set the label at issue creation
because their own events do not retrigger the workflow.

1. **Validate:** check the observed problem and evidence (or state what is
   unknown), title/type, repository ownership, scope/non-goals, acceptance
   criteria and real dependencies. Search open and recently closed issues and
   open PRs for duplicates; close invalid/duplicate requests with a reason.
2. **Compare:** inspect the **complete currently open issue backlog** in this
   repository, including paginated results, existing priorities, active PRs,
   risk, and blocked prerequisites. Record any justified changes to older
   issue priorities; avoid automatic rankings by age or issue number.
3. **Classify:** set exactly one `priority: critical/high/medium/low` and
   exactly one of the existing `size: XS/S/M/L/XL`. Size is estimated effort,
   not urgency; split an oversized scope into independently verifiable tasks.
   Preserve other labels, assignees and contributors' claims.
4. **Confirm:** re-fetch the saved issue and confirm the actual type, priority,
   size, overlap disposition and review decision. Only then remove
   `status: needs triage`. If investigation or a dependency decision is
   still pending, retain it. No workflow may auto-assign priority or clear
   triage merely because labels are present.

This is issue management, **not** a required PR check or a license to
weaken protected code, CI, security, integration or release requirements.

## Issue Labeling (pycubrid)

Write GitHub issues, PRs and comments in English; localized documentation remains
welcome, and no specific translation tool is required.

Maintainers and triagers own label policy. An agent filing or triaging on behalf
of a maintainer may apply the canonical labels when authorized. Maintainers or
triagers assign exactly one `priority: <value>` label and exactly one `size: <value>` label for each new issue,
alongside a type label (`bug`/`enhancement`/`documentation`/`chore`/`ci`/…) and an
`area:` label when applicable. These must be GitHub labels, not just text in the
issue title or body. Reporters describe urgency and effort without needing label
permissions. All newly filed issues enter `status: needs triage` first; priority and size
are finalized during maintainer triage, not guessed from the issue title.

Issue titles use a type-only prefix (`feat:`, `bug:`, etc.) without a required scope; see the [local contribution guide](CONTRIBUTING.md) and issue templates.
`.github/workflows/issue-triage.yml` marks every externally opened issue as
`status: needs triage`. Automation using `GITHUB_TOKEN` must attach this status
when creating the issue, because those actions may not trigger another workflow.
The responsible maintainer removes it only after the review below is complete.

Use the following exact names, with **one space after the colon**:

- Priority: `priority: critical`, `priority: high`, `priority: medium`, `priority: low`.
- Size: `size: XS`, `size: S`, `size: M`, `size: L`, `size: XL`.

Do not introduce variants such as `priority:high`, `priority-high`, `P1`, or
`size:S`. Reuse the repository's canonical labels; if a required label is missing,
maintainers create it with the exact name above before filing or triaging the issue. This policy governs
new issue creation, not bulk renaming or relabeling existing issues unless
explicitly requested.

Priority reflects urgency and impact; size estimates implementation effort and
helps contributors pick appropriately scoped work.

| Label | Meaning | Rough guide |
|-------|---------|-------------|
| `size: XS` | Trivial change | < ~10 lines; single-file typo/config/one-liner |
| `size: S` | Small change | One file or one focused function; a single test or doc page |
| `size: M` | Medium change | A few files; a new test module, a bug fix with tests, a CI job |
| `size: L` | Large change | Cross-cutting change across many files; multi-artifact (e.g. demo GIF + video + docs) |
| `size: XL` | Very large | Consider splitting into smaller issues before starting |

Rules:

1. **Size reflects effort, not importance** — a one-line fix for a critical bug is still `size: XS`.
2. **Maintainers finalize both `priority:` and `size:` during triage.** If
   evidence is uncertain, keep `status: needs triage`; a provisional estimate
   never means the issue was reviewed.
3. **`good first issue` should be `size: XS` or `size: S`.** If a good-first-issue grows
   past `size: S`, re-scope it or drop the `good first issue` label.
4. **`size: XL` is a signal to split**, not a green light to start a sprawling change.

### Good first issue lifecycle

- **Human-led contributions, including AI-assisted coding under a human contributor's direction:** an unassigned `good first issue` is open for participation. No prior maintainer authorization, GitHub Assignee permission, or internal agent tooling is required to start work or submit a pull request.
- **Coordination, not permission:** before starting, check current Assignees, comments, and open PRs. A short comment expressing interest is welcome but optional; it does not grant exclusive ownership. If someone already owns or is working on the issue, coordinate first and do not silently take over.
- **Autonomous coding agents:** Autonomous agents (including externally or maintainer-operated agents) must never claim, comment on, edit, assign, relabel, close, implement, submit PRs for, or otherwise take over or bypass an existing `good first issue`; there are no exceptions, including specific maintainer authorization. Such work is exclusively human-led, including human-directed AI assistance. Agents may discover and report new newcomer opportunities without taking ownership.
- Human maintainers alone update Assignees and labels for newcomer issues. The lifecycle below is human-maintainer work, not autonomous-agent authorization. Outside contributors lacking assignment rights may still submit PRs; reviewer approval, CI, and the existing merge policy remain unchanged.
- Unclaimed: retain `good first issue`.
- When a PR opens: maintainers remove `good first issue` and add `status: in progress`, coordinating the issue owner.
- When a PR merges: close the issue.
- When a PR closes without merging: check that no other open PR still owns the work before restoring `good first issue` and removing `status: in progress`.
- Keep at least three genuinely unclaimed newcomer issues per repository. They should remain XS/S, small in blast radius, with a reference implementation or pattern.
- Non-newcomer release/blocker handoff to an autonomous agent needs a recorded maintainer decision after checking assignees, comments and existing PRs.

## Documentation definition of done

Any change that affects public behavior, compatibility, installation, configuration, APIs, supported versions, error handling, or SQL behavior MUST update the matching documentation in the **same PR**. At minimum keep in sync: `CHANGELOG.md`, the relevant files under `docs/` (e.g. `PARAMETER_BINDING.md`), and the `RELEASE_POLICY.md` behavior/release classification.

If no documentation change is needed, provide a populated standalone physical source line
beginning `Docs: not needed -`, or obtain the existing maintainer `docs-not-needed`
label exception. Empty reasons, `<reason>`, quotes, comments and fenced examples
are rejected by docs-sync. The line may be adjacent to ordinary prose without its
own paragraph. This exception applies only to the docs gate.

Contributors may request translation help in the PR body with missing language(s)
and a reason. Only explicit maintainer approval through `translations-deferred`
authorizes deferral; maintainers own the recorded follow-up. Korean synchronization
remains required and other community translations remain advisory. Keep executed
commands/results, checks not run with reasons, and optional AI review feedback distinct.

Do not mark work complete until code, tests, and documentation are consistent.

## Commit Convention

Pull request titles and commit subjects follow
[CONTRIBUTING.md - Pull request and commit titles](CONTRIBUTING.md#pull-request-and-commit-titles):
`type(scope)!: description` with types `feat`, `fix`, `docs`, `test`, `perf`,
`refactor`, `ci`, `build`, `chore`, `style`, `revert`; English, lowercase start
unless the first word is an API name, acronym, or proper noun; no trailing
period, no issue numbers in pull request titles (use `Closes #N` /
`Refs #N` in the body). Pull requests are squash-merged and the pull request
title becomes the commit title (GitHub appends `(#N)`). The `PR title` check enforces it.

The type also drives release-please: `feat` proposes a minor release; `fix`, `perf`,
`docs`, `deps` and `revert` a patch; `!` or a `BREAKING CHANGE` footer a major one; `ci`,
`test`, `refactor`, `chore`, `build` and `style` alone create no release. There is no
`deprecate` type; a deprecation is a `feat` with a `### Deprecated` entry in `CHANGELOG.md`.
The mapping to CHANGELOG headings is `changelog-sections` in
[`release-please-config.json`](release-please-config.json) (see [RELEASING.md](RELEASING.md)).

```
type(scope): description

<body: what changed and why>

Refs #N
```

Preserve actual contributor authorship and existing `Co-authored-by:` trailers.
The copyable commit example intentionally has no agent-specific footer: do
not add a coauthor or tool credit unless it truthfully identifies a real
contributor to that commit. Human-authored and AI-assisted contributions follow
the same review criteria; neither a named AI tool nor a trailer is mandatory.

## Human-readable communication (all agents)

Use this rule for text authored or edited by Codex, Claude Code, OpenCode,
ChatGPT, Copilot, or any other agent. It applies to issues, PRs, reviews,
comments, checklists, status updates, commit summaries, release notes,
documentation, presentations, and other maintainer-facing writing.

- Write for a reader unfamiliar with the underlying script, storyboard,
  automation run, or agent plan. Name the actual project, component,
  action, evidence, and location in ordinary, clear language.
- Never use unexplained internal identifiers as reader-facing labels or
  checklist instructions (for example, `H1, P1, C1, K1, F2` or `A1/B1/R1/R2`).
  Do not substitute `P1`/`P2` for repository priority labels.
- When an internal identifier is necessary for accurate cross-reference,
  **describe the subject first**, then add the identifier in context:
  `pycubrid introduction (0:20; storyboard shot P1)`. Use descriptive
  names and timestamps, section titles, or paths wherever practical.
- Use natural, actionable wording. Prefer `Listen to the full narration and
  verify the pronunciation of each project name` to `Maintainer full listen`.
  Avoid compressed task fragments, unexplained acronyms, and generated
  process/status jargon.
- Keep legitimate technical identifiers unchanged in code, tests, structured
  data, logs, specifications, and exact evidence references. Issue numbers,
  filenames, command names, APIs, error codes, and hashes are not prohibited.
  Do not break machine-readable references to improve prose.
- Before publishing, reread the text as a first-time maintainer. It should
  state what happened or needs to happen, why, and where without requiring a
  separate lookup table. Edit an existing editable comment to correct unclear
  wording rather than adding redundant follow-up comments.

Source comments, test names and docstrings, examples, PR descriptions and
review replies follow the local explanation rule below.
Say what happens, why it matters, and the invariant or constraint (for
example, which session owns a query handle and when it may be released)
before any issue number or protocol code such as `#488` or `FC41`; keep those
identifiers afterwards for traceability. Do not rename tests, fixtures or
other machine-readable identifiers to satisfy this rule, and revise existing
comments only where a new reader would be confused.

These are local writing expectations, not an extra CI check, reviewer approval,
or merge gate. The DB-API, protocol, test, security and release requirements
in this repository remain authoritative.
