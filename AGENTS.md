# AGENTS.md

Project knowledge base for AI coding agents.

## Rules that always apply

This is the short form. The guides in the next section have the full rules, and they win if the two differ.

- Make one focused change. Before you start, check current `main`, the issue, its assignee and open pull requests. Do not take over claimed work.
- An existing `good first issue` is for people, including people who direct an AI agent. An agent that works on its own must not claim, comment on, label, implement or close one.
- An agent that works on its own starts only on an issue that a maintainer explicitly authorized for it.
- In work that a maintainer directs, a new public interface, runtime dependency or supported version needs a recorded maintainer decision before you implement it. People outside the project may propose one in a pull request without asking first.
- Merge only when a maintainer tells you to. Never merge a release pull request, push a tag, publish, or change a version by hand.
- Library code, public APIs, CI and publish workflows, and release notes need an independent review before a merge.
- Do not weaken CI, security checks or branch protection, and do not skip a test to hide a failure.
- Never report a test, review or approval that did not happen. Say what you did not run, and what an AI agent did.
- Answer every review comment before a merge, including comments from bots.
- Pull request titles are `type: description` or `type(scope): description`, without an issue number or a final period. If no documentation change is needed, the body needs a line `Docs: not needed - ` with the reason.
- Write issues, pull requests and comments in plain English for a reader who does not know the work. Explain internal names and numbers.
- Report a vulnerability privately, as [SECURITY.md](SECURITY.md) says, never in a public issue or pull request.

## Guides to open for your task

Your tool loads this file but not the guides. Open the guide before you do that kind of work; its rules are as binding as the ones here.

| When you | Read first |
|---|---|
| Open, change, review or merge a pull request | [Pull request guide](docs/agents/pull-requests.md) |
| File, check, triage or label an issue | [Issue guide](docs/agents/issues.md) |
| Need another CUBRID version or a clean database | [Verification guide](docs/agents/verification.md) |
| Add a feature, public API, dependency or supported version | [Product decision guide](docs/agents/product-decisions.md) |
| Write issue, pull request, review or documentation text, or code comments | [Writing guide](docs/agents/writing.md) |
| Work without a person directing each step | [Autonomous work guide](docs/agents/autonomous-work.md) |
| Touch a version, changelog, tag, release note or release workflow | [Release guide](docs/agents/release.md) |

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
| Release | [Release Process](docs/agents/release.md#release-process), [GitHub Release Policy](docs/agents/release.md#github-release-policy), [RELEASING.md](RELEASING.md) | `make release-check VERSION=x.y.z` (read-only; never release by hand) |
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
- When the cause is in CUBRID itself or in another project outside cubrid-lab, show the person a draft instead of filing it. Those projects have their own process.
- File at most three issues per task, the ones that affect users most. List the others in your final report.
- Never put a vulnerability in a public issue, including a server crash or a way around a safety check; follow [SECURITY.md](SECURITY.md).
- Leave out passwords, connection details, and private code or data.

## Verify before you claim

"Reproduced", "fixed" and "works" need output from a real CUBRID in the current task. Reading the code or passing offline tests is not enough for a claim about database behavior.

When reviewing issue difficulty (`difficulty: beginner`, `difficulty: intermediate`, or `difficulty: advanced`), follow the [issue guide](docs/agents/issues.md); difficulty depends on evidence, not size. Leave it unset when evidence is insufficient, and never relabel newcomer-reserved issues as an autonomous agent.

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

For another CUBRID version or a clean database, follow the [verification guide](docs/agents/verification.md). Never open existing data with another CUBRID version, and delete only a server that you started for the check.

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
