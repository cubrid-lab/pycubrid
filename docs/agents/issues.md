# Issue guide

> Moved from the root [AGENTS.md](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md) to keep that file short. Scope: writing, filing, triaging and labeling an issue.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

## Issue, PR, and commit writing (pycubrid)

**Issue titles** use only a type prefix (for example, `feat: ...` or `bug: ...`); do not require a module scope. Describe the problem or goal in plain English, with reproducible evidence and verifiable acceptance criteria appropriate to the issue. **Triage** validates scope, duplicates, type, priority and size; **PRs and commits** retain the existing Conventional Commits format and PR CI validators. Keep issue goals distinct from implementation/PR evidence and avoid internal IDs, personal comments or agent bookkeeping in the title/body.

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

## Issue difficulty (separate from size)

Alongside the existing priority and size review, maintainers and authorized
triagers apply **one difficulty label only when the evidence supports it**:

- `difficulty: beginner`: basic repository skills and clear, bounded checks.
- `difficulty: intermediate`: project-specific implementation or focused
  integration and failure-case validation.
- `difficulty: advanced`: specialist protocol, concurrency, data integrity,
  security, compatibility or architecture knowledge and correctness risk.

Consult the affected current default-branch source, issue evidence, acceptance
criteria, dependencies and overlapping PRs; do not infer difficulty from size,
priority, the title or keywords. If evidence is insufficient, leave difficulty
unset and record why. Re-fetch the saved labels and verify the difficulty or
the recorded reason it remains unset; remove the intake label only after
overall triage is complete. Do not change unrelated labels, priority, size,
ownership or triage status solely to classify difficulty.

Autonomous agents must never relabel existing newcomer-reserved issues; only
human maintainers may classify them without changing the reservation. Difficulty
does not authorize implementation, workflow execution, merging or release.
See the [shared difficulty rubric](https://github.com/cubrid-lab/.github/blob/main/docs/ISSUE_DIFFICULTY.md)
for examples. Existing repository-specific review and validation rules remain
unchanged.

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

Issue titles use a type-only prefix (`feat:`, `bug:`, etc.) without a required scope; see the [local contribution guide](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md) and issue templates.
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
