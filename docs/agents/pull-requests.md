# Pull request guide

> Moved from the root [AGENTS.md](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md) to keep that file short. Scope: preparing, writing, reviewing and merging a pull request.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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

## Development Workflow (pycubrid)

Every contribution follows the **same review criteria**, whether implemented
by a person, OpenCode, Codex, Claude Code, ChatGPT, Copilot, or another tool.
No particular AI reviewer or pre/post-review sequence is a prerequisite.
See [CONTRIBUTING.md](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md) for this repository's validation commands.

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

## Commit Convention

Pull request titles and commit subjects follow
[CONTRIBUTING.md - Pull request and commit titles](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md#pull-request-and-commit-titles):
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
[`release-please-config.json`](https://github.com/cubrid-lab/pycubrid/blob/main/release-please-config.json) (see [RELEASING.md](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASING.md)).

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
