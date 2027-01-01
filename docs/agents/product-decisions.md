# Product decision guide

> Moved from the root [AGENTS.md](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md) to keep that file short. Scope: new features, public API, dependencies and support changes.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
