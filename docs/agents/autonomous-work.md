# Autonomous work guide

> Moved from the root [AGENTS.md](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md) to keep that file short. Scope: agents that work without a person directing each step.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
historical evaluation. Follow the relevant [task guides](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md#task-routing) and
existing validation; actual driver, protocol, CAS/LOB/TLS and database claims
need the applicable live evidence. An offline or mocked result is not live
verification. [Agent evaluations](https://github.com/cubrid-lab/pycubrid/blob/main/agent-evals/README.md) are opt-in evidence
about an attempt, not a merge gate or proof of driver correctness.
Record the task, observed outcomes, limitations and review before widening
participation.

For material agent involvement, describe the agent's role and human
verification honestly; tool names are optional unless needed to reproduce
results. Preserve verified authorship and never represent agent review as
human approval. The existing public API, security, CI and release rules apply.
