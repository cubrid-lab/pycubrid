# Writing guide

> Moved from the root [AGENTS.md](https://github.com/cubrid-lab/pycubrid/blob/main/AGENTS.md) to keep that file short. Scope: issues, pull requests, reviews, documentation and code comments.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
