# ProjectASAP agent policy

- Work in a dedicated Git worktree unless the user explicitly says otherwise.
- For work on a GitHub issue, create the worktree with `./gwt.sh <issue-number>`,
  run from the root of the main checkout. It checks out the issue's
  branch at `.agent/worktrees/<branch-name>`, or prints the path of the worktree that
  already has it. If the issue has no branch, it creates one on GitHub.
- Without an issue, or from a base other than `main`, fetch the base and use
  `git worktree add -b <branch> .agent/worktrees/<worktree-name> <base>`; the default
  base is `origin/main`.
- Do not create worktrees outside the repository root, and never disturb an
  existing dirty working tree.
- Do not use `git add -A` or other broad staging commands; stage only the files
  relevant to the requested change.
- Do not amend commits unless the user explicitly asks you to.
- Keep communication and generated prose concise.
- Prefer the minimally complex implementation that satisfies the requirement.
- Do not introduce a conceptual layer, abstraction, or public interface without
  explaining the concrete need it addresses.
- Comments explain non-obvious intent, invariants, or constraints. Do not
  duplicate the implementation or use comments as a substitute for maintained
  documentation.
- Choose a document's audience before writing it: user, developer, or
  designer/architect/researcher. Do not mix implementation details into user
  documentation.
- Write issues, pull requests, and docs so that a reader who never saw the
  conversation between the agent and the person can understand them.
- Add focused unit and end-to-end coverage in proportion to the behavior being
  changed. Give each new test a short statement of the behavior it verifies.
- Define acceptance behavior before implementation when practical. For
  consequential changes, prefer test design or final review by a person or agent
  that did not implement the change; never claim independence when it did not
  occur.
- For correctness fixes, first establish a regression test that fails for the
  original behavior, then confirm it passes after the fix.
- Commit at incremental logical boundaries when commits are requested.
- Keep pull-request descriptions top-down and concise, in these sections:
  **Summary**, **Review guide**, **Behavior: before → after** (one end-to-end
  example), **Interfaces** (diff blocks, or "None"), **Algorithm changes**,
  **Decisions and open questions**, **Verification**, and **Follow-ups**. Omit
  a section that does not apply, except **Interfaces**. The
  `asap-pr-authoring` skill in
  [agent-standards](https://github.com/ProjectASAP/agent-standards/tree/main/skills)
  says how to fill in each one; the skills are not in this repository.
- Agents must not complete fields reserved for human judgment, approval, or
  attestation.
- Do not create, push, or publish commits or pull requests unless the user has
  authorized those external changes.
