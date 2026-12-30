---
status: accepted
area: docs
tracking_issue: 1107
---

# Organizing the docs

Audience: everyone who writes, reviews or looks for docs in this repository.

This RFC says where each kind of doc lives, how a design is proposed and
recorded, and which docs a code change must update. The discussion was in
[#1052](https://github.com/ProjectASAP/AsapDB/issues/1052). You do
not need to read it to follow this document.

## Problem

In December 2026, `docs/` already had separate folders for users and
developers. The design docs were the problem. `docs/design/` held 58 of the
130 docs and about 80% of the words, and a reader could not tell which of them
to trust:

- **Status was missing or unclear.** About 20 docs had no status, and the
  others described it in free text.
- **Folders contradicted the content.** The planner's design docs were split
  into `concepts/`, `architecture/`, `decisions/` and `proposals/`. A design was
  supposed to be in `proposals/` until it was accepted, but nobody moved the
  files. `proposals/` held implemented designs, `architecture/` held three docs
  marked "historical", and `decisions/` never gained a doc after it was created.
- **One file did two jobs.** `planner-layering.md` was labeled a proposal, but
  other docs cited it as the definition of the planning stages.
- **Agreed but unbuilt designs had no clear place.** An example is the single
  `asapdb` command line
  ([#1042](https://github.com/ProjectASAP/AsapDB/pull/1042)).

## Goals

- A reader can tell from a doc's location whether it describes the system today
  or a decision made at some point.
- An author knows where a new doc goes, and which docs a code change affects.
- The process adds little work to a normal PR.

Non-goals: rewriting the user docs, and choosing how the docs site looks.

## Design

### Folders

```text
docs/
├── README.md           entry point, by audience
├── user-guide/         using and deploying AsapDB
│   ├── getting-started/
│   ├── concepts/
│   ├── workload/
│   ├── connectors/
│   ├── operate/        deployment, configuration, monitoring
│   └── troubleshooting/
├── library-guide/      embedding the planner as a library
├── reference/          what is supported, exactly
│   ├── cli/
│   ├── api/
│   ├── configuration/
│   └── workload/       workload, plan and deployment-capabilities files
├── examples/           sample workload files that the docs and tests load
├── developer-guide/    building, testing and changing the code
│   ├── planner/
│   ├── howtos/
│   ├── debugging/
│   └── performance/
├── architecture/       how the system works and why
│   ├── README.md
│   ├── planning-stages.md
│   ├── ir.md
│   ├── accuracy-model.md
│   ├── cost-model.md
│   ├── planner-runtime-contract.md
│   └── data-plane.md
└── rfcs/               proposals and decision history
    ├── README.md       index by status, generated
    ├── template.md
    └── 1042-command-line.md
```

| Folder | Main readers | Question it answers | Must match |
|---|---|---|---|
| `user-guide/` | Users and operators | How do I use AsapDB for a given workload? | Current release |
| `library-guide/` | Application developers | How do I embed AsapDB inside my application? | Current release |
| `reference/` | Users and integrators | What API/CLI/configurations are supported? | Current release |
| `examples/` | Users and developers | Examples of why AsapDB is useful? | Tested examples |
| `developer-guide/` | Contributors | How do I change and test AsapDB? | Current code |
| `architecture/` | Contributors, researchers, architects | How does AsapDB work, and why? | Current architecture |
| `rfcs/` | Contributors and maintainers | What was proposed or decided, and why? | Nothing: it is history |

The main distinction is between the last row and the others. **A doc outside
`rfcs/` is true today, and we keep it true. A doc in `rfcs/` records a decision,
and it may differ from today's code.**

`architecture/` explains ideas such as the planning stages, the accuracy model
and the cost model. Details of crates, types and functions go in
`developer-guide/`. Keep `architecture/` short, because every doc in it has to be
maintained.

### RFCs

RFCs should be written for substantial design changes such as a new planning algorithm, a new execution engine, a new IR inside the planner, etc.
Deciding whether something is substantial or not is subjective, and at the discretion of the maintainers.

An RFC is one file, `<PR number>-<name>.md`, numbered after the PR that adds it.
It starts with a header:

```yaml
---
status: accepted           # the status once this PR merges
area: planner              # or data-plane, collector, cli, docs
tracking_issue: 1234
superseded_by: other.md    # only if superseded
---
```

### RFC lifecycle

Before an RFC merges, its PR shows its state. After that, its header does.

| State | Where it shows |
|---|---|
| Draft | Draft PR |
| Proposed | Open PR |
| Rejected | Closed PR, with the reason in a comment |
| Accepted | Merged, `status: accepted` |
| Built | `status: implemented` |
| Replaced by another RFC | `status: superseded`, with `superseded_by` |
| Dropped after it was accepted | `status: abandoned`, with a one-line reason in the RFC |

**Merging the PR accepts the RFC.** The author therefore writes
`status: accepted` before asking for review. The PR needs approval from someone
other than the author, like any other PR.

An `accepted` RFC can still be edited. An `implemented` RFC is frozen: only its
status and links change. The file never moves.

### Workflow: new RFC

1. **Propose.** Open a draft PR with the RFC. Add the PR number to the file name.
2. **Iterate.** Iterate on the RFC with collaborators. During this process you may also end up creating a tracking issue that describes how this design will be implemented.
3. **Agree.** Once the design is converged on, update it to have `status: accepted`. Mark the PR ready for review. Merge it once it is approved. Update the tracking issue if required.
4. **Build.** Each code PR updates the user and developer docs for the behavior it adds. If the code departs from the RFC, the same PR edits the RFC and says why.
5. **Finish.** The last code PR sets `status: implemented`, and updates `architecture/` if the way the system works has changed.

A feature that needs no RFC only has step 4, without the RFC edits.

### Workflow: change to something that exists

| Change | RFC | Other docs |
|---|---|---|
| Bug fix or refactor with no visible or structural change | None | None |
| Refactor that moves crates or interfaces | None, unless it reverses a decision | `developer-guide/` |
| Behavior changes, but no decision is reversed | None | The user or developer docs it affects |
| Reverses one decision in an implemented RFC | New RFC, linked beside the old decision; the old RFC stays `implemented` | All that it affects, including `architecture/` |
| Replaces an implemented RFC | New RFC; the old one becomes `superseded` | All that it affects, including `architecture/` |

For example, take the single `asapdb` command line, once its RFC is accepted:

- While building it, we find that `asapdb status` needs another state. That PR edits the RFC.
- After it ships, we add a `--quiet` flag. That PR updates only `reference/`.
- After it ships, we split out a separate client. This reverses the decision to have one executable, so it needs a new RFC.

### Checks

- `scripts/ci/check_docs.py` checks each RFC's header, and that the index in `rfcs/README.md` is current.
- The PR template asks which docs were updated, or why none were.

CI cannot tell whether a doc is still true. That is left to the author and the
reviewer.

## Decisions and alternatives

| Decision | Alternative | Why |
|---|---|---|
| Status goes in a header | One folder per status, as [Thanos](https://github.com/thanos-io/thanos/tree/main/docs) does | Each status change would move the file and break links. We had tried a form of this, and the files were not moved. |
| Maintained docs are separate from RFCs | Keep each design doc current after it is built | We would have to maintain two descriptions of the same behavior. [Python](https://github.com/python/peps/blob/main/peps/pep-0001.rst) also treats finished proposals as history. |
| `architecture/` is its own folder | Put these explanations in `developer-guide/` | Researchers and architects need the ideas without the code details. |
| `architecture/` and `rfcs/` are at the top level | Put both under `design/` | They follow opposite rules: one is kept current and the other is frozen. |
| An RFC uses its PR number | Count up from `0001` | Two open PRs could claim the same number. |
| The PR shows whether an RFC is proposed or accepted | Change `status` from `proposed` to `accepted` after approval | GitHub dismisses our approvals when a new commit is pushed, so the change would need a second approval. |
| The header says when an RFC is implemented | Track that only in the tracking issue, as [OTel-Arrow](https://github.com/open-telemetry/otel-arrow/blob/main/rust/otap-dataflow/rfcs/README.md) does | A reader should not have to open GitHub to learn whether a design was built. |
| Task lists stay in the tracking issue | Keep implementation plans in docs | Plans go stale as soon as the work is done. |
| RFCs stay in this repository | A separate repository, as [Prometheus](https://github.com/prometheus/proposals) has | It is too heavy for a project of this size. |

## Moving the existing docs

- `library-user-guide/` becomes `library-guide/`, and `cli-reference/` and
  `api-reference/` move into `reference/`.
- `design/` becomes `uncategorized/`, a temporary folder for docs that nobody has
  sorted yet. Each doc is then moved, merged, turned into an RFC or deleted. A
  design that we never agreed on stays there until we accept it or drop it.
  `uncategorized/` is deleted once it is empty.
- Existing docs that become RFCs keep their names, without a number. Many came
  from the ASAPPlanner repository, whose PR numbers can clash with this one's.

The list of PRs is in
[#1107](https://github.com/ProjectASAP/AsapDB/issues/1107).
