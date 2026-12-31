---
status: accepted
area: docs
tracking_issue: 1107
---

# RFC 1106: Organizing docs

Audience: anyone who writes, reviews or looks for docs in this repository.

This RFC describes the organization of documentation in the repo, and how docs are added or updated. Part of this was discussed in [#1052](https://github.com/ProjectASAP/AsapDB/issues/1052), but you do not need to read it to follow this document.

## Problem

In December 2026, `docs/` already had separate folders for users and
developers. The design docs in `docs/design/` had 58 of the
130 docs, and many were stale.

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
  or a decision made at some earlier point.
- An author knows where a new doc goes, and which docs a code change affects.
- The process adds little work to a normal PR.

## Proposal

We define two kinds of documents. (1) A Request For ~Comment~ Change (RFC) describes a substantial addition or update to the design of the AsapDB system. An RFC reflects a design decision that was made at some point in time (and may not be accurate in the current state of the code). Tracking design changes as RFCs helps us keep track of how the design of AsapDB has evolved.
(2) The second kind of document (ideally) reflects the current state of the code. This includes guides for users, developers, and researchers. User guides are used by those who want to use AsapDB as it is. Developer guides are for those who want to contribute to AsapDB by adding features, such as new synopses or new database connectors. Architecture guides describe the design of AsapDB at a higher-level and are useful for both developers and researchers. (The line between developers and researchers is blurred nowadays.)

## Folder layout

```text
docs/
├── README.md           entry point
├── user-guide/         using and deploying AsapDB
│   ├── getting-started/
│   ├── concepts/
│   ├── workload/
│   ├── connectors/
│   ├── operate/        deployment, configuration, monitoring
│   └── troubleshooting/
│   └── examples/       simple examples to help users
├── library-guide/      using AsapDB in an external application
│   ├── getting-started/
│   └── examples/       simple examples to help library users
├── reference/          what is supported
│   ├── cli/
│   ├── api/
│   ├── configuration/
│   └── workload/       workload, plan and deployment-capabilities files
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
└── rfcs/               history of design decisions and proposals
    ├── README.md       index by status (generated automatically)
    ├── template.md
    └── 1042-command-line.md
```

| Folder | Main readers | Question it answers | Must match |
|---|---|---|---|
| `user-guide/` | Users | How do I use AsapDB for a given workload? | Current release |
| `library-guide/` | Users | How do I embed AsapDB inside my application? | Current release |
| `reference/` | Users and developers | What API/CLI/configurations are supported? | Current release |
| `developer-guide/` | Developers | How do I change and test AsapDB? | Current code |
| `architecture/` | Developers and researchers | How does AsapDB work, and why? | Current architecture |
| `rfcs/` | Developers and researchers | What was proposed or decided, and why? | Nothing: it is history |

The main distinction is between the last row and the others. **A doc outside
`rfcs/` is true today, and we keep it true. A doc in `rfcs/` records a decision,
and it may differ from today's code.**

`architecture/` explains the architecture and design of the system. This includes the design of the planning algorithm, how plans are represented and stored, how plans are executed, etc. Details of crates, types and functions go in `developer-guide/`.

## RFCs

### When to write one

RFCs should be written for substantial design changes such as a new planning algorithm, a new execution engine, a new IR inside the planner, etc.
Deciding whether something is substantial or not is subjective, and at the discretion of the maintainers.

### File name and header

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

### Lifecycle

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

### Workflow

1. **Propose.** Open a draft PR with the RFC. Add the PR number to the file name.
2. **Iterate.** Iterate on the RFC with collaborators. During this process you may also end up creating a tracking issue that describes how this design will be implemented.
3. **Agree.** Once the design is converged on, update it to have `status: accepted`. Mark the PR ready for review. Merge it once it is approved. Update the tracking issue if required.
4. **Build.** Each code PR updates the user and developer docs for the behavior it adds. If the code departs from the RFC, the same PR edits the RFC and says why.
5. **Finish.** The last code PR sets `status: implemented`, and updates `architecture/` if the way the system works has changed.

A feature that needs no RFC only has step 4, without the RFC edits.

## Keeping the other docs current

Once an RFC is implemented, we stop updating it and maintain the other docs instead. A PR that changes the system updates the docs that describe it. A PR that changes a decision also adds a new RFC.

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

## Checks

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
