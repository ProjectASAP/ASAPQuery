# Design docs

Why the code is the way it is: settled design decisions.

## Index

The design records are in
[docs/design/](https://github.com/ProjectASAP/AsapDB/tree/main/docs/design/). The developer guide's [Architecture](architecture/data-plane.md)
page is the current overview; the records below explain individual
features in depth. Some predate the current folder layout and say so at
the top.

| Design doc | Status | Covers |
|---|---|---|
| [Data plane demo](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/data-plane-demo.md) | Implemented | Ingest, precompute and queries of the data plane, and the comparison against VictoriaMetrics |
| [Parallel precompute](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/parallel-precompute.md) | Implemented | Building views as samples arrive, in parallel over shards |
| [Tiered view storage](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/tiered-view-storage.md) | Implemented | Memory tier, on-disk segments, read path and memory accounting |
| [Collector sketch ingest](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/collector-sketch-ingest.md) | Proposal (its header); `--collector-views` implements its core | Views built by the collector and ingested over OTLP |
| [Planner design docs](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/planner/README.md) | Mixed (each says) | The planner's concepts, architecture, decisions and proposals |
| [Identifying stored views](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/stored-view-identity.md) | Proposal | One id per stored view (a hash of its sub-DAG) and one way to look it up, also after a replan |
| [Command line](https://github.com/ProjectASAP/AsapDB/blob/main/docs/rfcs/1042-command-line.md) | Accepted | One `asapdb` command, a configuration file, and planning at server startup |
| [Data plane and demo plan](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/demo-plan.md) | Plan | Ties the three component designs together for the single-server demo |
| [Data plane design](https://github.com/ProjectASAP/AsapDB/blob/main/docs/design/data-plane-design.md) | Draft (open TODOs) | How the ingest-time and query-time engines spread a DAG forest over threads and move data between them |

## How to propose a design

Add a Markdown file to `docs/design/` in a pull request: audience and
context, problem, goals and non-goals, the design (components, then how
they work, then code interfaces), decisions and alternatives considered.
Link it here.
