# Identifying stored views

Status: proposal, not implemented.

## Problem

A runtime stores a view's states and looks them up later. `ViewStateKey` is
meant to say which view a state belongs to: with equal keys, states for the same
time range should be the same.

Counter Example: two views hold the p50 of `t.value` over the last 5 minutes. We should have a way to distinguish the two cases because they provide different accuracy properties.

| View | Value | Key today |
|---|---|---|
| Computed exactly | 12.1 | A as the key |
| Read from a KLL summary with `k = 200` | 12.3 | same A |

Goals:

- Equal view ids and equal time ranges always mean the same stored state.
- A store has one way to look up a view, which also works after a replan.
- Adding a new summary type or operator does not require adding a field to the view id.

## Concepts

- **View:** the output of a plan node that is kept across evaluations. Nodes in
  different plans are the same view if they have the same sub-DAG and state
  format.
- **State:** what is stored for a view for one time interval. It may be a
  summary, an exact accumulator state or a final value.
- **Time range:** the actual interval of data, `(start, end]`, that a state
  covers or a read asks for, such as (10:00, 10:01]. It is not part of the
  view id: one view has one id and many states, one per interval. Relative
  windows, such as "last 5 minutes", are part of the view's definition and so of
  its id.
- **Identity:** is this the same view, possibly in another plan? Decided by
  equality of view ids. One state is identified by its view's id and its time
  range.
- **Matching:** can this view answer this query? Decided by comparing the
  view's properties with the query's requirements.

The view id handles identity only.

| | Identified by | Example |
|---|---|---|
| View | `ViewId` | 1-minute KLL windows of `t.value`, `k = 200` |
| One state | `(ViewId, time range)` | that view's KLL for (10:00, 10:01] |

`ViewId` replaces today's `ViewStateKey`; it identifies the view and not one
state. It is not the `node_id`, which is a view's position in one plan: a view
that a replan leaves unchanged keeps its `ViewId`.

## Design

### Interface

```rust
/// Proposed; replaces `ViewStateKey`.
pub struct ViewId {
    /// Content id of the sub-DAG from the `Scan`s up to the view node.
    pub sub_dag_id: String,
    /// The byte format the state is written in.
    pub state_format_version: u32,
}
```

### Computing `sub_dag_id`

Start at the view node and hash each node together with the ids of its inputs:

```rust
/// Proposed.
fn sub_dag_id(node) -> String {
    content_id(
        node.payload with each input replaced by sub_dag_id(input),
                              // the operator and its arguments, e.g. KLL, 1m windows
        node.parameters,      // the summary's size parameters (θ), e.g. k = 200
        node.output_schema,
    )
}
```

"Input" means every node the payload refers to, including those inside scalar
expressions. Each node is hashed once, so the cost is linear in the size of
the sub-DAG.

Example, a p50 read from a KLL summary (ids shortened, `output_schema` left
out):

```
Scan t                       hash(Scan t)                     = "a1"
  └▶ KLL chain, 1m, k=200    hash(chain 1m, k=200, "a1")      = "b2"
       └▶ last 5 minutes     hash(TimeRange 5m, k=200, "b2")  = "c3"
            └▶ merge         hash(Merge, k=200, "c3")         = "d4"
                 └▶ p50      hash(Estimate p50, "d4")         = "e5"
```

With `k = 400`, `b2` changes, and so does every id above it.

Nested summaries need no special handling. For `p50(p90(x))`, using a summary
only for the inner p90 and using one only for the outer p50 are different
sub-DAGs, so they have different ids.

New summary types and operators need no new field in `ViewId`: their type,
arguments and parameters are on their plan nodes, so they are already hashed.

**Rule:** anything that affects a state and can differ between views must be on
its plan node: in the operator's arguments (`payload`) or in the summary's size
parameters (`parameters`).

**Mergeable states:** states with equal view ids must be mergeable. What decides
this is on the plan node (summary type and size parameters), except what is fixed
for every view, such as the summary library's hash function and seeds. Changing
those must raise `STATE_FORMAT_VERSION`. If they ever differ between views, they
must move into `parameters`.

`Scan` is identified by its source name. Two deployments with different data
under one name must not share a store.

# Data plane part

## Interface

A stored view is found in one way: by `(ViewId, time range)`.

The signatures do not change. `MaterializedView` already carries its id, and the retention that `append` needs.

```rust
impl DataStore for Snapshot {
    /// The states whose intervals exactly tile the requested range, or an
    /// error if any is missing. With a declared stream start, time before
    /// the stream counts as empty, not missing.
    fn read_materialized_view(&self, view: &MaterializedView,
        request: &MaterializedViewRequest, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error>;
}

impl ViewStore {
    /// Add a new window.
    pub fn append(&mut self, view: &MaterializedView,
        time_range_ms: (i64, i64), batches: Vec<Batch>) -> Result<(), Error>;

    /// Merge late samples into a stored window, as a new revision.
    pub fn merge_late(&mut self, view: &MaterializedView,
        time_range_ms: (i64, i64), revision: u64, late: Vec<Batch>,
        insert: bool) -> Result<Option<Vec<Batch>>, Error>;
}
```

From the planner types crate, `crates/core/planner/asap-types/src/plan/materialized_view/mod.rs`, today
(comments shortened):

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedView {
    /// The node whose output is materialized.
    pub node_id: PhysicalASAPNodeId,
    /// The plan it belongs to: with `node_id`, its address in one installed plan.
    pub(crate) plan_id: String,
    /// What its stored state is, in any plan.
    pub(crate) view_state_key: ViewStateKey,
    /// Which run refreshes it.
    pub(crate) refresh: MaterializedViewRefresh,
    /// What it computes and which rows went in.
    pub(crate) coverage: ViewCoverage,
    /// What its refresh reads.
    pub inputs: MaterializedViewInputs,
    /// How far back from the newest evaluation time its rows are kept.
    /// `None` for a view refreshed once: kept until the plan is removed.
    pub(crate) retention_ms: Option<u64>,
}
```

The `pub(crate)` fields are read through methods:

```rust
impl MaterializedView {
    pub fn plan_id(&self) -> &str;
    pub fn view_state_key(&self) -> &ViewStateKey;
    pub fn refresh(&self) -> MaterializedViewRefresh;
    pub fn coverage(&self) -> &ViewCoverage;
    pub fn retention(&self) -> ViewRetention;
}
```

The id inside it, on main today and as proposed:

```rust
// Today
pub struct ViewStateKey {
    pub definition_id: String,
    pub state_format_version: u32,
    pub window: Option<ViewWindow>,
    pub logical_properties: LogicalProperties,
}

// Proposed
pub struct ViewId {
    pub sub_dag_id: String,
    pub state_format_version: u32,
}
```

In `MaterializedView`, only this field changes:

| Today | Proposed |
|---|---|
| `view_state_key: ViewStateKey` | `view_id: ViewId` |
| `MaterializedView::view_state_key()` | `MaterializedView::view_id()` |
| `asap.view_state_key`, in collector messages | `asap.view_id` |

The rename belongs in the same change as the new fields, which already breaks the
format shared with the collector.

The `definition_id`, `window`, and `logical_properties` are contained in
`sub_dag_id`.

## What changes in the current code

The problem is behind the interface: views are identified in different ways.

| Path | Today | After |
|---|---|---|
| `ViewStore` in memory, and its window cache | `node_id` | `ViewId` |
| The storage engine's `Snapshot`, its `query_time_results` | `node_id` | `ViewId` |
| View files on disk | plan-file hash + position in the plan | `ViewId` |
| Collector states | `ViewStateKey` + selection | `ViewId` (selection is still sent, for plan switches) |

## Related docs

- [Tiered view storage](tiered-view-storage.md): how view files are named and
  set aside today.
- [Collector sketch ingest](collector-sketch-ingest.md): how a collector's
  states name their view.
