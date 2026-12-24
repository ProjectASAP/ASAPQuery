# Identifying stored views

Status: proposal, not implemented.

## Problem

A runtime stores a view's state and reads/looks-up it later. `ViewStateKey` is
meant to say which state is stored: equal keys should mean the same state.

Counter Example: two views hold the p50 of `t.value` over the last 5 minutes. We should have a way to distinguish the two cases because they provide different accuracy properties.

| View | Value | Key today |
|---|---|---|
| Computed exactly | 12.1 | A as the key |
| Read from a KLL summary with `k = 200` | 12.3 | same A |

Goals:

- Equal keys always mean the same stored state.
- A store has one way to look up a view, which also works after a replan.
- New summary types and operators need no change to the key, because the key hashes the whole sub-DAG.

## Concepts

- **View:** a plan node whose output is kept across evaluations.
- **State:** what is stored for a view for one time interval. It may be a
  summary, an exact accumulator state or a final value.
- **Time range:** the actual interval of data, `(start, end]`, that a state
  covers or a read asks for, such as (10:00, 10:01]. It is not part of the key:
  one view has one key and many states, one per interval. Relative windows, such
  as "last 5 minutes", are part of the view's definition and so of the key.
- **Identity:** is this the same view? Decided by equality of keys.
- **Matching:** can this view answer this query? Decided by comparing the
  view's properties with the query's requirements.

The key handles identity only.

## Design

### Interface

```rust
/// Proposed.
pub struct ViewStateKey {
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

**Rule:** anything that affects a state must be on its plan node: in the
operator's arguments (`payload`) or in the summary's size parameters
(`parameters`). A setting kept elsewhere, such as a
hash seed in a runtime's configuration, would be missed by the key.
`Scan` is identified by its source name. Two deployments with different data
under one name must not share a store.

# ASAPQuery-backend part

## Interface

A stored view is found in one way: by `(ViewStateKey, time range)`.

The signatures do not change. `MaterializedView` already carries its
`ViewStateKey`, and the retention that `append` needs.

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

From ASAPPlanner's `crates/types/src/plan/materialized_view/mod.rs` (comments
shortened):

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

The key inside it, on main today and as proposed:

```rust
// Today
pub struct ViewStateKey {
    pub definition_id: String,
    pub state_format_version: u32,
    pub window: Option<ViewWindow>,
    pub logical_properties: LogicalProperties,
}

// Proposed
pub struct ViewStateKey {
    pub sub_dag_id: String,
    pub state_format_version: u32,
}
```

`MaterializedView` itself doesn't change in the proposal; only the type of its
`view_state_key` field does.

The `definition_id`, `window`, and `logical_properties` are contained in
`sub_dag_id`.

## What changes in the current code

The problem is behind the interface: views are identified in different ways.

| Path | Today | After |
|---|---|---|
| `ViewStore` in memory, and its window cache | `node_id` | `ViewStateKey` |
| `Snapshot::query_time_results` | `node_id` | `ViewStateKey` |
| View files on disk | plan-file hash + position in the plan | `ViewStateKey` |
| Collector states | `ViewStateKey` + selection | `ViewStateKey` (selection is still sent, for plan switches) |

## Related docs

- [Tiered view storage](tiered-view-storage.md): how view files are named and
  set aside today.
- [Collector sketch ingest](collector-sketch-ingest.md): how a collector's
  states name their view.
