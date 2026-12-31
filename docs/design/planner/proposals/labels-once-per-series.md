# Labels once per series

**Status:** Proposal; not implemented. Stored rows already hold no label text;
what is missing is one memo group for the states that differ only in the labels
they carry.

**Audience:** Planner designers and implementers of Stage 0/Pass 2 (memo
groups of per-series states), the cost model (`asap-cost`) and the
executor's stored views (`asap-executor`, `DataStore`).

## Example

The dashboard at 10,000 series
(`tools/planner/dag-viewer/workloads/typical-dashboard-10k/workload.json`) reads
`data_total` in four queries:

| Query | Labels its scan carries |
| --- | --- |
| `sum by (job) (rate(data_total[5m]))`, `topk(5, sum by (job) (rate(data_total[5m])))` | `job` |
| `sum by (region) (increase(data_total[1h]))` | `region` |
| `sum by (service) (rate(data_total[1h]))` | `service` |
| `topk(10, sum by (service, job) (increase(data_total[15m])))` | `job`, `service` |

Every one keeps a per-series counter state of `data_total`, so queries with the
same window width could read one tumbling-window chain. But the front end scans
the metric with only the labels the query reads, and a stored window row carries
those labels beside its state. The first row's two queries share a scan; in all
there are four scans, hence four memo groups, and no chain over one is ever read
by a query over another. The `region` and `service` queries read the same hour,
every 30 s, from two identical 30 s chains.

A chain over the scan of every label could serve all four queries. Today
it could not replace the narrow ones at no extra cost:

- each of its rows holds a dictionary key for `job`, `region` and `service`:
  4 bytes per label per series per window (`key_bytes_per_label_column`) more
  than a chain without them;
- each reader reads it through a `Project` back to its own labels, an
  operator with its own cost per row.

So it costs more than any one narrow chain in memory and in query work.
A plan that needs only one of the narrow chains pays more with it.

A series' labels are a function of its series identity, which every stored
row already carries as a dictionary key. This proposal keeps no label column
beside a state: a window row is its window end, its series identity and its
state. A read names the labels it needs, and the store derives them from the
identity. Then the chains of one width are one memo group by construction, and
sharing one costs no more storage or refresh work than a narrow one.

## 1. Components

### 1.1 Today

- A per-series state over a PromQL metric scans the metric with
  `schema = (ts, value, <labels the query reads>, $promql_series_identity)`.
- A chain's stored rows are `(window_end, keys, state)`
  (`DataStore::read_materialized_view`), where `keys` are the scan's labels
  and the series identity.
- The view store keeps no label text per row: a label column that follows from
  the identity is rebuilt from it on read, one value per distinct identity
  (`IDENTITY_LABEL` in
  `crates/core/data-plane/asap-storage-engine/src/segment.rs`).
- Cost: a stored per-series row is charged 4 bytes for its state's offset and 4
  per text column, the identity and each label
  (`state_row_bytes_beside_state`), plus the state's bytes. A `Project` over
  states has its own cost per row.

### 1.2 Proposed

- **Series-keyed per-series state.** A per-series state of a metric (a
  `SummaryAgg` with `Reduction::PerEntity` over a predicate-free scan)
  scans the metric with `(ts, value, $promql_series_identity)`, whatever
  labels its query reads. Its rows are `(window_end, identity, state)` for
  a chain, and `(identity, state)` otherwise.
- **Labels of a read.** The first operator above the state that needs
  labels gets them from a label read. It is a `Project` whose items are
  `ScalarExpr::SeriesLabel { identity, label }`: the
  label's value in the series identity, or the empty string if the series lacks
  the label, as a raw-data read fills it.
- **Label read folded into a view read.** A `Project` of only column
  references and `SeriesLabel` items, directly over a `TimeRange` over a
  view, is part of that view read. The read's schema lists the labels, and
  the store fills them from the identity. It is costed as the read, not as
  a separate operator (section 2.3).

### 1.3 The definitions touched

`crates/core/planner/asap-types/src/ir/scalar/mod.rs`, one variant added to
`ScalarExpr`, the others as today:

```rust
/// The value of label `label` in the PromQL series identity in column
/// `identity`; empty when the series has no such label.
SeriesLabel { identity: Col, label: String },
```

`crates/core/planner/asap-executor/src/sources/data_store.rs`, one field added:

```rust
pub struct MaterializedViewRequest<'a> {
    /// `(start, end]` in milliseconds: the rows the read selects (as today).
    pub time_range_ms: (i64, i64),
    /// The slot's columns: the view node's schema, followed by the labels
    /// in `labels`.
    pub schema: &'a SchemaRef,
    /// The labels the read asks for beside each row, each filled from the
    /// row's series identity (empty when the series lacks it).
    pub labels: &'a [String],
}
```

`state_row_bytes_beside_state`
(`crates/core/planner/asap-cost/src/node/state_bytes/mod.rs`) is unchanged. A
series-keyed state's schema has no label column, so a stored row is charged
4 + 4 bytes beside its state.

## 2. Algorithm

### 2.1 Front end and Stage 0

For each per-series state over a predicate-free metric scan, the scan's
schema keeps only `ts`, `value` and the series identity. The labels the
query reads are added by a `Project` of `SeriesLabel` items directly above
the state's readers that need them, such as the `Aggregate by (job)` above
`rate()`. Hash-consing then makes the
four `data_total` scans one group (their schemas are equal), and the counter
state groups one group per range.

### 2.2 Pass 2 and Stage 2

Unchanged. Chains are built under state groups as today, one per width, so state
groups over the one scan share a chain when they have the same width. No widened
scan and no `Project` candidate is ever offered.

On the dashboard, by the current width rule, the four counter chains (5 s for
`job`, 20 s for `job` and `service`, 30 s for `region` and for `service`) become
three: only the two 30 s ones merge. Wider levels of one width merge too, since
each is a chain over the same scan. The original proposal (2026-11-22) estimated 5
narrow chains in place of 11 for the whole dashboard, without counting that the
widths differ. Neither count has been run; see the open question on widths.

### 2.3 Cost

- Stored row: `4 + 4 + state` bytes per window per series, 4 fewer per label than
  today.
- A label read folded into a view read costs, per row read, the measured
  cost of producing a label from an identity, `SeriesLabel` per label
  (calibrated as `ns_per_series_label`), and the bytes of its label columns in
  the read's output rows. Not folded (over any other operator), it is a
  `Project` costed per row as today, with the same per-label cost.
- **Exactness of sharing.** Two queries whose per-series states differed
  only in carried labels now have one state group, built once. Any plan
  that kept both of the old chains now keeps one, at no more bytes per
  window and the same refresh work per row: a chain's update work does not
  depend on labels it no longer carries. Each reader pays its label read
  per row for its own labels, the same whichever reader shares the chain.
  Every other cost of a plan is no higher than before, and no plan is offered a
  choice between a shared and a narrow chain. The replacement is not a rule; the
  narrow chains do not exist.
- **What it costs.** Each query reading a label pays the label read once
  per row per step at query time, which today is not charged. On the dashboard,
  `sum by (job)` over 10,000 series reads 10,000 labels per step. The cost per
  label (`ns_per_series_label`) must be measured before this is costed.

### 2.4 Executor

- The kernels that build and seal per-series states key them by series
  identity only (they already carry it).
- `read_materialized_view` and `read_raw_data` fill `request.labels`
  from each row's identity. A view store that already rebuilds label columns this
  way needs only to take the label names from the request.
- `SeriesLabel` in other expressions decodes the identity
  (`decode_series_identity` in
  `crates/core/planner/asap-executor/src/series_identity.rs`).

## 3. Code interface

Paths are relative to `crates/core/planner/`.

| Change | Where |
| --- | --- |
| `ScalarExpr::SeriesLabel { identity, label }` | `asap-types/src/ir/scalar/mod.rs`; evaluation in `asap-executor/src/expressions/` |
| Per-series states scan only `ts`, `value`, identity; labels added by a `Project` of `SeriesLabel` above them | PromQL lowering in `asap-frontend-promql/` and `asap-types/src/ir/schema/series_identity.rs` |
| `MaterializedViewRequest::labels`, `RawDataRequest::labels` | `asap-executor/src/sources/data_store.rs` and every `DataStore` |
| A label `Project` over a view read folded into the read | `asap-executor/src/physical_planner/mod.rs` (slot schema) and `asap-cost/src/node/usage/mod.rs` (the read's cost with its labels) |
| `ns_per_series_label` (measured) | `asap-cost/src/measured.rs`, calibration files in `tools/planner/dag-viewer/cost-inputs/` |

## 4. Decisions and open questions

- **Open:** widths. To share one chain, readers on different schedules would need
  a common width: Pass 2 would have to offer a state group the narrower widths of
  other state groups over the same rows. Without that, the saving is limited to
  queries of equal width.
- **Open:** whether labels a query only groups by (never outputs) could be
  read from the identity inside the aggregate itself, saving the label read.
- **Open:** the lineage of a `SeriesLabel` column. Rollup matching and the error
  contract of a filter need a label's lineage to be the source column it is copied
  from; an expression column is otherwise `Computed`, which would lose them.
- **Open:** SQL tables are unaffected (no series identity); this applies to
  PromQL metrics only.

## 5. Test plan (failing tests first)

| # | Test | Checks | Fails today because |
| --- | --- | --- | --- |
| L1 | `per_series_states_over_different_labels_are_one_group` (stage0) | the four `data_total` scans of the example are one memo group, and so are their counter states per range | four groups |
| L2 | `a_series_label_reads_its_identity` (executor) | `SeriesLabel` returns each label of an encoded identity, the empty string for a missing label | no such expression |
| L3 | `a_view_read_fills_the_labels_it_asks_for` (executor) | a chain's read with `labels = ["job"]` returns each window row with its series' `job`, byte for byte equal to today's stored `job` | no such field |
| L4 | `sharing_a_series_keyed_chain_answers_as_before` (integration) | the dashboard's answers with the shared 30 s counter chain equal today's answers with two, every step | one chain cannot serve two label sets |
| L5 | `a_series_keyed_chain_costs_no_more_than_a_narrow_one` (cost) | stored bytes per window and refresh work per row of the shared chain equal those of each old narrow chain, less the labels' dictionary keys | each label column is charged per row |
| L6 | dashboard measurement | memo groups and chain groups before and after; cost model 1 and 3 planning time and plan cost against `main` | measurement, not a failing test |
