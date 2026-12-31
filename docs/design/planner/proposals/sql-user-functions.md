# User-defined SQL functions

## Goal

Data-quality workloads call functions no SQL engine ships, such as
`gini_impurity(c)`. Today the SQL frontend rejects every query that calls one:
114 of the 541 queries in sidra's six TPC-H data-quality workloads. In the end
state, a user registers each function as a SQL template (a *macro*), the
frontend expands it, and the query plans. For a function the planner has a
sketch for, the macro names the planner's own aggregate, so the plan can use
the sketch.

**Motivation.**

- **Coverage.** About a fifth of these data-quality checks cannot be planned
  today.
- **Sketches.** `mode_frequency`, `gini_impurity` and `iqr` account for 40 of
  the rejected queries. ASAPPlanner already has sketches for the statistics
  behind them, but never sees them, because the function name is unknown.
- **No Rust per function.** sidra already defines 32 such functions as SQL
  templates. ASAPPlanner should reuse those definitions, not re-implement
  each function in Rust.
- **Meaning per workload.** One name can mean different things in different
  systems. ClickHouse's `entropy` is in bits; sidra's `entropy` is in nats.
  The workload, not the planner, should say which one a query means.

## Glossary

- **sidra**: the data-quality system whose workloads these queries come from
  (`../sidra`).
- **Lowering**: turning one SQL query into ASAPPlanner's operator DAG (the
  *IR*). `lower_sql(query: &str, catalog: &SqlCatalog) ->
  Result<Rc<OperatorNode>, SqlError>`.
- **Aggregate kind**: what one aggregate in the IR computes: a variant of the
  `AggIntent` enum, e.g. `Quantile { q }`, `Cardinality`, `FrequencyL2`.
- **Sketch**: a small summary that answers an aggregate approximately, e.g.
  *KLL* for quantiles, *UnivMon* for frequency entropy and L2.
- **Capability table**: the table that lists, per aggregate kind, the
  sketches that can answer it (`crates/core/planner/asap-types/src/summary_type/capability.rs`).
- **Stage 1, Pass 1**: the planner stage that offers, for each aggregate, an
  exact candidate plus one candidate per sketch the capability table lists.
  **Stage 3** picks the cheapest candidates that meet the accuracy target.
- **Native function**: a SQL aggregate DataFusion knows, which lowering maps
  to an aggregate kind, e.g. `median(x)` → `Quantile { q: 0.5 }`. Listed in
  `NATIVE_FUNCTIONS` (`crates/core/planner/asap-sql-function-catalog`).
- **ClickHouse builtin**: a ClickHouse aggregate DataFusion does not know.
  Lowering registers a placeholder so DataFusion accepts the name, then maps
  the call to an aggregate kind, e.g. `uniqExact(x)` → `count(DISTINCT x)` →
  `Cardinality`, or `entropy(x)` → `FrequencyEntropy`. Listed in
  `CLICKHOUSE_BUILTINS`.
- **Macro**: a function name, its parameters and a SQL body. Each call is
  replaced by the body, with the call's arguments substituted.
- **One-column function**: called like `avg(c)`, on columns of the query's
  own table, e.g. `gini_impurity(l_shipmode)`, `cramers_v(a, b)`.
- **Two-table function**: takes two tables as arguments and compares them,
  e.g. `tvd_similarity(online, (k), (v), training, (k), (v))`.

## Today

One query from the `tpch_gate_complex_rich` workload:

```sql
WITH metric AS (SELECT gini_impurity(l_shipmode) AS m FROM lineitem)
SELECT m, m BETWEEN 0.85 AND 0.8572 AS ok FROM metric
```

`lower_sql` returns `Err(SqlError)` with `Invalid function 'gini_impurity'`.
DataFusion rejects the unknown name when it turns the parsed SQL into a
logical plan, before ASAPPlanner's own lowering runs.

Ways a function name reaches an aggregate kind today:

| Mechanism | Example | Added by |
|---|---|---|
| Native function | `median` → `Quantile` | Rust code |
| ClickHouse builtin | `entropy` → `FrequencyEntropy` | Rust code |
| Entropy recognizer | one SQL spelling → `FrequencyEntropy` | Rust code |
| User function | none | not possible |

The entropy recognizer (`crates/core/planner/asap-frontend-sql/src/frequency.rs`) matches the
spelling `-SUM(p * LN(p))` over grouped counts.

**How sidra supports these functions.** Each function is a directory
`workload/udf/<name>/` holding `datafusion.sql`. sidra's expander
(`pyutils/workload/udf.py`) replaces each call before running the query:

```sql
-- workload/udf/gini_impurity/datafusion.sql
(SELECT 1.0 - sum(n * n) / (sum(n) * sum(n))
 FROM (SELECT CAST(count(*) AS DOUBLE) AS n
       FROM $rel WHERE $c_1 IS NOT NULL GROUP BY $c_1))
```

`$c_1` is the call's column. `$rel` is the calling `SELECT`'s `FROM`,
including its `WHERE`. When the call is the only aggregate in its `SELECT`,
the expander drops that `SELECT`'s `FROM`, so the result stays one row.

**`entropy` lowers, with the wrong unit.** `entropy` is a ClickHouse builtin
since ProjectASAP/ASAPPlanner#1581, so sidra's 27 `entropy` queries lower. ClickHouse's `entropy` is
in bits and sidra's is in nats. A sidra check such as
`entropy(l_shipmode) BETWEEN 1.92 AND 1.946` expects ln 7 ≈ 1.946 for seven
equally frequent values, and the plan returns log₂ 7 ≈ 2.81.

**The 119 rejected queries, by cause:**

| Cause | Queries |
|---|---|
| One-column sidra function | 79 |
| Two-table sidra function | 35 |
| `variance_pop` (sidra's name for `var_pop`) | 4 |
| `covar_pop` (no aggregate kind) | 1 |

The 79 one-column queries, by function:

| Function | Queries |
|---|---|
| `mode_frequency` | 18 |
| `gini_impurity` | 12 |
| `iqr` | 10 |
| `cramers_v` | 9 |
| `skewness` | 8 |
| `mutual_information` | 7 |
| `spearman` | 6 |
| 5 others | 9 |

## End state

A function is registered on the catalog as a macro:

```rust
let catalog = SqlCatalog::new()
    .with_table("lineitem", lineitem())
    .with_function(
        "gini_impurity",
        &["c_1"],
        "1 - power(asap_frequency_l2($c_1), 2) / power(count($c_1), 2)",
    );
```

`lower_sql` expands each call before DataFusion plans the query. Whether the
plan can use a sketch depends only on the macro's body.

**A sketchable body** names an aggregate kind. The example query becomes:

```sql
WITH metric AS (
  SELECT 1 - power(asap_frequency_l2(l_shipmode), 2) / power(count(l_shipmode), 2) AS m
  FROM lineitem)
SELECT m, m BETWEEN 0.85 AND 0.8572 AS ok FROM metric
```

Lowering maps `asap_frequency_l2` to `FrequencyL2`. Gini impurity is
1 − Σ p², and Σ p² equals L2² / N², where L2 is the L2 norm of the value
counts and N is the row count. Pass 1 offers an exact candidate and a
UnivMon candidate for `FrequencyL2`, and Stage 3 picks the cheaper one that
meets the accuracy target. Stages 0–3 and the executor do not change:
PromQL's `l2_over_time` already plans through `FrequencyL2`.

**An exact body** is sidra's template, registered unchanged:

```rust
.with_function("gini_impurity", &["c_1"], include_str!("udf/gini_impurity/datafusion.sql"))
```

The example query becomes:

```sql
WITH metric AS (
  SELECT (SELECT 1.0 - sum(n * n) / (sum(n) * sum(n))
          FROM (SELECT CAST(count(*) AS DOUBLE) AS n FROM lineitem
                WHERE l_shipmode IS NOT NULL GROUP BY l_shipmode)) AS m)
SELECT m, m BETWEEN 0.85 AND 0.8572 AS ok FROM metric
```

The plan is `Aggregate(count BY l_shipmode)` → `Aggregate(sum ...)` →
`Project`. The capability table lists no sketch for these aggregates over
these inputs, so the plan is exact.

**Sketchable bodies** for the one-column functions the planner has a sketch
for:

```sql
gini_impurity(c_1) := 1 - power(asap_frequency_l2($c_1), 2)
                          / power(count($c_1), 2)                                -- UnivMon
iqr(c_1)           := percentile_cont($c_1, 0.75) - percentile_cont($c_1, 0.25)  -- KLL
entropy(c_1)       := entropy($c_1) * ln(2)                                      -- UnivMon, in nats
value_range(c_1)   := max($c_1) - min($c_1)                                      -- exact
```

The `entropy` macro calls the ClickHouse builtin and converts bits to nats.
A macro body may call a builtin of the same name; see Expansion rules.

`mode_frequency` and `top_k_share` need the counts of the most frequent
values. Whether that plans with a sketch is open (Question 1).

**Interfaces, before → after:**

```diff
 impl SqlCatalog {
     pub fn new() -> Self;
     pub fn with_table(self, name: impl Into<String>, schema: Schema) -> Self;
+    pub fn with_function(self, name: &str, params: &[&str], body: &str) -> Self;
 }
```

One new SQL aggregate name. It takes one column of any type that can be
grouped on, and maps to an existing aggregate kind:

```diff
+asap_frequency_l2(column) -> DOUBLE   -- FrequencyL2
```

## Decisions

1. **One mechanism: macros.** A considered alternative maps a function name
   directly to an aggregate kind, in Rust, as a second mechanism next to
   macros. That alternative is unnecessary once every aggregate kind has a
   SQL name: the macro body names the kind, as the `gini_impurity` example
   shows.
2. **Functions are registered on `SqlCatalog`.** The catalog already supplies
   the tables a query refers to, and every `lower_sql` call takes one. A
   separate registry type would add a second argument to every call.
3. **sidra's template syntax (`$c_1`, `$p_1`, `$rel`).** sidra's one-column
   templates then load unchanged.
4. **Expand after parsing, before planning.** DataFusion rejects an unknown
   name while building the logical plan, so a rewrite of that plan never sees
   the call. The expansion edits the parsed SQL instead, where
   `sql/clickhouse_ast.rs` already rewrites ClickHouse syntax.
5. **A macro overrides a builtin of the same name.** The workload author
   registers the macro on purpose, so the macro states what the workload
   means. `NATIVE_FUNCTIONS` and `CLICKHOUSE_BUILTINS` do not change.

**Rejected alternatives.**

- **Opaque functions**: register `gini_impurity` as a black-box aggregate
  with Rust code. This needs a new "unknown" aggregate kind, support for it
  in every stage, and executor code. A black box can never use a sketch.
- **One recognizer per spelling**: extend `frequency.rs` to match sidra's
  spelling of each function. Each new spelling needs new Rust code, and a
  near-miss spelling is silently planned exact.
- **A builtin overrides a macro**: then sidra's `entropy` queries keep
  returning bits, and a workload cannot fix the unit.

## Path

1. Add `SqlCatalog::with_function` and the expansion of one-column macros.
   Register sidra's templates in
   `crates/core/planner/asap-frontend-sql/tests/lowering_corpora/tpch_rich/tpch_rich.rs` and
   update each workload test's list of expected rejections. This measures how
   many of the 79 one-column queries lower, as exact plans.
2. Add `asap_frequency_l2`. Register the sketchable bodies for
   `gini_impurity`, `iqr` and `entropy`. Test that each sketchable body
   returns sidra's exact value on the same rows, and that Pass 1 offers
   UnivMon or KLL.
3. Add `variance_pop` to `NATIVE_FUNCTIONS` as `var_pop` (4 queries).
4. Two-table functions (35 queries): Question 3.

## Questions

1. **Can `mode_frequency` use a sketch?** It is the top-1 count divided by
   the row count. Options: (a) a new SQL name over the `TopK` aggregate kind,
   (b) sidra's exact template. Recommendation: (b) now, (a) once a `TopK`
   result of one number is confirmed to plan.
2. **NULL keys.** sidra's `entropy` counts NULL as one value; sidra's
   `gini_impurity` drops NULLs; ClickHouse's `entropy` skips NULLs. Options:
   (a) use the sketchable body only for `NOT NULL` columns and the exact body
   otherwise, (b) filter NULLs in the body, (c) accept the difference.
   Recommendation: (a).
3. **Two-table functions.** sidra's expander builds their key lists and join
   conditions in Python (`SCORERS`, `BINNED` in `udf.py`), not by plain
   substitution. Options: (a) port that code to Rust, (b) leave them
   rejected. Recommendation: (b) until Path step 1 shows the one-column
   templates lower; two-table functions plan exact either way.
4. **Who loads a template directory?** Options: (a) ASAPPlanner reads sidra's
   `workload/udf/` itself, via a new `SqlCatalog::with_functions_from_dir`,
   (b) the caller reads the files and calls `with_function`.
   Recommendation: (b); it keeps file layout out of the planner.

## Details

**Expansion rules for one-column macros**, following sidra's `udf.py`:

- `$c_i` is the i-th argument, as written at the call.
- `$p_i` is a numeric literal argument, e.g. the `3` in `top_k_share(c, 3)`.
- `$rel` is `(SELECT * FROM <calling FROM> WHERE <calling WHERE>)`.
- A body that uses `$rel` is a scalar subquery. When the call is the only
  aggregate in its `SELECT`, that `SELECT`'s `FROM` and `WHERE` are dropped:

  ```sql
  SELECT gini_impurity(l_shipmode) AS m FROM lineitem WHERE l_quantity > 10
  -- becomes
  SELECT (SELECT 1.0 - sum(n * n) / (sum(n) * sum(n))
          FROM (SELECT CAST(count(*) AS DOUBLE) AS n
                FROM (SELECT * FROM lineitem WHERE l_quantity > 10)
                WHERE l_shipmode IS NOT NULL GROUP BY l_shipmode)) AS m
  ```

- A body without `$rel` is an inline expression and keeps the calling `FROM`.
- Expansion is not recursive. A call inside a body is never expanded again,
  so a body that calls its own name reaches the builtin of that name.

**Which plans can use a sketch.** Pass 1 offers a sketch for an aggregate
whose kind has a row in the capability table. A macro body gets a sketch
exactly when it contains such an aggregate, outside any subquery that
lowering cannot flatten. A function that needs a new kind of sketch, such as
`cramers_v` from a two-dimensional frequency sketch, needs a new aggregate
kind, capability row, executor kernel and accuracy model. That is a separate
design.
