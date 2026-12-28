# ASAPPlanner planner-runtime contract

## Purpose

ASAPPlanner produces one selected physical plan for a workload: Stage 1
enumerates the logical candidates, Stage 2 decides per summary build whether
and when it is materialized, and Stage 3 checks every physical candidate and
selects one under the deployment's cost model. Physical deployment and
execution remain downstream. The
[input/output/workflow design](input-output-workflow.md) defines this boundary.

## Three decision layers

| Layer | Owner | Examples |
|---|---|---|
| Logical candidate semantics | ASAPPlanner | Query rewrite; summary family and parameters; grouping; accuracy guarantees when established. |
| Summary materialization and realization selection | ASAPPlanner Stage 2 materialization (ProjectASAP/ASAPPlanner#509) | a timing and a lifetime per sub-DAG (`None`, `OneEvaluation(medium)` or `AcrossEvaluations(medium)`), and how much a materialized output retains; direct build or incremental update; window implementations compared using provider evidence. |
| Concrete implementation and deployment | The deployment runtime and its workload optimizer | Library and data-structure implementation, exact tumbling-window layout, placement, sharding, storage, transmission, materialization IDs, executor configuration, and workload-wide assignment. |

The runtime's ingestion and query components execute the compiled downstream
plans. They validate capabilities and plan identities, maintain or read the
specified state, and report runtime observations. They do not silently choose
a different summary, materialization, or realization framework.

## Incremental-maintenance example

Once Stage 2 materialization (ProjectASAP/ASAPPlanner#509) owns summary-maintenance decisions,
ASAPPlanner may decide that a logical summary should be incrementally
maintained: new data updates existing summary state. It may also select the
planner-visible window realization—such as tumbling windows, sliding windows over tumbling windows, or an
exponential histogram—because those alternatives have different accuracy,
CPU, memory, and I/O behavior.

The runtime then implements the selected framework. For example, after
Planner chooses a sliding-window realization, the runtime chooses the concrete
tumbling window representation, runtime operator implementation, placement, sharding,
watermark behavior, and materialization identifiers. Its ingestion component
maintains the compiled tumbling windows and summary state.

Thus incremental update describes how state is maintained, while tumbling,
sliding, and exponential-histogram describe realization algorithms. They are
distinct axes, but both can participate in ASAPPlanner's candidate space. The
runtime still owns how the selected algorithms are physically realized.

## Summary-algorithm analogy

The same contract applies when ASAPPlanner selects a summary algorithm. Planner
can choose KLL rather than DDSketch, while downstream chooses the concrete KLL
implementation and runtime configuration that satisfies the selected parameter
and accuracy contract. Empirical KLL error, update work, state size, and evaluation
work observed on a particular workload can be fed back as evidence for later
Planner comparisons.

Planner selection does not imply that ASAPPlanner contains the implementation.
Conversely, downstream implementation freedom does not permit changing the
selected algorithm's semantics or guarantees.

## Iterative planning protocol (future integration)

The sequence below is an intended integration design, not one shipped public
API or a required path for every caller. Cross-run identity, migration,
activation, and rollback are not an end-to-end Planner protocol.

1. ASAPPlanner enumerates semantically valid logical summaries, materialization
   alternatives, and registered realization strategies.
2. A physical-plan provider maps those candidates to executor-feasible complete
   alternatives. Unsupported candidates are omitted or explicitly rejected.
3. The provider binds a stable alternative identity and complete evidence:
   scan selection, input/output edges, operation counts, update and bootstrap
   fanout, retained state, CPU, memory, I/O, and accuracy facts.
4. ASAPPlanner keeps constructible candidates with missing evidence visible
   among its Stage 1 candidates, and Stage 3 rejects them with the reason; it
   does not certify unknown accuracy.
   Materialization compares supported alternatives over the same workload
   horizon. Missing or incomparable costs do not establish
   that maintaining a summary beats raw recomputation; structural scores and
   optimistic zeroes are not substitutes.
5. ASAPPlanner outputs the selected Post-ASAP semantics, materialization choices,
   realization contract, and chosen provider identity.
6. The runtime compiles that result into consistent ingestion, storage and
   query projections and performs deployment-level and workload-wide
   optimization.
7. The runtime's ingestion and query components validate and execute those plan
   projections and return observations for future planning.

The provider may run steps 2–4 repeatedly. For example, it can submit several
implementations of the same sliding-window contract, or several parameterized
window frameworks, while keeping implementation-specific details downstream.

## Cost and accuracy evidence

Evidence belongs to a complete candidate and one comparison scope. Equal
source, snapshot, predicates, event-time selection, recurrence, and horizon are
required before raw and post-ASAP costs can be compared. Evidence from
different physical alternatives is never mixed node by node.

ASAPPlanner may consume analytically derived or empirically calibrated facts.
Downstream measurements can capture effects that an abstract model misses,
such as cache behavior, serialization overhead, compression, spill I/O, or
data-distribution-dependent sketch error. Provenance and version information
must accompany those facts so stale observations fail closed.

More structured planner-owned realization contracts can refine the candidate
space without moving executor implementation into ASAPPlanner.

## Workload-wide optimization

Candidate comparison and workload-wide deployment optimization are different
problems. When requested, ASAPPlanner selects among summary and realization alternatives;
the runtime retains ownership of facility-location decisions: sharing a
deployed configuration across atomic queries, assigning queries to deployments,
choosing hosts, and satisfying cluster capacity.

The ASAPQuery configuration and MIP formulations can supply physical
alternatives and coefficients. Their general principles also inform Planner
costing: arrival rate scales ingestion work, overlapping active windows
multiply update work and live state, retained windows consume memory, and
merge/subtract/evaluation work scales with query recurrence. Disagreement between
formulations must become distinct explicit alternatives, not hidden assumptions
in one cost formula.

## Boundary invariants

- Planner owns candidate semantics; selection may be performed by its helpers
  or by the downstream integrator.
- Downstream owns concrete implementation, compilation, placement, and
  execution.
- A selected realization framework is a contract, not executor code.
- Physical capabilities and evidence constrain deployment choices, not every
  logical candidate's presence among the Stage 1 candidates. Known unsupported capabilities
  and unknown algorithms cannot become deployable alternatives.
- Complete physical alternatives need identity and comparable evidence for
  cost-based deployment decisions. Stale evidence cannot certify or cost a
  candidate.
- Missing evidence leaves constructible candidates visible but uncertified;
  for example, an unproven DDSketch ratio remains inspectable but is not
  automatically selected.
- Shared logical nodes remain shared across the planner-runtime contract; physical sharing
  additionally requires compatible filters, grouping, windows, parameters,
  materialization, and guarantees.
- Ingestion, storage, and query plans are projections of one compiled decision
  and cannot be optimized independently into inconsistent semantics.

## Related documents

- [Post-ASAP IR](../concepts/post-asap-ir.md)
- [Physical plan integration](physical-plan-integration.md)
- [Analytical resource cost](../proposals/asap-aware-mapping/analytical-resource-cost.md)
- [ASAPQuery configuration formulation](https://github.com/ProjectASAP/AsapDB/blob/legacy-asapquery-dec-24-2026/.design_docs/sketch-config-optimization-formulation.md)
- [ASAPQuery optimizer MIP formulation](https://github.com/ProjectASAP/AsapDB/blob/legacy-asapquery-dec-24-2026/.design_docs/optimizer-mip-formulation.md)
