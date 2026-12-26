# ASAPPlanner documentation

> Moved verbatim from the ASAPPlanner repository's `docs/`; it is reorganized into this repository's docs tree in #956.

Choose the path that matches what you need to do.

## New to ASAPPlanner

1. Read the [planner pipeline](design_docs/concepts/planner-pipeline.md).
2. Use the [glossary](design_docs/concepts/glossary.md) when a term is unfamiliar.
3. Learn the roles of the [Pre-ASAP IR](design_docs/concepts/pre-asap-ir.md) and [Post-ASAP IR](design_docs/concepts/post-asap-ir.md).
4. Run one query with [the inspection guide](user_guide_docs/run-a-query.md).

## Run or inspect a query

Follow [Run and inspect a query](user_guide_docs/run-a-query.md). To see how the planner plans a workload stage by stage, and why it selects its plan, use [the Plan Viewer](user_guide_docs/plan-viewer.md).

## Embed the library

Start with [ASAPPlanner input, output, and workflows](design_docs/architecture/input-output-workflow.md)
for the integration boundary, nested inputs, and choice of planning workflow.

Use [Public library functions and examples](develop_docs/library-api.md) for
frontend lowering, planning a workload through the stages to a selected plan,
and exporting it.

## Extend the planner

1. Read the [planning stages design](design_docs/proposals/planner-layering.md).
2. Read the [ASAP-aware mapping architecture](develop_docs/asap-aware-mapping-architecture.md), which maps each stage to its code.
3. Consult [mapping contracts](develop_docs/asap-aware-mapping-contracts.md).
4. Follow [Extend ASAP-aware mapping](develop_docs/extend-asap-aware-mapping.md).

## Understand a design

- [Design documentation](design_docs/README.md) describes concepts, architecture, decisions, and proposals.
- [Developer documentation](develop_docs/README.md) specifies current interfaces, IR nodes, formats, evidence, and extension workflows.
- [User guides](user_guide_docs/README.md) show supported commands and verification steps.
