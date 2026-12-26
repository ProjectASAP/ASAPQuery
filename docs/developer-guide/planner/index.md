# Planner developer documentation

Developer documentation describes current code contracts, extension points,
formats, evidence, and verification workflows.

Start with the [planner architecture](../architecture/planner.md), which
names the stages and points to the pages below.

- [ASAP-aware mapping architecture](asap-aware-mapping-architecture.md)
- [ASAP-aware mapping contracts](asap-aware-mapping-contracts.md)
- [Extend ASAP-aware mapping](../howtos/extend-the-mapping.md)
- [Pre-ASAP IR reference](pre-asap-ir.md)
- [Lower a query into Pre-ASAP IR](lower-a-query.md)
- [Post-ASAP IR](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/concepts/post-asap-ir.md)
- [Native PromQL inputs](native-promql-inputs.md)
- [Accuracy implementation companion](end-to-end-accuracy-guarantees.md)
- [Physical compile coverage for deployment computation](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/physical-compile-coverage.md) (a dated inventory, in the design records)
- [Planner snapshots](planner-snapshots.md)
- [Run and inspect a query](run-a-query.md): `asap_planner` and the corpus tools in `asap-devtools`
- [DDSketch ratio certification](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/design/planner/proposals/asap-aware-mapping/ddsketch-quantile-ratios.md)

Embedding the planner from another project is in the
[library user guide](../../library-user-guide/index.md).
