#!/usr/bin/env python3
"""Merge per-query InstallablePlans into one plan the data plane installs.

When a workload is too large to plan jointly, each query (or group of
queries) is planned alone; the data plane installs one plan, so the DAGs are
put side by side with their node ids offset. Nothing is shared between them
by the merge. The data plane validates the result when it installs it.

A plan file is `{"wire_version", "dag": {"nodes", "edges", "roots",
"scalar_roots"}, "query_texts"}` (wire version 16 and later), with
"metric_signs" from wire version 20 on and "evaluation_intervals_ms" from
21 on; query `i` is
the scalar root keyed `i` when there is one, and otherwise the next entry of
`roots`. Plans of any one wire version merge. A plan with any other
top-level field (such as a later version's `free_variables`) is refused rather than
merged without it.

Usage: merge_plans.py OUT.json PLAN.json...
"""
import copy
import json
import sys

# The top-level fields this script merges; a plan with others is refused.
PLAN_FIELDS = {"wire_version", "dag", "query_texts"}
# Added to them by wire version 20: one entry per scanned metric of known sign.
SIGNS_FIELD = "metric_signs"
SIGNS_WIRE_VERSION = 20
# The time between two evaluations of each query, in every plan file from wire
# version 21.
INTERVALS_FIELD = "evaluation_intervals_ms"
INTERVALS_WIRE_VERSION = 21

# Operator fields and scalar-expression variants whose value names another
# node: an id, or a list of ids (`children`, `levels`). A scalar expression's
# `left`/`right` are expressions, not ids; only integers are shifted.
NODE_REFERENCE_KEYS = frozenset((
    "child", "children", "summary_input", "left", "right", "outer", "inner", "lhs", "rhs",
    "levels", "subquery", "PromqlScalarFromVector", "ScalarSubquery",
))


def _is_id(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _shift_references(value, offset):
    """Offsets every node reference inside an operator payload or scalar
    expression `value`, in place; returns the ids it referenced."""
    referenced = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if key in NODE_REFERENCE_KEYS and _is_id(item):
                referenced.add(item)
                value[key] = item + offset
            elif key in NODE_REFERENCE_KEYS and isinstance(item, list) and item \
                    and all(_is_id(i) for i in item):
                referenced.update(item)
                value[key] = [i + offset for i in item]
            else:
                referenced |= _shift_references(item, offset)
    elif isinstance(value, list):
        for item in value:
            referenced |= _shift_references(item, offset)
    return referenced


def _merge_signs(plans):
    """The plans' metric signs, one entry per metric, by name; the plans must
    agree on a metric's sign."""
    signs = {}
    for plan in plans:
        for entry in plan[SIGNS_FIELD]:
            if signs.setdefault(entry["metric"], entry) != entry:
                raise ValueError(f"plans with different signs of {entry['metric']}")
    return [signs[metric] for metric in sorted(signs)]


def merge(plans):
    if not plans:
        raise ValueError("no plans to merge")
    for plan in plans:
        fields = PLAN_FIELDS | ({SIGNS_FIELD} if plan["wire_version"] >= SIGNS_WIRE_VERSION else set())
        if plan["wire_version"] >= INTERVALS_WIRE_VERSION:
            fields = fields | {INTERVALS_FIELD}
        if set(plan) != fields:
            raise ValueError(
                f"plan fields {sorted(plan)}: only {sorted(fields)} are merged; "
                f"merging would drop {sorted(set(plan) - fields)}"
            )
    versions = {plan["wire_version"] for plan in plans}
    if len(versions) != 1:
        raise ValueError(f"plans of different wire versions: {sorted(versions)}")
    nodes, edges, roots, scalar_roots, query_texts = [], [], [], [], []
    offset = 0
    for plan in plans:
        dag = copy.deepcopy(plan["dag"])
        producers = {}
        for edge in dag["edges"]:
            producers.setdefault(edge["consumer"], set()).add(edge["producer"])
        ids = {node["id"] for node in dag["nodes"]}
        for node in dag["nodes"]:
            referenced = _shift_references(node["payload"], offset)
            # Each node reads exactly its edges' producers: a mismatch is a
            # reference field this script misses, or an id it shifted wrongly.
            assert referenced == producers.get(node["id"], set()), (node["id"], referenced)
            node["id"] += offset
        for edge in dag["edges"]:
            edge["producer"] += offset
            edge["consumer"] += offset
        for index, expr in dag["scalar_roots"]:
            assert _shift_references(expr, offset) <= ids, expr
            scalar_roots.append([index + len(query_texts), expr])
        nodes += dag["nodes"]
        edges += dag["edges"]
        roots += [root + offset for root in dag["roots"]]
        query_texts += plan["query_texts"]
        if nodes:
            offset = max(node["id"] for node in nodes) + 1
    merged = {
        "wire_version": versions.pop(),
        "dag": {"nodes": nodes, "edges": edges, "roots": roots, "scalar_roots": scalar_roots},
        "query_texts": query_texts,
    }
    if SIGNS_FIELD in plans[0]:
        merged[SIGNS_FIELD] = _merge_signs(plans)
    if INTERVALS_FIELD in plans[0]:
        merged[INTERVALS_FIELD] = [interval for plan in plans for interval in plan[INTERVALS_FIELD]]
    return merged


if __name__ == "__main__":
    plans = [json.load(open(path)) for path in sys.argv[2:]]
    with open(sys.argv[1], "w") as out:
        json.dump(merge(plans), out)
