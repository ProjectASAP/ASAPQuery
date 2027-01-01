"""merge_plans.py on plan files of wire version 16 and later (synthetic plans).

    python3 -m unittest discover -s eval/harness -p 'test_*.py'
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from merge_plans import merge  # noqa: E402

RAW = {"timing": "query_time", "primitive": "Raw"}


def node(node_id, payload):
    # Schemas and states are copied as they are; the merge reads only ids.
    return {"id": node_id, "payload": payload, "output_state": RAW, "lifetime": "None",
            "output_schema": {"fields": []}}


def edge(producer, consumer):
    return {"producer": producer, "consumer": consumer, "role": "Input"}


def scan():
    return {"NonASAP": {"Scan": {"source": {"Table": {"table_ref": "data"}}, "predicates": []}}}


def plan_a():
    """`sum(rate(data[5m]))` shaped: a scan, a chain, a cover over it, an
    aggregate, a filter whose predicate compares a column."""
    return {
        "wire_version": 16,
        "dag": {
            "nodes": [
                node(0, scan()),
                node(1, {"ASAP": {"SummaryTumblingWindowChain": {
                    "child": 0, "tumbling_window_width_ms": 60000, "reduction": {"Reduce": [1]}}}}),
                node(2, {"NonASAP": {"TimeRangeCover": {
                    "range": {"secs": 300, "nanos": 0}, "levels": [1]}}}),
                node(3, {"NonASAP": {"Aggregate": {"child": 2, "reduction": {"Reduce": []}}}}),
                node(4, {"NonASAP": {"Filter": {"child": 3, "pred": {"Compare": {
                    "left": {"Column": 0}, "op": "Gt", "right": {"Literal": {"Float64": 0.0}},
                    "semantics": "Promql"}}}}}),
            ],
            "edges": [edge(0, 1), edge(1, 2), edge(2, 3), edge(3, 4)],
            "roots": [4],
            "scalar_roots": [],
        },
        "query_texts": ["sum(rate(data[5m])) > 0"],
    }


def plan_b():
    """A binary operator over two scans, then a standalone scalar query
    reading it: `scalar(a / b)` is query 0, `a / b` query 1."""
    return {
        "wire_version": 16,
        "dag": {
            "nodes": [
                node(0, scan()),
                node(1, scan()),
                node(2, {"NonASAP": {"PromqlBinary": {"lhs": 0, "rhs": 1, "op": "Div"}}}),
                node(3, {"NonASAP": {"Concat": {"children": [2]}}}),
            ],
            "edges": [edge(0, 2), edge(1, 2), edge(2, 3)],
            "roots": [3],
            "scalar_roots": [[0, {"PromqlScalarFromVector": 2}]],
        },
        "query_texts": ["scalar(a / b)", "a / b"],
    }


class MergeWireVersion16(unittest.TestCase):
    def test_offsets_every_node_reference_and_keeps_query_order(self):
        merged = merge([plan_a(), plan_b()])
        self.assertEqual(merged["wire_version"], 16)
        self.assertEqual(set(merged), {"wire_version", "dag", "query_texts"})
        dag = merged["dag"]
        self.assertEqual([n["id"] for n in dag["nodes"]], list(range(9)))
        self.assertEqual(dag["edges"][4:], [edge(5, 7), edge(6, 7), edge(7, 8)])
        self.assertEqual(dag["roots"], [4, 8])
        # Plan b's scalar query was its query 0; plan a has one query before it.
        self.assertEqual(dag["scalar_roots"], [[1, {"PromqlScalarFromVector": 7}]])
        self.assertEqual(merged["query_texts"],
                         ["sum(rate(data[5m])) > 0", "scalar(a / b)", "a / b"])
        payload = {n["id"]: n["payload"] for n in dag["nodes"]}
        self.assertEqual(payload[2]["NonASAP"]["TimeRangeCover"]["levels"], [1])
        self.assertEqual(payload[7]["NonASAP"]["PromqlBinary"]["lhs"], 5)
        self.assertEqual(payload[7]["NonASAP"]["PromqlBinary"]["rhs"], 6)
        self.assertEqual(payload[8]["NonASAP"]["Concat"]["children"], [7])
        # Values that are not node ids stay: a column index, a width.
        compare = payload[4]["NonASAP"]["Filter"]["pred"]["Compare"]
        self.assertEqual(compare["left"], {"Column": 0})
        chain = payload[1]["ASAP"]["SummaryTumblingWindowChain"]
        self.assertEqual(chain["tumbling_window_width_ms"], 60000)

    def test_inputs_are_not_changed(self):
        a = plan_a()
        merge([plan_b(), a])
        self.assertEqual(a, plan_a())

    def test_a_reference_the_script_does_not_know_fails(self):
        b = plan_b()
        b["dag"]["nodes"][2]["payload"] = {"NonASAP": {"NewBinary": {"first": 0, "second": 1}}}
        with self.assertRaises(AssertionError):
            merge([plan_a(), b])

    def test_a_plan_with_another_top_level_field_is_refused(self):
        # A later version's field (`free_variables`) would be dropped by the merge.
        b = plan_b()
        b["wire_version"] = 18
        a = plan_a()
        a["wire_version"] = 18
        a["free_variables"] = []
        with self.assertRaisesRegex(ValueError, "free_variables"):
            merge([a, b])

    def test_plans_of_one_later_wire_version_merge(self):
        a, b = plan_a(), plan_b()
        a["wire_version"] = b["wire_version"] = 17
        self.assertEqual(merge([a, b])["wire_version"], 17)

    def test_metric_signs_of_wire_version_20_are_united(self):
        def signs(metric):
            return {"metric": metric, "sign": "non_negative", "declared": True}
        a, b = plan_a(), plan_b()
        a["wire_version"] = b["wire_version"] = 20
        a["metric_signs"] = [signs("data"), signs("x")]
        b["metric_signs"] = [signs("a"), signs("data")]
        self.assertEqual(merge([a, b])["metric_signs"], [signs("a"), signs("data"), signs("x")])
        b["metric_signs"] = [dict(signs("data"), sign="non_positive")]
        with self.assertRaisesRegex(ValueError, "different signs of data"):
            merge([a, b])

    def test_evaluation_intervals_of_wire_version_21_follow_the_queries(self):
        a, b = plan_a(), plan_b()
        for plan in (a, b):
            plan["wire_version"] = 21
            plan["metric_signs"] = []
        a["evaluation_intervals_ms"] = [10000]
        b["evaluation_intervals_ms"] = [None, 5000]
        self.assertEqual(merge([a, b])["evaluation_intervals_ms"], [10000, None, 5000])

    def test_no_plans_are_refused(self):
        with self.assertRaises(ValueError):
            merge([])

    def test_plans_of_different_wire_versions_are_refused(self):
        b = plan_b()
        b["wire_version"] = 15
        with self.assertRaises(ValueError):
            merge([plan_a(), b])


if __name__ == "__main__":
    unittest.main()
