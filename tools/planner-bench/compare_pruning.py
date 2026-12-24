#!/usr/bin/env python3
"""Compare a pruning-on run with a pruning-off run of the same jobs.

usage: compare_pruning.py <bench_dir>

Reads <bench_dir>/results/node*_results.jsonl (each line carries `pruning`)
and <bench_dir>/plans/pruning_{on,off}/<job>.json.gz. Writes
<bench_dir>/analysis/pruning.csv (one row per job) and pruning.md.

Plans are compared by structure, not node ids: each node hashes its
payload, output state and θ with its inputs' hashes (a Merkle hash), so
equal plans numbered differently compare equal. `same_plan_but_lifetimes`
leaves lifetimes out (pruning rule 5 changes only a single-reader result's
lifetime, at equal cost); `same_plan` keeps them.
"""
import glob
import gzip
import hashlib
import json
import os
import sys

import numpy as np
import pandas as pd


def load_results(bench):
    rows = {}
    for f in sorted(glob.glob(f"{bench}/results/node[0-9]_results.jsonl")):
        latest = {}
        for line in open(f):
            r = json.loads(line)
            latest[r["id"]] = r  # a tier-2 line supersedes tier 1
        # A skipped job records no setting; every run in a file has its node's.
        pruning = {r["pruning"] for r in latest.values() if "pruning" in r}
        assert len(pruning) == 1, (f, pruning)
        for r in latest.values():
            r["pruning"] = next(iter(pruning))
            rows[(r["pruning"], r["id"])] = r
    return rows


def plan_hashes(path, lifetimes):
    """The sorted node hashes and the root hashes of a saved plan."""
    d = json.load(gzip.open(path))
    nodes = {n["id"]: n for n in d["nodes"]}
    inputs = {}
    for e in d["edges"]:
        inputs.setdefault(e["consumer"], []).append((e["role"], e["producer"]))
    memo = {}

    def strip_ids(v):
        # A payload names its inputs by node id (`child`, `children`); the
        # edges carry the wiring, hashed by content below.
        if isinstance(v, dict):
            return {k: strip_ids(x) for k, x in v.items() if k not in ("child", "children")}
        if isinstance(v, list):
            return [strip_ids(x) for x in v]
        return v

    def h(i):
        if i not in memo:
            n = nodes[i]
            own = {k: strip_ids(v) for k, v in n.items()
                   if k != "id" and (lifetimes or k != "lifetime")}
            ins = sorted(json.dumps(role) + h(p) for role, p in inputs.get(i, []))
            memo[i] = hashlib.sha1((json.dumps(own, sort_keys=True) + "|".join(ins)).encode()).hexdigest()
        return memo[i]

    return sorted(h(i) for i in nodes), [h(i) for i in d["roots"]]


def main():
    bench = sys.argv[1]
    out = f"{bench}/analysis"
    os.makedirs(out, exist_ok=True)
    res = load_results(bench)
    ids = sorted({i for _, i in res})
    rows = []
    for j in ids:
        on, off = res.get(("on", j)), res.get(("off", j))
        if not on or not off:
            continue
        row = {"id": j, "series": on["series"], "rank": on["rank"], "seed": on["seed"],
               "outcome_on": on["outcome"], "outcome_off": off["outcome"],
               "wall_s_on": on.get("wall_s"), "wall_s_off": off.get("wall_s")}
        for tag, r in [("on", on), ("off", off)]:
            b = r.get("bench") or {}
            m = b.get("milp") or {}
            row.update({f"s02_ms_{tag}": sum(b.get(k) or 0 for k in ["stage0_pass1_ms", "pass2_ms", "stage2_ms"]) if b else None,
                        f"s3_ms_{tag}": b.get("stage3_ms"),
                        f"rss_{tag}": b.get("vm_hwm_bytes"),
                        f"logical_{tag}": b.get("logical_candidates"),
                        f"physical_{tag}": b.get("physical_candidates"),
                        f"milp_vars_{tag}": m.get("variables"),
                        f"cost_{tag}": m.get("objective_cost_per_second")})
        if on["outcome"] == "ok" and off["outcome"] == "ok":
            p_on, p_off = (f"{bench}/plans/pruning_{t}/{j}.json.gz" for t in ["on", "off"])
            if os.path.exists(p_on) and os.path.exists(p_off):
                row["same_plan"] = plan_hashes(p_on, True) == plan_hashes(p_off, True)
                row["same_plan_but_lifetimes"] = plan_hashes(p_on, False) == plan_hashes(p_off, False)
        rows.append(row)
    df = pd.DataFrame(rows)
    df.to_csv(f"{out}/pruning.csv", index=False)

    both = df[(df.outcome_on == "ok") & (df.outcome_off == "ok")].copy()
    both["cost_rel_diff"] = (both.cost_on - both.cost_off).abs() / both.cost_off.abs().clip(lower=1e-12)
    ratio = lambda a, b: (both[b] / both[a]).replace([np.inf, -np.inf], np.nan).dropna()
    q = lambda s: f"median {s.median():.2f}×, p10 {s.quantile(.1):.2f}×, p90 {s.quantile(.9):.2f}×, max {s.max():.1f}×"
    md = ["# Search-space pruning: on vs. off", "",
          f"{len(df)} jobs run both ways.", "",
          "| outcome | pruning on | pruning off |", "|---|---|---|"]
    for o in sorted(set(df.outcome_on) | set(df.outcome_off)):
        md.append(f"| {o} | {(df.outcome_on == o).sum()} | {(df.outcome_off == o).sum()} |")
    md += ["", f"Planned both ways: {len(both)}. Planned only with pruning on: "
               f"{((df.outcome_on == 'ok') & (df.outcome_off != 'ok')).sum()}; only off: "
               f"{((df.outcome_on != 'ok') & (df.outcome_off == 'ok')).sum()}.", "",
           "## Same plan? (jobs planned both ways)", "",
           f"- Cost equal within 1e-9 relative: {(both.cost_rel_diff <= 1e-9).sum()} / {len(both)}; "
           f"within 1e-6: {(both.cost_rel_diff <= 1e-6).sum()}; max relative difference {both.cost_rel_diff.max():.2e}",
           f"- Identical plan: {both.same_plan.sum()} / {both.same_plan.notna().sum()}",
           f"- Identical plan apart from lifetimes: {both.same_plan_but_lifetimes.sum()} / {both.same_plan_but_lifetimes.notna().sum()}",
           "", "## Savings (off ÷ on, jobs planned both ways)", "",
           f"- Stage 3 time: {q(ratio('s3_ms_on', 's3_ms_off'))}",
           f"- Stages 0–2 time: {q(ratio('s02_ms_on', 's02_ms_off'))}",
           f"- MILP variables: {q(ratio('milp_vars_on', 'milp_vars_off'))}",
           f"- Physical candidates: {q(ratio('physical_on', 'physical_off'))}",
           f"- Logical candidates: {q(ratio('logical_on', 'logical_off'))}",
           f"- Peak RSS: {q(ratio('rss_on', 'rss_off'))}",
           f"- Total Stage 3 time: on {both.s3_ms_on.sum() / 3.6e6:.1f} h, off {both.s3_ms_off.sum() / 3.6e6:.1f} h", ""]
    diff = both[both.cost_rel_diff > 1e-6]
    if len(diff):
        md += ["## Jobs whose plan cost differs", "", "```",
               diff[["id", "cost_on", "cost_off", "cost_rel_diff"]].to_string(index=False), "```", ""]
    open(f"{out}/pruning.md", "w").write("\n".join(md))
    print("\n".join(md))


if __name__ == "__main__":
    main()
