#!/usr/bin/env python3
"""Draws the README's performance figure from run.py's results.

    plot.py results.json <output directory>

Writes performance-light.svg and performance-dark.svg.
"""
import json, sys

import matplotlib

matplotlib.use("svg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

THEMES = {
    "light": dict(ink="#191919", muted="#666666", line="#d0d0d4", asapdb="#4f2fd0", other="#a9a9b2"),
    "dark": dict(ink="#efefef", muted="#9c9c9c", line="#3a3f47", asapdb="#8b73f0", other="#6b6f78"),
}
PANELS = [("Query latency", "median per query", "median_latency_ms"),
          ("Query CPU time", "server CPU per query", "query_cpu_ms"),
          ("Memory", "peak while querying", "peak_memory_mib")]


def label(key, value):
    if key == "peak_memory_mib":
        return f"{value / 1024:.1f} GiB" if value >= 1024 else f"{value:.0f} MiB"
    if value >= 1000:
        return f"{value / 1000:.1f} s"
    return f"{value:.0f} ms" if value >= 10 else f"{value:.1f} ms"


def draw(systems, theme, path):
    colors = THEMES[theme]
    plt.rcParams.update({"font.family": "sans-serif", "svg.hashsalt": "asapdb"})
    figure, axes = plt.subplots(1, 3, figsize=(11, 2.7))
    for axis, (title, subtitle, key) in zip(axes, PANELS):
        values = [systems[name][key] for name in systems]
        top = max(values)
        axis.set_xlim(0, top * 1.32)
        axis.set_ylim(len(values) - 0.4, -0.6)
        for row, (name, value) in enumerate(zip(systems, values)):
            axis.add_patch(Rectangle((0, row - 0.2), max(value, top * 0.004), 0.4, linewidth=0,
                                     color=colors["asapdb" if name == "AsapDB" else "other"]))
            axis.text(max(value, top * 0.004) + top * 0.03, row, label(key, value), va="center", fontsize=11,
                      color=colors["ink"], fontweight="bold" if name == "AsapDB" else "normal")
        axis.set_yticks(range(len(values)), list(systems), fontsize=11, color=colors["ink"])
        axis.tick_params(length=0)
        axis.set_xticks([])
        for side in ("top", "right", "bottom"):
            axis.spines[side].set_visible(False)
        axis.spines["left"].set_color(colors["line"])
        axis.text(0, 1.17, title, transform=axis.transAxes, fontsize=13, fontweight="bold", color=colors["ink"])
        axis.text(0, 1.04, subtitle, transform=axis.transAxes, fontsize=10, color=colors["muted"])
    figure.tight_layout(w_pad=2.5)
    figure.savefig(path, transparent=True, metadata={"Date": None})
    plt.close(figure)


results = json.load(open(sys.argv[1]))
for theme in THEMES:
    draw(results["systems"], theme, f"{sys.argv[2]}/performance-{theme}.svg")
