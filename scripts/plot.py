#!/usr/bin/env python3

import csv, os, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results")

def rows(path):
    with open(os.path.join(R, path)) as f:
        return list(csv.DictReader(f))

def balance():
    d = rows("balance.csv")
    v = [int(r["vnodes"]) for r in d]
    fig, ax = plt.subplots(figsize=(5.5, 3.6))
    ax.plot(v, [float(r["max_over_avg_mean"]) for r in d], "o-", label="fullest node (mean)")
    ax.plot(v, [float(r["max_over_avg_worst"]) for r in d], "o--", label="fullest node (worst trial)")
    ax.plot(v, [float(r["min_over_avg_mean"]) for r in d], "o-", label="emptiest node (mean)")
    ax.axhline(1.0, color="grey", lw=0.8)
    ax.set_xscale("log"); ax.set_xlabel("virtual nodes per node"); ax.set_ylabel("keys / average per node")
    ax.set_title("Balance"); ax.legend(fontsize=8); fig.tight_layout()
    fig.savefig(os.path.join(R, "balance.png"), dpi=150)

def movement():
    d = [r for r in rows("movement.csv") if r["change"] == "add"]
    n = [int(r["nodes_before"]) for r in d]
    fig, ax = plt.subplots(figsize=(5.5, 3.6))
    ax.plot(n, [float(r["ring"]) for r in d], "o-", label="consistent hashing (ring)")
    ax.plot(n, [float(r["ideal"]) for r in d], "k--", label="ideal 1/(N+1)")
    ax.plot(n, [float(r["mod_n"]) for r in d], "o-", label="hash mod N")
    ax.set_xlabel("nodes before adding one"); ax.set_ylabel("fraction of keys that move")
    ax.set_title("Movement when a node is added"); ax.legend(fontsize=8); fig.tight_layout()
    fig.savefig(os.path.join(R, "movement.png"), dpi=150)

def latency():
    for name in sorted(os.listdir(R)):
        path = os.path.join(name, "latency.csv")
        if not (name.startswith("latency-") and os.path.exists(os.path.join(R, path))):
            continue
        d = rows(path)
        ops = ["moving keys (writes)", "moving keys (reads)", "not-moving keys"]
        phases = ["before", "during", "after"]
        fig, axes = plt.subplots(1, 3, figsize=(12, 3.6))
        for ax, col, title in zip(axes, ["p50_ms", "p99_ms", "max_ms"], ["p50", "p99", "max"]):
            for i, op in enumerate(ops):
                vals = [float(next(r[col] for r in d if r["phase"] == p and r["operations"] == op)) for p in phases]
                bars = ax.bar([x + i * 0.27 for x in range(3)], vals, 0.27, label=op)
                ax.bar_label(bars, fmt="%.3g", fontsize=6, padding=1)
            ax.set_xticks([x + 0.27 for x in range(3)]); ax.set_xticklabels(phases)
            if title != "p50":
                # Log scale, but always start at 0.1 ms so a 0.6 vs 1.0 ms difference
                # is not stretched to look like a big one.
                ax.set_yscale("log")
                ax.set_ylim(bottom=0.1, top=ax.get_ylim()[1] * 3)
            ax.set_ylabel(title + " latency (ms" + ("" if title == "p50" else ", log scale") + ")")
        h, l = axes[0].get_legend_handles_labels()
        fig.legend(h, l, loc="lower center", ncol=3, fontsize=8, frameon=False)
        fig.suptitle("Latency around add-node (" + name.split("-")[1] + " keys)")
        fig.tight_layout(rect=(0, 0.07, 1, 1)); fig.savefig(os.path.join(R, name + ".png"), dpi=150)

for f in (balance, movement, latency):
    try:
        f()
    except FileNotFoundError as e:
        print("skipping", f.__name__, "-", e, file=sys.stderr)
print("plots written to", os.path.abspath(R))