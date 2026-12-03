"""Builds the four required figures and summary tables from the CSV files in results/.

  fig1_q1_vs_q2.png       Q1 (targeted) vs Q2 (scatter-gather): p50/p95 latency and throughput
  fig2_concurrency.png    effect of concurrency only (20 -> 80 clients at fixed volume)
  fig3_volume.png         effect of volume only (500k -> 2M at fixed concurrency)
  fig4_spark.png          bulk-load times and Q3-full ($lookup) vs Spark batch analytics
  summary.md              tables: single vs sharded per configuration and operation, explain, analytics check

Usage:  python benchmark/plot_results.py [--results-dir results]
"""
import argparse
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402

ARCH_COLORS = {"single": "#7f8c8d", "sharded": "#1f6f8b"}
ARCH_LABEL = {"single": "Single-node", "sharded": "Sharded (3 shards)"}
OPS = ["Q1", "Q2", "Q3", "W1"]
SCALE_ORDER = list(config.SCALES)


def cfg_order(b):
    """Configurations present in the data, ordered by (scale, clients): C1..C4 in the official
    runs, labels like '10k/4cl' in the smoke test (so the smoke test exercises every figure)."""
    d = b.drop_duplicates("config")[["config", "scale", "clients"]]
    d = d.assign(s=d.scale.map(SCALE_ORDER.index)).sort_values(["s", "clients"])
    return list(d.config), {r.config: f"{r.scale}, {r.clients} cl." for r in d.itertuples()}


def latest(df, keys):
    """If a configuration was re-run, keep only its most recent row."""
    return df.sort_values("timestamp").groupby(keys, as_index=False).tail(1)


def fig_q1_vs_q2(b, out):
    d = b[b.op.isin(["Q1", "Q2"])]
    if d.empty:
        return
    cfgs, desc = cfg_order(d)
    metrics = [("lat_p50_ms", "p50 latency (ms)"), ("lat_p95_ms", "p95 latency (ms)"),
               ("throughput_ops_s", "Throughput (ops/s)")]
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.6))
    series = [(op, arch) for op in ["Q1", "Q2"] for arch in ["single", "sharded"]]
    width = 0.8 / len(series)
    for ax, (m, title) in zip(axes, metrics):
        for i, (op, arch) in enumerate(series):
            vals = [d[(d.config == c) & (d.op == op) & (d.arch == arch)][m].mean() for c in cfgs]
            x = [j + (i - (len(series) - 1) / 2) * width for j in range(len(cfgs))]
            ax.bar(x, vals, width, color=ARCH_COLORS[arch], alpha=1.0 if op == "Q1" else 0.55,
                   hatch="" if op == "Q1" else "//", edgecolor="white",
                   label=f"{op} {'(targeted)' if op == 'Q1' else '(scatter-gather)'} - {ARCH_LABEL[arch]}")
        ax.set_xticks(range(len(cfgs)))
        ax.set_xticklabels([f"{c}\n{desc[c]}" if "/" not in c else desc[c] for c in cfgs], fontsize=8)
        ax.set_title(title)
        ax.grid(axis="y", alpha=.3)
        ax.set_yscale("log")    # Q1 and Q2 can differ by orders of magnitude, also in throughput
    axes[0].legend(fontsize=7, loc="upper left")
    fig.suptitle("Q1 (SINGLE_SHARD) vs Q2 (SHARD_MERGE) - single-node vs sharded cluster")
    fig.tight_layout()
    fig.savefig(out / "fig1_q1_vs_q2.png", dpi=160)
    plt.close(fig)


def _effect_figure(b, out, x_col, x_vals, x_labels, series_col, series_vals, fname, title):
    d = b
    if d.empty or not x_vals:
        return
    fig, axes = plt.subplots(2, 4, figsize=(17, 7.5))
    for j, op in enumerate(OPS):
        for arch in ["single", "sharded"]:
            for k, sv in enumerate(series_vals):
                sel = d[(d.op == op) & (d.arch == arch) & (d[series_col] == sv)]
                ys_t = [sel[sel[x_col] == x].throughput_ops_s.mean() for x in x_vals]
                ys_l = [sel[sel[x_col] == x].lat_p95_ms.mean() for x in x_vals]
                style = dict(color=ARCH_COLORS[arch], marker="o", linestyle="-" if k == 0 else "--",
                             label=f"{ARCH_LABEL[arch]}, {series_col}={sv}")
                axes[0, j].plot(x_labels, ys_t, **style)
                axes[1, j].plot(x_labels, ys_l, **style)
        axes[0, j].set_title(f"{op} - throughput (ops/s, log)")
        axes[1, j].set_title(f"{op} - p95 latency (ms, log)")
        for i in (0, 1):
            axes[i, j].grid(alpha=.3, which="both")
            # single node and cluster differ by up to ~20x (Q2 at 2M): log scale keeps both readable
            axes[i, j].set_yscale("log")
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=len(labels), fontsize=9, frameon=False)
    fig.suptitle(title)
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    fig.savefig(out / fname, dpi=160)
    plt.close(fig)


def fig_spark(out, load, an):
    if load is None and an is None:
        return
    fig, axes = plt.subplots(1, 2, figsize=(14, 4.8))
    if load is not None:
        tot = load.groupby(["arch", "scale"], as_index=False).seconds.sum()
        scales = [s for s in config.SCALES if s in set(tot.scale)]
        for i, arch in enumerate(["single", "sharded"]):
            vals = [tot[(tot.arch == arch) & (tot.scale == s)].seconds.sum() for s in scales]
            x = [j + (i - .5) * .38 for j in range(len(scales))]
            bars = axes[0].bar(x, vals, .38, color=ARCH_COLORS[arch], label=ARCH_LABEL[arch])
            axes[0].bar_label(bars, fmt="%.0f s", fontsize=8)
        axes[0].set_xticks(range(len(scales)))
        axes[0].set_xticklabels(scales)
        axes[0].set_title("Spark parallel bulk load (products + reviews)")
        axes[0].set_ylabel("seconds")
        axes[0].legend(fontsize=8)
        axes[0].grid(axis="y", alpha=.3)
    if an is not None:
        ok = an[an.status == "ok"]
        med = ok.groupby(["engine", "arch", "scale"], as_index=False).seconds.median()
        engines = [e for e in ["spark", "mongo_group_lookup", "mongo_lookup_join"] if e in set(med.engine)]
        groups = [(a, s) for s in config.SCALES for a in ["single", "sharded"]
                  if not med[(med.arch == a) & (med.scale == s)].empty]
        width = 0.8 / max(len(engines), 1)
        colors = {"spark": "#e67e22", "mongo_group_lookup": "#27ae60", "mongo_lookup_join": "#8e44ad"}
        for i, e in enumerate(engines):
            vals = [med[(med.engine == e) & (med.arch == a) & (med.scale == s)].seconds.mean() for a, s in groups]
            x = [j + (i - (len(engines) - 1) / 2) * width for j in range(len(groups))]
            axes[1].bar(x, vals, width, color=colors[e], label=e)
        failed = an[an.status != "ok"]
        for _, r in failed.drop_duplicates(["engine", "arch", "scale"]).iterrows():
            if (r.arch, r.scale) in groups:
                axes[1].annotate(f"{r.engine}: {r.status}", (groups.index((r.arch, r.scale)), 0.03),
                                 xycoords=("data", "axes fraction"), fontsize=7, rotation=90,
                                 va="bottom", ha="center", color="red")
        axes[1].set_xticks(range(len(groups)))
        axes[1].set_xticklabels([f"{ARCH_LABEL[a]}\n{s}" for a, s in groups], fontsize=8)
        axes[1].set_yscale("log")
        axes[1].set_title("Q3-full: native $lookup pipelines vs Spark batch_analytics (median)")
        axes[1].set_ylabel("seconds (log)")
        axes[1].legend(fontsize=8)
        axes[1].grid(axis="y", alpha=.3)
    fig.tight_layout()
    fig.savefig(out / "fig4_spark.png", dpi=160)
    plt.close(fig)


def check_analytics(res_dir):
    """Spark and the Mongo pipelines must give the same numbers (correctness check)."""
    lines = []
    for spark_file in sorted((res_dir / "analytics").glob("spark_*.json")):
        tag = spark_file.stem[len("spark_"):]
        ref = json.loads(spark_file.read_text())
        for other in sorted((res_dir / "analytics").glob(f"mongo_*_{tag}.json")):
            cmp = json.loads(other.read_text())
            same_cat = all(a["category"] == b["category"] and a["n_reviews"] == b["n_reviews"]
                           and a["n_products"] == b["n_products"] and abs(a["avg_rating"] - b["avg_rating"]) < 1e-9
                           for a, b in zip(ref["per_category"], cmp["per_category"]))
            same_top = all([p["parent_asin"] for p in ref["top10"].get(c, [])] ==
                           [p["parent_asin"] for p in cmp["top10"].get(c, [])] for c in ref["top10"])
            lines.append(f"| {tag} | {other.stem.rsplit('_', 2)[0]} | {'OK' if same_cat else 'DIFF'} | "
                         f"{'OK' if same_top else 'DIFF'} |")
    if not lines:
        return ""
    return ("\n## Analytics correctness (Spark vs native pipelines)\n\n| run | pipeline | per-category stats "
            "| top-10 |\n|---|---|---|---|\n" + "\n".join(lines) + "\n")


def summary(b, res_dir, load, an):
    md = ["# Benchmark summary\n"]
    if not b.empty:
        piv = b.pivot_table(index=["config", "clients", "scale", "op"], columns="arch",
                            values=["throughput_ops_s", "lat_p50_ms", "lat_p95_ms", "lat_p99_ms"])
        rows = ["| config | op | thr single | thr sharded | speed-up | p95 single | p95 sharded | "
                "p99 single | p99 sharded |", "|---|---|---|---|---|---|---|---|---|"]
        for (cfg, cl, sc, op), r in piv.sort_index().iterrows():
            g = lambda m, a: r.get((m, a), float("nan"))  # noqa: E731
            sp = g("throughput_ops_s", "sharded") / g("throughput_ops_s", "single")
            rows.append(f"| {cfg} ({sc}, {cl} cl.) | {op} | {g('throughput_ops_s', 'single'):.1f} | "
                        f"{g('throughput_ops_s', 'sharded'):.1f} | {sp:.2f}x | {g('lat_p95_ms', 'single'):.1f} | "
                        f"{g('lat_p95_ms', 'sharded'):.1f} | {g('lat_p99_ms', 'single'):.1f} | "
                        f"{g('lat_p99_ms', 'sharded'):.1f} |")
        md += ["## Single-node vs sharded (throughput in ops/s, latency in ms)\n"] + rows + [""]
    ex = res_dir / "explain_summary.csv"
    if ex.exists():
        e = latest(pd.read_csv(ex), ["arch", "scale", "query"])
        md += ["## explain('executionStats')\n", e[["arch", "scale", "query", "top_stage", "n_shards_targeted",
                                                   "uses_ixscan", "uses_collscan", "nReturned",
                                                   "totalKeysExamined", "totalDocsExamined",
                                                   "executionTimeMillis"]].to_markdown(index=False), ""]
    if load is not None:
        md += ["## Bulk load (Spark -> MongoDB)\n", load[["arch", "scale", "collection", "docs", "seconds",
                                                          "docs_per_s"]].to_markdown(index=False), ""]
    if an is not None:
        agg = an.groupby(["arch", "scale", "engine"]).agg(median_s=("seconds", "median"), runs=("run", "count"),
                                                          status=("status", "last")).reset_index()
        md += ["## Q3-full vs Spark (median seconds)\n", agg.to_markdown(index=False), ""]
    md.append(check_analytics(res_dir))
    (res_dir / "summary.md").write_text("\n".join(md))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results-dir", default=str(config.RESULTS_DIR))
    res_dir = Path(ap.parse_args().results_dir)
    out = res_dir / "figures"
    out.mkdir(parents=True, exist_ok=True)

    bfile = res_dir / "benchmark_results.csv"
    b = latest(pd.read_csv(bfile), ["arch", "scale", "clients", "op"]) if bfile.exists() else pd.DataFrame()
    load = latest(pd.read_csv(res_dir / "load_times.csv"), ["arch", "scale", "collection"]) \
        if (res_dir / "load_times.csv").exists() else None
    an = latest(pd.read_csv(res_dir / "analytics_times.csv"), ["arch", "scale", "engine", "run"]) \
        if (res_dir / "analytics_times.csv").exists() else None

    if not b.empty:
        fig_q1_vs_q2(b, out)
        clients = sorted(b.clients.unique().tolist())
        scales = [s for s in SCALE_ORDER if s in set(b.scale)]
        _effect_figure(b, out, "clients", clients, [f"{c} clients" for c in clients], "scale", scales,
                       "fig2_concurrency.png", "Effect of CONCURRENCY only (C1->C2 at 500k, C3->C4 at 2M)")
        _effect_figure(b, out, "scale", scales, scales, "clients", clients,
                       "fig3_volume.png", "Effect of VOLUME only (C1->C3 at 20 clients, C2->C4 at 80 clients)")
    fig_spark(out, load, an)
    summary(b, res_dir, load, an)
    print(f"figures in {out}, tables in {res_dir / 'summary.md'}")


if __name__ == "__main__":
    main()
