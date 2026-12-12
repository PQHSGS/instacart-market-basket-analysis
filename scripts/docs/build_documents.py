"""Build the report and Beamer deck from Markdown and retained evidence.

Requires Pandoc, pdflatex, and matplotlib. No pipeline services are started.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
FIGURES = DOCS / "latex" / "figures"
OUTPUT = ROOT / "output" / "pdf"
NAVY = "#183149"
TEAL = "#087E8B"


def charts() -> None:
    receipt = json.loads((DOCS / "assets/current-hardening-2026-10-03.json").read_text())
    values = receipt["benchmarks"]
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 12,
                         "text.color": NAVY, "axes.labelcolor": NAVY,
                         "xtick.color": NAVY, "ytick.color": NAVY,
                         "pdf.fonttype": 42})
    for name, labels, keys in [
        ("joins", ["Sort-merge join", "Broadcast hash join"],
         ["sort_merge_join_median_seconds", "broadcast_hash_join_median_seconds"]),
        ("pruning", ["Date expression", "Partition predicate"],
         ["date_filter_median_seconds", "partition_filter_median_seconds"]),
    ]:
        numbers = [values[key] for key in keys]
        fig, ax = plt.subplots(figsize=(10, 3.55))
        ax.barh([1, 0], numbers, height=0.5, color=[NAVY, TEAL])
        ax.set_yticks([1, 0], labels)
        ax.set_xlabel("Median elapsed time (seconds)")
        ax.set_xlim(0, max(numbers) * 1.23)
        for y, value in zip([1, 0], numbers, strict=True):
            ax.text(value + max(numbers) * 0.025, y, f"{value:.3f} s", va="center")
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=12)
        ax.grid(axis="x", alpha=0.15)
        ax.set_axisbelow(True)
        fig.tight_layout(pad=1.2)
        fig.savefig(FIGURES / f"{name}.pdf", bbox_inches="tight")
        plt.close(fig)

    uses = list(range(1, 7))
    uncached = values["uncached_median_seconds"]
    build = values["cache_materialization_median_seconds"]
    reuse = values["cached_reuse_median_seconds"]
    fig, ax = plt.subplots(figsize=(10, 3.65))
    ax.plot(uses, [n * uncached for n in uses], "-", color=NAVY, label="Recompute each result")
    ax.plot(uses, [build + (n - 1) * reuse for n in uses], "-", color=TEAL, label="Build once, then reuse")
    ax.set(xlabel="Number of identical uses", ylabel="Modeled total time (seconds)",
           xticks=uses, ylim=(0, 14))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.15)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=1.2)
    fig.savefig(FIGURES / "cache.pdf", bbox_inches="tight")
    plt.close(fig)


    profile = json.loads((DOCS / "assets/dataset-profile.json").read_text())
    concentration = profile["product_concentration"]
    x = [row["catalog_percent"] for row in concentration]
    y = [row["purchase_percent"] for row in concentration]
    fig, ax = plt.subplots(figsize=(10, 3.9))
    ax.plot(x, y, color=TEAL, linewidth=2.5)
    ax.plot([0, 100], [0, 100], linestyle="--", color="#9ca8b0", label="Equal purchases per product")
    ax.scatter([1, 10], [y[1], y[10]], color=NAVY, zorder=3)
    ax.annotate(f"Top 1%: {y[1]:.1f}% of purchases", xy=(1, y[1]), xytext=(24, 30),
                arrowprops={"arrowstyle": "-", "color": NAVY}, color=NAVY)
    ax.annotate(f"Top 10%: {y[10]:.1f}%", xy=(10, y[10]), xytext=(28, 70),
                arrowprops={"arrowstyle": "-", "color": NAVY}, color=NAVY)
    ax.set(xlabel="Catalog products included, ranked by purchase count (%)",
           ylabel="Cumulative prior purchases (%)", xlim=(0, 100), ylim=(0, 102))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.15)
    ax.legend(frameon=False, loc="lower right", fontsize=10)
    fig.tight_layout(pad=1.1)
    fig.savefig(FIGURES / "product-concentration.pdf", bbox_inches="tight")
    plt.close(fig)

    groups = profile["basket_groups"]
    x = list(range(len(groups)))
    row_share = [g["item_rows"] / profile["prior_rows"] * 100 for g in groups]
    pair_share = [g["pair_occurrences"] / profile["pair_occurrences_before_edge_aggregation"] * 100 for g in groups]
    fig, ax = plt.subplots(figsize=(10, 3.9))
    ax.bar([v - 0.19 for v in x], row_share, width=0.36, color=NAVY, label="Item-row share")
    ax.bar([v + 0.19 for v in x], pair_share, width=0.36, color=TEAL, label="Pair-occurrence share")
    ax.set(xticks=x, xticklabels=[g["basket_size"] for g in groups],
           xlabel="Distinct products in a prior basket", ylabel="Share of total (%)", ylim=(0, 50))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.15)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, loc="upper left", fontsize=11)
    fig.tight_layout(pad=1.1)
    fig.savefig(FIGURES / "basket-expansion.pdf", bbox_inches="tight")
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(10, 3.2))
    histories = [("A: 3 purchases", [2, 5, 9], NAVY), ("B: 2 purchases", [9, 10], TEAL)]
    maximum = 1 + 2 ** (-1 / 5)
    for y_pos, (label, orders, color) in zip([1, 0], histories, strict=True):
        weights = [2 ** (-(10 - order) / 5) for order in orders]
        ax.hlines(y_pos, 1, 10, color="#c8d2da", linewidth=1.4)
        ax.scatter(orders, [y_pos] * len(orders), s=[300 * w for w in weights], color=color, zorder=3)
        ax.text(10.4, y_pos, f"Raw {sum(weights):.3f}\nNormalized {sum(weights) / maximum:.3f}",
                va="center", fontsize=12)
    ax.set(yticks=[1, 0], yticklabels=[row[0] for row in histories], xticks=list(range(1, 11)),
           xlim=(.5, 12.4), ylim=(-.65, 1.65), xlabel="Observed order number (latest order = 10)")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="y", length=0, pad=12)
    fig.tight_layout(pad=1.2)
    fig.savefig(FIGURES / "recency.pdf", bbox_inches="tight")
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(10, 3.2), sharex=True, sharey=True)
    patterns = [
        ("Recent burst", [-115 + j * 8 for j in range(10)] + [-28 + j * 2.5 for j in range(10)], 10),
        ("Dispersed demand", [-118 + j * 4.8 for j in range(18)] + [-20, -5], 2),
    ]
    for ax, (label, events, short) in zip(axes, patterns, strict=True):
        ax.axvspan(-30, 0, color=TEAL, alpha=.12)
        ax.eventplot(events, lineoffsets=.62, linelengths=.27, linewidths=2, colors=TEAL)
        velocity = short * 4 / 21 * math.log1p(short)
        ax.text(.5, .16, f"Long count = 20; short count = {short}\nRaw concentration = {velocity:.3f}",
                transform=ax.transAxes, ha="center", fontsize=12)
        ax.set(title=label, xlim=(-120, 0), ylim=(0, 1), yticks=[], xticks=[-120, -90, -60, -30, 0])
        ax.spines[["top", "right", "left"]].set_visible(False)
    fig.supxlabel("Event time relative to window end (seconds); shaded area is the latest 30 seconds", fontsize=11)
    fig.tight_layout(pad=1.1)
    fig.savefig(FIGURES / "demand-patterns.pdf", bbox_inches="tight")
    plt.close(fig)

    evaluation = json.loads((DOCS / "assets/evaluation.json").read_text())
    metrics = evaluation["cohorts"]["all_official_train_users"]["metrics"]
    models = ["global_popularity", "als", "personal_frequency"]
    labels = ["Popularity", "ALS", "Personal frequency"]
    scores = [metrics[name]["10"]["ndcg_at_k"] for name in models]
    coverage = [metrics[name]["10"]["catalog_coverage"] for name in models]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6), sharey=True)
    colors = ["#8c9ba7", NAVY, TEAL]
    for ax, numbers in zip(axes, [scores, coverage], strict=True):
        ax.barh([2, 1, 0], numbers, color=colors, height=.53)
        ax.set_yticks([2, 1, 0], labels)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=10)
        ax.grid(axis="x", alpha=.15)
        ax.set_axisbelow(True)
    axes[0].set(xlabel="NDCG@10", xlim=(0, .46))
    axes[1].set(xlabel="Distinct products at K=10 (log scale)", xscale="log", xlim=(1, 130_000))
    axes[1].set_xticks([10, 100, 1000, 10_000], ["10", "100", "1k", "10k"])
    for y_pos, quality, count in zip([2, 1, 0], scores, coverage, strict=True):
        axes[0].text(quality + .009, y_pos, f"{quality:.3f}", va="center", fontsize=11)
        axes[1].text(count * 1.2, y_pos, f"{count:,}", va="center", fontsize=11)
    fig.tight_layout(pad=1.2)
    fig.savefig(FIGURES / "baselines.pdf", bbox_inches="tight")
    plt.close(fig)


def run(command: list[str]) -> None:
    print("Running:", " ".join(command), flush=True)
    subprocess.run(command, cwd=DOCS, check=True)


def convert(pandoc: str, source: str, target: str, *, slides: bool = False) -> None:
    command = [pandoc, source, "--standalone", "--eol=lf", "--from=markdown+raw_tex+fenced_divs+tex_math_single_backslash",
               "--output", target]
    if slides:
        command += ["--to=beamer", "--slide-level=2", "--include-in-header=latex/slides-header.tex"]
    else:
        command += ["--to=latex", "--toc", "--toc-depth=2", "--number-sections",
                    "--natbib", "--bibliography=latex/references.bib", "-V", "biblio-style=unsrtnat",
                    "-V", "natbiboptions=numbers,sort&compress", "-V", "documentclass=article",
                    "-V", "papersize=a4", "-V", "fontsize=11pt", "-V", "geometry:margin=23mm",
                    "--include-in-header=latex/report-header.tex"]
    run(command)

    if not slides:
        path = DOCS / target
        text = path.read_text(encoding="utf-8")

        def keep_short_table(match: re.Match[str]) -> str:
            table = match.group(0)
            if table.count("\\\\") <= 14:
                return re.sub(r"\\\\\n", lambda _: "\\\\*\n", table)
            return table

        text = re.sub(r"\\begin\{longtable\}.*?\\end\{longtable\}", keep_short_table, text, flags=re.S)
        path.write_text(text, encoding="utf-8", newline="\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pandoc", default=os.environ.get("PANDOC") or shutil.which("pandoc"),
                        help="Pandoc executable path, if not on PATH")
    args = parser.parse_args()
    if not args.pandoc:
        parser.error("Pandoc is required; pass --pandoc PATH or set PANDOC")
    if not shutil.which("pdflatex"):
        parser.error("A working pdflatex installation is required")
    FIGURES.mkdir(parents=True, exist_ok=True)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    charts()
    convert(args.pandoc, "ReportFlow.md", "latex/report.tex")
    convert(args.pandoc, "PresentationFlow.md", "latex/presentation.tex", slides=True)
    for name in ["report", "presentation"]:
        run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error",
             "-file-line-error", "-output-directory=../output/pdf", f"latex/{name}.tex"])
        if name == "report":
            run(["bibtex", "../output/pdf/report"])
        for _ in range(2):
            run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error",
                 "-file-line-error", "-output-directory=../output/pdf", f"latex/{name}.tex"])
    print("Built PDF artifacts in", OUTPUT)


if __name__ == "__main__":
    main()
