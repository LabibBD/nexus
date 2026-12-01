"""Render the benchmark figures from the retained trial and resource data."""

import argparse
import csv
import gzip
import json
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

COLORS = ["#12747d", "#bd5338", "#4c6596"]
WORKERS = [1, 2, 4, 8]
QUANTILES = ["p50", "p95", "p99"]
PROFILE_NAMES = {1: "Production SHA-256", 2048: "CPU profile · 2,048 rounds"}


def median_range(values):
    return statistics.median(values), min(values), max(values)


def matrix_trials(trials):
    groups = defaultdict(list)
    for row in trials:
        if row["experiment"] == "matrix":
            groups[(row["rounds"], row["concurrency"], row["workers"])].append(row)
    return groups


def series(axis, x, values, label, color):
    medians, minima, maxima = zip(
        *(median_range(values_at_x) for values_at_x in values), strict=True
    )
    axis.plot(x, medians, marker="o", label=label, color=color, linewidth=2)
    axis.fill_between(x, minima, maxima, color=color, alpha=0.14)


def axes_style(axis, x=WORKERS):
    axis.set_xticks(x)
    axis.set_axisbelow(True)
    axis.grid(axis="y", alpha=0.25)
    axis.spines[["top", "right"]].set_visible(False)


def throughput(groups, out):
    fig, axes = plt.subplots(1, 2, figsize=(10.8, 4.3), sharey=True, layout="constrained")
    for axis, rounds in zip(axes, sorted(PROFILE_NAMES), strict=True):
        for color, concurrency in zip(COLORS[:2], (4, 32), strict=True):
            values = [
                [r["throughput_jobs_s"] for r in groups[rounds, concurrency, count]]
                for count in WORKERS
            ]
            series(axis, WORKERS, values, f"Concurrency {concurrency}", color)
        axis.set_title(PROFILE_NAMES[rounds], loc="left", weight="bold")
        axis.set_xlabel("Worker replicas")
        axis.set_ylim(bottom=0)
        axes_style(axis)
    axes[0].set_ylabel("Completed jobs per second")
    axes[0].legend(frameon=False)
    fig.suptitle("Completion throughput by worker count", x=0.06, ha="left", weight="bold")
    fig.savefig(out / "throughput.png", dpi=155)
    plt.close(fig)


def latency(groups, out):
    fig, axes = plt.subplots(3, 2, figsize=(10.8, 8.2), sharex=True, layout="constrained")
    metrics = [
        ("api_ms", "API submission (ms)"),
        ("e2e_ms", "End-to-end completion (ms)"),
        ("audit_ms", "Audit delivery (ms)"),
    ]
    for col, rounds in enumerate(sorted(PROFILE_NAMES)):
        axes[0, col].set_title(PROFILE_NAMES[rounds], loc="left", weight="bold")
        for row, (metric, label) in enumerate(metrics):
            axis = axes[row, col]
            for color, quantile in zip(COLORS, QUANTILES, strict=True):
                values = [
                    [r[metric][quantile] for r in groups[rounds, 32, count]] for count in WORKERS
                ]
                series(axis, WORKERS, values, quantile, color)
            axis.set_ylabel(label)
            axis.set_ylim(bottom=0)
            axes_style(axis)
        axes[-1, col].set_xlabel("Worker replicas")
    axes[0, 0].legend(frameon=False, ncol=3)
    fig.suptitle("Latency at submission concurrency 32", x=0.06, ha="left", weight="bold")
    fig.savefig(out / "latency.png", dpi=155)
    plt.close(fig)


def publisher_diagnostic(trials, out):
    groups = defaultdict(list)
    for row in trials:
        if row["experiment"] == "publisher-diagnostic":
            groups[row["publishers"], row["audit_publishers"]].append(row)
    configurations = sorted(groups)
    labels = [f"{dispatch} dispatch\n{audit} audit" for dispatch, audit in configurations]
    fig, axes = plt.subplots(1, 2, figsize=(10.8, 4.4), layout="constrained")
    for axis, extract, ylabel, color in zip(
        axes,
        (lambda r: r["throughput_jobs_s"], lambda r: r["audit_ms"]["p95"]),
        ("Completed jobs per second", "Audit delivery p95 (ms, log scale)"),
        COLORS[:2],
        strict=True,
    ):
        for index, pair in enumerate(configurations):
            values = list(map(extract, groups[pair]))
            middle, low, high = median_range(values)
            axis.errorbar(
                index,
                middle,
                yerr=[[middle - low], [high - middle]],
                color=color,
                marker="D",
                markersize=7,
                capsize=5,
                linewidth=2,
            )
            axis.scatter(
                [index + (i - (len(values) - 1) / 2) * 0.06 for i in range(len(values))],
                values,
                s=18,
                color="#17202b",
                zorder=3,
            )
        axes_style(axis, range(len(configurations)))
        axis.set_xticklabels(labels)
        axis.set_ylabel(ylabel)
    axes[0].set_ylim(bottom=0)
    axes[1].set_yscale("log")
    fig.suptitle(
        "Publisher counterfactual · 4 workers, production SHA-256, concurrency 32",
        x=0.06,
        ha="left",
        weight="bold",
    )
    fig.savefig(out / "publishers.png", dpi=155)
    plt.close(fig)


def read_csv(root, name):
    path = root / name
    if path.exists():
        with path.open(newline="") as file:
            yield from csv.DictReader(file)
    else:
        with gzip.open(root / (name + ".gz"), "rt", newline="") as file:
            yield from csv.DictReader(file)


def memory_mib(value):
    for suffix, factor in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("B", 1 / 1048576)):
        if value.endswith(suffix):
            return float(value.removesuffix(suffix)) * factor
    raise ValueError(value)


def resources(trials, root, out, project):
    chosen = {
        trial["trial"]: trial["workers"]
        for trial in trials
        if trial["experiment"] == "matrix"
        and trial["rounds"] == 2048
        and trial["concurrency"] == 32
    }
    samples = defaultdict(lambda: defaultdict(lambda: [0.0, 0.0]))
    for row in read_csv(root, "resources.csv"):
        trial = row["trial"]
        if trial not in chosen:
            continue
        role = row["container"].removeprefix(project + "-").rsplit("-", 1)[0]
        values = samples[(chosen[trial], trial, row["sample_started_at"])][role]
        values[0] += float(row["cpu_percent"])
        values[1] += memory_mib(row["memory_usage"])
    roles = ["worker", "api", "publisher", "audit-publisher", "db", "sqs", "dynamodb"]
    colors = ["#12747d", "#bf7c2d", "#4c6596", "#bd5338", "#7d6aa8", "#9da93e", "#596875"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6), layout="constrained")
    for index, (axis, label) in enumerate(
        zip(axes, ("Docker CPU (%)", "Working set (MiB)"), strict=True)
    ):
        bottom = [0] * len(WORKERS)
        for color, role in zip(colors, roles, strict=True):
            values = [
                statistics.median(
                    sample[role][index] for key, sample in samples.items() if key[0] == count
                )
                for count in WORKERS
            ]
            axis.bar(WORKERS, values, width=0.65, label=role, bottom=bottom, color=color)
            bottom = [old + val for old, val in zip(bottom, values, strict=True)]
        axes_style(axis)
        axis.set_xlabel("Worker replicas")
        axis.set_ylabel(label)
    axes[1].legend(frameon=False, ncol=2, fontsize=8)
    fig.suptitle(
        "Resource footprint · CPU profile, concurrency 32", x=0.06, ha="left", weight="bold"
    )
    fig.savefig(out / "resources.png", dpi=155)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    metadata = json.loads((args.results / "metadata.json").read_text())
    trials = [json.loads(line) for line in (args.results / "trials.jsonl").read_text().splitlines()]
    plt.rcParams.update(
        {
            "font.size": 10,
            "axes.labelcolor": "#263244",
            "text.color": "#263244",
            "figure.facecolor": "#ffffff",
        }
    )
    groups = matrix_trials(trials)
    throughput(groups, args.output)
    latency(groups, args.output)
    publisher_diagnostic(trials, args.output)
    resources(trials, args.results, args.output, metadata["project"])


if __name__ == "__main__":
    main()
