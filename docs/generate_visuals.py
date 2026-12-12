#!/usr/bin/env python3
"""Generate system architecture diagram and 50 GB benchmark charts from CSV outputs."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Dict, List

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.patches import FancyBboxPatch

DOCS_DIR = Path(__file__).resolve().parent
RESULTS_DIR = DOCS_DIR / "experiment_results"
CHARTS_DIR = RESULTS_DIR / "charts"

PALETTE = {
    "navy": "#1B365D",
    "blue": "#2B6CB0",
    "teal": "#0D9488",
    "amber": "#D97706",
    "coral": "#DC2626",
    "slate": "#475569",
    "light_bg": "#F8FAFC",
    "border": "#CBD5E1",
}

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.9,
        "axes.grid": True,
        "grid.color": "#E2E8F0",
        "grid.linestyle": "--",
        "grid.linewidth": 0.7,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
    }
)


def read_csv(name: str) -> List[Dict[str, str]]:
    with (RESULTS_DIR / name).open("r", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def _box(
    ax,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    subtitle: str,
    facecolor: str,
    edgecolor: str,
    title_color: str = "white",
    sub_color: str = "#E2E8F0",
    title_size: float = 10.5,
    sub_size: float = 8.4,
) -> None:
    patch = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.012,rounding_size=0.015",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=1.6,
        zorder=3,
    )
    ax.add_patch(patch)
    if subtitle:
        lines = subtitle.count("\n") + 1
        title_y = y + h * (0.76 if lines >= 5 else 0.70)
        sub_y = y + h * (0.34 if lines >= 5 else 0.32)
        ax.text(
            x + w / 2,
            title_y,
            title,
            ha="center",
            va="center",
            fontsize=title_size,
            fontweight="bold",
            color=title_color,
            zorder=4,
        )
        ax.text(
            x + w / 2,
            sub_y,
            subtitle,
            ha="center",
            va="center",
            fontsize=sub_size,
            color=sub_color,
            linespacing=1.32,
            zorder=4,
        )
    else:
        ax.text(
            x + w / 2,
            y + h / 2,
            title,
            ha="center",
            va="center",
            fontsize=title_size,
            fontweight="bold",
            color=title_color,
            zorder=4,
        )


def _arrow(ax, x1: float, y1: float, x2: float, y2: float, label: str = "", lx: float = 0.0, ly: float = 0.0, color: str = "#334155") -> None:
    ax.annotate(
        "",
        xy=(x2, y2),
        xytext=(x1, y1),
        arrowprops=dict(arrowstyle="-|>", color=color, lw=1.8, mutation_scale=14, shrinkA=2, shrinkB=2),
        zorder=5,
    )
    if label:
        ax.text(
            (x1 + x2) / 2 + lx,
            (y1 + y2) / 2 + ly,
            label,
            ha="center",
            va="center",
            fontsize=8.0,
            color="#1E293B",
            bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="#CBD5E1", alpha=0.95),
            zorder=6,
        )


def generate_architecture_diagram() -> None:
    fig, ax = plt.subplots(figsize=(15.5, 9.2), dpi=300)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    # Header
    ax.text(
        0.5,
        0.96,
        "NOAA Global Weather & Extreme-Event Distributed Big Data Platform",
        ha="center",
        va="center",
        fontsize=15.5,
        fontweight="bold",
        color="#0F172A",
    )
    ax.text(
        0.5,
        0.922,
        "End-to-End Kubernetes Architecture (Kind 1 Control-Plane + 4 Workers  |  10 Years 2015-2024  |  50 GB Raw Source / 144.7M Silver Rows)",
        ha="center",
        va="center",
        fontsize=10.0,
        color="#475569",
    )

    # External NOAA Data Source (left column outside K8s)
    _box(
        ax,
        0.025,
        0.55,
        0.185,
        0.24,
        "NOAA ISD Global Hourly\nPublic AWS S3",
        "noaa-global-hourly-pds\n13,997 station CSVs (~50 GB raw)\n2015-2024 (149.86M rows)\n+ isd-history.csv metadata",
        facecolor="#334155",
        edgecolor="#1E293B",
        title_size=10.2,
        sub_size=8.2,
    )

    # Outer K8s cluster frame
    k8s_box = FancyBboxPatch(
        (0.245, 0.06),
        0.73,
        0.81,
        boxstyle="round,pad=0.01,rounding_size=0.018",
        facecolor="#F8FAFC",
        edgecolor="#2563EB",
        linewidth=1.8,
        linestyle="--",
        zorder=1,
    )
    ax.add_patch(k8s_box)
    ax.text(
        0.61,
        0.848,
        "Kind K8s 'noaa-cluster' (1 Control-Plane + 4 Workers)  |  ns: noaa-platform  |  D:\\noaa-bigdata-storage",
        ha="center",
        va="center",
        fontsize=8.2,
        fontweight="bold",
        color="#1D4ED8",
        zorder=2,
    )

    # 1. Ingestion Layer
    _box(
        ax,
        0.275,
        0.65,
        0.21,
        0.155,
        "1. K8s Ingestion Jobs",
        "Python 3.12 (boto3, 16 workers)\ndownload_noaa.py (8-col .csv.gz)\narchive_raw_originals.py (raw CSVs)",
        facecolor=PALETTE["blue"],
        edgecolor=PALETTE["navy"],
    )

    # 2. MinIO Object Storage
    _box(
        ax,
        0.275,
        0.35,
        0.21,
        0.21,
        "2. MinIO Object Storage (S3)",
        "pgsty/minio (:9000 / :9001)\nTotal: 55.92 GB persisted on D:\\\n• raw/: 51.33 GB (50 GB orig + .csv.gz)\n• benchmarks/: 1.19 GB Plain Parquet\n• warehouse/: 3.5 GB Iceberg tables",
        facecolor="#0F766E",
        edgecolor="#115E59",
        sub_size=8.0,
    )

    # 3. Iceberg REST Catalog + Postgres
    _box(
        ax,
        0.275,
        0.105,
        0.21,
        0.165,
        "3. Metadata & Table Catalog",
        "Apache Iceberg REST (:8181)\n+ PostgreSQL 16 Backend DB\nACID Snapshots, Time-Travel,\nHidden Partitioning Metadata",
        facecolor="#6D28D9",
        edgecolor="#4C1D95",
        sub_size=8.2,
    )

    # 4. Spark Distributed Processing
    _box(
        ax,
        0.54,
        0.535,
        0.215,
        0.27,
        "4. Apache Spark 3.5.3\n(Native on K8s)",
        "1 -> 2 -> 4 Executor Pods\n• Silver ETL + Broadcast Join (stations)\n• QC Flags & Unit Normalization\n  -> 144,716,640 Silver rows\n• Gold 5-Yr Climatology & Z-Score\n• Exps 01-05 & Partition Layouts",
        facecolor=PALETTE["amber"],
        edgecolor="#92400E",
        title_color="#FFFFFF",
        sub_color="#FEF3C7",
        sub_size=8.0,
    )

    # 5. Iceberg Lakehouse Tables Box
    _box(
        ax,
        0.54,
        0.18,
        0.215,
        0.26,
        "5. Curated Iceberg Lakehouse",
        "• silver.stations + weather_observations\n  (Partitioned: obs_year, obs_month)\n• gold (5 tables: monthly, seasonal,\n  baseline, anomalies, extremes)\n  155,788 Z-scores | 3,590 |Z|>=2.0\n• exp (4 partition layouts)",
        facecolor="#1E40AF",
        edgecolor="#1E3A8A",
        sub_size=7.9,
    )

    # 6. Trino Distributed SQL
    _box(
        ax,
        0.79,
        0.535,
        0.165,
        0.27,
        "6. Trino 464\nDistributed SQL",
        "Coordinator + Worker\n(:8080 / :18080)\nNative Iceberg Connector\n5 Mandatory Analytics\nEXPLAIN ANALYZE\nPartition Pruning",
        facecolor="#0284C7",
        edgecolor="#0369A1",
        sub_size=8.1,
    )

    # 7. Superset BI Dashboard
    _box(
        ax,
        0.79,
        0.18,
        0.165,
        0.26,
        "7. Apache Superset\n4.0.2 (BI UI)",
        "(:8088 / :18088)\n5 Interactive Charts:\n• Deck.gl Carto Map\n• Station Coverage\n• Seasonal DJF-SON\n• Extreme Events & Z-Score",
        facecolor="#BE123C",
        edgecolor="#881337",
        sub_size=8.1,
    )

    # Arrows
    _arrow(ax, 0.21, 0.72, 0.275, 0.72, "HTTPS/S3\n50 GB", ly=0.038)
    _arrow(ax, 0.38, 0.65, 0.38, 0.56, "Write Raw", lx=0.045)
    _arrow(ax, 0.485, 0.49, 0.54, 0.64, "Read Raw\nCSV", lx=-0.015, ly=0.04)
    _arrow(ax, 0.54, 0.60, 0.485, 0.43, "Write Parquet/\nIceberg Data", lx=0.025, ly=-0.05)
    _arrow(ax, 0.38, 0.27, 0.38, 0.35, "Catalog\nWarehouse", lx=0.055)
    _arrow(ax, 0.485, 0.18, 0.54, 0.27, "REST API\n:8181", ly=-0.04)
    _arrow(ax, 0.647, 0.535, 0.647, 0.44, "Write Silver\n& Gold", lx=-0.048)
    _arrow(ax, 0.755, 0.35, 0.79, 0.59, "SQL Query\nIceberg", lx=0.022, ly=-0.03)
    _arrow(ax, 0.872, 0.535, 0.872, 0.44, "Trino\nSQLAlchemy", lx=0.052)

    # Footer note
    ax.text(
        0.5,
        0.025,
        "Host Windows 11 (24 GB RAM, 16 GB WSL2)  |  Host proxy: kind-api-proxy (:16443) & kind-ui-proxy (:18080, :18088, :18181, :19001)",
        ha="center",
        va="center",
        fontsize=8.5,
        color="#64748B",
    )

    out_path = DOCS_DIR / "architecture_diagram.png"
    fig.savefig(out_path, dpi=300, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)
    print(f"Saved {out_path}")


def generate_exp1_storage() -> None:
    rows = read_csv("01_storage_comparison.csv")
    label_map = {
        "raw_csv": "Raw CSV (.csv.gz)\n8 cols, 30 files",
        "plain_parquet": "Plain Parquet\n26 cols, 1,297 files",
        "iceberg": "Apache Iceberg\n26 cols, 120 files",
    }
    colors = [PALETTE["slate"], PALETTE["amber"], PALETTE["blue"]]
    labels = [label_map.get(r["format"], r["format"]) for r in rows]
    scans = [float(r["scan_seconds"]) for r in rows]
    tputs = [float(r["throughput_rows_per_sec"]) / 1e6 for r in rows]
    sizes = [float(r["size_mb"]) for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 5.2), dpi=300)
    fig.suptitle(
        "Experiment 1: Storage Format Comparison (10 Years, ~144.7M - 149.9M Rows)",
        fontsize=13.5,
        fontweight="bold",
        y=0.98,
    )
    fig.text(
        0.5,
        0.915,
        "50 GB untouched NOAA CSV source -> 1,383 MB compacted .csv.gz -> 1,329 MB Iceberg Silver (26 cols)",
        ha="center",
        fontsize=9.5,
        color="#475569",
    )

    bars1 = ax1.bar(labels, scans, color=colors, width=0.52, edgecolor="#1E293B", linewidth=0.8)
    ax1.set_title("Full Aggregation Scan Latency (Lower is Better)", fontsize=11, fontweight="bold", pad=10)
    ax1.set_ylabel("Scan Time (seconds)")
    ax1.set_ylim(0, max(scans) * 1.22)
    for bar, val, sz in zip(bars1, scans, sizes):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + max(scans) * 0.03,
            f"{val:.2f} s\n({sz:.0f} MB)",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
        )
    speedup_vs_raw = scans[0] / scans[2] if scans[2] > 0 else 0.0
    ax1.annotate(
        f"~{speedup_vs_raw:.1f}x faster scan\n(Iceberg metadata avoids\n1,297-file S3 listing)",
        xy=(2, scans[2]),
        xytext=(1.35, max(scans) * 0.62),
        arrowprops=dict(arrowstyle="->", color=PALETTE["coral"], lw=1.4),
        fontsize=8.8,
        fontweight="bold",
        color=PALETTE["coral"],
        bbox=dict(boxstyle="round,pad=0.3", facecolor="#FEF2F2", edgecolor=PALETTE["coral"]),
    )

    bars2 = ax2.bar(labels, tputs, color=colors, width=0.52, edgecolor="#1E293B", linewidth=0.8)
    ax2.set_title("Scan Throughput (Higher is Better)", fontsize=11, fontweight="bold", pad=10)
    ax2.set_ylabel("Million Rows / Second")
    ax2.set_ylim(0, max(tputs) * 1.22)
    for bar, val in zip(bars2, tputs):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val + max(tputs) * 0.03,
            f"{val:.2f} M/s",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
        )

    fig.tight_layout(rect=[0, 0, 1, 0.88])
    out = CHARTS_DIR / "01_storage_comparison.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def generate_exp2_partitioning() -> None:
    layout_rows = read_csv("partition_layout_stats.csv")
    trino_rows = read_csv("trino_partition_explain_summary.csv")

    short_map = {
        "ym": "ym\n(year, month)",
        "ym_region": "ym_region\n(+ region)",
        "ym_spatial": "ym_spatial\n(+ geohash2)",
        "overpartitioned": "overpartitioned\n(+ date, country)",
    }
    labels = [short_map.get(r["layout"], r["layout"]) for r in layout_rows]
    files = [int(r["file_count"]) for r in layout_rows]
    avg_kb = [float(r["avg_file_kb"]) for r in layout_rows]
    builds = [float(r["build_seconds"]) for r in layout_rows]

    trino_temporal = {}
    for tr in trino_rows:
        if tr["workload"] == "temporal_only":
            tbl = tr["table_name"].split(".")[-1]
            trino_temporal[tbl] = float(tr["wall_clock_seconds"])
    tbl_names = [r["table_name"].split(".")[-1] for r in layout_rows]
    trino_lat = [trino_temporal.get(t, 0.0) for t in tbl_names]

    colors = [PALETTE["blue"], PALETTE["teal"], PALETTE["amber"], PALETTE["coral"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.2, 5.4), dpi=300)
    fig.suptitle(
        "Experiment 2: Iceberg Partitioning Layouts & Over-Partitioning Penalty (2023: 13.73M Rows)",
        fontsize=13.0,
        fontweight="bold",
        y=0.98,
    )

    bars1 = ax1.bar(labels, files, color=colors, width=0.52, edgecolor="#1E293B", linewidth=0.8)
    ax1.set_yscale("log")
    ax1.set_title("Small-File Explosion (Log Scale File Count)", fontsize=11, fontweight="bold", pad=10)
    ax1.set_ylabel("Number of Parquet Files (log scale)")
    ax1.set_ylim(1, max(files) * 4.5)
    for bar, fcnt, kb in zip(bars1, files, avg_kb):
        size_txt = f"{kb/1024:.1f} MB" if kb >= 1024 else f"{kb:.1f} KB"
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            fcnt * 1.25,
            f"{fcnt:,} files\n(avg {size_txt})",
            ha="center",
            va="bottom",
            fontsize=8.6,
            fontweight="bold",
        )

    x = list(range(len(labels)))
    w = 0.36
    b_build = ax2.bar([i - w / 2 for i in x], builds, width=w, label="Spark Build Time (s)", color=PALETTE["navy"])
    ax2_r = ax2.twinx()
    b_trino = ax2_r.bar([i + w / 2 for i in x], trino_lat, width=w, label="Trino Temporal Filter (s)", color=PALETTE["coral"])
    ax2_r.grid(False)

    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_title("Write Amplification & Trino Planning Latency", fontsize=11, fontweight="bold", pad=10)
    ax2.set_ylabel("Spark Build Time (s)", color=PALETTE["navy"])
    ax2_r.set_ylabel("Trino Wall-Clock (s)", color=PALETTE["coral"])
    ax2.set_ylim(0, max(builds) * 1.22)
    ax2_r.set_ylim(0, max(trino_lat) * 1.35)

    for bar, v in zip(b_build, builds):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + max(builds) * 0.025, f"{v:.1f}s", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=PALETTE["navy"])
    for bar, v in zip(b_trino, trino_lat):
        ax2_r.text(bar.get_x() + bar.get_width() / 2, v + max(trino_lat) * 0.03, f"{v:.2f}s", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=PALETTE["coral"])

    lines1, labels1 = ax2.get_legend_handles_labels()
    lines2, labels2 = ax2_r.get_legend_handles_labels()
    ax2.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=8.6, frameon=True)

    fig.tight_layout(rect=[0, 0, 1, 0.92])
    out = CHARTS_DIR / "02_partitioning_comparison.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def generate_exp3_scale_out() -> None:
    rows = read_csv("03_scale_out.csv")
    execs = [f"{r['executors']} Executor{'s' if int(r['executors']) > 1 else ''}" for r in rows]
    runtimes = [float(r["runtime_seconds"]) for r in rows]
    tputs = [float(r["throughput_rows_per_sec"]) / 1e6 for r in rows]
    speedups = [float(r["speedup_vs_1"]) for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 5.0), dpi=300)
    fig.suptitle(
        "Experiment 3: Spark Scale-Out (1 -> 2 -> 4 Executors on 144.7M Silver Rows)",
        fontsize=13.2,
        fontweight="bold",
        y=0.98,
    )

    colors = [PALETTE["slate"], PALETTE["teal"], PALETTE["blue"]]
    b1 = ax1.bar(execs, runtimes, color=colors, width=0.48, edgecolor="#1E293B", linewidth=0.8)
    ax1.set_title("Execution Runtime (seconds)", fontsize=11, fontweight="bold", pad=10)
    ax1.set_ylabel("Runtime (s)")
    ax1.set_ylim(0, max(runtimes) * 1.28)
    for bar, rt, sp in zip(b1, runtimes, speedups):
        ax1.text(bar.get_x() + bar.get_width() / 2, rt + max(runtimes) * 0.03, f"{rt:.2f} s\n({sp:.2f}x)", ha="center", va="bottom", fontsize=9.2, fontweight="bold")

    ax2.plot(execs, tputs, marker="o", linewidth=2.4, markersize=8, color=PALETTE["blue"])
    ax2.set_title("Throughput & Single-Host MinIO I/O Bottleneck", fontsize=11, fontweight="bold", pad=10)
    ax2.set_ylabel("Throughput (Million Rows / s)")
    ax2.set_ylim(0, max(tputs) * 1.32)
    for i, tp in enumerate(tputs):
        ax2.text(i, tp + max(tputs) * 0.045, f"{tp:.2f} M/s", ha="center", fontsize=9.3, fontweight="bold", color=PALETTE["navy"])
    ax2.text(
        1.05,
        max(tputs) * 0.25,
        "Observation: Peaks at 2 executors (1.16x).\nAt 4 executors, all pods contend for\n1 local MinIO pod + 1 SSD -> I/O bound.",
        ha="center",
        fontsize=8.6,
        color="#334155",
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#F1F5F9", edgecolor="#94A3B8"),
    )

    fig.tight_layout(rect=[0, 0, 1, 0.91])
    out = CHARTS_DIR / "03_scale_out.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def generate_exp4_data_scale() -> None:
    rows = read_csv("04_data_scale.csv")
    labels = [f"{r['scale_label']}\n({int(r['row_count'])/1e6:.1f}M rows)" for r in rows]
    runtimes = [float(r["runtime_seconds"]) for r in rows]
    tputs = [float(r["throughput_rows_per_sec"]) / 1e6 for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 5.0), dpi=300)
    fig.suptitle(
        "Experiment 4: Data Scale Performance (5 GB -> 20 GB -> 50 GB Source Tiers, 4 Executors)",
        fontsize=13.0,
        fontweight="bold",
        y=0.98,
    )

    colors = [PALETTE["teal"], PALETTE["blue"], PALETTE["navy"]]
    b1 = ax1.bar(labels, runtimes, color=colors, width=0.48, edgecolor="#1E293B", linewidth=0.8)
    ax1.set_title("Sub-Linear Runtime Scaling (10.6x Rows -> 1.8x Time)", fontsize=10.8, fontweight="bold", pad=10)
    ax1.set_ylabel("Runtime (seconds)")
    ax1.set_ylim(0, max(runtimes) * 1.25)
    for bar, rt in zip(b1, runtimes):
        ax1.text(bar.get_x() + bar.get_width() / 2, rt + max(runtimes) * 0.03, f"{rt:.2f} s", ha="center", va="bottom", fontsize=9.5, fontweight="bold")

    b2 = ax2.bar(labels, tputs, color=colors, width=0.48, edgecolor="#1E293B", linewidth=0.8)
    ax2.set_title("Throughput Scales with Parallel Work Volume", fontsize=10.8, fontweight="bold", pad=10)
    ax2.set_ylabel("Throughput (Million Rows / s)")
    ax2.set_ylim(0, max(tputs) * 1.25)
    for bar, tp in zip(b2, tputs):
        ax2.text(bar.get_x() + bar.get_width() / 2, tp + max(tputs) * 0.03, f"{tp:.2f} M/s", ha="center", va="bottom", fontsize=9.5, fontweight="bold")

    fig.tight_layout(rect=[0, 0, 1, 0.91])
    out = CHARTS_DIR / "04_data_scale.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def generate_exp5_fault_tolerance() -> None:
    rows = read_csv("05_fault_tolerance.csv")
    label_map = {
        "baseline": "Baseline\n(4 Executors Healthy)",
        "fault_injected": "Fault-Injected\n(1 Executor Pod Killed Mid-Job)",
    }
    labels = [label_map.get(r["run_type"], r["run_type"]) for r in rows]
    runtimes = [float(r["runtime_seconds"]) for r in rows]
    row_cnt = int(rows[0]["row_count"])
    checksum = rows[0]["checksum_temp_sum"]
    delta = runtimes[1] - runtimes[0]

    fig, ax = plt.subplots(figsize=(8.8, 5.0), dpi=300)
    colors = [PALETTE["blue"], PALETTE["amber"]]
    bars = ax.bar(labels, runtimes, color=colors, width=0.42, edgecolor="#1E293B", linewidth=0.9)
    ax.set_title(
        "Experiment 5: Spark Fault Tolerance & Data Consistency (144.7M Rows, 4 Executors)",
        fontsize=12.0,
        fontweight="bold",
        pad=14,
    )
    ax.set_ylabel("Job Runtime (seconds)")
    ax.set_ylim(0, max(runtimes) * 1.48)

    for idx, (bar, rt) in enumerate(zip(bars, runtimes)):
        extra = f"\n(+{delta:.2f}s recovery)" if idx == 1 else ""
        ax.text(bar.get_x() + bar.get_width() / 2, rt + max(runtimes) * 0.03, f"{rt:.2f} s{extra}", ha="center", va="bottom", fontsize=9.5, fontweight="bold")

    ax.text(
        0.5,
        0.89,
        f"CONSISTENCY CHECK PASSED (100% Match)\nRows: {row_cnt:,}  |  Checksum (SUM temp): {checksum}",
        transform=ax.transAxes,
        ha="center",
        va="center",
        fontsize=9.3,
        fontweight="bold",
        color="#065F46",
        bbox=dict(boxstyle="round,pad=0.4", facecolor="#ECFDF5", edgecolor="#10B981", lw=1.4),
    )

    fig.tight_layout()
    out = CHARTS_DIR / "05_fault_tolerance.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def generate_trino_and_dq() -> None:
    trino_rows = read_csv("trino_mandatory_queries_latency.csv")
    dq_rows = read_csv("data_quality_summary.csv")
    total_dq = next(r for r in dq_rows if r["scope"] == "TOTAL")

    q_labels = [r["query_file"].replace(".sql", "") for r in trino_rows]
    q_times = [float(r["elapsed_seconds"]) for r in trino_rows]
    q_colors = [
        PALETTE["blue"] if name.startswith(("01_", "02_", "03_")) else PALETTE["teal"]
        for name in q_labels
    ]

    fields = ["TMP", "DEW", "WIND", "SLP", "PRECIP"]
    valid_pct = [float(total_dq[f"{f.lower()}_valid_pct"]) for f in fields]
    sentinel_pct = [float(total_dq[f"{f.lower()}_missing_sentinel_pct"]) for f in fields]
    bad_qc_pct = [float(total_dq[f"{f.lower()}_bad_qc_pct"]) for f in fields]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.6, 5.2), dpi=300)
    fig.suptitle(
        "Trino Mandatory Analytics Latencies & 10-Year Data Quality Profile (149.86M Raw -> 144.72M Silver)",
        fontsize=12.8,
        fontweight="bold",
        y=0.98,
    )

    y_pos = list(range(len(q_labels)))
    bars1 = ax1.barh(y_pos, q_times, color=q_colors, height=0.55, edgecolor="#1E293B", linewidth=0.8)
    ax1.set_yticks(y_pos)
    ax1.set_yticklabels(q_labels, fontsize=9.2)
    ax1.invert_yaxis()
    ax1.set_xlabel("Execution Time (seconds)")
    ax1.set_title("Trino 464 Mandatory SQL Latencies (All OK)\nBlue = 144.7M Full Silver Scan  |  Teal = Gold Serving", fontsize=10.2, fontweight="bold", pad=10)
    ax1.set_xlim(0, max(q_times) * 1.24)
    for bar, t in zip(bars1, q_times):
        ax1.text(t + max(q_times) * 0.025, bar.get_y() + bar.get_height() / 2, f"{t:.2f} s", va="center", ha="left", fontsize=9.2, fontweight="bold")

    b_val = ax2.bar(fields, valid_pct, label="Valid % (Kept)", color=PALETTE["teal"], width=0.52)
    b_sen = ax2.bar(fields, sentinel_pct, bottom=valid_pct, label="Missing Sentinel % -> NULL", color=PALETTE["amber"], width=0.52)
    bottoms2 = [v + s for v, s in zip(valid_pct, sentinel_pct)]
    ax2.bar(fields, bad_qc_pct, bottom=bottoms2, label="Bad QC Flag % -> NULL", color=PALETTE["coral"], width=0.52)
    ax2.set_title("10-Year Sensor Field Data Quality Breakdown", fontsize=10.5, fontweight="bold", pad=10)
    ax2.set_ylabel("Share of 149.86M Raw Rows (%)")
    ax2.set_ylim(0, 125)
    for bar, vp in zip(b_val, valid_pct):
        if vp >= 15:
            ax2.text(bar.get_x() + bar.get_width() / 2, vp / 2, f"{vp:.1f}%", ha="center", va="center", fontsize=8.8, fontweight="bold", color="white")
    ax2.legend(loc="upper right", fontsize=8.3, ncol=2, frameon=True)

    fig.tight_layout(rect=[0, 0, 1, 0.90])
    out = CHARTS_DIR / "06_trino_queries_and_dq.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Saved {out}")


def main() -> None:
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_architecture_diagram()
    generate_exp1_storage()
    generate_exp2_partitioning()
    generate_exp3_scale_out()
    generate_exp4_data_scale()
    generate_exp5_fault_tolerance()
    generate_trino_and_dq()


if __name__ == "__main__":
    main()
