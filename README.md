# NOAA Global Weather & Extreme-Event Lakehouse Platform

[![Kubernetes](https://img.shields.io/badge/Kubernetes-Kind%20v1.30-326CE5?logo=kubernetes&logoColor=white)](k8s/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)](spark-jobs/)
[![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.6.1-1F8ACB)](docs/INTERFACE_CONTRACT.md)
[![Trino](https://img.shields.io/badge/Trino-464-DD00A1?logo=trino&logoColor=white)](serving-analytics/)
[![MinIO](https://img.shields.io/badge/MinIO-S3A%20Storage-C72E49?logo=minio&logoColor=white)](k8s/minio/)
[![Apache Superset](https://img.shields.io/badge/Apache%20Superset-4.0.2-20A7C9?logo=apachesuperset&logoColor=white)](serving-analytics/dashboard_exports/)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](ingestion/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end distributed data lakehouse platform running natively on **Kubernetes** to ingest, curate, analyze, and visualize **50 GB (149.86M raw records)** of global hourly weather observations from the [NOAA Integrated Surface Database (ISD)](https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database) across **2015–2024**.

---

## Key Highlights

- **50 GB Dual-Layer Ingestion:** Archives **49.97 GB** (**13,997** untouched per-station CSVs) alongside **1.38 GB** of 8-column compacted `.csv.gz` staging files and `isd-history.csv` station metadata (`51.33 GB` total in `s3a://raw/`).
- **Zero-Discrepancy Silver Curation:** Parses composite NOAA fields (`TMP`, `DEW`, `WND`, `SLP`, `AA1`), enforces sentinel/QC-flag/physical bounds, and enriches spatial metadata (`geohash_4`, `region`) via Broadcast Join, curating **149,859,174 raw rows → 144,716,640 Silver records** with zero integrity violations.
- **~6.7× Faster Lakehouse Scans:** Apache Iceberg (`7.11s`, **20.37M rows/s** across `120` files) outperforms both compacted Raw CSV (`47.33s`) and fragmented Plain Parquet (`47.34s` across `1,297` files) by eliminating S3 `LIST` overhead via snapshot metadata.
- **Validated Scalability & Fault Tolerance:** Sub-linear data scaling (**10.6×** data volume in **1.8×** runtime from `5 GB` to `50 GB`) and deterministic checksum recovery (**+5.31s**, `144,716,640` rows, `1070593719.6` temp sum) after killing a live Spark executor pod mid-job.
- **Interactive SQL & Spatio-Temporal BI:** Sub-5s Gold queries on Trino 464 powering a 5-chart Apache Superset 4.0.2 dashboard (Deck.gl Carto map, seasonal comparisons, extremes, and **3,590** detected station-month temperature anomalies at `|Z| >= 2.0`).

---

## Architecture

The platform separates S3-compatible object storage from distributed compute and interactive SQL serving inside a `1 control-plane + 4 worker` Kubernetes Kind cluster (`noaa-platform` namespace):

![System Architecture](docs/architecture_diagram.png)

### Tech Stack

| Layer | Technology & Version | Role in Platform |
| :--- | :--- | :--- |
| **Orchestration** | Kubernetes Kind `v1.30.6` (`1 + 4` nodes) | Resource-isolated scheduling for Spark executors, K8s Jobs, and serving pods |
| **Object Storage** | MinIO (`S3A` API, hostPath on `D:\`) | Stores `raw` (`51.33 GB`), `benchmarks` (`1.19 GB`), and `warehouse` (`3.5 GB`) buckets |
| **Table Format & Catalog** | Apache Iceberg `1.6.1`, REST Catalog `1.6.0`, PostgreSQL `16` | ACID snapshots, hidden partitioning, time-travel, and Parquet min/max statistics |
| **Ingestion** | Python `3.12` (`boto3`), K8s Jobs (`ingestion/`) | Concurrent per-year S3 download, original CSV archival, and `.csv.gz` compaction |
| **Distributed Compute** | Apache Spark `3.5.3` (PySpark Native on K8s) | Silver ETL, Gold climatology & Z-score analytics, partitioning & scale benchmarks |
| **SQL Serving & BI** | Trino `464`, Apache Superset `4.0.2` | Federated SQL over Iceberg REST Catalog, `EXPLAIN ANALYZE`, Deck.gl visualization |

> For detailed architectural trade-offs (Kubernetes Jobs vs. Airflow, MinIO vs. HDFS, Iceberg REST vs. Hive Metastore), see [docs/architecture_decisions.md](docs/architecture_decisions.md).

---

## Lakehouse Data Pipeline

```text
NOAA Public AWS S3  ──►  K8s Ingestion Jobs  ──►  MinIO (Raw: 51.33 GB)
                                                        │
                                                        ▼
Superset 4.0.2 (BI) ◄──  Trino 464 (SQL)     ◄──  Spark 3.5.3 on K8s
                                                  ├── Silver (144.72M rows)
                                                  └── Gold   (5 analytical tables)
```

| Layer | Location / Tables | Volume & Scale | Key Processing |
| :--- | :--- | :--- | :--- |
| **Raw** | `s3a://raw/noaa/original/` & `csv/` | **51.33 GB** (`13,997` original CSVs + `30` `.csv.gz`) | Retains untouched source files alongside 8-column compacted staging + `isd-history.csv` |
| **Silver** | `iceberg.silver.weather_observations`, `stations` | **144.72M rows**, `1.33 GB` (`120` Parquet files) | Drops `SOD/SOM` (`12,454`) & duplicates (`3.86M`), enforces QC flags & physical bounds, joins `geohash_4` / `region` |
| **Gold** | `station_monthly_stats`, `seasonal_regional_stats`, `station_climatology_baseline`, `station_anomalies`, `extreme_events_summary` | **5 tables** (`160` to `160,655` rows) | Computes `>= 5`-year station-month climatology baselines, Z-scores (`155,788` valid, `3,590` anomalies), and extreme flags |

---

## Benchmark & Evaluation Results (50 GB / 10-Year Dataset)

All experiments and mandatory analytics queries were executed on the **2015–2024** dataset (`144.72M` curated Silver rows). Verified CSV outputs and query execution plans live under [docs/experiment_results/](docs/experiment_results/).

| Experiment / Suite | Key Measured Findings | Verified Output |
| :--- | :--- | :--- |
| **1. Storage Format Comparison** | `raw_csv`: `47.33s` (`1.38 GB`, 30 files) \| `plain_parquet`: `47.34s` (`1.19 GB`, 1,297 files) \| **`iceberg`: `7.11s`** (`1.33 GB`, 120 files, **`20.37M rows/s`**, **~6.7× faster**) | [01_storage_comparison.csv](docs/experiment_results/01_storage_comparison.csv) |
| **2. Partitioning Strategy (`2023`)** | `ym` (`12` files, `23.0s`) \| **`ym_region` (`48` files, `3.64 MB` avg, `15.4s` build, `3.23s` Trino)** \| `ym_spatial` (`430` files) \| `overpartitioned` (`7,653` files, `30.5 KB` avg, `197.1s` build, `682` Trino splits) | [02_partitioning_benchmark.csv](docs/experiment_results/02_partitioning_benchmark.csv) |
| **3. Spark Scale-Out (`1 → 2 → 4`)** | `1 exec`: `20.38s` (`7.10M/s`) → **`2 exec`: `17.52s` (`1.163×`, `8.26M/s`)** → `4 exec`: `19.43s` (`1.049×`, single-host MinIO/SSD I/O bottleneck) | [03_scale_out.csv](docs/experiment_results/03_scale_out.csv) |
| **4. Data Volume Scaling (`4 exec`)** | `5 GB` (`13.64M`): `10.90s` → `20 GB` (`55.64M`): `14.11s` → **`50 GB` (`144.72M`): `19.79s`** (`7.31M/s`; **10.6×** rows in **1.8×** runtime) | [04_data_scale.csv](docs/experiment_results/04_data_scale.csv) |
| **5. Fault Tolerance (Pod Kill)** | Live termination of `exec-1` mid-job: `baseline` `31.47s` → `fault_injected` `36.78s` (**+5.31s** recovery); **100% row (`144,716,640`) & checksum (`1070593719.6`) match** | [05_fault_tolerance.csv](docs/experiment_results/05_fault_tolerance.csv) |
| **Data Quality & Layer Verification** | `TMP` `94.33%`, `DEW` `92.99%`, `WIND` `91.22%`, `SLP` `43.94%`, `PRECIP` `23.68%` valid; **0** duplicates, orphans, bounds errors, or row mismatches | [data_quality_report.md](docs/data_quality_report.md) |
| **Trino 5 Mandatory SQL Suite** | `01_coverage`: `195.87s` \| `02_seasonal`: `98.25s` \| `03_extremes`: `75.33s` \| `04_anomalies`: `4.76s` \| `05_map`: `9.03s` (`5/5 OK`) | [trino_mandatory_queries_latency.csv](docs/experiment_results/trino_mandatory_queries_latency.csv) |

### Visual Summary

<table>
  <tr>
    <td width="50%"><img src="docs/experiment_results/charts/01_storage_comparison.png" alt="Storage Format Comparison" /></td>
    <td width="50%"><img src="docs/experiment_results/charts/02_partitioning_comparison.png" alt="Iceberg Partitioning Layouts" /></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/experiment_results/charts/03_scale_out.png" alt="Spark Scale-Out Benchmark" /></td>
    <td width="50%"><img src="docs/experiment_results/charts/04_data_scale.png" alt="Data Volume Scaling" /></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/experiment_results/charts/05_fault_tolerance.png" alt="Spark Fault Tolerance" /></td>
    <td width="50%"><img src="docs/experiment_results/charts/06_trino_queries_and_dq.png" alt="Trino Latency & Data Quality" /></td>
  </tr>
</table>

> Regenerate `docs/architecture_diagram.png` and all six PNG charts directly from the experiment CSVs using `python docs/generate_visuals.py`.

---

## Getting Started

### Prerequisites

- **Tools:** Docker Desktop, `kind`, `kubectl`, Windows PowerShell (or Git Bash for `.sh` benchmark scripts).
- **Recommended Hardware:** 8+ CPU cores, **24 GB host RAM** (allocate **16 GB RAM** to WSL2 via [k8s/kind/wslconfig.example](k8s/kind/wslconfig.example)), and **>= 120 GB free disk** (persistent volumes mount to `D:\noaa-bigdata-storage`).

### 1. Provision Kubernetes Cluster & Core Services

Deploys the `1 + 4` Kind cluster, MinIO (`raw`, `benchmarks`, `warehouse` buckets), PostgreSQL 16, Iceberg REST Catalog, and the `spark-client` pod:

```powershell
.\k8s\deploy-infra.ps1
```

### 2. Build & Run NOAA Ingestion

Ingests `isd-history.csv`, per-year compacted `.csv.gz` archives (`--max-source-gb 5` for 5 GB/year; omit for full-year ingestion), and original per-station CSVs:

```powershell
docker build -t noaa-ingestion:latest ingestion/
kind load docker-image noaa-ingestion:latest --name noaa-cluster
kubectl apply -f k8s/ingestion/job.yaml
kubectl -n noaa-platform logs -f job/noaa-ingestion-2023
```

### 3. Run Spark Silver ETL & Layer Verification

Run the Parquet baseline and Iceberg Silver pipelines (packaged with Iceberg `1.6.1` + `hadoop-aws:3.3.4`), then verify cross-layer invariants:

```bash
spark-submit spark-jobs/etl/raw_to_parquet.py --start-year 2015 --end-year 2024
spark-submit spark-jobs/etl/raw_to_iceberg.py --start-year 2015 --end-year 2024
spark-submit spark-jobs/etl/verify_layers.py
```

### 4. Build Gold Analytics & Partitioning Tables

Generate the 5 Gold analytical tables (requiring `>= 5` baseline years per station-month) and the 4 `iceberg.exp.*` partitioning experiment tables:

```powershell
.\spark-jobs\analytics\run_seasonal_anomalies.ps1
.\spark-jobs\experiments\run_partition_layouts.ps1
```

### 5. Deploy Trino & Apache Superset

Deploy Trino 464, Superset 4.0.2, import the prebuilt dashboard bundle, and optionally execute the 5 mandatory Trino benchmark queries:

```powershell
.\k8s\deploy-serving.ps1
.\serving-analytics\dashboard_exports\import_dashboard.ps1
.\serving-analytics\run_trino_benchmarks.ps1
```

| Service | Local Endpoint | Notes |
| :--- | :--- | :--- |
| **MinIO Console** | `http://localhost:19001` | Object storage UI (`raw`, `benchmarks`, `warehouse`) |
| **Iceberg REST Catalog** | `http://localhost:18181` | Iceberg metadata REST endpoint backed by PostgreSQL |
| **Trino Web UI** | `http://localhost:18080` | Distributed SQL coordinator & query monitoring |
| **Apache Superset** | `http://localhost:18088` | Interactive spatio-temporal weather & anomaly dashboard |

### 6. Run Automated System Benchmarks

> **Tip:** Before running full 50 GB Spark benchmarks on a 16 GB WSL2 host, scale `trino` and `superset` down to `0` replicas to free memory for Spark executors. Pass `--smoke` to validate any script end-to-end in seconds using lightweight synthetic/smoke datasets.

```bash
bash benchmarks/01_storage_comparison.sh
bash benchmarks/02_partitioning_benchmark.sh
bash benchmarks/03_scale_out_test.sh
bash benchmarks/04_data_scale_test.sh
bash benchmarks/05_fault_tolerance_test.sh
```

---

## Repository Structure

```text
Noaa-Weather-Bigdata-Platform/
├── benchmarks/                 # Automated Bash runners for Experiments 1–5 (supports --smoke)
├── docs/                       # Architecture ADRs, data contracts, DQ reports, benchmark CSVs & charts
├── ingestion/                  # Python 3.12 S3 downloader, .csv.gz compactor & original CSV archiver
├── k8s/                        # Kind config, RBAC, MinIO, Postgres, Iceberg REST, Spark, Trino & Superset manifests
├── serving-analytics/          # 5 mandatory Trino SQL queries, EXPLAIN ANALYZE & Superset dashboard bundle
├── spark-jobs/
│   ├── common/                 # Shared SparkSession/S3A config, DDLs, spatial Geohash helpers & parsers
│   ├── etl/                    # Raw -> Parquet/Iceberg Silver ETL & cross-layer integrity checks
│   ├── analytics/              # Gold monthly, seasonal, climatology baseline, Z-score & extreme aggregations
│   └── experiments/            # Partitioning layouts & benchmark workloads
└── tests/                      # Unit tests for NOAA parsing, QC flags & spatial/temporal transformations
```

---

## Documentation

- [docs/architecture_decisions.md](docs/architecture_decisions.md) — Architectural Decision Records (ADRs) and resource trade-offs
- [docs/INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md) — Software versions, S3A paths, Iceberg schemas, and calculation contracts
- [docs/data_cleaning_policy.md](docs/data_cleaning_policy.md) — NOAA composite field parsing, missing sentinels, QC flags, and physical bounds
- [docs/data_quality_report.md](docs/data_quality_report.md) — 10-year row reconciliation (`149.86M → 144.72M`) and per-field validity stats
- [docs/experiment_results/](docs/experiment_results/) — Raw benchmark CSVs, Trino/Spark `EXPLAIN ANALYZE` plans, and charts

---

## Contributing

Contributions are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) for the branching workflow, engineering contracts, and pre-PR validation steps.

---

## License

This project is licensed under the [MIT License](LICENSE).

---

## Authors

- **Nguyễn Hữu Chính**
- **Đỗ Hải Đăng**
- **Vũ Hoàng Tuấn**
