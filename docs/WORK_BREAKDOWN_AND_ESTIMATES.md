# 📋 Kế hoạch Triển khai 8 Tuần & Phân chia Công việc 3 Thành viên

> **Tài liệu hợp đồng kỹ thuật bắt buộc:** [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md) | [data_cleaning_policy.md](data_cleaning_policy.md) | [architecture_decisions.md](architecture_decisions.md)  
> **Phân công vai trò:**
> - **Chính (Infra / Storage / Benchmarks Lead):** Kubernetes (Kind 1+4), MinIO, Iceberg REST Catalog, Partitioning & 5 System Experiments.
> - **Đăng (Ingestion / Data Quality / ETL):** K8s Download Jobs, NOAA Raw Consolidation, Spark ETL (Parse, QC Flags, Broadcast Join, Data Quality Report).
> - **Tuấn (Analytics / Serving / BI):** Geohash & Macro-Region helpers, Gold Aggregation & Anomalies, Trino 5 SQL Queries, Apache Superset Dashboard.

---

## 1. Chiến lược Làm việc Song song (Zero-Blocking Parallelism)

Để hoàn thành trọn vẹn đồ án trong **8 tuần**, 3 thành viên **không chờ nhau theo kiểu tuần tự**:
- **Chính** dựng cụm K8s (`kind` + MinIO + Postgres + Iceberg REST + Spark) trên máy chính (i7-13650HX, 24 GB RAM, lưu dữ liệu sang ổ `D:` còn ~162 GB trống).
- **Ngay từ Tuần 1–2**, **Đăng** và **Tuấn** đọc [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md), tải vài file CSV mẫu nhỏ (~50 MB) từ NOAA về máy cá nhân để viết và unit-test code PySpark / Trino SQL độc lập trên nhánh `feat/<ten>-<task>` của mình. Khi hạ tầng K8s của Chính lên xong là ghép vào chạy ngay trên 20–50 GB dữ liệu.

---

## 2. Lộ trình Chi tiết 8 Tuần (Tuần 1 – Tuần 8)

| Tuần | Task Chính (**Chính** — `feat/chinh-*`) | Task Đăng (**Đăng** — `feat/dang-*`) | Task Tuấn (**Tuấn** — `feat/tuan-*`) |
| :---: | :--- | :--- | :--- |
| **Tuần 1** | `feat/chinh-k8s-infra`: Khảo sát dữ liệu NOAA ISD & `isd-history.csv`; khóa `INTERFACE_CONTRACT.md`, `architecture_decisions.md`, `data_cleaning_policy.md`; chuẩn bị môi trường & cấu trúc repo. | `feat/dang-noaa-sample-check`: Tải mẫu 2–3 trạm NOAA CSV + `isd-history.csv`; kiểm tra thực tế cấu trúc chuỗi `TMP`, `DEW`, `WND`, `SLP`, `AA1`, `REPORT_TYPE`; xác nhận logic parse theo `data_cleaning_policy.md`. | `feat/tuan-spatial-analytics-spec`: Viết helper `geohash_4` + mapping `country_code -> region` trong `spark-jobs/common/spatial_utils.py`; chốt công thức SQL & Z-score baseline trong `serving-analytics/`. |
| **Tuần 2** | `feat/chinh-k8s-infra`: Cấu hình WSL2 (`16–18 GB` RAM) & chuyển Docker data sang ổ `D:\`; cài `kind` + `helm`; dựng cụm Kind (`1 control-plane + 4 workers`); deploy MinIO (`raw`, `warehouse`, `benchmarks`) + Postgres + Iceberg REST Catalog; cấu hình RBAC cho `spark-submit --master k8s://`. | `feat/dang-ingestion-prep`: Chuẩn bị khung script `ingestion/download_noaa.py`, `ingestion/Dockerfile` và test logic tải + gom cụm `.csv.gz` cục bộ với dữ liệu mẫu. | `feat/tuan-serving-k8s`: Chuẩn bị manifest `k8s/trino/` (kết nối Iceberg REST Catalog) & `k8s/superset/` (kèm driver `trino`); viết sẵn khung `spark-jobs/common/spark_session.py` + `ddl.py` (phối hợp Chính). |
| **Tuần 3** | `feat/chinh-spark-k8s`: Cấu hình & tinh chỉnh tài nguyên Spark Executor trên K8s (`k8s/spark/`); hỗ trợ mở rộng lưu trữ MinIO cho các mốc `5 GB → 20 GB → 50 GB`. | `feat/dang-ingestion-pipeline`: Hoàn thiện & chạy K8s Ingestion Job (`k8s/ingestion/job.yaml`) tải `isd-history.csv` + `.tar.gz` theo năm, giải nén & gom cụm `.csv.gz` (~64–128 MB) lên MinIO `s3a://raw/`; test trước 1 năm (`2023`) rồi kéo đủ dữ liệu `5 GB → 20 GB → 50 GB`. | `feat/tuan-analytics-draft`: Viết & unit-test trước logic tính toán mùa, baseline và anomalies trên dữ liệu mẫu theo đúng schema `INTERFACE_CONTRACT.md`. |
| **Tuần 4** | `feat/chinh-etl-tuning`: Phối hợp kiểm tra hiệu năng đọc/ghi S3A từ Spark lên MinIO và tinh chỉnh bộ nhớ Executor tránh OOM khi ETL tập dữ liệu lớn. | `feat/dang-spark-etl`: Viết & chạy `spark-jobs/etl/raw_to_parquet.py` và `raw_to_iceberg.py` (lọc `SOD/SOM`, parse composite fields, kiểm tra kép sentinel/QC/bounds, Broadcast Join `isd-history.csv`) tạo `iceberg.silver.*`; xuất **Data Quality Report** (`docs/experiment_results/data_quality_summary.csv` & `docs/data_quality_report.md`). | `feat/tuan-gold-prep`: Đối chiếu đầu ra `iceberg.silver.*` và chuẩn bị script tạo 5 bảng `iceberg.gold.*`. |
| **Tuần 5** | `feat/chinh-partition-layouts`: Viết & chạy `spark-jobs/experiments/partition_layouts.py` tạo 4 bảng thử nghiệm `iceberg.exp.*` (`ym`, `ym_region`, `ym_spatial`, `overpartitioned`) trên cụm K8s. | `feat/dang-silver-verify`: Rà soát số lượng bản ghi, tỷ lệ dữ liệu sạch và đối soát tính nhất quán giữa tầng `raw`, `parquet` và `iceberg.silver.*`. | `feat/tuan-gold-analytics`: Viết & chạy `spark-jobs/analytics/seasonal_anomalies.py` tạo đủ 5 bảng `iceberg.gold.*` (`station_monthly_stats`, `seasonal_regional_stats`, `station_climatology_baseline`, `station_anomalies`, `extreme_events_summary`). |
| **Tuần 6** | `feat/chinh-e2e-verify`: Phối hợp kiểm thử luồng End-to-End từ Ingestion → Spark ETL → Iceberg → Trino → Superset; tối ưu Memory/Worker của Trino & Spark trên K8s. | `feat/dang-e2e-verify`: Đối soát số liệu giữa tầng `raw`, `silver`, `gold` và hỗ trợ hoàn thiện dữ liệu phục vụ dashboard. | `feat/tuan-serving-dashboard`: Triển khai Trino & Superset trên K8s; hoàn thiện 5 truy vấn SQL bắt buộc trong `serving-analytics/trino_queries/` (`01_`–`05_`); dựng Dashboard Superset (kèm bản đồ Spatio-Temporal Deck.gl) và export vào `serving-analytics/dashboard_exports/`. |
| **Tuần 7** | `feat/chinh-benchmarks`: Viết & chạy đủ 5 kịch bản trong `benchmarks/`:<br>• `01_storage_comparison.sh` (Raw vs Parquet vs Iceberg)<br>• `02_partitioning_benchmark.sh` (kèm Trino `EXPLAIN ANALYZE`)<br>• `03_scale_out_test.sh` (`1 → 2 → 4` workers)<br>• `04_data_scale_test.sh` (`5 → 20 → 50 GB`)<br>• `05_fault_tolerance_test.sh` (`kubectl delete pod` 1 Spark executor + chụp Spark UI DAG & kiểm tra toàn vẹn dữ liệu). | `feat/dang-benchmark-support`: Hỗ trợ chạy thực nghiệm Data Scale & Fault Tolerance, kiểm tra tính toàn vẹn số dòng sau khi kill pod, tổng hợp số liệu Raw vs Parquet vs Iceberg. | `feat/tuan-benchmark-support`: Chạy benchmark truy vấn trên 4 bảng `iceberg.exp.*` bằng Trino, trích xuất `EXPLAIN ANALYZE` (latency, files/bytes scanned) lưu vào `docs/experiment_results/`. |
| **Tuần 8** | `feat/chinh-final-docs`: Vẽ `docs/architecture_diagram.png`; tổng hợp biểu đồ thực nghiệm vào `docs/experiment_results/`; rà soát `README.md` (Reproducible Setup Guide); chuẩn bị kịch bản Demo trực tiếp (15–20 phút). | `feat/dang-final-docs`: Hoàn thiện phần Ingestion & Data Quality trong báo cáo kỹ thuật và slide thuyết trình. | `feat/tuan-final-docs`: Hoàn thiện phần Spatio-Temporal Analytics, Trino & ảnh chụp Superset Dashboard trong báo cáo và slide. |

---

## 3. Danh mục Đầu ra Bắt buộc (Deliverables Checklist theo Đề bài PDF)

| Hạng mục theo PDF (Trang 2, 13, 14) | File / Thư mục tương ứng trong Repo | Phụ trách chính |
| :--- | :--- | :---: |
| Deployment configuration (K8s) | `k8s/kind/`, `k8s/namespaces/`, `k8s/minio/`, `k8s/iceberg-catalog/`, `k8s/ingestion/`, `k8s/spark/`, `k8s/trino/`, `k8s/superset/` | **Chính** |
| Architecture diagram & justification | `docs/architecture_diagram.png`, `docs/architecture_decisions.md`, `docs/INTERFACE_CONTRACT.md` | **Chính** |
| Automated ingestion & raw preservation | `ingestion/download_noaa.py`, `ingestion/Dockerfile`, `k8s/ingestion/job.yaml` | **Đăng** |
| Documented cleaning policy & NOAA QC report | `docs/data_cleaning_policy.md`, `docs/data_quality_report.md`, `docs/experiment_results/data_quality_summary.csv` | **Đăng** |
| Spark ETL & Curated Iceberg/Parquet storage | `spark-jobs/common/`, `spark-jobs/etl/raw_to_parquet.py`, `spark-jobs/etl/raw_to_iceberg.py` | **Đăng** |
| Partitioning comparison & Spark jobs | `spark-jobs/experiments/partition_layouts.py` | **Chính** |
| Spatio-temporal analytics & Trino SQL | `spark-jobs/analytics/seasonal_anomalies.py`, `serving-analytics/trino_queries/01..05_*.sql` | **Tuấn** |
| Interactive Dashboard & Spatio-temporal map | `serving-analytics/dashboard_exports/` | **Tuấn** |
| 5 System Experiments & logs (`EXPLAIN ANALYZE`, Spark UI) | `benchmarks/01..05_*.sh`, `docs/experiment_results/` | **Chính** (cả nhóm hỗ trợ) |
| Reproducible setup guide, Report & 15–20 min Demo | `README.md`, báo cáo cuối kỳ & slide | **Cả nhóm** |
