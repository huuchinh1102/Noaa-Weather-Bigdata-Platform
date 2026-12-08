# 📋 Kế hoạch Triển khai 7 Ngày (Speedrun) & Phân chia Công việc 3 Thành viên

> **Tài liệu hợp đồng kỹ thuật bắt buộc:** [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md) | [data_cleaning_policy.md](data_cleaning_policy.md) | [architecture_decisions.md](architecture_decisions.md)  
> **Phân công vai trò:**
> - **Chính (Infra / Storage / Benchmarks Lead):** Kubernetes (Kind 1+4), MinIO, Iceberg REST Catalog, Partitioning & 5 System Experiments.
> - **Đăng (Ingestion / Data Quality / ETL):** K8s Download Jobs, NOAA Raw Consolidation, Spark ETL (Parse, QC Flags, Broadcast Join, Data Quality Report).
> - **Tuấn (Analytics / Serving / BI):** Geohash & Macro-Region helpers, Gold Aggregation & Anomalies, Trino 5 SQL Queries, Apache Superset Dashboard.

---

## 1. Chiến lược Làm việc Song song (Zero-Blocking Parallelism)

Để hoàn thành toàn bộ đồ án trong **7 ngày**, 3 thành viên **không chờ nhau theo kiểu tuần tự**:
- **Chính** dựng cụm K8s (`kind` + MinIO + Postgres + Iceberg REST + Spark) trên máy chính (i7-13650HX, 24 GB RAM, lưu dữ liệu sang ổ `D:` còn ~162 GB trống).
- **Ngay từ Ngày 1–2**, **Đăng** và **Tuấn** đọc [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md), tải vài file CSV mẫu nhỏ (~50 MB) từ NOAA về máy cá nhân để viết và unit-test code PySpark / Trino SQL độc lập trên nhánh `feat/<ten>-<task>` của mình. Khi hạ tầng K8s của Chính lên xong là ghép vào chạy ngay trên 20–50 GB dữ liệu.

---

## 2. Lộ trình Chi tiết 7 Ngày (Ánh xạ chuẩn 12 Tuần học phần)

| Ngày | Ánh xạ Milestone (W1–W12) | Task Chính (**Chính** — `feat/chinh-*`) | Task Đăng (**Đăng** — `feat/dang-*`) | Task Tuấn (**Tuấn** — `feat/tuan-*`) |
| :---: | :---: | :--- | :--- | :--- |
| **Ngày 1** | **W1–W2** | `feat/chinh-k8s-infra`: Khóa Contract & ADR; cấu hình WSL2 (`16–18 GB` RAM) & chuyển Docker data sang ổ `D:\`; cài `kind` + `helm`; viết manifest `k8s/kind/`, `k8s/namespaces/`, `k8s/minio/`, `k8s/iceberg-catalog/`. | `feat/dang-noaa-sample-check`: Tải mẫu 2–3 trạm NOAA CSV + `isd-history.csv`; kiểm tra thực tế cấu trúc chuỗi `TMP`, `DEW`, `WND`, `SLP`, `AA1`, `REPORT_TYPE`; xác nhận logic parse theo `data_cleaning_policy.md`. | `feat/tuan-spatial-analytics-spec`: Viết helper `geohash_4` + mapping `country_code -> region` trong `spark-jobs/common/spatial_utils.py`; chốt công thức SQL & Z-score baseline trong `serving-analytics/`. |
| **Ngày 2** | **W3–W4** | `feat/chinh-k8s-infra`: Dựng cụm Kind (`1 control-plane + 4 workers`), deploy MinIO (3 bucket `raw`, `warehouse`, `benchmarks`) + Postgres + Iceberg REST; kiểm tra RBAC cho `spark-submit --master k8s://`. | `feat/dang-ingestion-pipeline`: Viết `ingestion/download_noaa.py`, `ingestion/Dockerfile` & `k8s/ingestion/job.yaml` tải `isd-history.csv` + `.tar.gz` theo năm, giải nén & gom cụm `.csv.gz` (~64–128 MB) lên MinIO `s3a://raw/`. Chạy test với **1 năm (`2023`)**. | `feat/tuan-serving-k8s`: Chuẩn bị manifest `k8s/trino/` (kết nối Iceberg REST Catalog) & `k8s/superset/` (kèm driver `trino`); viết sẵn khung `spark-jobs/common/spark_session.py` + `ddl.py` (phối hợp Chính). |
| **Ngày 3** | **W5–W6** | `feat/chinh-spark-k8s`: Hỗ trợ chạy & tinh chỉnh tài nguyên Spark Executor trên K8s (`spark/`); kéo bổ sung dữ liệu NOAA đủ các mốc `5 GB → 20 GB → 50 GB` lên MinIO `raw`. | `feat/dang-spark-etl`: Viết `spark-jobs/etl/raw_to_parquet.py` và `raw_to_iceberg.py` (đọc `raw`, lọc `SOD/SOM`, parse composite fields, kiểm tra kép sentinel+QC+bounds, Broadcast Join `isd-history.csv`, ghi `iceberg.silver.stations` & `weather_observations`). | `feat/tuan-gold-analytics`: Viết `spark-jobs/analytics/seasonal_anomalies.py` tính 5 bảng `iceberg.gold.*` (`station_monthly_stats`, `seasonal_regional_stats`, `station_climatology_baseline`, `station_anomalies`, `extreme_events_summary`). |
| **Ngày 4** | **W7–W8** | `feat/chinh-partition-layouts`: Viết `spark-jobs/experiments/partition_layouts.py` tạo 4 bảng thử nghiệm `iceberg.exp.*` (`ym`, `ym_region`, `ym_spatial`, `overpartitioned`) và chạy kiểm chứng với dữ liệu thật. | `feat/dang-dq-report`: Chạy full ETL trên tập dữ liệu lớn (20–50 GB); xuất thống kê chất lượng dữ liệu ra `docs/experiment_results/data_quality_summary.csv` & viết `docs/data_quality_report.md`. | `feat/tuan-trino-queries`: Deploy Trino lên K8s; viết và chạy kiểm chứng 5 câu SQL bắt buộc trong `serving-analytics/trino_queries/` (`01_` đến `05_`), đảm bảo quét dữ liệu lớn `silver` đúng yêu cầu đề bài. |
| **Ngày 5** | **W9** | `feat/chinh-e2e-verify`: Phối hợp kiểm thử luồng End-to-End từ Ingestion → Spark ETL → Iceberg → Trino → Superset; xử lý OOM / tuning memory K8s. | `feat/dang-e2e-verify`: Đối soát số liệu giữa tầng `raw`, `silver`, `gold` và hỗ trợ hoàn thiện dữ liệu phục vụ dashboard. | `feat/tuan-superset-dashboard`: Deploy Superset trên K8s; dựng Dashboard (độ phủ trạm, phân phối nhiệt/mưa, cực trị, bảng xếp hạng dị thường, **bản đồ Spatio-Temporal Deck.gl**); export vào `serving-analytics/dashboard_exports/`. |
| **Ngày 6** | **W10–W11** | `feat/chinh-benchmarks`: Viết & chạy tự động bộ 5 script trong `benchmarks/`:<br>• `01_storage_comparison.sh` (Raw vs Parquet vs Iceberg)<br>• `02_partitioning_benchmark.sh` (kèm `EXPLAIN ANALYZE`)<br>• `03_scale_out_test.sh` (`1 → 2 → 4` workers)<br>• `04_data_scale_test.sh` (`5 → 20 → 50 GB`)<br>• `05_fault_tolerance_test.sh` (`kubectl delete pod` giữa chừng + chụp Spark UI DAG). | `feat/dang-benchmark-support`: Hỗ trợ chạy & kiểm tra tính toàn vẹn số dòng sau khi test Fault Tolerance; tổng hợp bảng số liệu Raw vs Parquet vs Iceberg và Data Scale. | `feat/tuan-benchmark-support`: Chạy benchmark truy vấn trên 4 bảng `iceberg.exp.*` bằng Trino, trích xuất `EXPLAIN ANALYZE` (latency, files/bytes scanned) lưu vào `docs/experiment_results/`. |
| **Ngày 7** | **W12** | `feat/chinh-final-docs`: Vẽ `docs/architecture_diagram.png`; vẽ biểu đồ kết quả thí nghiệm; rà soát `README.md` (Reproducible Setup Guide); chuẩn bị kịch bản Demo trực tiếp (15–20 phút). | `feat/dang-final-docs`: Hoàn thiện phần Ingestion & Data Quality trong báo cáo kỹ thuật và slide thuyết trình. | `feat/tuan-final-docs`: Hoàn thiện phần Spatio-Temporal Analytics, Trino & ảnh chụp Superset Dashboard trong báo cáo và slide. |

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

---

## 4. Ánh xạ 12 Tuần Chính thức (Để ghi vào Báo cáo học phần)

- **W1–W2:** Chốt bài toán, khảo sát dữ liệu NOAA ISD, khóa hợp đồng kỹ thuật (`INTERFACE_CONTRACT.md`), kiến trúc K8s (`architecture_decisions.md`), kế hoạch thực nghiệm.
- **W3–W4:** Dựng cụm Kind K8s + MinIO + Iceberg REST Catalog, pipeline K8s Ingestion tự động & lưu tầng Raw bất biến.
- **W5–W7:** Chính sách làm sạch (`data_cleaning_policy.md`), Spark ETL (Parse, QC flags, Broadcast Join `isd-history.csv`), thiết kế 4 layout Partition và bảng Gold Analytics.
- **W8–W9:** Tầng Serving Trino với 5 nhóm truy vấn Spatio-Temporal bắt buộc, Superset Dashboard và kiểm thử End-to-End.
- **W10–W11:** Chạy đủ 5 thực nghiệm hệ thống (Storage, Partitioning, Scale-out `1→2→4`, Data Scale `5→20→50 GB`, Fault Tolerance `kubectl delete pod`).
- **W12:** Hoàn thiện báo cáo kỹ thuật, đóng gói hướng dẫn tái lập (`README.md`) và Demo thuyết trình 15–20 phút.
