# 🌍 Global Weather and Extreme-Event Data Platform (Project 6)

> **Học phần:** Big Data Storage and Processing — SoICT, HUST  
> **Chủ đề:** Project 6 — Global Weather and Extreme-Event Data Platform  
> **Quy mô nhóm:** 3 sinh viên | **Kế hoạch triển khai:** [Kế hoạch Triển khai 8 Tuần & Phân chia Công việc](docs/WORK_BREAKDOWN_AND_ESTIMATES.md)  
> **Hợp đồng kỹ thuật (Single Source of Truth):** [INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md)

---

## 1. Giới thiệu & Bài toán (Business Question)
Các quan trắc khí tượng toàn cầu tạo ra tập dữ liệu không gian - thời gian (spatio-temporal) khổng lồ với nhiều giá trị khuyết (missing values), cờ kiểm soát chất lượng (quality flags), tần suất lấy mẫu không đồng đều và siêu dữ liệu trạm đo (station metadata).

**Câu hỏi cốt lõi:** *Làm thế nào để một nền tảng phân tán có khả năng mở rộng (scalable distributed platform) xử lý hiệu quả dữ liệu quan trắc thời tiết toàn cầu trong thời gian dài và phát hiện chính xác các dị thường (anomalies) cũng như hiện tượng thời tiết cực đoan theo không gian và thời gian?*

- **Nguồn dữ liệu chính:** [NOAA Integrated Surface Database (ISD) - Global Hourly](https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database) kết hợp với bảng `Station Metadata` (`isd-history.csv`).
- **Quy mô dữ liệu mục tiêu:** **20 GB – 50+ GB** (chạy thực nghiệm mở rộng dữ liệu qua 3 mốc `5 GB → 20 GB → 50 GB` trong giai đoạn 2005–2024).

---

## 2. Kiến trúc Hệ thống (Reference Architecture)

Hệ thống được triển khai hoàn toàn trên **Kubernetes (Kind `1 control-plane + 4 workers`)**, đồng thời đóng gói chuẩn YAML/Helm để sẵn sàng chạy trên mọi cụm Cloud/k3s:

![System Architecture](docs/architecture_diagram.png)

```text
[NOAA ISD Bulk Archives (.tar.gz) + isd-history.csv]
                      │
                      ▼
       [Kubernetes Ingestion Jobs (Python)]         <── Tải theo năm & gom cụm .csv.gz
                      │
                      ▼
    [MinIO Object Storage (raw / benchmarks)]       <── Lưu trữ bất biến (Immutable Raw Archives)
                      │
                      ▼
     [Apache Spark 3.5 (Native on Kubernetes)]      <── ETL, Parse chuỗi NOAA, QC Flags, Broadcast Join
                      │
                      ▼
 [Apache Iceberg + REST Catalog (Postgres + MinIO)] <── Bảng Silver / Gold / Exp, Partitioning Không gian - Thời gian
                      │
                      ▼
            [Trino 464 (Distributed SQL)]           <── Tầng Serving, 5 nhóm truy vấn lớn & EXPLAIN ANALYZE
                      │
                      ▼
           [Apache Superset 4.0.2 (BI)]             <── Dashboard & Bản đồ Spatio-Temporal (Deck.gl)
```

> Xem giải trình chi tiết các lựa chọn công nghệ (vì sao dùng K8s Jobs thay Airflow, Iceberg REST Catalog thay Hive Metastore, Spark Native on K8s...) tại [docs/architecture_decisions.md](docs/architecture_decisions.md).

---

## 3. Yêu cầu Hạ tầng & Lưu ý Môi trường Local

- **Cấu hình khuyến nghị:** CPU ≥ 8 cores, **RAM 24 GB** (cấp **16–18 GB RAM** trong `.wslconfig` cho WSL2/Docker Desktop), ổ đĩa trống **≥ 120 GB** cho dữ liệu NOAA + Parquet + Iceberg + các bảng thí nghiệm Partition.
- **Lưu ý ổ đĩa trên Windows:** Nếu ổ `C:` còn ít dung lượng trống, **bắt buộc chuyển vị trí lưu Disk Image của Docker Desktop và hostPath volume của Kind/MinIO sang ổ đĩa trống lớn (ví dụ `D:\docker-data` và `D:\noaa-bigdata-storage`)** trước khi tải dữ liệu 20–50 GB.
- **Tối ưu RAM khi benchmark:** Khi chạy các bài test nặng của Spark (`Scale-out 1→2→4` và `Data Scale 5→20→50 GB`), tạm scale `trino` và `superset` về `0` replica để dồn trọn RAM cho Spark Executors.

---

## 4. Phân công Vai trò & Trách nhiệm (Team Roles)

| Thành viên | Họ và Tên | Email | Vai trò chính (Role) | Trọng trách cốt lõi |
| :--- | :--- | :--- | :--- | :--- |
| **Chính** | **Nguyễn Hữu Chính** | *chinhnguyenhuu1102@gmail.com* | **Platform, K8s & Storage Architect** | Cụm K8s Kind (`1+4`), MinIO, Spark on K8s, Iceberg REST Catalog; Partitioning layouts; Chủ trì 5 kịch bản Benchmarks (Storage, Partitioning, Scale-out, Data Scale, Fault Tolerance). |
| **Đăng** | **Đỗ Hải Đăng** | *dononutvem@gmail.com* | **Data Ingestion & Spark ETL Engineer** | K8s Ingestion Jobs (`download_noaa.py`); Chính sách làm sạch & cờ chất lượng NOAA; Spark ETL (`Raw → Parquet/Iceberg`), Broadcast Join `isd-history.csv`, xuất Data Quality Report. |
| **Tuấn** | **Vũ Hoàng Tuấn** | *tin03092006@gmail.com* | **Analytics, Serving & BI Engineer** | Triển khai Trino & Superset trên K8s; Helper Geohash & Macro-Region; Spark Gold Aggregation & Anomalies; 5 nhóm truy vấn Spatio-Temporal SQL; Dashboard & `EXPLAIN ANALYZE`. |

---

## 5. Cấu trúc Thư mục (Repository Structure)

```text
Noaa-Weather-Bigdata-Platform/
├── README.md                                 # Tổng quan kiến trúc, hướng dẫn chạy (Reproducible Setup Guide)
├── docs/                                     # Tài liệu kỹ thuật & báo cáo (Deliverables bắt buộc)
│   ├── INTERFACE_CONTRACT.md                 # Hợp đồng kỹ thuật: Versions, Endpoints, S3 Paths, Schemas
│   ├── architecture_decisions.md             # ADR giải trình lựa chọn kiến trúc & đánh đổi
│   ├── data_cleaning_policy.md               # Chính sách parse NOAA composite fields, QC flags & sanity bounds
│   ├── WORK_BREAKDOWN_AND_ESTIMATES.md       # Kế hoạch triển khai 8 tuần cho 3 thành viên
│   ├── data_quality_report.md                # Báo cáo thống kê chất lượng dữ liệu đầu ra (Đăng)
│   ├── architecture_diagram.png              # Sơ đồ kiến trúc hệ thống (Chính)
│   ├── generate_visuals.py                   # Script sinh sơ đồ kiến trúc & 6 biểu đồ PNG từ CSV thực nghiệm
│   └── experiment_results/                   # Log, bảng CSV số liệu, EXPLAIN ANALYZE & biểu đồ benchmark (`charts/`)
├── k8s/                                      # Manifest Kubernetes triển khai trong namespace `noaa-platform`
│   ├── kind/                                 # Cấu hình cụm Kind 1 control-plane + 4 workers
│   ├── namespaces/                           # Namespace `noaa-platform` & RBAC cho Spark Driver
│   ├── minio/                                # Object Storage & job tạo bucket `raw`, `warehouse`, `benchmarks`
│   ├── iceberg-catalog/                      # Postgres 16 + Iceberg REST Catalog 1.6.0
│   ├── ingestion/                            # K8s Jobs / CronJobs tải dữ liệu NOAA
│   ├── spark/                                # Cấu hình chung & spark-submit template trên K8s
│   ├── trino/                                # Distributed SQL Serving engine (Tuấn phối hợp Chính)
│   └── superset/                             # Dashboard BI (Tuấn phối hợp Chính)
├── ingestion/                                # Module tải dữ liệu tự động (Đăng)
│   ├── Dockerfile
│   ├── download_noaa.py                      # Tải `isd-history.csv` + CSV trạm & gom cụm `.csv.gz` lên MinIO
│   └── archive_raw_originals.py              # Lưu nguyên bản 13.997 file CSV gốc (~50 GB) vào `raw/noaa/original/`
├── spark-jobs/                               # Code xử lý phân tán PySpark 3.5
│   ├── common/                               # SparkSession + Iceberg/S3A config, DDL, Geohash & Region mapping
│   ├── etl/                                  # (Đăng) Raw -> Parquet & Raw -> Iceberg Silver + DQ stats
│   │   ├── raw_to_parquet.py
│   │   └── raw_to_iceberg.py
│   ├── analytics/                            # (Tuấn) Tính toán Gold tables: Seasonal stats, Baseline, Anomalies, Extremes
│   │   └── seasonal_anomalies.py
│   └── experiments/                          # (Chính) Tạo 4 bảng Iceberg cho benchmark Partitioning
│       └── partition_layouts.py
├── serving-analytics/                        # Tầng truy vấn và hiển thị (Tuấn)
│   ├── trino_queries/                        # 5 câu SQL bắt buộc (quét `silver` & kết hợp `gold`)
│   │   ├── 01_station_coverage.sql
│   │   ├── 02_seasonal_regional_stats.sql
│   │   ├── 03_extreme_events.sql
│   │   ├── 04_station_anomalies.sql
│   │   └── 05_spatio_temporal_map.sql
│   └── dashboard_exports/                    # File export chart/dashboard của Superset
└── benchmarks/                               # 5 kịch bản thực nghiệm hệ thống tự động (Chính chủ trì)
    ├── 01_storage_comparison.sh              # So sánh Raw vs Parquet vs Iceberg (size, ETL time, scan latency)
    ├── 02_partitioning_benchmark.sh          # So sánh 4 layout Partition + lưu Trino EXPLAIN ANALYZE
    ├── 03_scale_out_test.sh                  # Chạy job tổng hợp trên 1 -> 2 -> 4 Spark executors
    ├── 04_data_scale_test.sh                 # Chạy thực nghiệm tăng dần quy mô dữ liệu 5 GB -> 20 GB -> 50 GB
    └── 05_fault_tolerance_test.sh            # Kill 1 Spark executor pod giữa chừng & kiểm chứng phục hồi
```

---

## 6. Quy trình Làm việc Nhóm trên Git & Prompt AI Song song

1. **Không push trực tiếp lên nhánh `main`** (trừ bước khởi tạo/cập nhật hợp đồng chung).
2. Mỗi thành viên tạo nhánh riêng theo cú pháp:
   - `feat/chinh-<ten-task>` (Ví dụ: `feat/chinh-k8s-infra`)
   - `feat/dang-<ten-task>` (Ví dụ: `feat/dang-spark-etl`)
   - `feat/tuan-<ten-task>` (Ví dụ: `feat/tuan-trino-queries`)
3. **Quy tắc dùng AI hỗ trợ code (Bắt buộc):**
   - Trước khi yêu cầu AI viết bất kỳ file code hoặc YAML nào, luôn đính kèm hoặc trỏ AI đọc [docs/INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md) (và [docs/data_cleaning_policy.md](docs/data_cleaning_policy.md) nếu viết ETL).
   - Xem sẵn mẫu Prompt Header cho Đăng và Tuấn ở **Mục 6** trong [INTERFACE_CONTRACT.md](docs/INTERFACE_CONTRACT.md).
4. Sau khi hoàn thành task và kiểm thử ổn, tạo **Pull Request (PR)** vào `main` và tag ít nhất 1 thành viên khác review trước khi merge.

---

## 7. Danh mục Phân tích, Thực nghiệm & Lộ trình 8 Tuần

### 7.1. Mandatory Analytics (5 bài toán phân tích)
1. Độ phủ trạm quan trắc theo thời gian; phân phối nhiệt độ và lượng mưa.
2. Thống kê theo mùa (`DJF/MAM/JJA/SON`) và so sánh giữa các khu vực địa lý (`region`).
3. Thống kê tần suất các hiện tượng nhiệt độ cực đoan, gió mạnh và mưa lớn (dựa trên dữ liệu đạt chuẩn cờ chất lượng).
4. Phát hiện dị thường tại cấp độ trạm đo (`Station-level anomalies` bằng Z-score) so với đường cơ sở lịch sử theo mùa/tháng.
5. Truy vấn và trực quan hóa kết hợp cả 2 chiều Không gian và Thời gian (Spatio-temporal visualization).

### 7.2. System Experiments (5 kịch bản thực nghiệm)
1. **Storage Format:** So sánh `Raw` vs `Parquet` vs `Iceberg` (Dung lượng, thời gian ETL, Scan throughput, Query latency).
2. **Partitioning:** So sánh `year/month` vs `year/month/region` vs `year/month/geohash_prefix` vs `over-partitioned`; phân tích `EXPLAIN ANALYZE`, số file/bytes quét và hiện tượng **Over-partitioning**.
3. **Scale-out:** Chạy tác vụ tổng hợp thời gian lớn trên `1 → 2 → 4` Spark executors (Đo Runtime, Throughput, Speedup, CPU/RAM).
4. **Data Scale:** Lặp lại thực nghiệm với quy mô dữ liệu tăng dần (`5 GB → 20 GB → 50 GB`).
5. **Fault Tolerance:** Chủ động xóa (`kubectl delete pod`) 1 Spark executor khi đang chạy job nặng; thu thập Spark UI DAG stages retry, thời gian phục hồi và xác minh tính nhất quán dữ liệu Iceberg.

### 7.3. Milestones (Lộ trình 8 Tuần)
- [x] **Tuần 1:** Chốt đề tài, khảo sát NOAA ISD & `isd-history.csv`, khóa `INTERFACE_CONTRACT.md`, `architecture_decisions.md`, `data_cleaning_policy.md` & chuẩn bị repo.
- [x] **Tuần 2:** Cấu hình WSL2 + ổ đĩa lưu trữ, dựng cụm Kind K8s (`1+4`), MinIO, Postgres + Iceberg REST Catalog & RBAC cho Spark on K8s.
- [x] **Tuần 3:** Xây dựng & chạy K8s Ingestion Jobs tải `isd-history.csv`, `.csv.gz` 8 cột và nguyên bản 13.997 file CSV gốc (~50 GB, 10 năm `2015–2024`) lên MinIO `s3a://raw/`.
- [x] **Tuần 4:** Chạy Spark ETL (`raw_to_parquet.py`, `raw_to_iceberg.py`) tạo `iceberg.silver.*` (**144.716.640 dòng sạch**) và xuất Data Quality Report.
- [x] **Tuần 5:** Tạo 4 bảng thử nghiệm Partitioning (`iceberg.exp.*`) và chạy Spark Analytics tạo 5 bảng `iceberg.gold.*` (với baseline 5 năm & 155.788 Z-score).
- [x] **Tuần 6:** Triển khai Trino & Superset trên K8s, hoàn thiện 5 truy vấn SQL bắt buộc, dựng Dashboard Spatio-Temporal (Carto Deck.gl) & kiểm thử End-to-End.
- [x] **Tuần 7:** Chạy đủ 5 kịch bản Benchmarks (Storage, Partitioning + `EXPLAIN ANALYZE`, Scale-out `1→2→4`, Data Scale `5→20→50 GB`, Fault Tolerance `kubectl delete pod`).
- [ ] **Tuần 8:** Hoàn thiện báo cáo kỹ thuật, slide & tập duyệt Demo 15 phút (đã hoàn tất sơ đồ kiến trúc `docs/architecture_diagram.png` và 6 biểu đồ thực nghiệm PNG).

---

## 8. Chạy pipeline Ingestion & Silver ETL (Đăng)

### 8.1. Ingestion NOAA

Build image và nạp vào Kind, sau đó chạy Job mẫu năm 2023:

```bash
docker build -t noaa-ingestion:latest ingestion/
kind load docker-image noaa-ingestion:latest --name noaa-cluster
kubectl apply -f k8s/ingestion/job.yaml
kubectl -n noaa-platform logs -f job/noaa-ingestion-2023
```

Job đọc trực tiếp các CSV trạm từ bucket NOAA NODD công khai, lưu manifest bất
biến (object key, ETag, kích thước) tại `s3a://raw/noaa/archives/`, chuẩn hóa các
header khác nhau về schema ETL và gom thành object `.csv.gz` mục tiêu 96 MB tại
`s3a://raw/noaa/csv/year=<YYYY>/`. Marker `_SUCCESS` chỉ được ghi sau khi mọi
part đã upload thành công. Manifest mẫu giới hạn nguồn ở 5 GB bằng
`--max-source-gb 5`; bỏ tham số này để ingest toàn bộ năm. Chạy lại năm đã hoàn
tất sẽ tự bỏ qua, còn `--force` tạo lại các part.

### 8.2. Spark ETL

Image Spark phải có ba package tương thích với stack đã khóa:

```text
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1
org.apache.iceberg:iceberg-aws-bundle:1.6.1
org.apache.hadoop:hadoop-aws:3.3.4
```

Chạy lần lượt hai job (các biến AWS lấy từ `minio-secret` khi chạy trên K8s):

```bash
spark-submit spark-jobs/etl/raw_to_parquet.py --start-year 2005 --end-year 2024
spark-submit spark-jobs/etl/raw_to_iceberg.py --start-year 2005 --end-year 2024
```

Job Parquet ghi theo `obs_year/obs_month` vào
`s3a://benchmarks/parquet/weather_observations/`. Job Iceberg tạo đúng hai bảng
`iceberg.silver.stations` và `iceberg.silver.weather_observations`, đồng thời
ghi `docs/experiment_results/data_quality_summary.csv` và
`docs/data_quality_report.md`. Khi chạy driver trong pod, mount thư mục `docs/`
vào persistent volume hoặc truyền `--dq-csv`/`--dq-markdown` tới đường dẫn đã
mount để giữ hai artifact sau khi pod kết thúc.

---

## 9. Kết quả Thực nghiệm 50 GB (2015–2024)

> Tái tạo toàn bộ sơ đồ & biểu đồ từ các file CSV thực nghiệm bằng lệnh:
> ```bash
> python docs/generate_visuals.py
> ```

### 9.1. Quy mô dữ liệu & Kiểm chứng các tầng
| Hạng mục | Số liệu thực tế đo được | Tài liệu chi tiết |
| :--- | :--- | :--- |
| **Nguồn gốc nguyên bản (`raw/noaa/original/`)** | **49,97 GB** (**13.997 file CSV**, 10 năm `2015–2024`) | `ingestion/archive_raw_originals.py` |
| **MinIO Bucket `raw` / Tổng MinIO** | **51,33 GB** (`raw`) / **55,92 GB** (tổng 3 buckets) | MinIO `s3://raw/` & `s3://warehouse/` |
| **Raw rows → Silver sạch** | **149.859.174** → **144.716.640 dòng** (`0` chênh lệch, `0` trùng, `0` mồ côi) | [data_quality_report.md](docs/data_quality_report.md), [layer_verification_summary.csv](docs/experiment_results/layer_verification_summary.csv) |
| **Gold `station_anomalies` (baseline ≥ 5 năm)** | **156.397 dòng** (**155.788 Z-score khác NULL**, **3.590 bất thường `\|Z\| ≥ 2.0`**) | [gold_analytics_summary.csv](docs/experiment_results/gold_analytics_summary.csv) |

### 9.2. Tổng hợp 5 System Benchmarks & Trino SQL
| Thực nghiệm | Kết quả chính (dữ liệu 10 năm / 50 GB nguồn) | CSV / Biểu đồ |
| :--- | :--- | :--- |
| **Exp 1 — Storage Format** | `raw_csv`: 47,33s (1.383 MB) \| `plain_parquet`: 47,34s (1.297 files) \| **`iceberg`: 7,11s** (120 files, **20,37M rows/s**, nhanh gấp **~6,7×**) | [01_storage_comparison.csv](docs/experiment_results/01_storage_comparison.csv) |
| **Exp 2 — Partitioning (2023)** | `ym`: 12 files (23,0s) \| `ym_region`: 48 files (15,4s) \| `ym_spatial`: 430 files \| **`overpartitioned`: 7.653 files** (30,5 KB/file, build 197,1s) | [partition_layout_stats.csv](docs/experiment_results/partition_layout_stats.csv), [trino_partition_explain_summary.csv](docs/experiment_results/trino_partition_explain_summary.csv) |
| **Exp 3 — Scale-Out (`1→2→4`)** | 1 exec: 20,38s \| 2 exec: **17,52s (`1,163×`)** \| 4 exec: 19,43s (`1,049×` — chạm nghẽn I/O đọc chung 1 MinIO trên 1 máy) | [03_scale_out.csv](docs/experiment_results/03_scale_out.csv) |
| **Exp 4 — Data Scale (`5→20→50 GB`)** | `5 GB` (13,64M): 10,90s → `20 GB` (55,64M): 14,11s → **`50 GB` (144,72M): 19,79s** (`10,6×` dữ liệu chỉ tăng `1,8×` thời gian) | [04_data_scale.csv](docs/experiment_results/04_data_scale.csv) |
| **Exp 5 — Fault Tolerance** | Kill pod `exec-1` giữa chừng: `baseline` 31,47s → `fault_injected` 36,78s (+5,31s phục hồi); khớp **144.716.640 dòng** & checksum **`1070593719.6`** | [05_fault_tolerance.csv](docs/experiment_results/05_fault_tolerance.csv) |
| **Trino 5 Mandatory SQL (144,7M dòng)** | `01_coverage`: 195,87s \| `02_seasonal`: 98,25s \| `03_extremes`: 75,33s \| `04_anomalies`: 4,76s \| `05_map`: 9,03s (5/5 `OK`) | [trino_mandatory_queries_latency.csv](docs/experiment_results/trino_mandatory_queries_latency.csv) |

![Experiment 1 - Storage Comparison](docs/experiment_results/charts/01_storage_comparison.png)
![Experiment 2 - Partitioning Layouts](docs/experiment_results/charts/02_partitioning_comparison.png)
![Experiment 3 - Spark Scale-Out](docs/experiment_results/charts/03_scale_out.png)
![Experiment 4 - Data Scale](docs/experiment_results/charts/04_data_scale.png)
![Experiment 5 - Fault Tolerance](docs/experiment_results/charts/05_fault_tolerance.png)
![Trino SQL & Data Quality](docs/experiment_results/charts/06_trino_queries_and_dq.png)
