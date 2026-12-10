# 📐 Interface Contract & Technical Specifications (Single Source of Truth)

> **Mục đích:** Tài liệu này khóa cứng toàn bộ phiên bản công nghệ, Kubernetes namespace, service endpoints, đường dẫn S3/MinIO, schema các bảng Iceberg (Silver / Gold / Experiments) và quy tắc viết truy vấn/prompt AI.  
> **Quy tắc bắt buộc:** Cả 3 thành viên (**Chính**, **Đăng**, **Tuấn**) và các trợ lý AI khi sinh code phải tuân thủ **100% đúng tên bảng, tên cột, kiểu dữ liệu và endpoint** trong file này để ghép nối End-to-End không xung đột.

---

## 1. Pinned Stack Versions (Phiên bản công nghệ cố định)

| Thành phần | Image / Phiên bản khóa cứng | Ghi chú triển khai |
| :--- | :--- | :--- |
| **Kubernetes** | `Kind v1.30+` (`kindest/node:v1.30.6`) | Cụm `1 control-plane + 4 workers`. Lưu trữ volume đặt trên ổ đĩa trống lớn (`D:\`). |
| **Object Storage** | `pgsty/minio:latest` | S3-compatible storage (dùng kèm `pgsty/mc:latest`; mirror tương thích 100% do Docker Hub đã gỡ repo `minio/minio` chính thức). |
| **Catalog Backend DB** | `postgres:16-alpine` | Lưu trữ metadata cho Iceberg REST Catalog. |
| **Iceberg REST Catalog** | `tabulario/iceberg-rest:1.6.0` | Kết nối với `iceberg-spark-runtime-3.5_2.12:1.6.1`. |
| **Distributed Processing** | `apache/spark:3.5.3-python3` | Native Spark on Kubernetes (`spark-submit --master k8s://...`). |
| **Distributed SQL Serving** | `trinodb/trino:464` | Dùng native Iceberg connector (`iceberg.catalog.type=rest`). |
| **BI & Visualization** | `apache/superset:4.0.2` | Cài kèm driver `trino` SQLAlchemy (`trino://...`). |

---

## 2. Kubernetes Namespace & In-Cluster Service Endpoints

Toàn bộ các thành phần trong nền tảng chạy trong **1 namespace duy nhất**: `noaa-platform`.

| Dịch vụ | Service Endpoint (Internal K8s DNS) | Port | Thông tin cấu hình & Secret |
| :--- | :--- | :---: | :--- |
| **MinIO S3 API** | `http://minio.noaa-platform.svc.cluster.local:9000` | `9000` | Secret: `minio-secret` (Dev defaults: `MINIO_ROOT_USER=minioadmin`, `MINIO_ROOT_PASSWORD=minioadmin123`), Region: `us-east-1`, `fs.s3a.path.style.access=true`. |
| **MinIO Console** | `http://minio.noaa-platform.svc.cluster.local:9001` | `9001` | Port-forward `9001:9001` để kiểm tra bucket/object trực quan. |
| **Postgres Catalog DB** | `postgres-catalog.noaa-platform.svc.cluster.local:5432` | `5432` | Database: `iceberg_catalog`, Secret: `postgres-catalog-secret`. |
| **Iceberg REST Catalog** | `http://iceberg-rest.noaa-platform.svc.cluster.local:8181` | `8181` | Catalog name: `iceberg`, Warehouse: `s3://warehouse/`. |
| **Trino Coordinator** | `http://trino.noaa-platform.svc.cluster.local:8080` | `8080` | Catalog: `iceberg` (truy vấn qua `iceberg.<schema>.<table>`). |
| **Apache Superset** | `http://superset.noaa-platform.svc.cluster.local:8088` | `8088` | SQLAlchemy URI: `trino://superset@trino.noaa-platform.svc.cluster.local:8080/iceberg`. |

---

## 3. MinIO Bucket & S3 Path Contract

Ba bucket bắt buộc phải được tạo sẵn trong MinIO: `raw`, `warehouse`, `benchmarks`.

| Đường dẫn S3 / S3A | Mục đích sử dụng | Quy ước định dạng & Ghi chú |
| :--- | :--- | :--- |
| `s3a://raw/noaa/metadata/isd-history.csv` | Siêu dữ liệu trạm đo NOAA toàn cầu | Tải từ `https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv`. |
| `s3a://raw/noaa/archives/year=<YYYY>.tar.gz` | Lưu trữ bất biến (Immutable Raw Archive) | Tải từ `https://www.ncei.noaa.gov/data/global-hourly/archive/csv/<YYYY>.tar.gz`. |
| `s3a://raw/noaa/csv/year=<YYYY>/` | Dữ liệu Raw CSV đã giải nén & gom cụm | Gom thành các file `.csv.gz` dung lượng ~64–128 MB/file để Spark đọc trực tiếp khi chạy Experiment 1 (Raw vs Parquet vs Iceberg) mà không bị nghẽn small-files hoặc overhead giải nén `.tar.gz`. |
| `s3a://benchmarks/parquet/weather_observations/` | Bảng Plain Parquet (không có Iceberg metadata) | Lưu song song khi chạy ETL để phục vụ **Experiment 1 (Storage Format)**. Partition theo `obs_year/obs_month`. |
| `s3a://warehouse/` | Kho lưu trữ được quản lý bởi Iceberg REST Catalog | Chứa toàn bộ các namespace `silver`, `gold`, `exp` của catalog `iceberg`. |

### Quy ước quy mô dữ liệu cho phát triển và thực nghiệm
- **Dev Sample:** 1 năm (`year=2023`, ~2–3 GB nén / ~15–20 GB CSV giải nén) để cả nhóm test End-to-End nhanh.
- **Data Scale Benchmark (Experiment 4):** Lần lượt chạy trên 3 mốc dung lượng dữ liệu mở rộng **`5 GB → 20 GB → 50 GB`** (ví dụ: 2 năm → 8 năm → 20 năm trong giai đoạn `2005–2024`, tùy theo dung lượng CSV thực tế sau khi giải nén).

---

## 4. Locked Table Schemas (Iceberg Catalog: `iceberg`)

### 4.1. Tầng Silver (`iceberg.silver`)

#### Bảng 1: `iceberg.silver.stations`
Bảng danh mục trạm đo chuẩn hóa từ `isd-history.csv` (dùng Broadcast Join trong ETL và lọc trạm trên Dashboard).

| Tên cột | Kiểu dữ liệu (Spark/Iceberg) | Mô tả & Quy tắc chuẩn hóa |
| :--- | :--- | :--- |
| `station_id` | `STRING` | Khóa chính: `concat(lpad(usaf, 6, '0'), lpad(wban, 5, '0'))` (đủ 11 ký tự). |
| `usaf` | `STRING` | Mã USAF (6 ký tự, giữ số `0` đầu). |
| `wban` | `STRING` | Mã WBAN (5 ký tự, giữ số `0` đầu). |
| `station_name` | `STRING` | Tên trạm đo (`STATION NAME`, đã `trim`). |
| `country_code` | `STRING` | Mã quốc gia FIPS (`CTRY`). |
| `state` | `STRING` | Mã bang (nếu có, `STATE`). |
| `region` | `STRING` | Macro-region ánh xạ cố định: `NA`, `EU`, `AS`, `SA`, `AF`, `OC`, `AN`, `OTHER`. |
| `latitude` | `DOUBLE` | Vĩ độ (`LAT`), hợp lệ trong `[-90.0, 90.0]`, loại bỏ `(0.0, 0.0)` và `NULL`. |
| `longitude` | `DOUBLE` | Kinh độ (`LON`), hợp lệ trong `[-180.0, 180.0]`, loại bỏ `(0.0, 0.0)` và `NULL`. |
| `elevation_m` | `DOUBLE` | Độ cao so với mực nước biển (`ELEV(M)`). |
| `geohash_4` | `STRING` | Mã Geohash độ dài 4 ký tự tính từ `(latitude, longitude)`. |
| `begin_date` | `DATE` | Ngày bắt đầu hoạt động (`BEGIN` dạng `yyyyMMdd`). |
| `end_date` | `DATE` | Ngày kết thúc (`END` dạng `yyyyMMdd`). |

#### Bảng 2: `iceberg.silver.weather_observations`
Bảng dữ liệu quan trắc chính, **Partitioned by `(obs_year, obs_month)`**.

| Tên cột | Kiểu dữ liệu | Mô tả & Quy tắc |
| :--- | :--- | :--- |
| `station_id` | `STRING` | Mã định danh trạm 11 ký tự (`STATION` đã `lpad` hoặc khớp `stations`). |
| `observation_ts` | `TIMESTAMP` | Thời điểm quan trắc UTC (parse từ `DATE`). |
| `obs_date` | `DATE` | Ngày quan trắc UTC (`to_date(observation_ts)`). |
| `obs_year` | `INT` | Năm quan trắc (`year(observation_ts)`) — **Partition Key**. |
| `obs_month` | `INT` | Tháng quan trắc (`1..12`) — **Partition Key**. |
| `obs_season` | `STRING` | Mùa khí tượng ánh xạ theo `obs_month`: `12,1,2 -> DJF`; `3,4,5 -> MAM`; `6,7,8 -> JJA`; `9,10,11 -> SON`. |
| `report_type` | `STRING` | Loại bản tin (đã lọc bỏ `SOD`, `SOM`). |
| `latitude` | `DOUBLE` | Vĩ độ từ `stations`. |
| `longitude` | `DOUBLE` | Kinh độ từ `stations`. |
| `elevation_m` | `DOUBLE` | Độ cao (m) từ `stations`. |
| `country_code` | `STRING` | Mã quốc gia từ `stations`. |
| `region` | `STRING` | Macro-region: `NA`, `EU`, `AS`, `SA`, `AF`, `OC`, `AN`, `OTHER`. |
| `geohash_4` | `STRING` | Geohash 4 ký tự của trạm. |
| `temperature_c` | `DOUBLE` | Nhiệt độ không khí (°C), `NULL` nếu lỗi/missing. |
| `dew_point_c` | `DOUBLE` | Nhiệt độ điểm sương (°C), `NULL` nếu lỗi/missing. |
| `wind_dir_deg` | `INT` | Hướng gió (`0–360`), `NULL` nếu biến thiên/lỗi/missing. |
| `wind_speed_ms` | `DOUBLE` | Tốc độ gió (m/s), `NULL` nếu lỗi/missing. |
| `sea_level_pressure_hpa` | `DOUBLE` | Áp suất mực nước biển (hPa), `NULL` nếu lỗi/missing. |
| `precip_period_hours` | `INT` | Số giờ tích lũy lượng mưa từ trường `AA1` (`1, 3, 6, 12, 24...`). |
| `precip_depth_mm` | `DOUBLE` | Tổng lượng mưa đo được trong `precip_period_hours` (mm). |
| `precip_rate_mm_hr` | `DOUBLE` | Cường độ mưa chuẩn hóa: `precip_depth_mm / precip_period_hours` (khi `precip_period_hours > 0`). |
| `temp_qc` | `STRING` | Cờ chất lượng gốc của `TMP`. |
| `dew_qc` | `STRING` | Cờ chất lượng gốc của `DEW`. |
| `wind_qc` | `STRING` | Cờ chất lượng gốc của tốc độ gió trong `WND`. |
| `slp_qc` | `STRING` | Cờ chất lượng gốc của `SLP`. |
| `precip_qc` | `STRING` | Cờ chất lượng gốc của `AA1`. |

> **Quy ước ánh xạ `region` (Macro-Region Mapping):** Dùng hàm chung trong `spark-jobs/common/` ánh xạ từ `country_code` (FIPS) và bổ sung fallback theo tọa độ `(latitude, longitude)` để không sót trạm:  
> `NA` (Bắc & Trung Mỹ), `SA` (Nam Mỹ), `EU` (Châu Âu), `AS` (Châu Á), `AF` (Châu Phi), `OC` (Châu Đại Dương), `AN` (Nam Cực), `OTHER` (trạm biển/phương tiện di động hoặc không xác định).

---

### 4.2. Tầng Gold (`iceberg.gold`)

Tất cả các bảng Gold được tính từ `iceberg.silver.weather_observations` bởi job `spark-jobs/analytics/seasonal_anomalies.py`.

1. **`iceberg.gold.station_monthly_stats`** *(Partitioned by `obs_year`)*
   - Cột: `station_id STRING, obs_year INT, obs_month INT, obs_season STRING, region STRING, country_code STRING, latitude DOUBLE, longitude DOUBLE, geohash_4 STRING, obs_count BIGINT, avg_temp_c DOUBLE, min_temp_c DOUBLE, max_temp_c DOUBLE, avg_wind_ms DOUBLE, max_wind_ms DOUBLE, total_precip_mm DOUBLE, avg_slp_hpa DOUBLE`
   - *Lưu ý `total_precip_mm`:* Tính theo tổng có kiểm soát từ các bản ghi mưa hợp lệ (ưu tiên bản ghi theo chu kỳ chuẩn `precip_period_hours = 1` hoặc quy đổi theo `avg(precip_rate_mm_hr) * 24 * active_days` và ghi rõ trong công thức analytics).

2. **`iceberg.gold.seasonal_regional_stats`**
   - Cột: `obs_year INT, obs_season STRING, region STRING, active_stations BIGINT, obs_count BIGINT, avg_temp_c DOUBLE, p05_temp_c DOUBLE, p95_temp_c DOUBLE, avg_precip_rate_mm_hr DOUBLE, avg_wind_ms DOUBLE`

3. **`iceberg.gold.station_climatology_baseline`**
   - Đường cơ sở lịch sử của từng trạm theo từng tháng (`1..12`) trên toàn bộ giai đoạn dữ liệu.
   - Cột: `station_id STRING, obs_month INT, baseline_years_count INT, baseline_obs_count BIGINT, mean_temp_c DOUBLE, stddev_temp_c DOUBLE, p05_temp_c DOUBLE, p95_temp_c DOUBLE, mean_precip_mm DOUBLE, p95_wind_ms DOUBLE`

4. **`iceberg.gold.station_anomalies`** *(Partitioned by `obs_year`)*
   - Cột: `station_id STRING, obs_year INT, obs_month INT, region STRING, latitude DOUBLE, longitude DOUBLE, geohash_4 STRING, avg_temp_c DOUBLE, baseline_mean_temp_c DOUBLE, temp_delta_c DOUBLE, temp_z_score DOUBLE, is_anomaly BOOLEAN`
   - **Công thức bắt buộc:**
     - `temp_delta_c = avg_temp_c - baseline_mean_temp_c`
     - `temp_z_score = (avg_temp_c - baseline_mean_temp_c) / stddev_temp_c`
     - `is_anomaly = (ABS(temp_z_score) >= 2.0)` với điều kiện lọc nhiễu: `baseline_years_count >= 5` và `stddev_temp_c > 0.1`.

5. **`iceberg.gold.extreme_events_summary`** *(Partitioned by `obs_year`)*
   - Cột: `obs_year INT, obs_month INT, obs_season STRING, region STRING, geohash_4 STRING, heat_extreme_count BIGINT, cold_extreme_count BIGINT, high_wind_count BIGINT, heavy_precip_count BIGINT`
   - **Ngưỡng cực đoan cố định (Explicit Thresholds):**
     - `heat_extreme`: `temperature_c >= 35.0` **HOẶC** `temperature_c >= station_p95_temp_c` (khi có baseline đủ năm).
     - `cold_extreme`: `temperature_c <= -20.0` **HOẶC** `temperature_c <= station_p05_temp_c`.
     - `high_wind`: `wind_speed_ms >= 17.2` (cấp gió bão nhỏ / Gale ≥ 8 Beaufort).
     - `heavy_precip`: `precip_rate_mm_hr >= 10.0` **HOẶC** (`precip_period_hours = 24` AND `precip_depth_mm >= 50.0`).

---

### 4.3. Tầng Experiments (`iceberg.exp`) — Phục vụ Experiment 2 (Partitioning)

Script `spark-jobs/experiments/partition_layouts.py` ghi cùng một tập dữ liệu chuẩn từ `iceberg.silver.weather_observations` ra 4 bảng Iceberg để đo số file, dung lượng metadata, Query Latency và `EXPLAIN ANALYZE`:

| Tên bảng | Chiến lược Partitioning | Mục đích thí nghiệm |
| :--- | :--- | :--- |
| `iceberg.exp.obs_part_ym` | `PARTITIONED BY (obs_year, obs_month)` | Baseline phân vùng theo thời gian. |
| `iceberg.exp.obs_part_ym_region` | `PARTITIONED BY (obs_year, obs_month, region)` | Phân vùng kết hợp thời gian + vùng địa lý thô. |
| `iceberg.exp.obs_part_ym_spatial` | `PARTITIONED BY (obs_year, obs_month, truncate(2, geohash_4))` | Phân vùng không gian - thời gian mức vừa (2 ký tự Geohash ~ vùng ~1000 km). |
| `iceberg.exp.obs_overpartitioned` | `PARTITIONED BY (obs_year, obs_month, obs_date, country_code)` | Minh họa rõ hiện tượng **Over-partitioning** (bùng nổ small files, metadata nặng, query chậm). |

---

## 5. Quy tắc 5 Truy vấn Phân tích Bắt buộc (`serving-analytics/trino_queries/`)

Đề bài yêu cầu các truy vấn phân tích/benchmark phải **quét lượng dữ liệu lớn thực sự** (không chỉ đọc bảng tổng hợp nhỏ), đồng thời Dashboard cần phản hồi nhanh. Vì vậy quy định như sau:

| File SQL | Nhiệm vụ theo đề bài | Bảng nguồn sử dụng |
| :--- | :--- | :--- |
| `01_station_coverage.sql` | Độ phủ trạm theo năm/vùng và phân phối nhiệt độ/lượng mưa. | Quét trực tiếp `iceberg.silver.weather_observations` + `iceberg.silver.stations`. |
| `02_seasonal_regional_stats.sql` | Thống kê theo mùa (`DJF/MAM/JJA/SON`) và so sánh theo `region`. | Quét `iceberg.silver.weather_observations` (phục vụ benchmark) & đối chiếu `iceberg.gold.seasonal_regional_stats`. |
| `03_extreme_events.sql` | Đếm sự kiện cực đoan (`heat`, `cold`, `high_wind`, `heavy_precip`) theo vùng/thời gian. | Quét `iceberg.silver.weather_observations` + baseline `iceberg.gold.station_climatology_baseline`. |
| `04_station_anomalies.sql` | Xếp hạng trạm có dị thường nhiệt độ (`z-score`, `temp_delta_c`) cao nhất. | `iceberg.gold.station_anomalies` join `iceberg.silver.stations`. |
| `05_spatio_temporal_map.sql` | Truy vấn kết hợp không gian (`latitude, longitude, geohash_4`) và thời gian (`obs_year, obs_month`) cho bản đồ Superset. | `iceberg.gold.station_anomalies` / `iceberg.gold.station_monthly_stats` & query drill-down từ `iceberg.silver.weather_observations`. |

---

## 6. Prompt Header Mẫu cho Đồng đội dùng AI (Đăng & Tuấn)

Khi bắt đầu phiên làm việc với AI cho từng task, **Đăng** và **Tuấn** chỉ cần dán đoạn hướng dẫn ngắn sau vào đầu prompt:

> **Dành cho Đăng (Ingestion & Spark ETL):**  
> *"Hãy đọc kỹ `docs/INTERFACE_CONTRACT.md`, `docs/data_cleaning_policy.md` và `docs/WORK_BREAKDOWN_AND_ESTIMATES.md` trước khi viết code. Tuân thủ 100% endpoint MinIO/Iceberg REST, tên bucket `s3a://raw`, `s3a://benchmarks`, `s3a://warehouse`, và schema của `iceberg.silver.stations` + `iceberg.silver.weather_observations`. Không tự đổi tên cột hoặc phiên bản Spark/Iceberg. Làm việc trên nhánh `feat/dang-<ten-task>`."*

> **Dành cho Tuấn (Analytics, Trino & Superset):**  
> *"Hãy đọc kỹ `docs/INTERFACE_CONTRACT.md` và `docs/WORK_BREAKDOWN_AND_ESTIMATES.md` trước khi viết code. Mọi Spark aggregation job và SQL query Trino phải khớp 100% tên bảng và tên cột trong `iceberg.silver.*`, `iceberg.gold.*`, `iceberg.exp.*` cùng đúng các công thức anomaly/extreme events đã khóa trong contract. Làm việc trên nhánh `feat/tuan-<ten-task>`."*
