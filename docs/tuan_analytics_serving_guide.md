# 📊 Spatio-Temporal Analytics, Trino Serving & Apache Superset BI Guide

> **Phụ trách:** Vũ Hoàng Tuấn (*Analytics, Serving & BI Engineer*)  
> **Hợp đồng kỹ thuật tham chiếu:** [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md) | [data_cleaning_policy.md](data_cleaning_policy.md) | [architecture_decisions.md](architecture_decisions.md)

---

## 1. Tổng quan Kiến trúc Tầng Analytics, Serving & BI

Tầng Analytics & Serving kết nối trực tiếp vào kho lưu trữ **Apache Iceberg (`s3://warehouse/`)** thông qua **Iceberg REST Catalog (`http://iceberg-rest.noaa-platform.svc.cluster.local:8181`)** mà không cần sao chép hay nhân bản dữ liệu sang hệ quản trị trung gian:

1. **Spatial & Schema Common Library (`spark-jobs/common/`):**
   - `spatial_utils.py`: Mã hóa tọa độ trạm `(latitude, longitude)` thành chuỗi **Geohash 4 ký tự** (`geohash_4`, độ phân giải ô lưới ~39 km × 19.5 km) và ánh xạ mã quốc gia FIPS (`country_code`) kết hợp fallback tọa độ địa lý sang 8 **Macro-Regions** cố định (`NA`, `SA`, `EU`, `AS`, `AF`, `OC`, `AN`, `OTHER`).
   - `ddl.py`: Định nghĩa khóa cứng toàn bộ DDL và kiểu dữ liệu của các bảng Iceberg (`format-version = 2`, nén `snappy`) cho cả 3 tầng `silver`, `gold`, `exp`.
2. **Distributed Gold Aggregations & Anomaly Detection (`spark-jobs/analytics/seasonal_anomalies.py`):**
   - Chạy PySpark 3.5 phân tán trên Kubernetes để tổng hợp từ `iceberg.silver.weather_observations` ra **5 bảng `iceberg.gold.*`**.
3. **Distributed SQL Serving (`k8s/trino/01-trino.yaml`):**
   - Triển khai cụm **Trino 464** (`1 Coordinator + N Workers`) sử dụng Native S3 FileSystem (`fs.native-s3.enabled=true`) đọc trực tiếp bảng Iceberg trên MinIO, phục vụ 5 truy vấn phân tích bắt buộc và trích xuất `EXPLAIN ANALYZE`.
4. **Interactive Spatio-Temporal BI (`k8s/superset/` & `serving-analytics/dashboard_exports/`):**
   - Triển khai **Apache Superset 4.0.2** tích hợp driver `trino[sqlalchemy]` kết nối qua URI `trino://superset@trino.noaa-platform.svc.cluster.local:8080/iceberg`, cung cấp bản đồ **Deck.gl Scatterplot** theo không gian - thời gian cùng bộ lọc đa chiều (`obs_year`, `region`, `obs_season`).

---

## 2. Đặc tả Công thức Toán học & Thống kê Khí tượng (Gold Layer)

### 2.1. Chuẩn hóa Lượng mưa Tháng Có Kiểm soát (`station_monthly_stats.total_precip_mm`)
Trong dữ liệu NOAA ISD, trường `AA1` báo cáo lượng mưa tích lũy trên nhiều cửa sổ thời gian khác nhau (`1h`, `3h`, `6h`, `12h`, `24h`). Để ngăn chặn sai số cộng trùng lặp (double-counting) khi một trạm phát đồng thời bản tin `1h` và `6h/24h`:
- **Trường hợp 1 (Trạm quan trắc chuẩn theo giờ):** Nếu số bản ghi mưa chu kỳ 1 giờ (`precip_period_hours = 1`) chiếm $\ge 50\%$ tổng số bản ghi mưa hợp lệ của trạm trong tháng:
  $$\text{total\_precip\_mm} = \sum_{i \in \{p_i = 1\}} \text{precip\_depth\_mm}_i$$
- **Trường hợp 2 (Trạm khí tượng synoptic quốc tế báo cáo chu kỳ 3h/6h/12h/24h):** Quy đổi từ cường độ mưa chuẩn hóa theo giờ (`precip_rate_mm_hr`) nhân với số ngày trạm hoạt động trong tháng (`active_days`):
  $$\text{total\_precip\_mm} = \overline{\text{precip\_rate\_mm\_hr}} \times 24 \times \text{active\_days}$$
- **Trường hợp 3:** Nếu trạm không có bản ghi mưa hợp lệ nào trong tháng, gán `NULL` (tuyệt đối không gán `0.0` giả tạo).

### 2.2. Đường Cơ sở Khí hậu Trạm (`station_climatology_baseline`)
Với mỗi cặp `(station_id, obs_month)` ($m \in \{1..12\}$), bảng baseline kết hợp 2 cấp độ thống kê để đảm bảo tính đồng nhất đơn vị cho cả hai bài toán hạ nguồn:
1. **Thống kê liên năm cấp tháng (Inter-annual Monthly Climatology)** từ `station_monthly_stats`:
   - `baseline_years_count`: Số năm lịch sử có dữ liệu nhiệt độ của trạm tại tháng $m$.
   - `mean_temp_c` ($\mu_{s,m}$) và `stddev_temp_c` ($\sigma_{s,m}$): Trung bình và độ lệch chuẩn mẫu (`STDDEV_SAMP`) của chuỗi nhiệt độ trung bình tháng qua các năm.
   - `mean_precip_mm`: Trung bình lượng mưa tháng lịch sử.
2. **Phân vị thực nghiệm cấp quan trắc (Observation-level Quantiles)** từ `silver.weather_observations`:
   - `p05_temp_c`, `p95_temp_c`, `p95_wind_ms`: Các ngưỡng phân vị thứ 5 và thứ 95 tính trực tiếp trên tập quan trắc theo giờ của trạm trong tháng $m$ để so khớp trực tiếp với từng bản tin đo theo giờ khi xét hiện tượng cực đoan.

### 2.3. Phát hiện Dị thường Cấp Trạm bằng Điểm Chuẩn hóa Z-Score (`station_anomalies`)
Với nhiệt độ trung bình tháng $T_{s,y,m}$ (`avg_temp_c`) của trạm $s$ vào năm $y$, tháng $m$:
$$\Delta T_{s,y,m} = T_{s,y,m} - \mu_{s,m}$$
$$Z_{s,y,m} = \frac{T_{s,y,m} - \mu_{s,m}}{\sigma_{s,m}}$$
- Điều kiện đánh dấu dị thường (`is_anomaly = TRUE`) kèm bộ lọc chống nhiễu thống kê:
  $$\text{is\_anomaly} \iff \left(|Z_{s,y,m}| \ge 2.0\right) \land \left(\text{baseline\_years\_count} \ge 5\right) \land \left(\sigma_{s,m} > 0.1^\circ\text{C}\right)$$

### 2.4. Bộ Ngưỡng Kép Phát hiện Hiện tượng Thời tiết Cực đoan (`extreme_events_summary`)
Mỗi bản ghi quan trắc đã vượt qua kiểm soát cờ chất lượng NOAA ở tầng Silver được phân loại theo 4 nhóm hiểm họa khí tượng (kết hợp ngưỡng vật lý tuyệt đối và ngưỡng thích nghi theo phân vị khí hậu địa phương khi `baseline_years_count >= 5`):
- **Nắng nóng cực đoan (`heat_extreme`):** `temperature_c >= 35.0` **HOẶC** (`baseline_years_count >= 5` VÀ `temperature_c >= station_p95_temp_c`).
- **Rét đậm / Lạnh cực đoan (`cold_extreme`):** `temperature_c <= -20.0` **HOẶC** (`baseline_years_count >= 5` VÀ `temperature_c <= station_p05_temp_c`).
- **Gió mạnh cấp bão nhỏ (`high_wind`):** `wind_speed_ms >= 17.2` m/s (tương đương cấp 8 Beaufort / Gale).
- **Mưa lớn cực đoan (`heavy_precip`):** `precip_rate_mm_hr >= 10.0` mm/h **HOẶC** (`precip_period_hours = 24` VÀ `precip_depth_mm >= 50.0` mm).

---

## 3. Phân tích 5 Nhóm Truy vấn Trino SQL & Cơ chế Partition Pruning (`EXPLAIN ANALYZE`)

| File truy vấn | Mục tiêu phân tích | Đặc điểm thực thi phân tán trên Trino 464 |
| :--- | :--- | :--- |
| `01_station_coverage.sql` | Độ phủ trạm theo thời gian/vùng & phân phối nhiệt độ, lượng mưa. | Quét toàn bộ `silver.weather_observations` join `silver.stations`, sử dụng `approx_percentile` (T-Digest) và `COUNT(*) FILTER (WHERE ...)` để tính đồng thời phân vị trong 1 lần quét (single-pass scan). |
| `02_seasonal_regional_stats.sql` | Thống kê theo mùa (`DJF/MAM/JJA/SON`) & so sánh giữa các `region`. | Bao gồm cả truy vấn quét trực tiếp tầng `silver` (phục vụ benchmark throughput) và truy vấn đối soát sai số với bảng `gold.seasonal_regional_stats`. |
| `03_extreme_events.sql` | Tần suất sự kiện cực đoan (`heat`, `cold`, `high_wind`, `heavy_precip`). | Kết hợp quét bảng lớn `silver.weather_observations` với bảng nhỏ `gold.station_climatology_baseline`, chuẩn hóa tỷ lệ sự kiện trên mỗi `10.000` quan trắc hợp lệ. |
| `04_station_anomalies.sql` | Xếp hạng trạm có dị thường nhiệt độ (`Z-score`, `temp_delta_c`) lớn nhất. | Sử dụng hàm cửa sổ `RANK() OVER (PARTITION BY region ORDER BY ABS(temp_z_score) DESC)` và thống kê xu hướng tỷ lệ dị thường nóng/lạnh qua các năm. |
| `05_spatio_temporal_map.sql` | Truy vấn không gian - thời gian cho bản đồ Superset Deck.gl & drill-down. | Cung cấp dataset tọa độ `(latitude, longitude)` + trục thời gian `period_ts` cho Deck.gl, kèm truy vấn drill-down lọc đồng thời mùa + khung tọa độ địa lý (`BETWEEN`) trên tầng `silver`. |

### Đánh giá 4 Chiến lược Partitioning với `06_partition_explain_analyze.sql`
Script `serving-analytics/run_trino_benchmarks.ps1` (và `.sh`) tự động chạy `EXPLAIN ANALYZE` trên 4 bảng `iceberg.exp.*` với 3 mẫu điều kiện lọc (`temporal_only`, `temporal_region`, `spatio_temporal_geohash`):
- **`obs_part_ym` (`obs_year, obs_month`):** Cắt tỉa tốt theo tháng, nhưng khi truy vấn hẹp theo vùng (`region = 'AS'`) hoặc ô không gian (`geohash_4 LIKE 'w7%'`) vẫn phải đọc toàn bộ các file của tháng đó trên toàn cầu.
- **`obs_part_ym_region` (`obs_year, obs_month, region`):** Giảm mạnh số `Splits` và `Bytes scanned` cho các truy vấn lọc theo châu lục mà số file mỗi tháng chỉ tăng tối đa $\times 8$ (không gây small-files).
- **`obs_part_ym_spatial` (`obs_year, obs_month, truncate(2, geohash_4)`):** Tận dụng **Iceberg Hidden Partitioning** — người dùng chỉ cần viết `WHERE geohash_4 LIKE 'w7%'` mà không cần tạo cột phụ, Iceberg Manifest tự động loại bỏ các prefix Geohash khác, tối ưu cho truy vấn bản đồ cục bộ.
- **`obs_overpartitioned` (`obs_year, obs_month, obs_date, country_code`):** Chia quá nhỏ theo từng ngày và từng quốc gia khiến số lượng file Parquet nhỏ và số `Splits` tăng vọt hàng chục lần, làm tăng chi phí lập lịch metadata trên Iceberg REST Catalog và giảm thông lượng đọc tuần tự trên MinIO.

---

## 4. Hướng dẫn Chạy Tái lập (Reproducible Runbook)

### Bước 1: Chạy Spark Job tạo 5 bảng `iceberg.gold.*`
```powershell
# Chạy Smoke Test độc lập với dữ liệu giả lập đa năm (2018-2024) trên cụm Kind:
.\spark-jobs\analytics\run_seasonal_anomalies.ps1 -SmokeTest

# Chạy chính thức trên dữ liệu thật từ iceberg.silver.weather_observations:
.\spark-jobs\analytics\run_seasonal_anomalies.ps1 -Executors 2
```

### Bước 2: Triển khai Trino 464 & Apache Superset 4.0.2 trên Kubernetes
```powershell
# Build image noaa-superset:4.0.2, nạp vào Kind, deploy Trino + Superset & tự động import Dashboard:
.\k8s\deploy-serving.ps1 -TrinoWorkers 1
```
- **Trino Web UI:** http://localhost:8080
- **Apache Superset BI:** http://localhost:8088 (Đăng nhập: `admin` / `admin123` → mở Dashboard **"NOAA Global Weather & Extreme-Event Analytics Platform"**)

### Bước 3: Chạy Benchmark 5 Truy vấn Trino & Xuất `EXPLAIN ANALYZE`
```powershell
.\serving-analytics\run_trino_benchmarks.ps1 -QueryYear 2023 -QueryMonth 7 -Region "AS" -GeohashPrefix "w7"
```
Kết quả sẽ được lưu tự động vào:
- `docs/experiment_results/trino_mandatory_queries_latency.csv`
- `docs/experiment_results/trino_partition_explain_summary.csv`
- `docs/experiment_results/plans/<table_name>_<workload>_trino_explain.txt`
