# 🧹 Chính sách Làm sạch Dữ liệu & Xử lý Cờ Chất lượng NOAA (Data Cleaning Policy)

> **Tài liệu liên quan:** [INTERFACE_CONTRACT.md](INTERFACE_CONTRACT.md) (khóa tên cột, kiểu dữ liệu và đường dẫn Iceberg).  
> **Tiêu chí chấm điểm:** Phần *ETL and data-quality handling* chiếm **15%** tổng điểm và yêu cầu bắt buộc một tài liệu **Data Cleaning Policy** + **Data Quality Report** định lượng.

---

## 1. Cấu trúc Thực tế của File CSV NOAA ISD Global Hourly

Trong định dạng NOAA Global Hourly CSV, các trường đo lường khí tượng **không phải số đơn lẻ**, mà là **chuỗi ghép nhiều thành phần phân tách bởi dấu phẩy (`,`)**. Spark ETL bắt buộc phải tách bằng `split(col, ',')` và trích xuất đúng chỉ số thành phần (index `0-based`).

| Cột Raw CSV | Cấu trúc thực tế (Ví dụ) | Số thành phần | Ý nghĩa từng phần tử |
| :--- | :--- | :---: | :--- |
| `STATION` | `"01001099999"` | 1 | Mã trạm 11 ký tự (`USAF` 6 ký tự + `WBAN` 5 ký tự). |
| `DATE` | `"2023-07-15T12:00:00"` | 1 | Thời điểm quan trắc chuẩn **UTC** (ISO-8601). |
| `REPORT_TYPE` | `"FM-15"`, `"SY-MT"`, `"SOD"`, `"SOM"` | 1 | Mã loại bản tin báo cáo khí tượng. |
| `TMP` | `"+0125,1"` hoặc `"-0042,5"` hoặc `"+9999,9"` | 2 | `[0]`: Nhiệt độ × 10 (°C), `[1]`: Quality Flag. |
| `DEW` | `"+0081,1"` hoặc `"+9999,9"` | 2 | `[0]`: Điểm sương × 10 (°C), `[1]`: Quality Flag. |
| `WND` | `"240,1,N,0051,1"` hoặc `"999,9,V,0026,1"` | **5** | `[0]`: Hướng gió (độ `001–360`, `999` = missing/variable)<br>`[1]`: Cờ chất lượng hướng gió<br>`[2]`: Mã loại gió (`N`=Normal, `V`=Variable, `C`=Calm...)<br>`[3]`: Tốc độ gió × 10 (m/s, `9999` = missing)<br>`[4]`: Cờ chất lượng tốc độ gió |
| `SLP` | `"10132,1"` hoặc `"99999,9"` | 2 | `[0]`: Áp suất mực nước biển × 10 (hPa), `[1]`: Quality Flag. |
| `AA1` | `"06,0012,9,5"` hoặc `"01,0000,2,1"` | **4** | `[0]`: **Số giờ tích lũy** (`01`, `06`, `12`, `24`, `99` = missing)<br>`[1]`: Lượng mưa × 10 (mm, `9999` = missing)<br>`[2]`: Condition Code (ví dụ trace precipitation)<br>`[3]`: Quality Flag |

> ⚠️ **Cảnh báo nghiệp vụ đối với `AA1` (Lượng mưa):**  
> Cột `AA1` lưu lượng mưa tích lũy theo các cửa sổ thời gian khác nhau (`01` giờ, `06` giờ, `12` giờ, `24` giờ). **Tuyệt đối không cộng gộp trực tiếp `precip_depth_mm`** từ các bản tin có `precip_period_hours` khác nhau mà không chuẩn hóa! Phải giữ nguyên `precip_period_hours` và tính thêm cột `precip_rate_mm_hr = precip_depth_mm / precip_period_hours` (khi `precip_period_hours > 0`).

---

## 2. Quy tắc Lọc Cấp Bản ghi (Record-Level Filtering)

Áp dụng theo đúng thứ tự dưới đây trước khi tách các cột đo lường:

1. **Chuẩn hóa `station_id`:** Ép kiểu `STRING`, loại bỏ khoảng trắng và pad đủ 11 ký tự nếu cần. Loại bỏ bản ghi nếu `station_id` bị `NULL` hoặc rỗng.
2. **Parse `DATE` → `observation_ts` (UTC):** Ép kiểu `TIMESTAMP`. Loại bỏ bản ghi nếu không parse được timestamp hoặc năm nằm ngoài phạm vi nghiên cứu.
3. **Loại bỏ bản tin tổng kết ngày/tháng (`REPORT_TYPE`):**
   - Trong file NOAA Global Hourly có lẫn các dòng tổng kết ngày (`SOD` — *Summary of Day*) và tổng kết tháng (`SOM` — *Summary of Month*).
   - **Quy tắc bắt buộc:** Loại bỏ các bản ghi có `trim(upper(REPORT_TYPE)) IN ('SOD', 'SOM')` để tránh đếm trùng lặp và làm sai lệch phân phối theo giờ/ngày.
4. **Khử trùng lặp (Deduplication):**
   - Khử trùng lặp theo khóa `(station_id, observation_ts)` (nếu trùng thời điểm ở cùng 1 trạm, ưu tiên giữ bản ghi có ít trường `NULL` hơn hoặc cờ chất lượng `1`/`5` trước).

---

## 3. Kiểm tra Kép: Giá trị Sentinel + Cờ Chất lượng + Ngưỡng Vật lý

Trong NOAA ISD, mỗi phép đo phải vượt qua **đồng thời 3 lớp kiểm tra**. Nếu **vi phạm bất kỳ lớp nào**, giá trị đo của **cột đó** được gán thành `NULL` (**Column-Level Nullification** — không xóa cả dòng nếu các chỉ số khác vẫn hợp lệ).

### Lớp 1: Mã Giá trị Khuyết (Missing Sentinel Values)
Chuyển thành `NULL` nếu giá trị số nguyên gốc (trước khi chia 10) khớp:
- `TMP`: `+9999`, `9999`, `-9999`
- `DEW`: `+9999`, `9999`, `-9999`
- `WND` hướng gió (`[0]`): `999`; tốc độ gió (`[3]`): `9999`
- `SLP`: `99999`
- `AA1` chu kỳ (`[0]`): `99` (hoặc `<= 0`); lượng mưa (`[1]`): `9999`

### Lớp 2: Chính sách Cờ Chất lượng NOAA (Quality Control Flags)
Mỗi trường đo lường đi kèm ký tự cờ chất lượng:

| Nhóm cờ | Mã cờ | Ý nghĩa theo chuẩn NOAA ISD | Hành động trong Spark ETL |
| :--- | :---: | :--- | :--- |
| **Đạt chuẩn (Valid)** | `0`, `1`, `4`, `5`, `9` | Passed gross limits / all QC checks (nguồn ISD hoặc NCEI). Lưu ý: cờ `9` thường đi kèm giá trị missing (`+9999,9`), nên **vẫn phải qua Lớp 1**. | **Giữ lại** (nếu vượt qua Lớp 1 & Lớp 3). |
| **Đạt chuẩn US/NCEI mở rộng** | `C`, `I`, `M`, `P`, `R`, `U` | Các cờ hợp lệ/bổ sung từ mạng lưới trạm Mỹ/NCEI (Automated/Manual QC). | **Giữ lại** và ghi nhận nguyên bản vào cột `*_qc` để truy vết. |
| **Nghi ngờ / Lỗi (Reject)** | `2`, `3`, `6`, `7`, `A` hoặc `NULL`/rỗng | `2, 6`: Suspect; `3, 7`: Erroneous; `A`: Suspect/Rejected. | **Gán giá trị đo = `NULL`** (vẫn giữ mã cờ gốc trong cột `*_qc` để thống kê tỷ lệ lỗi). |

### Lớp 3: Chuẩn hóa Đơn vị & Ngưỡng Hợp lý Vật lý (Physical Sanity Bounds)
Sau khi chia cho hệ số `10.0` (chuyển sang đơn vị chuẩn SI/Khí tượng), áp dụng lọc ngưỡng vật lý để chặn lỗi cảm biến vượt ngoài giới hạn khí hậu Trái Đất:

| Chỉ số | Công thức chuẩn hóa | Ngưỡng hợp lệ (Ngoài ngưỡng → `NULL`) |
| :--- | :--- | :---: |
| `temperature_c` | `raw_tmp / 10.0` | `[-95.0, 65.0]` °C |
| `dew_point_c` | `raw_dew / 10.0` | `[-100.0, 45.0]` °C *(và nếu `dew_point_c > temperature_c + 0.5` khi cả 2 khác NULL → đánh dấu `dew_point_c = NULL`)* |
| `wind_dir_deg` | `raw_wind_dir` (int) | `[0, 360]` độ (`NULL` nếu mã loại gió `[2]` là `V` hoặc `C` và hướng là `999`) |
| `wind_speed_ms` | `raw_wind_speed / 10.0` | `[0.0, 120.0]` m/s |
| `sea_level_pressure_hpa` | `raw_slp / 10.0` | `[850.0, 1100.0]` hPa |
| `precip_depth_mm` | `raw_aa1_depth / 10.0` | `[0.0, 1000.0]` mm *(với `precip_period_hours` trong `[1, 72]`)* |

### Điều kiện loại bỏ toàn bộ dòng (Row Drop Rule)
Chỉ loại bỏ cả dòng sau bước gán `NULL` từng cột nếu:
- `station_id` không khớp với bảng trạm hợp lệ (`stations`), **HOẶC**
- **Tất cả 5 chỉ số chính** (`temperature_c`, `dew_point_c`, `wind_speed_ms`, `sea_level_pressure_hpa`, `precip_depth_mm`) **đều là `NULL`** (bản ghi rỗng không mang thông tin thời tiết).

---

## 4. Tích hợp Station Metadata (`isd-history.csv`)

1. **Đọc đúng kiểu chuỗi (tránh mất số `0` ở đầu):**
   - Trong `isd-history.csv`, đọc `USAF` và `WBAN` dưới dạng `STRING` (không để Spark tự infer thành `INT`).
   - Chuẩn hóa khóa kết nối:
     ```python
     station_id = concat(lpad(trim(col("USAF")), 6, "0"), lpad(trim(col("WBAN")), 5, "0"))
     ```
2. **Lọc tọa độ địa lý trạm hợp lệ:**
   - Giữ lại các trạm có `LAT` và `LON` khác `NULL`, nằm trong `[-90, 90]` và `[-180, 180]`.
   - Loại bỏ trạm có tọa độ lỗi `(0.0, 0.0)` (điểm mặc định ngoài Vịnh Guinea khi thiếu tọa độ).
3. **Làm giàu thuộc tính không gian:**
   - Tính `geohash_4` (độ dài 4 ký tự) từ `(latitude, longitude)`.
   - Ánh xạ `region` (`NA, EU, AS, SA, AF, OC, AN, OTHER`) từ `CTRY` + tọa độ.
4. **Chiến lược Join trong Spark:**
   - Bảng `isd-history.csv` chỉ có ~30.000 dòng (~3 MB), nên bắt buộc dùng **Broadcast Join** (`broadcast(stations_df)`) với `weather_df` để loại bỏ hoàn toàn bước Shuffle lớn cho dữ liệu trạm.

---

## 5. Đầu ra Bắt buộc: Báo cáo Chất lượng Dữ liệu (Data Quality Report)

Mỗi lần chạy job ETL `raw_to_iceberg.py` phải tự động tổng hợp và xuất thống kê chất lượng dữ liệu ra:
- **File số liệu:** `docs/experiment_results/data_quality_summary.csv`
- **Báo cáo giải thích:** `docs/data_quality_report.md`

Các chỉ số bắt buộc phải thống kê theo từng năm (`obs_year`) và tổng cộng:
1. Tổng số dòng Raw đọc vào (`raw_row_count`).
2. Số dòng bị loại do `REPORT_TYPE IN ('SOD', 'SOM')`, trùng lặp, hoặc không khớp tọa độ trạm (`dropped_rows_by_reason`).
3. Tổng số dòng hợp lệ ghi vào `iceberg.silver.weather_observations` (`silver_row_count`).
4. Với từng cột (`TMP`, `DEW`, `WND`, `SLP`, `AA1`):
   - Tỷ lệ `%` giá trị Missing Sentinel (`9999` / `99999`).
   - Tỷ lệ `%` bị loại do Quality Flag xấu (`2, 3, 6, 7`).
   - Tỷ lệ `%` bị loại do vượt Physical Sanity Bounds.
   - Tỷ lệ `%` giá trị sạch giữ lại cuối cùng (`valid_pct`).
