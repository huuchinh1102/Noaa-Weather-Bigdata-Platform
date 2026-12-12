# Data Quality Report

> Generated automatically by `spark-jobs/etl/raw_to_iceberg.py`. All percentages use the raw rows in their scope as denominator.

## Tổng quan

- Raw rows: **149,859,174**
- Silver rows: **144,716,640**
- Dropped report types (`SOD`/`SOM`): **12,454**
- Dropped duplicates: **3,856,709**
- Dropped unmatched stations: **7,946**
- Dropped empty measurements: **1,294,172**

## Chất lượng theo trường (toàn bộ dữ liệu)

| Field | Sentinel % | Bad QC % | Out-of-bounds % | Valid % |
|---|---:|---:|---:|---:|
| TMP | 3.1105 | 0.0632 | 0.0000 | 94.3258 |
| DEW | 4.4783 | 0.0341 | 0.0000 | 92.9888 |
| WIND | 6.2115 | 0.0011 | 0.0000 | 91.2235 |
| SLP | 56.0287 | 0.0206 | 0.0000 | 43.9353 |
| PRECIP | 8.2473 | 68.0749 | 0.0000 | 23.6779 |

Chi tiết theo từng năm nằm trong `experiment_results/data_quality_summary.csv`. Các phép đo lỗi được gán `NULL`; dòng chỉ bị loại khi không khớp trạm hoặc cả năm phép đo chính đều rỗng.
