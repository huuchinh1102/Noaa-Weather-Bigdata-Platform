# Data Quality Report

> Generated automatically by `spark-jobs/etl/raw_to_iceberg.py`. All percentages use the raw rows in their scope as denominator.

## Tổng quan

- Raw rows: **14,493,423**
- Silver rows: **13,730,760**
- Dropped report types (`SOD`/`SOM`): **1,434**
- Dropped duplicates: **616,279**
- Dropped unmatched stations: **1**
- Dropped empty measurements: **146,561**

## Chất lượng theo trường (toàn bộ dữ liệu)

| Field | Sentinel % | Bad QC % | Out-of-bounds % | Valid % |
|---|---:|---:|---:|---:|
| TMP | 3.7254 | 0.0811 | 0.0000 | 92.0442 |
| DEW | 4.9690 | 0.0306 | 0.0000 | 90.8545 |
| WIND | 4.6980 | 0.0013 | 0.0000 | 91.0548 |
| SLP | 59.7343 | 0.0302 | 0.0000 | 40.2354 |
| PRECIP | 7.5626 | 63.6885 | 0.0000 | 28.7495 |

Chi tiết theo từng năm nằm trong `experiment_results/data_quality_summary.csv`. Các phép đo lỗi được gán `NULL`; dòng chỉ bị loại khi không khớp trạm hoặc cả năm phép đo chính đều rỗng.
