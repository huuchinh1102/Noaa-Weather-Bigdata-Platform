# Đăng — Data Verification & Benchmark Support Runbook

Tài liệu này bao phủ các task `dang-silver-verify`, `dang-e2e-verify` và phần
kiểm tra toàn vẹn của `dang-benchmark-support`. Các lệnh chạy trong Spark client
pod sau khi nhánh hạ tầng và ETL đã được deploy.

## 1. Đối soát Raw → Parquet → Iceberg Silver → Gold

```bash
spark-submit spark-jobs/etl/verify_layers.py
```

Kết quả được ghi vào
`docs/experiment_results/layer_verification_summary.csv`. Job thất bại nếu:

- số dòng Parquet và Silver lệch nhau;
- Silver còn khóa `(station_id, observation_ts)` trùng;
- quan trắc chứa `station_id` không tồn tại trong bảng stations;
- giá trị sau làm sạch còn vượt physical sanity bounds.

Các bảng Gold đã tồn tại cũng được thống kê theo năm để đối soát E2E. Bảng Gold
chưa được Tuấn tạo sẽ được bỏ qua, vì vậy chạy lại job sau khi Gold hoàn tất.

## 2. Kiểm tra Fault Tolerance

Chụp baseline trước khi xóa Spark executor:

```bash
spark-submit spark-jobs/etl/integrity_snapshot.py \
  --snapshot docs/experiment_results/integrity_snapshot.json
```

Sau khi benchmark hoàn thành và Spark/Iceberg commit xong, so sánh lại:

```bash
spark-submit spark-jobs/etl/integrity_snapshot.py \
  --snapshot docs/experiment_results/integrity_snapshot.json \
  --compare
```

Snapshot dùng số dòng, tổng `xxhash64` không phụ thuộc thứ tự, schema, số khóa
phân biệt và khoảng timestamp. Bất kỳ thay đổi ngoài dự kiến đều làm lệnh trả
về exit code khác `0`, phù hợp để gọi từ script benchmark của Chính.

## 3. Artifact cần lưu vào báo cáo

- `data_quality_summary.csv` từ `raw_to_iceberg.py`;
- `layer_verification_summary.csv` từ `verify_layers.py`;
- `integrity_snapshot.json` và log lệnh `--compare`;
- số liệu dung lượng Raw, Parquet, Iceberg do benchmark storage xuất ra;
- ảnh Spark UI thể hiện executor bị xóa và stage được retry.

Không điền số liệu giả vào các artifact. Chỉ commit kết quả sau khi chạy trên
cụm K8s và ghi rõ năm dữ liệu, dung lượng nguồn, số executor và Git commit SHA.
