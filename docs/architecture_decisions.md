# 🏛️ Architecture Decision Records (ADR)

> **Mục đích:** Tài liệu giải trình các quyết định kiến trúc cốt lõi của nền tảng **Global Weather and Extreme-Event Data Platform** (đáp ứng yêu cầu *"Students must justify major architectural decisions rather than simply assembling technologies"* — chiếm **15% tiêu chí Architecture** và **15% tiêu chí Storage**).

---

## ADR-01: Cụm Kubernetes Multi-Node bằng Kind (1 Control-Plane + 4 Workers) & Quản lý Ổ đĩa Lưu trữ
- **Bối cảnh:** Đề bài bắt buộc triển khai hệ thống phân tán trên **Kubernetes hoặc Cloud**, đồng thời chạy thí nghiệm **Scale-out `1 → 2 → 4` workers** và **Fault Tolerance (`kill pod executor`)**. Hạ tầng thực nghiệm của nhóm sử dụng máy trạm Intel Core i7-13650HX (14 cores / 20 threads), 24 GB RAM, NVMe SSD (ổ `C:` còn ~20 GB, ổ `D:` còn ~162 GB).
- **Quyết định:**
  1. Triển khai cụm Kubernetes đa node bằng **Kind (`1 control-plane + 4 worker nodes`)** chạy qua Docker Desktop (WSL2 cấp `16–18 GB RAM`).
  2. Chuyển toàn bộ vị trí lưu trữ Docker Desktop disk image và persistent volumes của MinIO/K8s sang ổ đĩa dung lượng lớn (`D:\`) để đảm bảo đủ không gian cho 20–50 GB dữ liệu NOAA + Parquet + Iceberg + các bảng thử nghiệm Partition (~100–120 GB tổng cộng).
  3. Toàn bộ cấu hình viết bằng Kubernetes manifest thuần / Helm chuẩn để có thể mang sang Cloud (GKE/EKS) hoặc cụm `k3s` bất kỳ lúc nào mà không sửa mã nguồn.
- **Lý do & Đánh đổi (Trade-off):**
  - *Ưu điểm:* 4 worker nodes cho phép K8s Scheduler phân bổ các Spark Executor pod lên các node khác nhau, mô phỏng chính xác cơ chế cô lập tài nguyên (CPU/RAM limits), scale-out `1 → 2 → 4` và thu hồi pod khi kill worker — chi phí 0 đồng và chủ động hoàn toàn khi demo.
  - *Nhược điểm:* Các worker vẫn chia sẻ chung băng thông SSD vật lý và CPU host; nhóm kiểm soát nhiễu đo bằng cách cố định CPU/RAM requests & limits cho từng executor và tạm scale Trino/Superset về `0` replica khi chạy benchmark Spark.

---

## ADR-02: Dùng Kubernetes Job / CronJob cho Ingestion thay vì Apache Airflow
- **Bối cảnh:** Kiến trúc tham chiếu của đề bài cho phép lựa chọn `Airflow / Download Jobs`. Dữ liệu NOAA ISD là dữ liệu lịch sử theo năm (`2000–2025`), không yêu cầu điều phối DAG phức tạp hàng trăm tác vụ phụ thuộc nhau theo từng phút.
- **Quyết định:** Sử dụng **Kubernetes Job / CronJob** đóng gói container Python (`ingestion/Dockerfile` + `download_noaa.py`) để kéo dữ liệu hàng loạt và đồng bộ định kỳ, thay vì dựng cụm Apache Airflow (Webserver + Scheduler + Triggerer + Worker + Metadata DB).
- **Lý do & Đánh đổi:**
  - *Tiết kiệm tài nguyên:* Airflow tiêu tốn thêm **4–6 GB RAM** chỉ để chạy hệ thống điều phối trên K8s. Loại bỏ Airflow giúp nhường tối đa RAM quý giá trên cụm 16–18 GB cho Spark Executors, Iceberg và Trino.
  - *Tái lập dễ dàng:* Chỉ cần `kubectl apply -f k8s/ingestion/job.yaml` với tham số năm cần tải là chạy tái lập được ngay.
  - *Đánh đổi:* Không có giao diện đồ họa quản lý lịch sử chạy DAG như Airflow; bù lại có thể theo dõi trạng thái job, retry tự động (`backoffLimit`) và log trực tiếp bằng `kubectl logs`.

---

## ADR-03: MinIO Object Storage làm Tầng Lưu trữ Phân tán Thống nhất (S3A)
- **Bối cảnh:** Hệ thống cần lưu trữ song song: (1) Dữ liệu thô bất biến (Immutable Raw Archives), (2) Plain Parquet cho thí nghiệm so sánh định dạng, và (3) Data Warehouse của Apache Iceberg.
- **Quyết định:** Triển khai **MinIO** trên Kubernetes cung cấp chuẩn giao diện **Amazon S3 API (`s3a://`)** với 3 bucket tách biệt: `raw`, `warehouse`, `benchmarks`.
- **Lý do & Đánh đổi:**
  - *Tách rời Compute và Storage:* Cho phép Spark và Trino scale số lượng worker độc lập với dữ liệu, dễ dàng đọc ghi từ mọi pod trong namespace `noaa-platform` mà không phụ thuộc host-path cục bộ của từng pod.
  - *Nhẹ và chuẩn công nghiệp hơn HDFS:* Trong môi trường K8s hiện đại, MinIO nhẹ hơn nhiều so với NameNode/DataNode của HDFS, hỗ trợ sẵn đường dẫn S3A gốc cho cả Spark, Iceberg REST Catalog và Trino.

---

## ADR-04: Apache Iceberg + Iceberg REST Catalog (PostgreSQL) thay cho Plain Parquet & Hive Metastore
- **Bối cảnh:** Chủ đề 6 yêu cầu định dạng bảng Data Lake hiện đại (`Iceberg`), so sánh hiệu năng `Raw vs Parquet vs Iceberg` và đánh giá chiến lược phân vùng (`Partitioning`).
- **Quyết định:** Sử dụng **Apache Iceberg (`tabulario/iceberg-rest:1.6.0` + `postgres:16-alpine`)** thay cho Hive Metastore (HMS) truyền thống.
- **Lý do & Đánh đổi:**
  - *Tại sao chọn Iceberg thay cho Plain Parquet:*
    - Hỗ trợ **Hidden Partitioning** (`year/month`, `truncate(2, geohash_4)`): người dùng truy vấn theo `observation_ts` hoặc `geohash_4` vẫn tự động cắt tỉa phân vùng (Partition Pruning) mà không phải viết điều kiện lọc rườm rà theo cột vật lý.
    - Metadata cấp file (Manifest list / Manifest files + min/max column statistics) giúp Trino và Spark bỏ qua (skip) hàng loạt file không chứa dải giá trị cần tìm, giảm mạnh I/O so với listing thư mục trên S3 của Plain Parquet.
    - Hỗ trợ **ACID transactions, Snapshot Isolation & Schema Evolution** cho phép ghi bảng an toàn ngay cả khi có executor lỗi giữa chừng (Fault Tolerance).
  - *Tại sao chọn Iceberg REST Catalog + PostgreSQL thay cho Hive Metastore:*
    - REST Catalog gọn nhẹ (~200–300 MB RAM) hơn nhiều so với JVM Hive Metastore (~1–1.5 GB RAM + Hadoop XML configs), đồng bộ tức thì và ít xung đột phiên bản giữa **Spark 3.5** và **Trino 464**.

---

## ADR-05: Apache Spark 3.5 chạy Native trên Kubernetes (`spark-submit --master k8s://`)
- **Bối cảnh:** Cần thực thi ETL nặng (parse chuỗi phức hợp NOAA, chuẩn hóa đơn vị, Broadcast Join trạm đo), tính toán aggregation theo mùa/dị thường, và chạy thí nghiệm Scale-out (`1 → 2 → 4` workers) + Kill executor.
- **Quyết định:** Dùng **Apache Spark 3.5.3 (PySpark) chạy Native trên Kubernetes** (kết hợp ServiceAccount RBAC cho phép Driver pod tự xin cấp phát Executor pods từ API Server của K8s), thay vì Spark Standalone hay cài Spark Operator nặng nề.
- **Lý do & Đánh đổi:**
  - Đổi số lượng worker từ `1 → 2 → 4` trong script benchmark chỉ bằng tham số `--conf spark.executor.instances=N` (kèm `spark.dynamicAllocation.enabled=false`).
  - Dễ dàng thực hiện **Experiment 5 (Fault Tolerance)**: dùng `kubectl delete pod <spark-exec-pod>` ngay giữa lúc stage nặng đang chạy, quan sát Driver phát hiện mất executor, tự xin pod thay thế hoặc chạy lại task bị mất trên các executor còn lại mà dữ liệu Iceberg không bị trùng lặp (nhờ cơ chế commit nguyên tử của Iceberg).

---

## ADR-06: Trino (Distributed SQL) + Apache Superset làm Tầng Serving & BI
- **Bối cảnh:** Cần phục vụ 5 truy vấn phân tích Spatio-Temporal quét lượng dữ liệu lớn, trích xuất `EXPLAIN ANALYZE` cho benchmark Partitioning, và trực quan hóa bản đồ toàn cầu.
- **Quyết định:** Kết hợp **Trino 464** (làm SQL OLAP Engine kết nối trực tiếp Iceberg REST Catalog) và **Apache Superset 4.0.2** (kết nối qua SQLAlchemy `trino://`).
- **Lý do & Đánh đổi:**
  - Trino đọc thẳng bảng Iceberg qua REST Catalog mà không cần bước đồng bộ/nạp dữ liệu sang hệ quản trị khác (như ClickHouse), giữ kiến trúc gọn, không nhân đôi dung lượng lưu trữ.
  - Superset hỗ trợ mạnh các biểu đồ **Deck.gl Scatterplot / GeoJSON / Heatmap** cho bài toán *Spatio-Temporal visualization* (bắt buộc trong đề bài).

---

## ADR-07: Chiến lược Tải Archive theo Năm (`.tar.gz`) & Gom cụm Raw CSV
- **Bối cảnh:** Kho lưu trữ NOAA ISD Global Hourly chia dữ liệu mỗi năm thành **~13.000 file CSV nhỏ rời rạc theo từng trạm**. Nếu script ingestion gửi 13.000 HTTP request/năm rồi ghi 13.000 file tí hon lên MinIO sẽ gặp 2 vấn đề lớn: tải cực chậm và tạo ra hàng trăm nghìn **small files** làm Spark/MinIO nghẽn cổ chai ở bước đọc Raw.
- **Quyết định:**
  1. Ingestion Job tải file nén tổng hợp theo năm (`https://www.ncei.noaa.gov/data/global-hourly/archive/csv/<YYYY>.tar.gz`, ~2–3 GB/năm) lưu nguyên vẹn vào `s3a://raw/noaa/archives/` (đảm bảo **Immutable Raw Layer**).
  2. Song song trong pipeline ingestion, giải nén stream ngay trên bộ nhớ và **gom cụm (consolidate) thành các file `.csv.gz` kích thước ~64–128 MB/file** tại `s3a://raw/noaa/csv/year=<YYYY>/`.
- **Lý do & Đánh đổi:**
  - Giảm thời gian tải xuống hàng chục lần (1 HTTP stream thay vì 13.000 requests/năm).
  - Vẫn bảo toàn 100% dữ liệu thô gốc chưa làm sạch để Spark đọc trực tiếp khi chạy **Experiment 1 (Raw CSV vs Parquet vs Iceberg)** một cách công bằng, tránh lỗi OOM hoặc nghẽn listing S3 với hàng trăm nghìn file vài KB.
