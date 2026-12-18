# PROJECT SPECIFICATION: Banking Anti-Money Laundering (AML) Open Lakehouse

## 1. Vai trò & Mục tiêu
Bạn là Senior Data Engineer chuyên về Big Data & Lakehouse trong lĩnh vực Ngân hàng – Tài chính. Hãy xây dựng hoàn chỉnh một hệ thống Open Lakehouse theo kiến trúc Medallion (Bronze → Silver → Gold) sử dụng **PySpark, Apache Iceberg, MinIO và Trino** đóng gói trên Docker Compose.

Mục tiêu cốt lõi phục vụ portfolio phỏng vấn Data Engineer mảng Ngân hàng/Fintech:
1. Xử lý dữ liệu giao dịch chuyển khoản liên ngân hàng quy mô lớn (IBM Transactions for AML) với chất lượng dữ liệu chặt chẽ (Quarantine Pattern, chuẩn hóa đa ngoại tệ về USD, khử trùng lặp).
2. Demo kịch bản kiểm toán sổ cái thực tế bằng sức mạnh của Apache Iceberg: **Schema Evolution**, **ACID Merge** (hậu kiểm gắn cờ gian lận từ bộ phận Compliance) và **Time Travel / Rollback** (đối soát và khôi phục sổ cái khi cập nhật nhầm).
3. Thực thi bài thí nghiệm **Benchmark thực đo** cho bài toán Small Files Problem & Compaction trên Apache Iceberg, truy vấn đo độ trễ bằng Trino và tự động xuất báo cáo số liệu ra `docs/benchmark_report.md`.

## 2. Nguồn dữ liệu & Xử lý thực tế (IBM Transactions for AML)
- **Dataset mục tiêu:** Bộ dữ liệu **IBM Transactions for Anti Money Laundering (AML)** trên Kaggle (`ealtman2019/ibm-transactions-for-anti-money-laundering-aml`), ưu tiên file `HI-Small_Trans.csv` (~5 triệu dòng, ~470 MB để dev/test nhanh) hoặc `HI-Medium_Trans.csv` (~31 triệu dòng, ~3 GB để chạy Benchmark chuẩn CV).
- **Cảnh báo kỹ thuật quan trọng về Schema gốc của IBM AML:**
  File CSV gốc của IBM AML có **2 cột trùng tên `Account`**:
  `Timestamp, From Bank, Account, To Bank, Account, Amount Received, Receiving Currency, Amount Paid, Payment Currency, Payment Format, Is Laundering`
  Spark sẽ báo lỗi `AnalysisException: Reference 'Account' is ambiguous` nếu đọc mặc định với `header=true`. Khi ingest bằng PySpark, bắt buộc phải khai báo `StructType` tường minh (`from_account`, `to_account`) kèm `header=true` (hoặc đọc và đổi tên theo vị trí cột) để tránh lỗi trùng tên.
- **Yêu cầu script nạp dữ liệu đầu vào (`scripts/prepare_aml_data.py`):**
  Hỗ trợ linh hoạt 2 chế độ để pipeline luôn chạy kiểm chứng được ngay cả khi chưa tải file Kaggle:
  1. `--mode real --input-path data/raw/HI-Medium_Trans.csv`: Đọc file CSV thật từ thư mục local (hoặc tải qua Kaggle CLI nếu có biến môi trường `KAGGLE_USERNAME`/`KAGGLE_KEY`), chia thành các lô (chunks) theo ngày và đẩy lên bucket `raw-data` trên MinIO.
  2. `--mode synthetic --rows 500000`: Tự sinh dữ liệu giả lập chuẩn 100% schema IBM AML (gồm cả cột `Account` trùng tên, đủ 15 loại ngoại tệ như US Dollar, Euro, Yuan, Yen, UK Pound, Bitcoin..., nhiều kênh thanh toán Wire/ACH/Cheque/Credit Card/Cash/Bitcoin) và **cố tình tiêm ~3–5% bản ghi bẩn** (số tiền âm/bằng 0, thiếu tài khoản, tiền tệ lạ, trùng lặp bản ghi, timestamp sai định dạng) để kiểm thử toàn diện quy trình Quarantine và CI test.

## 3. Tech Stack & Ràng buộc hạ tầng
- **Object Storage:** MinIO (tương thích S3, dùng container init `minio/mc` tự động tạo 2 bucket: `raw-data` và `warehouse`).
- **Catalog:** Iceberg REST Catalog (`tabulario/iceberg-rest`, dùng `S3FileIO` kết nối trực tiếp tới MinIO).
- **Compute Engine:** Apache Spark 3.5 (`apache/spark` image chính thức, build `docker/spark/Dockerfile` tải sẵn JAR `iceberg-spark-runtime-3.5_2.12` và `iceberg-aws-bundle` / `hadoop-aws` để tránh tải lại mỗi lần submit job).
- **Query Engine:** Trino (`trinodb/trino`) cấu hình kết nối tới đúng Iceberg REST Catalog + MinIO của Spark.
- **Ràng buộc bắt buộc:**
  - Chỉ sử dụng các Docker image chính thức hỗ trợ đa kiến trúc (`linux/amd64` và `linux/arm64`).
  - Thiết lập giới hạn RAM (`mem_limit`), Spark driver/executor memory và Trino JVM `-Xmx` hợp lý trong `docker-compose.yml` để toàn cụm chạy mượt trên máy 8–12 GB RAM mà không bị OOM Killer.
  - Quản lý cấu hình/secret qua `.env` và cung cấp sẵn `.env.example`.
  - Cung cấp `Makefile` với các target chuẩn: `make up`, `make down`, `make prepare-sample-data`, `make prepare-real-data`, `make run-medallion`, `make run-iceberg-demos`, `make run-benchmark`, `make test`, `make lint`.

## 4. Cấu trúc thư mục mục tiêu
- `docker-compose.yml`, `.env.example`, `Makefile`, `README.md`
- `docker/spark/Dockerfile` — Spark 3.5 image cài sẵn Iceberg & AWS/MinIO JARs + Python dependencies (`trino`, `pytest`, `ruff`).
- `config/trino/` — `catalog/iceberg.properties`, `jvm.config`, `config.properties`.
- `data/reference/fx_rates_usd.csv` — Bảng tỷ giá tham chiếu quy đổi 15 loại tiền tệ trong IBM AML về USD.
- `scripts/prepare_aml_data.py` — Script chuẩn bị dữ liệu (hỗ trợ cả file thật từ Kaggle và chế độ synthetic để test nhanh) và upload lên MinIO `s3://raw-data/aml/`.
- `spark_jobs/`
  - `common/spark_session.py` — Khởi tạo `SparkSession` chuẩn hóa kết nối Iceberg REST Catalog + MinIO (`catalog = lakehouse`).
  - `common/schemas.py` — Định nghĩa `StructType` tường minh xử lý lỗi trùng cột `Account` của IBM AML.
  - `bronze_ingest.py` — Nạp dữ liệu thô giao dịch và bảng tỷ giá `fx_rates` vào tầng Bronze.
  - `silver_transform.py` — Chuẩn hóa, quy đổi USD, khử trùng lặp, tách bản ghi lỗi sang bảng Quarantine.
  - `gold_aggregate.py` — Tạo các bảng báo cáo dòng tiền ngân hàng và phát hiện tài khoản rủi ro AML.
  - `iceberg_compliance_demo.py` — Demo Schema Evolution, ACID Merge hậu kiểm Compliance, Time Travel đối soát và Rollback.
  - `benchmark_compaction.py` — Tái hiện Small Files Problem, đo truy vấn Trino trước/sau Compaction & Expire Snapshots, xuất báo cáo Markdown.
- `tests/` — Unit tests (`pytest`) kiểm thử logic làm sạch, quy đổi tỷ giá, phân loại Quarantine và khử trùng lặp trên PySpark DataFrame.
- `docs/` — Sơ đồ kiến trúc Lakehouse, mô tả Data Dictionary và file `benchmark_report.md` tự sinh ra sau khi chạy benchmark.

## 5. Yêu cầu kỹ thuật chi tiết

### 5.1. Kiến trúc Medallion trên Apache Iceberg (Catalog `lakehouse`)
1. **Tầng Bronze (`lakehouse.bronze.aml_transactions_raw`, `lakehouse.bronze.fx_rates_raw`):**
   - Đọc dữ liệu từ `s3a://raw-data/aml/` bằng schema tường minh đổi tên 2 cột `Account` thành `from_account` và `to_account`.
   - Giữ nguyên toàn bộ dữ liệu gốc ở dạng raw (không drop dòng bẩn), bổ sung cột metadata: `_ingested_at` (timestamp), `_source_file` (string), `_batch_id` (string).
   - Áp dụng **Hidden Partitioning** theo tháng/ngày của thời gian giao dịch (`days(parsed_ts)` hoặc `months(parsed_ts)` tùy dải ngày dữ liệu).

2. **Tầng Silver (`lakehouse.silver.aml_transactions_clean` & `lakehouse.silver.aml_transactions_quarantine`):**
   - **Chuẩn hóa & Làm giàu dữ liệu:**
     - Parse `timestamp` chuẩn kiểu `TIMESTAMP` (định dạng IBM AML: `yyyy/MM/dd HH:mm`).
     - Sinh khóa định danh giao dịch `transaction_id` bằng hàm băm `sha2` trên tổ hợp khóa tự nhiên (`transaction_ts`, `from_bank`, `from_account`, `to_bank`, `to_account`, `amount_paid`, `payment_currency`, `payment_format`).
     - Join bảng `fx_rates_raw` để quy đổi `amount_paid` và `amount_received` sang `amount_paid_usd`, `amount_received_usd`.
     - Bổ sung cờ nghiệp vụ: `is_cross_bank` (`from_bank != to_bank`), `is_cross_currency` (`payment_currency != receiving_currency`), `is_laundering` (boolean).
   - **Quy tắc Data Quality & Quarantine Pattern:**
     - Áp dụng kiểm tra: `transaction_ts IS NOT NULL`, `amount_paid > 0`, `amount_received > 0`, `from_account` và `to_account` không rỗng, `payment_currency` và `receiving_currency` khớp danh mục tỷ giá hợp lệ, `payment_format` nằm trong tập kênh thanh toán hợp lệ.
     - Toàn bộ bản ghi vi phạm phải được định tuyến sang `lakehouse.silver.aml_transactions_quarantine` kèm cột `rejection_reason` liệt kê chính xác lý do vi phạm (không được âm thầm xóa dữ liệu).
   - **Khử trùng lặp & Lưu trữ tối ưu:**
     - Khử trùng lặp theo `transaction_id` (giữ bản ghi mới nhất theo `_ingested_at`).
     - Ghi bảng `aml_transactions_clean` dưới dạng Iceberg nén Parquet `zstd`, phân vùng theo `days(transaction_ts)`.

3. **Tầng Gold (`lakehouse.gold.*`):**
   - `gold_daily_bank_cashflow`: Tổng hợp theo `transaction_date`, `bank_id`, `currency` gồm: tổng tiền vào/ra (`total_inflow_usd`, `total_outflow_usd`, `net_flow_usd`), tổng số giao dịch, số giao dịch xuyên ngân hàng (`cross_bank_tx_count`), tỷ lệ giao dịch bị gắn cờ AML.
   - `gold_high_risk_accounts`: Hồ sơ rủi ro theo từng tài khoản (`bank_id`, `account_id`): tổng số giao dịch đi/đến, tổng giá trị chuyển khoản USD, số đối tác duy nhất nhận tiền (`unique_recipients` — chỉ báo mô hình phân tán tiền fan-out), số lượng giao dịch chéo tiền tệ, số giao dịch xác nhận rửa tiền (`confirmed_aml_count`), phân hạng mức rủi ro (`risk_tier`: LOW / MEDIUM / HIGH / CRITICAL).
   - `gold_payment_channel_risk`: Thống kê theo kênh thanh toán (`payment_format`: Wire, ACH, Cheque, Credit Card, Cash, Bitcoin, Reinvestment): tổng khối lượng USD, giá trị giao dịch trung bình, tỷ lệ phát sinh rửa tiền (`aml_rate_pct`).

### 5.2. Demo tính năng cốt lõi Apache Iceberg theo kịch bản Ngân hàng (`spark_jobs/iceberg_compliance_demo.py`)
Viết script chạy tự động và in bảng đối chiếu kết quả rõ ràng cho 3 kịch bản:
1. **Schema Evolution:** Thực thi `ALTER TABLE lakehouse.silver.aml_transactions_clean ADD COLUMNS (compliance_status STRING, audit_batch_id STRING)` mà không phải ghi lại toàn bộ dữ liệu cũ; kiểm chứng bản ghi cũ trả về `NULL` và bản ghi cập nhật mới nhận giá trị bình thường.
2. **ACID Merge (Hậu kiểm Compliance):** Tạo một batch cập nhật giả lập từ đội Compliance xác nhận 100 giao dịch đáng ngờ (`is_laundering = true`, `compliance_status = 'CONFIRMED_AML'`), dùng lệnh `MERGE INTO` cập nhật nguyên tử vào bảng Silver và truy vấn bảng metadata `lakehouse.silver.aml_transactions_clean.snapshots` để kiểm chứng snapshot mới.
3. **Time Travel & Audit Rollback:** Giả lập một sự cố vận hành (cập nhật nhầm hàng loạt giao dịch sạch thành `CONFIRMED_AML`), dùng Time Travel (`VERSION AS OF <snapshot_id>`) đối chiếu số lượng giao dịch AML giữa bản sổ cái trước và sau sự cố, sau đó gọi `CALL lakehouse.system.rollback_to_snapshot(...)` để khôi phục bảng về trạng thái chuẩn trước sự cố và xác nhận số liệu khớp 100%.

### 5.3. Bài toán Benchmark: Small Files Problem & Compaction (`spark_jobs/benchmark_compaction.py`)
Viết script tự động kết hợp **PySpark** và **Trino** (`trino-python-client`) thực hiện quy trình đo đạc khoa học:
1. Tạo bảng Iceberg kiểm thử `lakehouse.silver.aml_benchmark`, giả lập luồng nạp micro-batch liên tục trong ngày của ngân hàng để cố tình tạo ra **tối thiểu 300–500 file Parquet nhỏ** (vài trăm KB mỗi file) trên MinIO.
2. Thu thập thống kê file trước tối ưu từ bảng hệ thống `lakehouse.silver.aml_benchmark.files` (tổng số file, kích thước file trung bình MB, tổng dung lượng lưu trữ).
3. Chạy 3 câu truy vấn phân tích ngân hàng trên **Trino** (mỗi câu chạy 1 lần warm-up + 3 lần đo lấy trung vị thời gian phản hồi tính bằng giây):
   - **Query 1 (Cashflow Scan):** Tính tổng `amount_paid_usd` và số giao dịch theo `from_bank`, `payment_currency` trong một khoảng ngày cụ thể.
   - **Query 2 (AML Fan-out Detection):** Tìm Top 20 cặp `(from_bank, from_account)` có tổng chuyển khoản USD lớn nhất và có từ 5 tài khoản nhận khác nhau trở lên (`COUNT(DISTINCT to_account) >= 5`).
   - **Query 3 (Cross-currency Channel Risk):** Tính giá trị trung bình, phân vị thứ 95 (`approx_percentile`) của `amount_paid_usd` và tỷ lệ AML theo từng `payment_format` cho các giao dịch đa ngoại tệ.
4. Thực thi bảo trì tối ưu bảng Iceberg:
   - `CALL lakehouse.system.rewrite_data_files(table => 'silver.aml_benchmark', strategy => 'sort', sort_order => 'from_bank ASC NULLS LAST, transaction_ts ASC NULLS LAST', options => map('target-file-size-bytes', '67108864'))` (gom file mục tiêu 64 MB và sắp xếp dữ liệu để tối ưu Min/Max Pruning trên Trino).
   - `CALL lakehouse.system.expire_snapshots(...)` và `CALL lakehouse.system.remove_orphan_files(...)`.
5. Thu thập lại thống kê file từ `.files` và chạy lại đúng 3 câu truy vấn trên **Trino**.
6. Tự động sinh báo cáo bảng so sánh chi tiết (Trước Compaction vs Sau Compaction: Số lượng file, Kích thước file TB, Thời gian từng Query trên Trino, % tốc độ cải thiện) ghi ra file `docs/benchmark_report.md`.

## 6. Lộ trình thực thi từng giai đoạn
Thực hiện tuần tự từng Phase. Sau mỗi Phase, tự chạy lệnh kiểm chứng thực tế trong Docker và đảm bảo pass 100% trước khi sang Phase kế tiếp:
- **Phase 1:** Dựng hạ tầng Docker Compose (MinIO, Iceberg REST Catalog, Spark custom image, Trino), `Makefile`, `.env.example`. Kiểm chứng Spark ghi thành công 1 bảng Iceberg mẫu vào MinIO và Trino truy vấn đọc lại được ngay lập tức.
- **Phase 2:** Tạo `data/reference/fx_rates_usd.csv`, viết `scripts/prepare_aml_data.py` (cả 2 chế độ `synthetic` và `real`) và hoàn thiện toàn bộ pipeline Medallion (`bronze_ingest.py`, `silver_transform.py` với Quarantine, `gold_aggregate.py`). Chạy kiểm chứng thành công trên tập synthetic 500k dòng.
- **Phase 3:** Viết bộ unit tests `pytest` trong `tests/` cho các hàm biến đổi PySpark (kiểm tra xử lý trùng cột `Account`, quy đổi FX, định tuyến Quarantine, khử trùng lặp) và hoàn thiện script `spark_jobs/iceberg_compliance_demo.py`.
- **Phase 4:** Triển khai và chạy `spark_jobs/benchmark_compaction.py`, xác nhận Trino thực thi cả 3 câu query ổn định và tự động xuất file `docs/benchmark_report.md` có số liệu cải thiện rõ ràng.
- **Phase 5:** Hoàn thiện `README.md` chuẩn portfolio kèm sơ đồ kiến trúc (Mermaid), giải thích nghiệp vụ AML & Data Modeling, hướng dẫn chạy bằng `Makefile` cho cả chế độ test nhanh (`synthetic`) và chạy full dataset Kaggle (`HI-Medium`), và nhúng bảng kết quả Benchmark thực đo.

## 7. Tiêu chí nghiệm thu (Definition of Done)
1. `make up` khởi động khỏe mạnh toàn bộ 4 thành phần (MinIO, Iceberg REST Catalog, Spark, Trino) không gặp lỗi OOM hay xung đột phiên bản JAR.
2. Đọc thành công file CSV chuẩn định dạng IBM AML có 2 cột trùng tên `Account` mà không lỗi schema.
3. Trino truy vấn thành công tất cả các bảng trong 3 namespace `bronze`, `silver`, `gold`; bảng `aml_transactions_clean` có 0 bản ghi vi phạm quy tắc chất lượng và bảng `aml_transactions_quarantine` ghi đầy đủ cột `rejection_reason`.
4. `iceberg_compliance_demo.py` chạy trọn vẹn 3 kịch bản (Schema Evolution, ACID Merge, Time Travel Rollback) và kiểm chứng số lượng bản ghi khớp sau khi rollback.
5. `docs/benchmark_report.md` được tạo tự động với số liệu đo thực tế từ Trino và Iceberg `.files` metadata.
6. Toàn bộ `pytest` và `ruff` pass 100%.