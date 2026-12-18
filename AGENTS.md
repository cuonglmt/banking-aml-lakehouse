# AGENTS.md — Quy tắc Kỹ thuật & Vận hành cho Data Engineering Repositories

Tài liệu này là bộ luật bắt buộc đối với mọi AI Coding Agent làm việc trên repository này. Mọi quyết định về kiến trúc, viết code, cấu hình Docker và kiểm thử đều phải tuân thủ nghiêm ngặt các quy tắc bên dưới song song với `PROJECT_SPEC.md`.

---

## 1. Nguyên tắc vận hành cốt lõi

1. **Đọc `PROJECT_SPEC.md` trước khi viết bất kỳ dòng code nào:** Hiểu rõ phạm vi của từng Phase, cấu trúc thư mục mục tiêu và Definition of Done (DoD).
2. **Thực thi chặt theo từng Phase (Phase-Gated Execution):**
   - Chỉ triển khai đúng phạm vi của Phase hiện tại. Không nhảy cóc sang Phase kế tiếp khi Phase hiện tại chưa được kiểm chứng thực tế.
   - Sau khi kết thúc một Phase, **bắt buộc** chạy kiểm chứng thực tế, báo cáo ngắn gọn kết quả (lệnh đã chạy, trạng thái pass/fail, các file đã tạo/sửa) rồi mới tiếp tục hoặc xin xác nhận.
3. **Trung thực tuyệt đối (Zero Fabrication):**
   - TUYỆT ĐỐI KHÔNG bịa đặt output terminal, số liệu benchmark Trino, thống kê file Iceberg hay kết quả `dbt test`/`pytest`.
   - Nếu gặp lỗi môi trường, thiếu dữ liệu hoặc lỗi OOM, phải báo thẳng nguyên nhân gốc rễ (root cause) và phương án sửa; không được comment out test hoặc hạ tiêu chuẩn kiểm thử chỉ để ép pass.
4. **Thay đổi tối giản & có chủ đích:** Không tự ý cài thêm thư viện ngoài spec, không tạo các file script rác/tạm rồi bỏ quên trong repo.

---

## 2. Tiêu chuẩn Docker, Multi-Arch & Kiểm soát RAM

### 2.1. Tương thích đa kiến trúc (`linux/amd64` & `linux/arm64`)
- **BẮT BUỘC** chỉ dùng các image chính thức hỗ trợ sẵn multi-arch (`postgres:16`, `minio/minio`, `minio/mc`, `apache/airflow`, `apache/spark`, `trinodb/trino`, `tabulario/iceberg-rest`, `metabase/metabase`).
- **TUYỆT ĐỐI KHÔNG** sử dụng các image legacy chỉ có `amd64` hoặc image bên thứ ba kém bảo trì (như `bitnami/spark` bản cũ dễ lỗi kiến trúc trên ARM64).
- **Ghim phiên bản cụ thể (Pinned Tags):** Cấm dùng tag `:latest` trong `docker-compose.yml` và `Dockerfile` để đảm bảo tái lập môi trường ổn định (tránh lệch phiên bản Spark/Iceberg JAR).
- **Khả năng chạy chéo hệ điều hành (Windows & Linux):**
  - Mọi file `.sh`, `Makefile`, `Dockerfile` phải dùng chuẩn kết thúc dòng **LF (`\n`)**, tuyệt đối không dùng CRLF (`\r\n`).
  - Không dùng đường dẫn tuyệt đối phụ thuộc máy cá nhân trong `volumes:`; chỉ dùng đường dẫn tương đối (`./...`).

### 2.2. Kiểm soát tài nguyên & Phòng chống OOM Killer
- Toàn bộ cụm dịch vụ trong một repo phải vận hành ổn định trong giới hạn **tối đa 6–8 GB RAM tổng**.
- Mọi service trong `docker-compose.yml` **bắt buộc** có `mem_limit` và `healthcheck` rõ ràng; các service phụ thuộc phải dùng `depends_on` kèm `condition: service_healthy`.
- Cấu hình bộ nhớ nội bộ ứng dụng phải nhỏ hơn `mem_limit` của container ít nhất 20–25% để chừa overhead cho OS/off-heap:
  - **Trino:** Cấu hình tường minh `-Xmx` trong `jvm.config` và `query.max-memory` / `query.max-memory-per-node` trong `config.properties` thấp hơn giới hạn container.
  - **Spark:** Cấu hình rõ `spark.driver.memory`, `spark.executor.memory` và `spark.sql.shuffle.partitions` hợp lý với quy mô cụm đơn (ví dụ 8–32 partitions thay vì mặc định 200 khi chạy local/Docker để tránh phình overhead và tạo Small Files ngoài ý muốn).
  - **Airflow:** Dùng `LocalExecutor`, giới hạn `AIRFLOW__CORE__PARALLELISM` và `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG` ở mức vừa phải (ví dụ 2–4).
  - **BI / Tool phụ trợ (Metabase, v.v.):** Tách vào `profiles: ["bi"]` để không ngốn RAM khi chạy pipeline cốt lõi hoặc CI.

### 2.3. Bảo mật cấu hình
- TUYỆT ĐỐI KHÔNG hardcode mật khẩu, Access Key, Secret Key hay Webhook URL trong code Python, SQL, `docker-compose.yml` hay `profiles.yml`.
- Mọi secret đều đọc từ biến môi trường (`.env`) và phải có file `.env.example` cập nhật đồng bộ với giá trị mẫu an toàn.

---

## 3. Tiêu chuẩn Code Python & PySpark

### 3.1. Python chung (Ingestion, Generator, Airflow, Scripts)
- Chuẩn **Python 3.11+**, bắt buộc có **Type Hints** đầy đủ cho tham số và giá trị trả về của mọi hàm public.
- Tuân thủ định dạng và lint của **Ruff** (`ruff check .` và `ruff format --check .` phải pass không còn lỗi).
- Dùng `logging` chuẩn với format có timestamp và mức độ log (`INFO`, `WARNING`, `ERROR`); không dùng `print()` rải rác trong code production (trừ báo cáo CLI có chủ đích).
- Dùng `pathlib.Path` thay cho ghép chuỗi đường dẫn; dùng `argparse` hoặc `click` cho mọi script CLI (nhận rõ các cờ như `--date`, `--mode`, `--rows`).
- Tách biệt rõ **business logic thuần (pure functions)** khỏi lớp I/O (kết nối DB/MinIO/API) để viết unit test `pytest` nhanh và độc lập.
- Mọi lời gọi kết nối mạng/DB quan trọng phải có xử lý ngoại lệ tường minh (`try/except` bắt đúng loại lỗi, không dùng bare `except:`).

### 3.2. PySpark & Apache Iceberg
- **Schema tường minh:** Luôn khai báo `StructType` rõ ràng khi đọc dữ liệu nguồn (CSV/JSON); tuyệt đối không dùng `inferSchema=True` trong pipeline production.
- **Tránh Anti-Patterns gây OOM:**
  - TUYỆT ĐỐI KHÔNG gọi `.collect()`, `.toPandas()` trên DataFrame lớn không giới hạn; chỉ dùng `.limit(N)` hoặc aggregate trước khi kéo về driver.
  - Ưu tiên dùng **Spark SQL built-in functions** (`pyspark.sql.functions`); cấm viết Python UDF cho các phép xử lý chuỗi/toán/ngày tháng thông thường.
  - Tránh lặp ghi từng dòng; luôn dùng thao tác tập hợp (set-based / batch DataFrame transformations).
- **Khả năng kiểm thử:** Mọi logic biến đổi Silver (làm sạch, quy đổi tỷ giá, phân loại Quarantine, khử trùng lặp) phải viết dưới dạng hàm nhận `DataFrame` và trả về `DataFrame` để chạy `pytest` trực tiếp trên local `SparkSession`.
- **Quản lý Session:** Tập trung toàn bộ cấu hình Spark + Iceberg REST Catalog + S3A/MinIO tại một module duy nhất (`spark_jobs/common/spark_session.py`), không lặp lại cấu hình rải rác ở từng job.

---

## 4. Tiêu chuẩn SQL (dbt Core, PostgreSQL & Trino)

- **Cấu trúc truy vấn sạch:** Luôn dùng **CTE (`WITH ...`)** đặt tên có nghĩa thay cho subquery lồng nhau nhiều cấp.
- **Tường minh cột:** TUYỆT ĐỐI KHÔNG dùng `SELECT *` trong tầng `marts` (dbt) hoặc tầng `gold` (Lakehouse); luôn liệt kê rõ tên cột và kiểu dữ liệu đầu ra.
- **Quy ước đặt tên (Naming Conventions):**
  - Toàn bộ tên bảng, tên cột dùng `snake_case` viết thường.
  - Chuẩn tiền tố dbt: `stg_<source>__<entity>`, `int_<entity>_<verb>`, `dim_<entity>`, `fct_<entity>`, `mart_<domain>_<metric>`.
  - Chuẩn tiền tố Lakehouse: namespace `bronze`, `silver`, `gold`; cột kỹ thuật hệ thống bắt đầu bằng dấu gạch dưới (`_ingested_at`, `_source_file`, `_batch_id`).
- **Xử lý thời gian & Null:** Mọi timestamp lưu và tính toán theo chuẩn **UTC**; chủ động xử lý chia cho 0 bằng `NULLIF(denominator, 0)` và xử lý null tường minh bằng `COALESCE`.
- **SQL Lint (Repo dbt):** File `.sqlfluff` phải được cấu hình đúng dialect (`postgres`/`bigquery`) và chạy pass `sqlfluff lint` trên toàn bộ `dbt_project/models/`.
- **Idempotent SQL:** Mọi câu lệnh DDL dùng `CREATE TABLE IF NOT EXISTS` hoặc `CREATE OR REPLACE`; mọi nạp dữ liệu tăng trưởng dùng `MERGE INTO` hoặc delete-insert theo phân vùng ngày (`dt` / `logical_date`).

---

## 5. Các bất biến kỹ thuật Data Engineering (DE Invariants)

1. **Idempotency là bắt buộc:** Chạy lại cùng một job/DAG cho cùng một `logical_date` hoặc cùng một batch đầu vào 2 lần liên tiếp phải cho ra **đúng một số lượng bản ghi và đúng một kết quả tổng hợp**, không phát sinh dữ liệu trùng lặp.
2. **Quarantine thay vì xóa âm thầm:** Mọi bản ghi vi phạm quy tắc chất lượng dữ liệu ở tầng Silver không được drop mất dấu; bắt buộc tách sang bảng `*_quarantine` kèm cột `rejection_reason` ghi rõ nguyên nhân.
3. **Không commit dữ liệu nặng lên Git:** `.gitignore` phải chặn toàn bộ `data/raw/*`, `*.parquet`, `*.csv` dung lượng lớn (trừ các bảng tham chiếu nhỏ trong `data/reference/`), `.env`, logs Airflow, `target/` của dbt, `spark-warehouse/`, và thư mục cache Python.
4. **Makefile là giao diện duy nhất:** Mọi thao tác dựng cụm, chạy pipeline, chạy demo, chạy benchmark, lint và test đều phải đóng gói thành target rõ ràng trong `Makefile`.

---

## 6. Giao thức tự kiểm chứng bắt buộc sau mỗi Phase (Mandatory Self-Verification)

Trước khi tuyên bố hoàn thành bất kỳ Phase nào, agent **BẮT BUỘC** tự chạy toàn bộ các bước kiểm chứng tương ứng và đối chiếu kết quả thực tế:

### Bước 1: Kiểm tra chất lượng mã nguồn (Static Checks)
- Chạy `ruff check .` (và `sqlfluff lint` đối với repo có dbt). Sửa sạch toàn bộ lỗi trước khi tiếp tục.
- Chạy `docker compose config -q` để xác nhận cú pháp YAML và biến môi trường hợp lệ.

### Bước 2: Kiểm tra hạ tầng & thực thi thực tế (Runtime Verification)
- Kiểm tra `docker compose ps` đảm bảo tất cả container cần thiết ở trạng thái `Up (healthy)` và không có container nào khởi động lại liên tục (`Restarting`) hoặc thoát với mã `137` (OOM Killed).
- Chạy thực tế lệnh `make` của Phase đó (ví dụ: chạy pipeline ingestion, chạy `dbt build`, chạy `spark-submit` tầng Medallion, chạy truy vấn xác minh từ Trino).
- Đối với tính năng **Idempotency**: Chạy lại đúng tác vụ đó lần thứ 2 trên cùng input/date và truy vấn `COUNT(*)` xác nhận số bản ghi **không đổi**.

### Bước 3: Kiểm tra Unit Tests & Data Quality Tests
- Chạy `pytest -v` và xác nhận 100% pass.
- Với repo Batch ELT: chạy `dbt build` (gồm cả `dbt test`) và xác nhận 0 error, 0 fail.
- Với repo Lakehouse: truy vấn thực tế trên **Trino** để xác nhận bảng ở `bronze`, `silver`, `gold` đều đọc được, bảng `clean` có 0 bản ghi vi phạm quy tắc, bảng `quarantine` có đầy đủ `rejection_reason`.

### Bước 4: Báo cáo kết thúc Phase (Phase Gate Report)
Mỗi lần hoàn tất một Phase, xuất bản báo cáo ngắn gọn gồm đúng 4 mục:
1. **Files created/modified:** Danh sách file chính đã tạo/cập nhật.
2. **Verification commands run:** Các lệnh kiểm chứng thực tế đã chạy.
3. **Observed results:** Số liệu/output thật ghi nhận được (số dòng nạp, số test pass, trạng thái container, thời gian chạy nếu là Phase Benchmark).
4. **Known risks / Next step:** Rủi ro còn tồn đọng (nếu có) và xác nhận sẵn sàng cho Phase kế tiếp.

---

## 7. Chuẩn tài liệu & Trình bày Portfolio (`README.md`)

- Đặt **Sơ đồ kiến trúc (Mermaid diagram)** ngay đầu `README.md`.
- Trình bày rõ mục **Engineering Trade-offs** (tại sao chọn công cụ/kiến trúc này, giới hạn hiện tại và cách mở rộng lên Cloud/Production).
- Ghi đầy đủ lệnh chạy nhanh từ đầu đến cuối qua `Makefile` (đảm bảo người chấm CV chỉ cần `cp .env.example .env && make up` là chạy được).
- Mọi con số đưa vào `README.md` và `docs/benchmark_report.md` phải là số liệu thật xuất ra từ lần chạy mới nhất của hệ thống.