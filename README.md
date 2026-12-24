# Banking Anti-Money Laundering (AML) Open Lakehouse

An end-to-end **Open Lakehouse** for high-volume inter-bank AML transaction analytics built with **Apache Spark 3.5, Apache Iceberg, Silo (S3/MinIO), Iceberg REST Catalog, and Trino 467** on Docker Compose.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        RAW["IBM AML CSV<br/>(Real Kaggle HI-Medium /<br/>500k Synthetic Generator)"]
        FX["FX Reference Rates<br/>(15 Currencies -> USD)"]
    end

    subgraph Storage["S3-Compatible Object Storage (Silo / MinIO)"]
        B_RAW["s3://raw-data/aml/<br/>&amp; reference/"]
        B_WH["s3://warehouse/<br/>(Iceberg Parquet + ZSTD)"]
    end

    subgraph Catalog["Metadata Catalog"]
        REST["Iceberg REST Catalog<br/>(tabulario/iceberg-rest:1.6.0)"]
    end

    subgraph Compute["Apache Spark 3.5.3 (Medallion &amp; Maintenance)"]
        BRONZE["Bronze Layer<br/>aml_transactions_raw<br/>fx_rates_raw"]
        SILVER["Silver Layer<br/>aml_transactions_clean<br/>aml_transactions_quarantine"]
        GOLD["Gold Layer<br/>daily_bank_cashflow<br/>high_risk_accounts<br/>payment_channel_risk"]
        MAINT["Iceberg Governance<br/>Schema Evolution / ACID Merge /<br/>Time Travel Rollback / Compaction"]
    end

    subgraph Serving["Interactive SQL Engine"]
        TRINO["Trino 467<br/>(iceberg catalog)"]
    end

    RAW --> B_RAW
    FX --> B_RAW
    B_RAW --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    SILVER --> MAINT
    BRONZE <--> B_WH
    SILVER <--> B_WH
    GOLD <--> B_WH
    Compute <--> REST
    REST <--> TRINO
    B_WH --> TRINO
```

---

## Key Capabilities

1. **IBM AML Schema Resilience (Duplicate `Account` Column Fix):**
   - Raw IBM AML CSVs ship with two identically named `Account` headers (`Timestamp,From Bank,Account,To Bank,Account,...`), which triggers `AnalysisException: Reference 'Account' is ambiguous` under default Spark schema inference.
   - [spark_jobs/common/schemas.py](spark_jobs/common/schemas.py) enforces an explicit positional `StructType` mapping them cleanly to `from_account` and `to_account` with zero inference overhead.
2. **Medallion Architecture & Quarantine Pattern (Zero Silent Drops):**
   - **Bronze (`lakehouse.bronze`):** Preserves 100% of raw records with technical lineage (`_ingested_at`, `_source_file`, `_batch_id`) and Iceberg Hidden Partitioning (`days(parsed_ts)`).
   - **Silver (`lakehouse.silver`):** Normalizes 15 currencies to USD via broadcast FX joins, generates deterministic SHA-256 `transaction_id` keys, deduplicates keeping the latest `_ingested_at`, and routes every record violating any of 8 DQ rules to `aml_transactions_quarantine` with an explicit `rejection_reason`.
   - **Gold (`lakehouse.gold`):** Produces executive AML marts (`gold_daily_bank_cashflow`, `gold_high_risk_accounts` with `CRITICAL`/`HIGH`/`MEDIUM`/`LOW` risk tiers and fan-out metrics, and `gold_payment_channel_risk`). See [docs/data_dictionary.md](docs/data_dictionary.md) for full schemas.
3. **Apache Iceberg Banking Compliance Workflows (`spark_jobs/iceberg_compliance_demo.py`):**
   - **Schema Evolution:** Adds `compliance_status` and `audit_batch_id` via `ALTER TABLE ... ADD COLUMNS` without rewriting historical Parquet files.
   - **ACID Merge:** Applies a 100-record Compliance post-audit batch via atomic `MERGE INTO` and verifies the new snapshot.
   - **Time Travel & Audit Rollback:** Simulates an accidental +1,000 false-positive AML mislabeling incident (`5,786` → `6,786`), audits the delta via `VERSION AS OF`, executes `CALL lakehouse.system.rollback_to_snapshot(...)`, and verifies immediate ledger restoration (`5,786` AML rows / `480,086` total rows) across both Spark and Trino.
4. **Small Files Problem & Compaction Benchmark (`spark_jobs/benchmark_compaction.py`):**
   - Reproduces micro-batch small files (`376` Parquet files averaging `88 KB`), benchmarks 3 analytical AML queries on Trino (1 warm-up + 3 measured runs, median latency), runs Iceberg sort-compaction (`rewrite_data_files` sorted by `from_bank, transaction_ts` targeting 64 MB) + `expire_snapshots` + `remove_orphan_files`, and auto-generates [docs/benchmark_report.md](docs/benchmark_report.md).

---

## Observed Results (500k Synthetic IBM AML Dataset)

### Medallion Pipeline Verification (Queried via Trino)

| Layer & Table | Observed Rows | Notes |
| :--- | ---: | :--- |
| `iceberg.bronze.aml_transactions_raw` | `500,000` | 11 CSV chunks, 0 rows dropped |
| `iceberg.bronze.fx_rates_raw` | `15` | All 15 IBM AML currencies → USD |
| `iceberg.silver.aml_transactions_clean` | `480,086` | `0` DQ violations; `2,498` exact duplicates removed |
| `iceberg.silver.aml_transactions_quarantine` | `17,416` | `0` empty `rejection_reason` across 8 DQ rules |
| `iceberg.gold.gold_daily_bank_cashflow` | `15,000` | 10 days × 100 banks × 15 currencies |
| `iceberg.gold.gold_high_risk_accounts` | `743,534` | `2,444` CRITICAL, `6,241` HIGH, `72` MEDIUM, `734,777` LOW |
| `iceberg.gold.gold_payment_channel_risk` | `7` | Bitcoin AML rate `6.93%`, Cash `2.10%`, Wire `1.72%` |

### Small Files & Compaction Benchmark (Trino Median of 3 Measured Runs)

Full auto-generated report: [docs/benchmark_report.md](docs/benchmark_report.md).

| Metric / Trino Query | Before Compaction | After Compaction | Measured Impact |
| :--- | ---: | ---: | ---: |
| Data Files (`aml_benchmark.files`) | `376` files (`0.0865 MB` avg) | `10` files (`2.8301 MB` avg) | **-97.3% files (32.7x larger)** |
| Storage Footprint (`zstd` + sort) | `32.53 MB` (`4` snapshots) | `28.30 MB` (`1` snapshot) | **-13.0% storage** |
| **Q1:** Cashflow Scan (Partition + Sort Pruning) | `2.3399s` | `0.3641s` | **-84.4% (6.43x faster)** |
| **Q2:** AML Fan-out Detection (`COUNT(DISTINCT) >= 5`) | `6.2401s` | `4.8910s` | **-21.6% (1.28x faster)** |
| **Q3:** Cross-currency Channel Risk (`approx_percentile`) | `2.0092s` | `0.6298s` | **-68.7% (3.19x faster)** |

---

## Quick Start (`Makefile`)

### Prerequisites
- Docker & Docker Compose (8 GB+ host RAM recommended; full stack runs within **~5.5 GB** total `mem_limit`)
- Multi-arch compatible (`linux/amd64` and `linux/arm64`)

### 1. Bootstrap Environment & Start Stack
```bash
cp .env.example .env
make up
```
*(Optional: run `make smoke-test` to verify Spark → Iceberg/Silo → Trino end-to-end connectivity.)*

### 2. Run Quick End-to-End Flow (500k Synthetic Dataset)
```bash
make prepare-sample-data   # Generates 500k IBM AML rows (~4% anomalies) & uploads to MinIO/Silo
make run-medallion         # Runs Bronze -> Silver (with Quarantine) -> Gold
make run-iceberg-demos     # Runs Schema Evolution, ACID Merge, Time Travel & Audit Rollback
make run-benchmark         # Runs Small Files vs. Compaction benchmark & updates docs/benchmark_report.md
```

### 3. Run on Full Kaggle IBM AML Dataset (`HI-Medium_Trans.csv`, ~31M rows)
1. Download `HI-Medium_Trans.csv` (or `HI-Small_Trans.csv`) from Kaggle (`ealtman2019/ibm-transactions-for-anti-money-laundering-aml`) into `data/raw/`, **or** set `KAGGLE_USERNAME` and `KAGGLE_KEY` in `.env`.
2. Stream-chunk & upload to MinIO/Silo, then run the exact same pipeline:
```bash
make prepare-real-data
make run-medallion
make run-benchmark
```

### 4. Tests, Lint & Teardown
```bash
make test    # Runs pytest unit test suite on local SparkSession (6/6 tests)
make lint    # Runs ruff check & ruff format --check
make down    # Stops containers and removes Docker volumes
```

---

## Engineering Trade-offs & Production Scaling

| Area | Local Portfolio Choice | Rationale | Production / Cloud Evolution |
| :--- | :--- | :--- | :--- |
| **Object Storage** | Silo (`pgsty/silo:RELEASE.2026-12-16T00-00-00Z`) | Upstream `minio/minio` community images were discontinued in late 2025; Silo is a drop-in, multi-arch (`amd64`/`arm64`) fork with full Web Console and active CVE patches. | Amazon S3 / GCS / ADLS Gen2 with lifecycle policies and KMS encryption. |
| **Iceberg Catalog** | `tabulario/iceberg-rest:1.6.0` (SQLite backend) | Lightweight REST Catalog protocol shared seamlessly by both Spark and Trino without Hive Metastore JVM bloat. | Apache Polaris, AWS Glue Iceberg REST endpoint, or Project Nessie backed by HA PostgreSQL. |
| **Spark Runtime** | Single-container `local[2]` (`mem_limit: 2560m`, `shuffle.partitions=16`) | Fits the entire 4-service stack inside 5.5 GB RAM on a laptop while avoiding default 200-partition small-file explosion. | Spark on Kubernetes / AWS EMR Serverless with dynamic allocation and AQE. |
| **Trino Engine** | Single-node coordinator+worker (`-Xmx1536m`, `mem_limit: 2048m`) | Instant federated SQL over Iceberg REST Catalog with native S3A/S3 filesystem (`fs.native-s3.enabled=true`). | Multi-node Trino cluster with autoscaling workers, Spill-to-Disk, and Ranger/OPA RBAC. |
| **Ingestion Mode** | Full-batch idempotent `createOrReplace()` + micro-batch benchmark simulation | Guarantees deterministic re-runs during local evaluation and CI verification. | Incremental partition `MERGE INTO` / Kafka + Spark Structured Streaming with scheduled Airflow/Dagster compaction DAGs. |

---

## Project Structure

```text
.
├── config/trino/                  # Trino JVM, memory, and Iceberg REST catalog configs
├── data/reference/                # Static 15-currency USD FX reference table
├── docker/spark/Dockerfile        # Apache Spark 3.5.3 + pre-baked Iceberg/S3A JARs + Python tools
├── docs/
│   ├── benchmark_report.md        # Auto-generated Trino & Iceberg Compaction benchmark report
│   └── data_dictionary.md         # Full Bronze, Silver, Quarantine, and Gold table schemas
├── scripts/
│   └── prepare_aml_data.py        # Dual-mode (synthetic / real streaming) IBM AML uploader
├── spark_jobs/
│   ├── common/                    # Centralized SparkSession factory & explicit IBM AML StructType
│   ├── bronze_ingest.py           # Raw ingestion with hidden partitioning
│   ├── silver_transform.py        # DQ validation, Quarantine routing, FX normalization, dedup
│   ├── gold_aggregate.py          # Daily cashflow, high-risk accounts, channel risk marts
│   ├── iceberg_compliance_demo.py # Schema Evolution, ACID Merge, Time Travel Rollback
│   ├── benchmark_compaction.py    # Small Files reproduction, Trino benchmark, Compaction
│   └── smoke_test.py              # Phase 1 Spark -> Iceberg -> Trino connectivity smoke test
├── tests/                         # PySpark unit tests (pytest)
├── docker-compose.yml             # 4-service stack + MinIO bucket init (<= 5.5 GB total RAM)
├── Makefile                       # Single CLI interface for all workflows
└── pyproject.toml                 # Ruff & Pytest configuration
```
