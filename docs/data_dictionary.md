# Data Dictionary — Banking AML Open Lakehouse

All tables reside in Apache Iceberg catalog `lakehouse` (Spark) / `iceberg` (Trino), stored as Parquet (`zstd`) on S3-compatible object storage (`s3://warehouse/`). All timestamps are stored in **UTC**.

---

## 1. Bronze Layer (`lakehouse.bronze`)

### `bronze.aml_transactions_raw`
Raw IBM AML transactions ingested with explicit positional `StructType` (resolving the duplicate `Account` header column into `from_account` and `to_account`). Zero rows are dropped at Bronze. Partitioned via Iceberg Hidden Partitioning: `days(parsed_ts)`.

| Column | Type | Description |
| :--- | :--- | :--- |
| `raw_timestamp` | `STRING` | Unmodified transaction timestamp string from source CSV (`yyyy/MM/dd HH:mm` or malformed). |
| `from_bank` | `STRING` | Originating bank identifier. |
| `from_account` | `STRING` | Originating account identifier (1st `Account` column in IBM AML CSV). |
| `to_bank` | `STRING` | Beneficiary bank identifier. |
| `to_account` | `STRING` | Beneficiary account identifier (2nd `Account` column in IBM AML CSV). |
| `amount_received` | `DOUBLE` | Raw credited amount in `receiving_currency`. |
| `receiving_currency` | `STRING` | Currency name of received funds (15 IBM AML currencies or invalid value). |
| `amount_paid` | `DOUBLE` | Raw debited amount in `payment_currency`. |
| `payment_currency` | `STRING` | Currency name of paid funds. |
| `payment_format` | `STRING` | Payment rail (`Wire`, `ACH`, `Cheque`, `Credit Card`, `Cash`, `Bitcoin`, `Reinvestment`). |
| `is_laundering` | `INT` | Raw ground-truth AML label (`0` = clean, `1` = laundering). |
| `parsed_ts` | `TIMESTAMP` | Parsed UTC timestamp (`NULL` if malformed), used for `days(parsed_ts)` hidden partitioning. |
| `_ingested_at` | `TIMESTAMP` | UTC timestamp when Spark ingested the record. |
| `_source_file` | `STRING` | Source S3A URI (`input_file_name()`). |
| `_batch_id` | `STRING` | Ingestion batch identifier. |

### `bronze.fx_rates_raw`
Static reference table mapping all 15 IBM AML currency names to USD exchange rates.

| Column | Type | Description |
| :--- | :--- | :--- |
| `currency_name` | `STRING` | Exact IBM AML currency string (e.g., `US Dollar`, `Euro`, `Bitcoin`). |
| `currency_code` | `STRING` | ISO-4217 / ticker code (`USD`, `EUR`, `BTC`, etc.). |
| `rate_to_usd` | `DOUBLE` | Conversion multiplier to USD. |
| `effective_date` | `DATE` | Effective reference date (`2022-09-01`). |
| `_ingested_at`, `_source_file`, `_batch_id` | metadata | Technical ingestion audit columns. |

---

## 2. Silver Layer (`lakehouse.silver`)

### `silver.aml_transactions_clean`
Validated, USD-normalized, enriched, and deduplicated ledger table (`days(transaction_ts)` hidden partitioning, Parquet `zstd`). Guarantees **0** DQ rule violations.

| Column | Type | Description |
| :--- | :--- | :--- |
| `transaction_id` | `STRING` | Deterministic SHA-256 hash of natural key `(transaction_ts, from_bank, from_account, to_bank, to_account, amount_paid, payment_currency, payment_format)`. |
| `transaction_ts` | `TIMESTAMP` | Validated UTC transaction timestamp. |
| `from_bank`, `from_account` | `STRING` | Trimmed non-empty originating bank & account IDs. |
| `to_bank`, `to_account` | `STRING` | Trimmed non-empty beneficiary bank & account IDs. |
| `amount_received`, `receiving_currency`, `amount_received_usd` | `DOUBLE / STRING` | Positive received amount, validated currency, and USD-normalized value (2 decimals). |
| `amount_paid`, `payment_currency`, `amount_paid_usd` | `DOUBLE / STRING` | Positive paid amount, validated currency, and USD-normalized value (2 decimals). |
| `payment_format` | `STRING` | Validated payment rail. |
| `is_cross_bank` | `BOOLEAN` | `TRUE` when `from_bank != to_bank`. |
| `is_cross_currency` | `BOOLEAN` | `TRUE` when `payment_currency != receiving_currency`. |
| `is_laundering` | `BOOLEAN` | Confirmed AML indicator (updatable via Iceberg `MERGE INTO`). |
| `compliance_status` *(evolved)* | `STRING` | Added non-breaking via Iceberg Schema Evolution (`NULL` for untouched rows, `CONFIRMED_AML` post-audit). |
| `audit_batch_id` *(evolved)* | `STRING` | Compliance audit batch ID added via Schema Evolution. |
| `_ingested_at`, `_source_file`, `_batch_id` | metadata | Lineage metadata from Bronze. |

### `silver.aml_transactions_quarantine`
Dead-letter / quarantine table holding every Bronze record that fails one or more DQ rules instead of silently dropping data.

| Column | Type | Description |
| :--- | :--- | :--- |
| Raw Bronze columns | various | Original raw fields preserved for root-cause inspection and replay. |
| `rejection_reason` | `STRING` | Semicolon-delimited list of failed DQ rules (`INVALID_TIMESTAMP`, `NON_POSITIVE_AMOUNT_PAID`, `NON_POSITIVE_AMOUNT_RECEIVED`, `MISSING_FROM_ACCOUNT`, `MISSING_TO_ACCOUNT`, `INVALID_PAYMENT_CURRENCY`, `INVALID_RECEIVING_CURRENCY`, `INVALID_PAYMENT_FORMAT`). |
| `_quarantined_at` | `TIMESTAMP` | UTC timestamp when the record was routed to quarantine. |

---

## 3. Gold Layer (`lakehouse.gold`)

### `gold.gold_daily_bank_cashflow`
Daily bank-level liquidity and AML monitoring mart aggregated by `(transaction_date, bank_id, currency)`.

| Column | Type | Description |
| :--- | :--- | :--- |
| `transaction_date` | `DATE` | UTC transaction date. |
| `bank_id` | `STRING` | Bank identifier. |
| `currency` | `STRING` | Transaction currency. |
| `total_inflow_usd` | `DOUBLE` | Sum of incoming USD value. |
| `total_outflow_usd` | `DOUBLE` | Sum of outgoing USD value. |
| `net_flow_usd` | `DOUBLE` | `total_inflow_usd - total_outflow_usd`. |
| `total_tx_count` | `BIGINT` | Total incoming + outgoing legs. |
| `cross_bank_tx_count` | `BIGINT` | Count of inter-bank legs. |
| `aml_tx_count` | `BIGINT` | Count of confirmed AML legs. |
| `aml_rate_pct` | `DOUBLE` | `(aml_tx_count * 100.0) / total_tx_count`. |

### `gold.gold_high_risk_accounts`
Per-account AML behavioral risk profile aggregated by `(bank_id, account_id)`.

| Column | Type | Description |
| :--- | :--- | :--- |
| `bank_id`, `account_id` | `STRING` | Composite account identifier. |
| `outgoing_tx_count`, `incoming_tx_count`, `total_tx_count` | `BIGINT` | Transaction leg counts. |
| `total_outflow_usd`, `total_inflow_usd`, `total_volume_usd` | `DOUBLE` | USD transfer volumes. |
| `unique_recipients` | `BIGINT` | Distinct `to_account` count on outgoing transfers (fan-out / smurfing indicator). |
| `cross_currency_tx_count` | `BIGINT` | Count of cross-currency transfers. |
| `confirmed_aml_count` | `BIGINT` | Count of confirmed AML transactions. |
| `risk_tier` | `STRING` | Rule-based tier: `CRITICAL`, `HIGH`, `MEDIUM`, or `LOW`. |

### `gold.gold_payment_channel_risk`
Payment rail risk analytics aggregated by `payment_format`.

| Column | Type | Description |
| :--- | :--- | :--- |
| `payment_format` | `STRING` | Payment rail (`Wire`, `ACH`, `Cheque`, `Credit Card`, `Cash`, `Bitcoin`, `Reinvestment`). |
| `total_tx_count` | `BIGINT` | Total clean transactions on this rail. |
| `total_volume_usd` | `DOUBLE` | Total USD volume. |
| `avg_tx_usd` | `DOUBLE` | Average ticket size in USD. |
| `cross_bank_tx_count` | `BIGINT` | Inter-bank transaction count. |
| `cross_currency_tx_count` | `BIGINT` | Cross-currency transaction count. |
| `aml_tx_count` | `BIGINT` | Confirmed AML transaction count. |
| `aml_rate_pct` | `DOUBLE` | Confirmed AML percentage on this rail. |
