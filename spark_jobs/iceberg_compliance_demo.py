"""Apache Iceberg Compliance Demo: Schema Evolution, ACID Merge, and Time Travel Rollback.

Demonstrates three real-world banking ledger governance workflows on
`lakehouse.silver.aml_transactions_clean`:
1. Schema Evolution: non-breaking `ALTER TABLE ... ADD COLUMNS` without rewriting old data files.
2. ACID Merge: atomic `MERGE INTO` applying 100 Compliance post-audit AML flags + snapshot check.
3. Time Travel & Audit Rollback: simulate accidental bulk AML mislabeling, compare pre/post
   incident ledger counts via `VERSION AS OF`, and execute `rollback_to_snapshot` to restore.
"""

from __future__ import annotations

import logging
import os

import trino
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)


def _latest_snapshot_id(spark: SparkSession, table_fqn: str) -> int:
    """Return the most recent committed snapshot_id from Iceberg metadata."""
    row = spark.sql(
        f"SELECT snapshot_id FROM {table_fqn}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()[0]
    return int(row["snapshot_id"])


def _count_aml_at_snapshot(spark: SparkSession, table_fqn: str, snapshot_id: int) -> int:
    """Query confirmed AML count at a historical snapshot using Iceberg Time Travel."""
    row = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {table_fqn} VERSION AS OF {snapshot_id} "
        "WHERE is_laundering = true"
    ).collect()[0]
    return int(row["cnt"])


def _verify_via_trino(expected_total: int, expected_aml: int) -> None:
    """Confirm Trino immediately sees the post-rollback Silver ledger counts."""
    host = os.getenv("TRINO_HOST", "trino")
    port = int(os.getenv("TRINO_PORT", "8080"))
    user = os.getenv("TRINO_USER", "lakehouse")

    with trino.dbapi.connect(
        host=host,
        port=port,
        user=user,
        catalog="iceberg",
        schema="silver",
    ) as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*), SUM(CASE WHEN is_laundering THEN 1 ELSE 0 END) "
            "FROM iceberg.silver.aml_transactions_clean"
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("Trino returned empty verification result.")
        trino_total, trino_aml = int(row[0]), int(row[1])
        logger.info(
            "Trino post-rollback verification: total_rows=%d, aml_rows=%d",
            trino_total,
            trino_aml,
        )
        if trino_total != expected_total or trino_aml != expected_aml:
            raise AssertionError(
                f"Trino mismatch: got ({trino_total}, {trino_aml}), "
                f"expected ({expected_total}, {expected_aml})"
            )


def run_compliance_demo() -> None:
    """Run all three Apache Iceberg banking compliance scenarios end-to-end."""
    configure_logging()
    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")
    table_fqn = f"{catalog}.silver.aml_transactions_clean"
    spark = create_spark_session("aml-iceberg-compliance-demo")

    try:
        # ------------------------------------------------------------------
        # Scenario 1: Schema Evolution (idempotent column addition)
        # ------------------------------------------------------------------
        logger.info("=== SCENARIO 1: SCHEMA EVOLUTION ===")
        existing_cols = set(spark.table(table_fqn).columns)
        cols_to_add: list[str] = []
        if "compliance_status" not in existing_cols:
            cols_to_add.append("compliance_status STRING")
        if "audit_batch_id" not in existing_cols:
            cols_to_add.append("audit_batch_id STRING")

        if cols_to_add:
            alter_sql = f"ALTER TABLE {table_fqn} ADD COLUMNS ({', '.join(cols_to_add)})"
            logger.info("Executing: %s", alter_sql)
            spark.sql(alter_sql)
        else:
            logger.info(
                "Columns compliance_status & audit_batch_id already exist (idempotent re-run)."
            )

        null_status_count = (
            spark.table(table_fqn).filter(F.col("compliance_status").isNull()).count()
        )
        total_rows = spark.table(table_fqn).count()
        logger.info(
            "Schema Evolution verified: total_rows=%d, rows_with_null_compliance_status=%d",
            total_rows,
            null_status_count,
        )

        # ------------------------------------------------------------------
        # Scenario 2: ACID Merge (Compliance post-audit batch of 100 rows)
        # ------------------------------------------------------------------
        logger.info("=== SCENARIO 2: ACID MERGE (COMPLIANCE POST-AUDIT) ===")
        snapshots_before_merge = spark.sql(f"SELECT COUNT(*) FROM {table_fqn}.snapshots").collect()[
            0
        ][0]

        # Deterministic 100-row compliance batch so repeated runs remain idempotent
        compliance_batch = (
            spark.table(table_fqn)
            .select("transaction_id")
            .orderBy("transaction_id")
            .limit(100)
            .withColumn("is_laundering", F.lit(True))
            .withColumn("compliance_status", F.lit("CONFIRMED_AML"))
            .withColumn("audit_batch_id", F.lit("AUDIT-2026-Q4-001"))
        )
        compliance_batch.createOrReplaceTempView("compliance_updates")

        spark.sql(
            f"""
            MERGE INTO {table_fqn} AS target
            USING compliance_updates AS src
            ON target.transaction_id = src.transaction_id
            WHEN MATCHED THEN UPDATE SET
                target.is_laundering = src.is_laundering,
                target.compliance_status = src.compliance_status,
                target.audit_batch_id = src.audit_batch_id
            """
        )

        snapshots_after_merge = spark.sql(f"SELECT COUNT(*) FROM {table_fqn}.snapshots").collect()[
            0
        ][0]
        pre_incident_snapshot_id = _latest_snapshot_id(spark, table_fqn)
        confirmed_audit_count = (
            spark.table(table_fqn)
            .filter(
                (F.col("compliance_status") == F.lit("CONFIRMED_AML"))
                & (F.col("audit_batch_id") == F.lit("AUDIT-2026-Q4-001"))
            )
            .count()
        )
        pre_incident_aml_count = (
            spark.table(table_fqn).filter(F.col("is_laundering") == F.lit(True)).count()
        )
        logger.info(
            "ACID Merge verified: snapshots %d -> %d | confirmed_audit_rows=%d | "
            "pre_incident_snapshot_id=%d | pre_incident_aml_count=%d",
            snapshots_before_merge,
            snapshots_after_merge,
            confirmed_audit_count,
            pre_incident_snapshot_id,
            pre_incident_aml_count,
        )
        if confirmed_audit_count != 100:
            raise AssertionError(
                f"Expected exactly 100 CONFIRMED_AML audit rows, got {confirmed_audit_count}"
            )

        # ------------------------------------------------------------------
        # Scenario 3: Time Travel & Audit Rollback
        # ------------------------------------------------------------------
        logger.info("=== SCENARIO 3: TIME TRAVEL & AUDIT ROLLBACK ===")
        erroneous_batch = (
            spark.table(table_fqn)
            .filter(F.col("is_laundering") == F.lit(False))
            .select("transaction_id")
            .orderBy("transaction_id")
            .limit(1000)
            .withColumn("is_laundering", F.lit(True))
            .withColumn("compliance_status", F.lit("CONFIRMED_AML"))
            .withColumn("audit_batch_id", F.lit("INCIDENT-ERRONEOUS-BATCH"))
        )
        erroneous_batch.createOrReplaceTempView("erroneous_updates")

        spark.sql(
            f"""
            MERGE INTO {table_fqn} AS target
            USING erroneous_updates AS src
            ON target.transaction_id = src.transaction_id
            WHEN MATCHED THEN UPDATE SET
                target.is_laundering = src.is_laundering,
                target.compliance_status = src.compliance_status,
                target.audit_batch_id = src.audit_batch_id
            """
        )

        post_incident_snapshot_id = _latest_snapshot_id(spark, table_fqn)
        tt_before_incident = _count_aml_at_snapshot(spark, table_fqn, pre_incident_snapshot_id)
        tt_after_incident = _count_aml_at_snapshot(spark, table_fqn, post_incident_snapshot_id)
        delta_erroneous = tt_after_incident - tt_before_incident
        logger.info(
            "Time Travel audit diff: before_incident(snap=%d)=%d | after_incident(snap=%d)=%d "
            "| erroneous_delta=+%d",
            pre_incident_snapshot_id,
            tt_before_incident,
            post_incident_snapshot_id,
            tt_after_incident,
            delta_erroneous,
        )
        if delta_erroneous != 1000:
            raise AssertionError(f"Expected +1000 erroneous AML rows, observed +{delta_erroneous}")

        logger.info(
            "Executing rollback_to_snapshot -> snapshot_id=%d",
            pre_incident_snapshot_id,
        )
        spark.sql(
            f"CALL {catalog}.system.rollback_to_snapshot("
            f"table => 'silver.aml_transactions_clean', "
            f"snapshot_id => {pre_incident_snapshot_id})"
        )

        post_rollback_total = spark.table(table_fqn).count()
        post_rollback_aml = (
            spark.table(table_fqn).filter(F.col("is_laundering") == F.lit(True)).count()
        )
        if post_rollback_total != total_rows or post_rollback_aml != pre_incident_aml_count:
            raise AssertionError(
                f"Rollback verification failed: got ({post_rollback_total}, {post_rollback_aml}), "
                f"expected ({total_rows}, {pre_incident_aml_count})"
            )

        _verify_via_trino(expected_total=total_rows, expected_aml=pre_incident_aml_count)

        summary = (
            "\n"
            "+------------------------------------+------------------+--------------+\n"
            "| Audit Checkpoint                   | Snapshot ID      | AML Tx Count |\n"
            "+------------------------------------+------------------+--------------+\n"
            f"| Pre-Incident (After ACID Merge)    | {pre_incident_snapshot_id:<16} | "
            f"{tt_before_incident:>12,} |\n"
            f"| Post-Incident (Erroneous +1,000)   | {post_incident_snapshot_id:<16} | "
            f"{tt_after_incident:>12,} |\n"
            f"| Post-Rollback (Restored & Verified)| {pre_incident_snapshot_id:<16} | "
            f"{post_rollback_aml:>12,} |\n"
            "+------------------------------------+------------------+--------------+"
        )
        logger.info("Compliance Demo Audit Summary:%s", summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_compliance_demo()
