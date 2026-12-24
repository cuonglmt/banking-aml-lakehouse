"""Centralized SparkSession factory for Apache Iceberg REST Catalog and MinIO."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LakehouseConfig:
    """Runtime configuration loaded from environment variables."""

    catalog_name: str
    iceberg_rest_uri: str
    warehouse_uri: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    aws_region: str
    spark_master: str
    driver_memory: str
    executor_memory: str
    shuffle_partitions: str

    @classmethod
    def from_env(cls) -> LakehouseConfig:
        """Load configuration from environment variables with strict validation."""
        access_key = os.getenv("MINIO_ROOT_USER") or os.getenv("AWS_ACCESS_KEY_ID")
        secret_key = os.getenv("MINIO_ROOT_PASSWORD") or os.getenv("AWS_SECRET_ACCESS_KEY")
        if not access_key or not secret_key:
            raise ValueError(
                "Missing MinIO credentials: set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD."
            )

        warehouse_bucket = os.getenv("WAREHOUSE_BUCKET", "warehouse")
        return cls(
            catalog_name=os.getenv("ICEBERG_CATALOG_NAME", "lakehouse"),
            iceberg_rest_uri=os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
            warehouse_uri=f"s3://{warehouse_bucket}/",
            minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=access_key,
            minio_secret_key=secret_key,
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "1536m"),
            executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "1024m"),
            shuffle_partitions=os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"),
        )


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standardized structured logging for Spark jobs."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def create_spark_session(
    app_name: str,
    config: LakehouseConfig | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Iceberg REST Catalog and MinIO S3A."""
    cfg = config or LakehouseConfig.from_env()
    cat = cfg.catalog_name

    logger.info(
        "Initializing SparkSession app=%s catalog=%s rest_uri=%s endpoint=%s",
        app_name,
        cat,
        cfg.iceberg_rest_uri,
        cfg.minio_endpoint,
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", cfg.driver_memory)
        .config("spark.executor.memory", cfg.executor_memory)
        .config("spark.sql.shuffle.partitions", cfg.shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cat}.type", "rest")
        .config(f"spark.sql.catalog.{cat}.uri", cfg.iceberg_rest_uri)
        .config(f"spark.sql.catalog.{cat}.warehouse", cfg.warehouse_uri)
        .config(
            f"spark.sql.catalog.{cat}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(f"spark.sql.catalog.{cat}.s3.endpoint", cfg.minio_endpoint)
        .config(f"spark.sql.catalog.{cat}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{cat}.s3.access-key-id", cfg.minio_access_key)
        .config(f"spark.sql.catalog.{cat}.s3.secret-access-key", cfg.minio_secret_key)
        .config(f"spark.sql.catalog.{cat}.client.region", cfg.aws_region)
        .config("spark.sql.defaultCatalog", cat)
        # Hadoop S3A configuration for reading raw CSVs and Iceberg remove_orphan_files on s3://
        .config("spark.hadoop.fs.s3a.endpoint", cfg.minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", cfg.minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", cfg.aws_region)
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
