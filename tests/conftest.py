"""Pytest fixtures for local PySpark unit testing (no external network/MinIO needed)."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.common.schemas import FX_RATES_SCHEMA


@pytest.fixture(scope="session")
def spark() -> Generator[SparkSession, None, None]:
    """Create a lightweight local SparkSession shared across all unit tests."""
    session = (
        SparkSession.builder.appName("aml-lakehouse-unit-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "512m")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fx_rates_df(spark: SparkSession) -> DataFrame:
    """Provide a small FX reference DataFrame matching data/reference/fx_rates_usd.csv."""
    from datetime import date

    rows = [
        ("US Dollar", "USD", 1.0, date(2022, 9, 1)),
        ("Euro", "EUR", 1.08, date(2022, 9, 1)),
        ("Yen", "JPY", 0.0067, date(2022, 9, 1)),
        ("Bitcoin", "BTC", 62000.0, date(2022, 9, 1)),
    ]
    return spark.createDataFrame(rows, schema=FX_RATES_SCHEMA)
