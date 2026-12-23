"""Prepare IBM Transactions for AML data (synthetic or real) and upload to MinIO.

Usage:
    python3 scripts/prepare_aml_data.py --mode synthetic --rows 500000
    python3 scripts/prepare_aml_data.py --mode real --input-path data/raw/HI-Medium_Trans.csv
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import random
import subprocess
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import TextIO

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)

IBM_AML_HEADER: list[str] = [
    "Timestamp",
    "From Bank",
    "Account",
    "To Bank",
    "Account",
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency",
    "Payment Format",
    "Is Laundering",
]

CURRENCIES: list[tuple[str, float, float]] = [
    # (currency_name, rate_to_usd, selection_weight)
    ("US Dollar", 1.0, 0.34),
    ("Euro", 1.08, 0.16),
    ("Yuan", 0.138, 0.09),
    ("Yen", 0.0067, 0.07),
    ("UK Pound", 1.27, 0.07),
    ("Rupee", 0.012, 0.05),
    ("Australian Dollar", 0.66, 0.04),
    ("Canadian Dollar", 0.73, 0.04),
    ("Swiss Franc", 1.13, 0.03),
    ("Ruble", 0.011, 0.025),
    ("Mexican Peso", 0.058, 0.025),
    ("Brazil Real", 0.195, 0.02),
    ("Shekel", 0.27, 0.015),
    ("Saudi Riyal", 0.2666, 0.015),
    ("Bitcoin", 62000.0, 0.01),
]

PAYMENT_FORMATS: list[str] = [
    "Wire",
    "ACH",
    "Cheque",
    "Credit Card",
    "Cash",
    "Bitcoin",
    "Reinvestment",
]
PAYMENT_FORMAT_WEIGHTS: list[float] = [0.28, 0.24, 0.15, 0.14, 0.08, 0.04, 0.07]

INVALID_CURRENCIES: tuple[str, ...] = ("UNKNOWN_CCY", "Monopoly Dollar", "N/A")
INVALID_FORMATS: tuple[str, ...] = ("Pigeon Post", "UnknownChannel", "")
MALFORMED_TIMESTAMPS: tuple[str, ...] = ("NOT_A_TIMESTAMP", "2022/13/45 99:99", "invalid-date")


def configure_logging() -> None:
    """Configure standard structured logging."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def create_s3_client() -> boto3.client:
    """Create a boto3 S3 client pointed at MinIO/Silo from environment variables."""
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.getenv("MINIO_ROOT_USER") or os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD") or os.getenv("AWS_SECRET_ACCESS_KEY")
    region = os.getenv("AWS_REGION", "us-east-1")

    if not access_key or not secret_key:
        raise ValueError("Missing MinIO credentials: set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD.")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def clear_s3_prefix(s3_client: boto3.client, bucket: str, prefix: str) -> int:
    """Delete existing objects under a prefix so re-runs are idempotent."""
    deleted = 0
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        contents = page.get("Contents", [])
        if not contents:
            continue
        keys = [{"Key": obj["Key"]} for obj in contents]
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
        deleted += len(keys)
    return deleted


def upload_reference_fx_rates(
    s3_client: boto3.client,
    bucket: str,
    fx_csv_path: Path,
) -> None:
    """Upload the static USD FX reference CSV to MinIO."""
    if not fx_csv_path.exists():
        raise FileNotFoundError(f"FX reference file not found: {fx_csv_path}")
    target_key = "reference/fx_rates_usd.csv"
    s3_client.upload_file(str(fx_csv_path), bucket, target_key)
    logger.info("Uploaded FX reference rates to s3://%s/%s", bucket, target_key)


def generate_synthetic_aml_chunks(
    total_rows: int,
    seed: int = 42,
    num_days: int = 10,
) -> dict[str, list[list[str]]]:
    """Generate synthetic IBM AML rows grouped by day key (pure function).

    Intentionally injects ~4% dirty records (negative/zero amounts, missing accounts,
    unknown currencies, invalid payment formats, malformed timestamps, exact duplicates)
    to exercise Silver Quarantine and Deduplication.
    """
    if total_rows <= 0:
        raise ValueError("total_rows must be positive.")

    rng = random.Random(seed)
    base_date = datetime(2022, 9, 1, 0, 0)

    banks = [f"{i:03d}" for i in range(1, 101)]
    normal_accounts = [f"80{i:07d}" for i in range(1, 18001)]
    high_risk_accounts = [f"99{i:07d}" for i in range(1, 201)]

    currency_names = [c[0] for c in CURRENCIES]
    currency_rates = {c[0]: c[1] for c in CURRENCIES}
    currency_weights = [c[2] for c in CURRENCIES]

    day_rows: dict[str, list[list[str]]] = defaultdict(list)
    recent_clean_rows: list[tuple[str, list[str]]] = []

    for idx in range(total_rows):
        day_offset = rng.randrange(num_days)
        minute_offset = rng.randrange(24 * 60)
        tx_dt = base_date + timedelta(days=day_offset, minutes=minute_offset)
        day_key = tx_dt.strftime("%Y-%m-%d")
        ts_str = tx_dt.strftime("%Y/%m/%d %H:%M")

        # ~1.2% laundering rate, concentrated on high-risk accounts for realistic AML tiers
        is_laundering = 1 if rng.random() < 0.012 else 0
        if is_laundering:
            from_account = rng.choice(high_risk_accounts)
            from_bank = rng.choice(banks[:20])
            to_bank = rng.choice(banks)
            to_account = rng.choice(normal_accounts)
            pay_format = rng.choices(
                ["Wire", "Bitcoin", "Cash", "ACH", "Cheque"],
                weights=[0.40, 0.25, 0.15, 0.12, 0.08],
                k=1,
            )[0]
            usd_value = round(rng.uniform(8000.0, 250000.0), 2)
        else:
            from_bank = rng.choice(banks)
            from_account = rng.choice(normal_accounts)
            to_bank = from_bank if rng.random() < 0.30 else rng.choice(banks)
            to_account = rng.choice(normal_accounts)
            pay_format = rng.choices(PAYMENT_FORMATS, weights=PAYMENT_FORMAT_WEIGHTS, k=1)[0]
            usd_value = round(rng.lognormvariate(6.2, 1.4), 2)
            usd_value = max(5.0, min(usd_value, 150000.0))

        if pay_format == "Bitcoin":
            pay_ccy = "Bitcoin"
            recv_ccy = "Bitcoin" if rng.random() < 0.65 else "US Dollar"
        else:
            pay_ccy = rng.choices(currency_names, weights=currency_weights, k=1)[0]
            if rng.random() < 0.82:
                recv_ccy = pay_ccy
            else:
                recv_ccy = rng.choices(currency_names, weights=currency_weights, k=1)[0]

        amount_paid = round(usd_value / currency_rates[pay_ccy], 4)
        amount_received = round(usd_value / currency_rates[recv_ccy], 4)

        row = [
            ts_str,
            from_bank,
            from_account,
            to_bank,
            to_account,
            f"{amount_received:.4f}",
            recv_ccy,
            f"{amount_paid:.4f}",
            pay_ccy,
            pay_format,
            str(is_laundering),
        ]

        # Inject ~4.0% dirty / duplicate anomalies
        anomaly_roll = rng.random()
        if anomaly_roll < 0.005 and recent_clean_rows:
            # 0.5% exact duplicates to test Silver deduplication
            dup_day, dup_row = rng.choice(recent_clean_rows)
            day_rows[dup_day].append(list(dup_row))
            continue
        elif anomaly_roll < 0.015:
            # 1.0% non-positive amounts
            if rng.random() < 0.5:
                row[7] = f"{-abs(amount_paid):.4f}"
            else:
                row[5] = "0.0000"
        elif anomaly_roll < 0.022:
            # 0.7% missing account IDs
            if rng.random() < 0.5:
                row[2] = ""
            else:
                row[4] = ""
        elif anomaly_roll < 0.029:
            # 0.7% unknown currency
            if rng.random() < 0.5:
                row[8] = rng.choice(INVALID_CURRENCIES)
            else:
                row[6] = rng.choice(INVALID_CURRENCIES)
        elif anomaly_roll < 0.034:
            # 0.5% invalid payment format
            row[9] = rng.choice(INVALID_FORMATS)
        elif anomaly_roll < 0.040:
            # 0.6% malformed timestamp
            row[0] = rng.choice(MALFORMED_TIMESTAMPS)
            day_key = "malformed_ts"
        else:
            if len(recent_clean_rows) < 2000:
                recent_clean_rows.append((day_key, row))
            elif idx % 250 == 0:
                recent_clean_rows[rng.randrange(len(recent_clean_rows))] = (day_key, row)

        day_rows[day_key].append(row)

    return day_rows


def upload_synthetic_data(
    s3_client: boto3.client,
    bucket: str,
    total_rows: int,
    seed: int,
) -> dict[str, int]:
    """Generate synthetic IBM AML dataset and upload daily CSV chunks to MinIO."""
    logger.info("Generating %d synthetic IBM AML rows (seed=%d)...", total_rows, seed)
    day_chunks = generate_synthetic_aml_chunks(total_rows=total_rows, seed=seed)

    removed = clear_s3_prefix(s3_client, bucket, "aml/")
    if removed:
        logger.info("Cleared %d stale objects under s3://%s/aml/", removed, bucket)

    stats: dict[str, int] = {}
    for day_key in sorted(day_chunks.keys()):
        rows = day_chunks[day_key]
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(IBM_AML_HEADER)
        writer.writerows(rows)

        object_key = f"aml/aml_{day_key}.csv"
        s3_client.put_object(
            Bucket=bucket,
            Key=object_key,
            Body=buf.getvalue().encode("utf-8"),
            ContentType="text/csv",
        )
        stats[object_key] = len(rows)
        logger.info("Uploaded s3://%s/%s (%d rows)", bucket, object_key, len(rows))

    return stats


def _maybe_download_from_kaggle(input_path: Path, dataset_slug: str) -> None:
    """Download IBM AML CSV via Kaggle CLI if credentials exist and file is missing."""
    kaggle_user = os.getenv("KAGGLE_USERNAME", "").strip()
    kaggle_key = os.getenv("KAGGLE_KEY", "").strip()
    if not kaggle_user or not kaggle_key:
        raise FileNotFoundError(
            f"Real dataset file not found at {input_path}. "
            "Either download HI-Small_Trans.csv / HI-Medium_Trans.csv from Kaggle "
            f"({dataset_slug}) into data/raw/, or set KAGGLE_USERNAME and KAGGLE_KEY in .env."
        )

    input_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Attempting Kaggle download for %s into %s...", input_path.name, input_path.parent)
    cmd = [
        "kaggle",
        "datasets",
        "download",
        "-d",
        dataset_slug,
        "-f",
        input_path.name,
        "-p",
        str(input_path.parent),
        "--unzip",
    ]
    subprocess.run(cmd, check=True)


def upload_real_data(
    s3_client: boto3.client,
    bucket: str,
    input_path: Path,
    dataset_slug: str,
) -> dict[str, int]:
    """Stream a real Kaggle IBM AML CSV, split by day into temp files, and upload to MinIO."""
    if not input_path.exists():
        _maybe_download_from_kaggle(input_path, dataset_slug)

    if not input_path.exists():
        raise FileNotFoundError(f"Expected CSV file still missing after download: {input_path}")

    removed = clear_s3_prefix(s3_client, bucket, "aml/")
    if removed:
        logger.info("Cleared %d stale objects under s3://%s/aml/", removed, bucket)

    stats: dict[str, int] = {}
    with tempfile.TemporaryDirectory(prefix="aml_chunks_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        open_files: dict[str, tuple[TextIO, csv.writer]] = {}
        total_rows = 0

        try:
            with input_path.open("r", encoding="utf-8", newline="") as src:
                reader = csv.reader(src)
                header = next(reader, None)
                if header is None:
                    raise ValueError(f"Input CSV is empty: {input_path}")

                for row in reader:
                    if not row:
                        continue
                    raw_ts = row[0].strip()
                    if len(raw_ts) >= 10 and raw_ts[4] == "/" and raw_ts[7] == "/":
                        day_key = raw_ts[:10].replace("/", "-")
                    else:
                        day_key = "malformed_ts"

                    if day_key not in open_files:
                        chunk_path = tmp_root / f"aml_{day_key}.csv"
                        fh = chunk_path.open("w", encoding="utf-8", newline="")
                        writer = csv.writer(fh)
                        writer.writerow(header)
                        open_files[day_key] = (fh, writer)
                        stats[day_key] = 0

                    open_files[day_key][1].writerow(row)
                    stats[day_key] += 1
                    total_rows += 1
                    if total_rows % 1_000_000 == 0:
                        logger.info("Streamed %d rows from %s...", total_rows, input_path.name)
        finally:
            for fh, _ in open_files.values():
                fh.close()

        uploaded: dict[str, int] = {}
        for day_key in sorted(stats.keys()):
            chunk_path = tmp_root / f"aml_{day_key}.csv"
            object_key = f"aml/aml_{day_key}.csv"
            s3_client.upload_file(str(chunk_path), bucket, object_key)
            uploaded[object_key] = stats[day_key]
            logger.info("Uploaded s3://%s/%s (%d rows)", bucket, object_key, stats[day_key])

    return uploaded


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(description="Prepare and upload IBM AML data to MinIO.")
    parser.add_argument(
        "--mode",
        choices=("synthetic", "real"),
        required=True,
        help="Data preparation mode: 'synthetic' generator or 'real' Kaggle CSV.",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=500_000,
        help="Number of synthetic rows to generate (used in --mode synthetic).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible synthetic generation.",
    )
    parser.add_argument(
        "--input-path",
        type=Path,
        default=Path("/app/data/raw/HI-Medium_Trans.csv"),
        help="Local path to real IBM AML CSV (used in --mode real).",
    )
    parser.add_argument(
        "--fx-path",
        type=Path,
        default=Path("/app/data/reference/fx_rates_usd.csv"),
        help="Local path to USD FX reference table CSV.",
    )
    parser.add_argument(
        "--kaggle-dataset",
        type=str,
        default="ealtman2019/ibm-transactions-for-anti-money-laundering-aml",
        help="Kaggle dataset slug if automatic download is used.",
    )
    return parser.parse_args()


def main() -> None:
    """Entrypoint for AML data preparation."""
    configure_logging()
    args = parse_args()
    bucket = os.getenv("RAW_DATA_BUCKET", "raw-data")

    try:
        s3_client = create_s3_client()
        upload_reference_fx_rates(s3_client, bucket, args.fx_path)

        if args.mode == "synthetic":
            uploaded = upload_synthetic_data(
                s3_client=s3_client,
                bucket=bucket,
                total_rows=args.rows,
                seed=args.seed,
            )
        else:
            uploaded = upload_real_data(
                s3_client=s3_client,
                bucket=bucket,
                input_path=args.input_path,
                dataset_slug=args.kaggle_dataset,
            )

        total_uploaded = sum(uploaded.values())
        logger.info(
            "Completed data preparation (mode=%s): %d files, %d total rows uploaded to s3://%s/aml/",
            args.mode,
            len(uploaded),
            total_uploaded,
            bucket,
        )
    except (ClientError, BotoCoreError, OSError, ValueError) as exc:
        logger.error("Data preparation failed: %s", exc)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
