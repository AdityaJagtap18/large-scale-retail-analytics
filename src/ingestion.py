"""CSV ingestion and automatic sample dataset management."""

from __future__ import annotations

import csv
import datetime as dt
import random
import urllib.request
from pathlib import Path
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType, TimestampType

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "fare_amount",
    "trip_distance",
    "passenger_count",
]

TAXI_SCHEMA = StructType(
    [
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("passenger_count", IntegerType(), True),
    ]
)

DEFAULT_SAMPLE_PATH = Path("data/raw/yellow_taxi_sample.csv")
NYC_OPEN_DATA_URL = (
    "https://data.cityofnewyork.us/resource/t29m-gskq.csv"
    "?$select=tpep_pickup_datetime,tpep_dropoff_datetime,fare_amount,trip_distance,passenger_count"
    "&$limit=3000"
)


def _generate_fallback_sample(target_path: Path, num_rows: int = 1000) -> Path:
    """Generate a lightweight NYC-TLC-compatible CSV if online download fails."""
    rng = random.Random(42)
    base_date = dt.datetime(2024, 1, 1, 8, 0, 0)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    with target_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(REQUIRED_COLUMNS)
        for i in range(num_rows):
            day_offset = i % 10
            pickup = base_date + dt.timedelta(
                days=day_offset, minutes=rng.randint(0, 720)
            )
            duration_mins = rng.randint(4, 45)
            dropoff = pickup + dt.timedelta(minutes=duration_mins)
            distance = round(rng.uniform(0.5, 18.0), 2)
            fare = round(3.0 + distance * 2.5 + rng.uniform(0.0, 5.0), 2)
            passengers = rng.randint(1, 4)

            # Inject ~5% dirty records so cleaning metrics are meaningful
            if i % 40 == 0:
                fare = -5.0
            elif i % 45 == 0:
                distance = 0.0
            elif i % 50 == 0:
                dropoff = pickup - dt.timedelta(minutes=5)
            elif i % 55 == 0:
                fare = ""  # type: ignore[assignment]

            writer.writerow(
                [
                    pickup.strftime("%Y-%m-%d %H:%M:%S"),
                    dropoff.strftime("%Y-%m-%d %H:%M:%S"),
                    fare,
                    distance,
                    passengers,
                ]
            )
    return target_path


def ensure_sample_dataset(sample_path: str | Path = DEFAULT_SAMPLE_PATH) -> Path:
    """Ensure a local NYC Yellow Taxi sample CSV exists, downloading if missing."""
    path = Path(sample_path)
    if path.exists() and path.stat().st_size > 0:
        return path

    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with urllib.request.urlopen(NYC_OPEN_DATA_URL, timeout=20) as resp:
            content = resp.read().decode("utf-8")
        if len(content.splitlines()) > 10:
            path.write_text(content, encoding="utf-8")
            return path
    except Exception:
        pass

    return _generate_fallback_sample(path)


def ingest_csv(
    spark: SparkSession, file_path: str | Path
) -> Tuple[DataFrame, int]:
    """Read a CSV file using an explicit schema and return (DataFrame, input_count)."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Input CSV not found: {path}")

    with path.open("r", encoding="utf-8", errors="replace") as f:
        header = next(csv.reader(f), [])

    if header == REQUIRED_COLUMNS:
        df = spark.read.csv(
            str(path),
            header=True,
            schema=TAXI_SCHEMA,
            mode="PERMISSIVE",
        )
    else:
        missing = [c for c in REQUIRED_COLUMNS if c not in header]
        if missing:
            raise ValueError(f"CSV is missing required columns: {missing}")

        raw_df = spark.read.csv(str(path), header=True, inferSchema=False)
        df = raw_df.select(
            F.col("tpep_pickup_datetime").cast(TimestampType()).alias("tpep_pickup_datetime"),
            F.col("tpep_dropoff_datetime").cast(TimestampType()).alias("tpep_dropoff_datetime"),
            F.col("fare_amount").cast(DoubleType()).alias("fare_amount"),
            F.col("trip_distance").cast(DoubleType()).alias("trip_distance"),
            F.col("passenger_count").cast(IntegerType()).alias("passenger_count"),
        )

    input_count = df.count()
    return df, input_count
