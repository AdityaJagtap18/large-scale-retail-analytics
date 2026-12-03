"""Data cleaning and validation logic for NYC Yellow Taxi records."""

from __future__ import annotations

from typing import Dict, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_trips(df: DataFrame, input_count: int | None = None) -> Tuple[DataFrame, Dict[str, int]]:
    """
    Clean taxi trip records and track removed record counts.

    Applies:
    - Deduplication
    - Null filtering on required fields
    - Positive fare_amount and trip_distance checks
    - Non-negative passenger_count check
    - Valid timestamp ordering (pickup < dropoff)
    """
    total_input = input_count if input_count is not None else df.count()

    deduped_df = df.dropDuplicates()
    non_null_df = deduped_df.dropna(
        subset=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "fare_amount",
            "trip_distance",
            "passenger_count",
        ]
    )

    cleaned_df = non_null_df.filter(
        (F.col("fare_amount") > 0)
        & (F.col("trip_distance") > 0)
        & (F.col("passenger_count") > 0)
        & (F.col("tpep_pickup_datetime") < F.col("tpep_dropoff_datetime"))
    )

    valid_count = cleaned_df.count()
    rejected_count = max(0, total_input - valid_count)

    stats = {
        "input_records": int(total_input),
        "valid_records": int(valid_count),
        "rejected_records": int(rejected_count),
    }
    return cleaned_df, stats
