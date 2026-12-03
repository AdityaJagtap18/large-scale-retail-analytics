"""Parquet storage helpers for cleaned trip records and daily analytics."""

from __future__ import annotations

from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame


def save_outputs(
    cleaned_df: DataFrame,
    daily_df: DataFrame,
    output_dir: str | Path = "outputs",
) -> Dict[str, str]:
    """
    Persist cleaned records and daily aggregated analytics as Parquet files.

    Uses overwrite mode so the pipeline can be executed repeatedly.
    """
    base_dir = Path(output_dir)
    base_dir.mkdir(parents=True, exist_ok=True)

    cleaned_path = base_dir / "cleaned_trips.parquet"
    daily_path = base_dir / "daily_analytics.parquet"

    cleaned_df.write.mode("overwrite").parquet(str(cleaned_path))
    daily_df.write.mode("overwrite").parquet(str(daily_path))

    return {
        "cleaned_parquet": str(cleaned_path.resolve()),
        "daily_parquet": str(daily_path.resolve()),
    }
