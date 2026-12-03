"""Standalone CLI runner and shared orchestration function for the PySpark pipeline."""

from __future__ import annotations

import argparse
import time
from pathlib import Path
from typing import Any, Dict

from src.cleaning import clean_trips
from src.ingestion import ensure_sample_dataset, ingest_csv
from src.spark_session import get_spark_session
from src.storage import save_outputs
from src.transformations import compute_analytics


def run_pipeline(
    input_path: str | Path | None = None,
    output_dir: str | Path = "outputs",
) -> Dict[str, Any]:
    """Execute the full PySpark ingestion, cleaning, transformation, and storage pipeline."""
    start_time = time.perf_counter()

    resolved_input = (
        Path(input_path) if input_path is not None else ensure_sample_dataset()
    )

    spark = get_spark_session()
    raw_df, input_count = ingest_csv(spark, resolved_input)
    cleaned_df, cleaning_stats = clean_trips(raw_df, input_count=input_count)
    summary, daily_df = compute_analytics(cleaned_df)
    output_paths = save_outputs(cleaned_df, daily_df, output_dir=output_dir)

    raw_preview = raw_df.limit(100).toPandas()
    cleaned_preview = cleaned_df.limit(100).toPandas()
    daily_analytics = daily_df.toPandas()

    duration_seconds = round(time.perf_counter() - start_time, 2)

    return {
        "status": "Success",
        "duration_seconds": duration_seconds,
        "input_path": str(resolved_input.resolve()),
        "cleaning_stats": cleaning_stats,
        "summary": summary,
        "output_paths": output_paths,
        "raw_preview": raw_preview,
        "cleaned_preview": cleaned_preview,
        "daily_analytics": daily_analytics,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Large-Scale Retail Analytics PySpark pipeline."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help="Path to input CSV file. Defaults to the NYC Yellow Taxi sample dataset.",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="outputs",
        help="Directory where Parquet outputs will be written (default: outputs).",
    )
    args = parser.parse_args()

    result = run_pipeline(input_path=args.input, output_dir=args.output_dir)
    stats = result["cleaning_stats"]
    summary = result["summary"]

    print(f"Pipeline Status   : {result['status']}")
    print(f"Duration (s)      : {result['duration_seconds']}")
    print(f"Input File        : {result['input_path']}")
    print(f"Input Records     : {stats['input_records']}")
    print(f"Valid Records     : {stats['valid_records']}")
    print(f"Rejected Records  : {stats['rejected_records']}")
    print(f"Total Trips       : {summary['total_trips']}")
    print(f"Total Revenue ($) : {summary['total_revenue']:,.2f}")
    print(f"Average Fare ($)  : {summary['average_fare']:,.2f}")
    print(f"Avg Distance (mi) : {summary['average_trip_distance']:,.2f}")
    print(f"Cleaned Parquet   : {result['output_paths']['cleaned_parquet']}")
    print(f"Daily Parquet     : {result['output_paths']['daily_parquet']}")


if __name__ == "__main__":
    main()
