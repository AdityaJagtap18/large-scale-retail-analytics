"""PySpark transformations and aggregations for retail/taxi analytics."""

from __future__ import annotations

from typing import Any, Dict, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def compute_analytics(cleaned_df: DataFrame) -> Tuple[Dict[str, Any], DataFrame]:
    """
    Compute overall KPIs and daily aggregated metrics from cleaned trip records.

    Returns:
        (summary_metrics, daily_df)
    """
    agg_row = cleaned_df.agg(
        F.count("*").alias("total_trips"),
        F.coalesce(F.sum("fare_amount"), F.lit(0.0)).alias("total_revenue"),
        F.coalesce(F.avg("fare_amount"), F.lit(0.0)).alias("average_fare"),
        F.coalesce(F.avg("trip_distance"), F.lit(0.0)).alias("average_trip_distance"),
    ).collect()[0]

    summary: Dict[str, Any] = {
        "total_trips": int(agg_row["total_trips"]),
        "total_revenue": round(float(agg_row["total_revenue"]), 2),
        "average_fare": round(float(agg_row["average_fare"]), 2),
        "average_trip_distance": round(float(agg_row["average_trip_distance"]), 2),
    }

    daily_df = (
        cleaned_df.withColumn("trip_date", F.to_date("tpep_pickup_datetime"))
        .groupBy("trip_date")
        .agg(
            F.count("*").alias("daily_trip_count"),
            F.round(F.sum("fare_amount"), 2).alias("daily_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("daily_avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("daily_avg_distance"),
        )
        .orderBy("trip_date")
    )

    return summary, daily_df
