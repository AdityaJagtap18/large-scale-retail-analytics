"""Unit and integration tests for the Large-Scale Retail Analytics pipeline."""

from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from run_pipeline import run_pipeline
from src.cleaning import clean_trips
from src.ingestion import REQUIRED_COLUMNS, ingest_csv
from src.spark_session import get_spark_session
from src.storage import save_outputs
from src.transformations import compute_analytics


def _write_test_csv(path: Path, rows: list[list[object]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(REQUIRED_COLUMNS)
        writer.writerows(rows)
    return path


class TestRetailAnalyticsPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = get_spark_session("TestRetailAnalytics")

    def test_spark_session_starts(self) -> None:
        self.assertIsNotNone(self.spark)
        self.assertFalse(self.spark.sparkContext._jsc.sc().isStopped())

    def test_ingestion_cleaning_aggregation_and_storage(self) -> None:
        sample_rows = [
            # Valid rows (2 on 2024-01-01, 1 on 2024-01-02)
            ["2024-01-01 08:00:00", "2024-01-01 08:15:00", 12.0, 2.5, 1],
            ["2024-01-01 09:00:00", "2024-01-01 09:20:00", 18.0, 4.5, 2],
            ["2024-01-02 10:00:00", "2024-01-02 10:10:00", 9.0, 2.0, 1],
            # Exact duplicate of row 1 -> should be removed
            ["2024-01-01 08:00:00", "2024-01-01 08:15:00", 12.0, 2.5, 1],
            # Invalid fare (<= 0)
            ["2024-01-02 11:00:00", "2024-01-02 11:10:00", -5.0, 1.5, 1],
            # Invalid distance (<= 0)
            ["2024-01-02 12:00:00", "2024-01-02 12:10:00", 10.0, 0.0, 1],
            # Invalid timestamps (pickup >= dropoff)
            ["2024-01-02 13:20:00", "2024-01-02 13:10:00", 10.0, 1.5, 1],
            # Null value
            ["2024-01-02 14:00:00", "2024-01-02 14:10:00", "", 1.5, 1],
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            csv_path = _write_test_csv(tmp / "test_trips.csv", sample_rows)
            out_dir = tmp / "outputs"

            raw_df, input_count = ingest_csv(self.spark, csv_path)
            self.assertEqual(input_count, 8)

            cleaned_df, stats = clean_trips(raw_df, input_count=input_count)
            self.assertEqual(stats["input_records"], 8)
            self.assertEqual(stats["valid_records"], 3)
            self.assertEqual(stats["rejected_records"], 5)

            summary, daily_df = compute_analytics(cleaned_df)
            self.assertEqual(summary["total_trips"], 3)
            self.assertAlmostEqual(summary["total_revenue"], 39.0, places=2)
            self.assertAlmostEqual(summary["average_fare"], 13.0, places=2)
            self.assertAlmostEqual(summary["average_trip_distance"], 3.0, places=2)

            daily_rows = daily_df.collect()
            self.assertEqual(len(daily_rows), 2)
            self.assertEqual(daily_rows[0]["daily_trip_count"], 2)
            self.assertAlmostEqual(daily_rows[0]["daily_revenue"], 30.0, places=2)
            self.assertEqual(daily_rows[1]["daily_trip_count"], 1)
            self.assertAlmostEqual(daily_rows[1]["daily_revenue"], 9.0, places=2)

            paths = save_outputs(cleaned_df, daily_df, output_dir=out_dir)
            self.assertTrue(Path(paths["cleaned_parquet"]).exists())
            self.assertTrue(Path(paths["daily_parquet"]).exists())

            # Verify Parquet files can be read back
            read_back = self.spark.read.parquet(paths["daily_parquet"])
            self.assertEqual(read_back.count(), 2)

    def test_pipeline_can_run_multiple_times(self) -> None:
        sample_rows = [
            ["2024-01-01 08:00:00", "2024-01-01 08:15:00", 10.0, 2.0, 1],
            ["2024-01-02 09:00:00", "2024-01-02 09:15:00", 20.0, 4.0, 2],
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            csv_path = _write_test_csv(tmp / "repeat.csv", sample_rows)
            out_dir = tmp / "outputs"

            res1 = run_pipeline(input_path=csv_path, output_dir=out_dir)
            res2 = run_pipeline(input_path=csv_path, output_dir=out_dir)

            self.assertEqual(res1["status"], "Success")
            self.assertEqual(res2["status"], "Success")
            self.assertEqual(res1["summary"]["total_revenue"], res2["summary"]["total_revenue"])


if __name__ == "__main__":
    unittest.main()
