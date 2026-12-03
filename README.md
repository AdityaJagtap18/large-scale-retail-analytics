# Large-Scale Retail Analytics

A lightweight, locally runnable Data Engineering POC built with **Python**, **Apache Spark (PySpark)**, **Parquet**, and **Streamlit**. It ingests NYC TLC Yellow Taxi Trip Records, applies schema enforcement and data-quality cleaning, computes overall and daily analytics, writes Parquet outputs, and visualizes results in an interactive dashboard.

## Project Structure

```text
.
├── app.py                     # Streamlit dashboard UI
├── run_pipeline.py            # Shared pipeline runner & standalone CLI
├── requirements.txt           # Python dependencies
├── README.md
├── .streamlit/
│   └── config.toml            # Light theme configuration
├── data/
│   ├── raw/                   # Raw CSV input & included sample dataset
│   └── processed/             # Optional processed data directory
├── src/
│   ├── spark_session.py       # Local SparkSession configuration
│   ├── ingestion.py           # CSV ingestion + explicit schema + sample downloader
│   ├── cleaning.py            # Deduplication, null handling, validation & tracking
│   ├── transformations.py     # KPI and daily aggregations
│   └── storage.py             # Parquet output writer
├── tests/
│   └── test_pipeline.py       # Unit & integration tests
└── outputs/                   # Generated Parquet outputs
```

## Prerequisites

- **Python** 3.10+ (tested on Python 3.12.3)
- **Java** 17+ (`JAVA_HOME` configured, e.g. `/usr/lib/jvm/java-17-openjdk-amd64`)

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Running the Application

### 1. Streamlit Dashboard (Recommended)

```bash
streamlit run app.py
```

In the dashboard you can:
- Use the included NYC TLC Yellow Taxi sample dataset (`data/raw/yellow_taxi_sample.csv`) or upload your own CSV.
- Click **Run Pipeline** to execute the full PySpark pipeline directly from the UI.
- Inspect KPI cards, daily revenue/volume charts, raw/cleaned/aggregated data previews, and execution details.
- Download the daily analytics report as a CSV.

### 2. Standalone CLI Execution

```bash
python run_pipeline.py
```

Optional arguments:

```bash
python run_pipeline.py --input path/to/your.csv --output-dir outputs
```

## Running Tests

```bash
python -m unittest discover -s tests -v
```
