"""Streamlit dashboard for Large-Scale Retail Analytics."""

from __future__ import annotations

from pathlib import Path

import plotly.express as px
import streamlit as st

from run_pipeline import run_pipeline
from src.ingestion import DEFAULT_SAMPLE_PATH, ensure_sample_dataset

st.set_page_config(
    page_title="Large-Scale Retail Analytics",
    layout="wide",
)

# Header
st.title("Large-Scale Retail Analytics")
st.caption("Retail transaction processing using Apache Spark.")
st.divider()

# Section 1 — Upload Dataset
st.subheader("1. Upload Dataset")

col_source, col_out = st.columns([2, 1])
with col_source:
    data_source = st.radio(
        "Dataset Source",
        options=["Use included sample dataset", "Upload CSV file"],
        horizontal=True,
    )
with col_out:
    output_dir = st.text_input("Output Directory", value="outputs")

uploaded_file = None
if data_source == "Upload CSV file":
    uploaded_file = st.file_uploader(
        "Upload a NYC TLC Yellow Taxi CSV file",
        type=["csv"],
        help="Required columns: tpep_pickup_datetime, tpep_dropoff_datetime, fare_amount, trip_distance, passenger_count",
    )

run_clicked = st.button("Run Pipeline", type="primary")

if run_clicked:
    input_path: Path | None = None
    if data_source == "Upload CSV file":
        if uploaded_file is None:
            st.error("Please upload a CSV file before running the pipeline.")
            st.stop()
        upload_dir = Path("data/raw/uploads")
        upload_dir.mkdir(parents=True, exist_ok=True)
        input_path = upload_dir / uploaded_file.name
        input_path.write_bytes(uploaded_file.getvalue())
    else:
        input_path = ensure_sample_dataset(DEFAULT_SAMPLE_PATH)

    with st.status("Running PySpark pipeline...", expanded=True) as status:
        st.write(f"Reading input dataset: `{input_path}`")
        try:
            result = run_pipeline(input_path=input_path, output_dir=output_dir)
            st.session_state["pipeline_result"] = result
            status.update(
                label=f"Pipeline completed in {result['duration_seconds']}s",
                state="complete",
                expanded=False,
            )
        except Exception as exc:
            status.update(label="Pipeline failed", state="error", expanded=True)
            st.error(f"Pipeline execution failed: {exc}")
            st.stop()

result = st.session_state.get("pipeline_result")

if result is None:
    st.info("Select a dataset source above and click **Run Pipeline** to process data with Apache Spark.")
    st.stop()

stats = result["cleaning_stats"]
summary = result["summary"]
daily_df = result["daily_analytics"]

st.divider()

# Section 2 — KPI Cards
st.subheader("2. Key Performance Indicators")
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Input Records", f"{stats['input_records']:,}")
k2.metric("Valid Records", f"{stats['valid_records']:,}")
k3.metric("Rejected Records", f"{stats['rejected_records']:,}")
k4.metric("Total Revenue", f"${summary['total_revenue']:,.2f}")
k5.metric("Average Fare", f"${summary['average_fare']:,.2f}")

st.divider()

# Section 3 — Charts
st.subheader("3. Daily Analytics Charts")
chart_col1, chart_col2, chart_col3 = st.columns([2, 2, 1])

with chart_col1:
    fig_rev = px.line(
        daily_df,
        x="trip_date",
        y="daily_revenue",
        markers=True,
        title="Daily Revenue ($)",
        labels={"trip_date": "Date", "daily_revenue": "Revenue ($)"},
    )
    fig_rev.update_layout(template="plotly_white", margin=dict(l=20, r=20, t=40, b=20))
    st.plotly_chart(fig_rev, width="stretch")

with chart_col2:
    fig_vol = px.bar(
        daily_df,
        x="trip_date",
        y="daily_trip_count",
        title="Daily Trip Volume",
        labels={"trip_date": "Date", "daily_trip_count": "Trips"},
    )
    fig_vol.update_layout(template="plotly_white", margin=dict(l=20, r=20, t=40, b=20))
    st.plotly_chart(fig_vol, width="stretch")

with chart_col3:
    st.markdown("#### Fare & Distance")
    st.metric("Average Fare", f"${summary['average_fare']:,.2f}")
    st.metric("Avg Trip Distance", f"{summary['average_trip_distance']:,.2f} mi")
    st.metric("Total Trips", f"{summary['total_trips']:,}")

st.divider()

# Section 4 — Data Preview
st.subheader("4. Data Preview")
tab_raw, tab_clean, tab_daily = st.tabs(
    ["Raw Input Preview", "Cleaned Data Preview", "Daily Aggregated Results"]
)

with tab_raw:
    st.dataframe(result["raw_preview"], width="stretch")

with tab_clean:
    st.dataframe(result["cleaned_preview"], width="stretch")

with tab_daily:
    st.dataframe(daily_df, width="stretch")

st.divider()

# Section 5 — Pipeline Execution Details
st.subheader("5. Pipeline Execution Details")
d1, d2, d3, d4, d5 = st.columns(5)
d1.metric("Execution Status", result["status"])
d2.metric("Processing Duration", f"{result['duration_seconds']} s")
d3.metric("Input Records", f"{stats['input_records']:,}")
d4.metric("Valid Records", f"{stats['valid_records']:,}")
d5.metric("Rejected Records", f"{stats['rejected_records']:,}")

st.markdown("**Output File Locations:**")
st.code(
    f"Cleaned Records (Parquet): {result['output_paths']['cleaned_parquet']}\n"
    f"Daily Analytics (Parquet): {result['output_paths']['daily_parquet']}",
    language="text",
)

csv_bytes = daily_df.to_csv(index=False).encode("utf-8")
st.download_button(
    label="Download Daily Analytics Report (CSV)",
    data=csv_bytes,
    file_name="daily_analytics_report.csv",
    mime="text/csv",
)
