"""Streamlit dashboard on top of the curated layer of the data lake.

    streamlit run dashboard/app.py
"""

from __future__ import annotations

import json
import os

import altair as alt
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import streamlit as st

st.set_page_config(page_title="NYC Taxi Data Lake", page_icon="🚕", layout="wide")

BUCKET = os.getenv("LAKE_BUCKET", "nyc-taxi-lake")
LAKE_ROOT = os.getenv("LAKE_ROOT")


def _filesystem() -> tuple[pafs.FileSystem, str]:
    if LAKE_ROOT:
        return pafs.LocalFileSystem(), os.path.abspath(LAKE_ROOT)
    endpoint = os.getenv("S3_ENDPOINT_URL") or None
    kwargs = {"region": os.getenv("AWS_DEFAULT_REGION", "us-east-1")}
    if endpoint:
        scheme, host = endpoint.split("://", 1)
        kwargs.update(endpoint_override=host, scheme=scheme)
    return pafs.S3FileSystem(**kwargs), BUCKET


@st.cache_data(ttl=300)
def load_table(name: str) -> pd.DataFrame:
    fs, root = _filesystem()
    try:
        dataset = ds.dataset(f"{root}/curated/{name}", filesystem=fs, format="parquet",
                             partitioning="hive")
        return dataset.to_table().to_pandas()
    except (FileNotFoundError, OSError):
        return pd.DataFrame()


@st.cache_data(ttl=300)
def load_run_metrics() -> pd.DataFrame:
    fs, root = _filesystem()
    try:
        infos = fs.get_file_info(pafs.FileSelector(f"{root}/_pipeline_metrics", recursive=True))
    except (FileNotFoundError, OSError):
        return pd.DataFrame()
    rows = []
    for info in infos:
        if info.path.endswith("metrics.json"):
            with fs.open_input_stream(info.path) as fh:
                rows.append(json.loads(fh.read()))
    return pd.DataFrame(rows)


st.title("🚕 NYC Yellow Taxi — Data Lake Dashboard")
st.caption("Built from the curated layer: TLC → raw → processed (PySpark) → quality gate → curated")

daily = load_table("daily_trip_metrics")
if daily.empty:
    st.warning("No curated data yet. Trigger the `nyc_taxi_batch_pipeline` DAG in Airflow "
               "(http://localhost:8080), then refresh this page.")
    st.stop()

daily["pickup_date"] = pd.to_datetime(daily["pickup_date"])
daily["period"] = daily["pickup_date"].dt.strftime("%Y-%m")
periods = sorted(daily["period"].unique())
chosen = st.sidebar.multiselect("Months", periods, default=periods)
daily = daily[daily["period"].isin(chosen)]

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Trips", f"{daily['trips'].sum():,}")
k2.metric("Revenue", f"${daily['total_revenue'].sum():,.0f}")
k3.metric("Avg fare", f"${(daily['avg_fare'] * daily['trips']).sum() / daily['trips'].sum():.2f}")
k4.metric("Avg distance", f"{(daily['avg_distance_miles'] * daily['trips']).sum() / daily['trips'].sum():.2f} mi")
k5.metric("Avg tip", f"{(daily['avg_tip_pct'] * daily['trips']).sum() / daily['trips'].sum():.1f}%")

left, right = st.columns(2)
with left:
    st.subheader("Daily trips")
    st.altair_chart(
        alt.Chart(daily).mark_line(point=True).encode(
            x=alt.X("pickup_date:T", title=None), y=alt.Y("trips:Q", title="Trips"),
            tooltip=["pickup_date:T", "trips:Q", "total_revenue:Q"]),
        use_container_width=True)
with right:
    st.subheader("Weekday vs weekend")
    by_dow = daily.groupby("pickup_day_of_week", as_index=False)["trips"].mean()
    order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    st.altair_chart(
        alt.Chart(by_dow).mark_bar().encode(
            x=alt.X("pickup_day_of_week:N", sort=order, title=None),
            y=alt.Y("trips:Q", title="Avg trips per day")),
        use_container_width=True)

def with_period(df: pd.DataFrame) -> pd.DataFrame:
    """Hive partition columns year/month -> 'YYYY-MM', filtered to the selected months."""
    if df.empty or "year" not in df or "month" not in df:
        return df
    period = df["year"].astype(int).astype(str) + "-" + df["month"].astype(int).map("{:02d}".format)
    return df[period.isin(chosen)]


zones = with_period(load_table("zone_hourly_demand"))
left, right = st.columns(2)
with left:
    st.subheader("Top 10 pickup zones")
    top = (zones.groupby(["pickup_borough", "pickup_zone"], as_index=False)["trips"].sum()
           .nlargest(10, "trips"))
    st.altair_chart(
        alt.Chart(top).mark_bar().encode(
            x=alt.X("trips:Q", title="Trips"), y=alt.Y("pickup_zone:N", sort="-x", title=None),
            color=alt.Color("pickup_borough:N", title="Borough")),
        use_container_width=True)
with right:
    st.subheader("Demand by hour and borough")
    heat = zones.groupby(["pickup_borough", "pickup_hour"], as_index=False)["trips"].sum()
    st.altair_chart(
        alt.Chart(heat).mark_rect().encode(
            x=alt.X("pickup_hour:O", title="Hour of day"),
            y=alt.Y("pickup_borough:N", title=None),
            color=alt.Color("trips:Q", title="Trips")),
        use_container_width=True)

st.subheader("Payment types")
payments = with_period(load_table("payment_type_summary"))
st.dataframe(payments.groupby("payment_type_desc", as_index=False)[["trips", "total_revenue"]]
             .sum().sort_values("trips", ascending=False), hide_index=True,
             use_container_width=True)

st.divider()
st.subheader("Pipeline health")
runs = load_run_metrics()
if not runs.empty:
    runs["month"] = runs["year"].astype(str) + "-" + runs["month"].astype(int).map("{:02d}".format)
    show = runs[["month", "raw_rows", "clean_rows", "rejected_rows", "retention_ratio",
                 "checks_passed", "checks_total", "pipeline_seconds"]].sort_values("month")
    st.dataframe(show, hide_index=True, use_container_width=True)
    reasons = pd.DataFrame(
        [{"month": r["month"], "reason": k, "rows": v}
         for _, r in runs.iterrows() for k, v in (r["rejections_by_reason"] or {}).items()]
    )
    if not reasons.empty:
        st.caption("Rows rejected by cleaning rule")
        st.altair_chart(
            alt.Chart(reasons).mark_bar().encode(
                x=alt.X("rows:Q", title="Rows"), y=alt.Y("reason:N", sort="-x", title=None),
                color="month:N"),
            use_container_width=True)
