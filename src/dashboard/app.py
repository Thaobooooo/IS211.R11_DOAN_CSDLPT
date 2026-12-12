"""Minimal 1-screen Streamlit dashboard for DDBR1103 Real-Time ETL Anomaly Monitoring."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.common.schema import CITUS_DSN  # noqa: E402

st.set_page_config(
    page_title="DDBR1103 — Real-Time ETL Inconsistency Monitor",
    layout="wide",
)

st.title("Real-Time Data Inconsistency Detection in Distributed ETL Pipelines (TGBEM)")
st.caption("Kafka (3 Partitions, key=entity_id) -> Sliding Window Dynamic Graph -> Online TGBEM -> PostgreSQL Citus (2 Workers)")

if st.button("Refresh Data"):
    st.rerun()


@st.cache_data(ttl=3)
def load_dashboard_data() -> dict[str, pd.DataFrame | int]:
    conn = psycopg2.connect(CITUS_DSN)
    try:
        total_events = pd.read_sql("SELECT count(*) AS cnt FROM etl_events;", conn).iloc[0]["cnt"]
        total_alerts = pd.read_sql("SELECT count(*) AS cnt FROM anomaly_alerts;", conn).iloc[0]["cnt"]
        workers_df = pd.read_sql(
            "SELECT node_name, node_port FROM citus_get_active_worker_nodes() ORDER BY node_name;",
            conn,
        )
        shards_df = pd.read_sql(
            """
            SELECT nodename, count(*) AS shard_count
            FROM citus_shards
            WHERE table_name = 'etl_events'::regclass
            GROUP BY nodename
            ORDER BY nodename;
            """,
            conn,
        )
        site_df = pd.read_sql(
            """
            SELECT source_id, count(*) AS event_count
            FROM etl_events
            GROUP BY source_id
            ORDER BY source_id;
            """,
            conn,
        )
        part_df = pd.read_sql(
            """
            SELECT source_partition, count(*) AS event_count
            FROM etl_events
            GROUP BY source_partition
            ORDER BY source_partition;
            """,
            conn,
        )
        windows_df = pd.read_sql(
            """
            SELECT window_end, num_events, num_anomalies, avg_score, avg_latency_ms, throughput_eps
            FROM window_metrics
            ORDER BY window_end DESC
            LIMIT 40;
            """,
            conn,
        )
        alerts_df = pd.read_sql(
            """
            SELECT a.detected_at, a.entity_id, a.source_id, e.table_name, e.etl_stage,
                   a.source_partition,
                   round(a.anomaly_score::numeric, 4) AS score,
                   a.anomaly_type_gt AS fault_type,
                   round(a.latency_ms::numeric, 2) AS latency_ms
            FROM anomaly_alerts a
            JOIN etl_events e
              ON a.entity_id = e.entity_id AND a.event_id = e.event_id
            ORDER BY a.detected_at DESC
            LIMIT 25;
            """,
            conn,
        )
        return {
            "total_events": int(total_events),
            "total_alerts": int(total_alerts),
            "workers_df": workers_df,
            "shards_df": shards_df,
            "site_df": site_df,
            "part_df": part_df,
            "windows_df": windows_df.sort_values("window_end"),
            "alerts_df": alerts_df,
        }
    finally:
        conn.close()


try:
    data = load_dashboard_data()
except Exception as exc:
    st.error(f"Cannot connect to PostgreSQL Citus ({CITUS_DSN}): {exc}")
    st.stop()

windows_df: pd.DataFrame = data["windows_df"]  # type: ignore[assignment]
total_events: int = data["total_events"]  # type: ignore[assignment]
total_alerts: int = data["total_alerts"]  # type: ignore[assignment]
workers_df: pd.DataFrame = data["workers_df"]  # type: ignore[assignment]

avg_lat = float(windows_df["avg_latency_ms"].mean()) if not windows_df.empty else 0.0
avg_eps = float(windows_df["throughput_eps"].mean()) if not windows_df.empty else 0.0
anom_rate = (total_alerts / total_events * 100.0) if total_events > 0 else 0.0

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Total ETL Events", f"{total_events:,}")
c2.metric("Detected Anomalies", f"{total_alerts:,}", f"{anom_rate:.1f}%")
c3.metric("Avg End-to-End Latency", f"{avg_lat:.1f} ms")
c4.metric("Avg Throughput", f"{avg_eps:.1f} ev/s")
c5.metric("Active Citus Workers", f"{len(workers_df)}")

col_left, col_right = st.columns(2)

with col_left:
    st.subheader("Online Anomaly Score & Alerts per Window")
    if not windows_df.empty:
        fig_win = px.line(
            windows_df,
            x="window_end",
            y=["avg_score"],
            markers=True,
            labels={"window_end": "Window End (UTC)", "value": "Mean Anomaly Score"},
        )
        st.plotly_chart(fig_win, use_container_width=True)
    else:
        st.info("No window metrics recorded yet.")

with col_right:
    st.subheader("Distributed Storage: Citus Shards & Kafka Co-Partitioning")
    tab1, tab2, tab3 = st.tabs(["Events by Source", "Kafka Partitions (entity_id)", "Citus Shards per Worker"])
    with tab1:
        site_df: pd.DataFrame = data["site_df"]  # type: ignore[assignment]
        if not site_df.empty:
            fig_site = px.bar(site_df, x="source_id", y="event_count", color="source_id")
            st.plotly_chart(fig_site, use_container_width=True)
    with tab2:
        part_df: pd.DataFrame = data["part_df"]  # type: ignore[assignment]
        if not part_df.empty:
            part_df["source_partition"] = part_df["source_partition"].astype(str)
            fig_part = px.bar(part_df, x="source_partition", y="event_count", color="source_partition")
            st.plotly_chart(fig_part, use_container_width=True)
    with tab3:
        shards_df: pd.DataFrame = data["shards_df"]  # type: ignore[assignment]
        if not shards_df.empty:
            fig_shard = px.bar(shards_df, x="nodename", y="shard_count", color="nodename")
            st.plotly_chart(fig_shard, use_container_width=True)

st.subheader("Latest Real-Time Anomaly Alerts")
st.dataframe(data["alerts_df"], use_container_width=True, hide_index=True)
