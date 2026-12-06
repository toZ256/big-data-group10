"""Interactive Streamlit + DuckDB + Plotly dashboard for real-time fraud monitoring."""

from __future__ import annotations

import time
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

PARQUET_ROOT = Path("data/parquet/scored_transactions")
PARQUET_GLOB = "data/parquet/scored_transactions/**/*.parquet"

st.set_page_config(
    page_title="PaySim1 Real-Time Fraud Detection",
    page_icon="🛡️",
    layout="wide",
)


def parquet_files_exist() -> bool:
    """Check whether at least one committed Parquet part file exists."""
    if not PARQUET_ROOT.exists():
        return False
    return any(PARQUET_ROOT.rglob("*.parquet"))


def query_dashboard_data(min_risk: int) -> dict | None:
    """Query KPIs, chart aggregations, and latest alerts safely via DuckDB."""
    con = duckdb.connect(database=":memory:")
    try:
        base_relation = f"read_parquet('{PARQUET_GLOB}', hive_partitioning=true)"

        kpi_df = con.execute(
            f"""
            SELECT
                COUNT(*)::BIGINT AS total_tx,
                COALESCE(SUM(CASE WHEN predicted_fraud = 1 THEN 1 ELSE 0 END), 0)::BIGINT AS detected_alerts,
                COALESCE(SUM(CASE WHEN isFraud = 1 THEN 1 ELSE 0 END), 0)::BIGINT AS actual_fraud,
                COALESCE(SUM(CASE WHEN isFraud = 1 AND predicted_fraud = 1 THEN 1 ELSE 0 END), 0)::BIGINT AS true_positives,
                COALESCE(SUM(CASE WHEN isFraud = 1 AND isFlaggedFraud = 1 THEN 1 ELSE 0 END), 0)::BIGINT AS legacy_tp,
                COALESCE(SUM(CASE WHEN isFraud = 1 AND predicted_fraud = 1 THEN amount ELSE 0.0 END), 0.0)::DOUBLE AS saved_amount
            FROM {base_relation}
            """
        ).fetchdf()

        bar_df = con.execute(
            f"""
            SELECT
                type,
                recommended_action,
                COUNT(*)::BIGINT AS jumlah_transaksi
            FROM {base_relation}
            GROUP BY type, recommended_action
            ORDER BY type, recommended_action
            """
        ).fetchdf()

        scatter_df = con.execute(
            f"""
            SELECT
                amount,
                risk_score,
                type,
                nameOrig,
                recommended_action,
                CASE WHEN isFraud = 1 THEN 'Fraud Aktual' ELSE 'Normal' END AS status_aktual
            FROM {base_relation}
            WHERE amount > 0
            ORDER BY processed_at DESC
            LIMIT 2500
            """
        ).fetchdf()

        alerts_df = con.execute(
            f"""
            SELECT
                processed_at,
                step,
                type,
                amount,
                nameOrig,
                oldbalanceOrg,
                nameDest,
                risk_score,
                recommended_action,
                isFraud,
                isFlaggedFraud
            FROM {base_relation}
            WHERE risk_score >= ?
            ORDER BY processed_at DESC
            LIMIT 20
            """,
            [min_risk],
        ).fetchdf()

        return {
            "kpi": kpi_df.iloc[0].to_dict(),
            "bar": bar_df,
            "scatter": scatter_df,
            "alerts": alerts_df,
        }
    finally:
        con.close()


def render_sidebar() -> tuple[bool, int]:
    """Render sidebar controls and prescriptive policy legend."""
    with st.sidebar:
        st.header("Pengaturan Monitor")
        auto_refresh = st.toggle("Auto-Refresh (3 detik)", value=True)
        min_risk = st.slider(
            "Filter Skor Risiko Minimum",
            min_value=0,
            max_value=100,
            value=70,
            step=5,
        )

        st.divider()
        st.subheader("Kebijakan Preskriptif")
        st.error("**Skor >= 70 — AUTO-HOLD & VERIFIKASI OTP**\n\nTransaksi ditahan otomatis untuk verifikasi nasabah.")
        st.warning("**Skor 45–69 — FLAG REVIEW ANALIS**\n\nTransaksi diteruskan dengan antrean audit analis fraud.")
        st.success("**Skor < 45 — LOLOS OTOMATIS**\n\nRisiko rendah, diproses normal tanpa friksi.")

    return auto_refresh, min_risk


def render_kpis(kpi: dict) -> None:
    """Render the 4 top-level KPI metric cards."""
    total_tx = int(kpi["total_tx"])
    detected_alerts = int(kpi["detected_alerts"])
    actual_fraud = int(kpi["actual_fraud"])
    true_positives = int(kpi["true_positives"])
    legacy_tp = int(kpi["legacy_tp"])
    saved_amount = float(kpi["saved_amount"])

    if actual_fraud > 0:
        model_recall = (true_positives / actual_fraud) * 100.0
        legacy_recall = (legacy_tp / actual_fraud) * 100.0
        recall_str = f"{model_recall:.1f}%"
        recall_delta = f"{model_recall - legacy_recall:+.1f}% vs Sistem Lama ({legacy_recall:.1f}%)"
    else:
        recall_str = "N/A"
        recall_delta = "Belum ada data fraud aktual"

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Transaksi Diproses", f"{total_tx:,}")
    col2.metric(
        "Alert Fraud Terdeteksi",
        f"{detected_alerts:,}",
        delta=f"Fraud Aktual: {actual_fraud:,}",
        delta_color="off",
    )
    col3.metric(
        "Recall Deteksi Fraud (%)",
        recall_str,
        delta=recall_delta,
    )
    col4.metric(
        "Potensi Dana Diselamatkan",
        f"${saved_amount:,.2f}",
        delta=f"True Positives: {true_positives:,} kasus",
        delta_color="normal",
    )


def render_charts(bar_df: pd.DataFrame, scatter_df: pd.DataFrame) -> None:
    """Render side-by-side Plotly interactive charts."""
    left_col, right_col = st.columns(2)

    action_colors = {
        "AUTO-HOLD & VERIFIKASI OTP": "#d62728",
        "FLAG REVIEW ANALIS": "#ff7f0e",
        "LOLOS OTOMATIS": "#2ca02c",
    }

    with left_col:
        st.subheader("Distribusi Transaksi per Tipe & Aksi")
        if bar_df.empty:
            st.info("Menunggu data untuk grafik distribusi...")
        else:
            fig_bar = px.bar(
                bar_df,
                x="type",
                y="jumlah_transaksi",
                color="recommended_action",
                barmode="group",
                color_discrete_map=action_colors,
                labels={
                    "type": "Tipe Transaksi",
                    "jumlah_transaksi": "Jumlah Transaksi",
                    "recommended_action": "Aksi Rekomendasi",
                },
            )
            fig_bar.update_layout(margin=dict(t=20, b=20, l=10, r=10), legend_title_text="Aksi")
            st.plotly_chart(fig_bar, use_container_width=True)

    with right_col:
        st.subheader("Nominal Transaksi (Log) vs Skor Risiko")
        if scatter_df.empty:
            st.info("Menunggu data untuk scatter plot...")
        else:
            fig_scatter = px.scatter(
                scatter_df,
                x="amount",
                y="risk_score",
                color="status_aktual",
                log_x=True,
                opacity=0.72,
                color_discrete_map={"Normal": "#1f77b4", "Fraud Aktual": "#d62728"},
                hover_data=["type", "nameOrig", "recommended_action"],
                labels={
                    "amount": "Nominal Transaksi (Log Scale)",
                    "risk_score": "Skor Risiko",
                    "status_aktual": "Label Aktual",
                },
            )
            fig_scatter.update_layout(margin=dict(t=20, b=20, l=10, r=10), legend_title_text="Status")
            st.plotly_chart(fig_scatter, use_container_width=True)


def render_alerts_table(alerts_df: pd.DataFrame, min_risk: int) -> None:
    """Render the live top-20 high-risk alerts table."""
    st.subheader(f"Live Alert — 20 Transaksi Berisiko Terbaru (Skor >= {min_risk})")
    if alerts_df.empty:
        st.info(f"Belum ada transaksi dengan risk_score >= {min_risk}.")
        return

    display_df = alerts_df.copy()
    display_df["amount"] = display_df["amount"].map(lambda x: f"${x:,.2f}")
    display_df["oldbalanceOrg"] = display_df["oldbalanceOrg"].map(lambda x: f"${x:,.2f}")
    st.dataframe(display_df, use_container_width=True, hide_index=True)


def main() -> None:
    st.title("🛡️ PaySim1 Real-Time Mobile Money Fraud Detection")
    st.caption("Pipeline Streaming: Kafka (KRaft) → PySpark Structured Streaming → Parquet → DuckDB & Streamlit")

    auto_refresh, min_risk = render_sidebar()

    if not parquet_files_exist():
        st.info(
            "Menunggu batch Parquet pertama dari Spark di `data/parquet/scored_transactions`... "
            "Pastikan `docker compose up` dan `producer.py` sudah berjalan."
        )
    else:
        try:
            data = query_dashboard_data(min_risk)
            if data is not None:
                render_kpis(data["kpi"])
                st.divider()
                render_charts(data["bar"], data["scatter"])
                st.divider()
                render_alerts_table(data["alerts"], min_risk)
        except duckdb.Error as exc:
            st.warning(
                "Spark sedang menulis partisi Parquet baru; membaca ulang pada refresh berikutnya. "
                f"Detail: `{exc}`"
            )

    if auto_refresh:
        time.sleep(3)
        st.rerun()


if __name__ == "__main__":
    main()
