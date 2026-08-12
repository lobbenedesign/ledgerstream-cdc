"""Control Tower overview: pipeline health, SLA/latency, throughput, reconciliation, Gold KPIs."""

import time
import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, badge, empty_state, card
from ..charts import revenue_by_status_chart, status_donut_chart, throughput_area_chart
from src.ledgerstream_cdc.config import GOLD_DIR


def _throughput_bucket_df(raw_topic_log) -> pd.DataFrame:
    if not raw_topic_log:
        return pd.DataFrame(columns=["bucket", "events"])
    ts = [r["timestamp"] / 1000.0 for r in raw_topic_log]
    df = pd.DataFrame({"ts": pd.to_datetime(ts, unit="s")})
    df["bucket"] = df["ts"].dt.floor("min")
    return df.groupby("bucket").size().reset_index(name="events")


def _avg_ingestion_latency_ms(raw_topic_log) -> float:
    """Latency = broker publish time - CDC WAL capture time (ts_ms), over the most recent events."""
    recent = raw_topic_log[-50:]
    deltas = []
    for r in recent:
        ts_ms = r.get("value", {}).get("ts_ms")
        if ts_ms:
            deltas.append(max(r["timestamp"] - ts_ms, 0))
    if not deltas:
        return 0.0
    return sum(deltas) / len(deltas)


def render(ctx: Ctx) -> None:
    t = ctx.t
    metrics = ctx.broker.get_metrics()
    is_healthy = metrics["status"] == "HEALTHY"

    # --- Alerting threshold (maps to job requirement: "monitoraggio, alerting ... soglie") ---
    if "dlq_alert_threshold" not in st.session_state:
        st.session_state.dlq_alert_threshold = 3

    top_l, top_r = st.columns([4, 1])
    with top_l:
        section_header(
            "Control Tower",
            "Salute della pipeline, latenza di ingestion, throughput e riconciliazione dati end-to-end.",
            "📡",
        )
    with top_r:
        st.number_input(
            "Soglia alert DLQ", min_value=1, max_value=100, key="dlq_alert_threshold",
            help="Numero di messaggi in Dead-Letter Queue oltre il quale la pipeline viene segnalata come CRITICA.",
        )

    breach = metrics["total_dlq_events"] >= st.session_state.dlq_alert_threshold
    if breach:
        badge(f"🚨 SOGLIA DLQ SUPERATA ({metrics['total_dlq_events']} ≥ {st.session_state.dlq_alert_threshold})", "danger")
    elif is_healthy:
        badge("PIPELINE HEALTHY", "success")
    else:
        badge("DLQ MESSAGES DETECTED", "warning")

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    avg_latency = _avg_ingestion_latency_ms(ctx.broker.raw_topic_log)
    k1, k2, k3, k4, k5 = st.columns(5)
    with k1:
        kpi_card("Eventi Catturati", str(metrics["total_raw_events"]), "Topic ledgerstream.cdc.operational_db")
    with k2:
        kpi_card("Offset Processato", str(metrics["raw_offset_committed"]), "Extract-once, nessun replay duplicato")
    with k3:
        tone = "danger" if breach else ("warning" if metrics["total_dlq_events"] > 0 else "success")
        kpi_card("Messaggi in DLQ", str(metrics["total_dlq_events"]), "Isolati per auto-healing / replay", tone)
    with k4:
        kpi_card("Bot Isolati", str(metrics["isolated_bots_count"]), "Circuit breaker (≥5 errori consecutivi)")
    with k5:
        lat_tone = "danger" if avg_latency > 500 else ("warning" if avg_latency > 150 else "success")
        kpi_card("Latenza Ingestion (avg)", f"{avg_latency:.0f} ms", "WAL capture → topic publish", lat_tone)

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    c_throughput, c_ops = st.columns([2, 1])
    with c_throughput:
        with card("📈 Throughput eventi (per minuto)"):
            tdf = _throughput_bucket_df(ctx.broker.raw_topic_log)
            if tdf.empty:
                st.caption("Nessun evento ancora pubblicato sul topic. Esegui una transazione per popolare il grafico.")
            else:
                st.altair_chart(throughput_area_chart(tdf, t), width="stretch")
    with c_ops:
        with card("🧭 Stato Engine"):
            st.markdown(f"**Connettore sorgente:** `SQLITE_EMBEDDED (WAL)`")
            st.markdown(f"**Consumer group:** `ledgerstream-medallion-workers`")
            st.markdown(f"**Topic raw:** `{ctx.topic_raw}`")
            st.markdown(f"**Topic DLQ:** `{ctx.topic_dlq}`")

    # --- Data reconciliation / zero data loss certification ---
    section_header(
        "Data Reconciliation & Parity Verifier",
        "Verifica in tempo reale la parità riga-per-riga e il checksum tra il DB operazionale sorgente e la tabella Silver, per certificare Extract-Once / Zero Data Loss.",
        "🛡️",
    )
    recon = ctx.medallion.verify_data_reconciliation(ctx.cdc.db_path)
    rc1, rc2, rc3, rc4 = st.columns(4)
    with rc1:
        kpi_card("Record DB Sorgente", str(recon["db_rows"]))
    with rc2:
        kpi_card("Record Silver Lakehouse", str(recon["silver_rows"]))
    with rc3:
        kpi_card("Checksum Sorgente (€)", f"{recon.get('db_checksum_total', 0):,.2f}")
    with rc4:
        tone = "success" if recon["parity_match"] else "danger"
        kpi_card("Certificato Integrità", "100% PARITY" if recon["parity_match"] else "DISCREPANZA", tone=tone)

    a1, a2 = st.columns([1, 3])
    with a1:
        if st.button("⚡ Auto-Riconcilia Data Drift", width="stretch"):
            res = ctx.medallion.auto_reconcile_drift(ctx.cdc.db_path)
            st.success(f"Riconciliazione completata su {res['reconciled_rows']} record.")
            st.rerun()

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    # --- Gold layer business KPIs ---
    section_header("Gold Layer — KPI di Business", "Fatturato e distribuzione ordini aggregati per stato (Centrale Eventi).", "💰")
    gold_file = GOLD_DIR / "kpi_revenue_summary.parquet"
    if gold_file.exists():
        gold_df = ctx.duckdb_con.execute(f"SELECT * FROM read_parquet('{gold_file}')").fetchdf()
        gc1, gc2 = st.columns([2, 1])
        with gc1:
            st.altair_chart(revenue_by_status_chart(gold_df, t), width="stretch")
        with gc2:
            st.altair_chart(status_donut_chart(gold_df, t), width="stretch")
        st.dataframe(
            gold_df.style.format({"total_revenue": "€{:,.2f}", "avg_order_value": "€{:,.2f}"}),
            width="stretch", hide_index=True,
        )
    else:
        empty_state("💤", "Nessun dato Gold ancora disponibile", "Esegui una transazione o la simulazione guidata dalla sidebar per popolare la pipeline.")
