"""Control Tower overview: pipeline health, SLA/latency, throughput, reconciliation, Gold KPIs."""

import time
import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, badge, empty_state, card
from ..charts import amount_by_status_chart, status_donut_chart, throughput_area_chart, latency_percentiles_chart
from src.ledgerstream_cdc.config import GOLD_DIR


def _throughput_bucket_df(raw_topic_log) -> pd.DataFrame:
    if not raw_topic_log:
        return pd.DataFrame(columns=["bucket", "events"])
    ts = [r["timestamp"] / 1000.0 for r in raw_topic_log]
    df = pd.DataFrame({"ts": pd.to_datetime(ts, unit="s")})
    df["bucket"] = df["ts"].dt.floor("min")
    return df.groupby("bucket").size().reset_index(name="events")


def _ingestion_latency_samples_ms(raw_topic_log, window: int = 200) -> list:
    """Per-event latency = broker publish time - CDC WAL capture time (ts_ms), most recent `window` events."""
    recent = raw_topic_log[-window:]
    deltas = []
    for r in recent:
        ts_ms = r.get("value", {}).get("ts_ms")
        if ts_ms:
            deltas.append(max(r["timestamp"] - ts_ms, 0))
    return deltas


def _latency_percentiles_ms(deltas: list) -> dict:
    """p50/p95/p99 instead of a plain average — the SLA language a streaming
    system is actually judged on, since a mean hides the tail-latency spikes
    that a single slow batch or a GC pause would otherwise mask."""
    if not deltas:
        return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
    s = pd.Series(deltas, dtype="float64")
    return {
        "p50": float(s.quantile(0.50)),
        "p95": float(s.quantile(0.95)),
        "p99": float(s.quantile(0.99)),
    }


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

    latency_samples = _ingestion_latency_samples_ms(ctx.broker.raw_topic_log)
    latency_pct = _latency_percentiles_ms(latency_samples)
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
        lat_tone = "danger" if latency_pct["p95"] > 500 else ("warning" if latency_pct["p95"] > 150 else "success")
        kpi_card("Latenza Ingestion (p95)", f"{latency_pct['p95']:.0f} ms", f"p50 {latency_pct['p50']:.0f} ms · p99 {latency_pct['p99']:.0f} ms", lat_tone)

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    c_throughput, c_latency, c_ops = st.columns([2, 1, 1])
    with c_throughput:
        with card("📈 Throughput eventi (per minuto)"):
            tdf = _throughput_bucket_df(ctx.broker.raw_topic_log)
            if tdf.empty:
                st.caption("Nessun evento ancora pubblicato sul topic. Esegui una transazione per popolare il grafico.")
            else:
                st.altair_chart(throughput_area_chart(tdf, t), width="stretch")
    with c_latency:
        with card("⏱️ Latenza (p50/p95/p99)"):
            if not latency_samples:
                st.caption("Nessun campione ancora disponibile.")
            else:
                lat_df = pd.DataFrame(
                    {"percentile": ["p50", "p95", "p99"], "latency_ms": [latency_pct["p50"], latency_pct["p95"], latency_pct["p99"]]}
                )
                st.altair_chart(latency_percentiles_chart(lat_df, t), width="stretch")
                st.caption(f"Calcolata sugli ultimi {len(latency_samples)} eventi pubblicati.")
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
        kpi_card("Checksum Sorgente", f"{recon.get('db_checksum_total', 0):,.2f}")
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
    section_header("Gold Layer — KPI di Ledger", "Importi e distribuzione dei movimenti aggregati per stato.", "💰")
    gold_file = GOLD_DIR / "kpi_ledger_summary.parquet"
    if gold_file.exists():
        gold_df = ctx.duckdb_con.execute(f"SELECT * FROM read_parquet('{gold_file}')").fetchdf()
        gc1, gc2 = st.columns([2, 1])
        with gc1:
            st.altair_chart(amount_by_status_chart(gold_df, t), width="stretch")
        with gc2:
            st.altair_chart(status_donut_chart(gold_df, t), width="stretch")
        st.dataframe(
            gold_df.style.format({"total_amount": "{:,.2f}", "avg_entry_amount": "{:,.2f}"}),
            width="stretch", hide_index=True,
        )
    else:
        empty_state("💤", "Nessun dato Gold ancora disponibile", "Esegui una transazione o la simulazione guidata dalla sidebar per popolare la pipeline.")
