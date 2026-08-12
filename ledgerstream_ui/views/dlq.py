"""Dead-Letter Queue, Circuit Breaker & Auto-Healing control panel."""

import time
import uuid
import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, badge, empty_state, card
from ..charts import dlq_error_chart


def render(ctx: Ctx) -> None:
    t = ctx.t
    section_header(
        "Smart DLQ & Auto-Healing",
        "Isolamento dei messaggi corrotti (circuit breaker per bot/connettore) con riparazione e reprocessing automatico.",
        "🚨",
    )

    broker = ctx.broker
    dlq_log = broker.dlq_topic_log

    k1, k2, k3 = st.columns(3)
    with k1:
        kpi_card("Messaggi in DLQ", str(len(dlq_log)), tone="danger" if dlq_log else "success")
    with k2:
        kpi_card("Bot isolati (circuit breaker)", str(len(broker.isolated_bots)), tone="warning" if broker.isolated_bots else None)
    with k3:
        kpi_card("Connettori con errori attivi", str(len(broker.bot_error_counts)))

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    ca, cb = st.columns(2)
    with ca, card("🧪 Simula evento corrotto da bot esterno"):
        st.caption("Inietta un payload malformato (op non valido, importo negativo, entry_id nullo) per testare validazione e DLQ.")
        if st.button("Inietta evento corrotto", width="stretch"):
            poisoned_event = {
                "event_id": str(uuid.uuid4()),
                "op": "INVALID_OP",
                "ts_ms": int(time.time() * 1000),
                "after": {"entry_id": None, "amount": -999.00, "status": "UNKNOWN_ENUM"},
                "source": {"table": "ledger_entries", "db": "operational_db", "connector": "rogue_bot_service", "txId": "tx_err_99"},
            }
            broker.publish_events(ctx.topic_raw, [poisoned_event])
            st.warning("Evento corrotto inviato dal connettore 'rogue_bot_service'.")
            st.rerun()

    with cb, card("🔄 Ripara e riprocessa DLQ"):
        st.caption("Applica le regole di force-repair (entry_id, amount, status, op) e rivalida ogni messaggio prima di reiniettarlo nel topic.")
        if st.button("Auto-Healing Replay", type="primary", width="stretch", disabled=not dlq_log):
            success, failed = broker.replay_and_heal_dlq_messages()
            if success > 0:
                consumed = broker.consume_events(ctx.topic_raw)
                ctx.run_pipeline_on(consumed)
            if success or failed:
                st.success(f"Riparati e riprocessati {success} messaggi. Non riparabili: {failed}.")
            st.rerun()

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    if broker.isolated_bots:
        with card("⛔ Connettori isolati dal Circuit Breaker"):
            rows = [{"connettore": b, "errori_consecutivi": broker.bot_error_counts.get(b, 0)} for b in broker.isolated_bots]
            st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
            st.caption("Ogni nuovo evento da questi connettori viene instradato direttamente in DLQ finché non si esegue un Auto-Healing Replay (che resetta il breaker).")

    if not dlq_log:
        empty_state("✅", "Zero messaggi in errore", "La Dead-Letter Queue è vuota.")
        return

    error_counts = pd.Series([d["error_code"] for d in dlq_log]).value_counts().rename_axis("error_code").reset_index(name="count")
    c_chart, c_table = st.columns([1, 2])
    with c_chart, card("Codici errore"):
        st.altair_chart(dlq_error_chart(error_counts, t), width="stretch")
    with c_table, card("📋 Messaggi in quarantena"):
        for item in reversed(dlq_log[-20:]):
            with st.expander(f"{item['error_code']} · tabella {item['client_audit'].get('source_table','?')} · connettore {item['client_audit'].get('connector','?')}"):
                badge(item["error_code"], "danger")
                st.caption(item["diagnostic_explanation"])
                st.json(item["original_payload"])
