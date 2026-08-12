#!/usr/bin/env python3
"""
LedgerStream CDC — Streamlit UI entrypoint.
by Lobbene Giuseppe Design — Copyright (c) 2025. All rights reserved.

Thin orchestrator only: session-state bootstrap, sidebar navigation +
pipeline controls, dispatch to ledgerstream_ui.views. All rendering logic lives
in ledgerstream_ui/ so this file stays readable as the app grows.
"""

import time
import uuid
import duckdb
import streamlit as st

from src.ledgerstream_cdc.real_cdc import RealCDCEngine
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.iceberg_storage import IcebergTableManager
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW, TOPIC_DLQ, load_active_config

from ledgerstream_ui.theme import get_tokens, inject_css
from ledgerstream_ui.components import topbar, sidebar_footer
from ledgerstream_ui.context import Ctx
from ledgerstream_ui.brand import APP_NAME, APP_MARK, VERSION
from ledgerstream_ui.views import overview, cdc_stream, db_studio, medallion, iceberg, dlq, audit, config as config_view, guide

st.set_page_config(
    page_title=APP_NAME,
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# --------------------------------------------------------------------------
# Session state bootstrap — guarded with hasattr checks so a Streamlit
# hot-rerun that reuses a stale (pre-code-change) instance from a previous
# server process never crashes with AttributeError on a "new" method.
# --------------------------------------------------------------------------
if "cfg" not in st.session_state:
    st.session_state.cfg = load_active_config()
if "cdc" not in st.session_state:
    st.session_state.cdc = RealCDCEngine()
if "broker" not in st.session_state:
    st.session_state.broker = EventBroker()
if "medallion" not in st.session_state or not hasattr(st.session_state.medallion, "verify_data_reconciliation"):
    st.session_state.medallion = MedallionProcessor()
if "iceberg" not in st.session_state or not hasattr(st.session_state.iceberg, "get_time_travel_history"):
    st.session_state.iceberg = IcebergTableManager()
if "duckdb_con" not in st.session_state:
    # One shared read-only-ish query connection for all views (Bronze/Silver/Gold
    # browsing, Gold charts) instead of each view opening its own duckdb.connect()
    # on every rerun.
    st.session_state.duckdb_con = duckdb.connect(database=":memory:")
if "theme_mode" not in st.session_state:
    st.session_state.theme_mode = "DARK"
if "auto_monitor" not in st.session_state:
    st.session_state.auto_monitor = False
if "nav_section" not in st.session_state:
    st.session_state.nav_section = "Control Tower"

t = get_tokens(dark=(st.session_state.theme_mode == "DARK"))
inject_css(t)

ctx = Ctx(
    t=t,
    cdc=st.session_state.cdc,
    broker=st.session_state.broker,
    medallion=st.session_state.medallion,
    iceberg=st.session_state.iceberg,
    topic_raw=TOPIC_CDC_RAW,
    topic_dlq=TOPIC_DLQ,
    cfg=st.session_state.cfg,
    duckdb_con=st.session_state.duckdb_con,
)

# --------------------------------------------------------------------------
# Sidebar: brand mark, navigation rail, pipeline controls
# --------------------------------------------------------------------------
with st.sidebar:
    st.markdown(
        f"""
        <div style="display:flex;align-items:center;gap:10px;margin-bottom:6px;">
            <div class="tide-brand-mark">{APP_MARK}</div>
            <div>
                <div style="font-weight:800; font-size:1.05rem;">{APP_NAME}</div>
                <div style="font-size:0.72rem; color:{t.text_muted};">Control Plane v{VERSION}</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    theme_choice = st.radio("Tema", ["🌙 Dark", "☀️ Light"], index=0 if st.session_state.theme_mode == "DARK" else 1, horizontal=True, label_visibility="collapsed")
    st.session_state.theme_mode = "DARK" if "Dark" in theme_choice else "LIGHT"

    st.markdown("---")
    st.markdown('<div style="font-size:0.75rem; font-weight:700; letter-spacing:0.05em; color:%s;">NAVIGAZIONE</div>' % t.text_muted, unsafe_allow_html=True)
    nav_options = {
        "Guida": "🎓 Guida rapida",
        "Control Tower": "📡 Control Tower",
        "CDC Stream": "🔍 Real CDC Stream",
        "DB Studio": "🗄️ DB Studio & SQL",
        "Medallion": "🏗️ Medallion Layers",
        "Iceberg": "🧊 Iceberg & Time Travel",
        "DLQ": "🚨 Smart DLQ",
        "Audit": "🛡️ Audit & Compliance",
        "Config": "⚙️ Configuration Studio",
    }
    nav_section = st.radio(
        "Sezioni", list(nav_options.keys()), format_func=lambda k: nav_options[k],
        label_visibility="collapsed", key="nav_section",
    )

    st.markdown("---")
    with st.expander("🎬 Simulazione guidata"):
        st.caption("Esegue 2 INSERT + 1 UPDATE, li propaga sul topic e attraversa l'intera Medallion pipeline.")
        if st.button("▶️ Avvia simulazione", type="primary", width="stretch"):
            pbar = st.progress(0)
            stext = st.empty()

            stext.text("1/5 · Transazioni SQL INSERT...")
            pbar.progress(20)
            entry1 = f"LDG_DEMO_{uuid.uuid4().hex[:4].upper()}"
            entry2 = f"LDG_DEMO_{uuid.uuid4().hex[:4].upper()}"
            ctx.cdc.execute_transaction("INSERT", entry1, account_id="ACC_BARI_01", counterparty_id="CTP_MILANO_07", amount=350.00, currency="EUR", status="PENDING")
            ctx.cdc.execute_transaction("INSERT", entry2, account_id="ACC_ROMA_02", counterparty_id="CTP_TORINO_03", amount=1450.00, currency="EUR", status="SETTLED")
            time.sleep(0.5)

            stext.text("2/5 · UPDATE SQL...")
            pbar.progress(40)
            ctx.cdc.execute_transaction("UPDATE", entry1, account_id="ACC_BARI_01", counterparty_id="CTP_MILANO_07", amount=350.00, currency="EUR", status="REVERSED")
            time.sleep(0.5)

            stext.text("3/5 · Streaming WAL verso il topic...")
            pbar.progress(60)
            events = ctx.cdc.capture_new_cdc_events()
            ctx.broker.publish_events(ctx.topic_raw, events)
            time.sleep(0.5)

            stext.text("4/5 · Medallion Bronze → Silver → Gold...")
            pbar.progress(80)
            consumed = ctx.broker.consume_events(ctx.topic_raw)
            ctx.run_pipeline_on(consumed)
            time.sleep(0.5)

            pbar.progress(100)
            stext.text("5/5 · Completato.")
            st.balloons()
            time.sleep(0.8)
            st.rerun()

    with st.expander("📡 Background Monitor"):
        st.caption("Daemon che sorveglia il DB e propaga automaticamente ogni nuovo cambio.")

        def _on_auto_cdc_events(events):
            if events:
                ctx.broker.publish_events(ctx.topic_raw, events)
                consumed = ctx.broker.consume_events(ctx.topic_raw)
                ctx.run_pipeline_on(consumed)

        if not st.session_state.auto_monitor:
            if st.button("🟢 Attiva daemon", width="stretch"):
                ctx.cdc.start_auto_monitoring_daemon(_on_auto_cdc_events, poll_interval_sec=1.0)
                st.session_state.auto_monitor = True
                st.rerun()
        else:
            st.success("🟢 Monitor attivo")
            if st.button("🔴 Ferma daemon", width="stretch"):
                ctx.cdc.stop_auto_monitoring_daemon()
                st.session_state.auto_monitor = False
                st.rerun()

    with st.expander("✏️ Transazione SQL manuale"):
        op_type = st.selectbox("Operazione", ["INSERT", "UPDATE", "DELETE"])
        entry_id = st.text_input("Entry ID", value=f"LDG_{uuid.uuid4().hex[:4].upper()}")
        account_id = st.text_input("Account ID", value="ACC_BARI_99")
        counterparty_id = st.text_input("Counterparty ID", value="CTP_NAPOLI_12")
        amount = st.number_input("Importo", value=420.0, step=20.0)
        currency = st.selectbox("Valuta", ["EUR", "USD", "GBP", "CHF"])
        status_val = st.selectbox("Stato", ["PENDING", "PROCESSING", "SETTLED", "REVERSED", "FLAGGED"])

        if st.button("⚡ Invia transazione", width="stretch", type="primary"):
            ctx.cdc.execute_transaction(op_type, entry_id, account_id, counterparty_id, amount, currency, status_val)
            events = ctx.cdc.capture_new_cdc_events()
            ctx.broker.publish_events(ctx.topic_raw, events)
            consumed = ctx.broker.consume_events(ctx.topic_raw)
            ctx.run_pipeline_on(consumed)
            st.success(f"{op_type} {entry_id} eseguito.")
            st.rerun()

    sidebar_footer(t)

# --------------------------------------------------------------------------
# Main canvas
# --------------------------------------------------------------------------
env_badge = f"{'🟢' if not st.session_state.auto_monitor else '🟢 LIVE MONITOR'} {st.session_state.theme_mode} MODE"
topbar(t, env_badge)

VIEWS = {
    "Guida": lambda: guide.render(ctx),
    "Control Tower": lambda: overview.render(ctx),
    "CDC Stream": lambda: cdc_stream.render(ctx),
    "DB Studio": lambda: db_studio.render(ctx),
    "Medallion": lambda: medallion.render(ctx),
    "Iceberg": lambda: iceberg.render(ctx),
    "DLQ": lambda: dlq.render(ctx),
    "Audit": lambda: audit.render(ctx),
    "Config": lambda: config_view.render(ctx),
}

VIEWS[st.session_state.nav_section]()
