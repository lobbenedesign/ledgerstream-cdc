"""Onboarding / user guide view."""

import streamlit as st

from ..components import section_header

_SECTIONS = [
    ("📡", "Control Tower", "Salute pipeline, latenza di ingestion, throughput, riconciliazione Sorgente↔Silver e KPI di ricavo Gold Layer con soglia di alert configurabile sui messaggi DLQ."),
    ("🔍", "Real CDC Stream (WAL)", "Log Debezium-style before/after di ogni transazione, con filtri per operazione/tabella e ricerca per Order ID."),
    ("🗄️", "DB Studio & SQL Console", "Esplora le tabelle operative ed esegui query SQL con Quick Snippets; le query distruttive richiedono conferma esplicita."),
    ("🏗️", "Medallion Layers", "Bronze (log grezzo) → Silver (deduplicato) → Gold (KPI aggregati), con freshness watermark e ricalcolo manuale."),
    ("🧊", "Iceberg & Time Travel", "Storico snapshot ACID con diff tra due punti nel tempo (righe aggiunte/rimosse, delta fatturato) ed evoluzione schema."),
    ("🚨", "Smart DLQ & Auto-Healing", "Circuit breaker per connettore, replay con force-repair e rivalidazione completa dello schema prima del reinserimento."),
    ("⚙️", "Configuration Studio", "Catalogo connettori CDC/streaming/AI/governance/security, con badge LIVE (persistito o funzionante) vs SIMULATO (illustrativo)."),
]


def render() -> None:
    section_header(
        "Guida rapida",
        "Cosa fa ogni sezione della control plane e come usarla.",
        "🎓",
    )
    col_a, col_b = st.columns(2)
    for i, (icon, title, desc) in enumerate(_SECTIONS):
        target = col_a if i % 2 == 0 else col_b
        with target:
            st.markdown(
                f"""
                <div class="tide-card">
                    <p class="tide-card-title">{icon} {title}</p>
                    <p class="tide-card-sub" style="margin-bottom:0;">{desc}</p>
                </div>
                """,
                unsafe_allow_html=True,
            )
