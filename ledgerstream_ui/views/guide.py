"""
Executive summary + onboarding view.

This is the first screen anyone opens — recruiter, engineer, or the person
demoing the project — so it leads with a graphical architecture diagram and
headline numbers pulled from the live engine state, not just a wall of
didactic text. The section-by-section reference material still follows
below for people who want the detail.
"""

import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, card

_SECTIONS = [
    ("📡", "Control Tower", "Salute pipeline, percentili di latenza p50/p95/p99, throughput, riconciliazione Sorgente↔Silver e KPI di ledger Gold Layer con soglia di alert configurabile sui messaggi DLQ."),
    ("🔍", "Real CDC Stream (WAL)", "Log Debezium-style before/after di ogni transazione, con filtri per operazione/tabella e ricerca per Entry ID."),
    ("🗄️", "DB Studio & SQL Console", "Esplora le tabelle operative ed esegui query SQL con Quick Snippets; le query distruttive richiedono conferma esplicita."),
    ("🏗️", "Medallion Layers", "Bronze (log grezzo) → Silver (deduplicato) → Gold (KPI aggregati), con freshness watermark e ricalcolo manuale."),
    ("🧊", "Iceberg & Time Travel", "Storico snapshot ACID con diff tra due punti nel tempo (righe aggiunte/rimosse, delta importo netto) ed evoluzione schema."),
    ("🚨", "Smart DLQ & Auto-Healing", "Circuit breaker per connettore, replay con force-repair e rivalidazione completa dello schema prima del reinserimento."),
    ("🛡️", "Audit & Compliance", "Chain of custody crittografica reale (HMAC/SHA-256) sugli snapshot committati e sui payload in ingresso, non simulata."),
    ("⚙️", "Configuration Studio", "Catalogo connettori CDC/streaming/AI/governance/security, con badge LIVE (persistito o funzionante) vs SIMULATO (illustrativo)."),
]


def _architecture_svg(t) -> str:
    """Renders the CDC -> broker -> Medallion -> Iceberg -> dashboard flow as an
    actual diagram instead of ASCII art, using theme tokens so it stays legible
    in both dark and light mode."""
    stages = [
        ("DB Operazionale", "SQLite WAL / PostgreSQL", t.text),
        ("CDC Engine", "trigger WAL → evento", t.brand),
        ("Event Broker", "schema · DLQ · breaker", t.info),
        ("Medallion", "Bronze → Silver → Gold", t.warning),
        ("Iceberg Catalog", "snapshot · time travel", t.success),
        ("Control Tower", "dashboard live", t.text),
    ]
    box_w, box_h, gap = 168, 92, 26
    total_w = len(stages) * box_w + (len(stages) - 1) * gap + 40
    svg_h = 170

    # Markdown treats any line indented by 4+ spaces as a preformatted code
    # block, so this builds every element as a single unindented line —
    # otherwise Streamlit's st.markdown(unsafe_allow_html=True) shows the
    # raw SVG source as text instead of rendering it.
    boxes = []
    arrows = []
    for i, (title, subtitle, accent) in enumerate(stages):
        x = 20 + i * (box_w + gap)
        y = (svg_h - box_h) // 2
        boxes.append(
            f'<rect x="{x}" y="{y}" width="{box_w}" height="{box_h}" rx="10" fill="{t.surface}" stroke="{t.border}" stroke-width="1.5" />'
            f'<rect x="{x}" y="{y}" width="6" height="{box_h}" rx="3" fill="{accent}" />'
            f'<text x="{x + 20}" y="{y + 38}" font-size="14" font-weight="700" fill="{t.text}">{title}</text>'
            f'<text x="{x + 20}" y="{y + 60}" font-size="11.5" fill="{t.text_muted}">{subtitle}</text>'
        )
        if i < len(stages) - 1:
            ax1 = x + box_w
            ax2 = x + box_w + gap
            ay = svg_h // 2
            arrows.append(
                f'<line x1="{ax1}" y1="{ay}" x2="{ax2 - 10}" y2="{ay}" stroke="{t.text_faint}" stroke-width="2" />'
                f'<polygon points="{ax2-10},{ay-5} {ax2},{ay} {ax2-10},{ay+5}" fill="{t.text_faint}" />'
            )

    svg_body = "".join(arrows) + "".join(boxes)
    return f'<svg viewBox="0 0 {total_w} {svg_h}" width="100%" height="{svg_h}" xmlns="http://www.w3.org/2000/svg">{svg_body}</svg>'


def render(ctx: Ctx) -> None:
    section_header(
        "LedgerStream CDC — Executive Summary",
        "Change Data Capture, event streaming, Medallion lakehouse e catalogo stile Iceberg su un dominio dati bancario, eseguiti in locale senza Docker obbligatorio.",
        "🎓",
    )

    with card("🧭 Flusso end-to-end"):
        st.markdown(_architecture_svg(ctx.t), unsafe_allow_html=True)

    metrics = ctx.broker.get_metrics()
    snapshots = ctx.iceberg.get_time_travel_history()
    recon = ctx.medallion.verify_data_reconciliation(ctx.cdc.db_path)

    h1, h2, h3, h4 = st.columns(4)
    with h1:
        kpi_card("Movimenti catturati", str(metrics["total_raw_events"]), "Sessione corrente")
    with h2:
        parity_ok = recon.get("parity_match", False)
        kpi_card("Integrità dati", "100% PARITY" if parity_ok else "DRIFT", "Sorgente ↔ Silver", tone="success" if parity_ok else "danger")
    with h3:
        tone = "success" if metrics["total_dlq_events"] == 0 else "warning"
        kpi_card("Stato pipeline", "HEALTHY" if metrics["total_dlq_events"] == 0 else "ATTENZIONE", f"{metrics['total_dlq_events']} in DLQ", tone=tone)
    with h4:
        kpi_card("Snapshot Iceberg", str(len(snapshots)), "Time travel disponibile")

    st.caption(
        "Le metriche sopra riflettono lo stato reale del processo in esecuzione — nessun dato è preimpostato "
        "o finto: esegui una transazione dalla sidebar per vederle cambiare dal vivo."
    )

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)
    st.markdown("### Cosa fa ogni sezione")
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
