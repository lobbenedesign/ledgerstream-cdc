"""Real CDC / WAL stream inspector: filter, search and paginate raw Debezium-style events."""

import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, badge, empty_state, card
from ..charts import op_breakdown_chart

OP_LABELS = {"I": "INSERT", "U": "UPDATE", "D": "DELETE"}
OP_TONE = {"I": "success", "U": "info", "D": "danger"}

PAGE_SIZE = 10


def render(ctx: Ctx) -> None:
    t = ctx.t
    section_header(
        "Real CDC Stream (WAL)",
        "Log Debezium-style delle transazioni catturate dal Write-Ahead Log: stato before/after per ogni evento.",
        "🔍",
    )

    events_log = ctx.broker.raw_topic_log
    if not events_log:
        empty_state("📭", "Nessun evento nel topic", "Esegui una transazione SQL dalla sidebar per popolare lo stream.")
        return

    tables = sorted({r["value"]["source"].get("table", "unknown") for r in events_log})
    ops_present = sorted({r["value"]["op"] for r in events_log})

    f1, f2, f3 = st.columns([1, 1, 2])
    with f1:
        op_filter = st.multiselect("Operazione", options=ops_present, default=ops_present, format_func=lambda o: OP_LABELS.get(o, o))
    with f2:
        table_filter = st.multiselect("Tabella", options=tables, default=tables)
    with f3:
        search = st.text_input("Cerca per Order ID / Tx ID", placeholder="es. ORD_82D47A")

    filtered = []
    for r in reversed(events_log):
        val = r["value"]
        if val["op"] not in op_filter or val["source"].get("table", "unknown") not in table_filter:
            continue
        if search:
            haystack = f"{r.get('key','')} {val['source'].get('txId','')}".lower()
            if search.lower() not in haystack:
                continue
        filtered.append(r)

    # --- op breakdown mini chart ---
    op_counts = pd.Series([r["value"]["op"] for r in events_log]).value_counts().rename_axis("op").reset_index(name="count")
    c_chart, c_stats = st.columns([2, 1])
    with c_chart:
        with card("Distribuzione operazioni catturate"):
            st.altair_chart(op_breakdown_chart(op_counts, t), width="stretch")
    with c_stats:
        with card("Riepilogo"):
            st.markdown(f"**Eventi totali:** {len(events_log)}")
            st.markdown(f"**Risultati filtrati:** {len(filtered)}")
            healed = sum(1 for r in events_log if r.get("was_auto_healed"))
            st.markdown(f"**Auto-riparati in ingresso:** {healed}")

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    if not filtered:
        empty_state("🔎", "Nessun evento corrisponde ai filtri", "Modifica operazione, tabella o testo di ricerca.")
        return

    # --- pagination ---
    total_pages = max(1, (len(filtered) + PAGE_SIZE - 1) // PAGE_SIZE)
    if "cdc_stream_page" not in st.session_state:
        st.session_state.cdc_stream_page = 1
    st.session_state.cdc_stream_page = min(st.session_state.cdc_stream_page, total_pages)

    page_col1, page_col2 = st.columns([3, 1])
    with page_col2:
        st.session_state.cdc_stream_page = st.number_input(
            "Pagina", min_value=1, max_value=total_pages, value=st.session_state.cdc_stream_page, step=1,
        )

    start = (st.session_state.cdc_stream_page - 1) * PAGE_SIZE
    page_items = filtered[start:start + PAGE_SIZE]

    for record in page_items:
        val = record["value"]
        op = val["op"]
        healed_tag = " · auto-riparato" if record.get("was_auto_healed") else ""
        with st.expander(
            f"#{record['offset']:>05}  {OP_LABELS.get(op, op)}  ·  {val['source'].get('table','?')}  ·  key={record.get('key')}{healed_tag}",
        ):
            top = st.columns([1, 1, 1])
            with top[0]:
                badge(OP_LABELS.get(op, op), OP_TONE.get(op, "neutral"))
            with top[1]:
                st.caption(f"tx: `{val['source'].get('txId','?')}`")
            with top[2]:
                st.caption(f"lsn: `{val['source'].get('lsn','?')}`")
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("**BEFORE**")
                st.json(val.get("before"))
            with c2:
                st.markdown("**AFTER**")
                st.json(val.get("after"))

    st.caption(f"Pagina {st.session_state.cdc_stream_page} di {total_pages} · {len(filtered)} eventi filtrati")
