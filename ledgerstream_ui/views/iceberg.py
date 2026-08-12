"""Apache Iceberg catalog: time travel, snapshot diffing and schema evolution."""

import time
import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, empty_state, card


def render(ctx: Ctx) -> None:
    section_header(
        "Apache Iceberg — Time Travel & Catalog",
        "Naviga lo storico degli snapshot ACID committati sul Data Lakehouse ed esegui evoluzioni di schema.",
        "🧊",
    )

    snapshots = ctx.iceberg.get_time_travel_history()
    if not snapshots:
        empty_state("🧊", "Nessuno snapshot committato", "Esegui una transazione: ogni run del Silver layer genera uno snapshot Iceberg.")
        return

    k1, k2, k3 = st.columns(3)
    with k1:
        kpi_card("Snapshot totali", str(len(snapshots)))
    with k2:
        last = snapshots[-1]
        kpi_card("Ultimo snapshot", f"#{last['snapshot-id']}", time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(last['timestamp-ms'] / 1000)))
    with k3:
        kpi_card("Record nell'ultimo snapshot", str(last["summary"].get("added-records", "?")))

    with st.expander("📜 Storico snapshot completo"):
        st.dataframe(pd.DataFrame(snapshots), width="stretch", hide_index=True)

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)
    with card("⏳ Time Travel — confronto tra due snapshot"):
        labels = [f"#{s['snapshot-id']} · {time.strftime('%H:%M:%S', time.localtime(s['timestamp-ms']/1000))}" for s in snapshots]
        c1, c2 = st.columns(2)
        with c1:
            idx_a = st.selectbox("Snapshot A (baseline)", options=list(range(len(snapshots))), index=max(0, len(snapshots) - 2), format_func=lambda i: labels[i])
        with c2:
            idx_b = st.selectbox("Snapshot B (confronto)", options=list(range(len(snapshots))), index=len(snapshots) - 1, format_func=lambda i: labels[i])

        snap_a, snap_b = snapshots[idx_a], snapshots[idx_b]
        df_a = ctx.iceberg.get_snapshot_dataframe(snap_a["snapshot-id"])
        df_b = ctx.iceberg.get_snapshot_dataframe(snap_b["snapshot-id"])

        ids_a = set(df_a["order_id"]) if "order_id" in df_a.columns else set()
        ids_b = set(df_b["order_id"]) if "order_id" in df_b.columns else set()
        added = ids_b - ids_a
        removed = ids_a - ids_b
        amount_a = df_a["amount"].sum() if "amount" in df_a.columns else 0.0
        amount_b = df_b["amount"].sum() if "amount" in df_b.columns else 0.0

        d1, d2, d3, d4 = st.columns(4)
        with d1:
            kpi_card("Righe A → B", f"{len(df_a)} → {len(df_b)}")
        with d2:
            kpi_card("Order ID aggiunti", str(len(added)), tone="success" if added else None)
        with d3:
            kpi_card("Order ID rimossi", str(len(removed)), tone="danger" if removed else None)
        with d4:
            delta = amount_b - amount_a
            kpi_card("Δ Fatturato (€)", f"{delta:+,.2f}", tone="success" if delta >= 0 else "danger")

        with st.expander(f"Righe presenti in B ma non in A ({len(added)})"):
            st.dataframe(df_b[df_b["order_id"].isin(added)] if added else pd.DataFrame(), width="stretch", hide_index=True)

    with card(f"📦 Dati fisici allo snapshot B (#{snap_b['snapshot-id']})"):
        st.dataframe(df_b, width="stretch", hide_index=True)
        with st.expander("🔍 Metadati JSON snapshot B"):
            st.json(snap_b)

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)
    with card("🛠️ Schema Evolution (DDL Alter Table)"):
        sc1, sc2, sc3 = st.columns([2, 1, 1])
        with sc1:
            c_name = st.text_input("Nuova colonna", value="codice_sconto")
        with sc2:
            c_type = st.selectbox("Tipo", ["string", "double", "timestamp"])
        with sc3:
            st.markdown("<div style='height: 28px'></div>", unsafe_allow_html=True)
            if st.button("Applica evoluzione", type="primary"):
                res = ctx.iceberg.evolve_schema(c_name, c_type)
                if res["status"] == "SCHEMA_EVOLVED":
                    st.success(f"Colonna `{c_name}` ({c_type}) aggiunta allo schema Iceberg.")
                else:
                    st.warning(f"Colonna `{c_name}` già presente nello schema.")
