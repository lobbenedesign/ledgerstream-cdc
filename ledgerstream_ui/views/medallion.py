"""Medallion Lakehouse inspector: Bronze / Silver / Gold with freshness watermarks."""

import time
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, badge, empty_state
from src.ledgerstream_cdc.config import BRONZE_DIR, SILVER_DIR, GOLD_DIR


def _freshness_caption(path) -> str:
    if not path.exists():
        return "mai generato"
    age_sec = time.time() - path.stat().st_mtime
    if age_sec < 60:
        return f"aggiornato {int(age_sec)}s fa"
    if age_sec < 3600:
        return f"aggiornato {int(age_sec // 60)}min fa"
    return f"aggiornato {int(age_sec // 3600)}h fa"


def render(ctx: Ctx) -> None:
    section_header(
        "Medallion Lakehouse",
        "Bronze (log grezzo immutabile) → Silver (stato deduplicato) → Gold (aggregati KPI). Ogni livello è Parquet columnar via DuckDB.",
        "🏗️",
    )

    top_l, top_r1, top_r2 = st.columns([3, 1, 1])
    with top_r1:
        if st.button("🔁 Ricalcola Silver + Gold", width="stretch"):
            silver_res = ctx.medallion.process_silver_layer()
            ctx.medallion.process_gold_layer()
            if silver_res.get("path"):
                ctx.iceberg.commit_snapshot(silver_res["path"], silver_res["rows_processed"])
            st.success("Silver e Gold ricalcolati dal Bronze corrente.")
            st.rerun()
    with top_r2:
        bronze_file_count = len(list(BRONZE_DIR.glob("*.parquet")))
        if st.button("🗜️ Compatta Bronze", width="stretch", disabled=bronze_file_count <= 1,
                      help="Unisce i tanti piccoli file Parquet accumulati in un unico file, verificando che nessuna riga vada persa."):
            result = ctx.medallion.compact_bronze_layer()
            if result["status"] == "SUCCESS":
                st.success(f"Compattati {result['files_before']} file → 1 ({result['rows']} righe verificate, nessuna perdita).")
            elif result["status"] == "VERIFICATION_FAILED":
                st.error("Verifica righe fallita: compattazione annullata, i file originali sono intatti.")
            else:
                st.info("Niente da compattare (0 o 1 file Bronze presenti).")
            st.rerun()

    bronze_files = list(BRONZE_DIR.glob("*.parquet"))
    silver_file = SILVER_DIR / "ledger_entries_silver.parquet"
    gold_file = GOLD_DIR / "kpi_ledger_summary.parquet"

    k1, k2, k3 = st.columns(3)
    with k1:
        kpi_card("🟤 Bronze — file Parquet", str(len(bronze_files)), _freshness_caption(bronze_files[0]) if bronze_files else "in attesa di eventi")
    with k2:
        kpi_card("⚪ Silver — stato attivo", "pronto" if silver_file.exists() else "vuoto", _freshness_caption(silver_file), tone="success" if silver_file.exists() else None)
    with k3:
        kpi_card("🟡 Gold — KPI aggregati", "pronto" if gold_file.exists() else "vuoto", _freshness_caption(gold_file), tone="success" if gold_file.exists() else None)

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    mt1, mt2, mt3 = st.tabs(["🟤 Bronze", "⚪ Silver", "🟡 Gold"])
    con = ctx.duckdb_con

    with mt1:
        st.caption("Raw Immutable CDC Log — append-only, mai sovrascritto.")
        if bronze_files:
            b_df = con.execute(
                f"SELECT topic, \"offset\", op, key, ts_ms, tx_id, ingested_at "
                f"FROM read_parquet('{BRONZE_DIR}/*.parquet') ORDER BY \"offset\" DESC LIMIT 200"
            ).fetchdf()
            st.dataframe(b_df, width="stretch", hide_index=True)
        else:
            empty_state("🟤", "Nessun file Bronze", "Esegui una transazione per generare il primo batch.")

    with mt2:
        st.caption("Deduplicazione per entry_id (ultimo stato per ts_ms + offset), righe DELETE escluse.")
        if silver_file.exists():
            s_df = con.execute(f"SELECT * FROM read_parquet('{silver_file}')").fetchdf()
            st.dataframe(s_df, width="stretch", hide_index=True)
        else:
            empty_state("⚪", "Silver non ancora calcolato", "Elabora almeno un batch Bronze.")

    with mt3:
        st.caption("Aggregati di business per stato movimento (COUNT, SUM, AVG).")
        if gold_file.exists():
            g_df = con.execute(f"SELECT * FROM read_parquet('{gold_file}')").fetchdf()
            st.dataframe(g_df, width="stretch", hide_index=True)
        else:
            empty_state("🟡", "Gold non ancora calcolato", "Elabora Silver per generare gli aggregati KPI.")
