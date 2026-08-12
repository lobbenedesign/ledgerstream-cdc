"""Operational DB Studio: table explorer + guarded SQL console with CDC reaction."""

import sqlite3
import uuid
import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, badge, card

DESTRUCTIVE_KEYWORDS = ("DROP ", "DELETE ", "TRUNCATE ", "ALTER ")


def render(ctx: Ctx) -> None:
    section_header(
        "DB Studio & SQL Console",
        "Esplora le tabelle operative ed esegui query SQL con reazione CDC immediata sul topic.",
        "🗄️",
    )

    col_db1, col_db2 = st.columns([1, 2])

    with col_db1, card("📋 Esploratore Tabelle"):
        selected_table = st.selectbox("Tabella operativa", ["ledger_entries", "_ledgerstream_cdc_log"])

        conn = sqlite3.connect(ctx.cdc.db_path)
        t_df = pd.read_sql_query(f"SELECT * FROM {selected_table} ORDER BY 1 DESC LIMIT 25", conn)
        conn.close()

        st.metric(f"Record in '{selected_table}'", len(t_df))
        st.dataframe(t_df, width="stretch", hide_index=True)

    with col_db2, card("✏️ SQL Console & Quick Snippets"):
        if "sql_console_query" not in st.session_state:
            st.session_state.sql_console_query = "SELECT entry_id, account_id, amount, currency, status FROM ledger_entries ORDER BY updated_at DESC LIMIT 5"

        snip1, snip2, snip3, snip4 = st.columns(4)
        if snip1.button("📝 SELECT", width="stretch"):
            st.session_state.sql_console_query = "SELECT * FROM ledger_entries WHERE amount > 200 ORDER BY amount DESC"
        if snip2.button("⚡ INSERT", width="stretch"):
            new_id = f"LDG_SQL_{uuid.uuid4().hex[:4].upper()}"
            st.session_state.sql_console_query = (
                f"INSERT INTO ledger_entries (entry_id, account_id, counterparty_id, amount, currency, status) "
                f"VALUES ('{new_id}', 'ACC_SQL_STUDIO', 'CTP_GENERICO', 880.00, 'EUR', 'PENDING')"
            )
        if snip3.button("🔄 UPDATE", width="stretch"):
            st.session_state.sql_console_query = "UPDATE ledger_entries SET status = 'SETTLED', amount = amount + 50.00 WHERE status = 'PENDING'"
        if snip4.button("🗑️ DELETE", width="stretch"):
            st.session_state.sql_console_query = "DELETE FROM ledger_entries WHERE status = 'FLAGGED'"

        sql_input = st.text_area("Console SQL", key="sql_console_query", height=110)

        is_select = sql_input.strip().upper().startswith("SELECT")
        is_destructive = any(kw in sql_input.strip().upper() for kw in DESTRUCTIVE_KEYWORDS)

        if is_destructive:
            badge("Query distruttiva — richiede conferma", "warning")
            confirm = st.checkbox("Confermo di voler eseguire questa istruzione (DROP/DELETE/TRUNCATE/ALTER)")
        else:
            confirm = True

        run_disabled = is_destructive and not confirm
        if st.button("🚀 Esegui Query SQL", type="primary", disabled=run_disabled):
            try:
                conn = sqlite3.connect(ctx.cdc.db_path)
                cursor = conn.cursor()
                if is_select:
                    query_res = pd.read_sql_query(sql_input, conn)
                    st.success("Query SELECT eseguita con successo.")
                    st.dataframe(query_res, width="stretch", hide_index=True)
                else:
                    cursor.execute(sql_input)
                    conn.commit()
                    st.success(f"Query DML/DDL eseguita. Righe modificate: {cursor.rowcount}")

                    events = ctx.cdc.capture_new_cdc_events()
                    if events:
                        ok, dlq = ctx.broker.publish_events(ctx.topic_raw, events)
                        st.info(f"⚡ Reazione CDC: {len(events)} eventi WAL catturati ({ok} pubblicati, {dlq} in DLQ).")
                conn.close()
            except Exception as e:
                st.error(f"Errore di sintassi o esecuzione SQL: {e}")
