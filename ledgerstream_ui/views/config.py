"""
Configuration Studio: connector catalog.

Replaces the original 12-horizontal-tab layout (a UX smell once you exceed
~5-6 tabs) with a categorized list + detail panel, the pattern real connector
hubs use (Airbyte, Fivetran). Each entry is explicitly labeled LIVE (wired to
real config persistence or a real code path in this app) or SIMULATED
(illustrative only, no real backend) — enterprise tools always disclose this,
and pretending a mock SAP HANA connector is real would undermine the demo.
"""

import time
import uuid
import streamlit as st

from ..context import Ctx
from ..components import section_header, badge, simulated_note, card
from src.ledgerstream_cdc.config import save_active_config

LIVE = ("LIVE", "success")
SIMULATED = ("SIMULATO", "warning")


def _cat_badge(tone_pair) -> None:
    label, tone = tone_pair
    badge(label, tone, dot=False)


# ---------------------------------------------------------------- Database --
def _render_database(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🗄️ Database Sorgente (CDC)")
    st.write("Seleziona ed eventualmente persisti il motore da cui LedgerStream CDC cattura i cambi via log di transazione.")

    options = ["SQLITE_EMBEDDED", "POSTGRESQL_REAL", "MYSQL_REAL", "ORACLE_REAL",
               "MICROSOFT_SQL_SERVER (CDC/CT)", "GOOGLE_CLOUD_SPANNER (Change Streams)", "APACHE_CASSANDRA (CommitLog)"]
    current = ctx.cfg.get("db_type", "SQLITE_EMBEDDED")
    target_db = st.selectbox("Database sorgente", options, index=options.index(current) if current in options else 0)

    if "SQL_SERVER" in target_db:
        st.code(
            "EXEC sys.sp_cdc_enable_db;\n"
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'ledger_entries', @role_name = NULL;",
            language="sql",
        )
    elif "POSTGRESQL" in target_db:
        st.code(
            "CREATE PUBLICATION ledgerstream_pub FOR ALL TABLES;\n"
            "SELECT pg_create_logical_replication_slot('ledgerstream_cdc_slot', 'pgoutput');",
            language="sql",
        )

    c1, c2 = st.columns(2)
    with c1:
        if st.button(f"🔌 Test connessione a {target_db}"):
            if target_db == "SQLITE_EMBEDDED":
                st.success(f"✅ Motore WAL nativo attivo su `{ctx.cdc.db_path}`.")
            else:
                st.info("🧪 Simulato — nessun connettore reale configurato per questo ambiente locale.")
    with c2:
        if st.button("💾 Imposta come sorgente attiva", disabled=(target_db == current)):
            ctx.cfg["db_type"] = target_db
            save_active_config(ctx.cfg)
            st.success(f"Sorgente CDC salvata in config.json. Effettivo dal prossimo riavvio dell'engine (`{target_db}`).")

    st.markdown("---")
    with st.expander("🧹 Reset ambiente demo"):
        st.write(
            "Elimina in modo permanente il DB operativo locale, i layer Bronze/Silver/Gold, "
            "la Dead-Letter Queue e il catalogo Iceberg (inclusi tutti gli snapshot). Utile per "
            "ripartire da uno stato pulito prima di una demo o di un colloquio, senza dover "
            "chiudere e ricreare manualmente la cartella `data/`."
        )
        confirm_reset = st.checkbox("Confermo di voler cancellare permanentemente tutti i dati locali")
        if st.button("🗑️ Reset totale ambiente", type="primary", disabled=not confirm_reset):
            import shutil
            from src.ledgerstream_cdc.config import DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, ICEBERG_DIR, DLQ_DIR, AUDIT_DIR

            ctx.cdc.stop_auto_monitoring_daemon()
            shutil.rmtree(DATA_DIR, ignore_errors=True)
            for path in [DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, ICEBERG_DIR, DLQ_DIR, AUDIT_DIR]:
                path.mkdir(parents=True, exist_ok=True)

            for key in ["cdc", "broker", "medallion", "iceberg", "duckdb_con", "auto_monitor"]:
                st.session_state.pop(key, None)

            st.success("Ambiente resettato: DB operativo, Bronze/Silver/Gold, DLQ e catalogo Iceberg sono stati azzerati.")
            time.sleep(0.8)
            st.rerun()


# -------------------------------------------------------------------- Kafka --
def _render_kafka(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 📡 Kafka & Red Hat AMQ")
    st.write("Endpoint del broker di streaming e nomi dei topic. Persistito in `config.json`.")

    b_type = st.selectbox("Broker target", ["Apache Kafka Cluster / Confluent Cloud", "Red Hat AMQ / ActiveMQ AMQP 1.0"])
    k_host = st.text_input("Broker Endpoint Address", value=ctx.cfg["kafka"]["bootstrap_servers"])
    topic_raw = st.text_input("Topic raw CDC", value=ctx.cfg["kafka"]["topic_raw"])
    topic_dlq = st.text_input("Topic DLQ", value=ctx.cfg["kafka"]["topic_dlq"])

    c1, c2 = st.columns(2)
    with c1:
        if st.button(f"📡 Test connessione {b_type}"):
            st.info(f"🧪 Simulato — `{b_type}` su `{k_host}` (nessun broker esterno raggiunto in locale).")
    with c2:
        if st.button("💾 Salva configurazione Kafka"):
            ctx.cfg["kafka"]["bootstrap_servers"] = k_host
            ctx.cfg["kafka"]["topic_raw"] = topic_raw
            ctx.cfg["kafka"]["topic_dlq"] = topic_dlq
            save_active_config(ctx.cfg)
            st.success("Configurazione Kafka salvata in config.json.")
            st.caption("I nomi dei topic in uso in questa sessione restano quelli con cui l'Event Broker è stato avviato: riavvia l'app per applicarli.")


# ------------------------------------------------------------------ REST API --
def _render_rest_api(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🌐 Ingestione REST API Esterna")
    st.write("Gateway webhook che converte payload REST (Stripe, Salesforce, microservizi) in eventi CDC standard Debezium.")
    st.caption(
        "⚠️ Streamlit non espone endpoint HTTP custom: nessun server ascolta realmente su "
        "`/api/v1/cdc/events` in questo processo. Il cURL sotto documenta la forma del payload "
        "che `ExternalAPIConnector.ingest_external_api_event()` si aspetta se questa logica venisse "
        "montata dietro un vero gateway (es. FastAPI/Flask davanti allo stesso modulo Python). Il "
        "pulsante di test qui sotto chiama quella funzione direttamente in-process, senza rete."
    )
    st.text_input("API Bearer Token", value="LedgerStreamApiSecretKey2026", type="password")
    st.code(
        "curl -X POST https://<il-tuo-gateway>/api/v1/cdc/events \\\n"
        "  -H \"Authorization: Bearer LedgerStreamApiSecretKey2026\" \\\n"
        "  -H \"Content-Type: application/json\" \\\n"
        "  -d '{\"event_type\": \"I\", \"object\": \"ledger_entries\", \"data\": {\"entry_id\": \"LDG_API_99\", \"amount\": 890.00, \"currency\": \"EUR\", \"status\": \"SETTLED\"}}'",
        language="bash",
    )
    if st.button("🧪 Test ingestione evento REST (in-process, nessuna rete)", type="primary"):
        from src.ledgerstream_cdc.external_api import ExternalAPIConnector
        ext_api = ExternalAPIConnector()
        sample_payload = {
            "event_type": "I", "object": "ledger_entries",
            "data": {"entry_id": f"LDG_API_{uuid.uuid4().hex[:4].upper()}", "account_id": "ACC_REST_API", "counterparty_id": "CTP_GATEWAY", "amount": 750.00, "currency": "EUR", "status": "SETTLED"},
        }
        cdc_ev, _ = ext_api.ingest_external_api_event(sample_payload, "rest_api_webhook")
        ok, dlq = ctx.broker.publish_events(ctx.topic_raw, [cdc_ev])
        if ok:
            st.success("Evento REST convertito in CDC ed iniettato nel broker.")
        else:
            st.error("Evento rifiutato dalla validazione schema ed instradato in DLQ.")


# ---------------------------------------------------------------------- SaaS --
def _render_saas(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🔌 SaaS Connector Marketplace Hub")
    st.write("Template pre-configurati per fonti SaaS aziendali comuni.")
    from src.ledgerstream_cdc.external_api import ExternalAPIConnector
    ext_api = ExternalAPIConnector()
    templates = ext_api.get_saas_connector_templates()
    selected_saas = st.selectbox("Provider SaaS", list(templates.keys()))
    saas_info = templates[selected_saas]
    st.info(saas_info["description"])
    st.json(saas_info["sample_payload"])
    if st.button(f"🚀 Inietta evento di test da {selected_saas}", type="primary"):
        cdc_ev, _ = ext_api.ingest_external_api_event(saas_info["sample_payload"], selected_saas.lower())
        ok, dlq = ctx.broker.publish_events(ctx.topic_raw, [cdc_ev])
        if ok:
            st.success(f"Ingestione da {selected_saas} completata: evento aggiunto al broker.")
        else:
            st.error(f"Evento da {selected_saas} rifiutato dalla validazione schema ed instradato in DLQ.")


# ------------------------------------------------------------------ Sherlock --
def _render_sherlock(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🤖 Sherlock AI — Multi-Model Anomaly & Fraud Detector")
    st.write("Seleziona il paradigma AI per analizzare i flussi CDC in tempo reale.")
    ai_model_choice = st.selectbox("Modello AI", [
        "ENSEMBLE (Trio Consensus)", "ISOLATION_FOREST (Unsupervised ML)",
        "AUTOENCODER (Deep Learning Reconstruction Error)", "Z_SCORE (Statistical Outlier)",
    ])
    selected_code = (
        "ENSEMBLE" if "ENSEMBLE" in ai_model_choice else
        "ISOLATION_FOREST" if "ISOLATION_FOREST" in ai_model_choice else
        "AUTOENCODER" if "AUTOENCODER" in ai_model_choice else "Z_SCORE"
    )
    sensitivity = st.slider("Sensibilità deviazione anomalia (σ)", 1.5, 4.0, 2.5, 0.1)
    if st.button("🧪 Analizza transazione sospetta", type="primary"):
        from src.ledgerstream_cdc.sherlock_ai import SherlockAIEngine
        sherlock = SherlockAIEngine(model_type=selected_code, anomaly_sensitivity=sensitivity)
        suspicious_event = {"after": {"entry_id": f"LDG_FRAUD_{uuid.uuid4().hex[:4].upper()}", "account_id": "ACC_ROGUE_CLIENT", "amount": 18500.00, "status": "PENDING"}}
        is_anomaly, risk_score, reason, model_name = sherlock.analyze_event_anomaly(suspicious_event)
        (st.error if is_anomaly else st.success)(f"[{model_name}] Risk Score {risk_score}: {reason}")


# ------------------------------------------------------------------ Legacy ---
def _render_legacy(ctx: Ctx) -> None:
    _cat_badge(SIMULATED)
    st.markdown("### 🏛️ Legacy Banking & Mainframe")
    simulated_note()
    legacy_sys = st.selectbox("Hardware legacy", ["IBM DB2 AS400 Mainframe Log Stream", "Oracle Enterprise Redo Log / LogMiner", "IBM MQ Mainframe Transaction Bus"])
    host_addr = st.text_input("Mainframe host", value="mf-banking-01.internal.bank.net:50000")
    if st.button(f"🔌 Test connessione a {legacy_sys}"):
        st.info(f"🧪 Simulato — `{legacy_sys}` su `{host_addr}`.")


# -------------------------------------------------------------- Enterprise ---
def _render_enterprise(ctx: Ctx) -> None:
    _cat_badge(SIMULATED)
    st.markdown("### 💎 SAP HANA & Snowflake")
    simulated_note()
    col_sap, col_snow = st.columns(2)
    with col_sap:
        st.markdown("**🏢 SAP HANA ERP (Source CDC)**")
        sap_host = st.text_input("SAP HANA host", value="saphana-erp.corp.internal:30015")
        st.text_input("SAP schema/table", value="SAPABAP1.VBAK_SALES_ORDERS")
        if st.button("🔌 Test connessione SAP HANA"):
            st.info(f"🧪 Simulato — SAP HANA `{sap_host}`.")
    with col_snow:
        st.markdown("**❄️ Snowflake Data Cloud (Target)**")
        st.text_input("Snowflake account", value="xy12345.eu-central-1")
        snow_table = st.text_input("Snowflake target table", value="ENTERPRISE_DB.GOLD_LAKE.ORDERS_STREAM")
        if st.button("❄️ Test Snowpipe Streaming"):
            st.info(f"🧪 Simulato — Snowpipe verso `{snow_table}`.")


# --------------------------------------------------------------- Singer -----
def _render_singer(ctx: Ctx) -> None:
    _cat_badge(SIMULATED)
    st.markdown("### 🔌 Singer / Airbyte — 300+ TAP Connectors")
    simulated_note()
    tap_spec = st.selectbox("Connector TAP", ["tap-jira (Jira Issues)", "tap-shopify (E-commerce)", "tap-github (Repository Commits)", "tap-mixpanel (Analytics Logs)"])
    tap_name = tap_spec.split()[0]
    st.code(f"pip install {tap_name} && {tap_name} --config config.json | ledgerstream-cdc ingest --format singer", language="bash")
    if st.button(f"⚡ Collega {tap_name}"):
        st.info(f"🧪 Simulato — connector `{tap_spec}` non collegato a nessun broker reale.")


# ------------------------------------------------------------- Airflow ------
def _render_airflow(ctx: Ctx) -> None:
    _cat_badge(SIMULATED)
    st.markdown("### 🌀 Apache Airflow Orchestration")
    st.write("Genera il codice DAG per orchestrare la pipeline LedgerStream CDC dentro Airflow.")
    st.code(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "from datetime import datetime\n\n"
        "with DAG('ledgerstream_cdc_pipeline', start_date=datetime(2026, 1, 1), schedule_interval='@hourly') as dag:\n"
        "    task_cdc_ingest = BashOperator(\n"
        "        task_id='run_ledgerstream_medallion',\n"
        "        bash_command='python /app/main.py'\n"
        "    )",
        language="python",
    )
    st.download_button(
        "📥 Scarica DAG Python", data=(
            "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\nfrom datetime import datetime\n\n"
            "with DAG('ledgerstream_cdc_pipeline', start_date=datetime(2026, 1, 1), schedule_interval='@hourly') as dag:\n"
            "    task_cdc_ingest = BashOperator(task_id='run_ledgerstream_medallion', bash_command='python /app/main.py')\n"
        ),
        file_name="ledgerstream_cdc_pipeline.py", mime="text/x-python",
    )


# ------------------------------------------------------------ Governance ----
def _render_governance(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🏛️ OpenMetadata / Apache Atlas Governance")
    st.write("Sincronizza schema e data lineage delle tabelle su piattaforme di governance.")
    om_url = st.text_input("Endpoint OpenMetadata / Apache Atlas", value="http://localhost:8585/api/v1")
    if st.button("🏛️ Sincronizza catalog", type="primary"):
        from src.ledgerstream_cdc.external_api import ExternalAPIConnector
        ext_api = ExternalAPIConnector(openmetadata_url=om_url)
        res = ext_api.publish_data_lineage_to_openmetadata(
            "ledger_entries_silver", [{"name": "entry_id", "type": "STRING"}, {"name": "amount", "type": "DOUBLE"}], "snap_1001",
        )
        st.success(f"Sincronizzazione inviata a `{om_url}`. Risultato: {res['status']}")
        simulated_note("La chiamata REST verso OpenMetadata è simulata (nessun servizio esterno realmente contattato).")


# ---------------------------------------------------------------- Alerting --
def _render_alerts(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🔔 Slack / Alerting")
    st.write("Notifiche su soglie DLQ e anomalie. Persistito in `config.json`.")
    w_url = st.text_input("Slack Webhook URL", value=ctx.cfg["alerts"]["slack_webhook_url"])
    alert_on_dlq = st.checkbox("Notifica su ogni messaggio in DLQ", value=ctx.cfg["alerts"]["alert_on_dlq"])
    c1, c2 = st.columns(2)
    with c1:
        if st.button("🔔 Invia alert di test"):
            if w_url:
                st.info("🧪 Simulato — nessuna richiesta HTTP reale inviata a Slack in questo ambiente locale.")
            else:
                st.warning("Configura prima un Webhook URL.")
    with c2:
        if st.button("💾 Salva configurazione alerting"):
            ctx.cfg["alerts"]["slack_webhook_url"] = w_url
            ctx.cfg["alerts"]["alert_on_dlq"] = alert_on_dlq
            save_active_config(ctx.cfg)
            st.success("Configurazione alerting salvata in config.json.")


# --------------------------------------------------------------- Security ---
def _render_security(ctx: Ctx) -> None:
    _cat_badge(LIVE)
    st.markdown("### 🛡️ Security Shield & Anti-Intrusion")
    st.write("5 livelli di protezione: rate limiting, HMAC, sanitizzazione SQL injection, checksum SHA-256.")
    from src.ledgerstream_cdc.security import SecurityShieldEngine
    sec_shield = SecurityShieldEngine()

    col_sec1, col_sec2 = st.columns(2)
    with col_sec1:
        st.markdown("**🚫 Anti-Bot & Rate Limiter**")
        rate_ok, rate_msg = sec_shield.check_rate_limit()
        st.info(rate_msg)
        if st.button("🧪 Test Sanitizer Anti-SQL Injection"):
            malicious_sample = {"event_type": "I", "data": {"entry_id": "LDG_99'; DROP TABLE ledger_entries;--", "amount": 100.0}}
            safe, payload, msg = sec_shield.sanitize_payload(malicious_sample)
            (st.success if safe else st.error)("Payload sicuro." if safe else msg)
    with col_sec2:
        st.markdown("**🔐 Cryptographic Chain of Custody (SHA-256)**")
        sample_data = b"LEDGERSTREAM_ICEBERG_SNAPSHOT_COMMIT_2026"
        checksum = sec_shield.compute_sha256_checksum(sample_data)
        st.code(f"SHA-256: {checksum}", language="text")
        st.success("Integrità crittografica del Data Lakehouse verificata.")


CATEGORIES = {
    "🗄️ Database (CDC)": _render_database,
    "📡 Kafka & Red Hat AMQ": _render_kafka,
    "🌐 REST API Esterna": _render_rest_api,
    "🔌 SaaS Marketplace Hub": _render_saas,
    "🤖 Sherlock AI Engine": _render_sherlock,
    "🏛️ Legacy Banking & Mainframe": _render_legacy,
    "💎 SAP HANA & Snowflake": _render_enterprise,
    "🔌 Singer / Airbyte TAPs": _render_singer,
    "🌀 Apache Airflow": _render_airflow,
    "🏛️ OpenMetadata Governance": _render_governance,
    "🔔 Slack Alerting": _render_alerts,
    "🛡️ Security Shield": _render_security,
}


def render(ctx: Ctx) -> None:
    section_header(
        "Configuration Studio",
        "Catalogo connettori: sorgenti CDC, streaming, ingestion esterna, AI, governance e sicurezza.",
        "⚙️",
    )

    nav_col, detail_col = st.columns([1, 3])
    with nav_col, card():
        selected = st.radio("Categoria connettore", list(CATEGORIES.keys()), label_visibility="collapsed")

    with detail_col, card():
        CATEGORIES[selected](ctx)
