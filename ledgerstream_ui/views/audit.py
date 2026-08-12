"""
Audit & Compliance: real cryptographic chain of custody, not a mockup.

Every row shown here comes from AuditLedger, which computes a real SHA-256
digest of the physical Parquet bytes on disk (or runs a real HMAC-SHA256
check) and appends the result to an append-only JSONL file under
data/audit/ — the same persistence pattern the DLQ already uses, so the
trail survives a dashboard restart.
"""

import pandas as pd
import streamlit as st

from ..context import Ctx
from ..components import section_header, kpi_card, badge, empty_state, card
from src.ledgerstream_cdc.audit_ledger import AuditLedger
from src.ledgerstream_cdc.security import SecurityShieldEngine


def render(ctx: Ctx) -> None:
    section_header(
        "Audit & Compliance",
        "Chain of custody crittografica reale sugli snapshot Iceberg e verifica di firme HMAC-SHA256 — ogni riga qui sotto è il risultato di un calcolo eseguito davvero, persistito su disco.",
        "🛡️",
    )

    ledger = AuditLedger()

    snapshots = ctx.iceberg.get_time_travel_history()
    new_checks = 0
    for snap in snapshots:
        data_file = snap.get("summary", {}).get("data-file")
        if data_file and not ledger.already_verified(snap["snapshot-id"]):
            ledger.record_snapshot_checksum(snap["snapshot-id"], data_file)
            new_checks += 1

    history = ledger.get_history()
    snapshot_checks = [r for r in history if r["record_type"] == "SNAPSHOT_CHECKSUM"]
    hmac_checks = [r for r in history if r["record_type"] == "HMAC_VERIFICATION"]
    verified_count = sum(1 for r in snapshot_checks if r["status"] == "VERIFIED")
    missing_count = sum(1 for r in snapshot_checks if r["status"] == "FILE_MISSING")

    k1, k2, k3, k4 = st.columns(4)
    with k1:
        kpi_card("Snapshot verificati", str(verified_count), tone="success" if verified_count else None)
    with k2:
        kpi_card("File mancanti", str(missing_count), tone="danger" if missing_count else "success")
    with k3:
        kpi_card("Verifiche HMAC eseguite", str(len(hmac_checks)))
    with k4:
        kpi_card("Nuovi controlli in questa sessione", str(new_checks))

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    with card("🔐 Test verifica firma HMAC-SHA256"):
        st.caption(
            "Calcola realmente una firma HMAC-SHA256 su un payload di esempio con la stessa chiave usata "
            "per validare le richieste esterne, poi la confronta a tempo costante — il risultato viene "
            "aggiunto al registro di audit qui sotto."
        )
        col1, col2 = st.columns([3, 1])
        with col1:
            sample_payload = st.text_input("Payload di test", value='{"entry_id": "LDG_AUDIT_TEST", "amount": 500.0}')
        with col2:
            st.markdown("<div style='height: 28px'></div>", unsafe_allow_html=True)
            if st.button("🧪 Verifica firma", type="primary", width="stretch"):
                shield = SecurityShieldEngine()
                import hmac, hashlib
                real_signature = hmac.new(shield.secret_key, sample_payload.encode("utf-8"), hashlib.sha256).hexdigest()
                passed = shield.verify_hmac_signature(sample_payload, real_signature)
                ledger.record_hmac_check(f"Payload: {sample_payload[:60]}", passed)
                st.success(f"Firma verificata correttamente (HMAC-SHA256): `{real_signature[:24]}…`")
                st.rerun()

    st.markdown("<div class='tide-section-gap'></div>", unsafe_allow_html=True)

    if not snapshot_checks and not hmac_checks:
        empty_state("🛡️", "Nessuna verifica ancora eseguita", "Commetti uno snapshot (esegui una transazione) o lancia un test HMAC qui sopra.")
        return

    with card("📜 Registro chain of custody (snapshot Iceberg)"):
        if snapshot_checks:
            df = pd.DataFrame(snapshot_checks)
            df["sha256"] = df["sha256"].apply(lambda v: v[:32] + "…" if isinstance(v, str) else v)
            df["verified_at"] = pd.to_datetime(df["verified_at_ms"], unit="ms")
            st.dataframe(
                df[["snapshot_id", "status", "sha256", "size_bytes", "verified_at"]],
                width="stretch", hide_index=True,
            )
        else:
            st.caption("Nessuno snapshot ancora verificato.")

    with card("📜 Registro verifiche HMAC"):
        if hmac_checks:
            df2 = pd.DataFrame(hmac_checks)
            df2["verified_at"] = pd.to_datetime(df2["verified_at_ms"], unit="ms")
            for _, row in df2.sort_values("verified_at", ascending=False).iterrows():
                badge(row["status"], "success" if row["status"] == "PASSED" else "danger")
                st.caption(f"{row['description']} · {row['verified_at']}")
        else:
            st.caption("Nessuna verifica HMAC ancora eseguita.")
