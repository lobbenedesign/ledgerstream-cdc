#!/usr/bin/env python3
"""
LedgerStream CDC — real REST ingestion gateway.
by Lobbene Giuseppe Design — Copyright (c) 2025. All rights reserved.

Standalone FastAPI process that makes the `/api/v1/cdc/events` endpoint
documented in the dashboard's "REST API Esterna" tab actually reachable over
the network. Streamlit itself cannot expose custom HTTP routes, which is why
this used to be a documented-but-unreachable contract; this file is the
"vero gateway" the dashboard's disclaimer points to.

It runs as a SEPARATE process from `streamlit run dashboard.py` — they share
the same `data/` directory on disk (Bronze/Silver/Gold Parquet, DLQ, audit
log), but each process holds its own in-memory EventBroker instance, so
offsets/circuit-breaker state are not shared between the two. Events ingested
here become visible in the dashboard's Medallion/Iceberg/Audit views (which
all read straight from disk on every render); they will NOT appear in the
dashboard's own "Eventi Catturati" counter, since that counter reflects only
the dashboard process's own broker instance, not this one — the same way two
independent Kafka producers each track their own local metrics.

Run it with:
    pip install fastapi uvicorn
    uvicorn rest_gateway:app --port 8600

Then:
    curl -X POST http://localhost:8600/api/v1/cdc/events \
      -H "Authorization: Bearer LedgerStreamApiSecretKey2026" \
      -H "Content-Type: application/json" \
      -d '{"event_type": "I", "object": "ledger_entries", "data": {"entry_id": "LDG_API_1", "account_id": "ACC_1", "amount": 250.0, "currency": "EUR", "status": "SETTLED"}}'
"""

import os

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from src.ledgerstream_cdc.config import TOPIC_CDC_RAW
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.external_api import ExternalAPIConnector
from src.ledgerstream_cdc.iceberg_storage import IcebergTableManager
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.security import SecurityShieldEngine

API_BEARER_TOKEN = os.environ.get("LEDGERSTREAM_API_TOKEN", "LedgerStreamApiSecretKey2026")

app = FastAPI(
    title="LedgerStream CDC — REST Ingestion Gateway",
    description="Real network-reachable gateway that converts external webhook payloads into CDC events and pushes them through the same Bronze/Silver/Gold/Iceberg pipeline the dashboard uses.",
    version="2.1.0",
)

broker = EventBroker()
external_api = ExternalAPIConnector()
medallion = MedallionProcessor()
iceberg = IcebergTableManager()
security_shield = SecurityShieldEngine(secret_key=API_BEARER_TOKEN)


def _run_pipeline_on(consumed_batch) -> None:
    """Mirrors ledgerstream_ui.context.Ctx.run_pipeline_on so both entry points push data through Bronze -> Silver -> Gold -> Iceberg identically."""
    if not consumed_batch:
        return
    medallion.process_bronze_layer(consumed_batch)
    silver_res = medallion.process_silver_layer()
    medallion.process_gold_layer()
    if silver_res.get("path"):
        iceberg.commit_snapshot(silver_res["path"], silver_res["rows_processed"])


@app.get("/health")
def health():
    return {"status": "UP", "service": "ledgerstream-rest-gateway"}


@app.post("/api/v1/cdc/events")
async def ingest_cdc_event(request: Request, authorization: str = Header(default="")):
    if not authorization.startswith("Bearer ") or authorization.removeprefix("Bearer ") != API_BEARER_TOKEN:
        raise HTTPException(status_code=401, detail="Missing or invalid Bearer token.")

    rate_ok, rate_msg = security_shield.check_rate_limit()
    if not rate_ok:
        raise HTTPException(status_code=429, detail=rate_msg)

    try:
        raw_payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Request body is not valid JSON.")

    is_clean, _, sanitize_msg = security_shield.sanitize_payload(raw_payload)
    if not is_clean:
        raise HTTPException(status_code=422, detail=sanitize_msg)

    cdc_event, _ = external_api.ingest_external_api_event(raw_payload, api_source_name="rest_gateway")
    ok_count, dlq_count = broker.publish_events(TOPIC_CDC_RAW, [cdc_event])

    consumed = broker.consume_events(TOPIC_CDC_RAW)
    _run_pipeline_on(consumed)

    if ok_count == 1:
        return JSONResponse(status_code=202, content={"status": "ACCEPTED", "event": cdc_event})

    dlq_record = broker.dlq_topic_log[-1] if broker.dlq_topic_log else None
    return JSONResponse(
        status_code=422,
        content={
            "status": "REJECTED_TO_DLQ",
            "error_code": dlq_record.get("error_code") if dlq_record else "UNKNOWN",
            "diagnostic_explanation": dlq_record.get("diagnostic_explanation") if dlq_record else None,
        },
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8600)
