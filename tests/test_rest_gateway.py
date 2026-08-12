"""
Tests for the real FastAPI REST ingestion gateway (rest_gateway.py).

Skipped automatically if fastapi/httpx aren't installed (they're an optional
dependency — see requirements.txt) rather than failing the whole suite.
"""

import sys

import pytest

fastapi = pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

VALID_TOKEN = "LedgerStreamApiSecretKey2026"


def _fresh_gateway_app(isolated_dirs):
    """
    Force a fresh import of rest_gateway so its module-level EventBroker /
    MedallionProcessor / IcebergTableManager instances bind to the isolated
    tmp_path directories the `isolated_dirs` fixture already patched onto
    event_broker / medallion_processor / iceberg_storage — otherwise the
    gateway's globals would point at the real project data/ directory.
    """
    sys.modules.pop("rest_gateway", None)
    import rest_gateway
    return rest_gateway.app


def test_health_endpoint(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "UP"


def test_rejects_missing_bearer_token(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    resp = client.post("/api/v1/cdc/events", json={"data": {}})
    assert resp.status_code == 401


def test_rejects_wrong_bearer_token(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    resp = client.post(
        "/api/v1/cdc/events", json={"data": {}}, headers={"Authorization": "Bearer wrong-token"},
    )
    assert resp.status_code == 401


def test_accepts_valid_ledger_entry_event_and_writes_to_bronze(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    payload = {
        "event_type": "I",
        "object": "ledger_entries",
        "data": {"entry_id": "LDG_TEST_1", "account_id": "ACC_1", "amount": 250.0, "currency": "EUR", "status": "SETTLED"},
    }
    resp = client.post(
        "/api/v1/cdc/events", json=payload, headers={"Authorization": f"Bearer {VALID_TOKEN}"},
    )
    assert resp.status_code == 202
    assert resp.json()["status"] == "ACCEPTED"

    bronze_files = list(isolated_dirs["bronze"].glob("*.parquet"))
    assert len(bronze_files) == 1


def test_rejects_malformed_payload_to_dlq(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    payload = {"event_type": "I", "object": "ledger_entries", "data": {"amount": 50.0}}  # missing entry_id
    resp = client.post(
        "/api/v1/cdc/events", json=payload, headers={"Authorization": f"Bearer {VALID_TOKEN}"},
    )
    assert resp.status_code == 422
    body = resp.json()
    assert body["status"] == "REJECTED_TO_DLQ"
    assert body["error_code"] == "MISSING_PRIMARY_KEY"


def test_rejects_sql_injection_attempt_before_reaching_broker(isolated_dirs):
    client = TestClient(_fresh_gateway_app(isolated_dirs))
    payload = {"event_type": "I", "object": "ledger_entries", "data": {"entry_id": "LDG_99'; DROP TABLE ledger_entries;--", "amount": 10.0}}
    resp = client.post(
        "/api/v1/cdc/events", json=payload, headers={"Authorization": f"Bearer {VALID_TOKEN}"},
    )
    assert resp.status_code == 422
    assert "Threat Detected" in resp.json()["detail"]
