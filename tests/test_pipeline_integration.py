"""
End-to-end smoke test mirroring main.py's flow:
Operational DB (WAL) -> Real CDC -> Event Broker -> Medallion (Bronze/Silver/Gold)
-> Apache Iceberg snapshot -> Data Reconciliation.

Runs entirely against tmp_path via the isolated_dirs fixture, so it never
touches the project's real data/ directory.
"""

from src.ledgerstream_cdc.real_cdc import RealCDCEngine
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.iceberg_storage import IcebergTableManager
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW


def test_full_pipeline_end_to_end(isolated_dirs, tmp_path):
    cdc = RealCDCEngine(db_path=tmp_path / "operational_db.sqlite")
    broker = EventBroker()
    medallion = MedallionProcessor()
    iceberg = IcebergTableManager()

    cdc.execute_transaction("INSERT", "ORD_1", customer_id="CUST_A", amount=250.50, status="COMPLETED")
    cdc.execute_transaction("INSERT", "ORD_2", customer_id="CUST_B", amount=1200.00, status="PENDING")
    cdc.execute_transaction("UPDATE", "ORD_2", customer_id="CUST_B", amount=1200.00, status="SHIPPED")

    events = cdc.capture_new_cdc_events()
    assert len(events) == 3

    ok, dlq = broker.publish_events(TOPIC_CDC_RAW, events)
    assert (ok, dlq) == (3, 0)

    # Extract-once: a second capture must find nothing new, a second consume must be empty.
    assert cdc.capture_new_cdc_events() == []

    consumed = broker.consume_events(TOPIC_CDC_RAW)
    assert len(consumed) == 3
    assert broker.consume_events(TOPIC_CDC_RAW) == []

    bronze_path = medallion.process_bronze_layer(consumed)
    assert (isolated_dirs["bronze"] / bronze_path.split("/")[-1]).exists() or bronze_path != "No events to process"

    silver_res = medallion.process_silver_layer()
    assert silver_res["status"] == "SUCCESS"
    assert silver_res["rows_processed"] == 2  # ORD_1 and ORD_2 deduplicated to latest state

    gold_res = medallion.process_gold_layer()
    statuses = {row["status"]: row for row in gold_res["metrics"]}
    assert statuses["COMPLETED"]["total_orders"] == 1
    assert statuses["COMPLETED"]["total_revenue"] == 250.50
    assert statuses["SHIPPED"]["total_orders"] == 1
    assert statuses["SHIPPED"]["total_revenue"] == 1200.00

    commit_res = iceberg.commit_snapshot(silver_res["path"], silver_res["rows_processed"])
    assert commit_res["status"] == "COMMITTED"
    assert commit_res["total_snapshots"] == 1

    snapshot_df = iceberg.get_snapshot_dataframe(commit_res["snapshot_id"])
    assert len(snapshot_df) == 2
    assert set(snapshot_df["order_id"]) == {"ORD_1", "ORD_2"}

    recon = medallion.verify_data_reconciliation(cdc.db_path)
    assert recon["parity_match"] is True
    assert recon["db_rows"] == 2
    assert recon["silver_rows"] == 2


def test_delete_removes_row_from_silver_layer(isolated_dirs, tmp_path):
    cdc = RealCDCEngine(db_path=tmp_path / "operational_db.sqlite")
    broker = EventBroker()
    medallion = MedallionProcessor()

    cdc.execute_transaction("INSERT", "ORD_DEL", customer_id="CUST_X", amount=99.0, status="PENDING")
    cdc.execute_transaction("DELETE", "ORD_DEL")

    events = cdc.capture_new_cdc_events()
    assert [e["op"] for e in events] == ["I", "D"]

    broker.publish_events(TOPIC_CDC_RAW, events)
    consumed = broker.consume_events(TOPIC_CDC_RAW)
    medallion.process_bronze_layer(consumed)
    silver_res = medallion.process_silver_layer()

    assert silver_res["rows_processed"] == 0


def test_replayed_dlq_event_without_before_key_does_not_crash_bronze(isolated_dirs):
    """Regression test: a poisoned event with only "after" (no "before" key
    at all — as the dashboard's "Simula evento corrotto" button produces)
    used to raise KeyError('before') in process_bronze_layer once it was
    healed and replayed, crashing the whole DLQ auto-heal round trip."""
    broker = EventBroker()
    medallion = MedallionProcessor()

    poisoned_event = {
        "op": "INVALID_OP",
        "ts_ms": 1234567890000,
        "after": {"order_id": None, "amount": -999.00, "status": "UNKNOWN_ENUM"},
        "source": {"table": "orders", "db": "operational_db", "connector": "rogue_bot_service", "txId": "tx_err_99"},
    }
    assert "before" not in poisoned_event

    broker.publish_events(TOPIC_CDC_RAW, [poisoned_event])
    assert len(broker.dlq_topic_log) == 1

    success, failed = broker.replay_and_heal_dlq_messages()
    assert (success, failed) == (1, 0)

    consumed = broker.consume_events(TOPIC_CDC_RAW)
    bronze_path = medallion.process_bronze_layer(consumed)  # must not raise KeyError

    assert bronze_path != "No events to process"
    silver_res = medallion.process_silver_layer()
    assert silver_res["rows_processed"] == 1


def test_schema_evolution_adds_column_once(isolated_dirs):
    iceberg = IcebergTableManager()
    result = iceberg.evolve_schema("discount_code", "string")
    assert result["status"] == "SCHEMA_EVOLVED"

    duplicate = iceberg.evolve_schema("discount_code", "string")
    assert duplicate["status"] == "ALREADY_EXISTS"
