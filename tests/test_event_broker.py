import time
import uuid

import pytest

from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW


def _valid_insert_event(entry_id="LDG_1", amount=100.0, status="PENDING", connector="test_connector"):
    return {
        "op": "I",
        "ts_ms": int(time.time() * 1000),
        "before": None,
        "after": {"entry_id": entry_id, "amount": amount, "status": status},
        "source": {"table": "ledger_entries", "db": "operational_db", "connector": connector, "txId": f"tx_{uuid.uuid4().hex[:6]}"},
    }


class TestValidateSchema:
    def test_valid_event_passes(self):
        broker = EventBroker()
        is_valid, code, _ = broker._validate_schema(_valid_insert_event())
        assert is_valid
        assert code == "SUCCESS"

    def test_rejects_invalid_op(self):
        broker = EventBroker()
        event = _valid_insert_event()
        event["op"] = "INVALID_OP"
        is_valid, code, _ = broker._validate_schema(event)
        assert not is_valid
        assert code == "INVALID_OPERATION_TYPE"

    def test_rejects_missing_entry_id(self):
        broker = EventBroker()
        event = _valid_insert_event()
        event["after"]["entry_id"] = None
        is_valid, code, _ = broker._validate_schema(event)
        assert not is_valid
        assert code == "MISSING_PRIMARY_KEY"

    def test_rejects_negative_amount_directly(self):
        broker = EventBroker()
        is_valid, code, _ = broker._validate_schema({
            "op": "I", "ts_ms": 1, "before": None,
            "after": {"entry_id": "X", "amount": -5, "status": "PENDING"},
            "source": {"table": "ledger_entries"},
        })
        assert not is_valid
        assert code == "INVALID_AMOUNT_VALUE"


class TestAutoHeal:
    def test_negative_amount_is_healed_to_absolute_value(self):
        broker = EventBroker()
        event = _valid_insert_event(amount=-250.0)
        healed_event, was_healed = broker.auto_heal_payload(event)
        assert was_healed
        assert healed_event["after"]["amount"] == 250.0

    def test_lowercase_status_is_normalized(self):
        broker = EventBroker()
        event = _valid_insert_event(status="pending")
        healed_event, was_healed = broker.auto_heal_payload(event)
        assert was_healed
        assert healed_event["after"]["status"] == "PENDING"


class TestPublishEvents:
    def test_valid_event_is_published(self, isolated_dirs):
        broker = EventBroker()
        ok, dlq = broker.publish_events(TOPIC_CDC_RAW, [_valid_insert_event()])
        assert ok == 1 and dlq == 0
        assert len(broker.raw_topic_log) == 1

    def test_invalid_event_routes_to_dlq(self, isolated_dirs):
        broker = EventBroker()
        bad_event = _valid_insert_event()
        bad_event["op"] = "INVALID_OP"
        ok, dlq = broker.publish_events(TOPIC_CDC_RAW, [bad_event])
        assert ok == 0 and dlq == 1
        assert len(broker.dlq_topic_log) == 1
        assert broker.dlq_topic_log[0]["error_code"] == "INVALID_OPERATION_TYPE"

    def test_key_derivation_does_not_crash_when_before_and_after_are_none(self, isolated_dirs):
        """Regression test: event.get('before', {}).get(...) used to raise
        AttributeError when 'before' was present but explicitly None."""
        broker = EventBroker()
        malformed = {
            "op": "D", "ts_ms": int(time.time() * 1000), "before": None, "after": None,
            "source": {"table": "ledger_entries", "connector": "x", "txId": "t1"},
        }
        ok, dlq = broker.publish_events(TOPIC_CDC_RAW, [malformed])
        assert ok == 0 and dlq == 1

    def test_circuit_breaker_isolates_bot_after_five_errors(self, isolated_dirs):
        broker = EventBroker()
        bad_events = []
        for _ in range(5):
            e = _valid_insert_event(connector="rogue_bot")
            e["op"] = "INVALID_OP"
            bad_events.append(e)
        broker.publish_events(TOPIC_CDC_RAW, bad_events)
        assert "rogue_bot" in broker.isolated_bots

        # A subsequent, otherwise-valid event from the isolated bot must still be blocked.
        good_event = _valid_insert_event(connector="rogue_bot")
        ok, dlq = broker.publish_events(TOPIC_CDC_RAW, [good_event])
        assert ok == 0 and dlq == 1
        assert broker.dlq_topic_log[-1]["error_code"] == "BOT_ISOLATED_BY_CIRCUIT_BREAKER"


class TestReplayAndHeal:
    def test_invalid_op_is_repaired_and_replayed(self, isolated_dirs):
        """Regression test: replay used to only repair entry_id/amount/status,
        never 'op' itself, so the most common DLQ cause (an invalid op code)
        could never actually be healed."""
        broker = EventBroker()
        poisoned = {
            "op": "INVALID_OP", "ts_ms": int(time.time() * 1000),
            "after": {"entry_id": None, "amount": -999.0, "status": "UNKNOWN_ENUM"},
            "source": {"table": "ledger_entries", "db": "operational_db", "connector": "rogue_bot_service", "txId": "tx_err_99"},
        }
        broker.publish_events(TOPIC_CDC_RAW, [poisoned])
        assert len(broker.dlq_topic_log) == 1

        success, failed = broker.replay_and_heal_dlq_messages()

        assert success == 1 and failed == 0
        assert len(broker.dlq_topic_log) == 0
        replayed_value = broker.raw_topic_log[-1]["value"]
        assert replayed_value["op"] in ("I", "U")
        assert replayed_value["after"]["entry_id"] is not None
        assert replayed_value["after"]["amount"] >= 0
        assert replayed_value["after"]["status"] in ["PENDING", "PROCESSING", "SETTLED", "REVERSED", "FLAGGED"]

    def test_replay_removes_persisted_dlq_file(self, isolated_dirs):
        broker = EventBroker()
        bad_event = _valid_insert_event()
        bad_event["op"] = "INVALID_OP"
        broker.publish_events(TOPIC_CDC_RAW, [bad_event])

        dlq_files_before = list(isolated_dirs["dlq"].glob("*.json"))
        assert len(dlq_files_before) == 1

        broker.replay_and_heal_dlq_messages()

        dlq_files_after = list(isolated_dirs["dlq"].glob("*.json"))
        assert len(dlq_files_after) == 0

    def test_replay_resets_circuit_breaker(self, isolated_dirs):
        broker = EventBroker()
        bad_events = [{**_valid_insert_event(connector="rogue_bot"), "op": "INVALID_OP"} for _ in range(5)]
        broker.publish_events(TOPIC_CDC_RAW, bad_events)
        assert broker.isolated_bots == ["rogue_bot"]

        broker.replay_and_heal_dlq_messages()

        assert broker.isolated_bots == []
        assert broker.bot_error_counts == {}

    def test_replay_with_empty_dlq_is_a_noop(self, isolated_dirs):
        broker = EventBroker()
        assert broker.replay_and_heal_dlq_messages() == (0, 0)


class TestDlqPersistenceOnRestart:
    def test_broker_reloads_persisted_dlq_messages_on_init(self, isolated_dirs):
        broker1 = EventBroker()
        bad_event = _valid_insert_event()
        bad_event["op"] = "INVALID_OP"
        broker1.publish_events(TOPIC_CDC_RAW, [bad_event])
        assert len(broker1.dlq_topic_log) == 1

        # Simulate a process restart with a brand new EventBroker instance.
        broker2 = EventBroker()
        assert len(broker2.dlq_topic_log) == 1
        assert broker2.dlq_topic_log[0]["error_code"] == "INVALID_OPERATION_TYPE"

    def test_reloaded_messages_can_still_be_replayed_and_cleaned_up(self, isolated_dirs):
        broker1 = EventBroker()
        bad_event = _valid_insert_event()
        bad_event["op"] = "INVALID_OP"
        broker1.publish_events(TOPIC_CDC_RAW, [bad_event])

        broker2 = EventBroker()
        success, failed = broker2.replay_and_heal_dlq_messages()

        assert (success, failed) == (1, 0)
        assert list(isolated_dirs["dlq"].glob("*.json")) == []

    def test_corrupt_dlq_file_is_skipped_without_crashing(self, isolated_dirs):
        (isolated_dirs["dlq"] / "corrupt.json").write_text("{not valid json")
        broker = EventBroker()  # must not raise
        assert broker.dlq_topic_log == []

    def test_multiple_persisted_messages_reload_in_timestamp_order(self, isolated_dirs):
        broker1 = EventBroker()
        for i in range(3):
            e = _valid_insert_event(entry_id=f"LDG_{i}")
            e["op"] = "INVALID_OP"
            broker1.publish_events(TOPIC_CDC_RAW, [e])

        broker2 = EventBroker()
        assert len(broker2.dlq_topic_log) == 3
        timestamps = [r["timestamp"] for r in broker2.dlq_topic_log]
        assert timestamps == sorted(timestamps)
        assert [r["offset"] for r in broker2.dlq_topic_log] == [0, 1, 2]


class TestMetrics:
    def test_get_metrics_reports_healthy_when_no_dlq(self, isolated_dirs):
        broker = EventBroker()
        broker.publish_events(TOPIC_CDC_RAW, [_valid_insert_event()])
        metrics = broker.get_metrics()
        assert metrics["status"] == "HEALTHY"
        assert metrics["total_raw_events"] == 1

    def test_get_metrics_reports_warning_with_dlq_messages(self, isolated_dirs):
        broker = EventBroker()
        bad_event = _valid_insert_event()
        bad_event["op"] = "INVALID_OP"
        broker.publish_events(TOPIC_CDC_RAW, [bad_event])
        assert broker.get_metrics()["status"] == "WARNING_DLQ_MESSAGES_DETECTED"
