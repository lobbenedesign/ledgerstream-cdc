import json
import time
import uuid
from typing import Dict, Any, List, Tuple
from pathlib import Path
from .config import TOPIC_CDC_RAW, TOPIC_DLQ, DLQ_DIR

class EventBroker:
    """
    High-Performance Event Streaming Broker.
    
    Supports:
    - Kafka-style Topic & Partitioning
    - Offset Management & Extract-Once Delivery
    - Dead-Letter Queue (DLQ) routing for corrupted/unparseable messages
    - Auditability & Lineage Tracking
    """

    def __init__(self):
        self.raw_topic_log: List[Dict[str, Any]] = []
        self.dlq_topic_log: List[Dict[str, Any]] = []
        self.offsets: Dict[str, int] = {TOPIC_CDC_RAW: 0, TOPIC_DLQ: 0}
        self.bot_error_counts: Dict[str, int] = {}
        self.isolated_bots: List[str] = []
        self._load_persisted_dlq_messages()

    def _load_persisted_dlq_messages(self):
        """
        Recovers DLQ records already sitting on disk (data/dlq/*.json) from a
        previous process. Without this, every restart resets the in-memory
        dlq_topic_log to empty while the files stay on disk — they become
        invisible to the UI and to replay_and_heal_dlq_messages(), effectively
        orphaned, even though they were never actually resolved.
        """
        if not DLQ_DIR.exists():
            return

        loaded = []
        for dlq_file in DLQ_DIR.glob("*.json"):
            try:
                with open(dlq_file, "r", encoding="utf-8") as f:
                    record = json.load(f)
            except (json.JSONDecodeError, OSError):
                continue  # skip unreadable/corrupt file rather than crash startup
            record["_dlq_file"] = str(dlq_file)
            loaded.append(record)

        loaded.sort(key=lambda r: r.get("timestamp", 0))
        for record in loaded:
            record["offset"] = len(self.dlq_topic_log)
            self.dlq_topic_log.append(record)

    def auto_heal_payload(self, event: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
        """
        Auto-Healing Engine: Attempts to automatically patch common bot formatting errors
        (e.g., negative amounts -> abs(), string floats -> float(), whitespace trimming).
        """
        healed = False
        payload = event.get("after") if event.get("op") in ["I", "U"] else event.get("before")
        if payload and isinstance(payload, dict):
            # Auto-patch negative amount
            if "amount" in payload and isinstance(payload["amount"], (int, float)) and payload["amount"] < 0:
                payload["amount"] = abs(payload["amount"])
                healed = True
            # Auto-patch string numeric amount
            elif "amount" in payload and isinstance(payload["amount"], str):
                try:
                    payload["amount"] = abs(float(payload["amount"].replace("€", "").replace(",", ".").strip()))
                    healed = True
                except ValueError:
                    pass
            # Auto-patch lowercase status
            if "status" in payload and isinstance(payload["status"], str):
                upper_st = payload["status"].upper().strip()
                if upper_st in ["PENDING", "PROCESSING", "COMPLETED", "SHIPPED", "CANCELLED"] and upper_st != payload["status"]:
                    payload["status"] = upper_st
                    healed = True
                    
        return event, healed

    def publish_events(self, topic: str, events: List[Dict[str, Any]]) -> Tuple[int, int]:
        """Publishes CDC events to the specified topic, performing Schema Validation & Circuit Breaking."""
        success_count = 0
        dlq_count = 0
        
        for raw_event in events:
            # 1. Attempt Auto-Healing Patch
            event, was_healed = self.auto_heal_payload(raw_event)
            
            # 2. Check Circuit Breaker for bot isolation
            bot_connector = event.get("source", {}).get("connector", "unknown_connector")
            if bot_connector in self.isolated_bots:
                # Bot is currently isolated by Circuit Breaker
                self._route_to_dlq(event, "BOT_ISOLATED_BY_CIRCUIT_BREAKER", f"Bot '{bot_connector}' is temporarily isolated due to high error rate.")
                dlq_count += 1
                continue

            # 3. Validate Schema
            is_valid, error_code, details = self._validate_schema(event)
            if is_valid:
                after_payload = event.get("after") or {}
                before_payload = event.get("before") or {}
                event_record = {
                    "topic": topic,
                    "partition": 0,
                    "offset": len(self.raw_topic_log),
                    "key": after_payload.get("order_id") or before_payload.get("order_id"),
                    "value": event,
                    "was_auto_healed": was_healed,
                    "timestamp": int(time.time() * 1000)
                }
                self.raw_topic_log.append(event_record)
                success_count += 1
            else:
                # Increment bot error counter for Circuit Breaker
                self.bot_error_counts[bot_connector] = self.bot_error_counts.get(bot_connector, 0) + 1
                if self.bot_error_counts[bot_connector] >= 5 and bot_connector not in self.isolated_bots:
                    self.isolated_bots.append(bot_connector)

                self._route_to_dlq(event, error_code, details)
                dlq_count += 1
                
        return success_count, dlq_count

    def _route_to_dlq(self, event: Dict[str, Any], error_code: str, details: str):
        """Routes a corrupted event to Dead Letter Queue (DLQ)."""
        dlq_record = {
            "topic": TOPIC_DLQ,
            "partition": 0,
            "offset": len(self.dlq_topic_log),
            "error_code": error_code,
            "diagnostic_explanation": details,
            "client_audit": {
                "source_table": event.get("source", {}).get("table", "UNKNOWN"),
                "db_name": event.get("source", {}).get("db", "UNKNOWN"),
                "connector": event.get("source", {}).get("connector", "UNKNOWN"),
                "tx_id": event.get("source", {}).get("txId", "UNKNOWN")
            },
            "original_payload": event,
            "timestamp": int(time.time() * 1000)
        }
        self.dlq_topic_log.append(dlq_record)
        self._persist_dlq_record(dlq_record)

    def _validate_schema(self, event: Dict[str, Any]) -> Tuple[bool, str, str]:
        """Enforces schema standards & semantic quality (LedgerStream Quality Standard)."""
        if not isinstance(event, dict):
            return False, "INVALID_EVENT_FORMAT", "Payload is not a valid JSON dictionary."
        if "op" not in event or event["op"] not in ["I", "U", "D"]:
            return False, "INVALID_OPERATION_TYPE", f"Operation '{event.get('op')}' is not allowed (must be 'I', 'U', or 'D')."
        if "ts_ms" not in event or "source" not in event:
            return False, "MISSING_DEBEZIUM_ENVELOPE", "Event is missing 'ts_ms' timestamp or 'source' metadata envelope."
        
        # Check payload state (after for Insert/Update, before for Delete)
        payload = event.get("after") if event.get("op") in ["I", "U"] else event.get("before")
        if not payload or not isinstance(payload, dict):
            return False, "EMPTY_ROW_PAYLOAD", "Payload data state (before/after) is null or missing."
        
        # Quality check 1: Primary key check
        order_id = payload.get("order_id")
        if not order_id or not isinstance(order_id, str):
            return False, "MISSING_PRIMARY_KEY", "Order ID primary key is missing or invalid."

        # Quality check 2: Amount check
        amount = payload.get("amount")
        if amount is None or not isinstance(amount, (int, float)) or amount < 0:
            return False, "INVALID_AMOUNT_VALUE", f"Amount value '{amount}' is negative, null, or non-numeric."

        # Quality check 3: Status Enum check
        valid_statuses = ["PENDING", "PROCESSING", "COMPLETED", "SHIPPED", "CANCELLED"]
        status = payload.get("status")
        if status not in valid_statuses:
            return False, "INVALID_STATUS_ENUM", f"Status '{status}' is not a valid business status (expected: {valid_statuses})."

        return True, "SUCCESS", "Valid event"

    def _persist_dlq_record(self, dlq_record: Dict[str, Any]):
        """Persists DLQ message to disk for auditing and re-processing."""
        filename = DLQ_DIR / f"dlq_{dlq_record['timestamp']}_{uuid.uuid4().hex[:6]}.json"
        dlq_record["_dlq_file"] = str(filename)
        with open(filename, "w", encoding="utf-8") as f:
            json.dump(dlq_record, f, indent=2)

    def consume_events(self, topic: str, batch_size: int = 50) -> List[Dict[str, Any]]:
        """Consumes unread events from a topic starting from the last committed offset."""
        current_offset = self.offsets.get(topic, 0)
        target_log = self.raw_topic_log if topic == TOPIC_CDC_RAW else self.dlq_topic_log
        
        batch = target_log[current_offset : current_offset + batch_size]
        self.offsets[topic] = current_offset + len(batch)
        return batch

    def replay_and_heal_dlq_messages(self) -> Tuple[int, int]:
        """
        DLQ Replay Engine: Takes quarantined DLQ messages, applies force-repair rules,
        and re-injects repaired payloads into the main CDC raw topic queue!
        """
        if not self.dlq_topic_log:
            return 0, 0

        replayed_success = 0
        replayed_failed = 0
        remaining_dlq = []

        for dlq_item in self.dlq_topic_log:
            original = dlq_item.get("original_payload", {})

            # Repair Operation Type: the most common DLQ cause is an invalid/missing
            # 'op' code, which previously was never fixed here, so those messages
            # could never be healed. Default to 'U' when it can't be inferred.
            if original.get("op") not in ["I", "U", "D"]:
                original["op"] = "U" if original.get("before") else "I"

            payload = original.get("after") if original.get("op") in ["I", "U"] else original.get("before")
            if payload is None or not isinstance(payload, dict):
                # Nothing usable to repair (no row state at all)
                remaining_dlq.append(dlq_item)
                replayed_failed += 1
                continue

            # Repair Order ID
            if not payload.get("order_id"):
                payload["order_id"] = f"REPAIRED_{uuid.uuid4().hex[:4].upper()}"
            # Repair Amount
            if payload.get("amount") is None or not isinstance(payload.get("amount"), (int, float)) or payload.get("amount") < 0:
                payload["amount"] = 99.99
            # Repair Status
            if payload.get("status") not in ["PENDING", "PROCESSING", "COMPLETED", "SHIPPED", "CANCELLED"]:
                payload["status"] = "PENDING"

            # Re-validate the repaired event through the same schema gate as any
            # other event instead of bypassing it — a repair that still doesn't
            # satisfy the schema must not be silently reinjected into the topic.
            is_valid, error_code, details = self._validate_schema(original)
            if not is_valid:
                remaining_dlq.append(dlq_item)
                replayed_failed += 1
                continue

            event_record = {
                "topic": TOPIC_CDC_RAW,
                "partition": 0,
                "offset": len(self.raw_topic_log),
                "key": payload["order_id"],
                "value": original,
                "was_replayed_from_dlq": True,
                "timestamp": int(time.time() * 1000)
            }
            self.raw_topic_log.append(event_record)
            replayed_success += 1

            # Clean up the persisted DLQ file now that the message is healed,
            # so data/dlq/ doesn't accumulate orphaned records forever.
            dlq_file = dlq_item.get("_dlq_file")
            if dlq_file:
                Path(dlq_file).unlink(missing_ok=True)

        self.dlq_topic_log = remaining_dlq
        # Reset isolated bots list on DLQ replay
        self.isolated_bots.clear()
        self.bot_error_counts.clear()
        return replayed_success, replayed_failed

    def get_metrics(self) -> Dict[str, Any]:
        """Returns real-time metrics of topic queues, latency and DLQ stats."""
        return {
            "total_raw_events": len(self.raw_topic_log),
            "raw_offset_committed": self.offsets.get(TOPIC_CDC_RAW, 0),
            "total_dlq_events": len(self.dlq_topic_log),
            "dlq_offset_committed": self.offsets.get(TOPIC_DLQ, 0),
            "isolated_bots_count": len(self.isolated_bots),
            "status": "HEALTHY" if len(self.dlq_topic_log) == 0 else "WARNING_DLQ_MESSAGES_DETECTED"
        }

