from src.ledgerstream_cdc.external_api import ExternalAPIConnector
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW


class TestSaasTemplates:
    def test_every_template_has_an_entry_id(self):
        """Regression test: SaaS demo templates used only their domain-specific
        id (payment_intent_id, deal_id, ticket_id) and no 'entry_id', so
        publish_events always rejected them with MISSING_PRIMARY_KEY."""
        connector = ExternalAPIConnector()
        templates = connector.get_saas_connector_templates()

        assert templates  # sanity: templates actually exist
        for name, template in templates.items():
            data = template["sample_payload"]["data"]
            assert data.get("entry_id"), f"{name} template is missing entry_id"

    def test_every_template_passes_schema_validation_end_to_end(self, isolated_dirs):
        connector = ExternalAPIConnector()
        broker = EventBroker()
        templates = connector.get_saas_connector_templates()

        for name, template in templates.items():
            event, _ = connector.ingest_external_api_event(template["sample_payload"], name.lower())
            ok, dlq = broker.publish_events(TOPIC_CDC_RAW, [event])
            assert ok == 1 and dlq == 0, f"{name} template was rejected into DLQ"


class TestIngestExternalApiEvent:
    def test_wraps_raw_payload_into_debezium_envelope(self):
        connector = ExternalAPIConnector()
        raw_payload = {"event_type": "I", "object": "ledger_entries", "data": {"entry_id": "X1", "amount": 10.0, "status": "PENDING"}}

        event, ok = connector.ingest_external_api_event(raw_payload, "custom_source")

        assert ok is True
        assert event["op"] == "I"
        assert event["after"]["entry_id"] == "X1"
        assert event["source"]["connector"] == "external-api-custom_source"

    def test_passthrough_when_already_debezium_shaped(self):
        connector = ExternalAPIConnector()
        already_shaped = {"op": "U", "after": {"entry_id": "X2"}, "source": {}}

        event, ok = connector.ingest_external_api_event(already_shaped, "s")

        assert event is already_shaped
        assert ok is True
