"""
Unit tests for the pgoutput wire-format decoder used by PostgresCDCConnector.

There is no live PostgreSQL server in this environment, so these tests build
pgoutput messages by hand, byte-for-byte per the documented protocol
(https://www.postgresql.org/docs/current/protocol-logical-replication.html),
instead of exercising a real replication stream. They prove the decoding
logic itself is correct; they do not prove the psycopg2 connection/replication
setup in connect_and_stream_wal() works end-to-end against a real server.
"""

import struct

import pytest

from src.ledgerstream_cdc.real_cdc import (
    PgoutputDecodeError,
    PostgresCDCConnector,
    decode_relation_message,
    decode_tuple_data,
)


def _cstring(s: str) -> bytes:
    return s.encode("utf-8") + b"\x00"


def _build_relation_message(relation_id: int, namespace: str, name: str, columns) -> bytes:
    """columns: list of (flags, name, type_oid, atttypmod)"""
    body = struct.pack(">i", relation_id)
    body += _cstring(namespace)
    body += _cstring(name)
    body += b"d"  # replica identity: default
    body += struct.pack(">h", len(columns))
    for flags, col_name, type_oid, atttypmod in columns:
        body += struct.pack(">b", flags)
        body += _cstring(col_name)
        body += struct.pack(">i", type_oid)
        body += struct.pack(">i", atttypmod)
    return body


def _build_tuple_data(values) -> bytes:
    """values: list of str|None in column order."""
    body = struct.pack(">h", len(values))
    for v in values:
        if v is None:
            body += b"n"
        else:
            encoded = v.encode("utf-8")
            body += b"t"
            body += struct.pack(">i", len(encoded))
            body += encoded
    return body


COLUMNS = [(1, "entry_id", 25, -1), (0, "account_id", 25, -1), (0, "amount", 701, -1)]


def test_decode_relation_message_parses_columns():
    payload = _build_relation_message(1, "public", "ledger_entries", COLUMNS)
    relation = decode_relation_message(payload)
    assert relation["relation_id"] == 1
    assert relation["namespace"] == "public"
    assert relation["name"] == "ledger_entries"
    assert [c["name"] for c in relation["columns"]] == ["entry_id", "account_id", "amount"]


def test_decode_tuple_data_handles_text_and_null():
    payload = _build_tuple_data(["LDG_1", None, "250.5"])
    values, next_offset = decode_tuple_data(payload, 0, [{"name": c[1]} for c in COLUMNS])
    assert values == {"entry_id": "LDG_1", "account_id": None, "amount": "250.5"}
    assert next_offset == len(payload)


def test_connector_decodes_insert_event_for_target_table():
    connector = PostgresCDCConnector(table_name="ledger_entries")

    relation_payload = b"R" + _build_relation_message(7, "public", "ledger_entries", COLUMNS)
    assert connector.decode_pgoutput_message(relation_payload) is None  # Relation msgs carry no row event

    insert_body = struct.pack(">i", 7) + b"N" + _build_tuple_data(["LDG_1", "ACC_9", "300.0"])
    event = connector.decode_pgoutput_message(b"I" + insert_body)

    assert event is not None
    assert event["op"] == "I"
    assert event["before"] is None
    assert event["after"] == {"entry_id": "LDG_1", "account_id": "ACC_9", "amount": "300.0"}
    assert event["source"]["table"] == "ledger_entries"
    assert event["source"]["connector"] == "ledgerstream-postgres-pgoutput"


def test_connector_ignores_events_for_other_tables():
    connector = PostgresCDCConnector(table_name="ledger_entries")
    relation_payload = b"R" + _build_relation_message(3, "public", "some_other_table", COLUMNS)
    connector.decode_pgoutput_message(relation_payload)

    insert_body = struct.pack(">i", 3) + b"N" + _build_tuple_data(["X", "Y", "1.0"])
    assert connector.decode_pgoutput_message(b"I" + insert_body) is None


def test_connector_decodes_update_event_with_old_key_and_new_row():
    connector = PostgresCDCConnector(table_name="ledger_entries")
    connector.decode_pgoutput_message(b"R" + _build_relation_message(9, "public", "ledger_entries", COLUMNS))

    old_key = _build_tuple_data(["LDG_1", None, None])
    new_row = _build_tuple_data(["LDG_1", "ACC_9", "500.0"])
    update_body = struct.pack(">i", 9) + b"K" + old_key + b"N" + new_row

    event = connector.decode_pgoutput_message(b"U" + update_body)
    assert event["op"] == "U"
    assert event["before"] == {"entry_id": "LDG_1", "account_id": None, "amount": None}
    assert event["after"] == {"entry_id": "LDG_1", "account_id": "ACC_9", "amount": "500.0"}


def test_connector_decodes_delete_event_with_key_tuple():
    connector = PostgresCDCConnector(table_name="ledger_entries")
    connector.decode_pgoutput_message(b"R" + _build_relation_message(4, "public", "ledger_entries", COLUMNS))

    key_tuple = _build_tuple_data(["LDG_2", None, None])
    delete_body = struct.pack(">i", 4) + b"K" + key_tuple

    event = connector.decode_pgoutput_message(b"D" + delete_body)
    assert event["op"] == "D"
    assert event["before"] == {"entry_id": "LDG_2", "account_id": None, "amount": None}
    assert event["after"] is None


def test_decode_tuple_data_raises_on_unknown_kind_byte():
    bad_payload = struct.pack(">h", 1) + b"?"
    with pytest.raises(PgoutputDecodeError):
        decode_tuple_data(bad_payload, 0, [{"name": "x"}])


def test_connect_and_stream_wal_raises_clear_error_without_psycopg2():
    try:
        import psycopg2  # noqa: F401
    except ImportError:
        pass
    else:
        pytest.skip("psycopg2 is installed in this environment; the ImportError guard path is not exercised")

    connector = PostgresCDCConnector()
    with pytest.raises(RuntimeError, match="psycopg2-binary"):
        connector.connect_and_stream_wal(event_handler_callback=lambda e: None)
