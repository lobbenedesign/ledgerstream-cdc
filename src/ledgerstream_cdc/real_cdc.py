import sqlite3
import json
import struct
import time
import uuid
import datetime
import threading
from typing import Dict, Any, List, Optional, Callable
from pathlib import Path
from .config import DB_PATH

class RealCDCEngine:
    """
    Native Real-Time Change Data Capture (CDC) Engine.

    Supports:
    1. Local Embedded WAL CDC Engine (Zero-dependency SQLite WAL)
    2. Enterprise PostgreSQL CDC Connector (psycopg2 Logical Replication Listener, see PostgresCDCConnector)

    Emits standardized Debezium/Confluent-compliant CDC events:
    {
      "op": "I" | "U" | "D",
      "ts_ms": 1722400000000,
      "before": {...},
      "after": {...},
      "source": { "table": "ledger_entries", "db": "operational_db", "txId": "..." }
    }
    """

    def __init__(self, db_path: Path = DB_PATH):
        self.db_path = db_path
        self._init_operational_database()
        self.is_monitoring = False
        self._monitor_thread: Optional[threading.Thread] = None

    def _init_operational_database(self):
        """Initializes the operational database with a transaction log trigger structure (Native WAL CDC)."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        # Enable Write-Ahead Logging (WAL mode)
        cursor.execute("PRAGMA journal_mode=WAL;")

        # Operational business table: ledger_entries (booked transactions on an account)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS ledger_entries (
                entry_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                counterparty_id TEXT,
                amount REAL NOT NULL,
                currency TEXT NOT NULL DEFAULT 'EUR',
                status TEXT NOT NULL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Transaction log table (simulating PostgreSQL WAL / Debezium replication slot)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS _ledgerstream_cdc_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tx_id TEXT NOT NULL,
                op_type TEXT NOT NULL,
                table_name TEXT NOT NULL,
                before_val TEXT,
                after_val TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed INTEGER DEFAULT 0
            )
        """)

        # Create CDC Triggers on operational table to capture WAL changes atomically
        cursor.execute("DROP TRIGGER IF EXISTS trg_ledger_entries_cdc_insert")
        cursor.execute("""
            CREATE TRIGGER trg_ledger_entries_cdc_insert
            AFTER INSERT ON ledger_entries
            BEGIN
                INSERT INTO _ledgerstream_cdc_log (tx_id, op_type, table_name, before_val, after_val)
                VALUES (
                    LOWER(HEX(RANDOMBLOB(8))),
                    'I',
                    'ledger_entries',
                    NULL,
                    json_object('entry_id', NEW.entry_id, 'account_id', NEW.account_id, 'counterparty_id', NEW.counterparty_id, 'amount', NEW.amount, 'currency', NEW.currency, 'status', NEW.status, 'updated_at', NEW.updated_at)
                );
            END;
        """)

        cursor.execute("DROP TRIGGER IF EXISTS trg_ledger_entries_cdc_update")
        cursor.execute("""
            CREATE TRIGGER trg_ledger_entries_cdc_update
            AFTER UPDATE ON ledger_entries
            BEGIN
                INSERT INTO _ledgerstream_cdc_log (tx_id, op_type, table_name, before_val, after_val)
                VALUES (
                    LOWER(HEX(RANDOMBLOB(8))),
                    'U',
                    'ledger_entries',
                    json_object('entry_id', OLD.entry_id, 'account_id', OLD.account_id, 'counterparty_id', OLD.counterparty_id, 'amount', OLD.amount, 'currency', OLD.currency, 'status', OLD.status, 'updated_at', OLD.updated_at),
                    json_object('entry_id', NEW.entry_id, 'account_id', NEW.account_id, 'counterparty_id', NEW.counterparty_id, 'amount', NEW.amount, 'currency', NEW.currency, 'status', NEW.status, 'updated_at', NEW.updated_at)
                );
            END;
        """)

        cursor.execute("DROP TRIGGER IF EXISTS trg_ledger_entries_cdc_delete")
        cursor.execute("""
            CREATE TRIGGER trg_ledger_entries_cdc_delete
            AFTER DELETE ON ledger_entries
            BEGIN
                INSERT INTO _ledgerstream_cdc_log (tx_id, op_type, table_name, before_val, after_val)
                VALUES (
                    LOWER(HEX(RANDOMBLOB(8))),
                    'D',
                    'ledger_entries',
                    json_object('entry_id', OLD.entry_id, 'account_id', OLD.account_id, 'counterparty_id', OLD.counterparty_id, 'amount', OLD.amount, 'currency', OLD.currency, 'status', OLD.status, 'updated_at', OLD.updated_at),
                    NULL
                );
            END;
        """)

        conn.commit()
        conn.close()

    def execute_transaction(
        self,
        op: str,
        entry_id: str,
        account_id: str = "ACC_101",
        counterparty_id: str = "CTP_900",
        amount: float = 99.99,
        currency: str = "EUR",
        status: str = "PENDING",
    ) -> Dict[str, Any]:
        """Executes a real ledger transaction (booking, amendment or reversal) on the operational database."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()

        if op == "INSERT":
            cursor.execute(
                "INSERT INTO ledger_entries (entry_id, account_id, counterparty_id, amount, currency, status, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (entry_id, account_id, counterparty_id, amount, currency, status, now)
            )
        elif op == "UPDATE":
            cursor.execute(
                "UPDATE ledger_entries SET amount = ?, currency = ?, status = ?, updated_at = ? WHERE entry_id = ?",
                (amount, currency, status, now, entry_id)
            )
        elif op == "DELETE":
            cursor.execute("DELETE FROM ledger_entries WHERE entry_id = ?", (entry_id,))

        conn.commit()
        conn.close()
        return {"status": "SUCCESS", "op": op, "entry_id": entry_id}

    def capture_new_cdc_events(self) -> List[Dict[str, Any]]:
        """Reads unprocessed CDC events from the transaction log (WAL replication slot)."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        cursor.execute("SELECT id, tx_id, op_type, table_name, before_val, after_val, created_at FROM _ledgerstream_cdc_log WHERE processed = 0 ORDER BY id ASC")
        rows = cursor.fetchall()

        cdc_events = []
        processed_ids = []

        for row in rows:
            log_id, tx_id, op_type, table_name, before_val, after_val, created_at = row

            event = {
                "event_id": str(uuid.uuid4()),
                "op": op_type,
                "ts_ms": int(time.time() * 1000),
                "before": json.loads(before_val) if before_val else None,
                "after": json.loads(after_val) if after_val else None,
                "source": {
                    "version": "2.5.0.Final",
                    "connector": "ledgerstream-debezium-native",
                    "name": "operational_db_cluster",
                    "ts_ms": int(time.time() * 1000),
                    "db": "operational_db",
                    "table": table_name,
                    "txId": tx_id,
                    "lsn": log_id
                }
            }
            cdc_events.append(event)
            processed_ids.append(log_id)

        if processed_ids:
            cursor.execute(f"UPDATE _ledgerstream_cdc_log SET processed = 1 WHERE id IN ({','.join(['?']*len(processed_ids))})", processed_ids)
            conn.commit()

        conn.close()
        return cdc_events

    def start_auto_monitoring_daemon(self, callback: Callable[[List[Dict[str, Any]]], None], poll_interval_sec: float = 1.0):
        """
        Starts a continuous background daemon thread that monitors the operational database for changes.
        Whenever external applications modify the DB, CDC events are captured automatically!
        """
        if self.is_monitoring:
            return

        self.is_monitoring = True

        def _daemon_loop():
            while self.is_monitoring:
                events = self.capture_new_cdc_events()
                if events and callback:
                    callback(events)
                time.sleep(poll_interval_sec)

        self._monitor_thread = threading.Thread(target=_daemon_loop, daemon=True)
        self._monitor_thread.start()

    def stop_auto_monitoring_daemon(self):
        """Stops the background database monitoring daemon."""
        self.is_monitoring = False


class PgoutputDecodeError(Exception):
    """Raised when a pgoutput logical-replication message cannot be decoded."""


def _read_cstring(buf: bytes, offset: int):
    """Reads a null-terminated string from a pgoutput message buffer."""
    end = buf.index(b"\x00", offset)
    return buf[offset:end].decode("utf-8"), end + 1


def decode_relation_message(buf: bytes) -> Dict[str, Any]:
    """
    Decodes a pgoutput 'R' (Relation) message: describes the column layout of a
    table so subsequent Insert/Update/Delete messages for that relation_id can
    be turned into named before/after dicts.

    Wire format (after the leading 'R' type byte, already consumed by the caller):
        int32 relation_id
        string namespace (schema)
        string relation name
        byte1  replica identity setting
        int16  number of columns
        repeated per column: byte1 flags, string name, int32 type oid, int32 atttypmod
    """
    offset = 0
    relation_id = struct.unpack_from(">i", buf, offset)[0]
    offset += 4
    namespace, offset = _read_cstring(buf, offset)
    name, offset = _read_cstring(buf, offset)
    replica_identity = buf[offset:offset + 1]
    offset += 1
    n_columns = struct.unpack_from(">h", buf, offset)[0]
    offset += 2

    columns = []
    for _ in range(n_columns):
        flags = buf[offset]
        offset += 1
        col_name, offset = _read_cstring(buf, offset)
        type_oid = struct.unpack_from(">i", buf, offset)[0]
        offset += 4
        atttypmod = struct.unpack_from(">i", buf, offset)[0]
        offset += 4
        columns.append({"name": col_name, "flags": flags, "type_oid": type_oid, "atttypmod": atttypmod})

    return {
        "relation_id": relation_id,
        "namespace": namespace,
        "name": name,
        "replica_identity": replica_identity,
        "columns": columns,
    }


def decode_tuple_data(buf: bytes, offset: int, columns: List[Dict[str, Any]]):
    """
    Decodes one pgoutput "TupleData" block (used by Insert/Update/Delete messages)
    starting at `offset`. Returns (values_dict, next_offset).

    Wire format:
        int16 number of column values
        repeated: byte1 kind ('n' null | 'u' unchanged TOAST, not sent | 't' text value)
                  if kind == 't': int32 length, then that many bytes of UTF-8 text
    Values always arrive as text here because replication is started without the
    binary protocol option — this mirrors what Debezium/wal2json do by default.
    """
    n_cols = struct.unpack_from(">h", buf, offset)[0]
    offset += 2
    values: Dict[str, Any] = {}
    for i in range(n_cols):
        col_name = columns[i]["name"] if i < len(columns) else f"col_{i}"
        kind = buf[offset:offset + 1]
        offset += 1
        if kind == b"n":
            values[col_name] = None
        elif kind == b"u":
            values[col_name] = None  # unchanged TOAST-ed value, not included in the stream
        elif kind == b"t":
            length = struct.unpack_from(">i", buf, offset)[0]
            offset += 4
            raw = buf[offset:offset + length]
            offset += length
            values[col_name] = raw.decode("utf-8")
        else:
            raise PgoutputDecodeError(f"Unknown pgoutput tuple-data kind byte: {kind!r}")
    return values, offset


class PostgresCDCConnector:
    """
    Enterprise PostgreSQL CDC Listener Connector.

    Connects to a real PostgreSQL logical replication slot (`pgoutput` plugin,
    the same wire protocol Debezium's PostgreSQL connector decodes) and turns
    the binary replication stream into the same Debezium-style envelope used
    by RealCDCEngine, so both sources feed the rest of the pipeline identically.

    Honesty note: the pgoutput decoding logic below (decode_relation_message /
    decode_tuple_data / the Insert/Update/Delete branches in
    connect_and_stream_wal) is a real implementation of the documented wire
    format (https://www.postgresql.org/docs/current/protocol-logical-replication.html)
    and is covered by unit tests that feed it hand-built pgoutput byte
    sequences (see tests/test_postgres_cdc_connector.py). It has NOT been
    exercised against a live PostgreSQL server in this environment (no
    PostgreSQL instance is available here) — treat it as a solid, spec-accurate
    starting point to validate against a real replication slot before
    depending on it in production, not as something already running in prod.
    """

    def __init__(
        self,
        connection_string: str = "postgresql://user:password@localhost:5432/production_db",
        slot_name: str = "ledgerstream_cdc_slot",
        publication_name: str = "ledgerstream_pub",
        table_name: str = "ledger_entries",
    ):
        self.connection_string = connection_string
        self.slot_name = slot_name
        self.publication_name = publication_name
        self.table_name = table_name
        self._relations: Dict[int, Dict[str, Any]] = {}

    def decode_pgoutput_message(self, payload: bytes) -> Optional[Dict[str, Any]]:
        """
        Decodes a single pgoutput message and, if it is an Insert/Update/Delete
        on `self.table_name`, returns a Debezium-style CDC event dict. Returns
        None for message types that don't map to a row change we care about
        (Begin/Commit/Truncate/Origin/Type, or a Relation message, or a
        change on a different table).
        """
        msg_type = payload[0:1]

        if msg_type == b"R":
            relation = decode_relation_message(payload[1:])
            self._relations[relation["relation_id"]] = relation
            return None

        if msg_type not in (b"I", b"U", b"D"):
            # Begin/Commit/Origin/Type/Truncate carry no row data we need here.
            return None

        relation_id = struct.unpack_from(">i", payload, 1)[0]
        relation = self._relations.get(relation_id)
        if relation is None or relation["name"] != self.table_name:
            return None

        offset = 5
        before = None
        after = None

        if msg_type == b"I":
            marker = payload[offset:offset + 1]
            offset += 1
            if marker != b"N":
                raise PgoutputDecodeError(f"Expected 'N' new-tuple marker in Insert message, got {marker!r}")
            after, offset = decode_tuple_data(payload, offset, relation["columns"])

        elif msg_type == b"U":
            marker = payload[offset:offset + 1]
            offset += 1
            if marker in (b"K", b"O"):
                # Old key (replica identity DEFAULT: primary key columns only) or
                # old full row (replica identity FULL) precedes the new tuple.
                before, offset = decode_tuple_data(payload, offset, relation["columns"])
                marker = payload[offset:offset + 1]
                offset += 1
            if marker != b"N":
                raise PgoutputDecodeError(f"Expected 'N' new-tuple marker in Update message, got {marker!r}")
            after, offset = decode_tuple_data(payload, offset, relation["columns"])

        elif msg_type == b"D":
            marker = payload[offset:offset + 1]
            offset += 1
            if marker not in (b"K", b"O"):
                raise PgoutputDecodeError(f"Expected 'K'/'O' tuple marker in Delete message, got {marker!r}")
            before, offset = decode_tuple_data(payload, offset, relation["columns"])

        now_ms = int(time.time() * 1000)
        return {
            "event_id": str(uuid.uuid4()),
            "op": msg_type.decode("ascii"),
            "ts_ms": now_ms,
            "before": before,
            "after": after,
            "source": {
                "version": "postgres-logical-replication",
                "connector": "ledgerstream-postgres-pgoutput",
                "name": relation["name"],
                "ts_ms": now_ms,
                "db": relation["namespace"],
                "table": relation["name"],
                "txId": f"pg_tx_{uuid.uuid4().hex[:8]}",
            },
        }

    def connect_and_stream_wal(self, event_handler_callback: Callable[[Dict[str, Any]], None], create_slot_if_missing: bool = True):
        """
        Connects to the configured PostgreSQL logical replication slot and streams
        row changes on `self.table_name` to `event_handler_callback` as Debezium-style
        CDC events, blocking for as long as the replication stream stays open.

        Requires `psycopg2-binary` (not installed by default — see requirements.txt)
        and a source PostgreSQL database with `wal_level = logical` and a publication
        already covering the target table (see README section 7.1 for the exact SQL).
        """
        try:
            import psycopg2
            import psycopg2.extras
        except ImportError as exc:
            raise RuntimeError(
                "psycopg2-binary non è installato. Esegui `pip install psycopg2-binary` "
                "per collegare un PostgreSQL reale (vedi README.md, sezione 7.1)."
            ) from exc

        conn = psycopg2.connect(
            self.connection_string,
            connection_factory=psycopg2.extras.LogicalReplicationConnection,
        )
        cursor = conn.cursor()

        if create_slot_if_missing:
            try:
                cursor.create_replication_slot(self.slot_name, output_plugin="pgoutput")
            except psycopg2.errors.DuplicateObject:
                conn.rollback()

        cursor.start_replication(
            slot_name=self.slot_name,
            decode=False,
            options={"proto_version": "1", "publication_names": self.publication_name},
        )

        def _consume(msg):
            event = self.decode_pgoutput_message(msg.payload)
            if event is not None:
                event_handler_callback(event)
            msg.cursor.send_feedback(flush_lsn=msg.data_start)

        cursor.consume_stream(_consume)
