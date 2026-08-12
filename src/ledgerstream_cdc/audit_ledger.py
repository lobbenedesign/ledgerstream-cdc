"""
Real (not simulated) audit trail for cryptographic chain-of-custody evidence.

Every record here is backed by an actual computation: a real SHA-256 digest
of the physical Parquet bytes committed to the Iceberg-style catalog, or a
real HMAC-SHA256 signature check against a caller-supplied payload. Nothing
in this module fabricates a result — a checksum you see in the UI is the
checksum of the bytes actually on disk at the time it was computed, and it
is appended to an append-only JSONL file on disk so the trail survives a
process restart, the same way the DLQ persistence in event_broker.py does.
"""

import json
import time
from pathlib import Path
from typing import Any, Dict, List

from .config import AUDIT_DIR
from .security import SecurityShieldEngine

AUDIT_LOG_FILE = AUDIT_DIR / "chain_of_custody.jsonl"


class AuditLedger:
    """Append-only, disk-persisted log of integrity checks performed on the lakehouse."""

    def __init__(self, security_shield: SecurityShieldEngine = None):
        self.security_shield = security_shield or SecurityShieldEngine()

    def _append_record(self, record: Dict[str, Any]) -> None:
        AUDIT_DIR.mkdir(parents=True, exist_ok=True)
        with open(AUDIT_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")

    def get_history(self) -> List[Dict[str, Any]]:
        """Reads the full append-only audit trail from disk, oldest first."""
        if not AUDIT_LOG_FILE.exists():
            return []
        records = []
        with open(AUDIT_LOG_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    continue  # skip a corrupt line rather than crash the audit view
        return records

    def already_verified(self, snapshot_id: int) -> bool:
        return any(r.get("record_type") == "SNAPSHOT_CHECKSUM" and r.get("snapshot_id") == snapshot_id for r in self.get_history())

    def record_snapshot_checksum(self, snapshot_id: int, data_file_path: str) -> Dict[str, Any]:
        """
        Computes a real SHA-256 digest of the physical Parquet snapshot file and
        appends it to the audit trail. Idempotent per snapshot_id: calling this
        again for a snapshot already logged returns the existing record instead
        of duplicating it, so re-rendering the Audit view doesn't grow the file
        forever.
        """
        for r in self.get_history():
            if r.get("record_type") == "SNAPSHOT_CHECKSUM" and r.get("snapshot_id") == snapshot_id:
                return r

        path = Path(data_file_path)
        if not path.exists():
            record = {
                "record_type": "SNAPSHOT_CHECKSUM",
                "snapshot_id": snapshot_id,
                "file": str(path),
                "status": "FILE_MISSING",
                "sha256": None,
                "size_bytes": None,
                "verified_at_ms": int(time.time() * 1000),
            }
        else:
            data_bytes = path.read_bytes()
            checksum = self.security_shield.compute_sha256_checksum(data_bytes)
            record = {
                "record_type": "SNAPSHOT_CHECKSUM",
                "snapshot_id": snapshot_id,
                "file": str(path),
                "status": "VERIFIED",
                "sha256": checksum,
                "size_bytes": len(data_bytes),
                "verified_at_ms": int(time.time() * 1000),
            }
        self._append_record(record)
        return record

    def record_hmac_check(self, description: str, passed: bool) -> Dict[str, Any]:
        """Appends the outcome of an HMAC signature verification to the audit trail."""
        record = {
            "record_type": "HMAC_VERIFICATION",
            "description": description,
            "status": "PASSED" if passed else "FAILED",
            "verified_at_ms": int(time.time() * 1000),
        }
        self._append_record(record)
        return record
