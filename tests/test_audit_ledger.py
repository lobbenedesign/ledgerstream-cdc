import hashlib

from src.ledgerstream_cdc.audit_ledger import AuditLedger


def test_record_snapshot_checksum_matches_real_file_bytes(isolated_dirs, tmp_path, monkeypatch):
    from src.ledgerstream_cdc import audit_ledger as audit_ledger_module

    audit_dir = tmp_path / "audit"
    monkeypatch.setattr(audit_ledger_module, "AUDIT_DIR", audit_dir)
    monkeypatch.setattr(audit_ledger_module, "AUDIT_LOG_FILE", audit_dir / "chain_of_custody.jsonl")

    data_file = tmp_path / "snapshot_123.parquet"
    data_file.write_bytes(b"fake-parquet-bytes-for-testing")
    expected_sha256 = hashlib.sha256(b"fake-parquet-bytes-for-testing").hexdigest()

    ledger = AuditLedger()
    record = ledger.record_snapshot_checksum(123, str(data_file))

    assert record["status"] == "VERIFIED"
    assert record["sha256"] == expected_sha256
    assert record["size_bytes"] == len(b"fake-parquet-bytes-for-testing")


def test_record_snapshot_checksum_is_idempotent(tmp_path, monkeypatch):
    from src.ledgerstream_cdc import audit_ledger as audit_ledger_module

    audit_dir = tmp_path / "audit"
    monkeypatch.setattr(audit_ledger_module, "AUDIT_DIR", audit_dir)
    monkeypatch.setattr(audit_ledger_module, "AUDIT_LOG_FILE", audit_dir / "chain_of_custody.jsonl")

    data_file = tmp_path / "snapshot_1.parquet"
    data_file.write_bytes(b"abc")

    ledger = AuditLedger()
    first = ledger.record_snapshot_checksum(1, str(data_file))
    second = ledger.record_snapshot_checksum(1, str(data_file))

    assert first == second
    history = [r for r in ledger.get_history() if r.get("snapshot_id") == 1]
    assert len(history) == 1


def test_record_snapshot_checksum_reports_missing_file(tmp_path, monkeypatch):
    from src.ledgerstream_cdc import audit_ledger as audit_ledger_module

    audit_dir = tmp_path / "audit"
    monkeypatch.setattr(audit_ledger_module, "AUDIT_DIR", audit_dir)
    monkeypatch.setattr(audit_ledger_module, "AUDIT_LOG_FILE", audit_dir / "chain_of_custody.jsonl")

    ledger = AuditLedger()
    record = ledger.record_snapshot_checksum(99, str(tmp_path / "does_not_exist.parquet"))

    assert record["status"] == "FILE_MISSING"
    assert record["sha256"] is None


def test_record_hmac_check_appends_to_history(tmp_path, monkeypatch):
    from src.ledgerstream_cdc import audit_ledger as audit_ledger_module

    audit_dir = tmp_path / "audit"
    monkeypatch.setattr(audit_ledger_module, "AUDIT_DIR", audit_dir)
    monkeypatch.setattr(audit_ledger_module, "AUDIT_LOG_FILE", audit_dir / "chain_of_custody.jsonl")

    ledger = AuditLedger()
    ledger.record_hmac_check("test signature", passed=True)
    ledger.record_hmac_check("tampered signature", passed=False)

    history = ledger.get_history()
    assert [r["status"] for r in history if r["record_type"] == "HMAC_VERIFICATION"] == ["PASSED", "FAILED"]


def test_get_history_skips_corrupt_lines_without_crashing(tmp_path, monkeypatch):
    from src.ledgerstream_cdc import audit_ledger as audit_ledger_module

    audit_dir = tmp_path / "audit"
    audit_dir.mkdir(parents=True)
    log_file = audit_dir / "chain_of_custody.jsonl"
    log_file.write_text('{"record_type": "HMAC_VERIFICATION", "status": "PASSED"}\nnot valid json\n')
    monkeypatch.setattr(audit_ledger_module, "AUDIT_DIR", audit_dir)
    monkeypatch.setattr(audit_ledger_module, "AUDIT_LOG_FILE", log_file)

    ledger = AuditLedger()
    history = ledger.get_history()
    assert len(history) == 1
    assert history[0]["status"] == "PASSED"
