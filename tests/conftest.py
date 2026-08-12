"""
Shared pytest fixtures.

The src.ledgerstream_cdc modules bind their directory constants at import time
(`from .config import DLQ_DIR`), so isolating tests from the real project's
data/ folder means monkeypatching the constant on each *importing* module,
not on config itself — patching config.DLQ_DIR after import would not affect
a name already bound inside event_broker, medallion_processor, etc.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


@pytest.fixture
def isolated_dirs(tmp_path, monkeypatch):
    """Redirects every module's on-disk directory constants to a fresh tmp_path tree."""
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    iceberg = tmp_path / "iceberg_catalog"
    dlq = tmp_path / "dlq"
    for d in (bronze, silver, gold, iceberg, dlq):
        d.mkdir(parents=True, exist_ok=True)

    from src.ledgerstream_cdc import event_broker, medallion_processor, iceberg_storage

    monkeypatch.setattr(event_broker, "DLQ_DIR", dlq)
    monkeypatch.setattr(medallion_processor, "BRONZE_DIR", bronze)
    monkeypatch.setattr(medallion_processor, "SILVER_DIR", silver)
    monkeypatch.setattr(medallion_processor, "GOLD_DIR", gold)
    monkeypatch.setattr(iceberg_storage, "ICEBERG_DIR", iceberg)
    monkeypatch.setattr(iceberg_storage, "SILVER_DIR", silver)

    return {"bronze": bronze, "silver": silver, "gold": gold, "iceberg": iceberg, "dlq": dlq, "root": tmp_path}
