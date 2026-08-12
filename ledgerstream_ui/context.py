"""Lightweight bundle of everything a view needs, built once per rerun in dashboard.py."""

from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.ledgerstream_cdc.real_cdc import RealCDCEngine
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.iceberg_storage import IcebergTableManager
from .theme import Tokens


@dataclass
class Ctx:
    t: Tokens
    cdc: RealCDCEngine
    broker: EventBroker
    medallion: MedallionProcessor
    iceberg: IcebergTableManager
    topic_raw: str
    topic_dlq: str
    cfg: dict
    duckdb_con: duckdb.DuckDBPyConnection

    def run_pipeline_on(self, consumed_batch) -> None:
        """Shared Bronze -> Silver -> Gold -> Iceberg step used after any ingestion action."""
        if not consumed_batch:
            return
        self.medallion.process_bronze_layer(consumed_batch)
        silver_res = self.medallion.process_silver_layer()
        self.medallion.process_gold_layer()
        if silver_res.get("path"):
            self.iceberg.commit_snapshot(silver_res["path"], silver_res["rows_processed"])
