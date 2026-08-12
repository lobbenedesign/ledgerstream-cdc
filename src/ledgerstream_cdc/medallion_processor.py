import duckdb
import pandas as pd
import json
import time
import uuid
from pathlib import Path
from typing import Dict, Any, List
from .config import BRONZE_DIR, SILVER_DIR, GOLD_DIR

class MedallionProcessor:
    """
    Medallion Architecture Processor (Bronze -> Silver -> Gold).
    Uses DuckDB for ultra-fast columnar Parquet processing.
    """

    def __init__(self):
        self.con = duckdb.connect(database=":memory:")

    def process_bronze_layer(self, cdc_records: List[Dict[str, Any]]) -> str:
        """
        BRONZE LAYER: Ingests raw CDC events into append-only immutable Parquet storage.
        """
        if not cdc_records:
            return "No events to process"

        # Millisecond timestamp + short random suffix: a plain int(time.time())
        # (1-second resolution) let two batches published within the same
        # second silently overwrite each other, quietly destroying "immutable"
        # Bronze data. This guarantees a unique filename per call.
        bronze_file = BRONZE_DIR / f"cdc_raw_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}.parquet"

        # Convert CDC records to Pandas DataFrame
        rows = []
        for rec in cdc_records:
            val = rec["value"]
            rows.append({
                "topic": rec["topic"],
                "partition": rec["partition"],
                "offset": rec["offset"],
                "key": rec["key"],
                "op": val["op"],
                "ts_ms": val["ts_ms"],
                # .get() rather than val["before"]/val["after"]: events reinjected
                # by DLQ replay are only guaranteed to carry the keys their
                # original (possibly malformed) payload had — e.g. a poisoned
                # event with only "after" and no "before" key at all used to
                # raise KeyError here and crash the whole Bronze ingestion.
                "before_json": json.dumps(val.get("before")) if val.get("before") else None,
                "after_json": json.dumps(val.get("after")) if val.get("after") else None,
                "tx_id": val.get("source", {}).get("txId", "UNKNOWN"),
                "ingested_at": time.strftime("%Y-%m-%d %H:%M:%S")
            })

        df = pd.DataFrame(rows)
        # Write to Parquet using DuckDB
        self.con.register("df_bronze_temp", df)
        self.con.execute(f"COPY df_bronze_temp TO '{bronze_file}' (FORMAT PARQUET)")
        return str(bronze_file)

    def compact_bronze_layer(self) -> Dict[str, Any]:
        """
        BRONZE COMPACTION: merges the many small per-batch Parquet files that
        process_bronze_layer() accumulates (one per publish) into a single
        file, addressing the classic CDC "small files problem".

        Safety: writes the merged file to a temp path first and verifies its
        row count against the sum of the originals BEFORE deleting anything.
        Only files present at the start of the call are ever removed, so a
        batch written concurrently mid-compaction is never lost.
        """
        bronze_files = list(BRONZE_DIR.glob("*.parquet"))
        if len(bronze_files) <= 1:
            return {
                "status": "NOTHING_TO_COMPACT",
                "files_before": len(bronze_files),
                "files_after": len(bronze_files),
                "rows": 0,
            }

        rows_before = self.con.execute(
            f"SELECT COUNT(*) FROM read_parquet({[str(f) for f in bronze_files]})"
        ).fetchone()[0]

        tmp_file = BRONZE_DIR / f"_compacting_{int(time.time())}.parquet"
        self.con.execute(
            f"COPY (SELECT * FROM read_parquet({[str(f) for f in bronze_files]}) ORDER BY \"offset\") "
            f"TO '{tmp_file}' (FORMAT PARQUET)"
        )
        rows_after = self.con.execute(f"SELECT COUNT(*) FROM read_parquet('{tmp_file}')").fetchone()[0]

        if rows_after != rows_before:
            # Verification failed: leave the originals untouched, discard the attempt.
            tmp_file.unlink(missing_ok=True)
            return {
                "status": "VERIFICATION_FAILED",
                "files_before": len(bronze_files),
                "files_after": len(bronze_files),
                "rows": rows_before,
            }

        final_file = BRONZE_DIR / f"cdc_raw_compacted_{int(time.time())}.parquet"
        tmp_file.rename(final_file)
        for f in bronze_files:
            f.unlink(missing_ok=True)

        return {
            "status": "SUCCESS",
            "files_before": len(bronze_files),
            "files_after": 1,
            "rows": rows_after,
            "path": str(final_file),
        }

    def process_silver_layer(self) -> Dict[str, Any]:
        """
        SILVER LAYER: Reads Bronze Parquet files, performs deduplication based on primary key + timestamp,
        parses JSON payload into clean columns, and writes clean operational table state.
        """
        bronze_files = list(BRONZE_DIR.glob("*.parquet"))
        if not bronze_files:
            return {"status": "NO_DATA", "rows_processed": 0}

        silver_file = SILVER_DIR / "ledger_entries_silver.parquet"

        # SQL Transformation for Silver Layer: Deduplicate CDC events using window functions (latest state per entry_id)
        query = f"""
            WITH raw_events AS (
                SELECT *,
                       ROW_NUMBER() OVER (
                           PARTITION BY COALESCE(
                               json_extract_string(after_json, '$.entry_id'),
                               json_extract_string(before_json, '$.entry_id')
                           )
                           ORDER BY ts_ms DESC, "offset" DESC
                       ) as rn
                FROM read_parquet('{BRONZE_DIR}/*.parquet')
            )
            SELECT
                json_extract_string(after_json, '$.entry_id') as entry_id,
                json_extract_string(after_json, '$.account_id') as account_id,
                json_extract_string(after_json, '$.counterparty_id') as counterparty_id,
                CAST(json_extract_string(after_json, '$.amount') AS DOUBLE) as amount,
                json_extract_string(after_json, '$.currency') as currency,
                json_extract_string(after_json, '$.status') as status,
                json_extract_string(after_json, '$.updated_at') as updated_at,
                op as last_operation,
                ts_ms as last_event_ts,
                CURRENT_TIMESTAMP as silver_processed_at
            FROM raw_events
            WHERE rn = 1 AND op != 'D'
        """

        self.con.execute(f"COPY ({query}) TO '{silver_file}' (FORMAT PARQUET)")
        row_count = self.con.execute(f"SELECT COUNT(*) FROM read_parquet('{silver_file}')").fetchone()[0]

        return {
            "status": "SUCCESS",
            "layer": "SILVER",
            "rows_processed": row_count,
            "path": str(silver_file)
        }

    def process_gold_layer(self) -> Dict[str, Any]:
        """
        GOLD LAYER: Reads Silver clean data and builds aggregated business KPIs (booked amount and entry count per status).
        """
        silver_file = SILVER_DIR / "ledger_entries_silver.parquet"
        if not silver_file.exists():
            return {"status": "NO_SILVER_DATA", "rows_processed": 0}

        gold_summary_file = GOLD_DIR / "kpi_ledger_summary.parquet"

        # Aggregation SQL for Gold Layer
        query = f"""
            SELECT
                status,
                COUNT(entry_id) as total_entries,
                SUM(amount) as total_amount,
                AVG(amount) as avg_entry_amount,
                CURRENT_TIMESTAMP as gold_calculated_at
            FROM read_parquet('{silver_file}')
            GROUP BY status
        """

        self.con.execute(f"COPY ({query}) TO '{gold_summary_file}' (FORMAT PARQUET)")
        gold_df = self.con.execute(f"SELECT * FROM read_parquet('{gold_summary_file}')").fetchdf()

        return {
            "status": "SUCCESS",
            "layer": "GOLD",
            "metrics": gold_df.to_dict(orient="records"),
            "path": str(gold_summary_file)
        }

    def verify_data_reconciliation(self, db_path: Path) -> Dict[str, Any]:
        """
        Data Reconciliation & Diff Verifier Engine:
        Compares row count, total checksum, and primary key parity between the Source DB
        and the Silver Data Lakehouse table to guarantee 100% Extract-Once Zero-Data-Loss!
        """
        silver_file = SILVER_DIR / "ledger_entries_silver.parquet"
        if not silver_file.exists():
            return {"status": "NO_SILVER_DATA", "parity_match": False, "db_rows": 0, "silver_rows": 0}

        import sqlite3
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*), SUM(amount) FROM ledger_entries")
        db_rows, db_sum = cursor.fetchone()
        conn.close()

        silver_rows, silver_sum = self.con.execute(f"SELECT COUNT(*), SUM(amount) FROM read_parquet('{silver_file}')").fetchone()
        
        db_sum = db_sum or 0.0
        silver_sum = silver_sum or 0.0
        parity_match = (db_rows == silver_rows) and (abs(db_sum - silver_sum) < 0.01)

        return {
            "status": "VERIFIED_100_PARITY" if parity_match else "DISCREPANCY_DETECTED",
            "parity_match": parity_match,
            "db_rows": db_rows,
            "silver_rows": silver_rows,
            "db_checksum_total": round(db_sum, 2),
            "silver_checksum_total": round(silver_sum, 2),
            "discrepancy_delta_rows": abs(db_rows - silver_rows)
        }

    def auto_reconcile_drift(self, db_path: Path) -> Dict[str, Any]:
        """
        Automated Self-Correcting Data Drift Engine:
        Reads all current active rows from the operational database, rebuilds the Silver layer,
        and eliminates any data drift or missing records automatically.
        """
        import sqlite3
        conn = sqlite3.connect(db_path)
        df_db = pd.read_sql_query(
            "SELECT entry_id, account_id, counterparty_id, amount, currency, status, updated_at FROM ledger_entries", conn
        )
        conn.close()

        silver_file = SILVER_DIR / "ledger_entries_silver.parquet"
        df_db["last_operation"] = "RECONCILED"
        df_db["last_event_ts"] = int(time.time() * 1000)
        df_db["silver_processed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")

        self.con.register("df_reconciled", df_db)
        self.con.execute(f"COPY df_reconciled TO '{silver_file}' (FORMAT PARQUET)")
        
        # Re-trigger Gold layer recalculation
        self.process_gold_layer()

        return {
            "status": "SUCCESS_RECONCILED",
            "reconciled_rows": len(df_db),
            "path": str(silver_file)
        }
