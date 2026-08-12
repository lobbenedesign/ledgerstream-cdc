#!/usr/bin/env python3
"""
LedgerStream CDC - Main Execution CLI
by Lobbene Giuseppe Design - Copyright (c) 2025. All rights reserved.

Runs real-time CDC -> Event Streaming -> Medallion Lakehouse -> Iceberg Storage
WITHOUT requiring Docker!
"""

import time
import uuid
import sys
try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    console = Console()
except ImportError:
    class FallbackConsole:
        def print(self, *args, **kwargs):
            msg = " ".join([str(a) for a in args])
            # Strip simple rich tags for clean stdout
            for tag in ["[bold cyan]", "[/bold cyan]", "[dim]", "[/dim]", "[bold yellow]", "[/bold yellow]",
                        "[bold green]", "[/bold green]", "[green]", "[/green]", "[red]", "[/red]",
                        "[bronze]", "[/bronze]", "[silver]", "[/silver]", "[gold]", "[/gold]",
                        "[bold blue]", "[/bold blue]", "[bold white]", "[/bold white]"]:
                msg = msg.replace(tag, "")
            print(msg)
    class Panel:
        @staticmethod
        def fit(text): return text
    class Table:
        def __init__(self, title=""): print(f"\n--- {title} ---")
        def add_column(self, name, style=""): pass
        def add_row(self, *args): print(" | ".join(args))
    console = FallbackConsole()

from src.ledgerstream_cdc.real_cdc import RealCDCEngine
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.iceberg_storage import IcebergTableManager
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW


def run_tide_pipeline():
    console.print(Panel.fit("[bold cyan]🚀 LedgerStream CDC v2.1 - Enterprise Native Data Platform[/bold cyan]\n[dim]Real CDC • Event Broker • Medallion Lakehouse • Iceberg Engine[/dim]\n[dim]by Lobbene Giuseppe Design — © 2025[/dim]"))
    
    # 1. Initialize Components
    cdc = RealCDCEngine()
    broker = EventBroker()
    medallion = MedallionProcessor()
    iceberg = IcebergTableManager()

    # 2. Simulate Operational Database Transactions (Real WAL Changes)
    console.print("\n[bold yellow]⚡ STEP 1: Executing Operational DB Transactions (Real WAL Events)...[/bold yellow]")
    entry_id_1 = f"LDG_{uuid.uuid4().hex[:6].upper()}"
    entry_id_2 = f"LDG_{uuid.uuid4().hex[:6].upper()}"

    # Insert transactions
    t1 = cdc.execute_transaction("INSERT", entry_id_1, account_id="ACC_BARI_01", counterparty_id="CTP_MILANO_04", amount=250.50, currency="EUR", status="SETTLED")
    t2 = cdc.execute_transaction("INSERT", entry_id_2, account_id="ACC_ROMA_02", counterparty_id="CTP_TORINO_09", amount=1200.00, currency="EUR", status="PENDING")
    # Update transaction
    t3 = cdc.execute_transaction("UPDATE", entry_id_2, account_id="ACC_ROMA_02", counterparty_id="CTP_TORINO_09", amount=1200.00, currency="EUR", status="REVERSED")

    console.print(f"  ✓ Transaction 1: INSERT {entry_id_1} (€250.50)")
    console.print(f"  ✓ Transaction 2: INSERT {entry_id_2} (€1200.00)")
    console.print(f"  ✓ Transaction 3: UPDATE {entry_id_2} -> status='REVERSED'")

    # 3. Capture CDC Events from Transaction Log
    console.print("\n[bold yellow]🔍 STEP 2: Capturing WAL CDC Events (Debezium Native)...[/bold yellow]")
    cdc_events = cdc.capture_new_cdc_events()
    console.print(f"  ✓ Captured [bold green]{len(cdc_events)}[/bold green] raw CDC log entries.")

    # 4. Stream via Event Broker (Validation & DLQ Routing)
    console.print("\n[bold yellow]📡 STEP 3: Streaming to Kafka Broker Topic 'ledgerstream.cdc.operational_db'...[/bold yellow]")
    success_count, dlq_count = broker.publish_events(TOPIC_CDC_RAW, cdc_events)
    console.print(f"  ✓ Published to Topic: [green]{success_count}[/green] events | DLQ Poisoned: [red]{dlq_count}[/red]")

    # 5. Process Medallion Layers (Bronze -> Silver -> Gold)
    console.print("\n[bold yellow]🏗️ STEP 4: Processing Medallion Lakehouse Architecture...[/bold yellow]")
    consumed_batch = broker.consume_events(TOPIC_CDC_RAW)
    
    # Bronze
    bronze_path = medallion.process_bronze_layer(consumed_batch)
    console.print(f"  ✓ [bronze]Bronze Layer[/bronze]: Raw Parquet generated at `{bronze_path}`")
    
    # Silver
    silver_res = medallion.process_silver_layer()
    console.print(f"  ✓ [silver]Silver Layer[/silver]: Deduplicated {silver_res['rows_processed']} active records at `{silver_res['path']}`")
    
    # Gold
    gold_res = medallion.process_gold_layer()
    console.print(f"  ✓ [gold]Gold Layer[/gold]: Business aggregates computed:")
    
    table = Table(title="Gold Layer - Ledger KPIs")
    table.add_column("Status", style="cyan")
    table.add_column("Total Entries", style="magenta")
    table.add_column("Total Amount (€)", style="green")

    for row in gold_res["metrics"]:
        table.add_row(row["status"], str(row["total_entries"]), f"€{row['total_amount']:.2f}")
    console.print(table)

    # 6. Commit to Apache Iceberg Catalog
    console.print("\n[bold yellow]🧊 STEP 5: Committing to Apache Iceberg Catalog...[/bold yellow]")
    commit_res = iceberg.commit_snapshot(silver_res["path"], silver_res["rows_processed"])
    console.print(f"  ✓ Committed Snapshot ID: [bold blue]{commit_res['snapshot_id']}[/bold blue] (Total Snapshots: {commit_res['total_snapshots']})")

    console.print(Panel("[bold green]✅ PIPELINE EXECUTED SUCCESSFULLY![/bold green]\nTo launch the interactive control tower UI, run: [bold white]streamlit run dashboard.py[/bold white]"))

if __name__ == "__main__":
    run_tide_pipeline()
