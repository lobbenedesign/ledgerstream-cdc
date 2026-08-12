import os
import json
from pathlib import Path
from typing import Dict, Any

# Base Directory
BASE_DIR = Path(__file__).resolve().parent.parent.parent

# Data Directories for Medallion Architecture
DATA_DIR = BASE_DIR / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
ICEBERG_DIR = DATA_DIR / "iceberg_catalog"
DLQ_DIR = DATA_DIR / "dlq"
AUDIT_DIR = DATA_DIR / "audit"
CONFIG_FILE = BASE_DIR / "config.json"

# Ensure all directories exist
for path in [DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, ICEBERG_DIR, DLQ_DIR, AUDIT_DIR]:
    path.mkdir(parents=True, exist_ok=True)

# Default Connection Configuration
DEFAULT_CONFIG = {
    "db_type": "SQLITE_EMBEDDED", # "SQLITE_EMBEDDED" | "POSTGRESQL_REAL" | "MYSQL_REAL" | "ORACLE_REAL"
    "postgres": {
        "host": "localhost",
        "port": 5432,
        "database": "operational_db",
        "user": "ledgerstream_admin",
        "password": "change_me_in_prod",
        "replication_slot": "ledgerstream_cdc_slot",
        "publication": "ledgerstream_pub"
    },
    "mysql": {
        "host": "localhost",
        "port": 3306,
        "database": "operational_db",
        "user": "ledgerstream_admin",
        "password": "change_me_in_prod",
        "server_id": 100
    },
    "kafka": {
        "use_external_broker": False,
        "bootstrap_servers": "localhost:9092",
        "security_protocol": "PLAINTEXT",
        "topic_raw": "ledgerstream.cdc.operational_db",
        "topic_dlq": "ledgerstream.dlq.poisoned_messages"
    },
    "iceberg": {
        "storage_mode": "LOCAL_PARQUET", # "LOCAL_PARQUET" | "S3_MINIO_LAKEHOUSE"
        "s3_endpoint": "http://localhost:9000",
        "s3_bucket": "ledgerstream-iceberg-lakehouse"
    },
    "alerts": {
        "slack_webhook_url": "",
        "email_alerts_enabled": False,
        "alert_on_dlq": True
    }
}

def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merges override into a copy of base, preserving nested default keys."""
    merged = dict(base)
    for key, value in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged

def load_active_config() -> Dict[str, Any]:
    """Loads active connection configuration from config.json or returns defaults."""
    if CONFIG_FILE.exists():
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved_config = json.load(f)
                # Deep-merge with default keys so partial saved configs (upgrades)
                # don't wipe out nested defaults (e.g. saving only "kafka.topic_raw"
                # used to silently drop "kafka.bootstrap_servers").
                return _deep_merge(DEFAULT_CONFIG, saved_config)
        except Exception:
            return DEFAULT_CONFIG
    return DEFAULT_CONFIG

def save_active_config(new_config: Dict[str, Any]) -> bool:
    """Saves updated connection configuration to config.json."""
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(new_config, f, indent=2)
        return True
    except Exception:
        return False

# Global runtime variables
ACTIVE_CONFIG = load_active_config()
DB_PATH = DATA_DIR / "operational_db.sqlite"
TOPIC_CDC_RAW = ACTIVE_CONFIG["kafka"]["topic_raw"]
TOPIC_DLQ = ACTIVE_CONFIG["kafka"]["topic_dlq"]
CONSUMER_GROUP = "ledgerstream-medallion-workers"
