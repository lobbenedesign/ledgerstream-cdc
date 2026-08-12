import duckdb

from src.ledgerstream_cdc.real_cdc import RealCDCEngine
from src.ledgerstream_cdc.event_broker import EventBroker
from src.ledgerstream_cdc.medallion_processor import MedallionProcessor
from src.ledgerstream_cdc.config import TOPIC_CDC_RAW


def _write_n_bronze_batches(isolated_dirs, tmp_path, n):
    cdc = RealCDCEngine(db_path=tmp_path / "operational_db.sqlite")
    broker = EventBroker()
    medallion = MedallionProcessor()

    for i in range(n):
        cdc.execute_transaction("INSERT", f"ORD_{i}", customer_id="CUST_A", amount=10.0 + i, status="PENDING")
        events = cdc.capture_new_cdc_events()
        broker.publish_events(TOPIC_CDC_RAW, events)
        consumed = broker.consume_events(TOPIC_CDC_RAW)
        medallion.process_bronze_layer(consumed)

    return medallion


class TestBronzeFilenameUniqueness:
    def test_rapid_successive_batches_do_not_overwrite_each_other(self, isolated_dirs, tmp_path):
        """Regression test: cdc_raw_{int(time.time())}.parquet only had 1-second
        resolution, so two batches published within the same second silently
        overwrote each other and Bronze quietly lost data."""
        medallion = _write_n_bronze_batches(isolated_dirs, tmp_path, n=10)
        files = list(isolated_dirs["bronze"].glob("*.parquet"))
        assert len(files) == 10


class TestBronzeCompaction:
    def test_nothing_to_compact_with_zero_or_one_files(self, isolated_dirs):
        medallion = MedallionProcessor()
        result = medallion.compact_bronze_layer()
        assert result["status"] == "NOTHING_TO_COMPACT"
        assert result["files_before"] == 0

    def test_compacts_many_small_files_into_one(self, isolated_dirs, tmp_path):
        medallion = _write_n_bronze_batches(isolated_dirs, tmp_path, n=5)
        files_before = list(isolated_dirs["bronze"].glob("*.parquet"))
        assert len(files_before) == 5

        result = medallion.compact_bronze_layer()

        assert result["status"] == "SUCCESS"
        assert result["files_before"] == 5
        assert result["files_after"] == 1
        assert result["rows"] == 5

        files_after = list(isolated_dirs["bronze"].glob("*.parquet"))
        assert len(files_after) == 1
        assert files_after[0].name.startswith("cdc_raw_compacted_")

    def test_compaction_preserves_all_rows_and_columns(self, isolated_dirs, tmp_path):
        medallion = _write_n_bronze_batches(isolated_dirs, tmp_path, n=4)
        con = duckdb.connect()
        before_keys = set(
            con.execute(f"SELECT key FROM read_parquet('{isolated_dirs['bronze']}/*.parquet')").fetchdf()["key"]
        )

        medallion.compact_bronze_layer()

        after_keys = set(
            con.execute(f"SELECT key FROM read_parquet('{isolated_dirs['bronze']}/*.parquet')").fetchdf()["key"]
        )
        assert before_keys == after_keys == {"ORD_0", "ORD_1", "ORD_2", "ORD_3"}

    def test_silver_layer_still_correct_after_compaction(self, isolated_dirs, tmp_path):
        medallion = _write_n_bronze_batches(isolated_dirs, tmp_path, n=3)
        medallion.compact_bronze_layer()

        silver_res = medallion.process_silver_layer()
        assert silver_res["rows_processed"] == 3

    def test_second_compaction_is_a_noop_when_already_compacted(self, isolated_dirs, tmp_path):
        medallion = _write_n_bronze_batches(isolated_dirs, tmp_path, n=3)
        medallion.compact_bronze_layer()

        result = medallion.compact_bronze_layer()
        assert result["status"] == "NOTHING_TO_COMPACT"
        assert result["files_before"] == 1
