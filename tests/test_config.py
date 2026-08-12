from src.ledgerstream_cdc import config


def test_deep_merge_preserves_untouched_nested_defaults():
    """Regression test: a naive dict.update() merge used to wipe sibling keys
    inside a nested dict (e.g. saving only kafka.topic_raw used to silently
    drop kafka.bootstrap_servers)."""
    partial_saved_config = {"kafka": {"topic_raw": "custom.topic"}}

    merged = config._deep_merge(config.DEFAULT_CONFIG, partial_saved_config)

    assert merged["kafka"]["topic_raw"] == "custom.topic"
    assert merged["kafka"]["bootstrap_servers"] == config.DEFAULT_CONFIG["kafka"]["bootstrap_servers"]
    assert merged["kafka"]["topic_dlq"] == config.DEFAULT_CONFIG["kafka"]["topic_dlq"]


def test_deep_merge_overrides_top_level_scalar():
    merged = config._deep_merge(config.DEFAULT_CONFIG, {"db_type": "POSTGRESQL_REAL"})
    assert merged["db_type"] == "POSTGRESQL_REAL"


def test_deep_merge_does_not_mutate_base():
    base_copy = {"alerts": {"alert_on_dlq": True, "email_alerts_enabled": False}}
    config._deep_merge(base_copy, {"alerts": {"alert_on_dlq": False}})
    assert base_copy["alerts"]["alert_on_dlq"] is True


def test_load_active_config_falls_back_to_defaults_when_file_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_FILE", tmp_path / "does_not_exist.json")
    assert config.load_active_config() == config.DEFAULT_CONFIG


def test_save_and_reload_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIG_FILE", tmp_path / "config.json")
    new_cfg = config._deep_merge(config.DEFAULT_CONFIG, {"db_type": "MYSQL_REAL"})

    assert config.save_active_config(new_cfg) is True
    reloaded = config.load_active_config()

    assert reloaded["db_type"] == "MYSQL_REAL"
    assert reloaded["kafka"]["bootstrap_servers"] == config.DEFAULT_CONFIG["kafka"]["bootstrap_servers"]
