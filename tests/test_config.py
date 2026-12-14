from pulse.config import Settings, load_pipeline_config


def test_defaults_yaml_loads_expected_sections():
    cfg = load_pipeline_config()
    assert {"generator", "pipeline", "quality"} <= cfg.keys()
    assert len(cfg["generator"]["hourly_weights"]) == 24


def test_settings_read_env(monkeypatch):
    monkeypatch.setenv("LAKE_BUCKET", "other-bucket")
    monkeypatch.setenv("CATALOG_TYPE", "jdbc")
    s = Settings()
    assert s.warehouse_uri == "s3://other-bucket/warehouse"
    assert s.catalog_jdbc_url.startswith("jdbc:postgresql://")


def test_hadoop_catalog_uses_local_path(monkeypatch, tmp_path):
    monkeypatch.setenv("CATALOG_TYPE", "hadoop")
    monkeypatch.setenv("LOCAL_WAREHOUSE", str(tmp_path))
    assert Settings().warehouse_uri == str(tmp_path.resolve())
