"""Warehouse and cleanup boundaries for the staged Module 4 smoke."""

# ruff: noqa: E402 -- imports intentionally follow pytest.importorskip.

from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from scripts import module4_smoke
from src.common.spark import ICEBERG_CATALOG, ICEBERG_NAMESPACE, read_iceberg_snapshots
from src.module4.config import Config, session
from src.module4.data import read_inputs, read_user_features


@pytest.fixture
def flow_workspace(tmp_path, monkeypatch):
    token = "a" * 32
    root = tmp_path / "runtime"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MODULE4_ROOT", root.as_uri())
    monkeypatch.setenv("SPARK_MASTER", "local[2]")
    monkeypatch.setenv("MODULE4_MONGO_DATABASE", "production")
    monkeypatch.setattr(module4_smoke, "uuid", SimpleNamespace(uuid4=lambda: SimpleNamespace(hex=token)))
    return root / "_module4_flow_fixture" / token, f"module4_flow_{token}"


def test_flow_cli_reads_isolated_iceberg_fixture_and_cleans_up_on_failure(flow_workspace, monkeypatch):
    fixture_root, database = flow_workspace
    runtime = Config.environment()
    orders = runtime.table("orders")
    spark = session(runtime)
    try:
        spark.sql(f"CREATE NAMESPACE {ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")
        spark.createDataFrame([(999,)], "order_id long").writeTo(orders).using("iceberg").create()
        original = read_iceberg_snapshots(spark, orders, limit=1)
    finally:
        spark.stop()

    sibling = fixture_root.with_name("other-run")
    sibling.mkdir(parents=True)
    mongo = MagicMock()
    monkeypatch.setattr(module4_smoke, "MongoClient", mongo)

    def fail_after_input_read(args, *, env, **_kwargs):
        assert args[args.index("--root") + 1] == fixture_root.as_uri()
        assert env["MODULE4_MONGO_DATABASE"] == database
        config = Config.environment(root=fixture_root.as_uri())
        reader = session(config)
        try:
            assert read_inputs(reader, config)["orders"].count() == 8
            features, _ = read_user_features(reader, config)
            assert features.count() == 3
        finally:
            reader.stop()
        return CompletedProcess(args, 1, "", "injected CLI failure")

    monkeypatch.setattr(module4_smoke, "subprocess", SimpleNamespace(run=fail_after_input_read))
    with pytest.raises(RuntimeError, match="failed with exit 1"):
        module4_smoke.run_flow()

    assert not fixture_root.exists()
    assert sibling.is_dir()
    mongo.return_value.__enter__.return_value.drop_database.assert_called_once_with(database)

    spark = session(runtime)
    try:
        assert read_iceberg_snapshots(spark, orders, limit=1) == original
        assert [row.order_id for row in spark.table(orders).collect()] == [999]
    finally:
        spark.stop()


def test_flow_refuses_to_delete_existing_fixture_root(flow_workspace, monkeypatch):
    fixture_root, _ = flow_workspace
    fixture_root.mkdir(parents=True)
    marker: Path = fixture_root / "keep"
    marker.touch()
    mongo = MagicMock()
    monkeypatch.setattr(module4_smoke, "MongoClient", mongo)

    with pytest.raises(FileExistsError, match="Refusing to overwrite fixture root"):
        module4_smoke.run_flow()

    assert marker.is_file()
    mongo.assert_not_called()
