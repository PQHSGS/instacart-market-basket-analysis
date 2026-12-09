"""The Spark session contract shared by Modules 2, 3 and 4."""

from __future__ import annotations

from collections.abc import Mapping
import json
import os
from pathlib import Path
import tempfile
from typing import Any
import uuid

from .runtime import safe_error_text



ICEBERG_CATALOG = "lakehouse"
ICEBERG_NAMESPACE = "instacart"

#: Configuration keys every module session must set identically.
INVARIANT_SPARK_CONFIG: dict[str, str] = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.debug.maxToStringFields": "200",
    "spark.sql.maxMetadataStringLength": "10000",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    f"spark.sql.catalog.{ICEBERG_CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
    f"spark.sql.catalog.{ICEBERG_CATALOG}.type": "hadoop",
}


def iceberg_warehouse_uri(root: str) -> str:
    """Resolve the Hadoop-backed Iceberg warehouse URI scoped under ``root``."""
    cleaned = str(root).strip().rstrip("/")
    if not cleaned or "\x00" in cleaned:
        raise ValueError("Dataset root is required to resolve Iceberg warehouse URI")
    if "://" in cleaned:
        return f"{cleaned}/warehouse"
    return (Path(cleaned) / "warehouse").resolve().as_uri()


def iceberg_table_name(
    table_name: str,
    namespace: str = ICEBERG_NAMESPACE,
    catalog: str = ICEBERG_CATALOG,
) -> str:
    """Return canonical three-part Iceberg catalog identifier."""
    return f"{catalog}.{namespace}.{table_name}"

#: Settings applied only when a controlled physical-plan benchmark needs
#: adaptive execution and automatic broadcast joins turned off.
CONTROLLED_BENCHMARK_SPARK_CONFIG: dict[str, str] = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
}

#: Production defaults enabling Adaptive Query Execution and auto-broadcast.
DEFAULT_OPTIMIZATION_SPARK_CONFIG: dict[str, str] = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
}


def clear_job_group(context: Any) -> None:
    """Clear group properties through the public PySpark 3.5 API."""
    for name in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
        context.setLocalProperty(name, None)


def build_session(
    config: Any,
    event_dir: Path | None = None,
    *,
    app_name: str,
    extra_config: dict[str, str] | None = None,
    total_cores: int | None = None,
    executor_memory: str | None = None,
    executor_cores: int | None = None,
    driver_memory: str | None = None,
    controlled_benchmarks: bool = False,
):
    """Create a SparkSession that satisfies the project-wide invariants.

    Production sessions enable Adaptive Query Execution (AQE) and 10 MB
    auto-broadcast by default. Pass ``controlled_benchmarks=True`` only for
    controlled physical-plan experiments (e.g., Module 2 join benchmarks).

    ``extra_config`` holds genuinely module-specific keys; attempting to
    override ``INVARIANT_SPARK_CONFIG`` raises ``ValueError``.
    """
    from pyspark.sql import SparkSession

    extra = dict(extra_config or {})
    protected = set(INVARIANT_SPARK_CONFIG)
    if controlled_benchmarks:
        protected |= set(CONTROLLED_BENCHMARK_SPARK_CONFIG)
    forbidden = sorted(set(extra).intersection(protected))
    if forbidden:
        raise ValueError(
            f"extra_config cannot override protected Spark keys: {', '.join(forbidden)}"
        )

    builder = SparkSession.builder.appName(app_name).master(config.master)
    optimization_config = (
        CONTROLLED_BENCHMARK_SPARK_CONFIG
        if controlled_benchmarks
        else DEFAULT_OPTIMIZATION_SPARK_CONFIG
    )
    for key, value in optimization_config.items():
        builder = builder.config(key, value)
    builder = builder.config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
    if not str(config.master).startswith("local"):
        builder = builder.config("spark.cores.max", str(total_cores if total_cores is not None else 2))
        builder = builder.config(
            "spark.executor.cores", str(executor_cores if executor_cores is not None else 2)
        )
    builder = builder.config(
        "spark.executor.memory", executor_memory if executor_memory is not None else "1g"
    )
    if driver_memory is not None:
        builder = builder.config("spark.driver.memory", driver_memory)
    driver_host = os.environ.get("SPARK_DRIVER_HOST", "").strip()
    if driver_host:
        builder = builder.config("spark.driver.host", driver_host).config("spark.driver.bindAddress", "0.0.0.0")
    builder = builder.config("spark.dynamicAllocation.enabled", "false")
    builder = builder.config("spark.eventLog.enabled", "true" if event_dir else "false")
    if event_dir:
        event_dir.mkdir(parents=True, exist_ok=True)
        # The event log stays uncompressed. Spark writes a compressed log as a
        # sequence of independent zstd frames, and the only decoder available
        # to the project reads a single frame, so a compressed log could not be
        # parsed back into the published benchmark metrics. The driver memory
        # the parser used to hold is fixed at the source instead.
        builder = (
            builder.config("spark.eventLog.compress", "false")
            .config("spark.eventLog.rolling.enabled", "false")
            .config("spark.eventLog.dir", event_dir.resolve().as_uri())
        )
    for key, value in extra.items():
        builder = builder.config(key, value)
    for key, value in INVARIANT_SPARK_CONFIG.items():
        builder = builder.config(key, value)
    builder = builder.config(
        f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse",
        iceberg_warehouse_uri(config.root),
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def spark_conf_summary(spark: Any) -> dict[str, str]:
    """Extract the non-sensitive Spark configuration fields recorded in run reports."""
    prefixes = (
        "spark.sql.",
        "spark.executor.",
        "spark.driver.memory",
        "spark.cores.",
        "spark.master",
    )
    return {
        key: value
        for key, value in spark.sparkContext.getConf().getAll()
        if key.startswith(prefixes)
    }


def stop_spark_safely(spark: Any) -> str | None:
    """Clean staging artifacts and stop a SparkSession if present."""
    if spark is None:
        return None
    errors: list[str] = []
    try:
        cleanup_staging(spark)
    except Exception as exc:
        errors.append(safe_error_text(exc))
    try:
        spark.stop()
    except Exception as exc:
        errors.append(safe_error_text(exc))
    return "; ".join(errors) if errors else None


def hdfs_exists(spark: Any, path: str) -> bool:
    """Return True when ``path`` exists on the active Spark Hadoop filesystem."""
    location = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(location))


def hdfs_read_json(spark: Any, path: str) -> dict[str, Any]:
    """Read a UTF-8 JSON object from HDFS or local filesystem via Hadoop FS."""
    jvm = spark._jvm
    location = jvm.org.apache.hadoop.fs.Path(path)
    fs = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.open(location)
    try:
        payload = stream.readAllBytes()
    finally:
        stream.close()
    data = json.loads(bytes(payload).decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return data


def hdfs_write_json(spark: Any, path: str, value: Mapping[str, Any], *, overwrite: bool = False) -> None:
    """Write a canonical UTF-8 JSON mapping to HDFS or local filesystem via Hadoop FS."""
    jvm = spark._jvm
    location = jvm.org.apache.hadoop.fs.Path(path)
    fs = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not overwrite and fs.exists(location):
        raise FileExistsError(f"Refusing to overwrite JSON artifact: {path}")
    stream = fs.create(location, overwrite)
    try:
        stream.write(bytearray(json.dumps(dict(value), sort_keys=True).encode("utf-8")))
    finally:
        stream.close()


def read_iceberg_snapshots(spark: Any, table_fqn: str, *, limit: int = 5) -> list[dict[str, Any]]:
    """Query Iceberg snapshots ordered with the active ``main`` branch snapshot first."""
    refs = (
        spark.table(f"{table_fqn}.refs")
        .where("name = 'main' AND type = 'BRANCH'")
        .select("snapshot_id")
        .take(1)
    )
    active_snapshot_id = int(refs[0]["snapshot_id"]) if refs else None
    snapshots_table = spark.table(f"{table_fqn}.snapshots")
    if int(limit) == 1 and active_snapshot_id is not None:
        rows = snapshots_table.where(f"snapshot_id = {active_snapshot_id}").take(1)
    else:
        rows = list(snapshots_table.orderBy("committed_at", ascending=False).limit(int(limit)).collect())
        if active_snapshot_id is not None and not any(int(r["snapshot_id"]) == active_snapshot_id for r in rows):
            active_rows = snapshots_table.where(f"snapshot_id = {active_snapshot_id}").take(1)
            if active_rows:
                rows = [*active_rows, *rows[: max(0, int(limit) - len(active_rows))]]
        elif active_snapshot_id is not None:
            rows.sort(key=lambda r: (0 if int(r["snapshot_id"]) == active_snapshot_id else 1))
    snapshots: list[dict[str, Any]] = []
    for row in rows:
        committed = row["committed_at"]
        summary_raw = row["summary"]
        summary = {str(k): str(v) for k, v in summary_raw.items()} if summary_raw else {}
        snapshots.append(
            {
                "snapshot_id": int(row["snapshot_id"]),
                "parent_id": int(row["parent_id"]) if row["parent_id"] is not None else None,
                "operation": str(row["operation"]),
                "committed_at_utc": committed.isoformat() if committed is not None else None,
                "summary": summary,
            }
        )
    return snapshots


def _resolve_staging_root(spark: Any, staging_root: str | None = None) -> str:
    root = (staging_root or "").strip() or spark.conf.get("spark.it4931.staging_dir", "").strip()
    if not root:
        ckpt = spark.sparkContext.getCheckpointDir()
        root = (
            str(ckpt).strip()
            if ckpt
            else Path(tempfile.gettempdir(), f"it4931-stage-{spark.sparkContext.applicationId}").as_uri()
        )
        spark.conf.set("spark.it4931.staging_dir", root)
    return root


def stage_parquet(df: Any, name: str = "stage", *, staging_root: str | None = None):
    """Persist a DataFrame as Snappy Parquet on HDFS/staging and reload it to break Catalyst lineage."""
    spark = df.sparkSession
    root = _resolve_staging_root(spark, staging_root)
    safe_name = "".join(ch if (ch.isalnum() or ch in ("_", "-")) else "_" for ch in (name or "stage"))
    path = root.rstrip("/") + f"/{safe_name}_{uuid.uuid4().hex[:8]}"
    df.write.mode("overwrite").parquet(path)
    return spark.read.parquet(path)


def cleanup_staging(spark: Any, staging_root: str | None = None) -> None:
    """Remove run-scoped Parquet staging directories when stopping or finishing a pipeline."""
    root = (staging_root or "").strip() or spark.conf.get("spark.it4931.staging_dir", "").strip()
    if not root:
        return
    location = spark._jvm.org.apache.hadoop.fs.Path(root)
    fs = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(location):
        fs.delete(location, True)


def hdfs_size_bytes(spark: Any, path: str) -> int:
    """Return total byte length for a file or directory on HDFS."""
    jvm = spark._jvm
    location = jvm.org.apache.hadoop.fs.Path(path)
    fs = location.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return int(fs.getContentSummary(location).getLength())
