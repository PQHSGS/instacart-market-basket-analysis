"""Module 1 - Atomic Apache Iceberg Lakehouse Ingestion.

Reads landed Parquet datasets from HDFS ``/landing/``, derives Iceberg
partition keys on distributed Spark workers, commits each Iceberg table
atomically, records snapshot provenance, and cleans transient landing files.
The complete handoff is sequenced by orchestration; it is not a transaction
across tables.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
from typing import Any

from ..common.runtime import REPOSITORY_ROOT, config_section, read_yaml_mapping, save_json
from ..common.spark import (
    ICEBERG_CATALOG,
    ICEBERG_NAMESPACE,
    build_session,
    iceberg_table_name,
    iceberg_warehouse_uri,
    read_iceberg_snapshots,
    stop_spark_safely,
)
from .stage_hdfs import LANDING_FILES


@dataclass(frozen=True)
class IngestConfig:
    shuffle_partitions: int
    executor_memory: str
    executor_cores: int
    total_cores: int
    root: str = "hdfs://namenode:8020/instacart"
    master: str = "local[2]"


def commit_landing_to_iceberg(
    spark: Any,
    root: str,
    *,
    catalog: str = ICEBERG_CATALOG,
    namespace: str = ICEBERG_NAMESPACE,
    landing_subpath: str = "landing",
    cleanup_landing: bool = True,
) -> dict[str, Any]:
    """Commit landed Parquet files with per-table atomicity and return their snapshots."""
    from pyspark.sql import functions as F

    landing_root = f"{root.rstrip('/')}/{landing_subpath.strip('/')}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")

    snapshots: dict[str, Any] = {}
    for table_name, filename in LANDING_FILES:
        fqn = iceberg_table_name(table_name, namespace=namespace, catalog=catalog)
        df = spark.read.parquet(f"{landing_root}/{filename}")
        df.writeTo(fqn).using("iceberg").createOrReplace()
        latest = read_iceberg_snapshots(spark, fqn, limit=1)
        snapshots[table_name] = latest[0] if latest else None

    events_fqn = iceberg_table_name("interactions", namespace=namespace, catalog=catalog)
    events_raw = spark.read.parquet(f"{landing_root}/events.parquet")
    parsed_date = F.to_date(F.col("synthetic_date"), "yyyy-MM-dd")
    bad_dates = events_raw.where(parsed_date.isNull()).limit(1).count()
    if bad_dates:
        raise ValueError("Landed events.parquet contains null or invalid synthetic_date values")

    events = (
        events_raw.withColumn("synthetic_year", F.year(parsed_date).cast("int"))
        .withColumn("synthetic_month", F.month(parsed_date).cast("int"))
        .withColumn("synthetic_day", F.dayofmonth(parsed_date).cast("int"))
    )
    (
        events.writeTo(events_fqn)
        .using("iceberg")
        .partitionedBy("synthetic_year", "synthetic_month", "synthetic_day")
        .createOrReplace()
    )
    latest_events = read_iceberg_snapshots(spark, events_fqn, limit=1)
    snapshots["interactions"] = latest_events[0] if latest_events else None

    if cleanup_landing:
        jvm = spark._jvm
        landing_path = jvm.org.apache.hadoop.fs.Path(landing_root)
        fs = landing_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if fs.exists(landing_path):
            fs.delete(landing_path, True)

    return {
        "catalog": catalog,
        "namespace": namespace,
        "warehouse": iceberg_warehouse_uri(root),
        "tables": snapshots,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=os.environ.get("MODULE2_ROOT", "hdfs://namenode:8020/instacart"))
    parser.add_argument("--master", default=os.environ.get("SPARK_MASTER", "local[2]"))
    parser.add_argument("--shuffle-partitions", type=int)
    parser.add_argument("--executor-memory")
    parser.add_argument("--executor-cores", type=int)
    parser.add_argument("--total-cores", type=int)
    parser.add_argument("--summary-out", type=Path, default=None)
    args = parser.parse_args(argv)
    profile = config_section(read_yaml_mapping(REPOSITORY_ROOT / "config/pipeline.yaml"), "profiles", "full")

    cfg = IngestConfig(
        root=args.root,
        master=args.master,
        **{key: vars(args)[key] if vars(args)[key] is not None else profile[key]
           for key in ("shuffle_partitions", "executor_memory", "executor_cores", "total_cores")},
    )
    spark = build_session(
        cfg,
        app_name="instacart-module1-iceberg-ingest",
        total_cores=cfg.total_cores,
        executor_memory=cfg.executor_memory,
        executor_cores=cfg.executor_cores,
    )
    try:
        receipt = commit_landing_to_iceberg(spark, cfg.root)
        if args.summary_out is not None:
            args.summary_out.parent.mkdir(parents=True, exist_ok=True)
            save_json(args.summary_out, receipt)
        print(f"[iceberg] committed {len(receipt['tables'])} ACID tables to {receipt['warehouse']}", flush=True)
        return 0
    finally:
        stop_spark_safely(spark)


if __name__ == "__main__":
    raise SystemExit(main())
