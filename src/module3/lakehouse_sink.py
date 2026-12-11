"""Bounded Kafka-to-Iceberg Lakehouse sink, ACID cancellation merge, and small-file compaction."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
import uuid

from ..common.runtime import REPOSITORY_ROOT, config_section, positive_int, read_yaml_mapping
from ..common.spark import (
    ICEBERG_CATALOG,
    ICEBERG_NAMESPACE,
    iceberg_table_name,
    read_iceberg_snapshots,
)
from .config import Config
from .parse import parse_json_records


def load_iceberg_streaming_settings() -> dict[str, Any]:
    """Read Lakehouse live-events table and compaction settings from config/pipeline.yaml."""
    root_cfg = read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml")
    iceberg_cfg = config_section(root_cfg, "storage", "iceberg")
    catalog = str(iceberg_cfg.get("catalog") or ICEBERG_CATALOG)
    namespace = str(iceberg_cfg.get("namespace") or ICEBERG_NAMESPACE)
    table_name = str(iceberg_cfg.get("live_events_table") or "live_events")
    return {
        "catalog": catalog,
        "namespace": namespace,
        "table_name": table_name,
        "table_fqn": iceberg_table_name(table_name, namespace=namespace, catalog=catalog),
        "compact_min_input_files": positive_int(
            iceberg_cfg.get("compact_min_input_files", 2), "storage.iceberg.compact_min_input_files"
        ),
        "snapshot_retain_last": positive_int(
            iceberg_cfg.get("snapshot_retain_last", 5), "storage.iceberg.snapshot_retain_last"
        ),
    }


def ensure_live_events_table(spark: Any, table_fqn: str) -> None:
    """Create the partitioned Iceberg streaming event table if absent."""
    namespace_fqn = ".".join(table_fqn.split(".")[:2])
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace_fqn}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_fqn} (
            event_id STRING,
            order_id BIGINT,
            user_id BIGINT,
            product_id BIGINT,
            event_type STRING,
            reordered BOOLEAN,
            aisle_id INT,
            department_id INT,
            event_time_epoch_ms BIGINT,
            event_ts TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_ts))
        """
    )


def _snapshot_metrics(snapshots: list[dict[str, Any]]) -> tuple[int, int]:
    if not snapshots:
        return 0, 0
    summary = snapshots[0].get("summary") or {}
    return int(summary.get("total-records", 0)), int(summary.get("total-data-files", 0))


def sync_kafka_to_iceberg(
    spark: Any,
    config: Config,
    *,
    starting_offsets: str = "earliest",
    ending_offsets: str = "latest",
    table_fqn: str | None = None,
) -> dict[str, Any]:
    """Read bounded Kafka events, idempotently insert purchases, and ACID-delete cancellations."""
    from pyspark.sql import functions as F

    settings = load_iceberg_streaming_settings()
    target = table_fqn or settings["table_fqn"]
    ensure_live_events_table(spark, target)

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", starting_offsets)
        .option("endingOffsets", ending_offsets)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
        .load()
    )
    parsed = parse_json_records(raw.selectExpr("CAST(value AS STRING) AS json_str")).cache()
    try:
        total_kafka_rows = int(parsed.count())
        valid = parsed.where(F.col("is_valid")).select(
            F.col("event_id").cast("string").alias("event_id"),
            F.col("order_id").cast("long").alias("order_id"),
            F.col("user_id").cast("long").alias("user_id"),
            F.col("product_id").cast("long").alias("product_id"),
            F.col("event_type").cast("string").alias("event_type"),
            F.col("reordered").cast("boolean").alias("reordered"),
            F.col("aisle_id").cast("int").alias("aisle_id"),
            F.col("department_id").cast("int").alias("department_id"),
            F.col("event_time_epoch_ms").cast("long").alias("event_time_epoch_ms"),
            F.col("event_time").cast("timestamp").alias("event_ts"),
        )

        purchases = valid.where(F.col("event_type") == "purchase").dropDuplicates(["event_id"]).coalesce(1)
        purchase_count = int(purchases.count())
        if purchase_count > 0:
            view_name = f"_iceberg_sync_purchases_{uuid.uuid4().hex[:8]}"
            purchases.createOrReplaceTempView(view_name)
            try:
                spark.sql(
                    f"""
                    MERGE INTO {target} t
                    USING {view_name} s
                    ON t.event_id = s.event_id
                    WHEN NOT MATCHED THEN INSERT *
                    """
                )
            finally:
                spark.catalog.dropTempView(view_name)

        cancels = (
            valid.where(F.col("event_type") == "cancel")
            .select("order_id", "product_id")
            .distinct()
            .coalesce(1)
        )
        cancel_count = int(cancels.count())
        if cancel_count > 0:
            cancel_view = f"_iceberg_sync_cancels_{uuid.uuid4().hex[:8]}"
            cancels.createOrReplaceTempView(cancel_view)
            try:
                spark.sql(
                    f"""
                    MERGE INTO {target} t
                    USING {cancel_view} c
                    ON t.order_id = c.order_id AND t.product_id = c.product_id
                    WHEN MATCHED THEN DELETE
                    """
                )
            finally:
                spark.catalog.dropTempView(cancel_view)
    finally:
        parsed.unpersist(blocking=False)

    snapshots = read_iceberg_snapshots(spark, target, limit=10)
    total_records, total_files = _snapshot_metrics(snapshots)
    return {
        "table": target,
        "kafka_rows_scanned": total_kafka_rows,
        "purchases_synced": purchase_count,
        "cancellations_applied": cancel_count,
        "table_records": total_records,
        "table_data_files": total_files,
        "snapshots": snapshots,
    }


def compact_live_events(
    spark: Any,
    *,
    min_input_files: int | None = None,
    retain_last: int | None = None,
    table_fqn: str | None = None,
) -> dict[str, Any]:
    """Run native Iceberg small-file binpack compaction and snapshot expiration."""
    settings = load_iceberg_streaming_settings()
    target = table_fqn or settings["table_fqn"]
    ensure_live_events_table(spark, target)

    min_files = int(min_input_files if min_input_files is not None else settings["compact_min_input_files"])
    retain = int(retain_last if retain_last is not None else settings["snapshot_retain_last"])
    catalog, namespace, table_name = target.split(".", 2)
    short_ref = f"{namespace}.{table_name}"

    before_snaps = read_iceberg_snapshots(spark, target, limit=25)
    before_records, before_files = _snapshot_metrics(before_snaps)

    rewritten_files = 0
    added_files = 0
    if before_files > 0:
        rewrite_rows = spark.sql(
            f"""
            CALL {catalog}.system.rewrite_data_files(
                table => '{short_ref}',
                options => map('min-input-files', '{min_files}')
            )
            """
        ).collect()
        if rewrite_rows:
            row_dict = rewrite_rows[0].asDict()
            rewritten_files = int(row_dict.get("rewritten_data_files_count") or 0)
            added_files = int(row_dict.get("added_data_files_count") or 0)

    cutoff_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    if len(before_snaps) > retain or rewritten_files > 0:
        spark.sql(
            f"""
            CALL {catalog}.system.expire_snapshots(
                table => '{short_ref}',
                older_than => TIMESTAMP '{cutoff_utc}',
                retain_last => {retain}
            )
            """
        )

    after_snaps = read_iceberg_snapshots(spark, target, limit=25)
    after_records, after_files = _snapshot_metrics(after_snaps)
    return {
        "table": target,
        "before_records": before_records,
        "after_records": after_records,
        "before_data_files": before_files,
        "after_data_files": after_files,
        "rewritten_data_files": rewritten_files,
        "added_data_files": added_files,
        "snapshots_before": len(before_snaps),
        "snapshots_after": len(after_snaps),
        "snapshots": after_snaps,
    }


def summarize_lakehouse_tables(spark: Any, table_fqns: list[str]) -> list[dict[str, Any]]:
    """Return Iceberg snapshot lineage and file counts across requested tables."""
    reports = []
    for fqn in table_fqns:
        exists = bool(spark.catalog.tableExists(fqn))
        snapshots = read_iceberg_snapshots(spark, fqn, limit=12) if exists else []
        records, files = _snapshot_metrics(snapshots)
        reports.append(
            {
                "table": fqn,
                "exists": exists,
                "total_records": records,
                "total_data_files": files,
                "snapshots": snapshots,
            }
        )
    return reports
