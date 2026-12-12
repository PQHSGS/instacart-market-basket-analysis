"""Incremental Kafka order-line state with durable cancellations and Iceberg maintenance."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any
import uuid

from ..common.runtime import REPOSITORY_ROOT, config_section, positive_int, read_yaml_mapping
from ..common.spark import (
    iceberg_table_name,
    read_iceberg_snapshots,
    stage_parquet,
)
from .config import Config
from .kafka_utils import kafka_offset_bounds


def load_iceberg_streaming_settings() -> dict[str, Any]:
    """Read Lakehouse live-events table and compaction settings from config/pipeline.yaml."""
    root_cfg = read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml")
    iceberg_cfg = config_section(root_cfg, "storage", "iceberg")
    catalog = str(iceberg_cfg["catalog"])
    namespace = str(iceberg_cfg["namespace"])
    table_name = str(iceberg_cfg["live_events_table"])
    return {
        "catalog": catalog,
        "namespace": namespace,
        "table_name": table_name,
        "table_fqn": iceberg_table_name(table_name, namespace=namespace, catalog=catalog),
        "compact_min_input_files": positive_int(
            iceberg_cfg["compact_min_input_files"], "storage.iceberg.compact_min_input_files"
        ),
        "snapshot_retain_last": positive_int(
            iceberg_cfg["snapshot_retain_last"], "storage.iceberg.snapshot_retain_last"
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
        TBLPROPERTIES ('instacart.live_semantics' = 'terminal-order-line')
        """
    )

    semantics = spark.sql(f"SHOW TBLPROPERTIES {table_fqn} ('instacart.live_semantics')").collect()
    if not semantics or semantics[0][1] != "terminal-order-line":
        raise ValueError("Live table has an outdated state contract; run iceberg-reset before starting a new live session")


def reset_live_events(spark: Any) -> dict[str, Any]:
    """Reset only derived live state and its offsets, leaving historical tables intact."""
    target = load_iceberg_streaming_settings()["table_fqn"]
    spark.sql(f"DROP TABLE IF EXISTS {target} PURGE")
    ensure_live_events_table(spark, target)
    return {"table": target, "status": "reset"}


def merge_live_events(spark: Any, target: str, events: Any) -> None:
    """Converge to one row per order/product; cancellation is terminal.

    Keep the cancellation row as a tombstone so late or replayed purchases
    cannot resurrect a cancelled line. Active purchases have event_type=purchase.
    """
    from pyspark.sql import Window, functions as F

    order = Window.partitionBy("order_id", "product_id").orderBy(
        (F.col("event_type") == "cancel").desc(), F.col("event_time_epoch_ms").desc(), F.col("event_id"),
    )
    latest = stage_parquet(
        events.withColumn("_row", F.row_number().over(order)).where("_row = 1").drop("_row"),
        "live_lines",
    )
    view = f"_live_lines_{uuid.uuid4().hex[:8]}"
    latest.createOrReplaceTempView(view)
    try:
        spark.sql(f"""
            MERGE INTO {target} t USING {view} s
            ON t.order_id = s.order_id AND t.product_id = s.product_id
            WHEN MATCHED AND (
                (t.event_type = 'purchase' AND s.event_type = 'cancel') OR
                (t.event_type = s.event_type AND (
                    s.event_time_epoch_ms > t.event_time_epoch_ms OR
                    (s.event_time_epoch_ms = t.event_time_epoch_ms AND s.event_id < t.event_id)
                ))
            ) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)


def incremental_start_offsets(
    prior: dict[str, int], begin: dict[str, int], end: dict[str, int], *, fail_on_data_loss: bool,
) -> dict[str, int]:
    """Validate retained offsets and initialize new or empty partitions explicitly."""
    if set(prior).difference(end):
        raise ValueError("Kafka partition inventory changed; reset owned live state with the source")
    result = {}
    for part, lower in begin.items():
        offset = prior.get(part, lower)
        if offset > end[part] or (offset < lower and fail_on_data_loss):
            raise ValueError(f"Stored Kafka offset {part}:{offset} is outside retained broker bounds; reset live state after recreating its topic")
        result[part] = max(offset, lower)
    return result


def _snapshot_metrics(snapshots: list[dict[str, Any]]) -> tuple[int, int]:
    if not snapshots:
        return 0, 0
    summary = snapshots[0].get("summary") or {}
    return int(summary.get("total-records", 0)), int(summary.get("total-data-files", 0))


_KAFKA_OFFSETS_PROP = "instacart.kafka.next_offsets"


def _read_stored_next_offsets(spark: Any, target: str, topic: str) -> dict[str, int]:
    """Read incremental Kafka next-offsets for ``topic`` from Iceberg table properties."""
    rows = spark.sql(f"SHOW TBLPROPERTIES {target} ('{_KAFKA_OFFSETS_PROP}')").collect()
    if not rows:
        return {}
    raw_val = str(rows[0][1] or "").strip()
    if not raw_val or "does not have property" in raw_val.lower():
        return {}
    stored = json.loads(raw_val)
    if not isinstance(stored, dict) or set(stored) != {topic} or not isinstance(stored[topic], dict):
        raise ValueError("Live table offsets belong to a different or invalid source; reset owned live state")
    offsets = {str(k): int(v) for k, v in stored[topic].items()}
    if any(not part.isdigit() or offset < 0 for part, offset in offsets.items()):
        raise ValueError("Live table contains invalid Kafka offsets")
    return offsets


def _write_stored_next_offsets(spark: Any, target: str, topic: str, next_offsets: dict[str, int]) -> None:
    """Persist incremental Kafka next-offsets into Iceberg table properties."""
    payload = json.dumps({topic: next_offsets}, separators=(",", ":"), sort_keys=True)
    escaped = payload.replace("'", "''")
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('{_KAFKA_OFFSETS_PROP}' = '{escaped}')")


def sync_kafka_to_iceberg(
    spark: Any,
    config: Config,
    *,
    starting_offsets: str | None = None,
    ending_offsets: str = "latest",
    table_fqn: str | None = None,
) -> dict[str, Any]:
    """Read a fenced Kafka interval and merge terminal order-line state idempotently."""
    from pyspark.sql import functions as F

    from .parse import parse_json_records

    settings = load_iceberg_streaming_settings()
    target = table_fqn or settings["table_fqn"]
    ensure_live_events_table(spark, target)

    prior_offsets = _read_stored_next_offsets(spark, target, config.topic) if starting_offsets is None else {}
    begin, broker_end = kafka_offset_bounds(config.bootstrap_servers, config.topic)
    if starting_offsets is None:
        start = incremental_start_offsets(prior_offsets, begin, broker_end, fail_on_data_loss=config.fail_on_data_loss)
        effective_starting_offsets = json.dumps({config.topic: start})
    elif starting_offsets == "earliest":
        start = begin
        effective_starting_offsets = json.dumps({config.topic: start})
    else:
        start = {str(part): int(offset) for part, offset in json.loads(starting_offsets)[config.topic].items()}
        if set(start) != set(broker_end):
            raise ValueError("Explicit starting offsets must include every Kafka partition")
        effective_starting_offsets = starting_offsets
    final_offsets = broker_end if ending_offsets == "latest" else json.loads(ending_offsets)[config.topic]
    if set(final_offsets) != set(broker_end) or any(
        not start[part] <= int(offset) <= broker_end[part] for part, offset in final_offsets.items()
    ):
        raise ValueError("Ending offsets must fence every partition within current broker bounds")
    effective_ending_offsets = json.dumps({config.topic: final_offsets})

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", effective_starting_offsets)
        .option("endingOffsets", effective_ending_offsets)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
        .load()
        .select(
            F.col("partition").cast("int").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.expr("CAST(value AS STRING)").alias("json_str"),
        )
        .cache()
    )
    purchase_count = 0
    cancel_count = 0
    try:
        total_kafka_rows = raw.count()
        if total_kafka_rows > 0:
            parsed = parse_json_records(raw.select("json_str")).cache()
            try:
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

                actions = valid.dropDuplicates(["event_id"])
                counts = {row.event_type: int(row["count"]) for row in actions.groupBy("event_type").count().collect()}
                purchase_count = counts.get("purchase", 0)
                cancel_count = counts.get("cancel", 0)
                if counts:
                    merge_live_events(spark, target, actions)
            finally:
                parsed.unpersist(blocking=False)

        updated_offsets = {str(part): int(offset) for part, offset in final_offsets.items()}
        if starting_offsets is None and updated_offsets != prior_offsets:
            _write_stored_next_offsets(spark, target, config.topic, updated_offsets)
    finally:
        raw.unpersist(blocking=False)

    snapshots = read_iceberg_snapshots(spark, target, limit=10)
    total_records, total_files = _snapshot_metrics(snapshots)
    return {
        "table": target,
        "incremental": starting_offsets is None,
        "starting_offsets_used": effective_starting_offsets,
        "next_offsets": updated_offsets,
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
