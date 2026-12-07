"""The Spark session contract shared by Modules 2, 3 and 4."""

from __future__ import annotations

from pathlib import Path
from typing import Any



#: Configuration keys every module session must set identically.
INVARIANT_SPARK_CONFIG: dict[str, str] = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.debug.maxToStringFields": "200",
    "spark.sql.maxMetadataStringLength": "10000",
}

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
    builder = builder.config("spark.cores.max", str(total_cores if total_cores is not None else 2))
    builder = builder.config(
        "spark.executor.memory", executor_memory if executor_memory is not None else "1g"
    )
    builder = builder.config(
        "spark.executor.cores", str(executor_cores if executor_cores is not None else 2)
    )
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

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
