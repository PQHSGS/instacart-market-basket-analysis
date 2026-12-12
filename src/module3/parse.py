"""Kafka JSON parsing, domain validation, and streaming quality metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from .config import Config

KAFKA_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("order_id", LongType()),
        StructField("user_id", LongType()),
        StructField("product_id", LongType()),
        StructField("add_to_cart_order", IntegerType()),
        StructField("reordered", BooleanType()),
        StructField("aisle_id", IntegerType()),
        StructField("department_id", IntegerType()),
        StructField("order_dow", IntegerType()),
        StructField("order_hour_of_day", IntegerType()),
        StructField("event_time_epoch_ms", LongType()),
        StructField("event_time_iso", StringType()),
        StructField("ingestion_time_epoch_ms", LongType()),
        StructField("event_type", StringType()),
    ]
)


def parse_json_records(json_df: DataFrame) -> DataFrame:
    """Parse every payload and label invalid rows with explicit reasons."""
    parsed = json_df.select(
        *[F.col(name) for name in json_df.columns if name != "json_str"],
        F.col("json_str").alias("raw_payload"),
        F.from_json(F.col("json_str"), KAFKA_EVENT_SCHEMA).alias("event"),
    ).select(*[name for name in json_df.columns if name != "json_str"], "raw_payload", "event.*")
    bounded_epoch_ms = F.when(
        F.col("event_time_epoch_ms").between(1, 253_402_300_799_999),
        F.col("event_time_epoch_ms"),
    )
    parsed = parsed.withColumn("event_time", F.timestamp_millis(bounded_epoch_ms))
    parsed = parsed.withColumn(
        "_event_time_iso", F.expr("try_cast(event_time_iso as timestamp)")
    )
    parsed = parsed.withColumn(
        "event_type",
        F.coalesce(F.lower(F.trim(F.col("event_type"))), F.lit("purchase")),
    )

    reasons = [
        F.when(F.col("event_id").isNull() | (F.length(F.trim("event_id")) == 0), "event_id"),
        F.when(F.col("user_id").isNull() | (F.col("user_id") <= 0), "user_id"),
        F.when(F.col("order_id").isNull() | (F.col("order_id") <= 0), "order_id"),
        F.when(F.col("product_id").isNull() | (F.col("product_id") <= 0), "product_id"),
        F.when(
            F.col("add_to_cart_order").isNull() | (F.col("add_to_cart_order") <= 0),
            "add_to_cart_order",
        ),
        F.when(F.col("reordered").isNull(), "reordered"),
        F.when(F.col("aisle_id").isNull() | (F.col("aisle_id") <= 0), "aisle_id"),
        F.when(F.col("department_id").isNull() | (F.col("department_id") <= 0), "department_id"),
        F.when(
            F.col("order_dow").isNull() | ~F.col("order_dow").between(0, 6),
            "order_dow",
        ),
        F.when(
            F.col("order_hour_of_day").isNull()
            | ~F.col("order_hour_of_day").between(0, 23),
            "order_hour_of_day",
        ),
        F.when(
            F.col("event_time_epoch_ms").isNull()
            | (F.col("event_time_epoch_ms") <= 0)
            | F.col("event_time").isNull(),
            "event_time_epoch_ms",
        ),
        F.when(
            F.col("event_time_iso").isNull() | F.col("_event_time_iso").isNull(),
            "event_time_iso",
        ),
        F.when(
            F.col("ingestion_time_epoch_ms").isNull()
            | (F.col("ingestion_time_epoch_ms") <= 0),
            "ingestion_time_epoch_ms",
        ),
        F.when(~F.col("event_type").isin("purchase", "cancel"), "event_type"),
    ]
    invalid_reason = F.concat_ws(",", *reasons)
    return (
        parsed.withColumn("invalid_reason", invalid_reason)
        .withColumn("is_valid", F.length("invalid_reason") == 0)
        .drop("_event_time_iso")
    )


def read_kafka_source(spark, config: Config) -> DataFrame:
    """Build the Kafka source with explicit offset-loss semantics."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingoffsets", config.starting_offsets)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
    )
    if config.max_offsets_per_trigger is not None:
        reader = reader.option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
    return reader.load()


def from_kafka(spark, config: Config) -> DataFrame:
    """Read Kafka and expose input/valid/invalid counts in query progress."""
    raw = read_kafka_source(spark, config)
    parsed = parse_json_records(raw.selectExpr("CAST(value AS STRING) AS json_str"))
    observed = parsed.observe(
        "record_quality",
        F.count(F.lit(1)).alias("input_records"),
        F.sum(F.col("is_valid").cast("long")).alias("valid_records"),
        F.sum((~F.col("is_valid")).cast("long")).alias("invalid_records"),
    )
    return observed.where("is_valid").drop(
        "raw_payload", "invalid_reason", "is_valid"
    )
