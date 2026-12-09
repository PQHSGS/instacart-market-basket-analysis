"""Input validation and interaction preparation for Module 4A/4B."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone

from ..common.runtime import sha256_json
from ..common.spark import hdfs_read_json, hdfs_sha256, hdfs_size_bytes
from .config import TABLES


REQUIRED = {
    "orders": {"order_id", "user_id", "eval_set", "order_number"},
    "prior": {"order_id", "product_id", "add_to_cart_order", "reordered"},
    "train": {"order_id", "product_id", "add_to_cart_order", "reordered"},
    "products": {"product_id", "product_name", "aisle_id", "department_id"},
}


def _require_input_columns(columns: Sequence[str], required: set[str], name: str) -> None:
    missing = sorted(frozenset(required).difference(columns))
    if missing:
        raise ValueError(f"{name} schema mismatch: missing fields {', '.join(missing)}")


def read_inputs(spark, config):
    """Read the four Module 4 inputs and fail early on missing columns."""
    tables = {name: spark.read.parquet(config.table(name)) for name in TABLES}
    for name, required in REQUIRED.items():
        _require_input_columns(tables[name].columns, required, name)
    return tables


def _no_rows(df, message: str) -> None:
    if df.limit(1).count() != 0:
        raise ValueError(message)


def _enrich_facts(facts, orders, eval_set: str):
    order_columns = orders.select("order_id", "user_id", "order_number", "eval_set")
    _no_rows(
        facts.select("order_id").join(
            order_columns.select("order_id"), "order_id", "left_anti"
        ),
        f"{eval_set}: orphan order",
    )
    enriched = facts.join(order_columns, "order_id", "inner")
    _no_rows(
        enriched.where(enriched.eval_set != eval_set),
        f"{eval_set}: fact references an order from another eval_set",
    )
    return enriched


def _numeric_type(frame, column: str, label: str) -> None:
    kind = frame.schema[column].dataType.typeName()
    if kind not in {"byte", "short", "integer", "long", "float", "double", "decimal"}:
        raise ValueError(f"{label}.{column}: expected a numeric/boolean Parquet type, got {kind}")


def _invalid_integer(column, maximum=2147483647):
    from pyspark.sql import functions as F

    value = F.col(column).cast("double")
    return (
        F.col(column).isNull()
        | value.isNull()
        | F.isnan(value)
        | (F.abs(value) == float("inf"))
        | (value < 1)
        | (value > maximum)
        | (value != value.cast("long").cast("double"))
    )


def validate_source_receipts(spark, config, tables) -> dict:
    """Compare staged Parquet bytes and row counts with Module 1's receipt."""
    root = config.root.rstrip("/") + "/curated/_sources.json"
    sources = hdfs_read_json(spark, root)
    jvm = spark._jvm
    hadoop_config = spark.sparkContext._jsc.hadoopConfiguration()
    inputs = {}
    for name, frame in tables.items():
        source_name = TABLES[name].split("/")[-1]
        expected = sources.get(source_name)
        if not isinstance(expected, dict) or "rows" not in expected or "sha256" not in expected:
            raise ValueError(f"_sources.json is missing rows/sha256 for {source_name}")
        actual_rows = frame.count()
        if int(expected["rows"]) != actual_rows:
            raise ValueError(
                f"{source_name}: receipt row count {expected['rows']} != staged rows {actual_rows}"
            )
        location = jvm.org.apache.hadoop.fs.Path(config.table(name))
        fs = location.getFileSystem(hadoop_config)
        files = sorted(
            (status.getPath() for status in fs.listStatus(location) if status.isFile()),
            key=lambda item: item.getName(),
        )
        parquet_files = [path for path in files if path.getName().lower().endswith(".parquet")]
        if len(parquet_files) != 1:
            raise ValueError(
                f"{source_name}: expected exactly one staged Parquet file for the SHA-256 receipt; "
                f"found {len(parquet_files)}"
            )
        parquet_path = parquet_files[0].toString()
        actual_hash = hdfs_sha256(spark, parquet_path)
        if actual_hash.lower() != str(expected["sha256"]).lower():
            raise ValueError(f"{source_name}: staged Parquet SHA-256 does not match _sources.json")
        inputs[source_name] = {
            "rows": actual_rows,
            "sha256": actual_hash,
            "path": parquet_path,
            "file_bytes": hdfs_size_bytes(spark, parquet_path),
        }
    return {
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "receipt_path": root,
        "receipt_sha256": sha256_json(sources),
        "inputs": inputs,
        "source_scope": "staged",
    }


def validate_inputs(tables) -> dict:
    """Validate keys, domains and foreign keys before any ML or graph job."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    for name, required in REQUIRED.items():
        _require_input_columns(tables[name].columns, required, name)
        if tables[name].limit(1).count() == 0:
            raise ValueError(f"{name}: empty input")

    for name, frame, columns in (
        ("orders", tables["orders"], ("order_id", "user_id", "order_number")),
        ("products", tables["products"], ("product_id", "aisle_id", "department_id")),
        ("prior", tables["prior"], ("order_id", "product_id", "add_to_cart_order")),
        ("train", tables["train"], ("order_id", "product_id", "add_to_cart_order")),
    ):
        for column in columns:
            _numeric_type(frame, column, name)
    if tables["orders"].schema["eval_set"].dataType.typeName() != "string":
        raise ValueError("orders.eval_set: expected a string Parquet type")
    if tables["products"].schema["product_name"].dataType.typeName() != "string":
        raise ValueError("products.product_name: expected a string Parquet type")

    cached = []
    try:
        orders = tables["orders"]
        products = tables["products"]
        prior = tables["prior"]
        train = tables["train"]

        _no_rows(
            orders.where(
                _invalid_integer("order_id", 9223372036854775807)
                | _invalid_integer("user_id")
                | F.col("order_number").isNull()
                | _invalid_integer("order_number", 9223372036854775807)
                | F.col("eval_set").isNull()
                | ~F.col("eval_set").isin("prior", "train", "test")
            ),
            "orders: invalid key or eval_set domain",
        )
        _no_rows(
            products.where(
                _invalid_integer("product_id")
                | _invalid_integer("aisle_id")
                | _invalid_integer("department_id")
                | F.col("product_name").isNull()
                | (F.length(F.trim("product_name")) == 0)
            ),
            "products: invalid key domain",
        )

        _no_rows(orders.groupBy("order_id").count().where("count > 1"), "orders: duplicate order_id")
        _no_rows(
            orders.groupBy("user_id", "order_number").count().where("count > 1"),
            "orders: duplicate user/order_number chronology key",
        )
        _no_rows(
            products.groupBy("product_id").count().where("count > 1"),
            "products: duplicate product_id",
        )
        for name, facts in (("prior", prior), ("train", train)):
            if facts.schema["reordered"].dataType.typeName() not in {
                "boolean", "byte", "short", "integer", "long"
            }:
                raise ValueError(f"{name}.reordered: expected boolean or integer type")
            _no_rows(
                facts.groupBy("order_id", "product_id").count().where("count > 1"),
                f"{name}: duplicate order/product fact",
            )
            _no_rows(
                facts.where(
                    _invalid_integer("order_id", 9223372036854775807)
                    | _invalid_integer("product_id")
                    | _invalid_integer("add_to_cart_order")
                    | F.col("reordered").isNull()
                    | ~F.col("reordered").cast("int").isin(0, 1)
                ),
                f"{name}: invalid fact domain",
            )
            _no_rows(
                facts.select("product_id").join(products.select("product_id"), "product_id", "left_anti"),
                f"{name}: orphan product",
            )
            cart_stats = facts.groupBy("order_id").agg(
                F.count("*").alias("row_count"),
                F.countDistinct("add_to_cart_order").alias("position_count"),
                F.min("add_to_cart_order").alias("min_position"),
                F.max("add_to_cart_order").alias("max_position"),
            )
            _no_rows(
                cart_stats.where(
                    (F.col("position_count") != F.col("row_count"))
                    | (F.col("min_position") != 1)
                    | (F.col("max_position") != F.col("row_count"))
                ),
                f"{name}: cart positions must be unique and contiguous from 1",
            )

        prior_enriched = _enrich_facts(prior, orders, "prior").persist(StorageLevel.MEMORY_AND_DISK)
        train_enriched = _enrich_facts(train, orders, "train").persist(StorageLevel.MEMORY_AND_DISK)
        cached.extend((prior_enriched, train_enriched))
        for name, eval_set, facts in (("prior", "prior", prior), ("train", "train", train)):
            _no_rows(
                orders.where(F.col("eval_set") == eval_set)
                .select("order_id")
                .join(facts.select("order_id").distinct(), "order_id", "left_anti"),
                f"{name}: order without a fact row",
            )
        _no_rows(
            prior.select("order_id").join(train.select("order_id"), "order_id", "inner"),
            "prior/train: order_id overlap",
        )
        prior_distribution = prior.groupBy("reordered").count().orderBy("reordered").collect()
        train_distribution = train.groupBy("reordered").count().orderBy("reordered").collect()
        interactions = build_prior_interactions(prior_enriched).persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(interactions)
        purchase_quantiles = interactions.approxQuantile(
            "purchase_count", [0.0, 0.25, 0.5, 0.75, 0.95, 1.0], 0.001
        )
        train_users = train_enriched.select("user_id").distinct().count()
        return {
            "counts": {
                "orders": orders.count(),
                "prior": prior.count(),
                "train": train.count(),
                "products": products.count(),
                "prior_users": prior_enriched.select("user_id").distinct().count(),
                "train_users": train_users,
            },
            "distinct": {
                "prior_orders": prior.select("order_id").distinct().count(),
                "train_orders": train.select("order_id").distinct().count(),
                "prior_products": prior.select("product_id").distinct().count(),
                "train_products": train.select("product_id").distinct().count(),
            },
            "purchase_distribution": {
                "prior_reordered": {str(row.reordered): int(row["count"]) for row in prior_distribution},
                "train_reordered": {str(row.reordered): int(row["count"]) for row in train_distribution},
                "prior_purchases_per_user_product_quantiles": purchase_quantiles,
            },
            "cohort": {
                "prior_orders_without_facts": 0,
                "train_orders_without_facts": 0,
                "train_users_with_truth": train_users,
            },
            "prior_eval_set": "prior",
            "train_eval_set": "train",
            "official_train_used_for_fit": False,
            "official_train_used_for_tuning": False,
        }
    finally:
        for frame in reversed(cached):
            frame.unpersist(blocking=False)


def enrich_prior(tables):
    """Attach user/order chronology to prior facts for ALS and graph jobs."""
    return _enrich_facts(tables["prior"], tables["orders"], "prior")


def build_prior_interactions(prior_enriched):
    """Aggregate prior facts into one implicit ALS row per user/product."""
    from pyspark.sql import functions as F

    return (
        prior_enriched.groupBy("user_id", "product_id")
        .agg(F.count(F.lit(1)).cast("double").alias("purchase_count"))
        .withColumn("strength_raw", F.col("purchase_count"))
        .withColumn("strength_log", F.lit(1.0) + F.log1p("purchase_count"))
    )


def build_train_truth(tables):
    """Return distinct held-out products per train user."""
    from pyspark.sql import functions as F

    train_enriched = _enrich_facts(tables["train"], tables["orders"], "train")
    return train_enriched.groupBy("user_id").agg(
        F.sort_array(F.collect_set("product_id")).alias("ground_truth")
    )
