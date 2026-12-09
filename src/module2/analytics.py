"""Prior-only batch metrics, report views, and MongoDB snapshot publication."""

from datetime import datetime, timezone
import re

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..common.mongo import ensure_indexes, mongo_client


def rows(df: DataFrame, *sort: str | Column) -> list[dict]:
    """Collect a report DataFrame as dictionaries, optionally sorting it first."""
    if sort:
        df = df.orderBy(*sort)
    return [r.asDict(recursive=True) for r in df.collect()]


def history(tables: dict[str, DataFrame]) -> DataFrame:
    """Enrich prior purchases with only the compact numeric keys needed downstream."""
    return (
        tables["prior"]
        .select("order_id", "product_id", "reordered")
        .join(
            tables["orders"].where("eval_set = 'prior'").select("order_id", "user_id", "order_hour_of_day"),
            "order_id",
        )
        .join(F.broadcast(tables["products"].select("product_id", "department_id")), "product_id")
    )


def metrics(tables: dict[str, DataFrame]) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """Return enriched history plus product, department, and user aggregates.

    Feature outputs use prior only: train remains Module 4 evaluation truth.
    """
    from pyspark import StorageLevel

    enriched = history(tables).persist(StorageLevel.MEMORY_AND_DISK)
    product = enriched.groupBy("product_id").agg(
        F.count("*").alias("purchase_count"),
        F.countDistinct("user_id").alias("unique_users"),
        F.sum(F.col("reordered").cast("long")).alias("reorder_count"),
    )
    product = product.withColumn("reorder_rate", F.col("reorder_count") / F.col("purchase_count"))
    department = enriched.groupBy("department_id").agg(
        F.count("*").alias("purchase_count"),
        F.countDistinct("user_id").alias("unique_users"),
        F.avg(F.col("reordered").cast("double")).alias("reorder_rate"),
    )
    users = enriched.groupBy("user_id").agg(
        F.countDistinct("order_id").alias("order_count"),
        F.count("*").alias("purchase_count"),
        F.countDistinct("product_id").alias("unique_products"),
        F.avg(F.col("reordered").cast("double")).alias("reorder_rate"),
    )
    users = users.withColumn("avg_basket_size", F.col("purchase_count") / F.col("order_count"))
    return enriched, product, department, users


def tag_features(
    frame: DataFrame,
    run_id: str,
    generated_at_utc: str,
) -> DataFrame:
    """Attach explicit prior-only lineage without adding features to Module 4A inputs."""
    if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 80:
        raise ValueError("feature run_id must be a non-empty string of at most 80 characters")
    if not isinstance(generated_at_utc, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?\+00:00", generated_at_utc,
    ):
        raise ValueError("feature timestamp must be an explicit UTC ISO-8601 string")
    try:
        timestamp = datetime.fromisoformat(generated_at_utc)
    except (ValueError, TypeError):
        raise ValueError("feature timestamp must be an explicit UTC ISO-8601 string") from None
    if timestamp.tzinfo is None or timestamp.utcoffset().total_seconds() != 0:
        raise ValueError("feature timestamp must be an explicit UTC ISO-8601 string")
    return (
        frame.withColumn("module2_run_id", F.lit(run_id))
        .withColumn("feature_scope", F.lit("prior_only"))
        .withColumn("generated_at_utc", F.lit(generated_at_utc))
    )


def department_hour_pivot_unpivot(enriched: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Produce a wide teaching/report view and its normalized analytical form."""
    hour_columns = [str(hour) for hour in range(24)]
    pivoted = (
        enriched.groupBy("department_id")
        .pivot("order_hour_of_day", list(range(24)))
        .count()
        .fillna(0)
    )
    unpivoted = (
        pivoted.unpivot(
            ids="department_id",
            values=hour_columns,
            variableColumnName="order_hour_of_day",
            valueColumnName="purchase_count",
        )
        .withColumn("order_hour_of_day", F.col("order_hour_of_day").cast("int"))
        .withColumn("purchase_count", F.col("purchase_count").cast("long"))
    )
    return pivoted, unpivoted


def analyze(
    spark: SparkSession,
    tables: dict[str, DataFrame],
    counts: dict[str, int],
    min_support: int = 100,
) -> tuple[dict, dict[str, DataFrame]]:
    """Return the report and output DataFrames, checking pivot/unpivot totals.

    Purchase metrics use prior facts; order distributions include all orders.
    The caller's validated table counts are included unchanged in the report.
    """
    from pyspark import StorageLevel

    enriched, product, department, users = metrics(tables)
    department_hour_pivot, department_hour_unpivot = department_hour_pivot_unpivot(enriched)
    product = product.persist(StorageLevel.MEMORY_AND_DISK)
    department = department.persist(StorageLevel.MEMORY_AND_DISK)
    users = users.persist(StorageLevel.MEMORY_AND_DISK)
    department_hour_unpivot = department_hour_unpivot.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        pivot_rows = rows(department_hour_pivot, "department_id")
        pivot_total = sum(
            int(row[str(hour)])
            for row in pivot_rows
            for hour in range(24)
        )
        unpivot_rows = rows(department_hour_unpivot, "department_id", "order_hour_of_day")
        unpivot_total = sum(int(row["purchase_count"]) for row in unpivot_rows)
        if pivot_total != unpivot_total:
            raise ValueError(
                f"Department-hour pivot/unpivot total mismatch: {pivot_total} != {unpivot_total}"
            )
        # Derive overall prior purchase and basket averages directly from the
        # already-aggregated product and user tables instead of rescanning 32.4M rows.
        purchase_row = product.agg(
            F.sum("purchase_count").alias("purchases"),
            (F.sum("reorder_count") / F.sum("purchase_count")).alias("reorder_rate"),
        ).first().asDict()
        basket_row = users.agg(
            (F.sum("purchase_count") / F.sum("order_count")).alias("average_basket_size")
        ).first().asDict()
        order_summary = (
            tables["orders"]
            .groupBy("user_id")
            .count()
            .agg(
                F.min("count").alias("min"),
                F.max("count").alias("max"),
                F.avg("count").alias("mean"),
                F.expr("percentile_approx(count, array(0.5, 0.9, 0.99), 10000)").alias("quantiles"),
            )
        )
        named = product.join(F.broadcast(tables["products"].select("product_id", "product_name")), "product_id")
        summary = {
            "scope": "purchase metrics and features: prior only; order distributions: all orders",
            "counts": counts,
            "purchase_behavior": purchase_row | basket_row,
            "orders_per_user": order_summary.first().asDict(),
            "top_purchased": rows(named.orderBy(F.desc("purchase_count"), "product_id").limit(20)),
            "top_reordered": rows(
                named.where(F.col("purchase_count") >= min_support)
                .orderBy(F.desc("reorder_rate"), F.desc("purchase_count"), "product_id")
                .limit(20)
            ),
            "minimum_reorder_support": min_support,
            "departments": rows(
                department.join(F.broadcast(tables["departments"]), "department_id"),
                "department_id",
            ),
            "orders_by_dow": rows(tables["orders"].groupBy("order_dow").count(), "order_dow"),
            "orders_by_hour": rows(tables["orders"].groupBy("order_hour_of_day").count(), "order_hour_of_day"),
            "department_hour_pivot": pivot_rows,
            "department_hour_unpivot": unpivot_rows,
            "pivot_unpivot_validation": {
                "pivot_total": pivot_total,
                "unpivot_total": unpivot_total,
                "consistent": True,
            },
        }
    finally:
        enriched.unpersist(blocking=False)
    # Calendar-day range, not seven preceding observations (dates can be sparse).
    events = tables["interactions"].join(
        tables["orders"].where("eval_set = 'prior'").select("order_id"), "order_id"
    )
    daily = events.groupBy("department_id", "synthetic_date").agg(F.count("*").alias("purchase_count"))
    daily = daily.withColumn("day_index", F.datediff(F.to_date("synthetic_date"), F.lit("1970-01-01")))
    window = Window.partitionBy("department_id").orderBy("day_index").rangeBetween(-6, 0)
    trends = daily.withColumn("rolling_7day_purchase_count", F.sum("purchase_count").over(window)).drop(
        "day_index"
    )
    return summary, {
        "batch_product_metrics": product,
        "department_metrics": department,
        "user_features": users,
        "department_daily_trends": trends,
        "department_hour_metrics": department_hour_unpivot,
    }


def publish_mongo(outputs: dict[str, DataFrame], uri: str, run_id: str) -> None:
    """Stream compact aggregates in bounded batches; replace each snapshot atomically.

    Cross-collection publication is not a transaction. Consumers can check run_id.
    Only Module 2 collections are replaced; unrelated collections are untouched.
    """
    timestamp = datetime.now(timezone.utc)
    with mongo_client(uri) as client:
        db = client.get_default_database(default="instacart")
        for name, key in (
            ("batch_product_metrics", "product_id"),
            ("department_metrics", "department_id"),
        ):
            temporary = name + "__" + run_id
            collection = db[temporary]
            collection.drop()
            db.create_collection(temporary)
            try:
                batch = []
                for row in outputs[name].toLocalIterator():
                    document = row.asDict()
                    document.update(_id=document[key], run_id=run_id, last_batch_time=timestamp)
                    batch.append(document)
                    if len(batch) == 1000:
                        collection.insert_many(batch)
                        batch.clear()
                if batch:
                    collection.insert_many(batch)
                if key == "product_id":
                    ensure_indexes(
                        collection,
                        [
                            (
                                [("purchase_count", -1), ("product_id", 1)],
                                {"name": "idx_batch_product_purchase_count_desc_product_id_asc"},
                            ),
                            (
                                [("reorder_rate", -1), ("product_id", 1)],
                                {"name": "idx_batch_product_reorder_rate_desc_product_id_asc"},
                            ),
                        ],
                    )
                collection.rename(name, dropTarget=True)
            except Exception:
                collection.drop()
                raise
