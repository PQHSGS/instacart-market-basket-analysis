from functools import reduce
from .config import TABLES
from ..common.runtime import sha256_json
from ..common.spark import read_iceberg_snapshots

REQUIRED = {
    "orders": ["order_id", "user_id", "eval_set", "order_number", "order_dow", "order_hour_of_day", "days_since_prior_order"],
    "prior": ["order_id", "product_id", "add_to_cart_order", "reordered"],
    "train": ["order_id", "product_id", "add_to_cart_order", "reordered"],
    "products": ["product_id", "product_name", "aisle_id", "department_id"],
    "aisles": ["aisle_id", "aisle"],
    "departments": ["department_id", "department"],
    "interactions": [
        "event_id",
        "order_id",
        "user_id",
        "product_id",
        "reordered",
        "add_to_cart_order",
        "aisle_id",
        "department_id",
        "event_time_epoch_ms",
        "synthetic_date",
        "synthetic_year",
        "synthetic_month",
        "synthetic_day",
    ],
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_tables(spark, config):
    tables = {name: spark.table(config.table(name)) for name in TABLES}
    for name, df in tables.items():
        require(set(REQUIRED[name]) <= set(df.columns), f"{name}: missing required columns")
    return tables


def no_rows(df, message):
    require(not df.limit(1).count(), message)


def foreign(child, parent, keys, label):
    no_rows(child.select(*keys).join(parent.select(*keys), keys, "left_anti"), label)


def validate(spark, config, tables):
    from pyspark.sql import functions as F

    table_snapshots = {}
    counts = {}
    for name, df in tables.items():
        snaps = read_iceberg_snapshots(spark, config.table(name), limit=1)
        require(bool(snaps), f"{name}: missing committed Iceberg snapshot")
        snap = snaps[0]
        table_snapshots[name] = {
            "table": config.table(name),
            "snapshot_id": snap["snapshot_id"],
            "operation": snap["operation"],
            "committed_at_utc": snap["committed_at_utc"],
            "total_records": int(snap["summary"].get("total-records", -1)),
        }
        nulls = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in REQUIRED[name]])
        agg_exprs = [
            F.count("*").alias("rows"),
            F.sum(F.when(nulls, 1).otherwise(0)).alias("nulls"),
        ]
        if name == "orders":
            agg_exprs.append(
                F.sum(
                    F.when(
                        ~F.col("order_dow").between(0, 6)
                        | ~F.col("order_hour_of_day").between(0, 23)
                        | ~F.col("eval_set").isin("prior", "train", "test"),
                        1,
                    ).otherwise(0)
                ).alias("invalid_domain")
            )
        elif name in ("prior", "train"):
            agg_exprs.append(
                F.sum(
                    F.when(
                        ~F.col("reordered").cast("int").isin(0, 1) | (F.col("add_to_cart_order") < 1),
                        1,
                    ).otherwise(0)
                ).alias("invalid_domain")
            )
        elif name == "interactions":
            date = F.to_date("synthetic_date", "yyyy-MM-dd")
            utc_date = F.to_date(F.from_utc_timestamp(F.timestamp_millis("event_time_epoch_ms"), "UTC"))
            agg_exprs.append(
                F.sum(
                    F.when(
                        date.isNull()
                        | (F.year(date) != F.col("synthetic_year"))
                        | (F.month(date) != F.col("synthetic_month"))
                        | (F.dayofmonth(date) != F.col("synthetic_day"))
                        | (utc_date != date),
                        1,
                    ).otherwise(0)
                ).alias("invalid_date")
            )
            agg_exprs.append(
                F.sum(
                    F.when(
                        F.col("event_id") != F.concat_ws("_", "order_id", "add_to_cart_order"),
                        1,
                    ).otherwise(0)
                ).alias("bad_event_id")
            )
        stats = df.agg(*agg_exprs).first()
        counts[name] = stats.rows
        require(stats.rows > 0 and stats.nulls == 0, f"{name}: empty table or critical null")
        if name == "orders":
            require(stats.invalid_domain == 0, "Invalid order domain")
        elif name in ("prior", "train"):
            require(stats.invalid_domain == 0, f"{name}: invalid fact value")
        elif name == "interactions":
            require(stats.invalid_date == 0, "Invalid date partition/epoch")
            require(stats.bad_event_id == 0, "event_id differs from order/cart position")
        require(
            counts[name] == table_snapshots[name]["total_records"],
            f"{name}: Iceberg snapshot total-records {table_snapshots[name]['total_records']} != table rows {counts[name]}",
        )

    for name, keys in {
        "orders": ["order_id"],
        "products": ["product_id"],
        "aisles": ["aisle_id"],
        "departments": ["department_id"],
        "prior": ["order_id", "product_id"],
        "train": ["order_id", "product_id"],
        "interactions": ["event_id"],
    }.items():
        no_rows(tables[name].groupBy(*keys).count().where("count > 1"), f"{name}: duplicate key")
    orders, products, events = tables["orders"], tables["products"], tables["interactions"]
    foreign(products, tables["aisles"], ["aisle_id"], "Orphan product aisle")
    foreign(products, tables["departments"], ["department_id"], "Orphan product department")
    for name in ("prior", "train"):
        foreign(tables[name], products, ["product_id"], f"{name}: orphan product")
        foreign(
            tables[name],
            orders.where(F.col("eval_set") == name),
            ["order_id"],
            f"{name}: orphan order or wrong eval_set",
        )
    foreign(events, orders, ["order_id", "user_id"], "Event order/user mismatch")
    foreign(events, products, ["product_id", "aisle_id", "department_id"], "Event dimension mismatch")
    fact_cols = ["order_id", "product_id", "add_to_cart_order", "reordered"]
    facts = tables["prior"].select(*fact_cols).unionByName(tables["train"].select(*fact_cols))
    event_users = events.select("user_id").distinct()
    active_users = orders.where(F.col("eval_set") != "test").select("user_id").distinct()
    if event_users.count() < active_users.count():
        valid_orders = orders.join(event_users, "user_id", "left_semi").select("order_id")
        facts = facts.join(valid_orders, "order_id", "left_semi").select(*fact_cols)
    # Exact multiset equality catches missing+duplicated rows even when counts happen to agree.
    no_rows(facts.exceptAll(events.select(*fact_cols)), "Interactions missing source facts")
    no_rows(events.select(*fact_cols).exceptAll(facts), "Interactions contain unexpected facts")
    counts["users"] = orders.select("user_id").distinct().count()
    receipt_sha256 = sha256_json(table_snapshots)
    return {
        "counts": counts,
        "table_snapshots": table_snapshots,
        "source_receipt": {
            "source_sha256": receipt_sha256,
            "table_snapshots": table_snapshots,
            "source_scope": "iceberg_acid_snapshot",
        },
        "iceberg_acid_verified": True,
        "partition_integrity": True,
        "fact_event_multisets_equal": True,
    }
