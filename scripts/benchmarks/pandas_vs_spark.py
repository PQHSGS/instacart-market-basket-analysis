#!/usr/bin/env python3
"""Measure co-purchase pair + user history feature scaling: single-node pandas vs Spark."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time


def _run_pandas(input_path: Path) -> dict:
    import pandas as pd

    started = time.perf_counter()
    df = pd.read_parquet(input_path, columns=["order_id", "product_id", "user_id", "order_number"])
    baskets = df[["order_id", "product_id"]].drop_duplicates()
    merged = baskets.merge(baskets, on="order_id", suffixes=("_src", "_dst"))
    pairs = (
        merged[merged["product_id_src"] < merged["product_id_dst"]]
        .groupby(["product_id_src", "product_id_dst"], sort=False)
        .size()
    )
    return {
        "status": "completed",
        "input_rows": int(len(df)),
        "pair_count": int(len(pairs)),
        "wall_seconds": round(time.perf_counter() - started, 3),
    }


def _run_spark(input_path: Path, master: str) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from src.common.spark import build_session
    from src.module4.config import Config
    from src.module4.graph import build_edges

    started = time.perf_counter()
    cfg = Config(master=master, shuffle_partitions=16)
    extra = (
        {"spark.driver.host": "pandas-vs-spark-driver", "spark.driver.bindAddress": "0.0.0.0"}
        if master.startswith("spark://")
        else None
    )
    spark = build_session(
        cfg,
        None,
        app_name="instacart-pandas-vs-spark-benchmark",
        extra_config=extra,
        driver_memory="1g",
        executor_memory="1280m",
    )
    try:
        df = spark.read.parquet(str(input_path)).select("order_id", "product_id", "user_id", "order_number")
        edges = build_edges(df, min_edge_weight=2).persist(StorageLevel.DISK_ONLY)
        pair_count = int(edges.count())
        top_user_feats = (
            df.groupBy("user_id", "product_id")
            .agg(F.count("*").alias("cnt"), F.max("order_number").alias("last_ord"))
            .count()
        )
        edges.unpersist(blocking=False)
        return {
            "status": "completed",
            "pair_count": pair_count,
            "user_product_pairs": int(top_user_feats),
            "wall_seconds": round(time.perf_counter() - started, 3),
        }
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=("pandas", "spark"), required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)

    started_at = datetime.now(timezone.utc).isoformat()
    try:
        res = _run_pandas(args.input) if args.engine == "pandas" else _run_spark(args.input, args.master)
    except MemoryError as exc:
        res = {"status": "failed_memory_error", "detail": str(exc)}
    except Exception as exc:
        res = {"status": "failed", "detail": f"{type(exc).__name__}: {exc}"}

    payload = {"engine": args.engine, "recorded_at_utc": started_at, **res}
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, sort_keys=True))
    return 0 if res.get("status") == "completed" else 1


if __name__ == "__main__":
    sys.exit(main())
