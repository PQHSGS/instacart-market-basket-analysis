"""Module 4B co-purchase graph execution and PageRank orchestration."""

from __future__ import annotations

import time

from ..common.spark import clear_job_group, hdfs_exists, hdfs_read_json, hdfs_write_json, stage_parquet
from .config import Config
from .graph import (
    build_edges,
    build_metrics,
    build_vertices,
    directed_edges,
    validate_edges,
    validate_metrics,
    weighted_degree,
)


def _attach_catalog_and_neighbors(spark, config: Config, raw_metrics, edges, products):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    catalog = products.select("product_id", "product_name", "aisle_id", "department_id")
    if spark.catalog.tableExists(config.table("aisles")):
        aisles = spark.table(config.table("aisles")).select("aisle_id", "aisle")
        catalog = catalog.join(F.broadcast(aisles), "aisle_id", "left")
    if spark.catalog.tableExists(config.table("departments")):
        departments = spark.table(config.table("departments")).select("department_id", "department")
        catalog = catalog.join(F.broadcast(departments), "department_id", "left")

    nbr_win = Window.partitionBy("src").orderBy(F.desc("weight"), F.asc("dst"))
    top_edges = (
        directed_edges(edges)
        .withColumn("_nrank", F.row_number().over(nbr_win))
        .where(F.col("_nrank") <= 8)
        .join(
            F.broadcast(products.select(F.col("product_id").alias("dst"), F.col("product_name").alias("dst_name"))),
            "dst",
            "left",
        )
        .groupBy(F.col("src").alias("product_id"))
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct(
                        (-F.col("weight")).alias("_neg_w"),
                        F.col("dst").alias("product_id"),
                        F.coalesce(F.col("dst_name"), F.concat(F.lit("Product #"), F.col("dst"))).alias("product_name"),
                        F.col("weight").cast("long").alias("weight"),
                    )
                )
            ).alias("_sorted_nbrs")
        )
        .select(
            "product_id",
            F.expr("transform(_sorted_nbrs, x -> named_struct('product_id', x.product_id, 'product_name', x.product_name, 'weight', x.weight))").alias(
                "top_neighbors"
            ),
        )
    )
    empty_nbrs = F.array().cast("array<struct<product_id:int,product_name:string,weight:bigint>>")
    return (
        raw_metrics.select("product_id", "neighbor_count", "weighted_degree", "pagerank")
        .join(F.broadcast(catalog), "product_id", "inner")
        .join(top_edges, "product_id", "left")
        .withColumn("top_neighbors", F.coalesce(F.col("top_neighbors"), empty_nbrs))
    )


def run_graph(
    spark, tables, prior, config: Config, graph_version: str, *,
    source_receipt_sha256: str, source_code_sha256: str, retain_edges: bool = False,
) -> dict:
    """Build threshold sensitivity trials, PageRank centrality, and validated metrics."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    started = time.perf_counter()
    graph_started = time.perf_counter()
    cached = []
    retain_metrics = False
    metrics = None
    try:
        catalog_count = tables["products"].count()
        full_prior_count = prior.count()
        graph_scope = "full_catalog_vertices_and_prior_baskets"
        graph_root = config.root.rstrip("/") + "/models/graph/" + graph_version
        meta_path = graph_root + ".module4.json"
        edges_path = graph_root + "/edges"
        metrics_path = graph_root + "/metrics"
        expected_graph_meta = {
            "graph_version": graph_version,
            "source_receipt_sha256": source_receipt_sha256,
            "source_code_sha256": source_code_sha256,
            "min_edge_weight": int(config.graph_min_edge_weight),
            "reset_probability": float(config.graph_reset_probability),
            "max_iter": int(config.graph_max_iter),
            "catalog_products": int(catalog_count),
            "prior_facts_total": int(full_prior_count),
        }
        if hdfs_exists(spark, graph_root):
            if not hdfs_exists(spark, meta_path):
                raise FileExistsError("Graph artifact exists without committed provenance")
            existing_meta = hdfs_read_json(spark, meta_path)
            if any(existing_meta.get(key) != value for key, value in expected_graph_meta.items()):
                raise ValueError("Graph version belongs to different source snapshots, code, or parameters")
            metrics = spark.read.parquet(metrics_path).persist(StorageLevel.MEMORY_AND_DISK)
            retain_metrics = True
            edges = spark.read.parquet(edges_path).persist(StorageLevel.MEMORY_AND_DISK) if retain_edges else None
            graph_runtime = round((time.perf_counter() - graph_started) * 1000, 3)
            print(f"[MODULE 4][GRAPH] Reused existing verified graph from HDFS: {graph_root}", flush=True)
            return {
                "trials": existing_meta["trials"],
                "validation": existing_meta["validation"],
                "top20": existing_meta["top20"],
                "graph_version": graph_version,
                "mongo": {"published": False, "skipped": True},
                "metrics": metrics,
                **({"edges": edges} if retain_edges else {}),
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                "graph_runtime_ms": graph_runtime,
            }

        vertices = build_vertices(prior, tables["products"]).persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(vertices)
        vertex_count = vertices.count()

        prior_baskets = stage_parquet(prior.select("order_id", "product_id").distinct(), "graph_baskets")
        cached.append(prior_baskets)
        basket_sizes = prior_baskets.groupBy("order_id").agg(F.count(F.lit(1)).alias("basket_size"))
        basket_quantiles = basket_sizes.approxQuantile("basket_size", [0.5, 0.9, 0.95, 0.99, 1.0], 0.001)
        basket_agg = basket_sizes.agg(
            F.count("*").alias("basket_count"),
            F.sum((F.col("basket_size") * (F.col("basket_size") - 1) / 2).cast("double")).alias("pairs"),
        ).first()
        pair_expansion = basket_agg.pairs or 0.0
        basket_count = int(basket_agg.basket_count)
        prior_fact_count = full_prior_count

        spark.sparkContext.setJobGroup("module4.graph.raw_edges", "Module 4 prior-only co-purchase edges", True)
        raw_edges = stage_parquet(build_edges(prior_baskets, min_edge_weight=1), "graph_raw_edges")
        cached.append(raw_edges)
        raw_edge_stats = validate_edges(raw_edges)
        raw_edge_count = raw_edge_stats["edge_count"]
        clear_job_group(spark.sparkContext)

        thresholds = sorted({2, 5, 10, config.graph_min_edge_weight})
        threshold_aggs = []
        for threshold in thresholds:
            threshold_aggs.extend(
                [
                    F.sum(F.when(F.col("weight") >= threshold, 1).otherwise(0)).alias(f"cnt_{threshold}"),
                    F.min(F.when(F.col("weight") >= threshold, F.col("weight"))).alias(f"minw_{threshold}"),
                    F.max(F.when(F.col("weight") >= threshold, F.col("weight"))).alias(f"maxw_{threshold}"),
                ]
            )
        threshold_row = raw_edges.agg(*threshold_aggs).first()

        spark.sparkContext.setJobGroup(
            f"module4.graph.threshold.{config.graph_min_edge_weight}",
            f"Module 4 graph threshold {config.graph_min_edge_weight}",
            True,
        )
        trial_started = time.perf_counter()
        final_edges = stage_parquet(
            raw_edges.where(F.col("weight") >= config.graph_min_edge_weight),
            "graph_final_edges",
        )
        degrees = None
        final_directed_count = None
        trials = []
        try:
            edge_summary = validate_edges(final_edges)
            final_directed_count = edge_summary["edge_count"] * 2
            endpoints = (
                final_edges.select(F.col("src").alias("product_id"))
                .unionByName(final_edges.select(F.col("dst").alias("product_id")))
                .distinct()
            )
            active_products = endpoints.count()
            degrees = weighted_degree(final_edges, vertices).persist(StorageLevel.MEMORY_AND_DISK)
            isolated = degrees.where("neighbor_count = 0").count()
            covered_facts = prior_baskets.join(endpoints, "product_id", "inner").count()
            degree_quantiles = degrees.approxQuantile("neighbor_count", [0.5, 0.9, 0.95, 0.99, 1.0], 0.001)
            weight_quantiles = final_edges.approxQuantile("weight", [0.5, 0.9, 0.95, 0.99, 1.0], 0.001)
            selected_trial = {
                "min_edge_weight": config.graph_min_edge_weight,
                "graph_scope": graph_scope,
                "vertex_count": vertex_count,
                **edge_summary,
                "directed_edge_count": final_directed_count,
                "active_product_count": active_products,
                "catalog_product_coverage": active_products / catalog_count if catalog_count else 0.0,
                "prior_fact_coverage": covered_facts / full_prior_count if full_prior_count else 0.0,
                "scope_product_coverage": active_products / vertex_count if vertex_count else 0.0,
                "isolated_vertices": isolated,
                "neighbor_count_quantiles": degree_quantiles,
                "edge_weight_quantiles": weight_quantiles,
                "runtime_ms": round((time.perf_counter() - trial_started) * 1000, 3),
                "status": "passed",
            }
            for threshold in thresholds:
                if threshold == config.graph_min_edge_weight:
                    trials.append(selected_trial)
                else:
                    ec = int(threshold_row[f"cnt_{threshold}"] or 0)
                    trials.append(
                        {
                            "min_edge_weight": threshold,
                            "graph_scope": graph_scope,
                            "vertex_count": vertex_count,
                            "edge_count": ec,
                            "directed_edge_count": ec * 2,
                            "min_weight": int(threshold_row[f"minw_{threshold}"] or 0) if ec else 0,
                            "max_weight": int(threshold_row[f"maxw_{threshold}"] or 0) if ec else 0,
                            "status": "passed",
                        }
                    )
        finally:
            if degrees is not None:
                degrees.unpersist(blocking=False)
            clear_job_group(spark.sparkContext)

        assert final_edges is not None and final_directed_count is not None
        cached.append(final_edges)
        spark.sparkContext.setJobGroup("module4.graph.final_metrics", "Module 4 final GraphFrames metrics", True)
        raw_metrics = stage_parquet(
            build_metrics(
                vertices,
                final_edges,
                config.graph_reset_probability,
                config.graph_max_iter,
                edge_partitions=max(96, config.shuffle_partitions * 4),
            ),
            "graph_raw_metrics",
        )
        cached.append(raw_metrics)
        validation = validate_metrics(raw_metrics, final_edges, vertices)
        validation.update(
            {
                "backend": "graphframes",
                "pagerank_semantics": "unweighted_topology_centrality",
                "degree_semantics": "co_purchase_count_weighted_degree",
                "reset_probability": config.graph_reset_probability,
                "max_iter": config.graph_max_iter,
                "directed_edge_count": final_directed_count,
                "graph_scope": graph_scope,
                "catalog_products": catalog_count,
                "catalog_scope_coverage": vertex_count / catalog_count if catalog_count else 0.0,
                "prior_facts_in_scope": prior_fact_count,
                "prior_facts_total": full_prior_count,
                "prior_fact_scope_coverage": prior_fact_count / full_prior_count if full_prior_count else 0.0,
                "raw_edge_count_at_weight_1": raw_edge_count,
                "basket_count": basket_count,
                "basket_size_quantiles": basket_quantiles,
                "pair_expansion_count": float(pair_expansion),
                "threshold_selection": "configured prior-only threshold; no official train signal used",
            }
        )
        metrics = stage_parquet(
            _attach_catalog_and_neighbors(
                spark, config, raw_metrics, final_edges, tables["products"]
            ),
            "graph_final_metrics",
        )
        top20 = {
            metric: [
                row.asDict()
                for row in metrics.orderBy(F.desc(metric), F.asc("product_id")).limit(20).collect()
            ]
            for metric in ("pagerank", "weighted_degree", "neighbor_count")
        }
        graph_runtime = round((time.perf_counter() - graph_started) * 1000, 3)
        final_edges.write.mode("overwrite").parquet(edges_path)
        metrics.write.mode("overwrite").parquet(metrics_path)
        hdfs_write_json(
            spark,
            meta_path,
            {**expected_graph_meta, "trials": trials, "validation": validation, "top20": top20},
            overwrite=True,
        )
        retain_metrics = True
        if retain_edges:
            cached.remove(final_edges)
        return {
            "trials": trials,
            "validation": validation,
            "top20": top20,
            "graph_version": graph_version,
            "mongo": {"published": False, "skipped": True},
            "metrics": metrics,
            **({"edges": final_edges} if retain_edges else {}),
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            "graph_runtime_ms": graph_runtime,
        }
    finally:
        clear_job_group(spark.sparkContext)
        for frame in reversed(cached):
            frame.unpersist(blocking=False)
        if not retain_metrics and metrics is not None:
            metrics.unpersist(blocking=False)
