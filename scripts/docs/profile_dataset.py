"""Profile existing cleaned data for teaching figures; never downloads or mutates inputs.

Run explicitly before building documents. Uses bounded fact batches and narrow numeric
accumulators; the retained receipt lets document builds work without the dataset.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq
import yaml

ROOT = Path(__file__).resolve().parents[2]


def digest(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def main() -> None:
    clean = ROOT / "data/clean"
    paths = sorted(clean.glob("*.parquet"))
    if len(paths) != 6:
        raise ValueError("Expected all six cleaned Parquet tables")
    config = yaml.safe_load((ROOT / "config/pipeline.yaml").read_text())
    batch_rows = config["synthesis"]["read_batch_rows"]
    catalog = pq.read_table(clean / "products.parquet", columns=["product_id"])["product_id"].to_numpy()
    orders = pq.read_table(clean / "orders.parquet", columns=["order_id", "user_id", "eval_set"])
    max_order = int(pc.max(orders["order_id"]).as_py())
    users = orders["user_id"].to_numpy()
    prior_mask = pc.equal(orders["eval_set"], "prior").to_numpy()
    per_user = np.bincount(users[prior_mask])
    per_user = per_user[per_user > 0]
    basket_sizes = np.zeros(max_order + 1, dtype=np.int32)
    product_counts = np.zeros(int(catalog.max()) + 1, dtype=np.int64)
    facts = pq.ParquetFile(clean / "order_products__prior.parquet")
    reorder_count = 0
    previous_order = -1
    boundary_keys = np.array([], dtype=np.int64)
    stride = len(product_counts)
    for batch in facts.iter_batches(batch_size=batch_rows, columns=["order_id", "product_id", "reordered"]):
        order = batch.column(0).to_numpy()
        product = batch.column(1).to_numpy()
        if int(order[0]) < previous_order or np.any(order[1:] < order[:-1]):
            raise ValueError("This profiling scan requires facts ordered by order_id for bounded key validation")
        keys = order.astype(np.int64) * stride + product
        if len(np.unique(keys)) != len(keys) or np.intersect1d(keys[order == previous_order], boundary_keys).size:
            raise ValueError("Duplicate order-product key in cleaned prior facts")
        last_keys = keys[order == order[-1]]
        boundary_keys = np.union1d(boundary_keys, last_keys) if int(order[-1]) == previous_order else last_keys
        previous_order = int(order[-1])
        np.add.at(basket_sizes, order, 1)
        product_counts += np.bincount(product, minlength=len(product_counts))
        reorder_count += int(pc.sum(pc.cast(batch.column(2), "int64")).as_py())
    sizes = basket_sizes[basket_sizes > 0].astype(np.int64)
    pairs = sizes * (sizes - 1) // 2
    if int(sizes.sum()) != facts.metadata.num_rows or len(sizes) != int(prior_mask.sum()):
        raise ValueError("Prior basket/fact conservation failed")
    ranked = np.sort(product_counts[catalog])[::-1]
    cumulative = ranked.cumsum()
    concentration = []
    for percent in range(101):
        count = int(np.ceil(len(catalog) * percent / 100))
        share = 0.0 if count == 0 else float(cumulative[count - 1] / facts.metadata.num_rows * 100)
        concentration.append({"catalog_percent": percent, "purchase_percent": share})
    groups = []
    for label, low, high in [("1-5", 1, 5), ("6-10", 6, 10), ("11-20", 11, 20),
                             ("21-40", 21, 40), ("41+", 41, int(sizes.max()))]:
        mask = (sizes >= low) & (sizes <= high)
        groups.append({"basket_size": label, "baskets": int(mask.sum()),
                       "item_rows": int(sizes[mask].sum()), "pair_occurrences": int(pairs[mask].sum())})
    receipt = {
        "classification": "MEASURED DATA PROFILE / FULL CLEANED PRIOR / NOT A RUNTIME BENCHMARK",
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "code_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "analysis_script_sha256": digest(Path(__file__)),
        "inputs": {p.name: {"rows": pq.ParquetFile(p).metadata.num_rows, "bytes": p.stat().st_size,
                            "sha256": digest(p)} for p in paths},
        "checks": {"unique_order_product_keys": True, "prior_order_and_fact_counts_reconciled": True},
        "prior_rows": facts.metadata.num_rows, "prior_baskets": len(sizes),
        "catalog_products": len(catalog), "active_prior_products": int(np.count_nonzero(ranked)),
        "reorder_count": reorder_count, "reorder_fraction": reorder_count / facts.metadata.num_rows,
        "basket_size": {"mean": float(sizes.mean()), "median": float(np.median(sizes)),
                        "p95": float(np.percentile(sizes, 95)), "p99": float(np.percentile(sizes, 99)),
                        "max": int(sizes.max())},
        "prior_orders_per_user": {"median": float(np.median(per_user)), "mean": float(per_user.mean())},
        "pair_occurrences_before_edge_aggregation": int(pairs.sum()),
        "product_concentration": concentration, "basket_groups": groups,
        "limitations": ["Descriptive prior-data profile, not recommendation accuracy or distributed runtime.",
                        "Pair occurrences are derived from validated distinct basket sizes, not distinct graph edges.",
                        "No future/train purchases enter these distributions."]}
    output = ROOT / "docs/assets/dataset-profile.json"
    output.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps({k: v for k, v in receipt.items() if k not in {"inputs", "product_concentration"}}, indent=2))


if __name__ == "__main__":
    main()
