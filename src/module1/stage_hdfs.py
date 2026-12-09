"""Module 1 - HDFS Landing Upload & Preflight.

Validates pre-cleaned Parquet tables and sorted synthesized interactions, then
uploads them concurrently over WebHDFS into transient HDFS ``/instacart/landing``
for atomic Spark Apache Iceberg table ingestion.

Usage:
  python -m src.module1.stage_hdfs
  python -m src.module1.stage_hdfs --feed data/synthesized/latest
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
from typing import Any

from hdfs import InsecureClient
import pyarrow.parquet as pq
import requests

DEFAULT_WEBHDFS_URL = "http://localhost:9870"
DEFAULT_HDFS_USER = "root"
HDFS_ROOT = "/instacart"

REPO_DATA_DIR = Path(__file__).resolve().parents[2] / "data"
CLEAN_DATA_DIR = REPO_DATA_DIR / "clean"

LANDING_FILES: list[tuple[str, str]] = [
    ("orders", "orders.parquet"),
    ("order_products_prior", "order_products__prior.parquet"),
    ("order_products_train", "order_products__train.parquet"),
    ("products", "products.parquet"),
    ("aisles", "aisles.parquet"),
    ("departments", "departments.parquet"),
]


def ensure_dirs(client: InsecureClient, path: str) -> None:
    client.makedirs(path)


def webhdfs_upload(
    hdfs_path: str,
    local_path: Path,
    webhdfs_url: str = DEFAULT_WEBHDFS_URL,
    user: str = DEFAULT_HDFS_USER,
    *,
    rewrite_datanode_to_localhost: bool = True,
) -> None:
    """Execute two-hop WebHDFS PUT with optional Docker datanode redirect rewrite."""
    url = f"{webhdfs_url}/webhdfs/v1{hdfs_path}?op=CREATE&overwrite=true&user.name={user}"
    r1 = requests.put(url, allow_redirects=False, timeout=30)
    if r1.status_code != 307:
        raise RuntimeError(f"WebHDFS CREATE failed ({r1.status_code}): {r1.text}")

    upload_url = r1.headers["Location"]
    if rewrite_datanode_to_localhost:
        upload_url = re.sub(r"https?://[^/:]+:(\d+)", r"http://localhost:\1", upload_url)

    with open(local_path, "rb") as fh:
        r2 = requests.put(upload_url, data=fh, timeout=600)
    if r2.status_code not in (200, 201):
        raise RuntimeError(f"WebHDFS upload failed ({r2.status_code}): {r2.text}")
    print(f"  [up ] {local_path.name} -> {hdfs_path}", flush=True)


def validate_clean_parquets(clean_dir: Path) -> None:
    """Verify every required curated Parquet file exists and has a valid footer."""
    for _, filename in LANDING_FILES:
        file_path = clean_dir / filename
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Missing cleaned Parquet file {file_path}. Run `python3 -m src.module1.clean` first."
            )
        try:
            meta = pq.ParquetFile(file_path).metadata
        except Exception as exc:
            raise ValueError(
                f"Cleaned Parquet file {file_path} is corrupted or incomplete ({exc}). "
                "Re-upload cleanly or re-run `python3 -m src.module1.clean`."
            ) from exc
        if meta.num_rows <= 0:
            raise ValueError(f"Cleaned Parquet file {file_path} is empty (0 rows).")


def validate_events_parquet(events_path: Path) -> int:
    """Verify synthesized events.parquet footer, row count, and synthetic_date column."""
    if not events_path.is_file():
        raise FileNotFoundError(
            f"Missing event feed Parquet {events_path}. Run `python3 -m src.module1.generate` first."
        )
    try:
        pf = pq.ParquetFile(events_path)
        num_rows = pf.metadata.num_rows
        cols = set(pf.schema_arrow.names)
    except Exception as exc:
        raise ValueError(f"Event feed Parquet {events_path} is unreadable ({exc}).") from exc
    if num_rows <= 0:
        raise ValueError(f"Event feed Parquet {events_path} is empty (0 rows).")
    if "synthetic_date" not in cols:
        raise ValueError(f"Event feed Parquet {events_path} is missing required 'synthetic_date' column.")
    return int(num_rows)


def stage_landing(
    client: InsecureClient,
    feed_dir: Path,
    webhdfs_url: str,
    user: str,
    *,
    clean_dir: Path = CLEAN_DATA_DIR,
    hdfs_root: str = HDFS_ROOT,
    rewrite_datanode_to_localhost: bool = True,
) -> dict[str, Any]:
    """Validate and upload all curated tables plus events.parquet into HDFS landing."""
    validate_clean_parquets(clean_dir)
    events_path = feed_dir / "events.parquet"
    event_rows = validate_events_parquet(events_path)

    landing_dir = f"{hdfs_root}/landing"
    for folder in (landing_dir, f"{hdfs_root}/warehouse", f"{hdfs_root}/models/als"):
        ensure_dirs(client, folder)

    uploads: list[tuple[str, Path]] = [
        (f"{landing_dir}/{filename}", clean_dir / filename)
        for _, filename in LANDING_FILES
    ]
    uploads.append((f"{landing_dir}/events.parquet", events_path))

    print(f"[landing] uploading {len(uploads)} Parquet tables concurrently to {landing_dir}", flush=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(
                webhdfs_upload,
                hdfs_target,
                local_file,
                webhdfs_url,
                user,
                rewrite_datanode_to_localhost=rewrite_datanode_to_localhost,
            )
            for hdfs_target, local_file in uploads
        ]
        for fut in futures:
            fut.result()

    return {"landing_dir": landing_dir, "files": len(uploads), "events_rows": event_rows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    default_feed_dir = REPO_DATA_DIR / "synthesized" / "latest"
    parser.add_argument("--feed", default=str(default_feed_dir))
    parser.add_argument("--webhdfs", default=DEFAULT_WEBHDFS_URL)
    parser.add_argument("--user", default=DEFAULT_HDFS_USER)
    parser.add_argument("--hdfs-root", default=HDFS_ROOT)
    parser.add_argument("--clean-dir", type=Path, default=CLEAN_DATA_DIR)
    parser.add_argument(
        "--rewrite-datanode-to-localhost",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Pass --no-rewrite-datanode-to-localhost when running inside Docker or Kubernetes.",
    )
    args = parser.parse_args(argv)
    if not args.hdfs_root.startswith("/") or args.hdfs_root == "/":
        parser.error("--hdfs-root must be an isolated non-root absolute HDFS path")

    client = InsecureClient(args.webhdfs, user=args.user)
    print(f"[hdfs ] {args.webhdfs} as {args.user}", flush=True)
    receipt = stage_landing(
        client,
        Path(args.feed),
        args.webhdfs,
        args.user,
        clean_dir=args.clean_dir,
        hdfs_root=args.hdfs_root,
        rewrite_datanode_to_localhost=args.rewrite_datanode_to_localhost,
    )
    print(f"[done ] landing ready: {receipt}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
