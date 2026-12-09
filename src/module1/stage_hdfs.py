"""Module 1 - Step 3: HDFS Staging Layout.

Deploys raw CSVs, curated Parquet tables, dimensions, partitioned interactions,
and schema placeholders to HDFS via WebHDFS.

Usage:
  python -m src.module1.stage_hdfs
  python -m src.module1.stage_hdfs --feed data/synthesized/scatter_1w
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import posixpath
import re
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import requests
from hdfs import InsecureClient

from ..common.runtime import file_sha256
from .partition_events import partition_events

DEFAULT_WEBHDFS_URL = "http://localhost:9870"
DEFAULT_HDFS_USER = "root"
HDFS_ROOT = "/instacart"

REPO_DATA_DIR = Path(__file__).resolve().parents[2] / "data"
RAW_DATA_DIR = REPO_DATA_DIR / "raw"
CLEAN_DATA_DIR = REPO_DATA_DIR / "clean"

RAW_TABLES = [
    ("orders", "orders.csv"),
    ("order_products_prior", "order_products__prior.csv"),
    ("order_products_train", "order_products__train.csv"),
    ("products", "products.csv"),
    ("aisles", "aisles.csv"),
    ("departments", "departments.csv"),
]

CURATED_TABLES = [
    ("orders", "orders.parquet"),
    ("order_products_prior", "order_products__prior.parquet"),
    ("order_products_train", "order_products__train.parquet"),
]

DIMENSION_TABLES = [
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
    """Execute two-hop WebHDFS PUT with Docker container redirect rewrite."""
    url = f"{webhdfs_url}/webhdfs/v1{hdfs_path}?op=CREATE&overwrite=true&user.name={user}"
    initial_response = requests.put(url, allow_redirects=False, timeout=30)
    if initial_response.status_code not in (301, 302, 307):
        raise RuntimeError(f"CREATE {hdfs_path}: HTTP {initial_response.status_code} {initial_response.text[:200]}")

    redirect_location = initial_response.headers["Location"]
    if rewrite_datanode_to_localhost:
        redirect_location = re.sub(r"//(datanode|namenode)(:[0-9]+)?", r"//localhost\2", redirect_location)
    with open(local_path, "rb") as stream:
        upload_response = requests.put(redirect_location, data=stream, timeout=3600)
    if upload_response.status_code >= 300:
        raise RuntimeError(f"PUT {hdfs_path}: HTTP {upload_response.status_code} {upload_response.text[:200]}")


def upload_file(
    client: InsecureClient, hdfs_path: str, local_path: Path, webhdfs_url: str, user: str,
    *, rewrite_datanode_to_localhost: bool = True,
) -> None:
    ensure_dirs(client, posixpath.dirname(hdfs_path))
    webhdfs_upload(
        hdfs_path, local_path, webhdfs_url, user,
        rewrite_datanode_to_localhost=rewrite_datanode_to_localhost,
    )
    print(f"  [up  ] {local_path.name} -> {hdfs_path}", flush=True)


def stage_raw(
    client: InsecureClient, webhdfs_url: str, user: str, *, raw_dir: Path = RAW_DATA_DIR, hdfs_root: str = HDFS_ROOT,
    rewrite_datanode_to_localhost: bool = True,
) -> None:
    print("[raw  ] uploading 6 original CSVs", flush=True)
    for table, filename in RAW_TABLES:
        upload_file(client, f"{hdfs_root}/raw/{table}/{filename}", raw_dir / filename, webhdfs_url, user,
                    rewrite_datanode_to_localhost=rewrite_datanode_to_localhost)


def validate_clean_parquets(clean_dir: Path = CLEAN_DATA_DIR) -> dict[str, dict[str, Any]]:
    """Validate all six cleaned Parquet files before starting any HDFS transfer."""
    sources: dict[str, dict[str, Any]] = {}
    for table, filename in CURATED_TABLES + DIMENSION_TABLES:
        file_path = clean_dir / filename
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Cleaned Parquet table {file_path} is missing; run `python3 -m src.module1.clean` first."
            )
        try:
            num_rows = int(pq.ParquetFile(file_path).metadata.num_rows)
        except Exception as exc:
            raise ValueError(
                f"Cleaned Parquet file {file_path} is corrupted or incomplete "
                f"({type(exc).__name__}: {exc}). Re-upload it cleanly or re-run `python3 -m src.module1.clean`."
            ) from exc
        if num_rows <= 0:
            raise ValueError(f"Cleaned Parquet file {file_path} is empty (0 rows).")
        sources[table] = {
            "rows": num_rows,
            "sha256": file_sha256(file_path),
        }
    return sources


def stage_curated(
    client: InsecureClient, webhdfs_url: str, user: str, *, clean_dir: Path = CLEAN_DATA_DIR, hdfs_root: str = HDFS_ROOT,
    rewrite_datanode_to_localhost: bool = True,
) -> None:
    print("[curated] validating local cleaned parquet tables", flush=True)
    sources = validate_clean_parquets(clean_dir)
    print("[curated] uploading cleaned parquet tables", flush=True)
    for table, filename in CURATED_TABLES:
        upload_file(client, f"{hdfs_root}/curated/{table}/{filename}", clean_dir / filename, webhdfs_url, user,
                    rewrite_datanode_to_localhost=rewrite_datanode_to_localhost)
    for table, filename in DIMENSION_TABLES:
        upload_file(client, f"{hdfs_root}/curated/dimensions/{table}/{filename}", clean_dir / filename, webhdfs_url, user,
                    rewrite_datanode_to_localhost=rewrite_datanode_to_localhost)

    with tempfile.TemporaryDirectory(prefix="hdfs_sources_") as temporary_dir:
        manifest_path = Path(temporary_dir) / "_sources.json"
        manifest_path.write_text(json.dumps(sources, indent=2), encoding="utf-8")
        upload_file(client, f"{hdfs_root}/curated/_sources.json", manifest_path, webhdfs_url, user,
                    rewrite_datanode_to_localhost=rewrite_datanode_to_localhost)


def stage_interactions(
    client: InsecureClient, feed_dir: Path, webhdfs_url: str, user: str, *, hdfs_root: str = HDFS_ROOT,
    rewrite_datanode_to_localhost: bool = True,
) -> None:
    target_path = f"{hdfs_root}/curated/interactions"
    transaction_id = uuid.uuid4().hex
    staging_path = f"{target_path}.__staging_{transaction_id}"
    backup_path = f"{target_path}.__backup_{transaction_id}"
    temp_dir = Path(tempfile.mkdtemp(prefix="hdfs_interactions_"))
    target_backed_up = False
    try:
        receipt = partition_events(feed_dir / "events.parquet", temp_dir)
        print(f"[interactions] validated {receipt['local_rows']:,} rows in {receipt['files']} files")
        files_to_upload = sorted(temp_dir.rglob("*.parquet")) + [temp_dir / "_handoff.json"]
        upload_targets = [
            (file_path, f"{staging_path}/{file_path.relative_to(temp_dir).as_posix()}")
            for file_path in files_to_upload
        ]
        for parent in sorted({posixpath.dirname(hdfs_path) for _, hdfs_path in upload_targets}):
            ensure_dirs(client, parent)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [
                pool.submit(
                    webhdfs_upload,
                    hdfs_path,
                    file_path,
                    webhdfs_url,
                    user,
                    rewrite_datanode_to_localhost=rewrite_datanode_to_localhost,
                )
                for file_path, hdfs_path in upload_targets
            ]
            for future in futures:
                future.result()
        for file_path, hdfs_path in upload_targets:
            print(f"  [up  ] {file_path.name} -> {hdfs_path}", flush=True)

        if client.status(target_path, strict=False) is not None:
            client.rename(target_path, backup_path)
            target_backed_up = True
        client.rename(staging_path, target_path)
        if target_backed_up:
            try:
                client.delete(backup_path, recursive=True)
            except Exception as cleanup_error:
                print(
                    f"[warn ] could not remove replaced backup path {backup_path}: {cleanup_error}",
                    flush=True,
                )
        print(f"[done] {target_path}: source/local rows = {receipt['source_rows']:,}")
    except Exception:
        # A failed promotion must restore the last complete target. HDFS rename
        # is atomic, so the backup remains a complete snapshot throughout the
        # staging-to-target swap.
        if target_backed_up:
            try:
                if client.status(target_path, strict=False) is not None:
                    client.delete(target_path, recursive=True)
                client.rename(backup_path, target_path)
                target_backed_up = False
                print(f"[rollback] restored {target_path}", flush=True)
            except Exception as rollback_error:
                print(
                    f"[warn ] could not restore backup {backup_path}: {rollback_error}",
                    flush=True,
                )
        try:
            client.delete(staging_path, recursive=True)
            print(f"[clean] removed failed staging path {staging_path}", flush=True)
        except Exception as cleanup_error:
            print(
                f"[warn ] could not remove failed staging path {staging_path}: {cleanup_error}",
                flush=True,
            )
        raise
    finally:
        shutil.rmtree(temp_dir)


def stage_places(client: InsecureClient, *, hdfs_root: str = HDFS_ROOT) -> None:
    for path in (
        f"{hdfs_root}/features/user_features",
        f"{hdfs_root}/features/als_interactions",
        f"{hdfs_root}/models/als",
    ):
        ensure_dirs(client, path)
    print("[place] features, models/als directory tree created", flush=True)


def print_tree(client: InsecureClient, path: str, depth: int = 0) -> None:
    status = client.status(path, strict=False)
    if not status or status["type"] == "FILE":
        return
    for name in client.list(path):
        full_path = f"{path}/{name}"
        print("  " * depth + f"- {name}", flush=True)
        print_tree(client, full_path, depth + 1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    default_feed_dir = REPO_DATA_DIR / "synthesized" / "latest"
    parser.add_argument("--feed", default=str(default_feed_dir))
    parser.add_argument("--webhdfs", default=DEFAULT_WEBHDFS_URL)
    parser.add_argument("--user", default=DEFAULT_HDFS_USER)
    parser.add_argument("--hdfs-root", default=HDFS_ROOT)
    parser.add_argument("--raw-dir", type=Path, default=RAW_DATA_DIR)
    parser.add_argument("--clean-dir", type=Path, default=CLEAN_DATA_DIR)
    parser.add_argument(
        "--rewrite-datanode-to-localhost", action=argparse.BooleanOptionalAction, default=True,
        help="Pass --no-rewrite-datanode-to-localhost when running in Kubernetes.",
    )
    parser.add_argument(
        "--curated-only", action="store_true",
        help="Upload only pre-cleaned Parquet tables, workspace directories, and partitioned interactions (skip raw CSVs).",
    )
    args = parser.parse_args(argv)
    if not args.hdfs_root.startswith("/") or args.hdfs_root == "/":
        parser.error("--hdfs-root must be an isolated non-root absolute HDFS path")

    client = InsecureClient(args.webhdfs, user=args.user)
    print(f"[hdfs ] {args.webhdfs} as {args.user}", flush=True)

    if not args.curated_only:
        stage_raw(client, args.webhdfs, args.user, raw_dir=args.raw_dir, hdfs_root=args.hdfs_root,
                  rewrite_datanode_to_localhost=args.rewrite_datanode_to_localhost)
    stage_curated(client, args.webhdfs, args.user, clean_dir=args.clean_dir, hdfs_root=args.hdfs_root,
                  rewrite_datanode_to_localhost=args.rewrite_datanode_to_localhost)
    stage_places(client, hdfs_root=args.hdfs_root)
    stage_interactions(client, Path(args.feed), args.webhdfs, args.user, hdfs_root=args.hdfs_root,
                       rewrite_datanode_to_localhost=args.rewrite_datanode_to_localhost)

    print("[done ] layout:", flush=True)
    print_tree(client, args.hdfs_root)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
