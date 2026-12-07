"""Shared primitives, run identity, data inspection, fixture seeding, secrets, and HDFS bootstrap."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import subprocess
from typing import Any, Mapping, Protocol, Sequence
from urllib.parse import quote

from src.common.runtime import redact_sensitive_text, sha256_json


RUN_ID_PATTERN = re.compile(r"[0-9a-f]{12}\Z")
OWNER_LABEL = "it4931.instacart.edu/owner"
RUN_LABEL = "it4931.instacart.edu/run-id"
MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
OWNER_VALUE = "instacart-market-basket-analysis"
MANAGED_BY_VALUE = "it4931-k8s-demo"
PROTECTED_NAMESPACES = frozenset({"default", "kube-system", "kube-public", "kube-node-lease"})

PIPELINE_STEPS = ("input", "module1", "module2", "module4", "replay", "hybrid")
PIPELINE_CLAIMS: dict[str, str] = {
    "it4931-hdfs-namenode": "1Gi",
    "it4931-hdfs-datanode": "16Gi",
    "it4931-kafka-data": "4Gi",
    "it4931-pipeline-data": "16Gi",
    "it4931-pipeline-checkpoints": "2Gi",
}
PIPELINE_STORAGE_BUDGET = "41Gi"
DEMO_DATABASE_PREFIX = "module4d_demo_"
TREND_SOURCE_NAMESPACE = "instacart-k8s-demo-v1"
PIPELINE_HDFS_USER = "k8spipeline"
FULL_PIPELINE_CLAIM_BYTES = 16 * 1024**3
FULL_PIPELINE_RESERVE_BYTES = 2 * 1024**3
FULL_PIPELINE_WORKING_SET_MULTIPLIER = 3
FULL_INPUT_MAX_BYTES = 4 * 1024**3

REQUIRED_HEADERS = {
    "orders.csv": ("order_id", "user_id", "eval_set", "order_number", "order_dow", "order_hour_of_day", "days_since_prior_order"),
    "order_products__prior.csv": ("order_id", "product_id", "add_to_cart_order", "reordered"),
    "order_products__train.csv": ("order_id", "product_id", "add_to_cart_order", "reordered"),
    "products.csv": ("product_id", "product_name", "aisle_id", "department_id"),
    "aisles.csv": ("aisle_id", "aisle"),
    "departments.csv": ("department_id", "department"),
}
FIXTURE_USERS = 12


class PipelineError(RuntimeError):
    """Pipeline plan, identity, manifest, or execution failure."""


class OwnershipError(ValueError):
    """Run identity or target namespace/context ownership validation error."""


class InputReceiptError(ValueError):
    """Input directory does not contain six valid Instacart CSV files."""


def demo_database(run_id: str) -> str:
    return f"{DEMO_DATABASE_PREFIX}{run_id}"


def pipeline_job_name(step: str, run_id: str) -> str:
    return f"it4931-{step}-{run_id}"


def acceptance_job_name(run_id: str) -> str:
    return f"it4931-acceptance-{run_id}"


def als_model_version(run_id: str) -> str:
    return f"als-k8s-{run_id}"


def graph_version(run_id: str) -> str:
    return f"graph-k8s-{run_id}"


def redact_secrets(value: str) -> str:
    return redact_sensitive_text(value)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json_atomic(
    path: Path,
    payload: Mapping[str, Any],
    *,
    mode: int = 0o600,
    replace: bool = False,
) -> None:
    if path.is_symlink() or (path.exists() and not replace):
        raise FileExistsError(f"refusing to overwrite {path}")
    temporary = path.with_name(f".{path.name}.tmp")
    if temporary.exists() or temporary.is_symlink():
        raise FileExistsError(f"temporary path {temporary} already exists")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(payload, stream, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        if os.name != "nt":
            temporary.chmod(mode)
        temporary.replace(path)
    except OSError:
        temporary.unlink(missing_ok=True)
        raise


def read_json_object(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError(f"{path} is missing or is a symbolic link")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return value


def validate_full_data_storage_budget(input_bytes: int) -> int:
    if type(input_bytes) is not int or input_bytes <= 0:
        raise PipelineError("full-data input byte count must be a positive integer")
    projected = input_bytes * FULL_PIPELINE_WORKING_SET_MULTIPLIER + FULL_PIPELINE_RESERVE_BYTES
    if input_bytes > FULL_INPUT_MAX_BYTES or projected > FULL_PIPELINE_CLAIM_BYTES:
        maximum = min(
            FULL_INPUT_MAX_BYTES,
            (FULL_PIPELINE_CLAIM_BYTES - FULL_PIPELINE_RESERVE_BYTES) // FULL_PIPELINE_WORKING_SET_MULTIPLIER,
        )
        raise PipelineError(
            f"full-data inputs exceed the run-PVC budget; maximum raw input is {maximum // 1024**3} GiB"
        )
    return projected


@dataclass(frozen=True, slots=True)
class RunIdentity:
    """Deterministic run-scoped namespace and Kubernetes ownership labels."""

    run_id: str
    context: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.run_id, str) or not RUN_ID_PATTERN.fullmatch(self.run_id):
            raise OwnershipError("run_id must be exactly 12 lowercase hexadecimal characters")

    @classmethod
    def generate(cls, *, context: str | None = None) -> "RunIdentity":
        return cls(secrets.token_hex(6), context=context)

    @property
    def namespace(self) -> str:
        ns = f"it4931-k8s-{self.run_id}"
        if ns in PROTECTED_NAMESPACES:
            raise OwnershipError("namespace cannot be a protected system namespace")
        return ns

    @property
    def kube_context(self) -> str | None:
        return self.context

    @property
    def labels(self) -> dict[str, str]:
        return {
            OWNER_LABEL: OWNER_VALUE,
            RUN_LABEL: self.run_id,
            MANAGED_BY_LABEL: MANAGED_BY_VALUE,
        }


@dataclass(frozen=True, slots=True)
class CommandResult:
    returncode: int
    stdout: str
    stderr: str = ""


class CommandExecutor(Protocol):
    def run(self, argv: Sequence[str], *, timeout: int, input_text: str | None = None) -> CommandResult: ...


class SubprocessExecutor:
    """Shell-free executor returning stdout/stderr safely."""

    def run(self, argv: Sequence[str], *, timeout: int, input_text: str | None = None) -> CommandResult:
        if not isinstance(argv, Sequence) or isinstance(argv, (str, bytes)) or not argv:
            raise PipelineError("command must be a non-empty argument sequence")
        if any(not isinstance(part, str) or "\x00" in part for part in argv):
            raise PipelineError("command arguments are invalid")
        if type(timeout) is not int or not 1 <= timeout <= 65_430:
            raise PipelineError("command timeout must be between 1 and 65430 seconds")
        try:
            result = subprocess.run(
                list(argv), input=input_text, check=False, capture_output=True, text=True, timeout=timeout, shell=False
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise PipelineError(f"command failed ({type(exc).__name__})") from exc
        return CommandResult(result.returncode, result.stdout, result.stderr)


def kubectl(identity: RunIdentity, *arguments: str) -> list[str]:
    if not isinstance(identity, RunIdentity):
        raise OwnershipError("a validated RunIdentity is required")
    if not arguments or any(not isinstance(v, str) or not v or "\x00" in v for v in arguments):
        raise OwnershipError("kubectl arguments must be non-empty strings")
    prefix = ["kubectl", "--context", identity.kube_context] if identity.kube_context else ["kubectl"]
    return [*prefix, *arguments]


def checked(executor: CommandExecutor, argv: Sequence[str], *, timeout: int = 30) -> CommandResult:
    result = executor.run(argv, timeout=timeout)
    if result.returncode != 0:
        raise PipelineError(f"{Path(argv[0]).name} exited with status {result.returncode}")
    return result


def json_output(result: CommandResult, description: str) -> Any:
    try:
        return json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        raise PipelineError(f"{description} did not return valid JSON") from exc


def measure_host_capacity(*, disk_path: Path | str = ".") -> dict[str, Any]:
    """Measure standard portable runtime CPU, RAM, and free disk capacity."""
    disk = shutil.disk_usage(disk_path)
    memory_gib = None
    if os.name == "posix":
        try:
            pages = os.sysconf("SC_PHYS_PAGES")
            page_size = os.sysconf("SC_PAGE_SIZE")
            if pages > 0 and page_size > 0:
                memory_gib = round((pages * page_size) / (1024**3), 3)
        except (ValueError, OSError):
            pass
    return {
        "cpu_cores": os.cpu_count(),
        "memory_gib": memory_gib,
        "free_disk_gib": round(disk.free / (1024**3), 3),
        "host_os": platform.platform(),
        "architecture": platform.machine().lower(),
        "measured_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def validate_host_capacity(capacity: Mapping[str, Any]) -> None:
    from .config import get_capacity_reserve

    reserve = get_capacity_reserve()
    checks = (("cpu_cores", reserve["cpu_cores"]), ("free_disk_gib", reserve["free_disk_gib"]))
    if capacity.get("memory_gib") is not None:
        checks = (*checks, ("memory_gib", reserve["memory_gib"]))
    for field_name, minimum in checks:
        val = capacity.get(field_name)
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < minimum:
            raise PipelineError(f"host {field_name} ({val}) is below reserve ({minimum})")


def source_manifest_digest(records: Mapping[str, Any]) -> str:
    return sha256_json({name: record["sha256"] for name, record in sorted(records.items())})


def inspect_input_directory(directory: Path | str) -> dict[str, Any]:
    """Verify exact six Instacart CSV filenames, headers, and digests."""
    root = Path(directory)
    if root.is_symlink() or not root.is_dir():
        raise InputReceiptError("input path must be a non-symlink directory")
    actual = {path.name for path in root.iterdir() if not path.name.startswith(".")}
    if actual != set(REQUIRED_HEADERS):
        raise InputReceiptError(f"input directory must contain exact six CSV files; got {sorted(actual)}")

    records = {}
    for name, expected_header in REQUIRED_HEADERS.items():
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise InputReceiptError(f"{name} must be a regular file")
        digest = sha256_file(path)
        try:
            with path.open("r", encoding="utf-8-sig", newline="") as stream:
                rows = csv.reader(stream)
                header = tuple(next(rows))
                if header != expected_header:
                    raise InputReceiptError(f"{name} header mismatch")
                row_count = 0
                for row_count, row in enumerate(rows, start=1):
                    if len(row) != len(expected_header):
                        raise InputReceiptError(f"{name} row {row_count + 1} has wrong column count")
        except (OSError, UnicodeError, csv.Error, StopIteration) as exc:
            raise InputReceiptError(f"{name} could not be read as CSV") from exc
        records[name] = {"rows": row_count, "bytes": path.stat().st_size, "sha256": digest}
    return {
        "schema_version": 1,
        "file_count": len(records),
        "total_bytes": sum(item["bytes"] for item in records.values()),
        "files": records,
        "manifest_sha256": source_manifest_digest(records),
    }


def write_fixture(directory: Path | str) -> dict[str, Any]:
    """Create 12 synthetic users and a complete relational six-CSV fixture."""
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    contents: dict[str, list[list[object]]] = {
        "orders.csv": [],
        "order_products__prior.csv": [],
        "order_products__train.csv": [],
        "products.csv": [
            [1, "Fixture oat milk", 1, 1],
            [2, "Fixture yogurt", 2, 1],
            [3, "Fixture bananas", 3, 2],
            [4, "Fixture berries", 4, 2],
        ],
        "aisles.csv": [[1, "fixture dairy"], [2, "fixture cultured dairy"], [3, "fixture fruit"], [4, "fixture berries"]],
        "departments.csv": [[1, "fixture dairy"], [2, "fixture produce"]],
    }
    for user_id in range(1, FIXTURE_USERS + 1):
        for order_number in range(1, 5):
            order_id = user_id * 10 + order_number
            eval_set = "train" if order_number == 4 else "prior"
            day = ((order_number - 1) * 2) % 7
            gap = "" if order_number == 1 else "2"
            contents["orders.csv"].append([order_id, user_id, eval_set, order_number, day, 7 + order_number, gap])
            if order_number == 1:
                products = (1, 2)
            elif order_number == 2:
                products = (1, 4 if user_id <= FIXTURE_USERS // 2 else 3)
            elif order_number == 3:
                products = (1, 2 if user_id <= FIXTURE_USERS // 2 else 4)
            else:
                products = (3, 4)
            target = contents["order_products__train.csv"] if eval_set == "train" else contents["order_products__prior.csv"]
            for pos, product_id in enumerate(products, start=1):
                target.append([order_id, product_id, pos, int(order_number > 1 and product_id in (1, 2, 3))])

    for name, rows in contents.items():
        buf = io.StringIO(newline="")
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow(REQUIRED_HEADERS[name])
        writer.writerows(rows)
        expected = buf.getvalue().encode("utf-8")
        path = root / name
        if path.exists():
            if path.is_symlink() or not path.is_file() or path.read_bytes() != expected:
                raise FileExistsError(f"existing {name} conflicts with deterministic fixture")
        else:
            path.write_bytes(expected)
    return {
        "scope": "synthetic_fixture",
        "provenance": "Deterministic six-file fixture for bounded Kubernetes runs.",
        "users": FIXTURE_USERS,
    }


@dataclass(frozen=True, slots=True, repr=False)
class MongoSecretBundle:
    run_id: str
    _items: tuple[dict[str, Any], ...] = field(repr=False)

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(item["metadata"]["name"] for item in self._items)

    def kubernetes_list_payload(self) -> str:
        return json.dumps({"apiVersion": "v1", "kind": "List", "items": self._items}, separators=(",", ":"))


def build_mongo_secret_bundle(identity: RunIdentity) -> MongoSecretBundle:
    database = demo_database(identity.run_id)
    admin_user, read_user, pub_user = f"root_{identity.run_id}", f"api_read_{identity.run_id}", f"publisher_{identity.run_id}"
    admin_pw, read_pw, pub_pw = secrets.token_urlsafe(32), secrets.token_urlsafe(32), secrets.token_urlsafe(32)

    def uri(u: str, p: str) -> str:
        return f"mongodb://{quote(u, safe='')}:{quote(p, safe='')}@module4d-mongo:27017/{database}?authSource={database}"

    def secret(name: str, values: dict[str, str]) -> dict[str, Any]:
        return {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": name, "namespace": identity.namespace, "labels": identity.labels},
            "type": "Opaque",
            "immutable": True,
            "stringData": values,
        }

    return MongoSecretBundle(
        identity.run_id,
        (
            secret("module4d-mongo-admin", {"username": admin_user, "password": admin_pw}),
            secret(
                "module4d-mongo-accounts",
                {"read-username": read_user, "read-password": read_pw, "publisher-username": pub_user, "publisher-password": pub_pw},
            ),
            secret("module4d-api-readonly", {"mongodb-uri": uri(read_user, read_pw)}),
            secret("module4d-mongo-publisher", {"mongodb-uri": uri(pub_user, pub_pw)}),
        ),
    )


def apply_mongo_secret_bundle(executor: CommandExecutor, identity: RunIdentity, bundle: MongoSecretBundle, *, timeout: int = 30) -> dict[str, Any]:
    if bundle.run_id != identity.run_id:
        raise PipelineError("MongoDB Secret bundle does not match run identity")
    result = executor.run(
        kubectl(identity, "--namespace", identity.namespace, "apply", "-f", "-"),
        timeout=timeout,
        input_text=bundle.kubernetes_list_payload(),
    )
    if result.returncode != 0:
        raise PipelineError(f"kubectl exited with {result.returncode} applying Secrets")
    return {"status": "applied", "namespace": identity.namespace, "secret_names": bundle.names}


def bootstrap_hdfs(executor: CommandExecutor, identity: RunIdentity) -> dict[str, str]:
    root = f"/instacart/{identity.run_id}"
    prefix = kubectl(identity, "--namespace", identity.namespace, "exec", "statefulset/hdfs-namenode", "--")
    checked(executor, [*prefix, "hdfs", "dfsadmin", "-safemode", "wait"], timeout=300)
    checked(executor, [*prefix, "hdfs", "dfs", "-mkdir", "-p", "/instacart"], timeout=60)
    checked(executor, [*prefix, "hdfs", "dfs", "-mkdir", root], timeout=60)
    checked(executor, [*prefix, "hdfs", "dfs", "-chown", PIPELINE_HDFS_USER, root], timeout=60)
    checked(executor, [*prefix, "hdfs", "dfs", "-chmod", "750", root], timeout=60)
    return {"root": root, "owner": PIPELINE_HDFS_USER, "permission": "750"}
