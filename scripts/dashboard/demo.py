"""Start or stop a Module 4D Web Control Room demo (fixture UI or full live Spark/Kafka stack)."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "deploy" / "dashboard" / "compose.demo.yaml"
RUN_ID_PATTERN = re.compile(r"[a-f0-9]{12}\Z")
TASK_IMAGES = ("instacart-module4d-demo-api",)
LIVE_STREAM_CONTAINER = "instacart-stream-live"
LIVE_WEB_CONTAINER = "instacart-web-live"
LIVE_API_IMAGE = "instacart-module4d-api:live"

#: The demo's environment variables, cleared before a start so an inherited
#: value can never steer a new run.
DEMO_VARIABLES = (
    "MODULE4D_DEMO_TAG",
    "MODULE4D_DEMO_DATABASE",
    "MODULE4D_DEMO_ROOT_PASSWORD",
    "MODULE4D_DEMO_READONLY_USERNAME",
    "MODULE4D_DEMO_READONLY_PASSWORD",
    "MODULE4D_DEMO_TREND_NAMESPACE",
    "MODULE4D_DEMO_API_HOST_PORT",
)


class DemoError(RuntimeError):
    """A demo step could not complete."""


def env_file_for(run_id: str) -> Path:
    """Return the private environment file that owns one run."""
    return Path(tempfile.gettempdir()) / f"module4d-demo-{run_id}.env"


def project_for(run_id: str) -> str:
    """Return the Compose project name that owns one run."""
    return f"module4d-demo-{run_id}"


def compose_command(run_id: str, env_file: Path | None = None) -> list[str]:
    """Return the Compose invocation for one run."""
    actual_env = env_file or env_file_for(run_id)
    return [
        "docker",
        "compose",
        "--project-name",
        project_for(run_id),
        "--env-file",
        str(actual_env),
        "-f",
        str(COMPOSE_FILE),
    ]


def run(command: list[str], *, capture: bool = False) -> subprocess.CompletedProcess:
    """Run a command and fail with its output when it does not succeed."""
    result = subprocess.run(
        command,
        cwd=ROOT,
        check=False,
        capture_output=capture,
        text=True,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise DemoError(
            f"`{' '.join(command[:6])}` failed with exit code {result.returncode}: {detail[:400]}"
        )
    return result


def read_tag(env_file: Path) -> str:
    """Return the image tag recorded in the private environment file."""
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if line.startswith("MODULE4D_DEMO_TAG="):
            return line.split("=", 1)[1]
    raise DemoError("the private environment file does not record a demo tag")


def create_environment_file(path: Path) -> None:
    """Write the private environment file that owns one demo run.

    The file is created with owner-only permissions and never overwritten.
    """
    tag = uuid.uuid4().hex[:12]
    values = {
        "MODULE4D_DEMO_TAG": tag,
        "MODULE4D_DEMO_DATABASE": f"module4d_demo_{tag}",
        "MODULE4D_DEMO_ROOT_PASSWORD": secrets.token_hex(32),
        "MODULE4D_DEMO_READONLY_USERNAME": "module4d_reader",
        "MODULE4D_DEMO_READONLY_PASSWORD": secrets.token_hex(32),
        "MODULE4D_DEMO_TREND_NAMESPACE": "module4d-demo",
        "MODULE4D_DEMO_API_HOST_PORT": "18000",
    }
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.writelines(f"{key}={value}\n" for key, value in values.items())
    if os.name != "nt":
        path.chmod(0o600)


def stop_demo(run_id: str, env_file: Path | None = None) -> None:
    """Stop the demo, remove its images and delete its private file."""
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise DemoError("run ID must be exactly 12 lowercase hexadecimal characters")
    actual_env = env_file or env_file_for(run_id)
    if not actual_env.is_file():
        raise DemoError(f"no private environment file exists for demo run {run_id}")
    try:
        run(compose_command(run_id, actual_env) + ["down", "--remove-orphans"])
    except DemoError as exc:
        raise DemoError(f"could not stop demo {run_id}; keeping its private file: {exc}") from exc
    tag = read_tag(actual_env)
    if not RUN_ID_PATTERN.fullmatch(tag):
        raise DemoError("the private environment file has an invalid image tag; keeping it")
    for name in TASK_IMAGES:
        inspect = subprocess.run(
            ["docker", "image", "inspect", f"{name}:{tag}"],
            check=False,
            capture_output=True,
        )
        if inspect.returncode == 0:
            remove = subprocess.run(
                ["docker", "image", "rm", "--force", f"{name}:{tag}"],
                check=False,
                capture_output=True,
            )
            if remove.returncode != 0:
                raise DemoError(f"could not remove the task-owned image {name}:{tag}")
    actual_env.unlink(missing_ok=True)
    print(f"Stopped and removed the task-owned demo {run_id}; tmpfs data was discarded.")


def start_demo(run_id: str | None = None, env_file: Path | None = None) -> str:
    """Start a complete demo session and return its run identifier."""
    for name in DEMO_VARIABLES:
        os.environ.pop(name, None)
    run_id = run_id or uuid.uuid4().hex[:12]
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise DemoError("run ID must be exactly 12 lowercase hexadecimal characters")
    env_file = env_file or env_file_for(run_id)
    env_file.unlink(missing_ok=True)
    try:
        create_environment_file(env_file)
        if os.name != "nt":
            env_file.chmod(0o600)
        compose = compose_command(run_id, env_file)
        run(compose + ["config", "--quiet"])
        run(compose + ["build", "module4d-api"])
        run(compose + ["up", "-d", "module4d-mongo"])
        run(compose + ["run", "--rm", "fixture"])
        run(compose + ["up", "-d", "module4d-api"])
        run(compose + ["run", "--rm", "validator"])
    except Exception:
        print(f"Demo startup failed; cleaning only the task-owned run {run_id}.", file=sys.stderr)
        try:
            stop_demo(run_id, env_file)
        except DemoError:
            pass
        raise

    ports = {}
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, _, value = line.partition("=")
            ports[key] = value
    api_port = ports.get("MODULE4D_DEMO_API_HOST_PORT", "18000")
    print(f"Module 4D Control Room is available at http://127.0.0.1:{api_port}/")
    print(f"API health: http://127.0.0.1:{api_port}/health")
    print(f"Run ID: {run_id}")
    print(f"Stop and discard the demo with: python scripts/dashboard/demo.py down {run_id}")
    return run_id


def _load_live_profile() -> tuple[dict[str, object], dict[str, object], dict[str, object]]:
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from src.common.runtime import config_section, read_yaml_mapping

    root_cfg = read_yaml_mapping(ROOT / "config" / "pipeline.yaml")
    return (
        config_section(root_cfg, "profiles", "live_calibrated"),
        config_section(root_cfg, "streaming"),
        config_section(root_cfg, "models", "als"),
    )


def _prepare_live_slice(users: int, scatter_weeks: int) -> Path:
    """Build a proportional train+test cohort slice (matching full 63.6%/36.4% split) for HDFS staging."""
    import numpy as np
    import pandas as pd

    clean_src = ROOT / "data" / "clean"
    if not (clean_src / "orders.parquet").is_file():
        raise DemoError(
            "data/clean/orders.parquet not found; run `python -m src.module1.clean` first or use `demo.py up` for synthetic fixture UI."
        )
    out_root = ROOT / "data" / "synthesized" / f"demo_calibrated_{users}"
    clean_dst = out_root / "clean"
    feed_dst = out_root / "feed"
    if clean_dst.exists():
        shutil.rmtree(clean_dst)
    if feed_dst.exists():
        shutil.rmtree(feed_dst)
    clean_dst.mkdir(parents=True, exist_ok=True)

    orders = pd.read_parquet(clean_src / "orders.parquet")
    all_users = np.sort(orders["user_id"].unique())
    sampled = np.sort(np.random.default_rng(42).choice(all_users, size=min(users, len(all_users)), replace=False))
    user_set = set(sampled.tolist())
    sub_orders = orders[orders["user_id"].isin(user_set) & orders["eval_set"].isin(["prior", "train", "test"])].copy()
    sub_orders.to_parquet(clean_dst / "orders.parquet", index=False)

    prior_oids = set(sub_orders.loc[sub_orders["eval_set"] == "prior", "order_id"].tolist())
    train_oids = set(sub_orders.loc[sub_orders["eval_set"] == "train", "order_id"].tolist())
    prior = pd.read_parquet(clean_src / "order_products__prior.parquet")
    prior[prior["order_id"].isin(prior_oids)].to_parquet(clean_dst / "order_products__prior.parquet", index=False)
    train = pd.read_parquet(clean_src / "order_products__train.parquet")
    train[train["order_id"].isin(train_oids)].to_parquet(clean_dst / "order_products__train.parquet", index=False)
    for dim in ("products.parquet", "aisles.parquet", "departments.parquet"):
        shutil.copy2(clean_src / dim, clean_dst / dim)

    run(
        [
            sys.executable, "-m", "src.module1.generate",
            "--data-dir", str(clean_dst),
            "--output-dir", str(feed_dst),
            "--scatter-weeks", str(scatter_weeks),
            "--limit-users", str(users),
            "--batch-users", str(min(users, 20000)),
        ]
    )
    return out_root


def _active_run_is_ready(expected_run_id: str) -> bool:
    check = subprocess.run(
        [
            "docker", "compose", "exec", "-T", "mongodb", "mongosh", "--quiet", "instacart", "--eval",
            (
                f"const d = db.module4_snapshot_readiness.findOne({{_id:'active'}}); "
                f"print(d && d.ready === true && d.run_id === '{expected_run_id}' ? 'READY' : 'MISSING');"
            ),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return check.returncode == 0 and "READY" in check.stdout


def start_live_demo(*, rebuild: bool = False) -> None:
    """Start the complete live Docker Compose stack driven by config/pipeline.yaml profiles.live_calibrated."""
    profile, streaming_cfg, als_cfg = _load_live_profile()
    users = int(profile["limit_users"])
    scatter_weeks = int(profile["scatter_weeks"])
    min_support = int(profile["min_support"])
    pilot_users = int(profile["pilot_users"])
    graph_min_edge = int(profile["graph_min_edge_weight"])
    shuffle_parts = int(profile["shuffle_partitions"])
    als_blocks = int(profile["als_blocks"])
    max_trials = int(als_cfg["max_trials"])
    kafka_partitions = int(streaming_cfg.get("kafka_partitions", 4))
    state_provider = str(streaming_cfg.get("state_store_provider", "rocksdb"))
    run_id = "live-calibrated-v1"
    port = 18000

    stop_live_demo(down_compose=False)
    slice_root: Path | None = None
    try:
        run(["docker", "compose", "build", "spark-master"])
        run(["docker", "build", "--target", "api", "-t", LIVE_API_IMAGE, "."])
        run(["docker", "compose", "up", "-d", "--wait", "kafka", "namenode", "datanode", "spark-master", "spark-worker", "spark-worker-2", "mongodb"])

        need_batch = rebuild or not _active_run_is_ready(run_id)
        if need_batch:
            slice_root = _prepare_live_slice(users, scatter_weeks)
            run(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfsadmin", "-safemode", "wait"])
            rel_slice = slice_root.relative_to(ROOT).as_posix()
            run(
                [
                    "docker", "compose", "exec", "-T", "spark-master", "python3", "-c",
                    (
                        "from pathlib import Path; from hdfs import InsecureClient; "
                        "from src.module1.stage_hdfs import stage_curated, stage_places, stage_interactions; "
                        "c = InsecureClient('http://namenode:9870', user='root'); "
                        f"stage_curated(c, 'http://namenode:9870', 'root', clean_dir=Path('{rel_slice}/clean'), rewrite_datanode_to_localhost=False); "
                        "stage_places(c); "
                        f"stage_interactions(c, Path('{rel_slice}/feed'), 'http://namenode:9870', 'root', rewrite_datanode_to_localhost=False)"
                    ),
                ]
            )
            shutil.rmtree(slice_root, ignore_errors=True)
            slice_root = None

            m2_out = ROOT / "results" / "module2" / run_id
            m4_out = ROOT / "results" / "module4" / run_id
            if m2_out.exists():
                shutil.rmtree(m2_out)
            if m4_out.exists():
                shutil.rmtree(m4_out)
            run(
                [
                    "docker", "compose", "run", "--rm", "module2", "stats",
                    "--run-id", run_id, "--output", "results/module2",
                    "--min-support", str(min_support), "--shuffle-partitions", str(shuffle_parts),
                ]
            )
            run(
                [
                    "docker", "compose", "run", "--rm", "module4", "all",
                    "--run-id", run_id, "--output", "results/module4",
                    "--model-version", f"als-{run_id}", "--graph-version", f"graph-{run_id}",
                    "--pilot-users", str(pilot_users), "--max-trials", str(max_trials),
                    "--graph-min-edge-weight", str(graph_min_edge),
                    "--als-blocks", str(als_blocks),
                    "--shuffle-partitions", str(shuffle_parts), "--executor-memory", "1g",
                ]
            )
        run(
            [
                "docker", "compose", "exec", "-T", "mongodb", "mongosh", "--quiet", "instacart", "--eval",
                (
                    "db.realtime_trending_windows.deleteMany({source_namespace:'instacart-live'}); "
                    "db.realtime_trending.deleteMany({source_namespace:'instacart-live'}); "
                    "db.streaming_metrics.deleteMany({_id:'instacart-live'});"
                ),
            ]
        )
        run(
            [
                "docker", "compose", "run", "--rm", "--entrypoint", "python3", "module3", "-c",
                (
                    "import shutil; from pathlib import Path; "
                    "from src.module3.kafka_utils import create_topic; "
                    "shutil.rmtree(Path('/run/checkpoints/stream-live-v1'), ignore_errors=True); "
                    f"create_topic('kafka:29092', 'instacart-purchase-events', partitions={kafka_partitions}, reset=True)"
                ),
            ]
        )
        run(
            [
                "docker", "compose", "run", "-d", "--name", LIVE_STREAM_CONTAINER, "--entrypoint", "python3",
                "module3", "-m", "src.module3.cli", "run",
                "--run-id", "stream-live-v1", "--output", "/tmp/m3-live",
                "--checkpoint-id", "stream-live-v1", "--checkpoint-root", "/run/checkpoints",
                "--master", "spark://spark-master:7077", "--bootstrap-servers", "kafka:29092",
                "--topic", "instacart-purchase-events", "--starting-offsets", "earliest",
                "--window-short", str(profile["streaming_window_short"]),
                "--window-long", str(profile["streaming_window_long"]),
                "--slide", str(profile["streaming_slide"]),
                "--watermark", str(profile["streaming_watermark"]),
                "--trigger-interval", str(profile["trigger_interval"]),
                "--state-store-provider", state_provider,
                "--publish-trend-bundles",
                "--trend-source-namespace", "instacart-live", "--trend-source-scope", "live_control_room",
                "--duration-seconds", "0",
            ]
        )
        run(
            [
                "docker", "run", "-d", "--name", LIVE_WEB_CONTAINER, "--hostname", LIVE_WEB_CONTAINER,
                "--network", "instacart_default",
                "-p", f"127.0.0.1:{port}:8000",
                "-v", f"{ROOT}:/workspace",
                "-v", "/var/run/docker.sock:/var/run/docker.sock",
                "-w", "/workspace",
                "-e", "MODULE4D_MONGODB_URI=mongodb://mongodb:27017/instacart",
                "-e", "MODULE4D_MONGO_DATABASE=instacart",
                "-e", "MODULE4D_TREND_SOURCE_NAMESPACES=instacart-live",
                "-e", "MODULE4D_KAFKA_BOOTSTRAP=kafka:29092",
                "-e", "MODULE4D_KAFKA_TOPIC=instacart-purchase-events",
                "-e", "MODULE4D_SPARK_MASTER=spark://spark-master:7077",
                "-e", "MODULE4D_SPARK_MASTER_UI=http://127.0.0.1:8080/",
                LIVE_API_IMAGE, "uvicorn", "src.module4.dashboard.api:create_app", "--factory",
                "--host", "0.0.0.0", "--port", "8000",
            ]
        )
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                time.sleep(1)
        else:
            raise DemoError(f"Live Control Room did not respond healthy on http://127.0.0.1:{port}/health")
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/v1/stream/trigger",
            data=b'{"scenario":"normal","count":120}',
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10):
                pass
        except Exception:
            pass
    except Exception:
        stop_live_demo(down_compose=False)
        if slice_root is not None:
            shutil.rmtree(slice_root, ignore_errors=True)
        raise

    print(f"Live Full-Stack Control Room is available at http://127.0.0.1:{port}/")
    print("Kafka Scenario Triggers enabled -> topic: instacart-purchase-events (Spark Streaming active)")
    print("Stop cleanly with: python scripts/dashboard/demo.py live-down")


def stop_live_demo(*, down_compose: bool = True) -> None:
    """Stop live streaming + Control Room containers and optionally shut down Compose services."""
    subprocess.run(["docker", "rm", "-f", LIVE_STREAM_CONTAINER, LIVE_WEB_CONTAINER], check=False, capture_output=True)
    if down_compose:
        run(["docker", "compose", "down", "--remove-orphans"])
        print("Stopped live Web Control Room, Spark Streaming consumer, and Compose services.")


def main(argv: list[str] | None = None) -> int:
    """Run the demo command."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("up", help="start a disposable synthetic fixture demo session")
    up.add_argument("--run-id", help="use this 12 hexadecimal run identifier")
    up.add_argument("--env-file", type=Path, help="write the private environment file here")
    down = commands.add_parser("down", help="stop a fixture demo session and discard its data")
    down.add_argument("run_id", help="the 12 hexadecimal run identifier")
    live_up = commands.add_parser("live-up", help="start the full live Compose stack (Kafka + Spark Streaming + GraphFrames + Web Control Room)")
    live_up.add_argument("--rebuild", action="store_true", help="force fresh HDFS staging and Module 2/4 calibrated rebuild")
    commands.add_parser("live-down", help="stop the full live Compose stack")
    arguments = parser.parse_args(argv)
    if arguments.command == "up":
        start_demo(arguments.run_id, arguments.env_file)
    elif arguments.command == "down":
        stop_demo(arguments.run_id)
    elif arguments.command == "live-up":
        start_live_demo(rebuild=arguments.rebuild)
    else:
        stop_live_demo(down_compose=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except DemoError as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1) from None
