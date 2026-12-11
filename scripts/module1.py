"""Canonical runner for Module 1 pipeline: python scripts/module1.py [all|clean|generate|stage]."""

import argparse
import subprocess
import sys
from pathlib import Path


def run_step(module_name: str, *extra_args: str) -> None:
    root = Path(__file__).resolve().parents[1]
    command = [sys.executable, "-m", f"src.module1.{module_name}", *extra_args]
    print(f"==> [Module 1] Running: {' '.join(command)}", flush=True)
    subprocess.run(command, cwd=root, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "step",
        nargs="?",
        default="all",
        choices=["all", "clean", "generate", "stage"],
        help="Pipeline step to execute (default: all)",
    )
    parser.add_argument("--scenario", default=None, help="Synthetic generation preset scenario (defaults to config/pipeline.yaml)")
    parser.add_argument("--scatter-weeks", type=int, default=None, help="Scatter window in weeks (defaults to config/pipeline.yaml)")
    parser.add_argument(
        "--output-dir",
        default="data/synthesized/latest",
        help="Output directory for generated feed (default: data/synthesized/latest)",
    )
    args = parser.parse_args()

    if args.step in ("all", "clean"):
        run_step("clean")
    if args.step in ("all", "generate"):
        generate_args = ["--output-dir", args.output_dir]
        if args.scenario is not None:
            generate_args.extend(["--scenario", args.scenario])
        if args.scatter_weeks is not None:
            generate_args.extend(["--scatter-weeks", str(args.scatter_weeks)])
        run_step("generate", *generate_args)
    if args.step in ("all", "stage"):
        root = Path(__file__).resolve().parents[1]
        print("==> [Module 1] Ensuring HDFS and Spark services are running...", flush=True)
        subprocess.run(
            ["docker", "compose", "up", "-d", "--wait", "namenode", "datanode", "spark-master", "spark-worker", "spark-worker-2"],
            cwd=root,
            check=True,
        )
        run_step("stage_hdfs", "--feed", args.output_dir)
        subprocess.run(
            [
                "docker", "compose", "exec", "-T", "spark-master", "python3",
                "-m", "src.module1.lakehouse_ingest",
                "--master", "spark://spark-master:7077",
                "--root", "hdfs://namenode:8020/instacart",
            ],
            cwd=root,
            check=True,
        )


if __name__ == "__main__":
    main()
