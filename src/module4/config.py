"""Configuration and paths shared by the Module 4A/4B jobs."""

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re

from ..common.runtime import (
    REPOSITORY_ROOT,
    config_section,
    env_float,
    env_int,
    finite_number,
    positive_int,
    read_yaml_mapping,
)
from ..common.spark import ICEBERG_CATALOG, ICEBERG_NAMESPACE, iceberg_table_name


TABLES = {
    "orders": "orders",
    "prior": "order_products_prior",
    "train": "order_products_train",
    "products": "products",
    "aisles": "aisles",
    "departments": "departments",
    "user_features": "user_features",
}


def source_digest() -> str:
    """Hash the code, configuration and runtime declarations used by batch artifacts."""
    digest = hashlib.sha256()
    paths = [
        *REPOSITORY_ROOT.joinpath("src/module1").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/module2").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/module4").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/module4/hybrid").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/common").glob("*.py"),
        REPOSITORY_ROOT / "config/pipeline.yaml",
        REPOSITORY_ROOT / "scripts/module4.py",
        REPOSITORY_ROOT / "scripts/module4_smoke.py",
        REPOSITORY_ROOT / "Dockerfile",
        REPOSITORY_ROOT / "compose.yaml",
        REPOSITORY_ROOT / "requirements.txt",
        REPOSITORY_ROOT / "requirements-dev.txt",
    ]
    for path in sorted(paths, key=lambda item: item.as_posix()):
        digest.update(path.relative_to(REPOSITORY_ROOT).as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


@dataclass(frozen=True)
class Config:
    root: str = "hdfs://namenode:8020/instacart"
    master: str = "local[2]"
    shuffle_partitions: int = 24
    seed: int = 42
    recommendation_k: int = 20
    graph_min_edge_weight: int = 2
    graph_reset_probability: float = 0.15
    graph_max_iter: int = 10
    executor_memory: str = "2560m"
    executor_cores: int = 2
    total_cores: int = 4
    driver_memory: str = "1536m"
    als_blocks: int = 16
    mongodb_uri: str = "mongodb://localhost:27017/instacart"
    mongo_database: str = "instacart"
    mongo_recommendation_collection: str = "user_recommendations"
    mongo_graph_collection: str = "product_graph_metrics"
    catalog: str = ICEBERG_CATALOG
    namespace: str = ICEBERG_NAMESPACE

    def __post_init__(self):
        if not isinstance(self.root, str) or not self.root.strip() or "\x00" in self.root or self.root.rstrip("/") in ("", "hdfs:", "file:"):
            raise ValueError("An explicit dataset root is required")
        if not isinstance(self.master, str) or not self.master.strip() or "\x00" in self.master:
            raise ValueError("Spark master must not be empty")
        for name, value in (
            ("shuffle_partitions", self.shuffle_partitions), ("recommendation_k", self.recommendation_k),
            ("graph_min_edge_weight", self.graph_min_edge_weight), ("graph_max_iter", self.graph_max_iter),
            ("executor_cores", self.executor_cores), ("total_cores", self.total_cores), ("als_blocks", self.als_blocks),
        ):
            positive_int(value, name)
        if type(self.seed) is not int:
            raise ValueError("seed must be an integer")
        reset_probability = finite_number(self.graph_reset_probability, "graph_reset_probability")
        if not 0.0 < reset_probability < 1.0:
            raise ValueError("graph_reset_probability must be between 0 and 1")
        if not isinstance(self.executor_memory, str) or not re.fullmatch(r"[1-9][0-9]*[mgMG]", self.executor_memory):
            raise ValueError("executor_memory must be an explicit positive Spark memory size")
        if not isinstance(self.driver_memory, str) or not re.fullmatch(r"[1-9][0-9]*[mgMG]", self.driver_memory):
            raise ValueError("driver_memory must be an explicit positive Spark memory size")
        if not isinstance(self.mongodb_uri, str) or not self.mongodb_uri.strip() or "\x00" in self.mongodb_uri:
            raise ValueError("mongodb_uri must not be empty")
        if not self.mongo_database:
            raise ValueError("mongo_database must not be empty")
        for name, value in (
            ("mongo_database", self.mongo_database),
            ("mongo_recommendation_collection", self.mongo_recommendation_collection),
            ("mongo_graph_collection", self.mongo_graph_collection),
        ):
            if not isinstance(value, str) or not value.strip() or "." in value or "$" in value or "\x00" in value:
                raise ValueError(f"{name} must be a valid MongoDB identifier")

    def table(self, name: str) -> str:
        try:
            table_name = TABLES[name]
        except KeyError as exc:
            raise ValueError(f"Unknown Module 4 table: {name}") from exc
        return iceberg_table_name(table_name, namespace=self.namespace, catalog=self.catalog)

    def model_path(self, model_version: str) -> str:
        return self.root.rstrip("/") + "/models/als/" + model_version

    @classmethod
    def from_pipeline_config(cls, path: Path | None = None, **overrides):
        """Load Module 4 model and graph defaults from config/pipeline.yaml."""
        yaml_path = path if path is not None else REPOSITORY_ROOT / "config" / "pipeline.yaml"
        root_cfg = read_yaml_mapping(yaml_path)
        als_cfg = config_section(root_cfg, "models", "als")
        graph_cfg = config_section(root_cfg, "models", "graph")
        synth_cfg = config_section(root_cfg, "synthesis")
        profile_cfg = root_cfg.get("profiles", {}).get("full", {})
        yaml_values: dict[str, object] = {
            "seed": int(synth_cfg["seed"]),
            "recommendation_k": int(als_cfg["recommendation_k"]),
            "als_blocks": int(als_cfg.get("als_blocks", cls.als_blocks)),
            "shuffle_partitions": int(als_cfg.get("shuffle_partitions", cls.shuffle_partitions)),
            "executor_memory": str(profile_cfg.get("executor_memory", cls.executor_memory)),
            "driver_memory": str(profile_cfg.get("driver_memory", cls.driver_memory)),
            "executor_cores": int(profile_cfg.get("executor_cores", cls.executor_cores)),
            "total_cores": int(profile_cfg.get("total_cores", cls.total_cores)),
            "graph_min_edge_weight": int(graph_cfg["min_edge_weight"]),
            "graph_reset_probability": float(graph_cfg["reset_probability"]),
            "graph_max_iter": int(graph_cfg["max_iter"]),
        }
        yaml_values.update(overrides)
        return cls.environment(**yaml_values)

    @classmethod
    def environment(cls, **overrides):
        values = {
            "root": os.environ.get("MODULE4_ROOT", cls.root),
            "master": os.environ.get("SPARK_MASTER", cls.master),
            "executor_memory": os.environ.get("MODULE4_EXECUTOR_MEMORY", cls.executor_memory),
            "driver_memory": os.environ.get("MODULE4_DRIVER_MEMORY", cls.driver_memory),
            "mongodb_uri": os.environ.get("MONGODB_URI", cls.mongodb_uri),
            "mongo_database": os.environ.get("MODULE4_MONGO_DATABASE", cls.mongo_database),
            "mongo_recommendation_collection": cls.mongo_recommendation_collection,
            "mongo_graph_collection": cls.mongo_graph_collection,
        }
        for field, variable, default in (
            ("shuffle_partitions", "MODULE4_SHUFFLE_PARTITIONS", cls.shuffle_partitions),
            ("seed", "MODULE4_SEED", cls.seed), ("recommendation_k", "MODULE4_RECOMMENDATION_K", cls.recommendation_k),
            ("graph_min_edge_weight", "MODULE4_GRAPH_MIN_EDGE_WEIGHT", cls.graph_min_edge_weight),
            ("graph_max_iter", "MODULE4_GRAPH_MAX_ITER", cls.graph_max_iter),
            ("executor_cores", "MODULE4_EXECUTOR_CORES", cls.executor_cores),
            ("total_cores", "MODULE4_TOTAL_CORES", cls.total_cores), ("als_blocks", "MODULE4_ALS_BLOCKS", cls.als_blocks),
        ):
            if field not in overrides:
                values[field] = env_int(variable, default)
        if "graph_reset_probability" not in overrides:
            values["graph_reset_probability"] = env_float("MODULE4_GRAPH_RESET_PROBABILITY", cls.graph_reset_probability)
        values.update(overrides)
        return cls(**values)


def session(config: Config, event_dir: Path | None = None):
    """Create the Module 4 Spark session."""
    from ..common.spark import build_session

    return build_session(
        config,
        event_dir,
        app_name="instacart-module4",
        extra_config={"spark.sql.autoBroadcastJoinThreshold": "-1"},
        total_cores=config.total_cores,
        executor_memory=config.executor_memory,
        executor_cores=config.executor_cores,
        driver_memory=config.driver_memory,
    )
