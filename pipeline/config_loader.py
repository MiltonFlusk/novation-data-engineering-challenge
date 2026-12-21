"""Centralised configuration and path management."""

import os
from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DOCKER_DATA_ROOT = Path("/data")


def load_yaml(file_path: str | Path) -> dict[str, Any]:
    """Load a YAML configuration file."""

    path = Path(file_path)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    if not path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {path}")

    with path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file) or {}

    if not isinstance(config, dict):
        raise ValueError(f"Expected a YAML mapping in: {path}")

    return config


def get_data_root() -> Path:
    """Resolve the root directory for input and output data."""

    configured_root = os.getenv("DATA_ROOT")

    if configured_root:
        return Path(configured_root).resolve()

    if DOCKER_DATA_ROOT.is_dir():
        return DOCKER_DATA_ROOT

    return PROJECT_ROOT / "data"


def get_pipeline_config_path() -> Path:
    """Determine which pipeline configuration file to load."""

    explicit_config = os.getenv("PIPELINE_CONFIG")

    if explicit_config:
        path = Path(explicit_config)

        if not path.is_absolute():
            path = PROJECT_ROOT / path

        return path

    injected_config = DOCKER_DATA_ROOT / "config" / "pipeline_config.yaml"

    if injected_config.is_file():
        return injected_config

    return PROJECT_ROOT / "config" / "pipeline_config.yaml"


def load_pipeline_config() -> dict[str, Any]:
    """Load and return the main pipeline configuration."""

    config = load_yaml(get_pipeline_config_path())

    if "input" not in config:
        raise ValueError(
            "Pipeline configuration is missing the 'input' section.")

    if "output" not in config:
        raise ValueError(
            "Pipeline configuration is missing the 'output' section.")

    return config


def load_dq_rules(
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load data-quality rules referenced by the pipeline configuration."""

    if config is None:
        config = load_pipeline_config()

    rules_path = config.get("dq", {}).get(
        "rules_path",
        "config/dq_rules.yaml",
    )

    path = Path(rules_path)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return load_yaml(path)


def resolve_path(path_value: str | Path) -> Path:
    """
    Resolve a configured path.

    Paths beginning with 'data/' are relative to DATA_ROOT.
    Other relative paths are relative to PROJECT_ROOT.
    Absolute paths remain absolute.
    """

    path = Path(str(path_value).replace("\\", "/"))

    if path.is_absolute():
        return path

    if path.parts and path.parts[0] == "data":
        return get_data_root() / Path(*path.parts[1:])

    return PROJECT_ROOT / path
