"""Metadata configuration reader for CareBridge ADF-style ingestion."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

from common.config import load_schema, load_source_config


def get_source_configs(
    config_path: Optional[Path] = None,
    enabled_only: bool = True,
    source_names: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    configs = load_source_config(config_path)
    if enabled_only:
        configs = [c for c in configs if c.get("enabled", True)]
    if source_names:
        wanted = set(source_names)
        configs = [c for c in configs if c["source_name"] in wanted]
    return sorted(configs, key=lambda c: int(c.get("priority", 99)))


def get_source_config_by_name(
    source_name: str,
    config_path: Optional[Path] = None,
) -> Dict[str, Any]:
    for cfg in load_source_config(config_path):
        if cfg["source_name"] == source_name:
            return cfg
    raise KeyError(f"Source '{source_name}' not found in source_config.json")


def get_source_schema(source_cfg: Dict[str, Any]) -> Dict[str, Any]:
    schema_file = source_cfg.get("schema_file")
    if not schema_file:
        return {}
    return load_schema(schema_file)
