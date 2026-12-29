"""Central configuration and path utilities for CareBridge Lakehouse."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List
import yaml

# Project root is the parent directory of `common/`
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SETTINGS_PATH = PROJECT_ROOT / "config" / "settings.yaml"
DEFAULT_SOURCE_CONFIG_PATH = PROJECT_ROOT / "config" / "source_config.json"


def load_settings(settings_path: Path | None = None) -> Dict[str, Any]:
    path = settings_path or DEFAULT_SETTINGS_PATH
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_source_config(config_path: Path | None = None) -> List[Dict[str, Any]]:
    path = config_path or DEFAULT_SOURCE_CONFIG_PATH
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_schema(schema_rel_path: str) -> Dict[str, Any]:
    path = PROJECT_ROOT / schema_rel_path
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def resolve_path(relative_or_abs: str | Path) -> Path:
    p = Path(relative_or_abs)
    return p if p.is_absolute() else PROJECT_ROOT / p


def ensure_lakehouse_dirs(base_root: Path | None = None) -> Dict[str, Path]:
    """Create the complete ADLS Gen2 local simulation zone layout."""
    root = base_root or PROJECT_ROOT
    data_root = root / "data"
    entities = ["patients", "appointments", "visits", "billing", "payments", "clinics"]
    dirs = {
        "generated": data_root / "generated",
        "landing": data_root / "landing",
        "bronze": data_root / "bronze",
        "silver": data_root / "silver",
        "gold": data_root / "gold",
        "quarantine": data_root / "quarantine",
        "metadata": data_root / "metadata",
        "checkpoints": data_root / "checkpoints",
        "logs": data_root / "logs",
        "reports_quality": root / "reports" / "quality",
        "reports_reconciliation": root / "reports" / "reconciliation",
        "reports_failure_tests": root / "reports" / "failure_tests",
        "reports_analytics": root / "reports" / "analytics",
        "reports_lineage": root / "reports" / "lineage",
    }
    for d in dirs.values():
        d.mkdir(parents=True, exist_ok=True)

    for entity in entities:
        (dirs["landing"] / entity).mkdir(parents=True, exist_ok=True)
        (dirs["bronze"] / entity).mkdir(parents=True, exist_ok=True)
        (dirs["silver"] / entity).mkdir(parents=True, exist_ok=True)
        (dirs["quarantine"] / entity).mkdir(parents=True, exist_ok=True)

    (dirs["landing"] / "cdc_changes").mkdir(parents=True, exist_ok=True)
    (dirs["bronze"] / "cdc_changes").mkdir(parents=True, exist_ok=True)
    (dirs["silver"] / "patient_history").mkdir(parents=True, exist_ok=True)
    (dirs["silver"] / "clinic_history").mkdir(parents=True, exist_ok=True)

    for gold_tbl in [
        "clinic_performance",
        "revenue_analytics",
        "appointment_analytics",
        "payment_reconciliation",
        "operational_scorecard",
    ]:
        (dirs["gold"] / gold_tbl).mkdir(parents=True, exist_ok=True)

    return dirs
