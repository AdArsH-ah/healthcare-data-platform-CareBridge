"""Incremental ingestion orchestrator with watermark-consistency self-healing."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Dict, Optional

import pandas as pd
from deltalake import DeltaTable

from common.config import resolve_path
from ingestion.batch_ingestion import ingest_source_batch
from ingestion.ingestion_ledger import IngestionLedger
from ingestion.metadata_reader import get_source_config_by_name
from ingestion.watermark_manager import WatermarkManager
from monitoring.logger import emit_event, get_logger

logger = get_logger("ingestion.incremental")


def get_actual_target_max_watermark(target_bronze: Path, watermark_col: str) -> Optional[str]:
    """Read the true max committed watermark from the Bronze Delta table."""
    delta_log = target_bronze / "_delta_log"
    if not delta_log.exists():
        return None
    dt = DeltaTable(str(target_bronze))
    df = dt.to_pandas()
    if df.empty or watermark_col not in df.columns:
        return None
    ts = pd.to_datetime(df[watermark_col], errors="coerce").dropna()
    if ts.empty:
        return None
    return ts.max().strftime("%Y-%m-%d %H:%M:%S")


def reconcile_watermark_with_target(
    source_name: str,
    watermark_mgr: Optional[WatermarkManager] = None,
    config_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Detect and repair a watermark that erroneously jumped ahead of committed Bronze data."""
    cfg = get_source_config_by_name(source_name, config_path=config_path)
    wm_col = cfg.get("watermark_column")
    if not wm_col:
        return {"source_name": source_name, "action": "NOT_APPLICABLE"}

    wm_mgr = watermark_mgr or WatermarkManager()
    recorded_wm = wm_mgr.get_watermark(source_name)
    actual_wm = get_actual_target_max_watermark(resolve_path(cfg["target_bronze_table"]), wm_col)

    if recorded_wm and (actual_wm is None or pd.to_datetime(recorded_wm) > pd.to_datetime(actual_wm)):
        logger.warning(
            f"[{source_name}] Watermark drift detected! recorded={recorded_wm} > actual_target={actual_wm}. Rolling back."
        )
        wm_mgr.set_watermark_raw(source_name, actual_wm, wm_col)
        emit_event(
            "ingestion.incremental",
            "WATERMARK_RECONCILED",
            f"Rolled back watermark for {source_name} from {recorded_wm} to {actual_wm}",
            level="WARNING",
            details={"source_name": source_name, "recorded_wm": recorded_wm, "reconciled_wm": actual_wm},
        )
        return {
            "source_name": source_name,
            "action": "ROLLED_BACK",
            "previous_watermark": recorded_wm,
            "reconciled_watermark": actual_wm,
        }
    return {
        "source_name": source_name,
        "action": "CONSISTENT",
        "recorded_watermark": recorded_wm,
        "actual_watermark": actual_wm,
    }


def run_incremental_source(
    source_name: str,
    run_id: str,
    ledger: Optional[IngestionLedger] = None,
    watermark_mgr: Optional[WatermarkManager] = None,
    auto_reconcile: bool = True,
    fail_before_commit_hook: Optional[Callable[[], None]] = None,
    skip_already_ingested_checksums: bool = True,
) -> Dict[str, Any]:
    cfg = get_source_config_by_name(source_name)
    wm_mgr = watermark_mgr or WatermarkManager()
    if auto_reconcile:
        reconcile_watermark_with_target(source_name, watermark_mgr=wm_mgr)
    return ingest_source_batch(
        cfg,
        run_id=run_id,
        ledger=ledger,
        watermark_mgr=wm_mgr,
        fail_before_commit_hook=fail_before_commit_hook,
        skip_already_ingested_checksums=skip_already_ingested_checksums,
    )
