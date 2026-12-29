"""Shared Bronze Delta writer and parameterized batch ingestion helper."""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from common.config import resolve_path
from ingestion.ingestion_ledger import IngestionLedger, compute_checksum
from ingestion.watermark_manager import WatermarkManager
from monitoring.alerts import raise_alert
from monitoring.logger import emit_event, get_logger

logger = get_logger("ingestion.batch")


def _sanitize_for_delta(df: pd.DataFrame) -> pa.Table:
    """Convert DataFrame to Arrow table with stringified nested/mixed columns for raw Bronze fidelity."""
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object or str(out[col].dtype).startswith("str"):
            out[col] = out[col].apply(
                lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else (
                    json.dumps(v) if isinstance(v, (dict, list)) else str(v)
                )
            )
    return pa.Table.from_pandas(out, preserve_index=False)


def write_bronze_delta(
    df: pd.DataFrame,
    target_path: Path,
    mode: str = "append",
) -> int:
    """Write raw Bronze records as a real Delta Lake table (_delta_log included)."""
    target_path.mkdir(parents=True, exist_ok=True)
    if df.empty:
        return 0
    arrow_tbl = _sanitize_for_delta(df)
    if mode == "overwrite":
        write_deltalake(str(target_path), arrow_tbl, mode="overwrite", schema_mode="overwrite")
    else:
        write_deltalake(str(target_path), arrow_tbl, mode="append", schema_mode="merge")
    return len(df)


def read_source_file(file_path: Path, fmt: str) -> pd.DataFrame:
    fmt = fmt.lower()
    if fmt == "csv":
        return pd.read_csv(file_path, dtype=str, keep_default_na=False).replace({"": None})
    if fmt == "json":
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            df = pd.DataFrame(data)
            if "payload" in df.columns:
                df["payload"] = df["payload"].apply(lambda v: json.dumps(v) if isinstance(v, (dict, list)) else v)
            return df
        return pd.json_normalize(data)
    if fmt == "parquet":
        return pd.read_parquet(file_path)
    raise ValueError(f"Unsupported source format: {fmt}")


def ingest_source_batch(
    source_cfg: Dict[str, Any],
    run_id: str,
    ledger: Optional[IngestionLedger] = None,
    watermark_mgr: Optional[WatermarkManager] = None,
    max_retries: int = 3,
    retry_backoff_seconds: float = 0.25,
    skip_already_ingested_checksums: bool = True,
    fail_before_commit_hook: Optional[Callable[[], None]] = None,
) -> Dict[str, Any]:
    """Execute full or incremental ingestion for a single configured source."""
    ledger = ledger or IngestionLedger()
    watermark_mgr = watermark_mgr or WatermarkManager()

    source_name = source_cfg["source_name"]
    source_dir = resolve_path(source_cfg["source_path"])
    target_bronze = resolve_path(source_cfg["target_bronze_table"])
    fmt = source_cfg["format"]
    load_type = source_cfg["load_type"].lower()
    watermark_col = source_cfg.get("watermark_column")

    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.perf_counter()
    batch_id = f"BATCH-{source_name.upper()}-{uuid.uuid4().hex[:8]}"
    wm_before = watermark_mgr.get_watermark(source_name) if load_type == "incremental" else None

    pattern = f"*.{fmt}"
    files = sorted(source_dir.glob(pattern)) if source_dir.exists() else []
    if not files:
        ended_at = datetime.now(timezone.utc).isoformat()
        res = {
            "run_id": run_id,
            "batch_id": batch_id,
            "source_name": source_name,
            "source_file": None,
            "file_checksum": None,
            "load_type": load_type,
            "target_path": str(target_bronze),
            "started_at": started_at,
            "ended_at": ended_at,
            "duration_seconds": round(time.perf_counter() - t0, 4),
            "rows_read": 0,
            "rows_written": 0,
            "watermark_before": wm_before,
            "watermark_after": wm_before,
            "status": "NO_FILES",
            "error_details": None,
        }
        ledger.append(res)
        return res

    committed_checksums = ledger.get_committed_checksums(source_name) if skip_already_ingested_checksums else set()
    total_read = 0
    total_written = 0
    max_wm_seen: Optional[str] = wm_before
    last_file_name = None
    last_checksum = None

    try:
        frames_to_write: List[pd.DataFrame] = []
        file_meta: List[Tuple[str, str]] = []

        for fp in files:
            checksum = compute_checksum(fp)
            if skip_already_ingested_checksums and checksum in committed_checksums and load_type == "incremental":
                logger.info(f"[{source_name}] Skipping already-committed file {fp.name} ({checksum[:10]}...)")
                continue

            # Bounded retry on read
            df_file = None
            last_err = None
            for attempt in range(1, max_retries + 1):
                try:
                    df_file = read_source_file(fp, fmt)
                    break
                except Exception as exc:
                    last_err = exc
                    if attempt < max_retries:
                        time.sleep(retry_backoff_seconds * attempt)
            if df_file is None:
                raise RuntimeError(f"Failed reading {fp} after {max_retries} retries: {last_err}")

            rows_in_file = len(df_file)
            total_read += rows_in_file
            last_file_name = fp.name
            last_checksum = checksum
            file_meta.append((fp.name, checksum))

            # Apply incremental watermark filter ONLY when a prior watermark exists
            # Note: preserve rows whose watermark timestamp is unparseable so DQ can quarantine them!
            if load_type == "incremental" and watermark_col and wm_before and watermark_col in df_file.columns:
                wm_ts = pd.to_datetime(wm_before, errors="coerce")
                row_ts = pd.to_datetime(df_file[watermark_col], errors="coerce")
                keep_mask = row_ts.isna() | (row_ts > wm_ts)
                df_file = df_file[keep_mask].copy()

            if not df_file.empty:
                df_file["_batch_id"] = batch_id
                df_file["_source_name"] = source_name
                df_file["_source_file"] = fp.name
                df_file["_file_checksum"] = checksum
                df_file["_ingested_at_utc"] = datetime.now(timezone.utc).isoformat()
                frames_to_write.append(df_file)

                if watermark_col and watermark_col in df_file.columns:
                    valid_ts = pd.to_datetime(df_file[watermark_col], errors="coerce").dropna()
                    if not valid_ts.empty:
                        candidate = valid_ts.max().strftime("%Y-%m-%d %H:%M:%S")
                        if max_wm_seen is None or pd.to_datetime(candidate) > pd.to_datetime(max_wm_seen):
                            max_wm_seen = candidate

        # Optional failure-injection hook BEFORE commit / watermark advance
        if fail_before_commit_hook is not None:
            fail_before_commit_hook()

        if frames_to_write:
            combined = pd.concat(frames_to_write, ignore_index=True)
            write_mode = "overwrite" if load_type == "full" else "append"
            total_written = write_bronze_delta(combined, target_bronze, mode=write_mode)

            # Advance watermark ONLY AFTER Delta commit succeeded!
            if load_type == "incremental" and watermark_col and max_wm_seen and max_wm_seen != wm_before:
                watermark_mgr.advance_watermark(
                    source_name=source_name,
                    watermark_value=max_wm_seen,
                    watermark_column=watermark_col,
                    batch_id=batch_id,
                    rows_committed=total_written,
                    commit_confirmed=True,
                )

        ended_at = datetime.now(timezone.utc).isoformat()
        status = "SUCCEEDED" if total_written > 0 or not file_meta else "NO_NEW_DATA"
        res = {
            "run_id": run_id,
            "batch_id": batch_id,
            "source_name": source_name,
            "source_file": last_file_name or (files[-1].name if files else None),
            "file_checksum": last_checksum,
            "files_processed": file_meta,
            "load_type": load_type,
            "target_path": str(target_bronze),
            "started_at": started_at,
            "ended_at": ended_at,
            "duration_seconds": round(time.perf_counter() - t0, 4),
            "rows_read": total_read,
            "rows_written": total_written,
            "watermark_before": wm_before,
            "watermark_after": max_wm_seen if status == "SUCCEEDED" else wm_before,
            "status": status,
            "error_details": None,
        }
        ledger.append(res)
        emit_event("ingestion.batch", "INGESTION_COMPLETE", f"Ingested {source_name}: {total_written} rows ({status})", run_id=run_id, details=res)
        logger.info(f"[{source_name}] {status} | read={total_read} written={total_written} wm={wm_before} -> {res['watermark_after']}")
        return res

    except Exception as exc:
        ended_at = datetime.now(timezone.utc).isoformat()
        err_msg = f"{type(exc).__name__}: {exc}"
        res = {
            "run_id": run_id,
            "batch_id": batch_id,
            "source_name": source_name,
            "source_file": last_file_name,
            "file_checksum": last_checksum,
            "load_type": load_type,
            "target_path": str(target_bronze),
            "started_at": started_at,
            "ended_at": ended_at,
            "duration_seconds": round(time.perf_counter() - t0, 4),
            "rows_read": total_read,
            "rows_written": 0,
            "watermark_before": wm_before,
            "watermark_after": wm_before,  # UNCHANGED on failure!
            "status": "FAILED",
            "error_details": err_msg,
        }
        ledger.append(res)
        raise_alert("SEV1", "INGESTION_FAILURE", f"Ingestion failed for {source_name}", err_msg, run_id=run_id, metadata=res)
        logger.error(f"[{source_name}] FAILED | {err_msg} (watermark retained at {wm_before})")
        return res


def ingest_all_sources(
    run_id: str,
    source_names: Optional[List[str]] = None,
    config_path: Optional[Path] = None,
    ledger: Optional[IngestionLedger] = None,
    watermark_mgr: Optional[WatermarkManager] = None,
) -> List[Dict[str, Any]]:
    from ingestion.metadata_reader import get_source_configs
    configs = get_source_configs(config_path=config_path, enabled_only=True, source_names=source_names)
    return [
        ingest_source_batch(cfg, run_id=run_id, ledger=ledger, watermark_mgr=watermark_mgr)
        for cfg in configs
    ]
