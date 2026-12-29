"""Clinic dimension standardisation, deduplication, and Silver Delta MERGE."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names


def _to_bool(v: Any) -> bool:
    return str(v).strip().lower() in {"true", "1", "yes", "y"}


def transform_clinics(
    bronze_df: pd.DataFrame,
    batch_id: str,
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/clinics.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    if "clinic_id" in df.columns:
        df["clinic_id"] = df["clinic_id"].astype(str).str.strip().str.upper()
    if "clinic_name" in df.columns:
        df["clinic_name"] = df["clinic_name"].astype(str).str.strip()
    if "city" in df.columns:
        df["city"] = df["city"].astype(str).str.strip().str.title()
    if "region" in df.columns:
        df["region"] = df["region"].astype(str).str.strip().str.title()
    if "active_flag" in df.columns:
        df["active_flag"] = df["active_flag"].apply(_to_bool)

    df["is_deleted"] = False

    dedup_df, dup_df = deduplicate_latest(df, ["clinic_id"], order_timestamp_col=None, sequence_col=None)
    valid_df, rejected_df, scorecard = evaluate_dataset_quality(
        dedup_df,
        entity="clinics",
        batch_id=batch_id,
        primary_key="clinic_id",
        duplicate_count=len(dup_df),
    )
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(rejected_df, "clinics", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/clinics")
    merge_stats = delta_merge_upsert(valid_df, target, key_columns=["clinic_id"])
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
