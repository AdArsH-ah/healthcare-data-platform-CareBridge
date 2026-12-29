"""Patient standardisation, deduplication, validation, and Silver Delta MERGE."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names


def transform_patients(
    bronze_df: pd.DataFrame,
    batch_id: str,
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/patients.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    if "patient_id" in df.columns:
        df["patient_id"] = df["patient_id"].apply(lambda v: None if pd.isna(v) or str(v).strip() == "" else str(v).strip().upper())
    if "full_name" in df.columns:
        df["full_name"] = df["full_name"].apply(lambda v: None if pd.isna(v) else str(v).strip().title())
    if "city" in df.columns:
        df["city"] = df["city"].apply(lambda v: None if pd.isna(v) else str(v).strip().title())
    if "source_system" in df.columns:
        df["source_system"] = df["source_system"].apply(lambda v: "UNKNOWN" if pd.isna(v) else str(v).strip().upper())
    if "source_sequence" not in df.columns:
        df["source_sequence"] = 0
    if "is_deleted" not in df.columns:
        df["is_deleted"] = False

    # Validate before deduplicating null PKs, then dedup valid keys deterministically
    pre_valid, pre_rejected, pre_sc = evaluate_dataset_quality(
        df,
        entity="patients",
        batch_id=batch_id,
        primary_key="patient_id",
        duplicate_count=0,
        timestamp_cols=["date_of_birth", "registration_date", "updated_at"],
        date_order_check=("date_of_birth", "registration_date"),
    )

    valid_df, dup_df = deduplicate_latest(
        pre_valid,
        ["patient_id"],
        order_timestamp_col="updated_at",
        sequence_col="source_sequence",
    )

    # Standardize timestamp/date formatting for clean Silver storage
    for dcol in ["date_of_birth", "registration_date"]:
        if dcol in valid_df.columns:
            valid_df[dcol] = pd.to_datetime(valid_df[dcol], errors="coerce").dt.strftime("%Y-%m-%d")
    if "updated_at" in valid_df.columns:
        valid_df["updated_at"] = pd.to_datetime(valid_df["updated_at"], errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")

    scorecard = dict(pre_sc)
    scorecard["total_records"] = int(len(df))
    scorecard["deduplicated_records"] = int(len(valid_df) + len(pre_rejected))
    scorecard["accepted_records"] = int(len(valid_df))
    scorecard["duplicate_records"] = int(len(dup_df))
    scorecard["rejected_records"] = int(len(pre_rejected))
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(pre_rejected, "patients", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/patients")
    merge_stats = delta_merge_upsert(
        valid_df,
        target,
        key_columns=["patient_id"],
        order_timestamp_col="updated_at",
        sequence_col="source_sequence",
    )
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
