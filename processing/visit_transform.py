"""Visit standardisation, referential validation, deduplication, and partitioned Silver MERGE."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Set, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names


def transform_visits(
    bronze_df: pd.DataFrame,
    batch_id: str,
    valid_appointment_ids: Set[str],
    valid_patient_ids: Set[str],
    valid_clinic_ids: Set[str],
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/visits.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    for id_col in ["visit_id", "appointment_id", "patient_id", "clinic_id"]:
        if id_col in df.columns:
            df[id_col] = df[id_col].apply(lambda v: None if pd.isna(v) or str(v).strip() == "" else str(v).strip().upper())
    if "visit_type" in df.columns:
        df["visit_type"] = df["visit_type"].apply(lambda v: "Unknown" if pd.isna(v) else str(v).strip().title())
    if "visit_status" in df.columns:
        df["visit_status"] = df["visit_status"].apply(lambda v: "Unknown" if pd.isna(v) else str(v).strip().title())

    pre_valid, pre_rejected, pre_sc = evaluate_dataset_quality(
        df,
        entity="visits",
        batch_id=batch_id,
        primary_key="visit_id",
        timestamp_cols=["visit_datetime"],
        fk_checks=[
            ("appointment_id", valid_appointment_ids, "INVALID_APPOINTMENT_REF"),
            ("patient_id", valid_patient_ids, "INVALID_PATIENT_REF"),
            ("clinic_id", valid_clinic_ids, "UNKNOWN_CLINIC_ID"),
        ],
        allowed_statuses=("visit_status", {"Completed", "In Progress", "Discharged"}),
    )

    valid_df, dup_df = deduplicate_latest(
        pre_valid,
        ["visit_id"],
        order_timestamp_col="visit_datetime",
        sequence_col=None,
    )

    if not valid_df.empty:
        vts = pd.to_datetime(valid_df["visit_datetime"], errors="coerce")
        valid_df["visit_datetime"] = vts.dt.strftime("%Y-%m-%d %H:%M:%S")
        valid_df["visit_date"] = vts.dt.strftime("%Y-%m-%d")
        valid_df["visit_month"] = vts.dt.strftime("%Y-%m")

    scorecard = dict(pre_sc)
    scorecard["total_records"] = int(len(df))
    scorecard["deduplicated_records"] = int(len(valid_df) + len(pre_rejected))
    scorecard["accepted_records"] = int(len(valid_df))
    scorecard["duplicate_records"] = int(len(dup_df))
    scorecard["rejected_records"] = int(len(pre_rejected))
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(pre_rejected, "visits", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/visits")
    merge_stats = delta_merge_upsert(
        valid_df,
        target,
        key_columns=["visit_id"],
        order_timestamp_col="visit_datetime",
        partition_by=["visit_month"],
    )
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
