"""Appointment standardisation, FK validation, deduplication, and partitioned Silver MERGE."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Set, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names

STATUS_MAP = {
    "completed": "Completed",
    "done": "Completed",
    "complete": "Completed",
    "cancelled": "Cancelled",
    "canceled": "Cancelled",
    "cancel": "Cancelled",
    "no-show": "No-Show",
    "no show": "No-Show",
    "no_show": "No-Show",
    "noshow": "No-Show",
}


def transform_appointments(
    bronze_df: pd.DataFrame,
    batch_id: str,
    valid_patient_ids: Set[str],
    valid_clinic_ids: Set[str],
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/appointments.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    if "appointment_id" in df.columns:
        df["appointment_id"] = df["appointment_id"].apply(lambda v: None if pd.isna(v) or str(v).strip() == "" else str(v).strip().upper())
    if "patient_id" in df.columns:
        df["patient_id"] = df["patient_id"].apply(lambda v: None if pd.isna(v) else str(v).strip().upper())
    if "clinic_id" in df.columns:
        df["clinic_id"] = df["clinic_id"].apply(lambda v: None if pd.isna(v) else str(v).strip().upper())
    if "appointment_status" in df.columns:
        df["appointment_status"] = df["appointment_status"].apply(
            lambda v: STATUS_MAP.get(str(v).strip().lower(), str(v).strip()) if pd.notna(v) else None
        )
    if "booking_channel" in df.columns:
        df["booking_channel"] = df["booking_channel"].apply(lambda v: "Unknown" if pd.isna(v) else str(v).strip().title())

    pre_valid, pre_rejected, pre_sc = evaluate_dataset_quality(
        df,
        entity="appointments",
        batch_id=batch_id,
        primary_key="appointment_id",
        timestamp_cols=["appointment_datetime", "updated_at"],
        fk_checks=[
            ("patient_id", valid_patient_ids, "INVALID_PATIENT_REF"),
            ("clinic_id", valid_clinic_ids, "UNKNOWN_CLINIC_ID"),
        ],
        allowed_statuses=("appointment_status", {"Completed", "Cancelled", "No-Show"}),
        late_arrival_ref=("appointment_datetime", "updated_at", 7),
    )

    valid_df, dup_df = deduplicate_latest(
        pre_valid,
        ["appointment_id"],
        order_timestamp_col="updated_at",
        sequence_col=None,
    )

    if not valid_df.empty:
        appt_ts = pd.to_datetime(valid_df["appointment_datetime"], errors="coerce")
        valid_df["appointment_datetime"] = appt_ts.dt.strftime("%Y-%m-%d %H:%M:%S")
        valid_df["appointment_date"] = appt_ts.dt.strftime("%Y-%m-%d")
        valid_df["appointment_month"] = appt_ts.dt.strftime("%Y-%m")
        valid_df["updated_at"] = pd.to_datetime(valid_df["updated_at"], errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")

    scorecard = dict(pre_sc)
    scorecard["total_records"] = int(len(df))
    scorecard["deduplicated_records"] = int(len(valid_df) + len(pre_rejected))
    scorecard["accepted_records"] = int(len(valid_df))
    scorecard["duplicate_records"] = int(len(dup_df))
    scorecard["rejected_records"] = int(len(pre_rejected))
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(pre_rejected, "appointments", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/appointments")
    merge_stats = delta_merge_upsert(
        valid_df,
        target,
        key_columns=["appointment_id"],
        order_timestamp_col="updated_at",
        partition_by=["appointment_month"],
    )
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
