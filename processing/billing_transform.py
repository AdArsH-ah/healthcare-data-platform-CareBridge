"""Billing standardisation, financial validation, deterministic MERGE (late corrections)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Set, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names


def transform_billing(
    bronze_df: pd.DataFrame,
    batch_id: str,
    valid_visit_ids: Set[str],
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
    unusual_threshold: float = 50000.0,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/billing.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    for id_col in ["bill_id", "visit_id"]:
        if id_col in df.columns:
            df[id_col] = df[id_col].apply(lambda v: None if pd.isna(v) or str(v).strip() == "" else str(v).strip().upper())

    for amt_col in ["gross_amount", "discount_amount", "net_amount"]:
        if amt_col in df.columns:
            df[amt_col] = pd.to_numeric(df[amt_col], errors="coerce").round(2)

    if "bill_status" in df.columns:
        df["bill_status"] = df["bill_status"].apply(lambda v: "Issued" if pd.isna(v) else str(v).strip().title())

    pre_valid, pre_rejected, pre_sc = evaluate_dataset_quality(
        df,
        entity="billing",
        batch_id=batch_id,
        primary_key="bill_id",
        timestamp_cols=["bill_date", "updated_at"],
        numeric_non_negative_cols=["gross_amount", "discount_amount", "net_amount"],
        fk_checks=[("visit_id", valid_visit_ids, "INVALID_VISIT_REF")],
        allowed_statuses=("bill_status", {"Issued", "Adjusted", "Finalized", "Void"}),
        late_arrival_ref=("bill_date", "updated_at", 7),
        unusual_amount_check=("net_amount", unusual_threshold),
    )

    # Deterministic latest correction wins (prevents 1000 + 800 = 1800 double counting!)
    valid_df, dup_df = deduplicate_latest(
        pre_valid,
        ["bill_id"],
        order_timestamp_col="updated_at",
        sequence_col=None,
    )

    if not valid_df.empty:
        bdt = pd.to_datetime(valid_df["bill_date"], errors="coerce")
        valid_df["bill_date"] = bdt.dt.strftime("%Y-%m-%d")
        valid_df["bill_month"] = bdt.dt.strftime("%Y-%m")
        valid_df["updated_at"] = pd.to_datetime(valid_df["updated_at"], errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")

    scorecard = dict(pre_sc)
    scorecard["total_records"] = int(len(df))
    scorecard["deduplicated_records"] = int(len(valid_df) + len(pre_rejected))
    scorecard["accepted_records"] = int(len(valid_df))
    scorecard["duplicate_records"] = int(len(dup_df))
    scorecard["rejected_records"] = int(len(pre_rejected))
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(pre_rejected, "billing", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/billing")
    merge_stats = delta_merge_upsert(
        valid_df,
        target,
        key_columns=["bill_id"],
        order_timestamp_col="updated_at",
        partition_by=["bill_month"],
    )
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
