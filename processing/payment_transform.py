"""Payment standardisation, financial validation, deduplication, and Silver Delta MERGE."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Set, Tuple

import pandas as pd

from cdc.merge_operations import delta_merge_upsert
from common.config import load_schema, resolve_path
from processing.data_quality import evaluate_dataset_quality, quarantine_records
from processing.deduplication import deduplicate_latest
from processing.schema_drift import detect_schema_drift, standardize_column_names


def transform_payments(
    bronze_df: pd.DataFrame,
    batch_id: str,
    valid_bill_ids: Set[str],
    silver_path: Path | None = None,
    quarantine_root: Path | None = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    schema = load_schema("config/schemas/payments.json")
    df, renames = standardize_column_names(bronze_df, schema)
    drift = detect_schema_drift(df, schema)

    for id_col in ["payment_id", "bill_id"]:
        if id_col in df.columns:
            df[id_col] = df[id_col].apply(lambda v: None if pd.isna(v) or str(v).strip() == "" else str(v).strip().upper())

    if "payment_amount" in df.columns:
        df["payment_amount"] = pd.to_numeric(df["payment_amount"], errors="coerce").round(2)
    if "payment_status" in df.columns:
        df["payment_status"] = df["payment_status"].apply(lambda v: "Unknown" if pd.isna(v) else str(v).strip().title())

    pre_valid, pre_rejected, pre_sc = evaluate_dataset_quality(
        df,
        entity="payments",
        batch_id=batch_id,
        primary_key="payment_id",
        timestamp_cols=["payment_datetime"],
        numeric_non_negative_cols=["payment_amount"],
        fk_checks=[("bill_id", valid_bill_ids, "INVALID_BILL_REF")],
        allowed_statuses=("payment_status", {"Success", "Partial", "Failed", "Refunded"}),
    )

    valid_df, dup_df = deduplicate_latest(
        pre_valid,
        ["payment_id"],
        order_timestamp_col="payment_datetime",
        sequence_col=None,
    )

    if not valid_df.empty:
        pts = pd.to_datetime(valid_df["payment_datetime"], errors="coerce")
        valid_df["payment_datetime"] = pts.dt.strftime("%Y-%m-%d %H:%M:%S")
        valid_df["payment_month"] = pts.dt.strftime("%Y-%m")

    scorecard = dict(pre_sc)
    scorecard["total_records"] = int(len(df))
    scorecard["deduplicated_records"] = int(len(valid_df) + len(pre_rejected))
    scorecard["accepted_records"] = int(len(valid_df))
    scorecard["duplicate_records"] = int(len(dup_df))
    scorecard["rejected_records"] = int(len(pre_rejected))
    scorecard["schema_drift"] = drift
    scorecard["column_renames"] = renames

    quarantine_records(pre_rejected, "payments", quarantine_root=quarantine_root)
    target = silver_path or resolve_path("data/silver/payments")
    merge_stats = delta_merge_upsert(
        valid_df,
        target,
        key_columns=["payment_id"],
        order_timestamp_col="payment_datetime",
    )
    scorecard["merge_stats"] = merge_stats
    return valid_df, scorecard
