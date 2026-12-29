"""Deterministic deduplication and latest-update winner selection."""

from __future__ import annotations

from typing import List, Optional, Tuple

import pandas as pd


def deduplicate_latest(
    df: pd.DataFrame,
    business_keys: List[str],
    order_timestamp_col: Optional[str] = "updated_at",
    sequence_col: Optional[str] = "source_sequence",
    tie_breaker_col: Optional[str] = "_ingested_at_utc",
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Select the single deterministic latest record per business key.

    Priority order (descending):
    1. `sequence_col` (numeric, if present)
    2. `order_timestamp_col` (parsed datetime, if present)
    3. `tie_breaker_col` (ingestion UTC timestamp, if present)
    4. Original row index (deterministic stable tie-break)

    Returns:
        (deduplicated_df, duplicates_removed_df)
    """
    if df.empty:
        return df.copy(), df.copy()

    work = df.copy()
    work["_orig_idx"] = range(len(work))

    sort_cols: List[str] = []
    ascending: List[bool] = []

    if sequence_col and sequence_col in work.columns:
        work["_seq_sort"] = pd.to_numeric(work[sequence_col], errors="coerce").fillna(-1)
        sort_cols.append("_seq_sort")
        ascending.append(False)

    if order_timestamp_col and order_timestamp_col in work.columns:
        work["_ts_sort"] = pd.to_datetime(work[order_timestamp_col], errors="coerce")
        sort_cols.append("_ts_sort")
        ascending.append(False)

    if tie_breaker_col and tie_breaker_col in work.columns:
        work["_ing_sort"] = pd.to_datetime(work[tie_breaker_col], errors="coerce")
        sort_cols.append("_ing_sort")
        ascending.append(False)

    sort_cols.append("_orig_idx")
    ascending.append(False)

    work = work.sort_values(by=sort_cols, ascending=ascending, na_position="last")
    dup_mask = work.duplicated(subset=business_keys, keep="first")

    helper_cols = [c for c in ["_orig_idx", "_seq_sort", "_ts_sort", "_ing_sort"] if c in work.columns]
    accepted = work[~dup_mask].drop(columns=helper_cols).sort_index().reset_index(drop=True)
    duplicates = work[dup_mask].drop(columns=helper_cols).sort_index().reset_index(drop=True)
    return accepted, duplicates
