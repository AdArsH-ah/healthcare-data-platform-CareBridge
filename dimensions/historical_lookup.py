"""Historical point-in-time lookups against SCD Type 2 dimensions."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

import pandas as pd

from cdc.merge_operations import read_delta_table
from common.config import resolve_path


def get_current_dimension(
    business_key: str = "patient_id",
    dim_path: Optional[Path] = None,
    include_deleted: bool = False,
) -> pd.DataFrame:
    target = dim_path or resolve_path("data/silver/patient_history")
    df = read_delta_table(target)
    if df.empty:
        return df
    out = df[df["current_flag"] == True].copy()  # noqa: E712
    if not include_deleted and "is_deleted" in out.columns:
        out = out[out["is_deleted"] == False].copy()  # noqa: E712
    return out.sort_values(business_key).reset_index(drop=True)


def get_previous_versions(
    business_key: str = "patient_id",
    key_value: Optional[str] = None,
    dim_path: Optional[Path] = None,
) -> pd.DataFrame:
    target = dim_path or resolve_path("data/silver/patient_history")
    df = read_delta_table(target)
    if df.empty:
        return df
    out = df[df["current_flag"] == False].copy()  # noqa: E712
    if key_value:
        out = out[out[business_key].astype(str) == str(key_value).strip().upper()].copy()
    return out.sort_values([business_key, "version_number"]).reset_index(drop=True)


def lookup_as_of(
    as_of_timestamp: str,
    business_key: str = "patient_id",
    key_value: Optional[str] = None,
    dim_path: Optional[Path] = None,
) -> pd.DataFrame:
    """Retrieve exact SCD Type 2 state as of `as_of_timestamp`."""
    target = dim_path or resolve_path("data/silver/patient_history")
    df = read_delta_table(target)
    if df.empty:
        return df

    ts = pd.to_datetime(as_of_timestamp)
    eff_from = pd.to_datetime(df["effective_from"], errors="coerce")
    eff_to = pd.to_datetime(df["effective_to"], errors="coerce")
    mask = (eff_from <= ts) & (ts <= eff_to)
    out = df[mask].copy()
    if key_value:
        out = out[out[business_key].astype(str) == str(key_value).strip().upper()].copy()
    return out.sort_values(business_key).reset_index(drop=True)
