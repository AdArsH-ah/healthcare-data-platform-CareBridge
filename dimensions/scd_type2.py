"""Slowly Changing Dimension Type 2 (SCD Type 2) engine for Delta Lake.

Guarantees:
1. Initial INSERT creates version 1 with effective_to = '9999-12-31 23:59:59', current_flag = True.
2. UPDATE with tracked attribute change expires prior active row (current_flag = False,
   effective_to = event_timestamp - 1s) and appends a new active row (version + 1).
3. Soft DELETE (tombstone) expires prior active row and inserts a tombstoned active row
   with is_deleted = True so historical queries remain auditable and referentially intact.
4. No-op attribute updates do NOT create spurious duplicate history rows.
5. Invariant check enforces exactly ONE current_flag = True row per business key.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from cdc.merge_operations import read_delta_table, write_delta_overwrite

OPEN_END_TS = "9999-12-31 23:59:59"


def _subtract_one_second(ts_str: str) -> str:
    dt = pd.to_datetime(ts_str)
    return (dt - timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")


def _normalize_ts(val: Any, fallback: str = "2024-01-01 00:00:00") -> str:
    dt = pd.to_datetime(val, errors="coerce")
    if pd.isna(dt):
        return fallback
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def initialize_scd2_dimension(
    base_df: pd.DataFrame,
    business_key: str,
    tracked_columns: List[str],
    effective_from_col: str,
    target_path: Path,
    extra_columns: Optional[List[str]] = None,
) -> pd.DataFrame:
    """Bootstrap an initial SCD Type 2 Delta table from a clean Silver dimension snapshot."""
    cols = [business_key] + tracked_columns + (extra_columns or [])
    present_cols = [c for c in cols if c in base_df.columns]
    df = base_df[present_cols].copy()

    if effective_from_col in base_df.columns:
        df["effective_from"] = base_df[effective_from_col].apply(_normalize_ts)
    else:
        df["effective_from"] = "2024-01-01 00:00:00"

    df["effective_to"] = OPEN_END_TS
    df["current_flag"] = True
    df["is_deleted"] = False
    df["version_number"] = 1
    df["source_sequence"] = 0
    df["cdc_operation"] = "INITIAL_LOAD"

    validate_scd2_invariant(df, business_key)
    write_delta_overwrite(df, target_path)
    return df


def apply_scd2_event(
    dim_df: pd.DataFrame,
    business_key: str,
    key_value: str,
    operation: str,
    event_timestamp: str,
    source_sequence: int,
    payload: Dict[str, Any],
    tracked_columns: List[str],
    extra_columns: Optional[List[str]] = None,
) -> tuple[pd.DataFrame, str]:
    """Apply a single validated CDC event (INSERT / UPDATE / DELETE) to an SCD2 DataFrame."""
    op = operation.strip().upper()
    ev_ts = _normalize_ts(event_timestamp)
    key_val = str(key_value).strip().upper()
    df = dim_df.copy()

    active_mask = (df[business_key].astype(str) == key_val) & (df["current_flag"] == True)  # noqa: E712
    has_active = bool(active_mask.any())

    if op == "INSERT":
        if has_active:
            # Treat INSERT for existing key as idempotent or attribute update if changed
            op = "UPDATE"
        else:
            new_row: Dict[str, Any] = {business_key: key_val}
            for col in tracked_columns + (extra_columns or []):
                val = payload.get(col)
                if col in {"full_name", "city", "region"} and val is not None:
                    val = str(val).strip().title()
                new_row[col] = val
            new_row.update({
                "effective_from": ev_ts,
                "effective_to": OPEN_END_TS,
                "current_flag": True,
                "is_deleted": False,
                "version_number": 1,
                "source_sequence": int(source_sequence),
                "cdc_operation": "INSERT",
            })
            df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)
            return df, "INSERTED"

    if op == "UPDATE":
        if not has_active:
            # Upsert behavior if UPDATE arrives before initial snapshot
            return apply_scd2_event(
                df, business_key, key_val, "INSERT", ev_ts, source_sequence, payload, tracked_columns, extra_columns
            )
        cur_idx = df.index[active_mask][0]
        cur_row = df.loc[cur_idx].to_dict()

        # Check sequence guard
        if int(source_sequence) <= int(cur_row.get("source_sequence", -1)) and int(cur_row.get("source_sequence", 0)) > 0:
            return df, "IGNORED_STALE"

        new_attrs = {}
        changed = False
        for col in tracked_columns:
            incoming = payload.get(col, cur_row.get(col))
            if col in {"full_name", "city", "region"} and incoming is not None:
                incoming = str(incoming).strip().title()
            new_attrs[col] = incoming
            if str(incoming) != str(cur_row.get(col)):
                changed = True

        if not changed and not bool(cur_row.get("is_deleted", False)):
            df.loc[cur_idx, "source_sequence"] = int(source_sequence)
            return df, "NO_CHANGE"

        # Expire old version cleanly (ensure effective_to >= effective_from)
        prior_eff_from = pd.to_datetime(cur_row["effective_from"])
        proposed_eff_to = pd.to_datetime(ev_ts) - timedelta(seconds=1)
        eff_to_str = (
            proposed_eff_to.strftime("%Y-%m-%d %H:%M:%S")
            if proposed_eff_to >= prior_eff_from
            else prior_eff_from.strftime("%Y-%m-%d %H:%M:%S")
        )
        new_eff_from = max(pd.to_datetime(ev_ts), prior_eff_from + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")

        df.loc[cur_idx, "effective_to"] = eff_to_str
        df.loc[cur_idx, "current_flag"] = False

        next_row = dict(cur_row)
        next_row.update(new_attrs)
        for col in (extra_columns or []):
            if col in payload and payload[col] is not None:
                next_row[col] = payload[col]
        next_row.update({
            "effective_from": new_eff_from,
            "effective_to": OPEN_END_TS,
            "current_flag": True,
            "is_deleted": False,
            "version_number": int(cur_row.get("version_number", 1)) + 1,
            "source_sequence": int(source_sequence),
            "cdc_operation": "UPDATE",
        })
        df = pd.concat([df, pd.DataFrame([next_row])], ignore_index=True)
        return df, "UPDATED_NEW_VERSION"

    if op == "DELETE":
        if not has_active:
            return df, "IGNORED_MISSING_FOR_DELETE"
        cur_idx = df.index[active_mask][0]
        cur_row = df.loc[cur_idx].to_dict()
        if bool(cur_row.get("is_deleted", False)):
            return df, "ALREADY_DELETED"

        prior_eff_from = pd.to_datetime(cur_row["effective_from"])
        proposed_eff_to = pd.to_datetime(ev_ts) - timedelta(seconds=1)
        eff_to_str = (
            proposed_eff_to.strftime("%Y-%m-%d %H:%M:%S")
            if proposed_eff_to >= prior_eff_from
            else prior_eff_from.strftime("%Y-%m-%d %H:%M:%S")
        )
        new_eff_from = max(pd.to_datetime(ev_ts), prior_eff_from + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")

        df.loc[cur_idx, "effective_to"] = eff_to_str
        df.loc[cur_idx, "current_flag"] = False

        tombstone = dict(cur_row)
        tombstone.update({
            "effective_from": new_eff_from,
            "effective_to": OPEN_END_TS,
            "current_flag": True,
            "is_deleted": True,
            "version_number": int(cur_row.get("version_number", 1)) + 1,
            "source_sequence": int(source_sequence),
            "cdc_operation": "DELETE_TOMBSTONE",
        })
        df = pd.concat([df, pd.DataFrame([tombstone])], ignore_index=True)
        return df, "SOFT_DELETED"

    return df, f"UNSUPPORTED_OP:{op}"


def validate_scd2_invariant(dim_df: pd.DataFrame, business_key: str) -> Dict[str, Any]:
    """Assert exactly one current_flag = True row exists per business key."""
    if dim_df.empty:
        return {"valid": True, "unique_keys": 0, "violations": 0}
    cur_counts = dim_df[dim_df["current_flag"] == True].groupby(business_key).size()  # noqa: E712
    violations = cur_counts[cur_counts != 1]
    all_keys = set(dim_df[business_key].astype(str).unique())
    active_keys = set(cur_counts.index.astype(str))
    missing_active = all_keys - active_keys
    if not violations.empty or missing_active:
        raise AssertionError(
            f"SCD2 invariant violated for {business_key}: "
            f"multiple_active={violations.to_dict()}, missing_active={list(missing_active)[:10]}"
        )
    return {
        "valid": True,
        "unique_keys": len(all_keys),
        "total_versions": len(dim_df),
        "historical_expired_rows": int((dim_df["current_flag"] == False).sum()),  # noqa: E712
        "soft_deleted_keys": int(dim_df[(dim_df["current_flag"] == True) & (dim_df["is_deleted"] == True)].shape[0]),  # noqa: E712
        "violations": 0,
    }


def save_scd2_dimension(df: pd.DataFrame, business_key: str, target_path: Path) -> Dict[str, Any]:
    inv = validate_scd2_invariant(df, business_key)
    write_delta_overwrite(df, target_path)
    return inv


def load_scd2_dimension(target_path: Path) -> pd.DataFrame:
    return read_delta_table(target_path)
