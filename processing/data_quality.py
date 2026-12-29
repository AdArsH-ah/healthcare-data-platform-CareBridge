"""Reusable Data Quality framework, quarantine writer, and scorecard generator."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

from common.config import PROJECT_ROOT
from monitoring.alerts import raise_alert


def quarantine_records(
    rejected_df: pd.DataFrame,
    entity: str,
    quarantine_root: Optional[Path] = None,
) -> int:
    """Persist rejected records with reason, batch_id, source_file, and record_key."""
    if rejected_df.empty:
        return 0
    root = quarantine_root or (PROJECT_ROOT / "data" / "quarantine")
    target = root / entity
    target.mkdir(parents=True, exist_ok=True)

    out = rejected_df.copy()
    out["_quarantined_at_utc"] = datetime.now(timezone.utc).isoformat()
    for col in out.columns:
        if out[col].dtype == object or str(out[col].dtype).startswith("str"):
            out[col] = out[col].apply(lambda v: None if pd.isna(v) else str(v))
    tbl = pa.Table.from_pandas(out, preserve_index=False)
    write_deltalake(str(target), tbl, mode="append", schema_mode="merge")
    return len(out)


def evaluate_dataset_quality(
    df: pd.DataFrame,
    entity: str,
    batch_id: str,
    primary_key: str,
    duplicate_count: int = 0,
    timestamp_cols: Optional[List[str]] = None,
    numeric_non_negative_cols: Optional[List[str]] = None,
    fk_checks: Optional[List[Tuple[str, Set[str], str]]] = None,
    allowed_statuses: Optional[Tuple[str, Set[str]]] = None,
    late_arrival_ref: Optional[Tuple[str, str, int]] = None,
    unusual_amount_check: Optional[Tuple[str, float]] = None,
    date_order_check: Optional[Tuple[str, str]] = None,
    reject_on_critical_only: bool = True,
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """Run critical & warning rules against a dataset.

    Args:
        fk_checks: list of (column_name, valid_id_set, reason_label)
        allowed_statuses: (column_name, valid_values_set) -> warning rule
        late_arrival_ref: (event_ts_col, updated_ts_col, threshold_days) -> warning rule
        unusual_amount_check: (amount_col, max_expected_threshold) -> warning rule
        date_order_check: (earlier_col, later_col) -> critical rule (later must be >= earlier)

    Returns:
        (valid_df, rejected_df, scorecard_dict)
    """
    if df.empty:
        sc = {
            "dataset_name": entity,
            "batch_id": batch_id,
            "evaluated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_records": 0,
            "accepted_records": 0,
            "rejected_records": 0,
            "duplicate_records": int(duplicate_count),
            "late_arriving_records": 0,
            "warning_records": 0,
            "critical_rule_counts": {},
            "warning_rule_counts": {},
            "quality_status": "PASS",
        }
        return df.copy(), df.copy(), sc

    work = df.copy().reset_index(drop=True)
    critical_reasons: List[List[str]] = [[] for _ in range(len(work))]
    warning_reasons: List[List[str]] = [[] for _ in range(len(work))]
    crit_counts: Dict[str, int] = {}
    warn_counts: Dict[str, int] = {}

    def _add_crit(mask: pd.Series, code: str) -> None:
        idxs = work.index[mask.fillna(False)].tolist()
        if idxs:
            crit_counts[code] = crit_counts.get(code, 0) + len(idxs)
            for i in idxs:
                critical_reasons[i].append(code)

    def _add_warn(mask: pd.Series, code: str) -> None:
        idxs = work.index[mask.fillna(False)].tolist()
        if idxs:
            warn_counts[code] = warn_counts.get(code, 0) + len(idxs)
            for i in idxs:
                warning_reasons[i].append(code)

    # CRITICAL 1: Null / blank primary key
    if primary_key in work.columns:
        pk_null = work[primary_key].isna() | (work[primary_key].astype(str).str.strip().isin(["", "None", "nan", "NULL"]))
        _add_crit(pk_null, f"NULL_BUSINESS_KEY:{primary_key}")

    # CRITICAL 2: Invalid timestamps
    for ts_col in (timestamp_cols or []):
        if ts_col in work.columns:
            parsed = pd.to_datetime(work[ts_col], errors="coerce")
            raw_present = work[ts_col].notna() & (~work[ts_col].astype(str).str.strip().isin(["", "None", "nan"]))
            bad_ts = parsed.isna() & raw_present
            _add_crit(bad_ts, f"INVALID_TIMESTAMP:{ts_col}")

    # CRITICAL 3: Negative financial values
    for num_col in (numeric_non_negative_cols or []):
        if num_col in work.columns:
            num = pd.to_numeric(work[num_col], errors="coerce")
            _add_crit(num < 0, f"NEGATIVE_AMOUNT:{num_col}")

    # CRITICAL 4: Foreign-key referential integrity
    for col, valid_set, reason in (fk_checks or []):
        if col in work.columns and valid_set:
            vals = work[col].astype(str).str.strip()
            invalid_fk = work[col].notna() & (~vals.isin(valid_set))
            _add_crit(invalid_fk, reason)

    # CRITICAL 5: Invalid date range (e.g., DOB > registration_date)
    if date_order_check:
        c_early, c_late = date_order_check
        if c_early in work.columns and c_late in work.columns:
            d1 = pd.to_datetime(work[c_early], errors="coerce")
            d2 = pd.to_datetime(work[c_late], errors="coerce")
            _add_crit(d1.notna() & d2.notna() & (d2 < d1), f"INVALID_DATE_RANGE:{c_early}_AFTER_{c_late}")

    # WARNING 1: Unexpected status values
    if allowed_statuses:
        st_col, valid_statuses = allowed_statuses
        if st_col in work.columns:
            bad_st = work[st_col].notna() & (~work[st_col].astype(str).isin(valid_statuses))
            _add_warn(bad_st, f"UNEXPECTED_STATUS:{st_col}")

    # WARNING 2: Late-arriving records
    late_count = 0
    if late_arrival_ref:
        ev_col, upd_col, threshold_days = late_arrival_ref
        if ev_col in work.columns and upd_col in work.columns:
            ev_dt = pd.to_datetime(work[ev_col], errors="coerce")
            upd_dt = pd.to_datetime(work[upd_col], errors="coerce")
            late_mask = ev_dt.notna() & upd_dt.notna() & ((upd_dt - ev_dt).dt.total_seconds() > threshold_days * 86400)
            late_count = int(late_mask.sum())
            _add_warn(late_mask, f"LATE_ARRIVING_OVER_{threshold_days}D")

    # WARNING 3: Unusual financial values
    if unusual_amount_check:
        amt_col, threshold = unusual_amount_check
        if amt_col in work.columns:
            amt = pd.to_numeric(work[amt_col], errors="coerce")
            _add_warn(amt > threshold, f"UNUSUAL_AMOUNT_GT_{int(threshold)}")

    work["_dq_critical_reasons"] = [";".join(r) for r in critical_reasons]
    work["_dq_warning_reasons"] = [";".join(r) for r in warning_reasons]

    crit_mask = work["_dq_critical_reasons"] != ""
    warn_mask = work["_dq_warning_reasons"] != ""

    if reject_on_critical_only:
        rejected_df = work[crit_mask].copy()
        valid_df = work[~crit_mask].copy()
    else:
        rejected_df = work[crit_mask | warn_mask].copy()
        valid_df = work[~(crit_mask | warn_mask)].copy()

    if not rejected_df.empty:
        rejected_df["record_key"] = rejected_df[primary_key].astype(str) if primary_key in rejected_df.columns else ""
        rejected_df["rejection_reason"] = rejected_df["_dq_critical_reasons"]
        rejected_df["source_entity"] = entity
        rejected_df["batch_id"] = rejected_df["_batch_id"] if "_batch_id" in rejected_df.columns else batch_id
        rejected_df["source_file"] = rejected_df["_source_file"] if "_source_file" in rejected_df.columns else ""

    status = "PASS_WITH_REJECTIONS" if len(rejected_df) > 0 else ("PASS_WITH_WARNINGS" if warn_mask.any() else "PASS")
    scorecard = {
        "dataset_name": entity,
        "batch_id": batch_id,
        "evaluated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_records": int(len(work) + duplicate_count),
        "deduplicated_records": int(len(work)),
        "accepted_records": int(len(valid_df)),
        "rejected_records": int(len(rejected_df)),
        "duplicate_records": int(duplicate_count),
        "late_arriving_records": int(late_count),
        "warning_records": int(warn_mask.sum()),
        "critical_rule_counts": crit_counts,
        "warning_rule_counts": warn_counts,
        "rejection_rate_pct": round((len(rejected_df) / max(len(work), 1)) * 100, 3),
        "quality_status": status,
    }
    return valid_df.drop(columns=["_dq_critical_reasons"], errors="ignore"), rejected_df, scorecard


def save_quality_scorecard(
    scorecards: List[Dict[str, Any]],
    run_id: str,
    reports_dir: Optional[Path] = None,
) -> Path:
    out_dir = reports_dir or (PROJECT_ROOT / "reports" / "quality")
    out_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": run_id,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "datasets": scorecards,
        "summary": {
            "total_records": sum(s["total_records"] for s in scorecards),
            "accepted_records": sum(s["accepted_records"] for s in scorecards),
            "rejected_records": sum(s["rejected_records"] for s in scorecards),
            "duplicate_records": sum(s["duplicate_records"] for s in scorecards),
            "late_arriving_records": sum(s["late_arriving_records"] for s in scorecards),
            "warning_records": sum(s["warning_records"] for s in scorecards),
        },
    }
    out_path = out_dir / "latest_quality_scorecard.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    run_path = out_dir / f"quality_scorecard_{run_id}.json"
    with open(run_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    return out_path
