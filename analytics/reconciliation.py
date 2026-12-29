"""Source-to-target record count & financial reconciliation with Gold publication gate."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from common.config import PROJECT_ROOT
from monitoring.alerts import raise_alert


class QualityGateBlockedError(RuntimeError):
    """Raised when a critical DQ or reconciliation check blocks Gold publication."""


def reconcile_entity(
    entity: str,
    bronze_df: pd.DataFrame,
    silver_df: pd.DataFrame,
    rejected_count: int,
    duplicate_count: int,
    primary_key: str,
    amount_col: Optional[str] = None,
    amount_tolerance: float = 0.01,
    count_tolerance: int = 0,
) -> Dict[str, Any]:
    """Compare source Bronze vs Silver (+ quarantined + deduplicated) counts and financials."""
    bronze_rows = int(len(bronze_df))
    silver_rows = int(len(silver_df))
    accounted_rows = silver_rows + int(rejected_count) + int(duplicate_count)
    count_diff = bronze_rows - accounted_rows

    rec: Dict[str, Any] = {
        "entity": entity,
        "bronze_source_rows": bronze_rows,
        "silver_accepted_rows": silver_rows,
        "quarantined_rows": int(rejected_count),
        "deduplicated_rows": int(duplicate_count),
        "accounted_total": accounted_rows,
        "count_variance": count_diff,
        "count_check_pass": abs(count_diff) <= count_tolerance,
    }

    if amount_col and amount_col in bronze_df.columns and amount_col in silver_df.columns:
        # Compute deduplicated valid Bronze financial total for apples-to-apples comparison
        b_copy = bronze_df.copy()
        b_copy["_amt"] = pd.to_numeric(b_copy[amount_col], errors="coerce")
        s_total = float(pd.to_numeric(silver_df[amount_col], errors="coerce").fillna(0).sum())
        b_raw_total = float(b_copy["_amt"].fillna(0).sum())
        # Compare valid non-negative unique business-key latest total if possible
        if primary_key in b_copy.columns:
            valid_b = b_copy[b_copy[primary_key].notna() & (b_copy["_amt"] >= 0)].copy()
            order_col = "updated_at" if "updated_at" in valid_b.columns else ("payment_datetime" if "payment_datetime" in valid_b.columns else None)
            if order_col and order_col in valid_b.columns:
                valid_b["_ts"] = pd.to_datetime(valid_b[order_col], errors="coerce")
                valid_b = valid_b.sort_values(by=["_ts"], ascending=False, na_position="last")
            valid_b = valid_b.drop_duplicates(subset=[primary_key], keep="first")
            if entity == "billing" and "visit_id" in silver_df.columns:
                # Filter to same accepted primary keys present in Silver for exact financial parity
                accepted_keys = set(silver_df[primary_key].astype(str))
                expected_total = float(valid_b[valid_b[primary_key].astype(str).isin(accepted_keys)]["_amt"].fillna(0).sum())
            elif entity == "payments":
                accepted_keys = set(silver_df[primary_key].astype(str))
                expected_total = float(valid_b[valid_b[primary_key].astype(str).isin(accepted_keys)]["_amt"].fillna(0).sum())
            else:
                expected_total = float(valid_b["_amt"].fillna(0).sum())
        else:
            expected_total = s_total

        fin_diff = round(expected_total - s_total, 2)
        rec.update({
            "amount_column": amount_col,
            "bronze_raw_total": round(b_raw_total, 2),
            "expected_dedup_valid_total": round(expected_total, 2),
            "silver_target_total": round(s_total, 2),
            "financial_variance": fin_diff,
            "financial_check_pass": abs(fin_diff) <= amount_tolerance,
        })
    else:
        rec["financial_check_pass"] = True

    rec["overall_status"] = "PASS" if (rec["count_check_pass"] and rec["financial_check_pass"]) else "FAIL"
    return rec


def run_reconciliation_gate(
    checks: List[Dict[str, Any]],
    run_id: str,
    block_gold_on_failure: bool = True,
    reports_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Evaluate all reconciliation checks and optionally block Gold publication."""
    failed = [c for c in checks if c["overall_status"] != "PASS"]
    gate_status = "PASS" if not failed else "BLOCKED"

    report = {
        "run_id": run_id,
        "evaluated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gate_status": gate_status,
        "gold_publication_allowed": len(failed) == 0,
        "failed_entities": [f["entity"] for f in failed],
        "checks": checks,
    }

    out_dir = reports_dir or (PROJECT_ROOT / "reports" / "reconciliation")
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / "latest_reconciliation_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    with open(out_dir / f"reconciliation_{run_id}.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if failed:
        msg = f"Reconciliation gate BLOCKED Gold publication for entities: {[f['entity'] for f in failed]}"
        raise_alert("SEV1", "QUALITY_GATE_BLOCKED", "Gold Publication Blocked", msg, run_id=run_id, metadata=report)
        if block_gold_on_failure:
            raise QualityGateBlockedError(msg)

    return report
