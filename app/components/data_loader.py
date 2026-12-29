"""Live data loader connecting Streamlit directly to CareBridge Delta Lake, DuckDB & reports."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List

import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cdc.merge_operations import get_delta_history, read_delta_table
from common.config import PROJECT_ROOT
from security.masking import load_audit_logs, mask_sensitive_fields


def _read_json(path: Path) -> Dict[str, Any]:
    if not path.exists():
        return {}
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _read_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


@st.cache_data(ttl=15)
def load_dashboard_bundle() -> Dict[str, Any]:
    data_root = PROJECT_ROOT / "data"
    gold_root = data_root / "gold"
    silver_root = data_root / "silver"
    meta_root = data_root / "metadata"
    reports_root = PROJECT_ROOT / "reports"

    bundle: Dict[str, Any] = {
        "clinic_performance": read_delta_table(gold_root / "clinic_performance"),
        "operational_scorecard": read_delta_table(gold_root / "operational_scorecard"),
        "appointment_analytics": read_delta_table(gold_root / "appointment_analytics"),
        "revenue_analytics": read_delta_table(gold_root / "revenue_analytics"),
        "payment_reconciliation": read_delta_table(gold_root / "payment_reconciliation"),
        "patient_history_masked": mask_sensitive_fields(
            read_delta_table(silver_root / "patient_history"),
            role="ANALYTICS_ROLE",
            drop_pii=False,
        ),
        "clinic_history": read_delta_table(silver_root / "clinic_history"),
        "billing_v0": read_delta_table(silver_root / "billing", version=0),
        "billing_latest": read_delta_table(silver_root / "billing"),
        "billing_history": get_delta_history(silver_root / "billing"),
        "patient_history_versions": get_delta_history(silver_root / "patient_history"),
        "quality_scorecard": _read_json(reports_root / "quality" / "latest_quality_scorecard.json"),
        "cdc_report": _read_json(reports_root / "quality" / "latest_cdc_report.json"),
        "security_audit": _read_json(reports_root / "quality" / "latest_security_audit.json"),
        "reconciliation_report": _read_json(reports_root / "reconciliation" / "latest_reconciliation_report.json"),
        "cost_perf": _read_json(reports_root / "reconciliation" / "cost_performance_comparison.json"),
        "failure_tests": _read_json(reports_root / "failure_tests" / "failure_test_report.json"),
        "sql_summary": _read_json(reports_root / "analytics" / "sql_execution_summary.json"),
        "lineage": _read_json(reports_root / "lineage" / "kpi_lineage_trace.json"),
        "watermarks": _read_json(meta_root / "watermarks.json"),
        "ingestion_ledger": _read_jsonl(meta_root / "ingestion_ledger.jsonl"),
        "pipeline_metrics": _read_jsonl(meta_root / "pipeline_metrics.jsonl"),
        "alerts": _read_jsonl(meta_root / "alerts.jsonl"),
        "audit_logs": load_audit_logs(meta_root / "audit_log.jsonl"),
    }

    # Load quarantine tables if any
    q_frames = []
    q_root = data_root / "quarantine"
    if q_root.exists():
        for sub in sorted(q_root.iterdir()):
            if sub.is_dir() and (sub / "_delta_log").exists():
                df = read_delta_table(sub)
                if not df.empty:
                    keep = [c for c in ["source_entity", "record_key", "rejection_reason", "batch_id", "source_file", "_quarantined_at_utc"] if c in df.columns]
                    q_frames.append(df[keep])
    bundle["quarantine_df"] = pd.concat(q_frames, ignore_index=True) if q_frames else pd.DataFrame()

    # Load patient count directly from DuckDB serving layer (masked/non-PII view)
    db_file = gold_root / "carebridge.duckdb"
    if db_file.exists():
        con = duckdb.connect(str(db_file), read_only=True)
        try:
            bundle["total_patients"] = int(con.execute("SELECT COUNT(DISTINCT patient_id) FROM silver_patients WHERE COALESCE(is_deleted, FALSE) = FALSE").fetchone()[0])
            bundle["total_visits"] = int(con.execute("SELECT COUNT(*) FROM silver_visits").fetchone()[0])
            bundle["total_appointments"] = int(con.execute("SELECT COUNT(*) FROM silver_appointments").fetchone()[0])
        finally:
            con.close()
    else:
        bundle["total_patients"] = 0
        bundle["total_visits"] = 0
        bundle["total_appointments"] = 0

    return bundle
