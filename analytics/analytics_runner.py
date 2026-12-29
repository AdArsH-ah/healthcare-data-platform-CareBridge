"""Gold layer builder, DuckDB serving warehouse publisher, SQL runner, and KPI lineage tracer."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb
import pandas as pd

from cdc.merge_operations import optimize_delta_table, read_delta_table, write_delta_overwrite
from common.config import PROJECT_ROOT, resolve_path
from monitoring.logger import emit_event, get_logger
from security.masking import mask_sensitive_fields

logger = get_logger("analytics.runner")


def build_gold_tables(run_id: str, silver_root: Optional[Path] = None, gold_root: Optional[Path] = None) -> Dict[str, int]:
    """Build all 5 business-ready Gold Delta tables from clean Silver Delta tables."""
    s_root = silver_root or resolve_path("data/silver")
    g_root = gold_root or resolve_path("data/gold")

    clinics = read_delta_table(s_root / "clinics")
    patients = read_delta_table(s_root / "patients")
    appointments = read_delta_table(s_root / "appointments")
    visits = read_delta_table(s_root / "visits")
    billing = read_delta_table(s_root / "billing")
    payments = read_delta_table(s_root / "payments")

    # Apply masking defensively before any Gold analytics joins
    patients_safe = mask_sensitive_fields(patients, role="ANALYTICS_ROLE", drop_pii=True)
    _ = patients_safe  # Kept masked / excluded in Gold outputs

    # 1. gold/appointment_analytics (daily clinic + city + channel + status grain)
    appt_j = appointments.merge(clinics[["clinic_id", "clinic_name", "city", "region"]], on="clinic_id", how="left")
    appt_analytics = (
        appt_j.groupby(["appointment_date", "appointment_month", "clinic_id", "clinic_name", "city", "region", "booking_channel", "appointment_status"], dropna=False)
        .agg(appointment_count=("appointment_id", "count"))
        .reset_index()
    )
    appt_analytics["_published_run_id"] = run_id

    # 2. gold/revenue_analytics (monthly clinic revenue grain)
    bill_j = billing.merge(visits[["visit_id", "clinic_id", "visit_type"]], on="visit_id", how="left")
    bill_j = bill_j.merge(clinics[["clinic_id", "clinic_name", "city", "region"]], on="clinic_id", how="left")
    for c in ["gross_amount", "discount_amount", "net_amount"]:
        bill_j[c] = pd.to_numeric(bill_j[c], errors="coerce").fillna(0.0)
    rev_analytics = (
        bill_j.groupby(["bill_month", "clinic_id", "clinic_name", "city", "region", "bill_status"], dropna=False)
        .agg(
            bill_count=("bill_id", "nunique"),
            gross_revenue=("gross_amount", "sum"),
            total_discounts=("discount_amount", "sum"),
            net_revenue=("net_amount", "sum"),
        )
        .reset_index()
    )
    for c in ["gross_revenue", "total_discounts", "net_revenue"]:
        rev_analytics[c] = rev_analytics[c].round(2)
    rev_analytics["_published_run_id"] = run_id

    # 3. gold/payment_reconciliation (bill-level reconciliation status)
    pay_valid = payments[payments["payment_status"].isin(["Success", "Partial"])].copy()
    pay_valid["payment_amount"] = pd.to_numeric(pay_valid["payment_amount"], errors="coerce").fillna(0.0)
    pay_agg = pay_valid.groupby("bill_id").agg(
        total_paid=("payment_amount", "sum"),
        payment_count=("payment_id", "nunique"),
    ).reset_index()

    recon_df = bill_j[["bill_id", "visit_id", "bill_date", "bill_month", "clinic_id", "clinic_name", "city", "gross_amount", "discount_amount", "net_amount", "bill_status"]].merge(
        pay_agg, on="bill_id", how="left"
    )
    recon_df["total_paid"] = recon_df["total_paid"].fillna(0.0).round(2)
    recon_df["payment_count"] = recon_df["payment_count"].fillna(0).astype(int)
    recon_df["balance_due"] = (recon_df["net_amount"] - recon_df["total_paid"]).round(2)

    def _classify(row: pd.Series) -> str:
        paid = float(row["total_paid"])
        net = float(row["net_amount"])
        if paid == 0.0:
            return "Unpaid"
        if paid < net - 0.01:
            return "Partially Paid"
        if paid > net + 0.01:
            return "Overpaid"
        return "Paid"

    recon_df["reconciliation_status"] = recon_df.apply(_classify, axis=1)
    recon_df["_published_run_id"] = run_id

    # 4. gold/clinic_performance
    appt_c = appointments.groupby("clinic_id").agg(
        total_appointments=("appointment_id", "count"),
        completed_appointments=("appointment_status", lambda s: int((s == "Completed").sum())),
        cancelled_appointments=("appointment_status", lambda s: int((s == "Cancelled").sum())),
        no_show_appointments=("appointment_status", lambda s: int((s == "No-Show").sum())),
    ).reset_index()
    visit_c = visits.groupby("clinic_id").agg(
        total_visits=("visit_id", "count"),
        unique_patients=("patient_id", "nunique"),
    ).reset_index()
    rev_c = bill_j.groupby("clinic_id").agg(
        total_bills=("bill_id", "nunique"),
        gross_revenue=("gross_amount", "sum"),
        total_discounts=("discount_amount", "sum"),
        net_revenue=("net_amount", "sum"),
    ).reset_index()
    paid_c = recon_df.groupby("clinic_id").agg(
        total_payments_received=("total_paid", "sum"),
        outstanding_amount=("balance_due", lambda s: float(s[s > 0].sum())),
    ).reset_index()

    clinic_perf = clinics[["clinic_id", "clinic_name", "city", "region", "active_flag"]].merge(
        appt_c, on="clinic_id", how="left"
    ).merge(visit_c, on="clinic_id", how="left").merge(rev_c, on="clinic_id", how="left").merge(paid_c, on="clinic_id", how="left")
    for c in ["total_appointments", "completed_appointments", "cancelled_appointments", "no_show_appointments", "total_visits", "unique_patients", "total_bills"]:
        clinic_perf[c] = clinic_perf[c].fillna(0).astype(int)
    for c in ["gross_revenue", "total_discounts", "net_revenue", "total_payments_received", "outstanding_amount"]:
        clinic_perf[c] = clinic_perf[c].fillna(0.0).round(2)
    clinic_perf["completion_rate_pct"] = (
        100.0 * clinic_perf["completed_appointments"] / clinic_perf["total_appointments"].replace(0, pd.NA)
    ).fillna(0.0).round(2)
    clinic_perf["avg_revenue_per_visit"] = (
        clinic_perf["net_revenue"] / clinic_perf["total_visits"].replace(0, pd.NA)
    ).fillna(0.0).round(2)
    clinic_perf["_published_run_id"] = run_id

    # 5. gold/operational_scorecard (executive summary snapshot — ZERO PII)
    op_score = clinic_perf.copy()
    op_score["cancellation_rate_pct"] = (
        100.0 * op_score["cancelled_appointments"] / op_score["total_appointments"].replace(0, pd.NA)
    ).fillna(0.0).round(2)
    op_score["no_show_rate_pct"] = (
        100.0 * op_score["no_show_appointments"] / op_score["total_appointments"].replace(0, pd.NA)
    ).fillna(0.0).round(2)
    op_score["collection_rate_pct"] = (
        100.0 * op_score["total_payments_received"] / op_score["net_revenue"].replace(0, pd.NA)
    ).fillna(0.0).round(2)

    counts = {
        "appointment_analytics": write_delta_overwrite(appt_analytics, g_root / "appointment_analytics"),
        "revenue_analytics": write_delta_overwrite(rev_analytics, g_root / "revenue_analytics"),
        "payment_reconciliation": write_delta_overwrite(recon_df, g_root / "payment_reconciliation"),
        "clinic_performance": write_delta_overwrite(clinic_perf, g_root / "clinic_performance"),
        "operational_scorecard": write_delta_overwrite(op_score, g_root / "operational_scorecard"),
    }

    # Run Delta compaction (local OPTIMIZE equivalent)
    for name in counts:
        optimize_delta_table(g_root / name)

    emit_event("analytics.runner", "GOLD_PUBLISHED", f"Published {len(counts)} Gold Delta tables", run_id=run_id, details=counts)
    logger.info(f"Gold tables published: {counts}")
    return counts


def publish_duckdb_and_run_sql(
    run_id: str,
    duckdb_path: Optional[Path] = None,
    silver_root: Optional[Path] = None,
    gold_root: Optional[Path] = None,
    sql_dir: Optional[Path] = None,
    reports_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Load Silver/Gold Delta tables into DuckDB (Azure SQL local equivalent) and execute all SQL queries."""
    s_root = silver_root or resolve_path("data/silver")
    g_root = gold_root or resolve_path("data/gold")
    db_file = duckdb_path or resolve_path("data/gold/carebridge.duckdb")
    queries_dir = sql_dir or resolve_path("analytics/sql")
    out_dir = reports_dir or resolve_path("reports/analytics")
    out_dir.mkdir(parents=True, exist_ok=True)
    db_file.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(db_file))
    try:
        # Load Silver tables (mask PII inside serving layer)
        for tbl in ["clinics", "appointments", "visits", "billing", "payments"]:
            df = read_delta_table(s_root / tbl)
            con.register(f"_tmp_{tbl}", df)
            con.execute(f"CREATE OR REPLACE TABLE silver_{tbl} AS SELECT * FROM _tmp_{tbl}")
            con.unregister(f"_tmp_{tbl}")

        pat_df = mask_sensitive_fields(read_delta_table(s_root / "patients"), role="ANALYTICS_ROLE", drop_pii=True)
        con.register("_tmp_pat", pat_df)
        con.execute("CREATE OR REPLACE TABLE silver_patients AS SELECT * FROM _tmp_pat")
        con.unregister("_tmp_pat")

        hist_df = mask_sensitive_fields(read_delta_table(s_root / "patient_history"), role="ANALYTICS_ROLE", drop_pii=False)
        con.register("_tmp_hist", hist_df)
        con.execute("CREATE OR REPLACE TABLE silver_patient_history AS SELECT * FROM _tmp_hist")
        con.unregister("_tmp_hist")

        cln_hist_df = read_delta_table(s_root / "clinic_history")
        if not cln_hist_df.empty:
            con.register("_tmp_cln_hist", cln_hist_df)
            con.execute("CREATE OR REPLACE TABLE silver_clinic_history AS SELECT * FROM _tmp_cln_hist")
            con.unregister("_tmp_cln_hist")

        # Load Gold tables
        for gtbl in ["appointment_analytics", "revenue_analytics", "payment_reconciliation", "clinic_performance", "operational_scorecard"]:
            df = read_delta_table(g_root / gtbl)
            con.register(f"_tmp_{gtbl}", df)
            con.execute(f"CREATE OR REPLACE TABLE gold_{gtbl} AS SELECT * FROM _tmp_{gtbl}")
            con.unregister(f"_tmp_{gtbl}")

        # Execute all standalone SQL files
        sql_results: Dict[str, Any] = {}
        for sql_file in sorted(queries_dir.glob("*.sql")):
            query_text = sql_file.read_text(encoding="utf-8")
            result_df = con.execute(query_text).df()
            qname = sql_file.stem
            result_df.to_csv(out_dir / f"{qname}.csv", index=False)
            sql_results[qname] = {
                "sql_file": str(sql_file.relative_to(PROJECT_ROOT)),
                "row_count": len(result_df),
                "columns": list(result_df.columns),
                "preview_rows": result_df.head(10).to_dict(orient="records"),
            }

        summary_path = out_dir / "sql_execution_summary.json"
        payload = {
            "run_id": run_id,
            "duckdb_path": str(db_file.relative_to(PROJECT_ROOT)),
            "executed_at_utc": datetime.now(timezone.utc).isoformat(),
            "query_count": len(sql_results),
            "queries": sql_results,
        }
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, default=str)
        logger.info(f"Executed {len(sql_results)} analytical SQL queries in DuckDB -> {summary_path}")
        return payload
    finally:
        con.close()


def generate_kpi_lineage_trace(run_id: str, output_path: Optional[Path] = None) -> Dict[str, Any]:
    """Trace Gold KPI `total_net_revenue` from Gold -> Silver -> Bronze -> Source File & batch_id."""
    gold_rev = read_delta_table(resolve_path("data/gold/revenue_analytics"))
    silver_bill = read_delta_table(resolve_path("data/silver/billing"))
    bronze_bill = read_delta_table(resolve_path("data/bronze/billing"))

    gold_total = round(float(pd.to_numeric(gold_rev["net_amount"] if "net_amount" in gold_rev.columns else gold_rev["net_revenue"], errors="coerce").sum()), 2)
    silver_total = round(float(pd.to_numeric(silver_bill["net_amount"], errors="coerce").sum()), 2)

    batches = sorted(silver_bill["_batch_id"].dropna().unique().tolist()) if "_batch_id" in silver_bill.columns else []
    source_files = sorted(silver_bill["_source_file"].dropna().unique().tolist()) if "_source_file" in silver_bill.columns else []
    checksums = sorted(bronze_bill["_file_checksum"].dropna().unique().tolist()) if "_file_checksum" in bronze_bill.columns else []

    sample_bill = silver_bill[silver_bill["bill_id"] == "BILL-000001"].head(1).to_dict(orient="records")

    lineage = {
        "run_id": run_id,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "kpi_name": "total_net_revenue",
        "lineage_chain": [
            {"layer": "LANDING", "artifact": "data/landing/billing/", "source_files": source_files, "sha256_checksums": checksums},
            {"layer": "BRONZE", "artifact": "data/bronze/billing", "row_count": len(bronze_bill), "batch_ids": batches},
            {"layer": "SILVER", "artifact": "data/silver/billing", "row_count": len(silver_bill), "net_revenue_sum": silver_total, "dedup_rule": "Latest updated_at per bill_id"},
            {"layer": "GOLD", "artifact": "data/gold/revenue_analytics", "row_count": len(gold_rev), "net_revenue_sum": gold_total, "variance_gold_vs_silver": round(gold_total - silver_total, 2)},
            {"layer": "SERVING", "artifact": "data/gold/carebridge.duckdb -> gold_revenue_analytics"},
            {"layer": "DASHBOARD", "artifact": "app/dashboard.py -> Executive Overview & Revenue Analytics"},
        ],
        "sample_record_trace_BILL_000001": sample_bill[0] if sample_bill else None,
        "lineage_consistent": abs(gold_total - silver_total) < 0.01,
    }
    target = output_path or (PROJECT_ROOT / "reports" / "lineage" / "kpi_lineage_trace.json")
    target.parent.mkdir(parents=True, exist_ok=True)
    with open(target, "w", encoding="utf-8") as f:
        json.dump(lineage, f, indent=2, default=str)
    return lineage
