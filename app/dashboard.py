"""CareBridge Lakehouse Control Center - Executive Streamlit Dashboard.

Every KPI, chart, table, and alert is loaded live from pipeline outputs
(Delta Lake Bronze/Silver/Gold, DuckDB serving layer, and JSON audit reports).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.components.data_loader import load_dashboard_bundle
from app.components.ui_helpers import COLORS, fmt_currency, inject_theme, kpi_card
from security.masking import ROLE_PERMISSIONS

st.set_page_config(
    page_title="CareBridge Lakehouse Control Center",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)
inject_theme()

data = load_dashboard_bundle()
clinic_perf = data["clinic_performance"].copy()
appt_df = data["appointment_analytics"].copy()
rev_df = data["revenue_analytics"].copy()
recon_df = data["payment_reconciliation"].copy()

# Sidebar navigation & global filters
with st.sidebar:
    st.markdown("## 🏥 CareBridge")
    st.caption("Enterprise Lakehouse Control Center")
    st.markdown('<span class="cb-badge-sim">LOCAL SIMULATION MODE</span>', unsafe_allow_html=True)
    st.divider()

    page = st.radio(
        "Navigation",
        [
            "A. Executive Overview",
            "B. Clinic Performance",
            "C. Appointment Analytics",
            "D. Revenue Analytics",
            "E. Payment Reconciliation",
            "F. Data Quality Monitoring",
            "G. Pipeline Monitoring",
            "H. Historical Dimension (SCD2)",
            "I. Security & Governance",
        ],
    )

    st.divider()
    st.markdown("### Global Filters")
    all_cities = sorted(clinic_perf["city"].dropna().unique().tolist()) if not clinic_perf.empty else []
    sel_cities = st.multiselect("City", all_cities, default=all_cities)

    avail_clinics = (
        sorted(clinic_perf[clinic_perf["city"].isin(sel_cities)]["clinic_name"].dropna().unique().tolist())
        if not clinic_perf.empty and sel_cities else []
    )
    sel_clinics = st.multiselect("Clinic", avail_clinics, default=avail_clinics)

    all_months = sorted(appt_df["appointment_month"].dropna().unique().tolist()) if not appt_df.empty else []
    if all_months:
        month_range = st.select_slider("Month Range", options=all_months, value=(all_months[0], all_months[-1]))
    else:
        month_range = None

    st.divider()
    if st.button("🔄 Refresh Live Outputs", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

# Apply filters consistently across Gold datasets
if not clinic_perf.empty:
    f_clinic = clinic_perf[clinic_perf["city"].isin(sel_cities) & clinic_perf["clinic_name"].isin(sel_clinics)].copy()
else:
    f_clinic = clinic_perf

if not appt_df.empty:
    f_appt = appt_df[appt_df["city"].isin(sel_cities) & appt_df["clinic_name"].isin(sel_clinics)].copy()
    if month_range:
        f_appt = f_appt[(f_appt["appointment_month"] >= month_range[0]) & (f_appt["appointment_month"] <= month_range[1])]
else:
    f_appt = appt_df

if not rev_df.empty:
    f_rev = rev_df[rev_df["city"].isin(sel_cities) & rev_df["clinic_name"].isin(sel_clinics)].copy()
    if month_range:
        f_rev = f_rev[(f_rev["bill_month"] >= month_range[0]) & (f_rev["bill_month"] <= month_range[1])]
else:
    f_rev = rev_df

if not recon_df.empty:
    f_recon = recon_df[recon_df["city"].isin(sel_cities) & recon_df["clinic_name"].isin(sel_clinics)].copy()
    if month_range:
        f_recon = f_recon[(f_recon["bill_month"] >= month_range[0]) & (f_recon["bill_month"] <= month_range[1])]
else:
    f_recon = recon_df

# Hero header
st.markdown(
    """
    <div class="cb-hero">
        <h1>CAREBRIDGE LAKEHOUSE CONTROL CENTER</h1>
        <p>Enterprise Azure Lakehouse Architecture · Delta Lake ACID · Incremental CDC &amp; SCD Type 2 · Zero-PII Gold Serving</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# Check empty state
if clinic_perf.empty:
    st.error("Gold tables not found. Run `.venv/bin/python scripts/run_pipeline.py --regenerate --with-correction` first.")
    st.stop()

# ==================== PAGE A: EXECUTIVE OVERVIEW ====================
if page.startswith("A."):
    tot_appts = int(f_appt["appointment_count"].sum())
    comp_appts = int(f_appt[f_appt["appointment_status"] == "Completed"]["appointment_count"].sum())
    comp_rate = (100.0 * comp_appts / tot_appts) if tot_appts else 0.0
    tot_net = float(f_rev["net_revenue"].sum())
    tot_paid = float(f_recon["total_paid"].sum())
    tot_visits = int(f_clinic["total_visits"].sum())
    tot_clinics = int(f_clinic["clinic_id"].nunique())

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        kpi_card("Active Patients (Network)", f"{data['total_patients']:,}", "Excludes soft-deleted tombstones", "teal")
    with c2:
        kpi_card("Filtered Appointments", f"{tot_appts:,}", f"{comp_rate:.1f}% completion rate", "blue")
    with c3:
        kpi_card("Net Billed Revenue", fmt_currency(tot_net), "Deduplicated & correction-merged", "emerald")
    with c4:
        kpi_card("Payments Received", fmt_currency(tot_paid), f"{(100*tot_paid/tot_net if tot_net else 0):.1f}% collection ratio", "amber")

    c5, c6, c7, c8 = st.columns(4)
    with c5:
        kpi_card("Total Visits (Filtered Clinics)", f"{tot_visits:,}", "Validated encounter records", "blue")
    with c6:
        kpi_card("Clinics Selected", f"{tot_clinics}", f"Across {len(sel_cities)} cities", "teal")
    with c7:
        gate = data["reconciliation_report"].get("gate_status", "UNKNOWN")
        kpi_card("Reconciliation Gate", gate, "Blocks Gold on critical failure", "emerald" if gate == "PASS" else "coral")
    with c8:
        ft = data["failure_tests"]
        kpi_card("Resilience Test Suite", f"{ft.get('passed', 0)}/{ft.get('total_scenarios', 0)} PASS", "Automated failure-injection", "emerald" if ft.get("overall_status") == "PASS" else "amber")

    col_l, col_r = st.columns([1.3, 1])
    with col_l:
        m_rev = f_rev.groupby("bill_month", as_index=False)["net_revenue"].sum().sort_values("bill_month")
        fig = px.area(m_rev, x="bill_month", y="net_revenue", title="Monthly Net Revenue Trend (Gold)", markers=True, color_discrete_sequence=[COLORS["teal"]])
        fig.update_layout(height=340, xaxis_title="Month", yaxis_title="Net Revenue (₹)", template="plotly_white")
        st.plotly_chart(fig, use_container_width=True)
    with col_r:
        top_c = f_rev.groupby("clinic_name", as_index=False)["net_revenue"].sum().sort_values("net_revenue", ascending=True)
        fig2 = px.bar(top_c, x="net_revenue", y="clinic_name", orientation="h", title="Net Revenue by Clinic", color="net_revenue", color_continuous_scale="Teal")
        fig2.update_layout(height=340, yaxis_title="", xaxis_title="Net Revenue (₹)", coloraxis_showscale=False, template="plotly_white")
        st.plotly_chart(fig2, use_container_width=True)

    with st.expander("🔍 End-to-End KPI Lineage Trace (Gold → Silver → Bronze → Landing)"):
        lin = data["lineage"]
        if lin:
            st.markdown(f"**KPI:** `{lin['kpi_name']}` · **Consistent:** `{'✅ YES' if lin['lineage_consistent'] else '❌ NO'}`")
            st.dataframe(pd.DataFrame(lin["lineage_chain"]), use_container_width=True)
            if lin.get("sample_record_trace_BILL_000001"):
                st.caption("Sample record lineage (`BILL-000001` after late correction MERGE):")
                st.json(lin["sample_record_trace_BILL_000001"])

# ==================== PAGE B: CLINIC PERFORMANCE ====================
elif page.startswith("B."):
    st.subheader("Clinic & City Operational Performance")
    c1, c2 = st.columns(2)
    with c1:
        fig = px.bar(f_clinic.sort_values("total_appointments", ascending=False), x="clinic_name", y=["total_appointments", "total_visits"], barmode="group", title="Appointments vs Visits by Clinic", color_discrete_sequence=[COLORS["blue"], COLORS["teal"]])
        fig.update_layout(height=360, xaxis_tickangle=-30, template="plotly_white")
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        city_df = f_clinic.groupby("city", as_index=False).agg(net_revenue=("net_revenue", "sum"), total_appointments=("total_appointments", "sum"), total_visits=("total_visits", "sum"))
        fig2 = px.bar(city_df.sort_values("net_revenue", ascending=False), x="city", y="net_revenue", color="city", title="City-Wise Net Revenue", color_discrete_sequence=px.colors.qualitative.Safe)
        fig2.update_layout(height=360, showlegend=False, template="plotly_white")
        st.plotly_chart(fig2, use_container_width=True)

    fig3 = px.scatter(
        f_clinic, x="total_visits", y="avg_revenue_per_visit", size="net_revenue", color="region",
        hover_name="clinic_name", title="Clinic Efficiency Matrix: Visit Volume vs Avg Revenue per Visit",
        color_discrete_sequence=[COLORS["teal"], COLORS["blue"], COLORS["amber"], COLORS["violet"]],
    )
    fig3.update_layout(height=360, template="plotly_white")
    st.plotly_chart(fig3, use_container_width=True)
    st.dataframe(data["operational_scorecard"][data["operational_scorecard"]["city"].isin(sel_cities)], use_container_width=True)

# ==================== PAGE C: APPOINTMENT ANALYTICS ====================
elif page.startswith("C."):
    st.subheader("Appointment Status, Trends & Channel Distribution")
    by_status = f_appt.groupby("appointment_status", as_index=False)["appointment_count"].sum()
    tot = int(by_status["appointment_count"].sum()) or 1
    def _cnt(s):
        r = by_status[by_status["appointment_status"] == s]["appointment_count"]
        return int(r.sum()) if not r.empty else 0

    c1, c2, c3, c4 = st.columns(4)
    with c1: kpi_card("Total Appointments", f"{tot:,}", "Filtered cohort", "blue")
    with c2: kpi_card("Completed", f"{_cnt('Completed'):,}", f"{100*_cnt('Completed')/tot:.1f}%", "emerald")
    with c3: kpi_card("Cancelled", f"{_cnt('Cancelled'):,}", f"{100*_cnt('Cancelled')/tot:.1f}%", "amber")
    with c4: kpi_card("No-Show", f"{_cnt('No-Show'):,}", f"{100*_cnt('No-Show')/tot:.1f}%", "coral")

    col1, col2 = st.columns(2)
    with col1:
        fig = px.pie(by_status, names="appointment_status", values="appointment_count", hole=0.5, title="Status Breakdown", color_discrete_map={"Completed": COLORS["emerald"], "Cancelled": COLORS["amber"], "No-Show": COLORS["coral"]})
        fig.update_layout(height=340)
        st.plotly_chart(fig, use_container_width=True)
    with col2:
        by_ch = f_appt.groupby("booking_channel", as_index=False)["appointment_count"].sum().sort_values("appointment_count", ascending=False)
        fig2 = px.bar(by_ch, x="booking_channel", y="appointment_count", title="Booking Channel Distribution", color="booking_channel", color_discrete_sequence=px.colors.qualitative.Prism)
        fig2.update_layout(height=340, showlegend=False, template="plotly_white")
        st.plotly_chart(fig2, use_container_width=True)

    trend = f_appt.groupby(["appointment_month", "appointment_status"], as_index=False)["appointment_count"].sum()
    fig3 = px.line(trend, x="appointment_month", y="appointment_count", color="appointment_status", markers=True, title="Monthly Appointment Trends by Status", color_discrete_map={"Completed": COLORS["emerald"], "Cancelled": COLORS["amber"], "No-Show": COLORS["coral"]})
    fig3.update_layout(height=340, template="plotly_white")
    st.plotly_chart(fig3, use_container_width=True)

# ==================== PAGE D: REVENUE ANALYTICS ====================
elif page.startswith("D."):
    st.subheader("Revenue Analytics & Full-vs-Incremental Efficiency")
    gross = float(f_rev["gross_revenue"].sum())
    disc = float(f_rev["total_discounts"].sum())
    net = float(f_rev["net_revenue"].sum())
    c1, c2, c3 = st.columns(3)
    with c1: kpi_card("Gross Revenue", fmt_currency(gross), "Pre-discount billed total", "blue")
    with c2: kpi_card("Total Discounts", fmt_currency(disc), f"{(100*disc/gross if gross else 0):.2f}% effective discount", "amber")
    with c3: kpi_card("Net Revenue", fmt_currency(net), "Deterministic post-correction", "emerald")

    m_df = f_rev.groupby("bill_month", as_index=False)[["gross_revenue", "total_discounts", "net_revenue"]].sum().sort_values("bill_month")
    fig = go.Figure()
    fig.add_bar(name="Gross Revenue", x=m_df["bill_month"], y=m_df["gross_revenue"], marker_color=COLORS["blue"])
    fig.add_bar(name="Discounts", x=m_df["bill_month"], y=m_df["total_discounts"], marker_color=COLORS["amber"])
    fig.add_bar(name="Net Revenue", x=m_df["bill_month"], y=m_df["net_revenue"], marker_color=COLORS["teal"])
    fig.update_layout(barmode="group", title="Monthly Gross vs Discounts vs Net Revenue", height=360, template="plotly_white")
    st.plotly_chart(fig, use_container_width=True)

    c_l, c_r = st.columns(2)
    with c_l:
        st_df = f_rev.groupby("bill_status", as_index=False)["net_revenue"].sum()
        fig2 = px.pie(st_df, names="bill_status", values="net_revenue", hole=0.45, title="Net Revenue by Bill Status")
        fig2.update_layout(height=320)
        st.plotly_chart(fig2, use_container_width=True)
    with c_r:
        cp = data["cost_perf"]
        if cp:
            st.markdown("#### Full Reload vs Incremental Processing")
            st.caption(cp.get("note", ""))
            st.json(cp)

# ==================== PAGE E: PAYMENT RECONCILIATION ====================
elif page.startswith("E."):
    st.subheader("Billing & Payment Reconciliation")
    summary = f_recon.groupby("reconciliation_status", as_index=False).agg(
        bills=("bill_id", "count"),
        billed=("net_amount", "sum"),
        collected=("total_paid", "sum"),
        balance=("balance_due", "sum"),
    )
    def _rs(status, col="bills"):
        r = summary[summary["reconciliation_status"] == status][col]
        return float(r.sum()) if not r.empty else 0.0

    c1, c2, c3, c4, c5 = st.columns(5)
    with c1: kpi_card("Paid Bills", f"{int(_rs('Paid')):,}", "Fully settled", "emerald")
    with c2: kpi_card("Unpaid Bills", f"{int(_rs('Unpaid')):,}", "Zero valid payment", "coral")
    with c3: kpi_card("Partially Paid", f"{int(_rs('Partially Paid')):,}", "Balance remaining", "amber")
    with c4: kpi_card("Overpaid Bills", f"{int(_rs('Overpaid')):,}", "Incl. late corrections", "blue")
    with c5: kpi_card("Outstanding Due", fmt_currency(float(f_recon[f_recon["balance_due"] > 0]["balance_due"].sum())), "Receivables pending", "coral")

    col1, col2 = st.columns(2)
    with col1:
        fig = px.bar(summary, x="reconciliation_status", y="bills", color="reconciliation_status", title="Bills by Reconciliation Status", color_discrete_map={"Paid": COLORS["emerald"], "Unpaid": COLORS["coral"], "Partially Paid": COLORS["amber"], "Overpaid": COLORS["blue"]})
        fig.update_layout(height=340, showlegend=False, template="plotly_white")
        st.plotly_chart(fig, use_container_width=True)
    with col2:
        fig2 = px.bar(summary, x="reconciliation_status", y=["billed", "collected"], barmode="group", title="Billed Net vs Collected Amount (₹)", color_discrete_sequence=[COLORS["blue"], COLORS["teal"]])
        fig2.update_layout(height=340, template="plotly_white")
        st.plotly_chart(fig2, use_container_width=True)

    st.markdown("#### Late Billing Correction Proof (`BILL-000001`: 1,000 → 800 via Delta Time Travel)")
    v0 = data["billing_v0"]
    vl = data["billing_latest"]
    if not v0.empty and not vl.empty:
        b0 = v0[v0["bill_id"] == "BILL-000001"][["bill_id", "gross_amount", "discount_amount", "net_amount", "bill_status", "updated_at"]].assign(delta_version="v0 (Original)")
        b1 = vl[vl["bill_id"] == "BILL-000001"][["bill_id", "gross_amount", "discount_amount", "net_amount", "bill_status", "updated_at"]].assign(delta_version="Latest (After MERGE)")
        st.dataframe(pd.concat([b0, b1], ignore_index=True), use_container_width=True)
        rec_b1 = recon_df[recon_df["bill_id"] == "BILL-000001"][["bill_id", "net_amount", "total_paid", "balance_due", "reconciliation_status"]]
        st.dataframe(rec_b1, use_container_width=True)

# ==================== PAGE F: DATA QUALITY MONITORING ====================
elif page.startswith("F."):
    st.subheader("Data Quality Scorecards, Reconciliation Gate & Failure-Injection Tests")
    dq = data["quality_scorecard"]
    s = dq.get("summary", {})
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1: kpi_card("Total Records", f"{s.get('total_records', 0):,}", "All Bronze entities", "blue")
    with c2: kpi_card("Accepted", f"{s.get('accepted_records', 0):,}", "Promoted to Silver", "emerald")
    with c3: kpi_card("Rejected (Quarantined)", f"{s.get('rejected_records', 0):,}", "Critical rule violations", "coral")
    with c4: kpi_card("Duplicates Removed", f"{s.get('duplicate_records', 0):,}", "Deterministic latest win", "amber")
    with c5: kpi_card("Late-Arriving", f"{s.get('late_arriving_records', 0):,}", "Warning >7 days lag", "blue")

    if dq.get("datasets"):
        st.markdown("#### Dataset Quality Scorecards")
        st.dataframe(pd.DataFrame(dq["datasets"])[["dataset_name", "total_records", "accepted_records", "rejected_records", "duplicate_records", "late_arriving_records", "warning_records", "rejection_rate_pct", "quality_status"]], use_container_width=True)

    st.markdown("#### Source-to-Target Reconciliation Gate")
    rec_rep = data["reconciliation_report"]
    if rec_rep.get("checks"):
        st.markdown(f"Gate Status: **{'✅ PASS — Gold Publication Allowed' if rec_rep.get('gold_publication_allowed') else '⛔ BLOCKED'}**")
        st.dataframe(pd.DataFrame(rec_rep["checks"]), use_container_width=True)

    if not data["quarantine_df"].empty:
        st.markdown("#### Quarantine Zone Records")
        st.dataframe(data["quarantine_df"], use_container_width=True)

    ft = data["failure_tests"]
    if ft.get("scenarios"):
        st.markdown(f"#### Automated Failure-Injection Test Report ({ft['passed']}/{ft['total_scenarios']} {ft['overall_status']})")
        st.dataframe(pd.DataFrame(ft["scenarios"])[["test_id", "name", "before_count", "after_count", "expected", "actual", "status"]], use_container_width=True)

# ==================== PAGE G: PIPELINE MONITORING ====================
elif page.startswith("G."):
    st.subheader("Pipeline Run History, Watermarks, Ingestion Ledger & Alerts")
    pm = data["pipeline_metrics"]
    if pm:
        pm_df = pd.DataFrame(pm)
        c1, c2, c3, c4 = st.columns(4)
        with c1: kpi_card("Stage Runs Logged", f"{len(pm_df)}", "Latest execution included", "blue")
        with c2: kpi_card("Rows Read (Cumulative)", f"{int(pm_df['rows_read'].sum()):,}", "Across stages", "teal")
        with c3: kpi_card("Rows Written (Cumulative)", f"{int(pm_df['rows_written'].sum()):,}", "Committed Delta rows", "emerald")
        with c4: kpi_card("Failed Runs", f"{int((pm_df['status'] != 'SUCCEEDED').sum())}", "Tracked automatically", "amber")
        st.dataframe(pm_df[["run_id", "stage", "status", "started_at", "ended_at", "duration_seconds", "rows_read", "rows_written", "rows_rejected"]], use_container_width=True)

    st.markdown("#### Watermark State (Committed Only After Target Success)")
    wm = data["watermarks"]
    if wm:
        st.dataframe(pd.DataFrame(list(wm.values())), use_container_width=True)

    st.markdown("#### Ingestion Batch Ledger (with SHA-256 Checksums)")
    if data["ingestion_ledger"]:
        led_df = pd.DataFrame(data["ingestion_ledger"])
        cols = [c for c in ["run_id", "batch_id", "source_name", "source_file", "load_type", "rows_read", "rows_written", "watermark_before", "watermark_after", "status", "file_checksum"] if c in led_df.columns]
        st.dataframe(led_df[cols], use_container_width=True)

    if data["alerts"]:
        st.markdown("#### Simulated Azure Monitor Alerts")
        st.dataframe(pd.DataFrame(data["alerts"])[["timestamp_utc", "severity", "alert_type", "title", "message", "status"]], use_container_width=True)

# ==================== PAGE H: HISTORICAL DIMENSION (SCD2) ====================
elif page.startswith("H."):
    st.subheader("CDC & Slowly Changing Dimension Type 2 (SCD Type 2)")
    cdc = data["cdc_report"]
    if cdc:
        inv = cdc.get("patient_scd2_invariant", {})
        c1, c2, c3, c4, c5 = st.columns(5)
        with c1: kpi_card("Unique Patients (SCD2)", f"{inv.get('unique_keys', 0):,}", f"Violations: {inv.get('violations', 0)}", "emerald")
        with c2: kpi_card("Total Versions", f"{inv.get('total_versions', 0):,}", f"{inv.get('historical_expired_rows', 0)} expired history rows", "blue")
        with c3: kpi_card("Duplicates Skipped", f"{cdc.get('skipped_duplicate', 0)}", "Idempotent CDC ledger", "teal")
        with c4: kpi_card("Out-of-Order Skipped", f"{cdc.get('skipped_out_of_order', 0)}", "Sequence guard protected", "amber")
        with c5: kpi_card("Soft Deletes (Tombstones)", f"{inv.get('soft_deleted_keys', 0)}", "Auditable erasure history", "coral")

    ph = data["patient_history_masked"]
    if not ph.empty:
        st.markdown("#### Interactive Point-in-Time Historical Lookup (PII Masked for ANALYTICS_ROLE)")
        changed_ids = (
            ph.groupby("patient_id").size().loc[lambda s: s > 1].index.tolist()
        )
        default_idx = changed_ids.index("PAT-00001") if "PAT-00001" in changed_ids else 0
        col_a, col_b = st.columns(2)
        with col_a:
            sel_pat = st.selectbox("Select Patient (with historical changes)", changed_ids, index=default_idx)
        with col_b:
            as_of = st.text_input("As-Of Timestamp (YYYY-MM-DD HH:MM:SS)", value="2024-08-01 00:00:00")

        pat_rows = ph[ph["patient_id"] == sel_pat].sort_values("version_number")
        st.markdown(f"**Full Version History for `{sel_pat}`:**")
        st.dataframe(pat_rows[["patient_id", "full_name", "date_of_birth", "city", "source_system", "version_number", "effective_from", "effective_to", "current_flag", "is_deleted", "cdc_operation"]], use_container_width=True)

        try:
            ts = pd.to_datetime(as_of)
            hit = pat_rows[(pd.to_datetime(pat_rows["effective_from"]) <= ts) & (ts <= pd.to_datetime(pat_rows["effective_to"]))]
            st.success(f"State of `{sel_pat}` as of `{as_of}` → City: **{hit['city'].iloc[0] if not hit.empty else 'NOT YET REGISTERED'}** (Version {hit['version_number'].iloc[0] if not hit.empty else '-'})")
        except Exception:
            st.warning("Enter a valid timestamp format: `YYYY-MM-DD HH:MM:SS`.")

    with st.expander("Delta Lake Transaction Log History (`_delta_log/`)"):
        st.markdown("**Silver Billing Delta Versions:**")
        st.dataframe(pd.DataFrame(data["billing_history"]), use_container_width=True)
        st.markdown("**Silver Patient History Delta Versions:**")
        st.dataframe(pd.DataFrame(data["patient_history_versions"]), use_container_width=True)

# ==================== PAGE I: SECURITY & GOVERNANCE ====================
elif page.startswith("I."):
    st.subheader("Security, Privacy, RBAC/ACL & Governance Controls")
    st.warning("Training Simulation Disclaimer: This project uses 100% synthetic healthcare data and local RBAC/ACL simulation. It does NOT claim live Azure deployment or production healthcare compliance certification.")

    st.markdown("#### Role-Based Access Control (Least-Privilege Matrix)")
    matrix_rows = []
    for role, meta in ROLE_PERMISSIONS.items():
        row = {"Role": role, "Can View Raw PII": meta["can_view_pii"]}
        for zone, perms in meta["zones"].items():
            row[zone] = f"{'R' if perms['read'] else '-'}{'W' if perms['write'] else '-'}"
        matrix_rows.append(row)
    st.dataframe(pd.DataFrame(matrix_rows), use_container_width=True)

    sec = data["security_audit"]
    if sec.get("results"):
        st.markdown("#### Automated RBAC / Access-Denial Verification Suite")
        sec_df = pd.DataFrame(sec["results"])
        passed_s = int((sec_df["status"] == "PASS").sum())
        st.markdown(f'<span class="cb-badge-pass">{passed_s}/{len(sec_df)} SECURITY CHECKS PASSED</span>', unsafe_allow_html=True)
        st.dataframe(sec_df, use_container_width=True)

    st.markdown("#### Sensitive Field Masking Demonstration (`ANALYTICS_ROLE`)")
    sample_masked = data["patient_history_masked"][["patient_id", "full_name", "date_of_birth", "city"]].head(5)
    st.caption("`full_name` tokenized via SHA-256 prefix; `date_of_birth` generalized to birth year only.")
    st.dataframe(sample_masked, use_container_width=True)

    if data["audit_logs"]:
        st.markdown("#### Recent Access Audit Log (`data/metadata/audit_log.jsonl`)")
        st.dataframe(pd.DataFrame(data["audit_logs"]).tail(25), use_container_width=True)
