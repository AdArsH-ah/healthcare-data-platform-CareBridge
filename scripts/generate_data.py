"""Deterministic synthetic healthcare dataset generator for CareBridge Lakehouse.

Generates realistic multi-clinic healthcare datasets with controlled data anomalies:
- Inconsistent clinic code casing & status labels
- Duplicate records
- Late-arriving updates
- Out-of-order CDC events & duplicate CDC replays
- Billing corrections (including an explicit 1000 -> 800 correction case)
- Invalid / malformed records (null PKs, negative financials, orphan FKs, bad timestamps)

Never uses real patient data. All values are 100% synthetic and seeded for reproducibility.
"""

from __future__ import annotations

import json
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.config import ensure_lakehouse_dirs, load_settings


CLINIC_CATALOG = [
    ("CLN-001", "CareBridge Central Hospital", "Mumbai", "West", True),
    ("CLN-002", "CareBridge Andheri Diagnostics", "Mumbai", "West", True),
    ("CLN-003", "CareBridge Indiranagar Clinic", "Bengaluru", "South", True),
    ("CLN-004", "CareBridge Whitefield Medical Hub", "Bengaluru", "South", True),
    ("CLN-005", "CareBridge Connaught Care Centre", "Delhi", "North", True),
    ("CLN-006", "CareBridge Saket Specialty Clinic", "Delhi", "North", True),
    ("CLN-007", "CareBridge Jubilee Hills Health", "Hyderabad", "South", True),
    ("CLN-008", "CareBridge Gachibowli Diagnostics", "Hyderabad", "South", True),
    ("CLN-009", "CareBridge Baner Family Clinic", "Pune", "West", True),
    ("CLN-010", "CareBridge Kothrud Wellness Hub", "Pune", "West", True),
    ("CLN-011", "CareBridge Anna Nagar Care", "Chennai", "South", True),
    ("CLN-012", "CareBridge Salt Lake Polyclinic", "Kolkata", "East", False),
]

FIRST_NAMES = [
    "Aarav", "Ananya", "Vihaan", "Diya", "Aditya", "Ishita", "Rohan", "Meera",
    "Kabir", "Priya", "Siddharth", "Neha", "Arjun", "Kavya", "Vikram", "Riya",
    "Karan", "Sneha", "Nikhil", "Pooja", "Rahul", "Tanvi", "Suresh", "Divya",
    "Manish", "Shruti", "Deepak", "Aditi", "Pranav", "Nandini", "Varun", "Aisha",
]
LAST_NAMES = [
    "Sharma", "Patel", "Verma", "Nair", "Reddy", "Iyer", "Gupta", "Mehta",
    "Kulkarni", "Joshi", "Rao", "Malhotra", "Bhat", "Desai", "Sen", "Chatterjee",
    "Kapoor", "Menon", "Pillai", "Agarwal", "Banerjee", "Singh", "Mishra", "Das",
]
CITIES = ["Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Pune", "Chennai", "Kolkata"]
SOURCE_SYSTEMS = ["SQL_EHR_WEST", "SQL_EHR_SOUTH", "CSV_CLINIC_PORTAL", "PARTNER_API"]
BOOKING_CHANNELS = ["Web", "Mobile App", "Call Centre", "Walk-in", "Partner Portal"]
VISIT_TYPES = ["Consultation", "Diagnostics", "Follow-up", "Preventive Checkup", "Telehealth", "Minor Procedure"]
APPT_STATUSES = ["Completed", "Cancelled", "No-Show"]
APPT_STATUS_DIRTY = {
    "Completed": ["Completed", "COMPLETED", "completed", "done"],
    "Cancelled": ["Cancelled", "canceled", "CANCELLED", "Cancel"],
    "No-Show": ["No-Show", "no show", "NO_SHOW", "noshow"],
}


def generate_all(output_dir: Path | None = None, seed_landing: bool = True) -> Dict[str, int]:
    settings = load_settings()
    cfg = settings["data_generation"]
    rng = np.random.default_rng(int(cfg["seed"]))

    dirs = ensure_lakehouse_dirs()
    out = output_dir or dirs["generated"]
    out.mkdir(parents=True, exist_ok=True)

    start_dt = datetime.fromisoformat(cfg["start_date"])
    end_dt = datetime.fromisoformat(cfg["end_date"])
    total_days = (end_dt - start_dt).days

    num_patients = int(cfg["num_patients"])
    num_appointments = int(cfg["num_appointments"])
    num_visits = int(cfg["num_visits"])
    num_billing = int(cfg["num_billing"])
    num_payments = int(cfg["num_payments"])

    # 1. Clinics
    clinics_df = pd.DataFrame(
        CLINIC_CATALOG,
        columns=["clinic_id", "clinic_name", "city", "region", "active_flag"],
    )
    clinic_ids = clinics_df["clinic_id"].tolist()

    # 2. Patients (synthetic PII)
    pat_ids = [f"PAT-{i:05d}" for i in range(1, num_patients + 1)]
    firsts = rng.choice(FIRST_NAMES, size=num_patients)
    lasts = rng.choice(LAST_NAMES, size=num_patients)
    full_names = [f"{f} {l}" for f, l in zip(firsts, lasts)]
    dob_offsets = rng.integers(18 * 365, 82 * 365, size=num_patients)
    dobs = [(datetime(2025, 1, 1) - timedelta(days=int(d))).strftime("%Y-%m-%d") for d in dob_offsets]
    pat_cities = rng.choice(CITIES, size=num_patients, p=[0.22, 0.20, 0.16, 0.15, 0.12, 0.09, 0.06])
    reg_offsets = rng.integers(0, max(total_days - 60, 1), size=num_patients)
    reg_dates = [(start_dt + timedelta(days=int(d))).strftime("%Y-%m-%d") for d in reg_offsets]
    src_systems = rng.choice(SOURCE_SYSTEMS, size=num_patients, p=[0.35, 0.30, 0.20, 0.15])
    pat_updated = [
        (start_dt + timedelta(days=int(ro + rng.integers(0, 45)), hours=int(rng.integers(0, 23)), minutes=int(rng.integers(0, 59)))).strftime("%Y-%m-%d %H:%M:%S")
        for ro in reg_offsets
    ]

    patients_df = pd.DataFrame({
        "patient_id": pat_ids,
        "full_name": full_names,
        "date_of_birth": dobs,
        "city": pat_cities,
        "registration_date": reg_dates,
        "source_system": src_systems,
        "updated_at": pat_updated,
    })
    # Ensure deterministic SCD2 showcase trajectory for PAT-00001 (Mumbai -> Bengaluru -> Hyderabad)
    patients_df.loc[0, "city"] = "Mumbai"
    patients_df.loc[0, "registration_date"] = "2024-01-07"
    patients_df.loc[0, "updated_at"] = "2024-01-07 09:00:00"

    # Inject duplicate patients + late-updated duplicate + invalid rows
    dup_pats = patients_df.sample(n=45, random_state=42).copy()
    dup_pats["updated_at"] = (pd.to_datetime(dup_pats["updated_at"]) + pd.Timedelta(days=15)).dt.strftime("%Y-%m-%d %H:%M:%S")
    bad_pats = pd.DataFrame([
        {"patient_id": None, "full_name": "Invalid Null Key", "date_of_birth": "1990-05-01", "city": "Mumbai", "registration_date": "2024-05-01", "source_system": "CSV_CLINIC_PORTAL", "updated_at": "2024-05-01 10:00:00"},
        {"patient_id": "PAT-BAD01", "full_name": "Bad Timestamp Patient", "date_of_birth": "1985-02-14", "city": "Pune", "registration_date": "2024-06-10", "source_system": "PARTNER_API", "updated_at": "NOT_A_DATE"},
        {"patient_id": "PAT-BAD02", "full_name": "Future Reg Date", "date_of_birth": "2035-01-01", "city": "Delhi", "registration_date": "2024-07-01", "source_system": "SQL_EHR_WEST", "updated_at": "2024-07-01 09:00:00"},
    ])
    patients_raw = pd.concat([patients_df, dup_pats, bad_pats], ignore_index=True)

    # 3. Appointments
    appt_ids = [f"APT-{i:06d}" for i in range(1, num_appointments + 1)]
    appt_pat_ids = rng.choice(pat_ids, size=num_appointments)
    appt_clinic_ids = rng.choice(
        clinic_ids, size=num_appointments,
        p=[0.14, 0.11, 0.12, 0.10, 0.10, 0.08, 0.09, 0.07, 0.06, 0.05, 0.05, 0.03]
    )
    appt_day_offsets = rng.integers(0, total_days, size=num_appointments)
    appt_dts = [
        (start_dt + timedelta(days=int(d), hours=int(rng.integers(8, 19)), minutes=int(rng.choice([0, 15, 30, 45])))).strftime("%Y-%m-%d %H:%M:%S")
        for d in appt_day_offsets
    ]
    base_statuses = rng.choice(APPT_STATUSES, size=num_appointments, p=[0.74, 0.15, 0.11])
    # Mix inconsistent casing/synonyms in ~12% of rows
    raw_statuses = [
        rng.choice(APPT_STATUS_DIRTY[s]) if rng.random() < 0.12 else s
        for s in base_statuses
    ]
    # Mix inconsistent clinic code casing in ~5% of rows
    raw_clinic_ids = [
        c.lower() if rng.random() < 0.05 else c
        for c in appt_clinic_ids
    ]
    channels = rng.choice(BOOKING_CHANNELS, size=num_appointments, p=[0.28, 0.30, 0.18, 0.16, 0.08])
    appt_updated = [
        (datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") + timedelta(hours=int(rng.integers(0, 72)))).strftime("%Y-%m-%d %H:%M:%S")
        for dt in appt_dts
    ]

    appointments_df = pd.DataFrame({
        "appointment_id": appt_ids,
        "patient_id": appt_pat_ids,
        "clinic_id": raw_clinic_ids,
        "appointment_datetime": appt_dts,
        "appointment_status": raw_statuses,
        "booking_channel": channels,
        "updated_at": appt_updated,
        "_clean_status": base_statuses,
        "_clean_clinic_id": appt_clinic_ids,
    })

    # Completed appointments pool for visits
    completed_appts = appointments_df[appointments_df["_clean_status"] == "Completed"]
    visit_sample = completed_appts.sample(n=min(num_visits, len(completed_appts)), random_state=42, replace=False)

    # Drop helper cols before emitting raw appointments
    appointments_clean_base = appointments_df.drop(columns=["_clean_status", "_clean_clinic_id"])

    # Duplicates + late arrivals + invalid records for appointments
    dup_appts = appointments_clean_base.sample(n=260, random_state=42).copy()
    dup_appts["updated_at"] = (pd.to_datetime(dup_appts["updated_at"]) + pd.Timedelta(days=2)).dt.strftime("%Y-%m-%d %H:%M:%S")
    late_appts = appointments_clean_base.sample(n=120, random_state=99).copy()
    late_appts["updated_at"] = (pd.to_datetime(late_appts["appointment_datetime"]) + pd.Timedelta(days=14)).dt.strftime("%Y-%m-%d %H:%M:%S")

    bad_appts = pd.DataFrame([
        {"appointment_id": None, "patient_id": "PAT-00001", "clinic_id": "CLN-001", "appointment_datetime": "2024-06-01 10:00:00", "appointment_status": "Completed", "booking_channel": "Web", "updated_at": "2024-06-01 12:00:00"},
        {"appointment_id": "APT-BAD001", "patient_id": "PAT-99999", "clinic_id": "CLN-001", "appointment_datetime": "2024-06-02 10:00:00", "appointment_status": "Completed", "booking_channel": "Web", "updated_at": "2024-06-02 11:00:00"},
        {"appointment_id": "APT-BAD002", "patient_id": "PAT-00002", "clinic_id": "CLN-999", "appointment_datetime": "2024-06-03 10:00:00", "appointment_status": "Cancelled", "booking_channel": "Call Centre", "updated_at": "2024-06-03 11:00:00"},
        {"appointment_id": "APT-BAD003", "patient_id": "PAT-00003", "clinic_id": "CLN-002", "appointment_datetime": "INVALID_TS", "appointment_status": "No-Show", "booking_channel": "Mobile App", "updated_at": "2024-06-04 11:00:00"},
        {"appointment_id": "APT-BAD004", "patient_id": "PAT-00004", "clinic_id": "CLN-003", "appointment_datetime": "2024-06-05 14:00:00", "appointment_status": "UNKNOWN_STATE", "booking_channel": "Walk-in", "updated_at": "2024-06-05 15:00:00"},
    ])
    # Notice APT-BAD004 is a warning-level unexpected status (kept in silver with warning), while first 4 are critical!
    appointments_raw = pd.concat([appointments_clean_base, dup_appts, late_appts, bad_appts], ignore_index=True)

    # 4. Visits
    v_count = len(visit_sample)
    visit_ids = [f"VST-{i:06d}" for i in range(1, v_count + 1)]
    visit_dts = [
        (datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") + timedelta(minutes=int(rng.integers(5, 45)))).strftime("%Y-%m-%d %H:%M:%S")
        for dt in visit_sample["appointment_datetime"].tolist()
    ]
    visit_types = rng.choice(VISIT_TYPES, size=v_count, p=[0.35, 0.22, 0.16, 0.11, 0.10, 0.06])
    visit_statuses = rng.choice(["Completed", "In Progress", "Discharged"], size=v_count, p=[0.85, 0.03, 0.12])

    visits_df = pd.DataFrame({
        "visit_id": visit_ids,
        "appointment_id": visit_sample["appointment_id"].tolist(),
        "patient_id": visit_sample["patient_id"].tolist(),
        "clinic_id": visit_sample["_clean_clinic_id"].tolist(),
        "visit_datetime": visit_dts,
        "visit_type": visit_types,
        "visit_status": visit_statuses,
    })

    dup_visits = visits_df.sample(n=110, random_state=42).copy()
    bad_visits = pd.DataFrame([
        {"visit_id": None, "appointment_id": "APT-000001", "patient_id": "PAT-00001", "clinic_id": "CLN-001", "visit_datetime": "2024-05-01 10:15:00", "visit_type": "Consultation", "visit_status": "Completed"},
        {"visit_id": "VST-BAD001", "appointment_id": "APT-ORPHAN", "patient_id": "PAT-00001", "clinic_id": "CLN-001", "visit_datetime": "2024-05-02 10:15:00", "visit_type": "Diagnostics", "visit_status": "Completed"},
        {"visit_id": "VST-BAD002", "appointment_id": visit_sample["appointment_id"].iloc[0], "patient_id": "PAT-00002", "clinic_id": "CLN-888", "visit_datetime": "2024-05-03 10:15:00", "visit_type": "Follow-up", "visit_status": "Completed"},
    ])
    visits_raw = pd.concat([visits_df, dup_visits, bad_visits], ignore_index=True)

    # 5. Billing (ensure we include an explicit BILL-000001 with net_amount=1000 for correction demo)
    bill_visits = visits_df.sample(n=min(num_billing, len(visits_df)), random_state=42, replace=False).reset_index(drop=True)
    b_count = len(bill_visits)
    bill_ids = [f"BILL-{i:06d}" for i in range(1, b_count + 1)]
    gross_amounts = np.round(rng.uniform(450, 12500, size=b_count), 2)
    discount_rates = rng.choice([0.0, 0.05, 0.10, 0.15, 0.20], size=b_count, p=[0.42, 0.18, 0.20, 0.12, 0.08])
    discount_amounts = np.round(gross_amounts * discount_rates, 2)
    net_amounts = np.round(gross_amounts - discount_amounts, 2)
    bill_dates = [dt[:10] for dt in bill_visits["visit_datetime"].tolist()]
    bill_updated = [
        (datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") + timedelta(hours=int(rng.integers(2, 48)))).strftime("%Y-%m-%d %H:%M:%S")
        for dt in bill_visits["visit_datetime"].tolist()
    ]
    bill_statuses = rng.choice(["Issued", "Adjusted", "Finalized"], size=b_count, p=[0.45, 0.10, 0.45])

    # Explicit deterministic billing record for the 1000 -> 800 correction scenario
    gross_amounts[0] = 1000.00
    discount_amounts[0] = 0.00
    net_amounts[0] = 1000.00
    bill_statuses[0] = "Issued"
    bill_dates[0] = "2025-01-10"
    bill_updated[0] = "2025-01-10 12:00:00"

    # Inject one high-value unusual bill (warning, not rejected)
    gross_amounts[1] = 68500.00
    discount_amounts[1] = 3500.00
    net_amounts[1] = 65000.00

    billing_df = pd.DataFrame({
        "bill_id": bill_ids,
        "visit_id": bill_visits["visit_id"].tolist(),
        "bill_date": bill_dates,
        "gross_amount": gross_amounts,
        "discount_amount": discount_amounts,
        "net_amount": net_amounts,
        "bill_status": bill_statuses,
        "updated_at": bill_updated,
    })

    # Late billing corrections (updates to existing bill_ids — must MERGE, not double count!)
    billing_corrections = billing_df.iloc[2:32].copy()
    billing_corrections["discount_amount"] = np.round(billing_corrections["discount_amount"] + 150.0, 2)
    billing_corrections["net_amount"] = np.round(
        np.maximum(billing_corrections["gross_amount"] - billing_corrections["discount_amount"], 50.0), 2
    )
    billing_corrections["bill_status"] = "Adjusted"
    billing_corrections["updated_at"] = (pd.to_datetime(billing_corrections["updated_at"]) + pd.Timedelta(days=12)).dt.strftime("%Y-%m-%d %H:%M:%S")

    # Duplicates + invalid negative bills
    dup_bills = billing_df.iloc[40:100].copy()
    bad_bills = pd.DataFrame([
        {"bill_id": "BILL-BAD001", "visit_id": bill_visits["visit_id"].iloc[5], "bill_date": "2024-08-01", "gross_amount": -500.0, "discount_amount": 0.0, "net_amount": -500.0, "bill_status": "Issued", "updated_at": "2024-08-01 12:00:00"},
        {"bill_id": "BILL-BAD002", "visit_id": "VST-MISSING", "bill_date": "2024-08-02", "gross_amount": 1200.0, "discount_amount": 100.0, "net_amount": 1100.0, "bill_status": "Issued", "updated_at": "2024-08-02 12:00:00"},
        {"bill_id": None, "visit_id": bill_visits["visit_id"].iloc[6], "bill_date": "2024-08-03", "gross_amount": 900.0, "discount_amount": 0.0, "net_amount": 900.0, "bill_status": "Issued", "updated_at": "2024-08-03 12:00:00"},
    ])
    billing_raw = pd.concat([billing_df, billing_corrections, dup_bills, bad_bills], ignore_index=True)

    # 6. Payments (mix of Paid, Partial, Overpaid, Unpaid, Failed)
    pay_bills = billing_df.iloc[: min(num_payments, len(billing_df))].copy().reset_index(drop=True)
    # Leave ~600 bills intentionally unpaid
    paid_subset = pay_bills.iloc[100:].sample(n=max(num_payments - 400, 4800), random_state=42, replace=False).reset_index(drop=True)

    payment_rows = []
    pay_counter = 1

    # Pay BILL-000001 for 1000 initially (after correction to 800 it demonstrates overpayment reconciliation!)
    payment_rows.append({
        "payment_id": f"PAY-{pay_counter:06d}",
        "bill_id": "BILL-000001",
        "payment_datetime": "2025-01-11 09:30:00",
        "payment_amount": 1000.00,
        "payment_status": "Success",
        "payment_reference": f"UPI-{pay_counter:08d}",
    })
    pay_counter += 1

    for idx, row in paid_subset.iterrows():
        roll = rng.random()
        base_dt = datetime.strptime(row["bill_date"], "%Y-%m-%d") + timedelta(days=int(rng.integers(0, 10)), hours=int(rng.integers(9, 20)))
        if roll < 0.72:
            # Exact full payment
            amt = float(row["net_amount"])
            status = "Success"
        elif roll < 0.85:
            # Partial payment
            amt = round(float(row["net_amount"]) * float(rng.uniform(0.35, 0.75)), 2)
            status = "Partial"
        elif roll < 0.90:
            # Overpaid
            amt = round(float(row["net_amount"]) + float(rng.uniform(100, 600)), 2)
            status = "Success"
        else:
            # Failed attempt
            amt = float(row["net_amount"])
            status = "Failed"

        payment_rows.append({
            "payment_id": f"PAY-{pay_counter:06d}",
            "bill_id": row["bill_id"],
            "payment_datetime": base_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "payment_amount": round(amt, 2),
            "payment_status": status,
            "payment_reference": f"REF-{pay_counter:08d}",
        })
        pay_counter += 1

    # Add second installment for some partial bills so aggregation logic is exercised
    partial_bills = [r for r in payment_rows if r["payment_status"] == "Partial"][:120]
    for r in partial_bills:
        dt2 = datetime.strptime(r["payment_datetime"], "%Y-%m-%d %H:%M:%S") + timedelta(days=5)
        payment_rows.append({
            "payment_id": f"PAY-{pay_counter:06d}",
            "bill_id": r["bill_id"],
            "payment_datetime": dt2.strftime("%Y-%m-%d %H:%M:%S"),
            "payment_amount": round(r["payment_amount"] * 0.4, 2),
            "payment_status": "Success",
            "payment_reference": f"REF-{pay_counter:08d}",
        })
        pay_counter += 1

    payments_df = pd.DataFrame(payment_rows)
    dup_pays = payments_df.sample(n=75, random_state=42).copy()
    bad_pays = pd.DataFrame([
        {"payment_id": "PAY-BAD001", "bill_id": "BILL-000010", "payment_datetime": "2024-09-01 10:00:00", "payment_amount": -250.0, "payment_status": "Success", "payment_reference": "BAD-NEG"},
        {"payment_id": "PAY-BAD002", "bill_id": "BILL-MISSING", "payment_datetime": "2024-09-02 10:00:00", "payment_amount": 500.0, "payment_status": "Success", "payment_reference": "BAD-FK"},
    ])
    payments_raw = pd.concat([payments_df, dup_pays, bad_pays], ignore_index=True)

    # 7. CDC events (patients + clinics: INSERT, UPDATE, DELETE, duplicates, out-of-order!)
    cdc_events: List[Dict] = []

    # Explicit SCD Type 2 showcase patient trajectories
    showcase_events = [
        # PAT-00001: Mumbai -> Bengaluru -> Hyderabad (ordered)
        {
            "entity": "patient",
            "business_key": "PAT-00001",
            "operation": "UPDATE",
            "source_sequence": 2001,
            "event_timestamp": "2024-06-15 10:00:00",
            "payload": {"patient_id": "PAT-00001", "full_name": patients_df.loc[0, "full_name"], "date_of_birth": patients_df.loc[0, "date_of_birth"], "city": "Bengaluru", "source_system": "SQL_EHR_SOUTH"},
        },
        {
            "entity": "patient",
            "business_key": "PAT-00001",
            "operation": "UPDATE",
            "source_sequence": 2005,
            "event_timestamp": "2024-11-20 14:30:00",
            "payload": {"patient_id": "PAT-00001", "full_name": patients_df.loc[0, "full_name"], "date_of_birth": patients_df.loc[0, "date_of_birth"], "city": "Hyderabad", "source_system": "SQL_EHR_SOUTH"},
        },
        # Duplicate replay of seq 2005 (must be ignored deterministically!)
        {
            "entity": "patient",
            "business_key": "PAT-00001",
            "operation": "UPDATE",
            "source_sequence": 2005,
            "event_timestamp": "2024-11-20 14:30:00",
            "payload": {"patient_id": "PAT-00001", "full_name": patients_df.loc[0, "full_name"], "date_of_birth": patients_df.loc[0, "date_of_birth"], "city": "Hyderabad", "source_system": "SQL_EHR_SOUTH"},
        },
        # Out-of-order stale event for PAT-00001 (seq 2003 < 2005, must NOT overwrite Hyderabad!)
        {
            "entity": "patient",
            "business_key": "PAT-00001",
            "operation": "UPDATE",
            "source_sequence": 2003,
            "event_timestamp": "2024-09-01 08:00:00",
            "payload": {"patient_id": "PAT-00001", "full_name": patients_df.loc[0, "full_name"], "date_of_birth": patients_df.loc[0, "date_of_birth"], "city": "StaleCity-Chennai", "source_system": "PARTNER_API"},
        },
        # New CDC INSERT patient
        {
            "entity": "patient",
            "business_key": "PAT-09901",
            "operation": "INSERT",
            "source_sequence": 3001,
            "event_timestamp": "2025-01-05 09:00:00",
            "payload": {"patient_id": "PAT-09901", "full_name": "Raghavendra Rao", "date_of_birth": "1988-04-12", "city": "Pune", "registration_date": "2025-01-05", "source_system": "PARTNER_API"},
        },
        # UPDATE that new patient
        {
            "entity": "patient",
            "business_key": "PAT-09901",
            "operation": "UPDATE",
            "source_sequence": 3002,
            "event_timestamp": "2025-02-10 11:30:00",
            "payload": {"patient_id": "PAT-09901", "full_name": "Raghavendra Rao", "date_of_birth": "1988-04-12", "city": "Mumbai", "registration_date": "2025-01-05", "source_system": "SQL_EHR_WEST"},
        },
        # Soft-DELETE tombstone event
        {
            "entity": "patient",
            "business_key": "PAT-00015",
            "operation": "DELETE",
            "source_sequence": 4001,
            "event_timestamp": "2025-02-20 17:00:00",
            "payload": {"patient_id": "PAT-00015", "reason": "Patient requested deactivation / synthetic GDPR erasure"},
        },
        # Clinic SCD2 update
        {
            "entity": "clinic",
            "business_key": "CLN-012",
            "operation": "UPDATE",
            "source_sequence": 5001,
            "event_timestamp": "2025-01-15 08:00:00",
            "payload": {"clinic_id": "CLN-012", "clinic_name": "CareBridge Salt Lake Polyclinic", "city": "Kolkata", "region": "East", "active_flag": True},
        },
    ]
    cdc_events.extend(showcase_events)

    # Bulk synthetic CDC updates across 180 patients
    seq = 6000
    selected_indices = rng.choice(np.arange(16, num_patients), size=180, replace=False)
    for idx in selected_indices:
        row = patients_df.iloc[int(idx)]
        new_city = rng.choice([c for c in CITIES if c != row["city"]])
        ev_dt = (datetime(2024, 7, 1) + timedelta(days=int(rng.integers(0, 220)), hours=int(rng.integers(8, 20)))).strftime("%Y-%m-%d %H:%M:%S")
        ev = {
            "entity": "patient",
            "business_key": str(row["patient_id"]),
            "operation": "UPDATE",
            "source_sequence": seq,
            "event_timestamp": ev_dt,
            "payload": {
                "patient_id": str(row["patient_id"]),
                "full_name": str(row["full_name"]),
                "date_of_birth": str(row["date_of_birth"]),
                "city": str(new_city),
                "source_system": str(rng.choice(SOURCE_SYSTEMS)),
            },
        }
        cdc_events.append(ev)
        # Duplicate ~15% of events
        if rng.random() < 0.15:
            cdc_events.append(dict(ev))
        # Inject ~8% out-of-order stale events
        if rng.random() < 0.08:
            cdc_events.append({
                "entity": "patient",
                "business_key": str(row["patient_id"]),
                "operation": "UPDATE",
                "source_sequence": seq - 1,
                "event_timestamp": (datetime.strptime(ev_dt, "%Y-%m-%d %H:%M:%S") - timedelta(days=20)).strftime("%Y-%m-%d %H:%M:%S"),
                "payload": {
                    "patient_id": str(row["patient_id"]),
                    "full_name": str(row["full_name"]),
                    "date_of_birth": str(row["date_of_birth"]),
                    "city": str(row["city"]),
                    "source_system": "STALE_REPLICA",
                },
            })
        seq += 10

    # Add 25 soft-deletes & 25 inserts
    for k in range(25):
        p_id = f"PAT-09{k+10:03d}"
        cdc_events.append({
            "entity": "patient",
            "business_key": p_id,
            "operation": "INSERT",
            "source_sequence": seq,
            "event_timestamp": (datetime(2025, 1, 1) + timedelta(days=k)).strftime("%Y-%m-%d %H:%M:%S"),
            "payload": {
                "patient_id": p_id,
                "full_name": f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
                "date_of_birth": f"{int(rng.integers(1960, 2004))}-{int(rng.integers(1, 13)):02d}-{int(rng.integers(1, 28)):02d}",
                "city": str(rng.choice(CITIES)),
                "registration_date": (datetime(2025, 1, 1) + timedelta(days=k)).strftime("%Y-%m-%d"),
                "source_system": "PARTNER_API",
            },
        })
        seq += 10

    for k in range(15):
        idx = int(20 + k)
        cdc_events.append({
            "entity": "patient",
            "business_key": str(patients_df.iloc[idx]["patient_id"]),
            "operation": "DELETE",
            "source_sequence": seq,
            "event_timestamp": (datetime(2025, 2, 1) + timedelta(days=k)).strftime("%Y-%m-%d %H:%M:%S"),
            "payload": {"patient_id": str(patients_df.iloc[idx]["patient_id"]), "reason": "Synthetic account closure"},
        })
        seq += 10

    # Keep showcase events in deterministic chronological arrival order ahead of shuffled bulk events
    bulk_cdc = cdc_events[len(showcase_events):]
    rng.shuffle(bulk_cdc)
    cdc_events = showcase_events + bulk_cdc

    # Save generated baseline CSVs + JSON
    files = {
        "clinics": out / "clinics.csv",
        "patients": out / "patients.csv",
        "appointments": out / "appointments.csv",
        "visits": out / "visits.csv",
        "billing": out / "billing.csv",
        "payments": out / "payments.csv",
    }
    clinics_df.to_csv(files["clinics"], index=False)
    patients_raw.to_csv(files["patients"], index=False)
    appointments_raw.to_csv(files["appointments"], index=False)
    visits_raw.to_csv(files["visits"], index=False)
    billing_raw.to_csv(files["billing"], index=False)
    payments_raw.to_csv(files["payments"], index=False)

    cdc_path = out / "cdc_changes.json"
    with open(cdc_path, "w", encoding="utf-8") as f:
        json.dump(cdc_events, f, indent=2)

    # Create explicit incremental batch drop (late billing correction 1000 -> 800 + 25 new appointments)
    inc_dir = out / "incremental_drop"
    inc_dir.mkdir(parents=True, exist_ok=True)
    billing_corr_drop = pd.DataFrame([{
        "bill_id": "BILL-000001",
        "visit_id": billing_df.loc[0, "visit_id"],
        "bill_date": "2025-01-10",
        "gross_amount": 1000.00,
        "discount_amount": 200.00,
        "net_amount": 800.00,
        "bill_status": "Adjusted",
        "updated_at": "2025-04-05 15:00:00",
    }])
    billing_corr_drop.to_csv(inc_dir / "billing_correction_batch.csv", index=False)

    # Also seed data/landing/* with baseline files if requested
    if seed_landing:
        for name, src_path in files.items():
            dst = dirs["landing"] / name / src_path.name
            shutil.copy2(src_path, dst)
        shutil.copy2(cdc_path, dirs["landing"] / "cdc_changes" / cdc_path.name)

    summary = {
        "clinics": len(clinics_df),
        "patients": len(patients_raw),
        "appointments": len(appointments_raw),
        "visits": len(visits_raw),
        "billing": len(billing_raw),
        "payments": len(payments_raw),
        "cdc_changes": len(cdc_events),
    }
    print(f"[generate_data] Generated synthetic CareBridge datasets: {summary}")
    return summary


if __name__ == "__main__":
    generate_all()
