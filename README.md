# healthcare-data-platform-CareBridge
# CareBridge – Enterprise Azure Lakehouse, Incremental Integration & Historical Analytics Platform

> **Local Simulation vs. Azure Deployment:**  
> This project runs as a **fully functional local simulation** using real ACID **Delta Lake** tables (`_delta_log/` via `deltalake`), **PySpark 4.3 + Delta Lake 4.5** session support, **DuckDB** SQL serving, **Streamlit + Plotly** dashboarding, and local **RBAC/ACL + PII masking**.  
> Equivalent production **Azure deployment blueprints** (ADF pipelines, Databricks PySpark job, ADLS Gen2 container/ACL specs, Azure SQL DDL, Key Vault design, and Bicep IaC) are stored under [`azure/`](azure/). **No live Azure resources are deployed in local mode.**

---

## 📌 Project Overview

CareBridge is a healthcare network operating **12 clinics and diagnostic centres across 7 cities**. Operational SQL databases, CSV clinic portals, and partner APIs generate inconsistent column names, duplicate records, late billing corrections, schema drift, out-of-order CDC streams, and sensitive patient PII (`full_name`, `date_of_birth`).

This platform solves those challenges with an end-to-end **Medallion Lakehouse Architecture**:

- **Deterministic Synthetic Data:** 44,910+ source records across 7 datasets (`seed=42`).
- **Metadata-Driven Ingestion:** Parameterized full & incremental loads driven by `config/source_config.json` with SHA-256 checksums, bounded retries, batch ledger, and commit-after-write atomic watermarks.
- **Bronze / Silver / Gold / Quarantine Zones:** Real ACID Delta Lake tables with monthly partitioning (`appointment_month`, `visit_month`, `bill_month`) and compaction.
- **Delta `MERGE` & Time Travel:** Deterministic upserts preventing duplicate counting on late billing corrections (`BILL-000001`: `1000.00 → 800.00`, not `1800.00`; `v0` preserved via Time Travel).
- **CDC & SCD Type 2 History:** Processes `INSERT`, `UPDATE`, and soft-`DELETE` tombstones with duplicate and out-of-order `source_sequence` protection. Point-in-time lookups verified for `PAT-00001` (`Mumbai → Bengaluru → Hyderabad`).
- **Data Quality & Reconciliation Gate:** Critical rules quarantine bad records and **block Gold publication** on financial/count mismatches.
- **8 Analytical SQL Queries:** Executed on DuckDB (`data/gold/carebridge.duckdb`) and exported to `reports/analytics/`.
- **Security & Governance:** Least-privilege RBAC/ACL simulator (`INGESTION_ROLE`, `TRANSFORMATION_ROLE`, `ANALYTICS_ROLE`), PII masking, and audit logging.
- **Failure-Injection Test Suite:** All 6 mandatory failure scenarios + quality gate + RBAC tests automated with evidence reports (`8/8 PASSED`).
- **Executive Dashboard:** 9-section interactive Streamlit + Plotly Control Center (`app/dashboard.py`).

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    subgraph SOURCES["SOURCE SYSTEMS (100% Synthetic)"]
        S1["Patients (4,548 CSV)"]
        S2["Appointments (16,885 CSV)"]
        S3["Visits (11,313 CSV)"]
        S4["Billing (6,293 CSV)"]
        S5["Payments (5,598 CSV)"]
        S6["Clinics (12 CSV)"]
        S7["CDC Stream (261 JSON)"]
    end

    subgraph INGEST["INGESTION LAYER (ADF Blueprint / ingestion/)"]
        CFG["source_config.json & schemas/"]
        ADF["Parameterized Ingestion + SHA-256"]
        WM["Atomic Watermark Manager"]
        LED["Ingestion Batch Ledger"]
    end

    subgraph ADLS["ADLS GEN2 LAKEHOUSE (Local Delta Simulation)"]
        LND["LANDING ZONE"]
        BRZ["BRONZE ZONE (Raw + Lineage)"]
        SLV["SILVER ZONE (Clean, MERGE, SCD2)"]
        QRN["QUARANTINE ZONE (Rejected Records)"]
        GLD["GOLD ZONE (5 Compacted KPI Tables)"]
    end

    subgraph PROC["PROCESSING LAYER (Databricks Blueprint / PySpark + Delta)"]
        DQ["Schema Drift & Data Quality Engine"]
        CDC["CDC Sequence Manager & Processor"]
        SCD["SCD Type 2 Engine"]
        GATE["Reconciliation Gate (Blocks Gold on Fail)"]
    end

    subgraph SERVE["SERVING & VISUALIZATION"]
        SQL["Azure SQL Blueprint / DuckDB (8 Queries)"]
        UI["Streamlit Control Center (Sections A-I)"]
    end

    subgraph GOV["GOVERNANCE & OBSERVABILITY"]
        SEC["Entra ID / RBAC / ACL / PII Masking"]
        KV["Key Vault Blueprint"]
        MON["JSONL Logs, Metrics & Alerts"]
    end

    SOURCES --> ADF
    CFG --> ADF
    ADF --> LND
    LND --> BRZ
    ADF --> WM
    ADF --> LED
    BRZ --> DQ
    DQ -->|Invalid| QRN
    DQ -->|Valid| SLV
    BRZ --> CDC
    CDC --> SCD
    SCD --> SLV
    SLV --> GATE
    GATE -->|PASS| GLD
    GATE -.->|FAIL: Block| MON
    GLD --> SQL
    SQL --> UI
    SEC -.-> ADLS
    SEC -.-> SQL
    KV -.-> INGEST
    MON -.-> PROC
```

---

## 📊 Dataset Inventory

| Source | Format | Load Type | Watermark Column | Rows | Notes |
| --- | --- | --- | --- | ---: | --- |
| `clinics` | CSV | `full` | — | 12 | 12 clinics across 7 cities |
| `patients` | CSV | `incremental` | `updated_at` | 4,548 | Duplicates, null PK, bad TS, future DOB |
| `appointments` | CSV | `incremental` | `updated_at` | 16,885 | Mixed casing/statuses, late arrivals, orphan FKs |
| `visits` | CSV | `full` | `visit_datetime` | 11,313 | Linked to completed appointments |
| `billing` | CSV | `incremental` | `updated_at` | 6,293 | Late adjustments, negative bills, `BILL-000001` |
| `payments` | CSV | `incremental` | `payment_datetime` | 5,598 | Paid, Partial, Overpaid, Unpaid, Failed |
| `cdc_changes` | JSON | `incremental` | `event_timestamp` | 261 | `INSERT`, `UPDATE`, soft-`DELETE`, dupes, OOO |

---

## ✅ Verified Results

- **Ingestion (Landing → Bronze):** `44,910` rows + `1` incremental billing correction
- **Silver Accepted / Quarantined:** `43,934` accepted / `15` quarantined
- **CDC & SCD Type 2 (`patient_history`):** `4,526` unique patients, `4,731` versions, `205` expired historical rows, `16` soft-delete tombstones, **`0` invariant violations**
- **SCD Type 2 Point-in-Time (`PAT-00001`):** `2024-05-01` → **Mumbai** (v1) | `2024-08-01` → **Bengaluru** (v2) | `2025-03-01` → **Hyderabad** (v3)
- **Late Billing Correction (`BILL-000001`):** `v0 = 1000.00` | Latest = `800.00` | Paid = `1000.00` | Balance = `-200.00` (`Overpaid`)
- **Gold Lineage (`total_net_revenue`):** `lineage_consistent = true`
- **RBAC Security Suite:** **9/9 PASS**
- **Failure-Injection Tests:** **8/8 pytest PASSED**, **7/7 evidence scenarios PASS** (`TEST-1` Watermark Failure, `TEST-2` Duplicate CDC, `TEST-3` Out-of-Order CDC, `TEST-4` Schema Drift, `TEST-5` Partial Failure Restart, `TEST-6` Billing Correction, `TEST-7` Gold Quality Gate Block)

---

## 🚀 Quick Start (Local Run)

```bash
# 1. Create virtualenv & install dependencies
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 2. Generate synthetic data & run full pipeline (+ incremental correction)
.venv/bin/python scripts/run_pipeline.py --regenerate --with-correction

# 3. Run all failure-injection, quality-gate & RBAC tests
.venv/bin/python scripts/run_tests.py

# 4. Launch Streamlit Executive Dashboard
.venv/bin/streamlit run app/dashboard.py
```

Open **`http://localhost:8501`** in your browser to explore all 9 dashboard sections (A–I).

---

## 🛠️ Tech Stack

- **Local Simulation:** Python 3, PySpark, Delta Lake (`deltalake` / `delta-spark`), Pandas, PyArrow, DuckDB, Streamlit, Plotly, Pytest, YAML, JSON, SQL
- **Azure Blueprints (`azure/`):** ADLS Gen2, Azure Data Factory, Azure Databricks, Azure SQL Database, Microsoft Entra ID, Azure RBAC & ACLs, Unity Catalog design, Azure Key Vault, Azure Monitor, Log Analytics, Bicep

---

## 👥 5-Member Team Ownership

| Member | Ownership | Directories / Files |
| --- | --- | --- |
| **Member 1** | Storage, Config, Security & Governance | `.env.example`, `.gitignore`, `common/`, `config/`, `security/`, `azure/adls/`, `azure/keyvault/`, `azure/infrastructure/`, `data/generated/`, `data/quarantine/`, `reports/quality/` |
| **Member 2** | ADF Ingestion, Watermarks & Bronze Zone | `ingestion/`, `azure/adf/`, `scripts/generate_data.py`, `data/landing/`, `data/bronze/`, `data/metadata/` |
| **Member 3** | PySpark, Delta Lake, CDC, SCD2 & Silver Zone | `processing/`, `cdc/`, `dimensions/`, `azure/databricks/`, `data/silver/` |
| **Member 4** | SQL Analytics, Gold Zone & Dashboard | `analytics/`, `azure/sql/`, `app/`, `data/gold/`, `reports/analytics/`, `reports/reconciliation/`, `reports/lineage/` |
| **Member 5** | Orchestration, Monitoring, Tests & Docs | `README.md`, `requirements.txt`, `orchestration/`, `monitoring/`, `tests/`, `scripts/run_pipeline.py`, `scripts/run_tests.py`, `docs/`, `data/checkpoints/`, `data/logs/`, `reports/failure_tests/` |

---

## ⚠️ Disclaimer

This is an educational hackathon project using **100% synthetic healthcare data** and local cloud simulation. It does not contain real patient data, cloud credentials, or claim production healthcare compliance certification.
