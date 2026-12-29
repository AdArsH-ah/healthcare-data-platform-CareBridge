# CareBridge Role-Based Access Matrix

> **Notice:** This is a synthetic training project. It does **not** claim production healthcare compliance certification (HIPAA, DISHA, etc.). All RBAC/ACL controls are actively enforced locally via `security/masking.py` and mirrored as Azure deployment blueprints.

| Role | Entra ID Group (Blueprint) | Landing | Bronze | Silver | Gold | Quarantine | Patient History (SCD2) | Raw PII (`full_name`, `date_of_birth`) |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `INGESTION_ROLE` | `grp-cb-adf-ingestion` | RW | RW | — | — | W | — | Denied / Masked |
| `TRANSFORMATION_ROLE` | `grp-cb-databricks-etl` | R | R | RW | RW | RW | RW | Enclave ETL Only |
| `ANALYTICS_ROLE` | `grp-cb-analytics-readonly` | — | — | — | R | — | — | Denied / Masked |

## Protected Fields
- `full_name` → Tokenized (`PATNAME-<SHA256_8>`) or dropped in Gold.
- `date_of_birth` → Generalized to birth year only (`YYYY-XX-XX`) or dropped in Gold.

## Audit Logging
Every authorization check is appended to `data/metadata/audit_log.jsonl` with UTC timestamp, role, zone, action, resource, decision (`ALLOW`/`DENY`), and policy reason.
