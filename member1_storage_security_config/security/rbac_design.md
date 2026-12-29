# Azure RBAC & Unity Catalog Governance Design

## Scope Hierarchy
1. **Subscription / Resource Group (`rg-carebridge-{env}`)**: No broad Contributor access for human analysts.
2. **ADLS Gen2 (`stcarebridge{env}001`)**:
   - `INGESTION_ROLE` → Storage Blob Data Contributor (scoped to `landing/`, `bronze/`, `quarantine/`)
   - `TRANSFORMATION_ROLE` → Storage Blob Data Reader on `landing/bronze`, Contributor on `silver/gold/quarantine`
   - `ANALYTICS_ROLE` → Storage Blob Data Reader on `gold/` only (enforced via POSIX ACLs)
3. **Unity Catalog (3-level namespace: `carebridge_cat.<schema>.<table>`)**:
   - `carebridge_cat.bronze.*` → Denied to `grp-cb-analytics-readonly`
   - `carebridge_cat.silver.patient_history` → Column masks applied on `full_name` and `date_of_birth`
   - `carebridge_cat.gold.*` → `SELECT` granted to `grp-cb-analytics-readonly`

## Secret Management (Azure Key Vault)
- Secrets stored in `kv-carebridge-{env}-001` with RBAC enabled and 90-day soft delete.
- Accessed exclusively via **Managed Identity** — zero secrets, tokens, or connection strings committed to Git.
