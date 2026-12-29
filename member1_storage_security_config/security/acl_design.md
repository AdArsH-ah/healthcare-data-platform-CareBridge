# ADLS Gen2 POSIX ACL Layout (Container: `carebridge-lakehouse`)

```text
carebridge-lakehouse/
├── landing/        rwx (INGESTION), r-x (TRANSFORMATION), --- (ANALYTICS)
├── bronze/         rwx (INGESTION), r-x (TRANSFORMATION), --- (ANALYTICS)
├── silver/         --- (INGESTION), rwx (TRANSFORMATION), --- (ANALYTICS)
│   └── patient_history/   --- (INGESTION), rwx (TRANSFORMATION), --- (ANALYTICS)
├── gold/           --- (INGESTION), rwx (TRANSFORMATION), r-x (ANALYTICS)
├── quarantine/     -wx (INGESTION), rwx (TRANSFORMATION), --- (ANALYTICS)
├── metadata/       rwx (INGESTION), rwx (TRANSFORMATION), r-x (ANALYTICS)
├── checkpoints/    --- (INGESTION), rwx (TRANSFORMATION), --- (ANALYTICS)
└── logs/           -wx (INGESTION), -wx (TRANSFORMATION), r-x (ANALYTICS)
```

Retention policy:
- Landing: 90 days
- Bronze: 365 days
- Silver: 1,095 days (3 years)
- Gold: 1,825 days (5 years)
- Quarantine: 180 days
- Audit Logs: 2,555 days (7 years)
