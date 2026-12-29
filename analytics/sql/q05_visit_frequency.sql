-- Query 5: Visit frequency using synthetic patient identifiers (NO PII exposed)
SELECT
    v.patient_id,
    COUNT(DISTINCT v.visit_id) AS visit_count,
    COUNT(DISTINCT v.clinic_id) AS distinct_clinics_visited,
    MIN(v.visit_date) AS first_visit_date,
    MAX(v.visit_date) AS last_visit_date
FROM silver_visits v
GROUP BY v.patient_id
ORDER BY visit_count DESC, v.patient_id ASC
LIMIT 100;
