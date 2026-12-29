-- Query 7: Historical patient dimension lookup using SCD Type 2 effective dates
-- Demonstrates point-in-time state for PAT-00001 across three distinct timestamps (NO raw full_name/DOB exposed)
SELECT
    '2024-05-01 00:00:00' AS as_of_date,
    patient_id,
    city,
    source_system,
    version_number,
    effective_from,
    effective_to,
    current_flag,
    is_deleted
FROM silver_patient_history
WHERE patient_id = 'PAT-00001'
  AND TIMESTAMP '2024-05-01 00:00:00' BETWEEN CAST(effective_from AS TIMESTAMP) AND CAST(effective_to AS TIMESTAMP)

UNION ALL

SELECT
    '2024-08-01 00:00:00' AS as_of_date,
    patient_id,
    city,
    source_system,
    version_number,
    effective_from,
    effective_to,
    current_flag,
    is_deleted
FROM silver_patient_history
WHERE patient_id = 'PAT-00001'
  AND TIMESTAMP '2024-08-01 00:00:00' BETWEEN CAST(effective_from AS TIMESTAMP) AND CAST(effective_to AS TIMESTAMP)

UNION ALL

SELECT
    '2025-03-01 00:00:00' AS as_of_date,
    patient_id,
    city,
    source_system,
    version_number,
    effective_from,
    effective_to,
    current_flag,
    is_deleted
FROM silver_patient_history
WHERE patient_id = 'PAT-00001'
  AND TIMESTAMP '2025-03-01 00:00:00' BETWEEN CAST(effective_from AS TIMESTAMP) AND CAST(effective_to AS TIMESTAMP)
ORDER BY as_of_date;
