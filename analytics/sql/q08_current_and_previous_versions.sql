-- Query 8: Current vs previous patient versions (SCD Type 2 audit summary)
SELECT
    patient_id,
    city,
    version_number,
    effective_from,
    effective_to,
    current_flag,
    is_deleted,
    cdc_operation
FROM silver_patient_history
WHERE patient_id IN (
    SELECT patient_id
    FROM silver_patient_history
    GROUP BY patient_id
    HAVING COUNT(*) > 1
)
ORDER BY patient_id, version_number
LIMIT 200;
