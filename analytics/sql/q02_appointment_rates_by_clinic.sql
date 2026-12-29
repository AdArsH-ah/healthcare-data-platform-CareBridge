-- Query 2: Appointment completion, cancellation, and no-show rates by clinic
SELECT
    c.clinic_id,
    c.clinic_name,
    c.city,
    COUNT(*) AS total_appointments,
    SUM(CASE WHEN a.appointment_status = 'Completed' THEN 1 ELSE 0 END) AS completed_count,
    SUM(CASE WHEN a.appointment_status = 'Cancelled' THEN 1 ELSE 0 END) AS cancelled_count,
    SUM(CASE WHEN a.appointment_status = 'No-Show' THEN 1 ELSE 0 END) AS no_show_count,
    ROUND(100.0 * SUM(CASE WHEN a.appointment_status = 'Completed' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS completion_rate_pct,
    ROUND(100.0 * SUM(CASE WHEN a.appointment_status = 'Cancelled' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS cancellation_rate_pct,
    ROUND(100.0 * SUM(CASE WHEN a.appointment_status = 'No-Show' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS no_show_rate_pct
FROM silver_appointments a
JOIN silver_clinics c ON a.clinic_id = c.clinic_id
GROUP BY 1, 2, 3
ORDER BY completion_rate_pct DESC;
