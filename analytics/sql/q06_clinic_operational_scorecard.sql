-- Query 6: Clinic operational scorecard combining appointments, visits, and billing
WITH appt_agg AS (
    SELECT
        clinic_id,
        COUNT(*) AS total_appointments,
        SUM(CASE WHEN appointment_status = 'Completed' THEN 1 ELSE 0 END) AS completed_appointments,
        ROUND(100.0 * SUM(CASE WHEN appointment_status = 'Completed' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS completion_rate_pct
    FROM silver_appointments
    GROUP BY clinic_id
),
visit_agg AS (
    SELECT
        clinic_id,
        COUNT(*) AS total_visits,
        COUNT(DISTINCT patient_id) AS unique_patients
    FROM silver_visits
    GROUP BY clinic_id
),
bill_agg AS (
    SELECT
        v.clinic_id,
        COUNT(DISTINCT b.bill_id) AS total_bills,
        ROUND(SUM(b.gross_amount), 2) AS gross_revenue,
        ROUND(SUM(b.net_amount), 2) AS net_revenue
    FROM silver_billing b
    JOIN silver_visits v ON b.visit_id = v.visit_id
    GROUP BY v.clinic_id
)
SELECT
    c.clinic_id,
    c.clinic_name,
    c.city,
    c.region,
    COALESCE(a.total_appointments, 0) AS total_appointments,
    COALESCE(a.completion_rate_pct, 0) AS completion_rate_pct,
    COALESCE(v.total_visits, 0) AS total_visits,
    COALESCE(v.unique_patients, 0) AS unique_patients,
    COALESCE(b.total_bills, 0) AS total_bills,
    COALESCE(b.gross_revenue, 0) AS gross_revenue,
    COALESCE(b.net_revenue, 0) AS net_revenue,
    ROUND(COALESCE(b.net_revenue, 0) / NULLIF(COALESCE(v.total_visits, 0), 0), 2) AS avg_revenue_per_visit
FROM silver_clinics c
LEFT JOIN appt_agg a ON c.clinic_id = a.clinic_id
LEFT JOIN visit_agg v ON c.clinic_id = v.clinic_id
LEFT JOIN bill_agg b ON c.clinic_id = b.clinic_id
ORDER BY net_revenue DESC;
