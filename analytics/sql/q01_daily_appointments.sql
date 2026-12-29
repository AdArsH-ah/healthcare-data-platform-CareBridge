-- Query 1: Daily appointments by clinic, city, and booking channel
SELECT
    a.appointment_date,
    c.clinic_id,
    c.clinic_name,
    c.city,
    a.booking_channel,
    COUNT(*) AS total_appointments
FROM silver_appointments a
JOIN silver_clinics c ON a.clinic_id = c.clinic_id
GROUP BY 1, 2, 3, 4, 5
ORDER BY a.appointment_date DESC, total_appointments DESC
LIMIT 500;
