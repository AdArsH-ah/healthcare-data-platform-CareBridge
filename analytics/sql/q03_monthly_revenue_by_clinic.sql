-- Query 3: Monthly gross revenue, discounts, and net revenue by clinic
SELECT
    b.bill_month,
    c.clinic_id,
    c.clinic_name,
    c.city,
    COUNT(DISTINCT b.bill_id) AS total_bills,
    ROUND(SUM(b.gross_amount), 2) AS gross_revenue,
    ROUND(SUM(b.discount_amount), 2) AS total_discounts,
    ROUND(SUM(b.net_amount), 2) AS net_revenue
FROM silver_billing b
JOIN silver_visits v ON b.visit_id = v.visit_id
JOIN silver_clinics c ON v.clinic_id = c.clinic_id
GROUP BY 1, 2, 3, 4
ORDER BY b.bill_month DESC, net_revenue DESC;
