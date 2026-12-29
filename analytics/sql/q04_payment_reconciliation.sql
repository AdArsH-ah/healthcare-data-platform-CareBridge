-- Query 4: Billing and payment reconciliation (Unpaid, Partially Paid, Paid, Overpaid)
WITH valid_payments AS (
    SELECT
        bill_id,
        ROUND(SUM(CASE WHEN payment_status IN ('Success', 'Partial') THEN payment_amount ELSE 0 END), 2) AS total_paid
    FROM silver_payments
    GROUP BY bill_id
),
reconciled AS (
    SELECT
        b.bill_id,
        b.visit_id,
        b.bill_date,
        ROUND(b.net_amount, 2) AS net_amount,
        COALESCE(p.total_paid, 0.0) AS total_paid,
        ROUND(b.net_amount - COALESCE(p.total_paid, 0.0), 2) AS balance_due,
        CASE
            WHEN COALESCE(p.total_paid, 0.0) = 0 THEN 'Unpaid'
            WHEN COALESCE(p.total_paid, 0.0) < b.net_amount - 0.01 THEN 'Partially Paid'
            WHEN COALESCE(p.total_paid, 0.0) > b.net_amount + 0.01 THEN 'Overpaid'
            ELSE 'Paid'
        END AS reconciliation_status
    FROM silver_billing b
    LEFT JOIN valid_payments p ON b.bill_id = p.bill_id
)
SELECT
    reconciliation_status,
    COUNT(*) AS bill_count,
    ROUND(SUM(net_amount), 2) AS total_billed_net,
    ROUND(SUM(total_paid), 2) AS total_collected,
    ROUND(SUM(balance_due), 2) AS net_balance_due
FROM reconciled
GROUP BY reconciliation_status
ORDER BY bill_count DESC;
