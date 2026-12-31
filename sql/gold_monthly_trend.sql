-- Portfolio by month. A payment settles the PREVIOUS month's bill, so LAG lines them up.
WITH lined_up AS (
  SELECT *, LAG(bill) OVER (PARTITION BY customer_id ORDER BY month) AS previous_bill
  FROM silver_monthly
)
SELECT month,
       SUM(bill)                                                       AS billed,
       SUM(payment)                                                    AS paid,
       ROUND(SUM(CASE WHEN previous_bill > 0 THEN payment END)
           / SUM(CASE WHEN previous_bill > 0 THEN previous_bill END), 4) AS payment_rate,
       ROUND(AVG(CASE WHEN status >= 1 THEN 1D ELSE 0D END), 4)      AS late_1plus,
       ROUND(AVG(CASE WHEN status >= 2 THEN 1D ELSE 0D END), 4)      AS late_2plus
FROM lined_up
GROUP BY month
ORDER BY month
