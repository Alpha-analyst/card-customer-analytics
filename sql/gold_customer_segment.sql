-- One row per customer with a behaviour group, using only what was known at the end of September 2005.
WITH history AS (
  SELECT customer_id,
         MAX(GREATEST(status, 0))                    AS worst_status,
         SUM(CASE WHEN status >= 1 THEN 1 ELSE 0 END) AS months_late,
         SUM(payment)                                AS paid_6m
  FROM silver_monthly
  GROUP BY customer_id
)
SELECT c.*, h.worst_status, h.months_late, h.paid_6m,
       CASE
         WHEN c.latest_status >= 2                           THEN 'Late 2+ months'
         WHEN c.latest_status = 1                            THEN 'Late 1 month'
         WHEN c.latest_status = 0 AND c.utilisation >= 0.5   THEN 'Carries balance, high use'
         WHEN c.latest_status = 0                            THEN 'Carries balance, low use'
         WHEN c.latest_status = -1                           THEN 'Pays in full'
         ELSE                                                     'No new spending'
       END AS segment
FROM silver_customers c
JOIN history h USING (customer_id)
