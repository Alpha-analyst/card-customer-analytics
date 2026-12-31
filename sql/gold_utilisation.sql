-- Default rate by how much of the credit limit is in use.
WITH banded AS (
  SELECT defaulted,
         CASE WHEN utilisation = 0 THEN 1 WHEN utilisation <= 0.1 THEN 2 WHEN utilisation <= 0.3 THEN 3
              WHEN utilisation <= 0.5 THEN 4 WHEN utilisation <= 0.7 THEN 5 WHEN utilisation <= 0.9 THEN 6
              WHEN utilisation <= 1.0 THEN 7 ELSE 8 END AS band_order
  FROM silver_customers
)
SELECT band_order,
       ELT(band_order, 'Nothing owed', 'Up to 10%', '10-30%', '30-50%', '50-70%', '70-90%', '90-100%', 'Over limit') AS band,
       COUNT(*) AS customers, ROUND(AVG(defaulted), 4) AS default_rate
FROM banded
GROUP BY band_order
ORDER BY band_order
