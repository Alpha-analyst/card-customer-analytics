-- Where customers move from one month to the next: the roll-rate table used in card collections.
WITH bucketed AS (
  SELECT customer_id, month,
         CASE WHEN status <= 0 THEN 'Up to date' WHEN status = 1 THEN '1 month' WHEN status = 2 THEN '2 months' ELSE '3+ months' END AS bucket
  FROM silver_monthly
), moves AS (
  SELECT bucket AS from_bucket, LEAD(bucket) OVER (PARTITION BY customer_id ORDER BY month) AS to_bucket
  FROM bucketed
)
SELECT from_bucket, to_bucket, COUNT(*) AS moves,
       ROUND(COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY from_bucket), 4) AS share
FROM moves
WHERE to_bucket IS NOT NULL
GROUP BY from_bucket, to_bucket
ORDER BY from_bucket, to_bucket
