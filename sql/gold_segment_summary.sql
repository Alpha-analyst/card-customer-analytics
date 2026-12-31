-- Size, balance and default rate of each group, with its share of all defaults.
SELECT segment,
       COUNT(*)                                                      AS customers,
       ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4)                    AS share_of_customers,
       SUM(defaulted)                                                AS defaults,
       ROUND(AVG(defaulted), 4)                                      AS default_rate,
       ROUND(SUM(defaulted) / SUM(SUM(defaulted)) OVER (), 4)        AS share_of_defaults,
       SUM(GREATEST(latest_bill, 0))                                 AS balance,
       ROUND(SUM(GREATEST(latest_bill, 0)) / SUM(SUM(GREATEST(latest_bill, 0))) OVER (), 4) AS share_of_balance,
       ROUND(AVG(utilisation), 4)                                    AS avg_utilisation,
       RANK() OVER (ORDER BY AVG(defaulted) DESC)                    AS risk_rank
FROM gold_customer_segment
GROUP BY segment
ORDER BY risk_rank
