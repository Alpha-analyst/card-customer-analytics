# Credit Card Customer Analytics on Databricks

**Live dashboard:** https://alpha-analyst.github.io/card-customer-analytics/

Which credit card customers will miss their next payment, how many of them can a collections team reach, and how much money is at risk? This project answers that for 30,000 real card customers with PySpark, SQL and Python, written as a Databricks job.

![Dashboard](docs/screenshot.png)

## What the data shows

- Customers two or more months late are 10% of the book but **33% of defaults**. About 70% of them default.
- **48% of defaulters were not late at all in September**, so chasing late customers alone misses almost half.
- Contacting the riskiest 20% by model score reaches **51% of defaulters**.
- Customers who are up to date, carry a balance and use half or more of their limit hold 59.5% of the money owed, but default less often than average (14.7% against 22.1%).
- Base-case expected loss is NT$239m, 15.5% of the September balance. If default risk rises by half, it becomes NT$352m.

## How it works

| Step | What it does | Where |
|---|---|---|
| 1. Bronze | Loads the raw file with clear column names | `notebooks/01_bronze.py` |
| 2. Silver | Cleans customers, reshapes six months into 180,000 rows, runs 17 data checks and stops the job if one fails | `notebooks/02_silver.py`, `cardlib/quality.py` |
| 3. Gold | Customer groups, monthly trend, roll rates and limit use, in SQL (CTEs, window functions) | `notebooks/03_gold.py`, `sql/` |
| 4. Model | Late-payment model, validation, contact sensitivity and loss scenarios | `notebooks/04_model.py`, `cardlib/model.py` |
| Dashboard | One web page with the results | `docs/index.html` |
| Power BI | 15 DAX measures on the gold tables | `powerbi/measures.dax` |

**Data checks.** Twelve must pass, including that monthly bills and payments tie to the raw file exactly. Five are notes: 345 education and 54 marriage codes missing from the data dictionary, 1,930 customers with a credit balance, 2,115 over their limit, and 35 repeated records.

**Model.** Each customer is scored by a model that never saw them (5-fold).

| Model | AUC | KS |
|---|---:|---:|
| Gradient boosting (used) | 0.784 | 0.432 |
| Logistic regression | 0.773 | 0.419 |
| Simple rule: months late in September | 0.699 | 0.372 |

Predicted and actual default rates are within 1.1 points in all ten risk groups. Sex, age, marriage and education are left out of the model on purpose.

## Run it

On your computer (Java 17 or 21 and Python 3.11+):

```
pip install -e ".[dev]"
python run_local.py
pytest
```

On Databricks (serverless, using the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/)):

```
databricks bundle deploy
databricks bundle run card_analytics
```

It writes to `workspace.card_analytics`. To use another place: `--var catalog=... --var schema=...`.

## Limits

- **Not yet run on a Databricks workspace.** The four notebooks run in job order on open-source Spark 4.0 in the tests, with stand-ins for `dbutils` and `display`. Tables are Parquet there and would be Delta on Databricks.
- **The DAX has not been run in Power BI.** Tests only confirm that every column and measure it names exists.
- The data is from one bank in Taiwan in 2005, during a card debt crisis. The findings do not describe today's customers or any other country.
- The file has bills and payments per month, not single purchases, so there is no spending by shop or category.
- The share of the balance lost on default (50%, 75% or 90%) is an assumption.
- Repayment status 0 and -2 are not in the official data dictionary. They are read as "carries a balance" and "no new spending", the usual interpretation.
- "1 month late" is almost never used before September in the source, so late trends use two or more months.

## Data

Yeh, I. (2009). *Default of Credit Card Clients*. UCI Machine Learning Repository. https://doi.org/10.24432/C55S3H. Licensed under CC BY 4.0. The CSV copy here is unchanged. The code is MIT licensed.
