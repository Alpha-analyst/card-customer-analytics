"""Bronze: read the raw file exactly as published, with clear column names."""
import pandas as pd

# Column number suffix -> month. The file counts backwards from September 2005.
MONTHS = {1: "2005-09-01", 2: "2005-08-01", 3: "2005-07-01", 4: "2005-06-01", 5: "2005-05-01", 6: "2005-04-01"}
STATUS_COLS = {1: "PAY_0", 2: "PAY_2", 3: "PAY_3", 4: "PAY_4", 5: "PAY_5", 6: "PAY_6"}  # the source has no PAY_1


def read_raw(path):
    df = pd.read_csv(path)
    df.columns = [c.strip() for c in df.columns]
    names = {"ID": "customer_id", "LIMIT_BAL": "credit_limit", "SEX": "sex", "EDUCATION": "education",
             "MARRIAGE": "marriage", "AGE": "age", "default.payment.next.month": "defaulted"}
    for i, col in STATUS_COLS.items():
        names[col] = f"status_{i}"
        names[f"BILL_AMT{i}"] = f"bill_{i}"
        names[f"PAY_AMT{i}"] = f"payment_{i}"
    return df.rename(columns=names).astype("int64")


def bronze(spark, path):
    return spark.createDataFrame(read_raw(path))
