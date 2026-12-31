"""Late-payment model, its validation, and the sensitivity and scenario tables.

Sex, age, marriage and education are left out of the model on purpose: a lender should not
score people on them.
"""
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, roc_auc_score, roc_curve
from sklearn.model_selection import StratifiedKFold, cross_val_predict
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

SEED = 42
LGD = 0.75                     # assumption: share of the balance lost when a customer defaults
PD_SHOCKS = [0.8, 1.0, 1.2, 1.5]
LGDS = [0.50, 0.75, 0.90]
CONTACT = [0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.40, 0.50]


def features(raw):
    """raw: the bronze table as pandas."""
    s = raw[[f"status_{i}" for i in range(1, 7)]]
    x = pd.DataFrame(index=raw.index)
    for i in range(1, 7):
        x[f"late_months_{i}"] = s[f"status_{i}"].clip(lower=0)
    x["late_now"] = (s["status_1"] >= 1).astype(int)
    x["late_2plus_now"] = (s["status_1"] >= 2).astype(int)
    x["times_late"] = (s >= 1).sum(axis=1)
    x["carries_balance"] = (s["status_1"] == 0).astype(int)
    x["log_limit"] = np.log(raw["credit_limit"])
    bills = raw[[f"bill_{i}" for i in range(1, 7)]].clip(lower=0)
    x["utilisation"] = (bills["bill_1"] / raw["credit_limit"]).clip(upper=2)
    x["avg_utilisation"] = (bills.mean(axis=1) / raw["credit_limit"]).clip(upper=2)
    for i in range(1, 6):  # payment in month i settles the bill of month i+1 (one month earlier)
        due = bills[f"bill_{i + 1}"]
        x[f"paid_share_{i}"] = np.where(due > 0, raw[f"payment_{i}"] / due.replace(0, 1), 1).clip(0, 1)
    x["log_paid"] = np.log1p(raw[[f"payment_{i}" for i in range(1, 7)]].sum(axis=1))
    return x


def models():
    return {"Logistic regression": make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000)),
            "Gradient boosting": HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, max_leaf_nodes=15,
                                                                 min_samples_leaf=50, random_state=SEED)}


def ks(y, p):
    fpr, tpr, _ = roc_curve(y, p)
    return float((tpr - fpr).max())


def score(raw):
    """Every customer is scored by a model that never saw them (5-fold)."""
    x, y = features(raw), raw["defaulted"].to_numpy()
    folds = StratifiedKFold(5, shuffle=True, random_state=SEED)
    p = {n: cross_val_predict(m, x, y, cv=folds, method="predict_proba")[:, 1] for n, m in models().items()}
    p["Simple rule: months late in September"] = raw["status_1"].clip(lower=0).to_numpy() / 8
    metrics = [{"model": n, "auc": round(float(roc_auc_score(y, v)), 4), "ks": round(ks(y, v), 4),
                "brier": round(float(brier_score_loss(y, v)), 4) if "rule" not in n else None} for n, v in p.items()]
    return pd.DataFrame({"customer_id": raw["customer_id"], "probability": p["Gradient boosting"].round(6),
                         "defaulted": y, "balance": raw["bill_1"].clip(lower=0)}), pd.DataFrame(metrics)


def calibration(scores):
    d = scores.sort_values("probability", kind="stable").reset_index(drop=True)
    d["decile"] = d.index * 10 // len(d) + 1
    return d.groupby("decile").agg(customers=("defaulted", "size"), predicted=("probability", "mean"),
                                   actual=("defaulted", "mean")).round(4).reset_index()


def contact_sensitivity(scores):
    """If collections can call only the riskiest X% of customers, how many defaulters do they reach?"""
    d = scores.sort_values(["probability", "customer_id"], ascending=[False, True]).reset_index(drop=True)
    rows = []
    for share in CONTACT:
        top = d.iloc[: round(len(d) * share)]
        rows.append({"contact_share": share, "customers": len(top), "defaulters_reached": int(top.defaulted.sum()),
                     "share_of_defaulters": round(top.defaulted.sum() / d.defaulted.sum(), 4),
                     "hit_rate": round(top.defaulted.mean(), 4)})
    return pd.DataFrame(rows)


def expected_loss(scores, shock=1.0, lgd=LGD):
    return float((np.minimum(scores.probability * shock, 1) * scores.balance * lgd).sum())


def loss_scenarios(scores):
    return pd.DataFrame([{"pd_shock": s, "lgd": g, "expected_loss": round(expected_loss(scores, s, g)),
                          "share_of_balance": round(expected_loss(scores, s, g) / scores.balance.sum(), 4)}
                         for g in LGDS for s in PD_SHOCKS])
