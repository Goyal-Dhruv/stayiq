# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML signal check: which problem is worth solving?
# MAGIC Runs on the **full** `samples.wanderbricks` data (read-only). Nothing is written anywhere.
# MAGIC
# MAGIC Tests five candidate ML problems and prints how much real signal each has:
# MAGIC 1. **Cancellation:** will a booking be cancelled? (final outcomes only: cancelled vs completed)
# MAGIC 2. **Nightly price:** can property features explain the price? (and is it just a formula?)
# MAGIC 3. **Reviews:** is the text real or templated? does it carry the rating?
# MAGIC 4. **Support:** do unhappy support conversations relate to cancellations?
# MAGIC 5. **Payments:** do payment outcomes relate to cancellations (and is that leakage)?
# MAGIC
# MAGIC Run every cell top to bottom, then copy the outputs of cells 3–8 back to Claude.

# COMMAND ----------

# Cell 1 · libraries (skip if it says already installed)
%pip install -q scikit-learn
dbutils.library.restartPython()

# COMMAND ----------

# Cell 2 · build one booking table with every candidate feature
from pyspark.sql import functions as F, Window as W
import pandas as pd, numpy as np

S = "samples.wanderbricks"
b = spark.table(f"{S}.bookings")
p = spark.table(f"{S}.properties").select("property_id", "host_id", "destination_id", "property_type",
                                         "base_price", "max_guests", "bedrooms", "bathrooms")
d = spark.table(f"{S}.destinations").select("destination_id", "destination", "country")
u = spark.table(f"{S}.users").select("user_id", "user_type", "is_business",
                                    F.col("country").alias("user_country"),
                                    F.col("created_at").alias("user_created_at"))
h = spark.table(f"{S}.hosts").select("host_id", F.col("rating").alias("host_rating"), "is_verified", "is_active")

prior = W.partitionBy("user_id").orderBy("created_at").rowsBetween(W.unboundedPreceding, -1)
df = (b.join(p, "property_id", "left").join(d, "destination_id", "left")
       .join(u, "user_id", "left").join(h, "host_id", "left")
       .withColumn("lead_days", F.datediff("check_in", F.to_date("created_at")))
       .withColumn("nights", F.datediff("check_out", "check_in"))
       .withColumn("nightly", F.col("total_amount") / F.greatest("nights", F.lit(1)))
       .withColumn("price_vs_base", F.col("nightly") / F.col("base_price"))
       .withColumn("guest_ratio", F.col("guests_count") / F.col("max_guests"))
       .withColumn("user_prior_bookings", F.count("*").over(prior))
       .withColumn("user_prior_cancels",
                   F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).over(prior))
       .withColumn("user_age_days", F.datediff(F.to_date("created_at"), F.to_date("user_created_at"))))

pdf = df.toPandas()
final = pdf[pdf.status.isin(["cancelled", "completed"])].copy()
final["y"] = (final.status == "cancelled").astype(int)
print(f"all bookings: {len(pdf):,}   final outcomes: {len(final):,}   cancel rate among final: {final.y.mean():.3f}")

# COMMAND ----------

# Cell 3 · CANCELLATION: does the cancel rate move with any feature?
def by_bucket(col, q=5):
    s = final[[col, "y"]].dropna()
    if s[col].nunique() > q:
        s["bucket"] = pd.qcut(s[col], q, duplicates="drop")
    else:
        s["bucket"] = s[col]
    g = s.groupby("bucket", observed=True)["y"].agg(["mean", "size"])
    return g, g["mean"].max() - g["mean"].min()

rows = []
for col in ["lead_days", "nights", "guests_count", "guest_ratio", "total_amount", "nightly",
            "price_vs_base", "base_price", "user_prior_bookings", "user_prior_cancels",
            "user_age_days", "host_rating"]:
    _, spread = by_bucket(col)
    rows.append((col, round(spread, 3)))
for col in ["property_type", "user_type", "is_business", "is_verified", "is_active", "country"]:
    g = final.groupby(col)["y"].agg(["mean", "size"])
    g = g[g["size"] >= 200]
    rows.append((col, round(g["mean"].max() - g["mean"].min(), 3) if len(g) > 1 else None))

print("Cancel-rate spread between best and worst bucket (bigger = more signal; < 0.03 ≈ noise)")
for r in sorted(rows, key=lambda r: -(r[1] or 0)):
    print(f"  {r[0]:22s} {r[1]}")

# COMMAND ----------

# Cell 4 · CANCELLATION: quick model with a time-based split
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score, average_precision_score

num = ["lead_days", "nights", "guests_count", "guest_ratio", "total_amount", "nightly", "price_vs_base",
       "base_price", "max_guests", "bedrooms", "bathrooms", "host_rating",
       "user_prior_bookings", "user_prior_cancels", "user_age_days"]
cat = ["property_type", "user_type", "country"]

def cancel_auc(cols_num, cols_cat, label):
    X = pd.get_dummies(final[cols_num + cols_cat], columns=cols_cat, dummy_na=True).astype(float)
    order = np.argsort(final["created_at"].values)
    X, y = X.iloc[order], final["y"].iloc[order]
    cut = int(len(X) * 0.8)
    m = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05, random_state=0)
    m.fit(X[:cut], y[:cut])
    p = m.predict_proba(X[cut:])[:, 1]
    print(f"  {label:38s} ROC-AUC {roc_auc_score(y[cut:], p):.3f}   "
          f"PR-AUC {average_precision_score(y[cut:], p):.3f}   (base rate {y[cut:].mean():.3f})")

print("Cancellation model (ROC-AUC 0.50 = coin flip; 0.60+ = some signal; 0.70+ = useful)")
cancel_auc(num, cat, "all features")
cancel_auc([c for c in num if not c.startswith("user_prior")], cat, "without user history")

# COMMAND ----------

# Cell 5 · NIGHTLY PRICE: real signal, or just a formula?
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import r2_score

pp = pdf.dropna(subset=["nightly", "base_price"]).copy()
print(f"corr(nightly, base_price) = {pp.nightly.corr(pp.base_price):.3f}")
print(f"nightly / base_price: median {pp.price_vs_base.median():.3f}, "
      f"p10 {pp.price_vs_base.quantile(.1):.3f}, p90 {pp.price_vs_base.quantile(.9):.3f}")

feat_num = ["max_guests", "bedrooms", "bathrooms", "guests_count", "nights", "lead_days", "host_rating"]
feat_cat = ["property_type", "country"]
X = pd.get_dummies(pp[feat_num + feat_cat], columns=feat_cat, dummy_na=True).astype(float)
y = pp["nightly"]
cut = int(len(X) * 0.8)
m = HistGradientBoostingRegressor(max_iter=300, random_state=0).fit(X[:cut], y[:cut])
print(f"R² predicting nightly price WITHOUT base_price: {r2_score(y[cut:], m.predict(X[cut:])):.3f}  (0 = no signal, 1 = perfect)")

# Is base_price itself explainable from the property (a 'fair price' model)?
props = spark.table(f"{S}.properties").join(d, "destination_id").toPandas()
Xp = pd.get_dummies(props[["max_guests", "bedrooms", "bathrooms", "property_type", "country"]],
                    columns=["property_type", "country"], dummy_na=True).astype(float)
cutp = int(len(Xp) * 0.8)
mp = HistGradientBoostingRegressor(max_iter=300, random_state=0).fit(Xp[:cutp], props.base_price[:cutp])
print(f"R² predicting a property's base_price from its features: {r2_score(props.base_price[cutp:], mp.predict(Xp[cutp:])):.3f}")

# COMMAND ----------

# Cell 6 · REVIEWS: real text or templates? does text carry the rating?
r = spark.table(f"{S}.reviews").toPandas()
print(f"reviews: {len(r):,}   distinct comments: {r.comment.nunique():,}  ({r.comment.nunique()/len(r):.1%} unique)")
print("rating distribution:\n", r.rating.value_counts().sort_index().to_string())
print("\n10 most repeated comments:")
print(r.comment.value_counts().head(10).to_string())
print("\naverage rating for the 5 most common comments:")
top = r.comment.value_counts().head(5).index
print(r[r.comment.isin(top)].groupby("comment").rating.agg(["mean", "std", "size"]).to_string())

# COMMAND ----------

# Cell 7 · SUPPORT: do unhappy conversations relate to cancellations?
msgs = (spark.table(f"{S}.customer_support_logs")
          .select("ticket_id", "user_id", F.explode("messages").alias("m"))
          .select("ticket_id", "user_id", "m.sender", "m.sentiment"))
mp_ = msgs.toPandas()
print("sentiment by sender:\n", mp_.groupby(["sender", "sentiment"]).size().unstack(fill_value=0).to_string())
neg_users = set(mp_[mp_.sentiment.astype(str).str.lower().str.contains("neg")].user_id)
any_users = set(mp_.user_id)
f2 = final.assign(grp=np.where(final.user_id.isin(neg_users), "negative support",
                     np.where(final.user_id.isin(any_users), "support, not negative", "no support")))
print("\ncancel rate by support history:\n", f2.groupby("grp").y.agg(["mean", "size"]).to_string())

# COMMAND ----------

# Cell 8 · PAYMENTS: related to cancellation? (and when do they happen?)
pay = spark.table(f"{S}.payments").toPandas()
j = final.merge(pay[["booking_id", "status", "payment_method", "payment_date"]]
                .rename(columns={"status": "pay_status"}), on="booking_id", how="left")
print("payment status × booking outcome (cancel rate):\n",
      j.groupby(j.pay_status.fillna("no payment")).y.agg(["mean", "size"]).to_string())
print("\npayment method (cancel rate):\n", j.groupby("payment_method").y.agg(["mean", "size"]).to_string())
jj = j.dropna(subset=["payment_date"])
lag = (pd.to_datetime(jj.payment_date, utc=True) - pd.to_datetime(jj.created_at, utc=True)).dt.days
print(f"\npayment date minus booking date (days): median {lag.median()}, p10 {lag.quantile(.1)}, p90 {lag.quantile(.9)}")