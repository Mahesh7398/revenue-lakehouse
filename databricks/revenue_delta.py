# Databricks notebook source
# Run as a notebook in a personal Free Edition workspace. Synthetic data only.
# This notebook is self-contained; no Azure resources or external credentials.
from pyspark.sql import functions as F, Window

# COMMAND ----------
# Unique, user-owned schema; change suffix if needed. Do not use a shared schema.
schema = "portfolio_revenue_demo"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
def table(name):
    return f"{schema}.{name}"

# COMMAND ----------
# Deterministic small source fixture using full after-images.
base = [(1,"E1",1,"UPSERT","2025-01","NA","CRM",10000),
        (2,"E2",1,"UPSERT","2025-01","APAC","Analytics",25000)]
changes = [(1,"E3",2,"UPSERT","2025-01","NA","CRM",15000),
           (2,"E4",2,"DELETE","2025-01","APAC","Analytics",25000),
           (1,"E1",1,"UPSERT","2025-01","NA","CRM",10000),
           (3,"E5",1,"UPSERT","2025-02","EMEA","Support",-100)]
cols = ["order_id","event_id","version","op","month","region","product","amount_cents"]
spark.createDataFrame(base,cols).write.format("delta").mode("overwrite").saveAsTable(table("bronze"))
spark.createDataFrame(changes,cols).write.format("delta").mode("append").saveAsTable(table("bronze"))

# COMMAND ----------
raw=spark.table(table("bronze"))
good=F.coalesce((F.col("amount_cents")>=0)&(F.col("version")>=1)&F.col("op").isin("UPSERT","DELETE"),F.lit(False))
raw.filter(~good).write.format("delta").mode("overwrite").saveAsTable(table("quarantine"))
window=Window.partitionBy("order_id").orderBy(F.desc("version"),F.desc("event_id"))
stage=raw.filter(good).withColumn("rn",F.row_number().over(window)).filter("rn=1").drop("rn")
stage.createOrReplaceTempView("latest_order_changes")
spark.sql(f"CREATE TABLE IF NOT EXISTS {table('silver')} (order_id BIGINT,event_id STRING,version BIGINT,op STRING,month STRING,region STRING,product STRING,amount_cents BIGINT) USING DELTA")
spark.sql(f"""
MERGE INTO {table('silver')} t USING latest_order_changes s
ON t.order_id = s.order_id
WHEN MATCHED AND (s.version > t.version OR (s.version = t.version AND s.event_id > t.event_id))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
# Preserve delete tombstones so old messages cannot resurrect orders.

# COMMAND ----------
gold=(spark.table(table("silver")).filter("op='UPSERT'").groupBy("month","region","product")
      .agg(F.sum("amount_cents").alias("revenue_cents"),F.count("*").alias("order_count")))
gold.write.format("delta").mode("overwrite").saveAsTable(table("gold"))
display(gold)
assert gold.count()==1 and gold.first().revenue_cents==15000
assert spark.table(table("quarantine")).count()==1
# For replay demonstration, re-run merge and verify the same totals. 
