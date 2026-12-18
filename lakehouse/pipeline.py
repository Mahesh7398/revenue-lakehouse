"""Local Spark medallion pipeline: append-only streaming Bronze, rebuild Silver/Gold."""
import argparse, json, os, sqlite3, tempfile
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window, types as T
from lakehouse.contract import REGIONS, PRODUCTS

SCHEMA = T.StructType([T.StructField(n, t) for n,t in [
    ("event_id",T.StringType()), ("order_id",T.StringType()), ("version",T.LongType()),
    ("op",T.StringType()), ("order_date",T.StringType()), ("customer_id",T.StringType()),
    ("region",T.StringType()), ("product",T.StringType()), ("amount_cents",T.LongType()),
    ("_corrupt_record",T.StringType())]])

def session():
    return (SparkSession.builder.master("local[2]").appName("RevenueLakehouse")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled","false").getOrCreate())

def transform(raw):
    checks = [
        ("MALFORMED_JSON", F.col("_corrupt_record").isNull()),
        ("INVALID_VERSION", F.col("version").between(1, 2**63-1)),
        ("INVALID_OPERATION", F.col("op").isin("UPSERT", "DELETE")),
        ("INVALID_REGION", F.col("region").isin(*REGIONS)),
        ("INVALID_PRODUCT", F.col("product").isin(*PRODUCTS)),
        ("INVALID_AMOUNT", F.col("amount_cents").between(0, 10**10)),
        ("INVALID_DATE",
         F.col("order_date").rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
         & F.try_to_timestamp(
             "order_date", F.lit("yyyy-MM-dd")
         ).isNotNull())
    ]

    for name in ("event_id", "order_id", "customer_id"):
        checks.append(
            ("MISSING_" + name.upper(),
             F.length(F.trim(F.col(name))) > 0)
        )

    reason = None

    for code, condition in checks:
        failed = ~F.coalesce(condition, F.lit(False))

        if reason is None:
            reason = F.when(failed, F.lit(code))
        else:
            reason = reason.when(failed, F.lit(code))

    classified = raw.withColumn("rejection_reason", reason)

    rejected = classified.filter(
        F.col("rejection_reason").isNotNull()
    )

    accepted = classified.filter(
        F.col("rejection_reason").isNull()
    ).drop("rejection_reason", "_corrupt_record")

    ordering = [F.col(x).desc() for x in ("version","event_id","order_date","customer_id",
                "region","product","amount_cents","op")]
    window = Window.partitionBy("order_id").orderBy(*ordering)
    state = (accepted.withColumn("_rank",F.row_number().over(window))
             .filter("_rank = 1").drop("_rank"))
    live = state.filter("op = 'UPSERT'")
    gold = (live.withColumn("month",F.substring("order_date",1,7))
            .groupBy("month","region","product")
            .agg(F.sum("amount_cents").alias("revenue_cents"),F.count("*").alias("order_count")))
    return state, rejected, gold

def publish(gold, target, run_metrics):
    """Bounded aggregate only; atomic replacement on same filesystem."""
    target = Path(target)
    target.parent.mkdir(parents=True,exist_ok=True)
    fd, name = tempfile.mkstemp(dir=target.parent, suffix=".sqlite")
    os.close(fd)
    try:
        with sqlite3.connect(name) as db:
            db.execute("CREATE TABLE revenue(month TEXT, region TEXT, product TEXT, revenue_cents INTEGER, order_count INTEGER, PRIMARY KEY(month,region,product))")
            rows = gold.limit(10001).collect()
            if len(rows) > 10000:
                raise ValueError("Aggregate exceeds demo serving limit")
            db.executemany("INSERT INTO revenue VALUES(?,?,?,?,?)",
                [(r.month,r.region,r.product,r.revenue_cents,r.order_count) for r in rows])
            db.execute("CREATE TABLE run_metrics(payload TEXT NOT NULL)")
            db.execute("INSERT INTO run_metrics VALUES(?)", (json.dumps(run_metrics),))
        os.replace(name,target)
    finally:
        if os.path.exists(name):
            os.unlink(name)

def run(spark, source, root, mode="stream"):
    source, root = Path(source).resolve(), Path(root).resolve()
    root.mkdir(parents=True,exist_ok=True)
    bronze = str(root/"bronze")
    if mode == "stream":
        # Existing checkpoint is inseparable from its Bronze directory.
        if (root/"checkpoint").exists() != (root/"bronze").exists():
            raise RuntimeError("Checkpoint/Bronze mismatch; restore both or use a fresh warehouse")
        stream = spark.readStream.schema(SCHEMA).json(str(source))
        query = (stream.writeStream.format("parquet").outputMode("append")
            .option("checkpointLocation",str(root/"checkpoint"))
            .trigger(availableNow=True).start(bronze))
        query.awaitTermination()
    else:
        if (root/"checkpoint").exists():
            raise RuntimeError("Use a separate warehouse for batch mode")
        spark.read.schema(SCHEMA).json(str(source)).write.mode("overwrite").parquet(bronze)
    raw = spark.read.schema(SCHEMA).parquet(bronze)
    state, rejected, gold = transform(raw)
    for name,frame in [("silver",state),("quarantine",rejected),("gold",gold)]:
        frame.write.mode("overwrite").parquet(str(root/name))
    # Read persisted outputs so metrics refer to the same completed run.
    state = spark.read.parquet(str(root/"silver"))
    gold = spark.read.parquet(str(root/"gold"))
    metrics = dict(bronze_events=raw.count(), rejected_events=spark.read.parquet(str(root/"quarantine")).count(),
                   active_orders=state.filter("op = 'UPSERT'").count(),
                   deleted_orders=state.filter("op = 'DELETE'").count(),gold_groups=gold.count())
    publish(gold,root/"serving.sqlite",metrics)
    print(json.dumps(metrics,indent=2))
    return metrics

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--source", default="data/incoming")
    p.add_argument("--warehouse",default="warehouse")
    p.add_argument("--mode",choices=["batch","stream"],default="stream")
    a=p.parse_args()
    spark=session()
    try:
        run(spark,a.source,a.warehouse,a.mode)
    finally:
        spark.stop()
if __name__=="__main__":
    main()
