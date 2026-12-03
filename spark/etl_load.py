"""Job 1 - ETL and parallel bulk load (Template C, module R3).

Two stages, so that BOTH architectures receive exactly the same documents:

  prepare : raw JSONL.gz -> cleaning, type normalisation, deterministic stratified
            sampling (500k or 2M, ~1/3 per category) -> Parquet in data/prepared/<scale>/
  load    : Parquet -> MongoDB (single node or mongos) with the MongoDB Spark Connector,
            timing ONLY the parallel write (results/load_times.csv)

Examples:
  python spark/etl_load.py prepare --scale 500k
  python spark/etl_load.py load --scale 500k --arch sharded
"""
import argparse
import csv
import math
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType, MapType,  # noqa: E402
                               StringType, StructField, StructType)

# Explicit schemas: no inference pass over GBs of JSON, and `details` is read as a
# map<string,string> instead of a struct with the union of every key of every category.
REVIEW_SCHEMA = StructType([
    StructField("rating", DoubleType()),
    StructField("title", StringType()),
    StructField("text", StringType()),
    StructField("asin", StringType()),
    StructField("parent_asin", StringType()),
    StructField("user_id", StringType()),
    StructField("timestamp", LongType()),          # unix epoch in milliseconds
    StructField("helpful_vote", LongType()),
    StructField("verified_purchase", BooleanType()),
])

META_SCHEMA = StructType([
    StructField("main_category", StringType()),
    StructField("title", StringType()),
    StructField("average_rating", DoubleType()),
    StructField("rating_number", LongType()),
    StructField("features", ArrayType(StringType())),
    StructField("description", ArrayType(StringType())),
    StructField("price", StringType()),            # numbers or "None" in the raw files -> cast later
    StructField("store", StringType()),
    StructField("categories", ArrayType(StringType())),
    StructField("details", MapType(StringType(), StringType())),  # heterogeneous per category
    StructField("parent_asin", StringType()),
])


def build_spark(app, master, driver_memory, with_connector):
    b = (SparkSession.builder.appName(app).master(master)
         .config("spark.driver.memory", driver_memory)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
         .config("spark.sql.shuffle.partitions", "64"))
    if with_connector:
        b = b.config("spark.jars.packages", config.MONGO_SPARK_PACKAGE)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def quotas(total, cats, avail=None):
    """Per-category quotas summing to `total` (e.g. 166667/166667/166666).

    If a category has fewer clean reviews than its equal share (possible for All_Beauty at
    2M: ~701k raw reviews vs a quota of 666,667), it takes all it has and the deficit is
    redistributed over the other categories, so the total stays exactly `total`. Quotas can
    only grow with the total, so the 500k sample remains a subset of the 2M sample.
    """
    base = math.floor(total / len(cats))
    q = {c: base for c in cats}
    for c in cats[: total - base * len(cats)]:
        q[c] += 1
    if avail is None:
        return q
    while True:
        short = [c for c in cats if avail.get(c, 0) < q[c]]
        if not short:
            return q
        deficit = sum(q[c] - avail.get(c, 0) for c in short)
        for c in short:
            q[c] = avail.get(c, 0)
        others = [c for c in cats if avail.get(c, 0) > q[c]]
        if not others:
            print(f"WARNING: not enough clean reviews for {total}: sample will have {sum(q.values())}")
            return q
        share, rest = divmod(deficit, len(others))
        for i, c in enumerate(others):
            q[c] += share + (1 if i < rest else 0)


def read_reviews(spark, data_dir):
    dfs = []
    for cat in config.CATEGORIES:
        path = str(Path(data_dir) / "reviews" / f"{cat}.jsonl.gz")
        dfs.append(spark.read.schema(REVIEW_SCHEMA).json(path).withColumn("category", F.lit(cat)))
    df = dfs[0]
    for d in dfs[1:]:
        df = df.unionByName(d)
    return df


def read_meta(spark, data_dir):
    dfs = []
    for cat in config.CATEGORIES:
        path = str(Path(data_dir) / "meta" / f"meta_{cat}.jsonl.gz")
        dfs.append(spark.read.schema(META_SCHEMA).json(path).withColumn("category", F.lit(cat)))
    df = dfs[0]
    for d in dfs[1:]:
        df = df.unionByName(d)
    return df


def clean_reviews(df):
    df = (df
          .filter(F.col("parent_asin").isNotNull() & (F.trim("parent_asin") != ""))
          .filter(F.col("user_id").isNotNull())
          .filter(F.col("rating").isNotNull() & F.col("rating").between(1.0, 5.0))
          .filter(F.col("timestamp").isNotNull() & (F.col("timestamp") > 0))
          .withColumn("parent_asin", F.trim("parent_asin"))
          .withColumn("title", F.coalesce(F.trim("title"), F.lit("")))
          .withColumn("text", F.coalesce(F.trim("text"), F.lit("")))
          .withColumn("helpful_vote", F.coalesce("helpful_vote", F.lit(0)).cast("int"))
          .withColumn("verified_purchase", F.coalesce("verified_purchase", F.lit(False)))
          # epoch ms -> timestamp (stored as a BSON Date by the connector)
          .withColumn("timestamp", (F.col("timestamp") / 1000).cast("timestamp")))
    # the raw files contain some exact duplicates of the same review
    return df.dropDuplicates(["category", "user_id", "parent_asin", "timestamp"])


def stratified_sample(df, total, seed):
    """Deterministic stratified sample: exactly quota[c] reviews per category.

    Rows are ordered by a hash of their natural key + seed (independent of Spark
    partitioning, so reruns give the same sample) and the first quota[c] rows of each
    category are kept. Because the order is fixed, the 500k sample is a subset of the
    2M sample, which makes the volume comparison C1->C3 cleaner.
    """
    avail = {r["category"]: r["n"] for r in df.groupBy("category").agg(F.count("*").alias("n")).collect()}
    equal = quotas(total, config.CATEGORIES)
    q = quotas(total, config.CATEGORIES, avail)
    if q != equal:
        print(f"NOTE: quotas rebalanced because a category is too small: {equal} -> {q} "
              f"(available: {avail}). Report this in the dataset section.")
    quota_col = F.create_map(*[x for c in config.CATEGORIES for x in (F.lit(c), F.lit(q[c]))])
    h = F.xxhash64("user_id", "parent_asin", F.col("timestamp").cast("long"), F.lit(seed))
    w = Window.partitionBy("category").orderBy(h, "user_id", "parent_asin")
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter(F.col("_rn") <= quota_col[F.col("category")])
              .drop("_rn")), q, avail


def clean_products(meta, sampled_reviews):
    sanitize = F.transform_keys("details", lambda k, v: F.regexp_replace(k, r"[.$]", "_"))
    products = (meta
                .filter(F.col("parent_asin").isNotNull() & (F.trim("parent_asin") != ""))
                .withColumn("parent_asin", F.trim("parent_asin"))
                .withColumn("price", F.col("price").cast("double"))   # "None"/"" -> null
                .withColumn("details", sanitize)                       # '.' and '$' not safe in BSON keys
                .withColumn("title", F.coalesce("title", F.lit(""))))
    # one document per parent_asin (unique index); prefer the first category in CATEGORIES order
    order = F.create_map(*[x for i, c in enumerate(config.CATEGORIES) for x in (F.lit(c), F.lit(i))])
    w = Window.partitionBy("parent_asin").orderBy(order[F.col("category")])
    products = products.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    # keep only products referenced by the sampled reviews
    referenced = sampled_reviews.select("parent_asin").distinct()
    return products.join(referenced, "parent_asin", "left_semi")


def prepare(args):
    spark = build_spark("etl_prepare", args.master, args.driver_memory, with_connector=False)
    total = config.SCALES[args.scale]
    out = Path(args.prepared_dir) / args.scale
    t0 = time.perf_counter()

    reviews = clean_reviews(read_reviews(spark, args.data_dir))
    sample, q, avail = stratified_sample(reviews, total, args.seed)
    sample = sample.repartition(args.partitions, "parent_asin")
    sample.write.mode("overwrite").parquet(str(out / "reviews"))

    sample = spark.read.parquet(str(out / "reviews"))
    products = clean_products(read_meta(spark, args.data_dir), sample)
    products.repartition(args.partitions).write.mode("overwrite").parquet(str(out / "products"))
    products = spark.read.parquet(str(out / "products"))

    n_rev = sample.groupBy("category").count().orderBy("category").collect()
    n_prod = products.count()
    covered = sample.join(products.select("parent_asin"), "parent_asin", "left_semi").count()
    print(f"\n=== prepare {args.scale} done in {time.perf_counter() - t0:.1f}s -> {out}")
    print("clean reviews available per category:", avail)
    print("quota per category:", q)
    print("sampled reviews per category:", {r['category']: r['count'] for r in n_rev})
    print(f"products: {n_prod}  | reviews whose product has metadata: {covered}/{sample.count()}")
    spark.stop()


def write_mongo(df, uri, collection, args):
    (df.write.format("mongodb")
       .mode("append")
       .option("connection.uri", uri)
       .option("database", config.DB_NAME)
       .option("collection", collection)
       .option("ordered", "false")            # unordered bulk writes: parallel-friendly
       .option("maxBatchSize", str(args.batch_size))
       .save())


def load(args):
    spark = build_spark("etl_load", args.master, args.driver_memory, with_connector=True)
    uri = args.uri or config.URIS[args.arch]
    src = Path(args.prepared_dir) / args.scale
    products = spark.read.parquet(str(src / "products"))
    reviews = spark.read.parquet(str(src / "reviews")).repartition(args.partitions)
    n_p, n_r = products.count(), reviews.count()     # counted before timing
    reviews.cache().count()                           # time the write, not the Parquet read

    from pymongo import MongoClient
    with MongoClient(uri, serverSelectionTimeoutMS=20000) as mc:
        existing = {c: mc[config.DB_NAME][c].estimated_document_count() for c in (config.PRODUCTS, config.REVIEWS)}
    if any(existing.values()) and not args.allow_append:
        sys.exit(f"Target collections are not empty {existing}: re-initialise with RESET=1 "
                 f"(scripts/run_block.sh does it) or pass --allow-append.")

    rows = []
    for name, df, n in [(config.PRODUCTS, products, n_p), (config.REVIEWS, reviews, n_r)]:
        t0 = time.perf_counter()
        write_mongo(df, uri, name, args)
        dt = time.perf_counter() - t0
        rows.append([datetime.now().isoformat(timespec="seconds"), args.arch, args.scale, name, n,
                     args.partitions, round(dt, 3), round(n / dt, 1)])
        print(f"loaded {n} docs into {name} in {dt:.1f}s ({n / dt:.0f} docs/s)")

    out = Path(args.results_dir) / "load_times.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    new = not out.exists()
    with open(out, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["timestamp", "arch", "scale", "collection", "docs", "spark_partitions",
                        "seconds", "docs_per_s"])
        w.writerows(rows)
    spark.stop()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("stage", choices=["prepare", "load"])
    p.add_argument("--scale", choices=list(config.SCALES), required=True)
    p.add_argument("--arch", choices=list(config.URIS), help="target architecture (load only)")
    p.add_argument("--uri", help="override MongoDB URI")
    p.add_argument("--data-dir", default=str(config.DATA_DIR))
    p.add_argument("--prepared-dir", default=str(config.PREPARED_DIR))
    p.add_argument("--results-dir", default=str(config.RESULTS_DIR))
    p.add_argument("--master", default="local[2]")
    p.add_argument("--driver-memory", default="2g")
    p.add_argument("--partitions", type=int, default=8, help="parallel writers / output files")
    p.add_argument("--batch-size", type=int, default=1000)
    p.add_argument("--seed", type=int, default=config.SEED)
    p.add_argument("--allow-append", action="store_true", help="load even if the collections are not empty")
    args = p.parse_args()
    if args.stage == "load" and not (args.arch or args.uri):
        p.error("load requires --arch")
    args.arch = args.arch or "custom"
    prepare(args) if args.stage == "prepare" else load(args)


if __name__ == "__main__":
    main()
