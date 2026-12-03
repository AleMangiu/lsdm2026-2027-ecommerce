"""Job 2 - distributed batch analytics read from MongoDB (Template C, module R3).

Reads `reviews` and `products` in parallel through the MongoDB Spark Connector,
joins them on parent_asin and computes, for each category:
  - number of reviews, number of reviewed products, average rating
  - top-10 products by average rating (products with >= MIN_REVIEWS_TOP reviews)

The result is semantically identical to the native MongoDB pipelines Q3-full
(benchmark/queries.py), so the two engines can be compared on time AND checked on output.

Example:
  python spark/batch_analytics.py --arch sharded --scale 2m --repeat 3
"""
import argparse
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from etl_load import build_spark  # noqa: E402

REVIEWS_SCHEMA = StructType([StructField("parent_asin", StringType()), StructField("rating", DoubleType())])
PRODUCTS_SCHEMA = StructType([StructField("parent_asin", StringType()), StructField("category", StringType()),
                              StructField("title", StringType())])


def read_collection(spark, uri, collection, schema, pipeline, partitioner):
    reader = (spark.read.format("mongodb")
              .option("connection.uri", uri)
              .option("database", config.DB_NAME)
              .option("collection", collection)
              # projection/filter pushed down to MongoDB: only the needed fields travel
              .option("aggregation.pipeline", json.dumps(pipeline))
              .schema(schema))           # explicit schema: no sampling pass for inference
    if partitioner:
        reader = reader.option("partitioner", partitioner)
    return reader.load()


def compute(reviews, products, min_reviews):
    """Join-then-aggregate, same semantics as the Mongo pipeline q3_full_join.
    Returns (per_product, per_category, top): per_product is shared by the two results and must be
    persisted by the caller, otherwise each collect() would re-read MongoDB and redo the join."""
    joined = reviews.join(products, "parent_asin")                     # inner join (shuffle/broadcast)
    per_product = (joined.groupBy("category", "parent_asin", "title")
                   .agg(F.count("*").alias("n"), F.sum("rating").alias("sum_rating")))
    per_category = (per_product.groupBy("category")
                    .agg(F.sum("n").alias("n_reviews"), F.count("*").alias("n_products"),
                         (F.sum("sum_rating") / F.sum("n")).alias("avg_rating")))
    w = Window.partitionBy("category").orderBy(F.desc("avg_rating"), F.desc("n"), F.asc("parent_asin"))
    top = (per_product.filter(F.col("n") >= min_reviews)
           .withColumn("avg_rating", F.col("sum_rating") / F.col("n"))
           .withColumn("rank", F.row_number().over(w))
           .filter("rank <= 10"))
    return per_product, per_category, top


def to_result(per_category_rows, top_rows):
    cats = sorted(per_category_rows, key=lambda r: r["category"])
    res = {"per_category": [{"category": r["category"], "n_reviews": int(r["n_reviews"]),
                             "n_products": int(r["n_products"]), "avg_rating": float(r["avg_rating"])}
                            for r in cats],
           "top10": {}}
    for r in sorted(top_rows, key=lambda r: (r["category"], r["rank"])):
        res["top10"].setdefault(r["category"], []).append(
            {"parent_asin": r["parent_asin"], "title": r["title"], "n": int(r["n"]),
             "avg_rating": float(r["avg_rating"])})
    return res


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--arch", choices=list(config.URIS), required=True)
    p.add_argument("--scale", choices=list(config.SCALES), required=True)
    p.add_argument("--uri")
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--master", default="local[2]")
    p.add_argument("--driver-memory", default="2g")
    p.add_argument("--min-reviews", type=int, default=config.MIN_REVIEWS_TOP)
    p.add_argument("--partitioner", default=None,
                   help="connector partitioner class; default SamplePartitioner. NB: ShardedPartitioner "
                        "does not support hashed shard keys, so it is not usable here")
    p.add_argument("--results-dir", default=str(config.RESULTS_DIR))
    args = p.parse_args()

    uri = args.uri or config.URIS[args.arch]
    spark = build_spark("batch_analytics", args.master, args.driver_memory, with_connector=True)
    rev_pipe = [{"$match": {"is_benchmark": {"$ne": True}}},
                {"$project": {"_id": 0, "parent_asin": 1, "rating": 1}}]
    prod_pipe = [{"$project": {"_id": 0, "parent_asin": 1, "category": 1, "title": 1}}]

    results_dir = Path(args.results_dir)
    (results_dir / "analytics").mkdir(parents=True, exist_ok=True)
    times_csv = results_dir / "analytics_times.csv"
    new = not times_csv.exists()
    with open(times_csv, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["timestamp", "arch", "scale", "engine", "run", "seconds", "status"])
        for run in range(1, args.repeat + 1):
            t0 = time.perf_counter()
            reviews = read_collection(spark, uri, config.REVIEWS, REVIEWS_SCHEMA, rev_pipe, args.partitioner)
            products = read_collection(spark, uri, config.PRODUCTS, PRODUCTS_SCHEMA, prod_pipe, args.partitioner)
            per_product, per_category, top = compute(reviews, products, args.min_reviews)
            # one read + one join per run (like $facet in MongoDB): the two actions reuse per_product
            per_product.persist()
            res = to_result(per_category.collect(), top.collect())
            per_product.unpersist()
            dt = time.perf_counter() - t0
            w.writerow([datetime.now().isoformat(timespec="seconds"), args.arch, args.scale, "spark", run,
                        round(dt, 3), "ok"])
            f.flush()
            print(f"run {run}: {dt:.1f}s  (input partitions: reviews={reviews.rdd.getNumPartitions()})")
    with open(results_dir / "analytics" / f"spark_{args.arch}_{args.scale}.json", "w") as out:
        json.dump(res, out, indent=2)
    for c in res["per_category"]:
        print(c)
    spark.stop()


if __name__ == "__main__":
    main()
