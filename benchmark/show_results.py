"""Exam demo: prints REAL answers of the workload, not only their timings.

Uses the same filters, projections and pipelines as the benchmark (benchmark/queries.py) and the
analytics JSON written by Spark and by the native pipelines, so what is shown is exactly what was measured:

  0. data loaded and, on the cluster, documents/chunks per shard
  1. Q1  reviews of one product              + explain (SINGLE_SHARD on the cluster)
  2. Q2  rating >= 4 in a 3-day window       + explain (SHARD_MERGE on 3 shards)
  3. Q3  5 products joined with their reviews ($lookup): count and average rating
  4. Spark batch analytics: per-category statistics and top products
  5. correctness check: Spark vs the two native MongoDB pipelines

Usage:  python benchmark/show_results.py --arch sharded --scale 10k --results-dir results_demo
"""
import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path

from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402
import queries as Q  # noqa: E402


def title(text):
    print(f"\n{'=' * 78}\n{text}\n{'=' * 78}")


def cut(s, n):
    s = (s or "").replace("\n", " ")
    return s if len(s) <= n else s[: n - 1] + "…"


def show_explain(db, flt, projection):
    s = Q.summarize_explain(Q.explain_find(db, flt, projection))
    print(f"  explain: top stage {s['top_stage']} | shards targeted {s['n_shards_targeted']} "
          f"{('(' + s['shards'] + ')') if s['shards'] else ''} | IXSCAN {s['uses_ixscan']} | "
          f"COLLSCAN {s['uses_collscan']} | keys examined {s['totalKeysExamined']} | "
          f"docs returned {s['nReturned']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--arch", choices=list(config.URIS), default="sharded")
    ap.add_argument("--scale", choices=list(config.SCALES), default="10k")
    ap.add_argument("--uri")
    ap.add_argument("--window-days", type=int, default=3)
    ap.add_argument("--results-dir", default=str(config.RESULTS_DIR))
    args = ap.parse_args()
    res = Path(args.results_dir)

    client = MongoClient(args.uri or config.URIS[args.arch], serverSelectionTimeoutMS=20000)
    db = client[config.DB_NAME]
    reviews, products = db[config.REVIEWS], db[config.PRODUCTS]

    # ------------------------------------------------------------------ 0. data
    title(f"0. DATA in MongoDB ({args.arch}, {args.scale})")
    print(f"  reviews: {reviews.count_documents(Q.NOT_BENCHMARK)}   products: {products.estimated_document_count()}")
    if args.arch == "sharded":
        d = Q.shard_distribution(client)
        print(f"  shard key: {d['shard_key']}")
        for x in d["docs_per_shard"]:
            print(f"  {x['shard']}: {x['count']} reviews")
        print("  chunks per shard: " + ", ".join(f"{c['_id']}={c['chunks']}" for c in d["chunks_per_shard"]))

    # the 5 products with most reviews: real, non-empty answers for Q1 and Q3
    top = list(reviews.aggregate([{"$match": Q.NOT_BENCHMARK},
                                  {"$group": {"_id": "$parent_asin", "n": {"$sum": 1}}},
                                  {"$sort": {"n": -1, "_id": 1}}, {"$limit": 5}]))
    asins = [t["_id"] for t in top]

    # ------------------------------------------------------------------ 1. Q1
    asin = asins[0]
    prod = products.find_one({"parent_asin": asin}, {"_id": 0, "title": 1, "category": 1}) or {}
    flt = Q.q1_filter(asin)
    title("1. Q1  find({parent_asin}) - all reviews of one product")
    print(f"  product {asin} [{prod.get('category', '?')}] {cut(prod.get('title'), 60)}")
    docs = list(reviews.find({**flt, **Q.NOT_BENCHMARK}, Q.Q1_PROJECTION).sort("timestamp", -1))
    print(f"  {len(docs)} reviews, the 5 most recent:")
    for r in docs[:5]:
        print(f"    {r['timestamp']:%Y-%m-%d}  rating {r['rating']:.0f}  {cut(r.get('title'), 55)}")
    show_explain(db, flt, Q.Q1_PROJECTION)

    # ------------------------------------------------------------------ 2. Q2
    # the benchmark's own windows (params file); shows the one with most results among the first 200
    pfile = res / "params" / f"params_{args.scale}.json"
    if pfile.exists():
        windows = Q.decode_params(json.loads(pfile.read_text()), args.window_days)["windows"][:200]
    else:
        last = reviews.find_one({"rating": {"$gte": 4}, **Q.NOT_BENCHMARK}, sort=[("timestamp", -1)])
        windows = [(last["timestamp"] - timedelta(days=1), last["timestamp"] + timedelta(days=args.window_days - 1))]
    t1, t2 = max(windows, key=lambda w: reviews.count_documents(Q.q2_filter(*w)))
    flt = Q.q2_filter(t1, t2)
    title(f"2. Q2  rating >= 4 between {t1:%Y-%m-%d} and {t2:%Y-%m-%d} (any product)")
    docs = list(reviews.find({**flt, **Q.NOT_BENCHMARK}, Q.Q2_PROJECTION).sort("timestamp", 1))
    print(f"  {len(docs)} reviews, the first 5:")
    for r in docs[:5]:
        print(f"    {r['timestamp']:%Y-%m-%d %H:%M}  rating {r['rating']:.0f}  product {r['parent_asin']}")
    show_explain(db, flt, Q.Q2_PROJECTION)

    # ------------------------------------------------------------------ 3. Q3
    title("3. Q3  $match $in 5 products -> $lookup reviews -> count and average rating")
    for p in sorted(products.aggregate(Q.q3_pipeline(asins)), key=lambda p: -p["n_reviews"]):
        avg = f"{p['avg_rating']:.2f}" if p["avg_rating"] is not None else "  - "
        print(f"  {p['parent_asin']}  {p['n_reviews']:>4} reviews  avg {avg}  [{p['category']}] {cut(p['title'], 38)}")

    # ------------------------------------------------------------------ 4. Spark
    spark_file = res / "analytics" / f"spark_{args.arch}_{args.scale}.json"
    title(f"4. SPARK batch analytics (read from MongoDB, join + group by) - {spark_file}")
    if not spark_file.exists():
        print("  not found: run spark/batch_analytics.py first")
    else:
        out = json.loads(spark_file.read_text())
        print(f"  {'category':<16}{'reviews':>9}{'products':>10}{'avg rating':>12}")
        for c in out["per_category"]:
            print(f"  {c['category']:<16}{c['n_reviews']:>9}{c['n_products']:>10}{c['avg_rating']:>12.3f}")
        print(f"  top products (at least {config.MIN_REVIEWS_TOP} reviews):")
        for cat in sorted(out["per_category"], key=lambda c: c["category"]):
            best = out["top10"].get(cat["category"], [])[:3]
            if not best:
                print(f"    {cat['category']}: none with {config.MIN_REVIEWS_TOP}+ reviews at this scale")
            for i, p in enumerate(best, 1):
                print(f"    {cat['category']} #{i}: avg {p['avg_rating']:.2f} on {p['n']} reviews  {cut(p['title'], 40)}")

    # ------------------------------------------------------------------ 5. correctness
    title("5. CORRECTNESS  Spark vs native MongoDB pipelines (same numbers?)")
    tag = f"{args.arch}_{args.scale}"
    if spark_file.exists():
        ref = json.loads(spark_file.read_text())
        others = sorted((res / "analytics").glob(f"mongo_*_{tag}.json"))
        for other in others:
            cmp = json.loads(other.read_text())
            same_cat = len(ref["per_category"]) == len(cmp["per_category"]) and all(
                a["category"] == b["category"] and a["n_reviews"] == b["n_reviews"]
                and a["n_products"] == b["n_products"] and abs(a["avg_rating"] - b["avg_rating"]) < 1e-9
                for a, b in zip(ref["per_category"], cmp["per_category"]))
            same_top = all([p["parent_asin"] for p in ref["top10"].get(c, [])] ==
                           [p["parent_asin"] for p in cmp["top10"].get(c, [])] for c in ref["top10"])
            name = other.stem[: -len(tag) - 1]
            print(f"  spark vs {name:<20} per-category: {'OK' if same_cat else 'DIFF'}   "
                  f"top-10: {'OK' if same_top else 'DIFF'}")
        if not others:
            print("  native pipeline results not found")
    client.close()


if __name__ == "__main__":
    main()
