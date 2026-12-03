"""Workload definition: Q1, Q2, Q3, W1, the Q3-full analytical pipelines and explain() helpers."""
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bson.son import SON

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402

NOT_BENCHMARK = {"is_benchmark": {"$ne": True}}


# --------------------------------------------------------------------------- parameters
def build_params(db, n=1000, seed=config.SEED):
    """Real parameter values sampled from the loaded data (same file reused by both architectures)."""
    rng = random.Random(seed)
    prods = list(db[config.PRODUCTS].aggregate([
        {"$sample": {"size": n}}, {"$project": {"_id": 0, "parent_asin": 1, "category": 1}}]))
    ts = [d["timestamp"] for d in db[config.REVIEWS].aggregate([
        {"$sample": {"size": n}}, {"$project": {"_id": 0, "timestamp": 1}}])]
    rng.shuffle(prods)
    return {"products": [[p["parent_asin"], p["category"]] for p in prods],
            "window_starts": sorted(t.replace(tzinfo=timezone.utc).isoformat() for t in ts)}


def decode_params(raw, window_days):
    starts = [datetime.fromisoformat(s) for s in raw["window_starts"]]
    return {"products": raw["products"],
            "windows": [(s, s + timedelta(days=window_days)) for s in starts]}


# --------------------------------------------------------------------------- workload
Q1_PROJECTION = {"_id": 0, "user_id": 1, "rating": 1, "timestamp": 1, "helpful_vote": 1, "title": 1}
Q2_PROJECTION = {"_id": 0, "parent_asin": 1, "rating": 1, "timestamp": 1}


def q1_filter(asin):
    return {"parent_asin": asin}


def q2_filter(t1, t2):
    return {"rating": {"$gte": 4}, "timestamp": {"$gte": t1, "$lt": t2}}


def q1_point_lookup(db, rng, p):
    """Targeted: equality on the shard key -> mongos routes to ONE shard (SINGLE_SHARD)."""
    asin = rng.choice(p["products"])[0]
    return len(list(db[config.REVIEWS].find(q1_filter(asin), Q1_PROJECTION)))


def q2_range(db, rng, p):
    """Scatter-gather: no shard-key predicate -> every shard is queried and results merged (SHARD_MERGE)."""
    t1, t2 = rng.choice(p["windows"])
    return len(list(db[config.REVIEWS].find(q2_filter(t1, t2), Q2_PROJECTION)))


def q3_pipeline(asins):
    return [
        {"$match": {"parent_asin": {"$in": asins}}},
        {"$lookup": {"from": config.REVIEWS, "localField": "parent_asin", "foreignField": "parent_asin",
                     "pipeline": [{"$match": NOT_BENCHMARK}, {"$project": {"_id": 0, "rating": 1}}],
                     "as": "r"}},
        {"$project": {"_id": 0, "parent_asin": 1, "category": 1, "title": 1,
                      "n_reviews": {"$size": "$r"}, "avg_rating": {"$avg": "$r.rating"}}},
    ]


def make_q3(batch):
    def q3_lookup(db, rng, p):
        """Join + aggregation: products of a small random batch joined with their reviews ($lookup)."""
        asins = [a for a, _ in rng.sample(p["products"], batch)]
        return len(list(db[config.PRODUCTS].aggregate(q3_pipeline(asins))))
    return q3_lookup


def w1_insert(db, rng, p):
    """Concurrent writes: new reviews spread over the shards by the hashed shard key."""
    asin, cat = rng.choice(p["products"])
    db[config.REVIEWS].insert_one({
        "parent_asin": asin, "asin": asin, "category": cat,
        "user_id": f"bench_{rng.getrandbits(48):012x}",
        "rating": float(rng.randint(1, 5)), "title": "benchmark review",
        "text": "synthetic review written by the W1 workload " * 4,
        "timestamp": datetime.now(timezone.utc), "helpful_vote": 0, "verified_purchase": False,
        "is_benchmark": True})
    return 1


def cleanup_w1(db):
    return db[config.REVIEWS].delete_many({"is_benchmark": True}).deleted_count


# --------------------------------------------------------------------------- Q3-full (vs Spark)
def _facet(min_reviews):
    return {"$facet": {
        "per_category": [
            {"$group": {"_id": "$category", "n_reviews": {"$sum": "$n"}, "n_products": {"$sum": 1},
                        "sum_rating": {"$sum": "$sum_rating"}}},
            {"$project": {"_id": 0, "category": "$_id", "n_reviews": 1, "n_products": 1,
                          "avg_rating": {"$divide": ["$sum_rating", "$n_reviews"]}}},
            {"$sort": {"category": 1}}],
        "top10": [
            {"$match": {"n": {"$gte": min_reviews}}},
            {"$set": {"avg_rating": {"$divide": ["$sum_rating", "$n"]}}},
            {"$group": {"_id": "$category", "top": {"$topN": {
                "n": 10, "sortBy": {"avg_rating": -1, "n": -1, "parent_asin": 1},
                "output": {"parent_asin": "$parent_asin", "title": "$title", "n": "$n",
                           "avg_rating": "$avg_rating"}}}}}],
    }}


def q3_full_join(min_reviews=config.MIN_REVIEWS_TOP):
    """Faithful join: every product looks up its reviews ($lookup), then aggregation.
    Same semantics as spark/batch_analytics.py (join -> group by)."""
    return config.PRODUCTS, [
        {"$project": {"_id": 0, "parent_asin": 1, "category": 1, "title": 1}},
        {"$lookup": {"from": config.REVIEWS, "localField": "parent_asin", "foreignField": "parent_asin",
                     "pipeline": [{"$match": NOT_BENCHMARK}, {"$project": {"_id": 0, "rating": 1}}],
                     "as": "r"}},
        {"$project": {"parent_asin": 1, "category": 1, "title": 1,
                      "n": {"$size": "$r"}, "sum_rating": {"$sum": "$r.rating"}}},
        {"$match": {"n": {"$gt": 0}}},                       # inner-join semantics
        _facet(min_reviews)]


def q3_full_group(min_reviews=config.MIN_REVIEWS_TOP):
    """Aggregate-first rewrite: reviews are pre-aggregated per product (in parallel on the
    shards), then only one $lookup per product into the small products collection."""
    return config.REVIEWS, [
        {"$match": NOT_BENCHMARK},
        {"$group": {"_id": "$parent_asin", "n": {"$sum": 1}, "sum_rating": {"$sum": "$rating"}}},
        {"$lookup": {"from": config.PRODUCTS, "localField": "_id", "foreignField": "parent_asin",
                     "pipeline": [{"$project": {"_id": 0, "category": 1, "title": 1}}], "as": "p"}},
        {"$unwind": "$p"},                                    # inner-join semantics
        {"$project": {"_id": 0, "parent_asin": "$_id", "category": "$p.category", "title": "$p.title",
                      "n": 1, "sum_rating": 1}},
        _facet(min_reviews)]


Q3_FULL_VARIANTS = {"mongo_lookup_join": q3_full_join, "mongo_group_lookup": q3_full_group}


def run_q3_full(db, variant, timeout_min):
    coll, pipeline = Q3_FULL_VARIANTS[variant]()
    doc = next(db[coll].aggregate(pipeline, allowDiskUse=True, maxTimeMS=int(timeout_min * 60_000)))
    return {"per_category": [{k: (float(v) if k == "avg_rating" else v) for k, v in c.items()}
                             for c in doc["per_category"]],
            "top10": {g["_id"]: g["top"] for g in sorted(doc["top10"], key=lambda g: g["_id"])}}


# --------------------------------------------------------------------------- explain / diagnostics
def explain_find(db, flt, projection):
    cmd = SON([("explain", SON([("find", config.REVIEWS), ("filter", flt), ("projection", projection)])),
               ("verbosity", "executionStats")])
    return db.command(cmd)


def _stages(node, acc):
    if isinstance(node, dict):
        if isinstance(node.get("stage"), str):
            acc.add(node["stage"])
        for v in node.values():
            _stages(v, acc)
    elif isinstance(node, list):
        for v in node:
            _stages(v, acc)
    return acc


def summarize_explain(ex):
    wp = ex.get("queryPlanner", {}).get("winningPlan", {})
    top = wp.get("stage") or (wp.get("queryPlan") or {}).get("stage")
    shards = wp.get("shards") or []
    stages = _stages(wp, set())
    es = ex.get("executionStats", {})
    per_shard = (es.get("executionStages") or {}).get("shards") or []
    return {
        "top_stage": top,
        "n_shards_targeted": len(shards) if shards else 1,
        "shards": ",".join(s.get("shardName", "?") for s in shards),
        "plan_stages": "|".join(sorted(stages)),
        "uses_ixscan": "IXSCAN" in stages,
        "uses_collscan": "COLLSCAN" in stages,
        "nReturned": es.get("nReturned"),
        "totalKeysExamined": es.get("totalKeysExamined"),
        "totalDocsExamined": es.get("totalDocsExamined"),
        "executionTimeMillis": es.get("executionTimeMillis"),
        "per_shard_nReturned": ",".join(str(s.get("nReturned")) for s in per_shard),
    }


def shard_distribution(client):
    """Same information as sh.status() / getShardDistribution(): docs and chunks per shard."""
    db = client[config.DB_NAME]
    docs = [{"shard": d.get("shard", "standalone"), "count": d.get("count")}
            for d in db[config.REVIEWS].aggregate([{"$collStats": {"count": {}}}])]
    cfg = client["config"]
    meta = cfg.collections.find_one({"_id": f"{config.DB_NAME}.{config.REVIEWS}"})
    chunks = []
    if meta:
        chunks = list(cfg.chunks.aggregate([{"$match": {"uuid": meta["uuid"]}},
                                            {"$group": {"_id": "$shard", "chunks": {"$sum": 1}}},
                                            {"$sort": {"_id": 1}}]))
    return {"docs_per_shard": docs, "chunks_per_shard": chunks,
            "shard_key": meta.get("key") if meta else None}
