"""Shared constants (Milestone 1: frozen names, ports and scales)."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
PREPARED_DIR = DATA_DIR / "prepared"
RESULTS_DIR = ROOT / "results"

DB_NAME = "ecommerce_db"
PRODUCTS = "products"
REVIEWS = "reviews"

CATEGORIES = ["All_Beauty", "Appliances", "Amazon_Fashion"]

# Single node is a 1-member replica set reached directly; the cluster is reached through mongos.
URIS = {
    "single": "mongodb://localhost:27017/?directConnection=true",
    "sharded": "mongodb://localhost:27018/",
}

# "10k" is the mini-sample for the Milestone 2 integration test
SCALES = {"10k": 10_000, "500k": 500_000, "2m": 2_000_000}
SEED = 42

# 2x2 matrix: (scale, clients) -> configuration label
CONFIGS = {("500k", 20): "C1", ("500k", 80): "C2", ("2m", 20): "C3", ("2m", 80): "C4"}

# Analytics (Q3-full and Spark): minimum number of reviews for a product to enter the top-10
MIN_REVIEWS_TOP = 20

MONGO_SPARK_PACKAGE = "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0"
