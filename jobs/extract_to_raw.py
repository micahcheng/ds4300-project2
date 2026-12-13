import csv, datetime as dt, gzip, json, os, tempfile
import boto3, psycopg2, pymongo
from bson import json_util

BUCKET, TODAY = "food-raw", dt.date.today().isoformat()
s3 = boto3.client("s3")
endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="food-db")["DBInstances"][0]["Endpoint"]
pg = psycopg2.connect(host=endpoint["Address"], port=endpoint["Port"], dbname="food",
                      user="etluser", password="etlpassword")   # read-only login made by load.py
baseline = json.load(open("/output/baseline_counts.json"))
now = lambda: dt.datetime.utcnow().isoformat() + "Z"

def clear_prefix(prefix):
    """Delete anything already extracted today, so a rerun replaces it instead of duplicating it."""
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=obj["Key"])

def count_csv_rows(path):
    """Count CSV records (not lines: some fields contain line breaks), minus the header."""
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        return sum(1 for _ in csv.reader(f)) - 1

def write_manifest(dataset, source_system, started, files):
    manifest = {"dataset": dataset, "source_system": source_system, "date_loaded": TODAY,
                "extract_started_at": started, "extract_finished_at": now(),
                "files": files, "total_rows": sum(f["rows"] for f in files)}
    s3.put_object(Bucket=BUCKET, Key=f"raw/{dataset}/{TODAY}/manifest.json",
                  Body=json.dumps(manifest, indent=2))
    return manifest

def extract_pg(dataset, tables):
    prefix, started, files = f"raw/{dataset}/{TODAY}/", now(), []
    clear_prefix(prefix)
    for table in tables:
        print(f"[extract] copying {table} from Postgres ...", flush=True)
        path = os.path.join(tempfile.gettempdir(), f"{table}.csv.gz")
        with gzip.open(path, "wt", encoding="utf-8") as out, pg.cursor() as cur:
            cur.copy_expert(f"COPY {table} TO STDOUT WITH CSV HEADER", out)   # exact copy, no changes
        s3.upload_file(path, BUCKET, prefix + f"{table}.csv.gz")
        files.append({"file": f"{table}.csv.gz", "rows": count_csv_rows(path),
                      "source_rows": baseline[table], "bytes": os.path.getsize(path)})
    return write_manifest(dataset, "Amazon RDS for PostgreSQL (food-db)", started, files)

def extract_mongo(dataset, collection):
    prefix, started = f"raw/{dataset}/{TODAY}/", now()
    clear_prefix(prefix)
    path, rows = os.path.join(tempfile.gettempdir(), "products.jsonl.gz"), 0
    print("[extract] copying products from MongoDB ...", flush=True)
    with gzip.open(path, "wt", encoding="utf-8") as out:
        for doc in collection.find({}):              # every field, unchanged
            out.write(json_util.dumps(doc) + "\n"); rows += 1
    s3.upload_file(path, BUCKET, prefix + "products.jsonl.gz")
    files = [{"file": "products.jsonl.gz", "rows": rows,
              "source_rows": baseline["off_products_us_loaded"], "bytes": os.path.getsize(path)}]
    return write_manifest(dataset, "MongoDB (food.products)", started, files)

manifests = [
    extract_pg("fdc", ["fdc_branded_food", "fdc_food", "fdc_food_nutrient", "fdc_nutrient"]),
    extract_pg("open_prices", ["open_prices"]),
    extract_mongo("off", pymongo.MongoClient(os.environ["MONGO_URI"])["food"]["products"]),
]
for m in manifests:
    for f in m["files"]:
        status = "OK" if f["rows"] == f["source_rows"] else "MISMATCH"
        print(f"[extract] {m['dataset']}/{f['file']}: {f['rows']} rows in S3 vs {f['source_rows']} in source -> {status}")
json.dump(manifests, open("/output/extract_manifests.json", "w"), indent=2)
print("[extract] done")
