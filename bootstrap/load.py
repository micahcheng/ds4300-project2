import csv, gzip, io, json, os, zipfile
import boto3, pandas as pd, psycopg2, pymongo

counts = {}

# Bronze bucket in Floci (run_pipeline.sh makes it too; this keeps load.py runnable on its own)
s3 = boto3.client("s3")
try:
    s3.create_bucket(Bucket="food-raw")
except (s3.exceptions.BucketAlreadyOwnedByYou, s3.exceptions.BucketAlreadyExists):
    pass

# RDS for PostgreSQL in Floci, same idea as loadgen's OneShop database (check loadgen/ for its parameters)
rds = boto3.client("rds")
try:
    rds.create_db_instance(DBInstanceIdentifier="food-db", Engine="postgres", DBName="food",
                           DBInstanceClass="db.t3.micro", AllocatedStorage=20,
                           MasterUsername="foodadmin", MasterUserPassword="foodpassword")
except rds.exceptions.DBInstanceAlreadyExistsFault:
    pass
rds.get_waiter("db_instance_available").wait(DBInstanceIdentifier="food-db")
endpoint = rds.describe_db_instances(DBInstanceIdentifier="food-db")["DBInstances"][0]["Endpoint"]
pg = psycopg2.connect(host=endpoint["Address"], port=endpoint["Port"], dbname="food",
                      user="foodadmin", password="foodpassword")

def load_csv_to_pg(table, f):
    """Create a table of TEXT columns from the CSV header, then bulk-load it with COPY."""
    header = next(csv.reader([f.readline()]))
    cols = ", ".join(f'"{c}" TEXT' for c in header)
    with pg.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({cols});")
        cur.copy_expert(f"COPY {table} FROM STDIN WITH CSV", f)
        cur.execute(f"SELECT count(*) FROM {table}")
        counts[table] = cur.fetchone()[0]
    pg.commit()

# 1) FoodData Central: four CSVs straight out of the zip
with zipfile.ZipFile("/data/fdc_branded_csv.zip") as z:
    for name in ["branded_food", "food", "food_nutrient", "nutrient"]:
        member = next(m for m in z.namelist() if m.split("/")[-1] == f"{name}.csv")
        with z.open(member) as raw:
            load_csv_to_pg(f"fdc_{name}", io.TextIOWrapper(raw, encoding="utf-8"))

# 2) Open Prices: Parquet -> CSV in memory -> COPY (list columns stored as JSON text)
prices = pd.read_parquet("/data/prices.parquet")
for c in prices.columns:
    if prices[c].map(lambda v: hasattr(v, "__len__") and not isinstance(v, str)).any():
        prices[c] = prices[c].map(lambda v: json.dumps(list(v)) if v is not None else None)
# Free-text fields can hold carriage returns, which COPY rejects unless quoted; swap them for spaces.
for c in prices.columns:
    prices[c] = prices[c].map(lambda v: v.replace("\r", " ") if isinstance(v, str) else v)
buf = io.StringIO(); prices.to_csv(buf, index=False); buf.seek(0)
load_csv_to_pg("open_prices", buf)

# 3) Open Food Facts. The full export is ~13 GB, so it's filtered to US products once
#    (Part C already made data/off_us.jsonl.gz) and that file is reused on every later run.
FULL, US, STATS = ("/data/openfoodfacts-products.jsonl.gz", "/data/off_us.jsonl.gz",
                   "/data/off_us_stats.json")
if not os.path.exists(US):
    total = 0
    with gzip.open(FULL, "rt", encoding="utf-8") as src, \
         gzip.open(US + ".tmp", "wt", encoding="utf-8", compresslevel=1) as out:
        for line in src:
            total += 1
            if '"en:united-states"' in line:
                out.write(line)
    os.replace(US + ".tmp", US)
    json.dump({"off_lines_in_file": total}, open(STATS, "w"))
counts["off_lines_in_file"] = json.load(open(STATS))["off_lines_in_file"] if os.path.exists(STATS) else None

# Keep the fields the pipeline uses. The nesting stays (nutriments is an object, the tags are
# arrays), which is what Step 4 flattens and explodes; dropping the rest keeps MongoDB small.
KEEP = ["code", "product_name", "brands", "quantity", "product_quantity", "product_quantity_unit",
        "serving_size", "nutriscore_grade", "nova_group", "categories_tags", "countries_tags",
        "last_modified_t"]
def trim(doc):
    out = {k: doc[k] for k in KEEP if k in doc}
    out["nutriments"] = {k: v for k, v in (doc.get("nutriments") or {}).items() if k.endswith("_100g")}
    return out

col = pymongo.MongoClient(os.environ["MONGO_URI"])["food"]["products"]
col.drop()
batch = []
with gzip.open(US, "rt", encoding="utf-8") as src:
    for line in src:
        batch.append(trim(json.loads(line)))
        if len(batch) == 5000:
            col.insert_many(batch); batch = []
if batch:
    col.insert_many(batch)
counts["off_products_us_loaded"] = col.count_documents({})

# Read-only login for the extract step (least privilege, like the lab's etluser)
with pg.cursor() as cur:
    cur.execute("""DO $$ BEGIN
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
            CREATE ROLE etluser LOGIN PASSWORD 'etlpassword';
        END IF; END $$;""")
    cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO etluser;")
pg.commit()

json.dump(counts, open("/output/baseline_counts.json", "w"), indent=2)
print("[bootstrap] done", counts)