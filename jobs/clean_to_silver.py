import datetime as dt, json, os
import boto3
from pyspark.sql import SparkSession, functions as F, types as T, Window

spark = SparkSession.builder.appName("clean_to_silver").getOrCreate()
def latest_raw_date():
    """Newest date folder under raw/, so a run after midnight UTC still finds the last extract."""
    objs = boto3.client("s3").list_objects_v2(Bucket="food-raw", Prefix="raw/fdc/").get("Contents", [])
    return sorted({o["Key"].split("/")[2] for o in objs})[-1]

DATE = os.environ.get("RAW_DATE") or latest_raw_date()
RAW = f"s3a://food-raw/raw"
report = {}

spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")

def save(df, table):
    """Replace the silver table's contents (safe to rerun) and record its row count."""
    w = df.writeTo(f"silver.{table}").using("iceberg").tableProperty("format-version", "2")
    if table == "prices":
        w = w.partitionedBy(F.months("price_date"))   # hidden partitioning, like the lab's days(created_at)
    w.createOrReplace()
    report.setdefault(table, {})["rows_written"] = spark.table(f"silver.{table}").count()

def read_csv(dataset, table):
    """Read a raw CSV with every column as text; types are set explicitly below."""
    return (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
            .csv(f"{RAW}/{dataset}/{DATE}/{table}.csv.gz"))

def norm_barcode(col):
    """Trim, keep digits only, restore leading zeros by padding to 14 digits (GTIN-14)."""
    digits = F.regexp_replace(F.trim(col), r"[^0-9]", "")
    return F.when((F.length(digits) == 0) | (F.length(digits) > 14), None).otherwise(F.lpad(digits, 14, "0"))

def package_grams(col):
    """Package size in grams from FoodData Central's free-text package_weight ("11.5 oz/326 g", "5 LB")."""
    s = F.lower(col)
    num = lambda pattern: F.regexp_extract(s, pattern, 1).cast("double")   # no match -> "" -> null
    n = r"(\d*\.?\d+)"   # also matches numbers written without a leading zero, like ".81"
    return F.coalesce(num(n + r"\s*kg\b") * 1000, num(n + r"\s*g\b"),
                      num(n + r"\s*oz\b") * 28.3495, num(n + r"\s*lbs?\b") * 453.592)

# ---------- FoodData Central ----------
bf, food = read_csv("fdc", "fdc_branded_food"), read_csv("fdc", "fdc_food")
products = (bf.join(food.select("fdc_id", "description", "publication_date"), "fdc_id", "left")
    .select(F.col("fdc_id").cast("bigint").alias("fdc_id"),
            norm_barcode(F.col("gtin_upc")).alias("barcode"),
            F.col("gtin_upc").alias("gtin_upc_raw"),
            F.trim("brand_owner").alias("brand_owner"), F.trim("brand_name").alias("brand_name"),
            F.trim("description").alias("description"),
            F.trim("branded_food_category").alias("category"),
            F.col("serving_size").cast("double").alias("serving_size"),
            F.lower(F.trim("serving_size_unit")).alias("serving_size_unit"),
            F.trim("package_weight").alias("package_weight"),
            package_grams(F.col("package_weight")).alias("package_g_fdc"),
            F.to_date("available_date").alias("available_date"),
            F.to_date("publication_date").alias("publication_date")))
report["fdc_products"] = {"rows_read": products.count()}
# Duplicates: FoodData Central keeps older versions of the same product (same barcode, newer fdc_id).
# Keep the newest version per barcode and count the rest as removed.
newest = Window.partitionBy("barcode").orderBy(F.col("available_date").desc_nulls_last(), F.col("fdc_id").desc())
deduped = products.where(F.col("barcode").isNotNull()).withColumn("rn", F.row_number().over(newest))
report["fdc_products"]["null_barcode_dropped"] = products.where(F.col("barcode").isNull()).count()
report["fdc_products"]["older_versions_removed"] = deduped.where("rn > 1").count()
save(deduped.where("rn = 1").drop("rn"), "fdc_products")

fn = read_csv("fdc", "fdc_food_nutrient").repartition(8)   # one gzip file reads as one task; spread the work
save(fn.select(F.col("id").cast("bigint").alias("id"), F.col("fdc_id").cast("bigint").alias("fdc_id"),
               F.col("nutrient_id").cast("int").alias("nutrient_id"),
               F.col("amount").cast("double").alias("amount_per_100g")).dropDuplicates(["id"]),
     "fdc_food_nutrient")
nut = read_csv("fdc", "fdc_nutrient")
save(nut.select(F.col("id").cast("int").alias("nutrient_id"), F.trim("name").alias("name"),
                F.lower(F.trim("unit_name")).alias("unit")), "fdc_nutrient_ref")

# ---------- Open Food Facts (nested JSON) ----------
# Read only the fields we use, all as strings first (OFF mixes numbers and strings), then cast.
nutr_fields = ["energy-kcal_100g", "proteins_100g", "sugars_100g", "salt_100g", "sodium_100g",
               "fiber_100g", "saturated-fat_100g"]
off_schema = T.StructType([
    T.StructField("code", T.StringType()), T.StructField("product_name", T.StringType()),
    T.StructField("brands", T.StringType()), T.StructField("nutriscore_grade", T.StringType()),
    T.StructField("nova_group", T.StringType()), T.StructField("product_quantity", T.StringType()),
    T.StructField("product_quantity_unit", T.StringType()), T.StructField("last_modified_t", T.StringType()),
    T.StructField("categories_tags", T.ArrayType(T.StringType())),
    T.StructField("countries_tags", T.ArrayType(T.StringType())),
    T.StructField("nutriments", T.StructType([T.StructField(n, T.StringType()) for n in nutr_fields])),
])
off = spark.read.schema(off_schema).json(f"{RAW}/off/{DATE}/products.jsonl.gz")
flat = off.select(
    norm_barcode(F.col("code")).alias("barcode"), F.col("code").alias("code_raw"),
    F.trim("product_name").alias("product_name"), F.trim("brands").alias("brands"),
    F.when(F.lower("nutriscore_grade").isin("a", "b", "c", "d", "e"), F.lower("nutriscore_grade")).alias("nutriscore_grade"),
    F.col("nova_group").cast("int").alias("nova_group"),
    F.col("product_quantity").cast("double").alias("product_quantity"),
    F.lower(F.trim("product_quantity_unit")).alias("product_quantity_unit"),
    F.to_timestamp(F.from_unixtime(F.col("last_modified_t").cast("long"))).alias("last_modified"),
    *[F.col(f"nutriments.`{n}`").cast("double").alias(n.replace("-", "_")) for n in nutr_fields],
    "categories_tags", "countries_tags")
report["off_products"] = {"rows_read": flat.count()}
latest = Window.partitionBy("barcode").orderBy(F.col("last_modified").desc_nulls_last())
off_d = flat.where(F.col("barcode").isNotNull()).withColumn("rn", F.row_number().over(latest))
report["off_products"]["null_barcode_dropped"] = flat.where(F.col("barcode").isNull()).count()
report["off_products"]["duplicates_removed"] = off_d.where("rn > 1").count()
off_d = off_d.where("rn = 1").drop("rn")
save(off_d.drop("categories_tags", "countries_tags"), "off_products")
# Child tables from arrays
save(off_d.select("barcode", F.explode("categories_tags").alias("category_tag")).dropDuplicates(), "off_categories")
save(off_d.select("barcode", F.explode("countries_tags").alias("country_tag")).dropDuplicates(), "off_countries")

# ---------- Open Prices ----------
pr = read_csv("open_prices", "open_prices")
prices = pr.select(F.col("id").cast("bigint").alias("price_id"),
                   norm_barcode(F.col("product_code")).alias("barcode"),
                   F.col("price").cast("double").alias("price"),
                   F.upper(F.trim("currency")).alias("currency"),
                   F.to_date("date").alias("price_date"),
                   F.col("type").alias("price_type"),
                   F.upper(F.trim("price_per")).alias("price_per"),   # UNIT (per item) or KILOGRAM
                   (F.lower(F.trim("price_is_discounted")) == "true").alias("is_discounted"),
                   F.col("duplicate_of").cast("double").cast("bigint").alias("duplicate_of"))
report["prices"] = {"rows_read": prices.count()}
# Open Prices flags repeat submissions itself (duplicate_of points to the original): drop those
report["prices"]["flagged_duplicates_removed"] = prices.where(F.col("duplicate_of").isNotNull()).count()
prices = prices.where(F.col("duplicate_of").isNull())
# Exact duplicates (same product, price, currency and date reported twice): remove them
dedup_cols = ["barcode", "price", "currency", "price_date"]
report["prices"]["duplicates_removed"] = prices.count() - prices.dropDuplicates(dedup_cols).count()
save(prices.dropDuplicates(dedup_cols), "prices")

json.dump(report, open("/output/silver_report.json", "w"), indent=2)
print("[silver] done", report)