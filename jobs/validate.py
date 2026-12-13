import json
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("validate").getOrCreate()
manifests = json.load(open("/output/extract_manifests.json"))
result = {"raw_rows": {f"{m['dataset']}/{f['file']}": f["rows"] for m in manifests for f in m["files"]},
          "silver": json.load(open("/output/silver_report.json")),
          "gold": json.load(open("/output/gold_report.json")),
          "key_checks": []}

def check(table, key, should_be_unique=True, allow_nulls=False):
    df = spark.table(table)
    rows, nulls = df.count(), df.where(F.col(key).isNull()).count()
    distinct = df.where(F.col(key).isNotNull()).select(key).distinct().count()
    ok = (nulls == 0 or allow_nulls) and (distinct == rows - nulls or not should_be_unique)
    result["key_checks"].append({"table": table, "key": key, "rows": rows, "null_keys": nulls,
                                 "distinct_keys": distinct, "pass": ok})
    print(f"[validate] {table}.{key}: rows={rows} nulls={nulls} distinct={distinct} -> {'PASS' if ok else 'FAIL'}")

check("silver.fdc_products", "barcode")
check("silver.off_products", "barcode")
check("silver.prices", "price_id")                       # one row per price report
check("silver.prices", "barcode", should_be_unique=False, allow_nulls=True)
#   ^ many prices per product is expected, and loose items (e.g. fruit) have no barcode; they never join
check("gold.bunker_foods", "barcode")
check("gold.price_vs_nutriscore", "barcode")
check("gold.cheapest_per_nutrient", "nutrient")

# Three barcodes to trace by hand: the top 3 bunker foods whose package size was confirmed
result["trace_barcodes"] = [r.barcode for r in spark.table("gold.bunker_foods").where("package_verified")
                            .orderBy(F.col("kcal_per_dollar").desc()).limit(3).collect()]
result["all_checks_pass"] = all(c["pass"] for c in result["key_checks"])
print("[validate] trace these barcodes:", result["trace_barcodes"])
print("[validate] all key checks pass:", result["all_checks_pass"])
json.dump(result, open("/output/validation.json", "w"), indent=2)
print("[validate] done")
