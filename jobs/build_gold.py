import json
from pyspark.sql import SparkSession, functions as F, Window

spark = SparkSession.builder.appName("build_gold").getOrCreate()
spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3://warehouse/gold'")
report = {}

def save(df, table):
    df.writeTo(f"gold.{table}").using("iceberg").tableProperty("format-version", "2").createOrReplace()
    report[table] = spark.table(f"gold.{table}").count()

NUTRIENTS = {1008: "kcal", 1003: "protein_g", 2000: "sugars_g", 1093: "sodium_mg", 1079: "fiber_g",
             1087: "calcium_mg", 1089: "iron_mg", 1092: "potassium_mg", 1114: "vitamin_d_mcg"}
SHELF_STABLE = ["en:canned-foods", "en:salty-snacks", "en:pastas", "en:seeds", "en:dried-products",
                "en:breakfast-cereals", "en:legumes", "en:nuts", "en:canned-vegetables", "en:rices",
                "en:peanut-butters", "en:dried-fruits", "en:canned-fishes", "en:nut-butters",
                "en:cereal-bars", "en:flours", "en:crackers"]   # chosen in Part C (Dec 11)
NOT_SHELF_STABLE = ["en:frozen-foods"]   # drops frozen items that also carry a tag above (frozen pasta, etc.)
# Realistic upper limits per 100 g for the daily-value table; label values above these are almost
# always unit errors (e.g. potassium listed as 117,500 mg per 100 g of soup)
NUTRIENT_MAX = {"kcal": 900, "protein_g": 100, "fiber_g": 80, "calcium_mg": 2000, "iron_mg": 100,
                "potassium_mg": 4000, "vitamin_d_mcg": 50}
# FDA Daily Values (2,000-calorie diet), per day
DAILY_VALUES = {"kcal": 2000, "protein_g": 50, "fiber_g": 28, "calcium_mg": 1300, "iron_mg": 18,
                "potassium_mg": 4700, "vitamin_d_mcg": 20}

fdc = spark.table("silver.fdc_products")
off = spark.table("silver.off_products")
cats = spark.table("silver.off_categories")
prices = spark.table("silver.prices")

# FoodData Central nutrients, one column per nutrient (amounts are per 100 g)
wide = (spark.table("silver.fdc_food_nutrient")
        .where(F.col("nutrient_id").isin(list(NUTRIENTS)))
        .groupBy("fdc_id").pivot("nutrient_id", list(NUTRIENTS)).agg(F.first("amount_per_100g")))
for nid, name in NUTRIENTS.items():
    wide = wide.withColumnRenamed(str(nid), name)

# One price per product: the median of its USD prices
usd = (prices.where((F.col("currency") == "USD") & F.col("barcode").isNotNull() & (F.col("price") > 0)
             & (F.col("price_per").isNull() | (F.col("price_per") == "UNIT")))   # per-item prices only
       .groupBy("barcode").agg(F.percentile_approx("price", 0.5).alias("median_price_usd"),
                               F.count("*").alias("n_prices")))

# ---------- Unmatched rows on each side of each join ----------
report["unmatched"] = {
    "usd_priced_barcodes_not_in_fdc": usd.join(fdc, "barcode", "left_anti").count(),
    "fdc_barcodes_without_usd_price": fdc.join(usd, "barcode", "left_anti").count(),
    "off_barcodes_not_in_fdc": off.join(fdc, "barcode", "left_anti").count(),
    "fdc_barcodes_not_in_off": fdc.join(off, "barcode", "left_anti").count(),
}

# ---------- Products found in all three datasets (inner joins) ----------
base = (fdc.select("barcode", "fdc_id", "description", "brand_owner", F.col("category").alias("fdc_category"), "package_g_fdc")
        .join(off.select("barcode", "product_name", "nutriscore_grade", "nova_group",
                         "product_quantity", "product_quantity_unit"), "barcode")
        .join(usd, "barcode")
        .join(wide, "fdc_id", "left")
        .where((F.col("product_quantity_unit") == "g") & (F.col("product_quantity") > 0))
        .withColumn("price_per_100g_usd", F.col("median_price_usd") / F.col("product_quantity") * 100))
report["in_all_three_with_package_g"] = base.count()
# Sanity limits: no food has over 900 kcal or 100 g protein per 100 g, and package sizes
# outside 5 g to 5 kg are almost always data-entry errors. Count what's dropped for the slides.
plausible = (F.col("product_quantity").between(5, 5000)
             & (F.col("kcal").isNull() | (F.col("kcal") <= 900))
             & (F.col("protein_g").isNull() | (F.col("protein_g") <= 100)))
report["dropped_implausible"] = base.where(~plausible).count()
base = base.where(plausible)
# Package-size check: prices are per item, so the package size has to be right. Compare Open Food
# Facts' size with FoodData Central's label size: drop clear disagreements (often a slipped decimal,
# e.g. 115 oz vs 11.5 oz), and flag products that can't be checked because FDC has no size.
ratio = F.col("product_quantity") / F.col("package_g_fdc")
base = base.withColumn("package_check", F.when(F.col("package_g_fdc").isNull(), "unknown")
                                         .when(ratio.between(0.8, 1.25), "match").otherwise("mismatch"))
report["package_check"] = {r["package_check"]: r["count"] for r in base.groupBy("package_check").count().collect()}
base = (base.where(F.col("package_check") != "mismatch")
            .withColumn("package_verified", F.col("package_check") == "match").drop("package_check").cache())
report["in_all_three"] = base.count()

# Q1: shelf-stable foods ranked by calories and protein per dollar
frozen = cats.where(F.col("category_tag").isin(NOT_SHELF_STABLE)).select("barcode")
shelf = (cats.where(F.col("category_tag").isin(SHELF_STABLE)).select("barcode").distinct()
         .join(frozen, "barcode", "left_anti"))
bunker = (base.join(shelf, "barcode").where(F.col("kcal").isNotNull())
    .withColumn("kcal_per_dollar", F.col("kcal") * F.col("product_quantity") / 100 / F.col("median_price_usd"))
    .withColumn("protein_g_per_dollar", F.col("protein_g") * F.col("product_quantity") / 100 / F.col("median_price_usd"))
    .select("barcode", "product_name", "brand_owner", "fdc_category", F.col("product_quantity").alias("package_g"),
            "median_price_usd", "n_prices", "kcal", "protein_g", "kcal_per_dollar", "protein_g_per_dollar",
            "package_verified"))
save(bunker, "bunker_foods")

# Q2: price per 100 g next to Nutri-Score and FoodData Central sugar/sodium
save(base.where(F.col("nutriscore_grade").isNotNull())
         .select("barcode", "product_name", "fdc_category", "nutriscore_grade", "nova_group",
                 "sugars_g", "sodium_mg", "price_per_100g_usd", "package_verified"), "price_vs_nutriscore")

# Extra: cheapest product to reach 100% of each daily value, and how many grams it takes
rows = []
for nutrient, dv in DAILY_VALUES.items():
    rows.append(base.where(F.col("package_verified") & (F.col(nutrient) > 0)
                           & (F.col(nutrient) <= NUTRIENT_MAX[nutrient]))
        .withColumn("grams_needed", F.lit(dv) / F.col(nutrient) * 100)
        .withColumn("cost_usd", F.col("grams_needed") * F.col("price_per_100g_usd") / 100)
        .where(F.col("grams_needed").between(20, 3000))   # under 20 g a day means a seasoning or a data error
        .select(F.lit(nutrient).alias("nutrient"), F.lit(dv).cast("double").alias("daily_value"),
                "barcode", "product_name", "grams_needed", "cost_usd"))
all_rows = rows[0]
for r in rows[1:]:
    all_rows = all_rows.unionByName(r)
cheapest = Window.partitionBy("nutrient").orderBy("cost_usd")
save(all_rows.withColumn("rn", F.row_number().over(cheapest)).where("rn = 1").drop("rn"),
     "cheapest_per_nutrient")

json.dump(report, open("/output/gold_report.json", "w"), indent=2)
print("[gold] done", report)