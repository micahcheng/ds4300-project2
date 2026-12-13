import json, time
import boto3, pandas as pd

athena_client = boto3.client("athena")

def athena(sql, database="gold"):
    """Like the class notebook's helper: start the query, wait, return the rows as a DataFrame."""
    qid = athena_client.start_query_execution(QueryString=sql,
              QueryExecutionContext={"Database": database})["QueryExecutionId"]
    while True:
        status = athena_client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.5)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}")
    res = athena_client.get_query_results(QueryExecutionId=qid)["ResultSet"]
    cols = [c["Name"] for c in res.get("ResultSetMetadata", {}).get("ColumnInfo", [])]
    rows = [[d.get("VarCharValue") for d in r["Data"]] for r in res.get("Rows", [])]
    if rows and rows[0] == cols:          # real Athena repeats the header as the first row
        rows = rows[1:]
    return pd.DataFrame(rows, columns=cols or None)

VIEWS = {
    # Q1: the bunker list (only products whose package size both sources confirm)
    "v_bunker_top10": """
        SELECT product_name, brand_owner, package_g, median_price_usd,
               round(kcal_per_dollar, 0) AS kcal_per_dollar,
               round(protein_g_per_dollar, 1) AS protein_g_per_dollar
        FROM bunker_foods WHERE package_verified
        ORDER BY kcal_per_dollar DESC LIMIT 10""",
    # Q2: price per 100 g by Nutri-Score grade
    "v_price_by_nutriscore": """
        SELECT nutriscore_grade, count(*) AS products,
               round(approx_percentile(price_per_100g_usd, 0.5), 2) AS median_price_per_100g,
               round(avg(price_per_100g_usd), 2) AS avg_price_per_100g
        FROM price_vs_nutriscore GROUP BY nutriscore_grade ORDER BY nutriscore_grade""",
    # Q2, fairer: compare grades within the same food category
    "v_price_by_category_and_grade": """
        SELECT fdc_category, nutriscore_grade, count(*) AS products,
               round(approx_percentile(price_per_100g_usd, 0.5), 2) AS median_price_per_100g
        FROM price_vs_nutriscore GROUP BY fdc_category, nutriscore_grade
        HAVING count(*) >= 5 ORDER BY fdc_category, nutriscore_grade""",
    # Extra: cheapest way to reach each daily value
    "v_cheapest_per_nutrient": """
        SELECT nutrient, daily_value, product_name,
               round(grams_needed, 0) AS grams_needed, round(cost_usd, 2) AS cost_usd
        FROM cheapest_per_nutrient ORDER BY nutrient""",
}

# Floci runs Athena SQL on DuckDB, which may not know approx_percentile; median() is the fallback.
def variants(sql):
    alt = sql.replace("approx_percentile(price_per_100g_usd, 0.5)", "median(price_per_100g_usd)")
    return [sql] if alt == sql else [sql, alt]

summary = {"glue_tables_in_gold": sorted(t["Name"] for t in boto3.client("glue").get_tables(DatabaseName="gold")["TableList"])}
print("[athena] Glue tables in gold:", summary["glue_tables_in_gold"])
for name, sql in VIEWS.items():
    errors = []
    for q in variants(sql):
        try:                                   # first choice: a real Athena view
            athena(f"CREATE OR REPLACE VIEW {name} AS {q}")
            df, how = athena(f"SELECT * FROM {name}"), "view"
            break
        except RuntimeError as e:
            errors.append(f"view: {e}")
        try:                                   # fallback the project allows: a saved (named) query
            df = athena(q)
            athena_client.create_named_query(Name=name, Database="gold", QueryString=q)
            how = "saved query"
            break
        except RuntimeError as e:
            errors.append(f"query: {e}")
    else:
        raise RuntimeError(f"{name} failed: {errors}")
    df.to_csv(f"/output/athena_{name}.csv", index=False)
    summary[name] = {"created_as": how, "rows": len(df), "sql": q.strip()}
    print(f"[athena] {name}: created as a {how}, {len(df)} rows -> /output/athena_{name}.csv")
json.dump(summary, open("/output/athena_summary.json", "w"), indent=2)
print("[athena] done")
