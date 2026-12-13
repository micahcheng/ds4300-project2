import boto3, psycopg2
ep = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="food-db")["DBInstances"][0]["Endpoint"]
def connect(user, pw):
    return psycopg2.connect(host=ep["Address"], port=ep["Port"], dbname="food", user=user, password=pw)

admin = connect("foodadmin", "foodpassword")
with admin.cursor() as cur:
    cur.execute("SELECT schemaname, tablename, tableowner FROM pg_tables "
                "WHERE tablename LIKE 'fdc_%' OR tablename = 'open_prices'")
    for row in cur.fetchall():
        print("table:", row)
    cur.execute("GRANT USAGE ON SCHEMA public TO etluser")
    cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO etluser")
admin.commit()

with connect("etluser", "etlpassword").cursor() as cur:
    cur.execute("SELECT count(*) FROM fdc_nutrient")
    print("etluser can read fdc_nutrient:", cur.fetchone()[0], "rows")
