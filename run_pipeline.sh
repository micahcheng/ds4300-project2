#!/usr/bin/env bash
set -euo pipefail
pip install --quiet --no-cache-dir pymongo psycopg2-binary pandas pyarrow
aws s3 mb s3://warehouse 2>/dev/null || true
aws s3 mb s3://food-raw  2>/dev/null || true
SPARK="spark-submit --driver-memory 4g"
python /home/iceberg/bootstrap/load.py              # Step 2: source systems + baseline counts
python /home/iceberg/jobs/extract_to_raw.py         # Step 3: raw files + manifests in S3
$SPARK /home/iceberg/jobs/clean_to_silver.py        # Step 4: silver Iceberg tables
$SPARK /home/iceberg/jobs/build_gold.py             # Step 5: gold Iceberg tables
$SPARK /home/iceberg/jobs/validate.py               # Step 6: counts and key checks
python /home/iceberg/jobs/create_views.py           # Step 7: Athena views + results
echo "[pipeline] done"