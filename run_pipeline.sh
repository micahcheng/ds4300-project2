#!/usr/bin/env bash
# Runs inside the pipeline container. set -e stops the run at the first failing step.
set -euo pipefail
echo "[pipeline] installing the Python libraries the class image lacks"
pip install --quiet --no-cache-dir pymongo psycopg2-binary pandas pyarrow
echo "[pipeline] making sure the buckets exist"
aws s3 mb s3://warehouse 2>/dev/null || true   # the class init script makes it too; this avoids a race
aws s3 mb s3://food-raw  2>/dev/null || true
SPARK="spark-submit --driver-memory 4g"      # Spark runs in local mode; 4 GB gives it room
python /home/iceberg/bootstrap/load.py         # Step 2: source systems + baseline counts
# Steps 3-7 get added here as you go
python /home/iceberg/jobs/extract_to_raw.py
$SPARK /home/iceberg/jobs/clean_to_silver.py
$SPARK /home/iceberg/jobs/build_gold.py
python /home/iceberg/jobs/create_views.py

echo "[pipeline] done"