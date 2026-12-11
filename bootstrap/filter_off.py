import gzip

# Keep only products sold in the US. The text check is fast and skips most lines without parsing them.
# The output stays gzipped so it doesn't fill your disk.
total = kept = 0
with gzip.open("openfoodfacts-products.jsonl.gz", "rt", encoding="utf-8") as src, \
     gzip.open("off_us.jsonl.gz", "wt", encoding="utf-8", compresslevel=1) as out:
    for line in src:
        total += 1
        if '"en:united-states"' in line:
            out.write(line)
            kept += 1
        if total % 500_000 == 0:
            print(f"{total:,} products read, {kept:,} US so far", flush=True)
print(f"done: {total:,} products in the file, {kept:,} sold in the US")
