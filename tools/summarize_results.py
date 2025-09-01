
import json, glob, os, csv
from datetime import datetime

RESULTS_DIR = os.environ.get("RESULTS_DIR", "results")
OUT_DIR = os.environ.get("OUT_DIR", "results")
BATCH_ID = os.environ.get("BATCH_ID")  # ถ้าอยากกรองเฉพาะ batch

rows = []
for path in glob.glob(os.path.join(RESULTS_DIR, "*.json")):
    try:
        with open(path, "r", encoding="utf-8") as f:
            obj = json.load(f)
        if BATCH_ID and obj.get("batch_id") != BATCH_ID:
            continue
        rows.append(obj)
    except Exception as e:
        print(f"skip {path}: {e}")

ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
csv_path = os.path.join(OUT_DIR, f"summary_{BATCH_ID or 'all'}_{ts}.csv")

# หา columns รวม (กันเคสคีย์ไม่ตรงกันทุกไฟล์)
all_keys = set()
for r in rows:
    all_keys |= set(r.keys())
headers = sorted(all_keys)

with open(csv_path, "w", newline="", encoding="utf-8") as fo:
    w = csv.DictWriter(fo, fieldnames=headers)
    w.writeheader()
    for r in rows:
        w.writerow({k: r.get(k, "") for k in headers})

print(f"written: {csv_path}")
