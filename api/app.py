from fastapi import FastAPI, UploadFile, File, HTTPException
from pydantic import BaseModel
import os, io, pandas as pd, uuid, json
from google.cloud import pubsub_v1

PROJECT_ID = os.getenv("PROJECT_ID", "demo-project")
TOPIC_NAME = os.getenv("PUBSUB_TOPIC", "scrape-jobs")

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

def ensure_topic():
    try:
        publisher.get_topic(request={"topic": topic_path})
    except Exception:
        try:
            publisher.create_topic(request={"name": topic_path})
        except Exception:
            pass

app = FastAPI(title="LB + Pub/Sub + FastAPI (Excel Import)")

class Job(BaseModel):
    url: str
    priority: int | None = 5
    domain: str | None = None
    schedule_at: str | None = None
    notes: str | None = None

@app.on_event("startup")
def _startup():
    ensure_topic()

@app.get("/healthz")
def healthz():
    return {"ok": True}

@app.post("/jobs")
def create_job(job: Job):
    if not job.url.startswith("http"):
        raise HTTPException(400, "url must start with http/https")
    job_id = str(uuid.uuid4())
    payload = job.model_dump() | {"job_id": job_id}
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    publisher.publish(topic_path, data=data).result(timeout=10)
    return {"enqueued": True, "job_id": job_id}

@app.post("/jobs/import-excel")
async def import_excel(file: UploadFile = File(...)):
    fname = file.filename.lower()
    if not (fname.endswith(".xlsx") or fname.endswith(".xls")):
        raise HTTPException(400, "Please upload an Excel file (.xlsx/.xls)")
    data = await file.read()
    try:
        df = pd.read_excel(io.BytesIO(data))
    except Exception as e:
        raise HTTPException(400, f"Cannot read Excel: {e}")

    expected = ["url", "priority", "domain", "schedule_at", "notes"]
    for col in expected:
        if col not in df.columns:
            df[col] = None

    ensure_topic()
    batch_id = str(uuid.uuid4())
    enq = 0
    for _, row in df.iterrows():
        url = str(row["url"]) if pd.notna(row["url"]) else None
        if not url:
            continue
        job = {
            "job_id": str(uuid.uuid4()),
            "url": url,
            "priority": int(row["priority"]) if pd.notna(row["priority"]) else 5,
            "domain": str(row["domain"]) if pd.notna(row["domain"]) else None,
            "schedule_at": str(row["schedule_at"]) if pd.notna(row["schedule_at"]) else None,
            "notes": str(row["notes"]) if pd.notna(row["notes"]) else None,
            "batch_id": batch_id,
        }
        publisher.publish(topic_path, data=json.dumps(job, ensure_ascii=False).encode("utf-8"))
        enq += 1
    return {"batch_id": batch_id, "enqueued": enq}

@app.get("/")
def root():
    return {"message": "Upload Excel via /docs -> POST /jobs/import-excel", "topic": TOPIC_NAME}



# --------
from fastapi import HTTPException
from fastapi.responses import StreamingResponse, JSONResponse
import os, glob, json, io, csv

RESULTS_DIR = os.environ.get("RESULTS_DIR", "/results")

def _load_batch(batch_id: str):
    rows = []
    for path in glob.glob(os.path.join(RESULTS_DIR, "*.json")):
        try:
            with open(path, "r", encoding="utf-8") as f:
                obj = json.load(f)
            if obj.get("batch_id") == batch_id:
                rows.append(obj)
        except Exception:
            pass
    return rows

@app.get("/batches/{batch_id}")
def get_batch(batch_id: str):
    rows = _load_batch(batch_id)
    if not rows:
        raise HTTPException(status_code=404, detail="batch not found or empty")
    return rows

@app.get("/batches/{batch_id}/summary")
def get_batch_summary(batch_id: str):
    rows = _load_batch(batch_id)
    if not rows:
        raise HTTPException(status_code=404, detail="batch not found or empty")
    total = len(rows)
    # ถ้ามีฟิลด์ status
    success = sum(1 for r in rows if r.get("status") == "success")
    failed  = sum(1 for r in rows if r.get("status") == "failed")
    domains = {}
    for r in rows:
        d = r.get("domain") or ""
        domains[d] = domains.get(d, 0) + 1
    return {"batch_id": batch_id, "total": total, "success": success, "failed": failed, "by_domain": domains}

@app.get("/batches/{batch_id}/download")
def download_batch_csv(batch_id: str):
    rows = _load_batch(batch_id)
    if not rows:
        raise HTTPException(status_code=404, detail="batch not found or empty")

    # สร้าง CSV ในหน่วยความจำ
    all_keys = set()
    for r in rows:
        all_keys |= set(r.keys())
    headers = sorted(all_keys)

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=headers)
    w.writeheader()
    for r in rows:
        w.writerow({k: r.get(k, "") for k in headers})
    buf.seek(0)

    filename = f"batch_{batch_id}.csv"
    return StreamingResponse(
        buf,
        media_type="text/csv",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"'
        }
    )
