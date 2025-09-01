import os, httpx, json, time, urllib.parse, threading, re
from celery import Celery
from tenacity import retry, wait_exponential, stop_after_attempt
from rate_limit import acquire, release
from prometheus_client import Histogram, start_http_server

# -------------------------------
# Config Celery
# -------------------------------
BROKER = os.getenv("CELERY_BROKER_URL", "redis://redis:6379/0")
BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")

celery = Celery("tasks", broker=BROKER, backend=BACKEND)
celery.conf.update(
    task_acks_late=True,
    worker_prefetch_multiplier=1,
)

# -------------------------------
# Prometheus metric
# -------------------------------
TASK_RUNTIME = Histogram(
    "scrape_task_runtime_seconds",
    "Task runtime in seconds",
    buckets=(0.1, 0.2, 0.5, 1, 2, 3, 5, 8, 13, 21)
)

def _start_metrics_server_once():
    # expose /metrics ที่พอร์ต 9100 ในแต่ละ worker process
    start_http_server(9100)

threading.Thread(target=_start_metrics_server_once, daemon=True).start()

# -------------------------------
# Helpers
# -------------------------------
def safe_filename_from_url(url: str) -> str:
    """
    https://www.google.com/  -> www_google_com_index.json
    https://github.com/x/y   -> github_com_x_y.json
    """
    p = urllib.parse.urlparse(url)
    host = p.netloc.replace(".", "_")
    # path + query ให้เป็นตัวอักษร/ตัวเลข + _ เท่านั้น
    raw = (p.path or "/") + (("?" + p.query) if p.query else "")
    body = re.sub(r"[^a-zA-Z0-9]+", "_", raw).strip("_") or "index"
    return f"{host}_{body}.json"

def batch_dir_for(job: dict, base_dir: str = "/results") -> str:
    """
    ถ้ามี batch_id → /results/{YYYYMMDD-HHMMSS-batchId}/
    ถ้าไม่มี       → /results/single-jobs/
    หมายเหตุ: ถ้า API/bridge ไม่ส่ง batch_ts มา จะใช้เวลาปัจจุบัน
    """
    batch_id = job.get("batch_id")
    if not batch_id:
        return os.path.join(base_dir, "single-jobs")
    ts = job.get("batch_ts") or time.strftime("%Y%m%d-%H%M%S")
    return os.path.join(base_dir, f"{ts}-{batch_id}")

# -------------------------------
# Fetch with retry
# -------------------------------
@retry(wait=wait_exponential(multiplier=1, min=2, max=30), stop=stop_after_attempt(3))
def fetch(url: str, timeout=20):
    headers = {"User-Agent": "Mozilla/5.0 (demo-scraper)"}
    with httpx.Client(timeout=timeout, follow_redirects=True) as client:
        resp = client.get(url, headers=headers)
        resp.raise_for_status()
        return resp.text

# -------------------------------
# Celery Task
# -------------------------------
@celery.task(
    name="tasks.scrape_task",
    bind=True,
    max_retries=5,
    autoretry_for=(Exception,),
    retry_backoff=True
)
def scrape_task(self, job: dict):
    with TASK_RUNTIME.time():   # เก็บ runtime histogram
        url = job["url"]
        domain = job.get("domain") or urllib.parse.urlparse(url).netloc

        if not acquire(domain, timeout=60):
            raise self.retry(exc=RuntimeError("rate-limit-wait-timeout"))

        try:
            html = fetch(url)
            title = None
            lo = html.lower()
            s = lo.find("<title>")
            if s != -1:
                e = lo.find("</title>", s)
                if e != -1:
                    title = html[s+7:e].strip()

            result = {
                "job_id": job.get("job_id"),
                "batch_id": job.get("batch_id"),
                "url": url,
                "domain": domain,
                "title": title,
                "ts": int(time.time()),
            }

            # --------- Path / Filename ตามที่ต้องการ ----------
            base_dir = batch_dir_for(job, base_dir="/results")
            os.makedirs(base_dir, exist_ok=True)
            out_path = os.path.join(base_dir, safe_filename_from_url(url))

            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(result, f, ensure_ascii=False, indent=2)

            return {"ok": True, "out": out_path}
        finally:
            release(domain)
