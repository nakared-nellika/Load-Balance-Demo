# LB + Pub/Sub + FastAPI + Celery + Redis + Prometheus/Grafana (Docker Compose)

## Overview
  **end-to-end scraping pipeline** โดยใช้:
- **FastAPI** → REST endpoints สำหรับส่งงาน (single job / import Excel batch)
- **Pub/Sub Emulator** → จำลอง Google Pub/Sub สำหรับ local dev
- **Redis** → ใช้เป็น Celery broker และ backend
- **Celery Workers** → ทำงานจริง (scraping) พร้อม rate-limit/concurrency
- **NGINX** → Load balancer สำหรับ API servers
- **Prometheus + Grafana** → เก็บ metrics และสร้าง dashboard
- **Celery Exporter + Custom Worker Metrics** → เฝ้าดู success/failure, worker up, task runtime

---

## Start Project
```bash
docker compose up -d --build