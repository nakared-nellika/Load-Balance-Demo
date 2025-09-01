FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# ติดตั้งแพ็กเกจให้ครบ + ปักเวอร์ชันพอประมาณกันพัง
RUN pip install --no-cache-dir \
    fastapi==0.112.* \
    uvicorn[standard]==0.30.* \
    pandas \
    openpyxl \
    google-cloud-pubsub \
    python-multipart

COPY app.py .
EXPOSE 8000


CMD ["python", "-m", "uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
