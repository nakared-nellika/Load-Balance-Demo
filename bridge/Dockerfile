FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir google-cloud-pubsub celery redis
COPY bridge.py .
CMD ["python", "bridge.py"]
