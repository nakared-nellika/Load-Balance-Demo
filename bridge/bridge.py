import os, json, sys
from google.cloud import pubsub_v1
from celery import Celery

PROJECT_ID = os.getenv("PROJECT_ID", "demo-project")
TOPIC_NAME = os.getenv("PUBSUB_TOPIC", "scrape-jobs")
SUBSCRIPTION_NAME = os.getenv("PUBSUB_SUBSCRIPTION", "scrape-jobs-sub")

BROKER = os.getenv("CELERY_BROKER_URL", "redis://redis:6379/0")
BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")

celery = Celery("bridge", broker=BROKER, backend=BACKEND)
publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_NAME)

def ensure_resources():
    try:
        publisher.get_topic(request={"topic": topic_path})
    except Exception:
        try:
            publisher.create_topic(request={"name": topic_path})
        except Exception:
            pass
    try:
        subscriber.get_subscription(request={"subscription": subscription_path})
    except Exception:
        try:
            subscriber.create_subscription(request={"name": subscription_path, "topic": topic_path, "ack_deadline_seconds": 60})
        except Exception:
            pass

def main():
    ensure_resources()
    def callback(message: pubsub_v1.subscriber.message.Message):
        try:
            payload = json.loads(message.data.decode("utf-8"))
        except Exception as e:
            print("Invalid message:", e, file=sys.stderr)
            message.ack()
            return
        celery.send_task("tasks.scrape_task", args=[payload])
        message.ack()

    streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
    print("Bridge listening on:", subscription_path, flush=True)
    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
        streaming_pull_future.result()

if __name__ == "__main__":
    main()
