"""Persist Kafka order events before acknowledging their offsets."""
from dotenv import load_dotenv
import json
import logging
import os
import signal
import threading
from datetime import datetime

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import create_engine, text

load_dotenv()
log = logging.getLogger("coffee.postgres_consumer")
stop_requested = threading.Event()

INSERT_EVENT = text("""
    INSERT INTO order_events
        (event_id, order_id, event_type, status, event_time,
         topic, kafka_partition, kafka_offset, payload)
    VALUES
        (:event_id, :order_id, :event_type, :status, :event_time,
         :topic, :partition, :offset, CAST(:payload AS JSONB))
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
""")
CHECK_EVENT = text("SELECT payload = CAST(:payload AS JSONB) FROM order_events WHERE event_id = :event_id")


def parse_event(raw):
    event = json.loads(raw.decode("utf-8"))
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")
    for key in ("event_id", "event_type"):
        if not isinstance(event.get(key), str) or not event[key].strip():
            raise ValueError(f"Event requires nonempty {key}")
    # The generator in the snapshot has emitted both flat and nested events.
    details = event.get("order_details")
    order_id = event.get("order_id") or (details.get("order_id") if isinstance(details, dict) else None)
    if not isinstance(order_id, str) or not order_id.strip():
        raise ValueError("Event requires a nonempty order_id")
    raw_time = event.get("event_time_change")
    event_time = None
    if raw_time and raw_time != "0.0.0.0.0.0":
        if not isinstance(raw_time, str):
            raise ValueError("event_time_change must be a string")
        event_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
        # No timezone is present in the current producer; preserve its local wall time.
        if event_time.tzinfo is not None:
            raise ValueError("Timezone-aware event_time_change is unsupported; migrate the timestamp column first")
    return event, {"event_id": event["event_id"], "order_id": order_id,
                   "event_type": event["event_type"], "status": event.get("status"),
                   "event_time": event_time, "payload": json.dumps(event, ensure_ascii=False, allow_nan=False)}


def persist_message(engine, msg):
    _, params = parse_event(msg.value())
    params.update(topic=msg.topic(), partition=msg.partition(), offset=msg.offset())
    with engine.begin() as connection:
        inserted = connection.execute(INSERT_EVENT, params).scalar_one_or_none()
        if inserted is None:
            same = connection.execute(CHECK_EVENT, params).scalar_one()
            if not same:
                raise ValueError("Duplicate event_id has a different payload; refusing to commit offset")
    # engine.begin commits before this function returns.
    return inserted is not None


def process_message(consumer, engine, msg):
    inserted = persist_message(engine, msg)
    offsets = consumer.commit(message=msg, asynchronous=False)
    if offsets is None:
        raise RuntimeError("Kafka did not confirm the offset commit")
    for offset in offsets:
        if offset.error is not None:
            raise KafkaException(offset.error)
    log.info("%s topic=%s partition=%s offset=%s", "Inserted" if inserted else "Already stored", msg.topic(), msg.partition(), msg.offset())


def request_stop(signum, frame):
    stop_requested.set()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["KAFKA_TOPIC"]
    database_url = os.environ.get("DATABASE_URL") or os.environ["DOCKER_DATABASE_URL"]
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": os.getenv("KAFKA_CONSUMER_GROUP", "coffee-postgres-v1"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    engine = create_engine(database_url, pool_pre_ping=True)
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    try:
        consumer.subscribe([topic])
        log.info("Starting database consumer for topic=%s", topic)
        while not stop_requested.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            # Any failure stops the process without committing this message.
            process_message(consumer, engine, msg)
    finally:
        consumer.close()
        engine.dispose()


if __name__ == "__main__":
    main()
