import json
import os
import uuid
from quixstreams import Application
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
import threading, logging, signal
from datetime import datetime

load_dotenv()
log = logging.getLogger("coffee.postgres_consumer")
stop_requested = threading.Event()

INSERT_EVENT = text("""
    INSERT INTO order_events (
        event_id,
        order_id,
        event_type,
        status,
        event_time,
        topic,
        kafka_partition,
        kafka_offset,
        payload
    )
    VALUES (
        :event_id,
        :order_id,
        :event_type,
        :status,
        :event_time,
        :topic,
        :kafka_partition,
        :kafka_offset,
        CAST(:payload AS JSONB)
    )
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
""")

CHECK_EVENT = text("SELECT payload = CAST(:payload AS JSONB) FROM order_events WHERE event_id = :event_id")

# INSERT_ORDER = text(
#     """
#     INSERT INTO orders (

#     )
#     """
# )

def prepare_event(msg):
    """Decode a Kafka message and prepare it for insertion."""
    event = json.loads(msg.value().decode("utf-8"))

    if not isinstance(event, dict):
        raise ValueError("Kafka event must be a JSON object")

    event_id = event.get("event_id")
    event_type = event.get("event_type")

    # Support both flat and nested order event formats.
    order_id = event.get("order_id")
    order_details = event.get("order_details")

    if not order_id and isinstance(order_details, dict):
        order_id = order_details.get("order_id")

    if not event_id or not event_type or not order_id:
        raise ValueError(
            "Event must contain event_id, event_type, and order_id"
        )

    raw_event_time = event.get("event_time_change")
    event_time = None

    # Your producer used this placeholder for some events.
    if raw_event_time and raw_event_time != "0.0.0.0.0.0":
        event_time = datetime.fromisoformat(raw_event_time)

        # The earlier migration uses TIMESTAMP without a timezone.
        if event_time.tzinfo is not None:
            raise ValueError(
                "Timezone-aware event_time_change requires a schema update"
            )

    return {
        "event_id": event_id,
        "order_id": order_id,
        "event_type": event_type,
        "status": event.get("status"),
        "event_time": event_time,
        "topic": msg.topic(),
        "kafka_partition": msg.partition(),
        "kafka_offset": msg.offset(),
        "payload": json.dumps(event, ensure_ascii=False, allow_nan=False),
    }


def insert_order_event(engine, msg):
    """Insert one event and commit the PostgreSQL transaction."""
    params = prepare_event(msg)

    # SQLAlchemy commits on successful exit from this block.
    # If an exception occurs, it rolls the transaction back.
    with engine.begin() as connection:
        inserted_id = connection.execute(
            INSERT_EVENT,
            params,
        ).scalar_one_or_none()

        if inserted_id is None:
            # The ID exists. Check that it represents the same event.
            same_payload = connection.execute(
                CHECK_EVENT,
                params,
            ).scalar_one()

            if not same_payload:
                raise ValueError(
                    f"Event ID {params['event_id']} already exists "
                    "with a different payload"
                )

    # This return happens only after the transaction has committed.
    return inserted_id is not None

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
            raise RuntimeError(f"Kafka offset commit failed: {offset.error}")
    log.info("%s topic=%s partition=%s offset=%s", "Inserted" if inserted else "Already stored", msg.topic(), msg.partition(), msg.offset())


def request_stop(signum, frame):
    stop_requested.set()

def stream_kafka_messages():
    # Use a unique group ID per browser connection so every viewer gets the full stream
    base_group = os.getenv("KAFKA_GROUP_ID", "flask-sse-group")
    unique_group = f"{base_group}-{uuid.uuid4().hex[:8]}"

    quix_app = Application(
        broker_address=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        loglevel="INFO",
        consumer_group=unique_group,
        auto_offset_reset="latest",
        auto_create_topics=True
    )

    topic = os.getenv("KAFKA_TOPIC")
    quix_app.topic(topic)

    with quix_app.get_consumer() as consumer:
        consumer.subscribe([topic])

        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                # Send an SSE comment heartbeat to keep the connection alive
                yield ": heartbeat\n\n"
                continue
            if msg.error() is not None:
                error_data = json.dumps({"error": str(msg.error())})
                yield f"data: {error_data}\n\n"
                continue

            key = msg.key().decode('utf-8') if msg.key() else None
            payload = json.loads(msg.value().decode('utf-8'))

            event_data = {
                "topic": msg.topic(),
                "offset": msg.offset(),
                "key": key,
                "value": payload
            }
            # SSE strictly requires the "data: <json>\n\n" format
            yield f"data: {json.dumps(event_data)}\n\n"

def consume_kafka_messages():
    """Consume Kafka events with Quix Streams and write them to PostgreSQL."""
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC")
    database_url = (
        os.getenv("DATABASE_URL")
        or os.getenv("DOCKER_DATABASE_URL")
    )
    group_id = os.getenv(
        "KAFKA_CONSUMER_GROUP",
        "coffee-postgres-v1",
    )

    if not broker or not topic or not database_url:
        raise ValueError(
            "KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, and "
            "DATABASE_URL must be set"
        )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    quix_app = Application(
        broker_address=broker,
        consumer_group=group_id,
        auto_offset_reset="earliest",
        auto_create_topics=True,
        loglevel="INFO",
        consumer_extra_config={
            "enable.auto.offset.store": False,
        },
    )

    try:
        # Your inspected API confirms that this disables auto-commit.
        with quix_app.get_consumer(auto_commit_enable=False) as consumer:
            consumer.subscribe([topic])

            log.info(
                "Database consumer started: topic=%s group=%s",
                topic,
                group_id,
            )

            while not stop_requested.is_set():
                msg = consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error() is not None:
                    error = msg.error()

                    if error.name() == "UNKNOWN_TOPIC_OR_PART":
                        log.warning(
                            "Topic %s is not available yet; consumer will keep polling: %s",
                            topic,
                            error,
                        )
                        continue

                    # Keep other Kafka errors visible rather than silently ignoring them.
                    raise RuntimeError(f"Kafka consumer error: {error}")

                # 1. Write the message and commit the PostgreSQL transaction.
                inserted = insert_order_event(engine, msg)

                # 2. Only after the database succeeds, commit this offset.
                committed_offsets = consumer.commit(
                    message=msg,
                    asynchronous=False,
                )

                if committed_offsets is None:
                    raise RuntimeError(
                        "Kafka did not return a synchronous commit result"
                    )

                # Check for an error on each returned partition.
                for partition in committed_offsets:
                    error = getattr(partition, "error", None)
                    if error is None:
                        error = getattr(partition, "err", None)

                    if callable(error):
                        error = error()

                    if error:
                        raise RuntimeError(
                            f"Kafka offset commit failed: {error}"
                        )

                log.info(
                    "%s event: topic=%s partition=%s offset=%s",
                    "Inserted" if inserted else "Already stored",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )

    except Exception:
        log.exception("Database consumer stopped due to an error")
        raise

    finally:
        engine.dispose()

def handle_order_event(event: dict):
    """Handle one order event."""
    print(f"Received order event: {event}", flush=True)

def main():
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    consume_kafka_messages()
    
    # engine = create_engine(os.getenv("DOCKER_DATABASE_URL"))
    # topic_name = os.getenv("KAFKA_TOPIC")
    # consumer_group = os.getenv("KAFKA_CONSUMER_GROUP")

    # quix_app = Application(
    #     broker_address=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    #     loglevel="INFO",
    #     consumer_group=consumer_group,
    #     auto_offset_reset="earliest",
    #     auto_create_topics=True
    # )

    # topic = quix_app.topic(topic_name)

    # with quix_app.get_consumer() as consumer:
    #     consumer.subscribe([topic_name])
    #     log.info("Subscribed to topic=%s group=%s", topic.name, consumer_group)

    #     while not stop_requested.is_set():
    #         msg = consumer.poll(1.0)
    #         if msg is None:
    #             continue
    #         if msg.error() is not None:
    #             log.error("Kafka consumer error: %s", msg.error())
            
    #         inserted = insert_order_event(engine, msg)
    #         consumer.commit(message=msg, asynchronous=False)
    #         log.info(
    #             "%s event_id offset=%s",
    #             "Inserted" if inserted else "Duplicate skipped",
    #             msg.offset()
    #         )
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()