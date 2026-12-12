import json
import os
import uuid
from quixstreams import Application
from dotenv import load_dotenv

load_dotenv()

def stream_kafka_messages():
    # Use a unique group ID per browser connection so every viewer gets the full stream
    base_group = os.getenv("KAFKA_GROUP_ID", "flask-sse-group")
    unique_group = f"{base_group}-{uuid.uuid4().hex[:8]}"

    quix_app = Application(
        broker_address=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        loglevel="INFO",
        consumer_group=unique_group,
        auto_offset_reset="latest"
    )

    topic = os.getenv("KAFKA_TOPIC")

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
    """Run a standalone consumer that handles messages from Kafka."""
    broker_address = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC")

    if not broker_address:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not set")

    if not topic:
        raise ValueError("KAFKA_TOPIC is not set")

    # Use a stable group ID so this service can resume from its group's offsets.
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "coffee-processing-group")

    quix_app = Application(
        broker_address=broker_address,
        consumer_group=group_id,
        auto_offset_reset="earliest",
        loglevel="INFO",
    )

    print(
        f"Starting consumer: broker={broker_address}, "
        f"topic={topic}, group={group_id}",
        flush=True,
    )

    with quix_app.get_consumer() as consumer:
        consumer.subscribe([topic])

        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error() is not None:
                print(f"Kafka consumer error: {msg.error()}", flush=True)
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))

                # Replace this with your processing function later.
                handle_order_event(payload)

                print(
                    f"Handled event: topic={msg.topic()}, "
                    f"partition={msg.partition()}, offset={msg.offset()}",
                    flush=True,
                )
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(
                    f"Could not decode message at offset {msg.offset()}: {exc}",
                    flush=True,
                )


def handle_order_event(event: dict):
    """Handle one order event."""
    print(f"Received order event: {event}", flush=True)


if __name__ == "__main__":
    consume_kafka_messages()