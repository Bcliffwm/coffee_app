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
