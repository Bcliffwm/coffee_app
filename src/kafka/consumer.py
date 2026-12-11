import json
import os
from quixstreams import Application

from dotenv import load_dotenv
load_dotenv()

app = Application(
    broker_address=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    loglevel="DEBUG",
    consumer_group=os.getenv("KAFKA_GROUP_ID"),
    auto_offset_reset="earliest"
)

def run_consumer():
    topic = os.getenv("KAFKA_TOPIC")
    try:
        with app.get_consumer() as consumer:
            consumer.subscribe([topic])

            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    print("Waiting for message...")
                elif msg.error() is not None:
                    raise Exception(msg.error())
                else:
                    key = msg.key().decode('utf-8') if msg.key() else None
                    payload = json.loads(msg.value().decode('utf-8'))
                    print(f"[{msg.topic()} | offset {msg.offset()}] key={key} value={payload}")
    except KeyboardInterrupt:
        print("Stopping consumer...")

def main():
    run_consumer()

if __name__ == "__main__":
    main()