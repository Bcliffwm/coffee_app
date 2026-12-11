import json
import os
from quixstreams import Application

from dotenv import load_dotenv
load_dotenv()

app = Application(
    broker_address=os.getenv("KAFKA_DEV_SERVER"),
    loglevel="DEBUG",
    consumer_group=os.getenv("KAFKA_GROUP_ID")
)

def run_consumer():
    with app.get_consumer() as consumer:
        consumer.subscribe([os.getenv("KAFKA_TOPIC")])

        while True:
            msg = consumer.poll(1)
            if msg is None:
                print("Waiting for message...")
            elif msg.error() is not None:
                raise Exception(msg.error())
            else:
                print(msg.key().decode('utf-8'))
                print(msg.topic())
                print(msg.value())
                print(msg.offset())

def main():
    run_consumer()

if __name__ == "__main__":
    main()