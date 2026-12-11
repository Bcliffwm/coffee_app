import json
from quixstreams import Application
from dotenv import load_dotenv
import os
import time

# Local imports
from src.utils.data_generator.generate_orders import (
    process_user_data,
    process_products_data,
    create_order,
    create_event
)

load_dotenv()
user_data = process_user_data()
coffee_data = process_products_data()


app = Application(
    broker_address = os.getenv("KAFKA_DEV_SERVER"),
    loglevel="DEBUG",
)

def publish_event(event: dict):
    with app.get_producer() as producer:
        producer.produce(
            topic=os.getenv("KAFKA_TOPIC"),
            key="amazon_coffee_orders",
            value= json.dumps(event)
        )

def run_producer():
    try:
        while True:
            order = create_order(user_data,
                                 coffee_data)

            event = create_event(order)

            publish_event(event)

            time.sleep(5)
    except KeyboardInterrupt:
        print("Stopping producer...")

def main():
    run_producer()

if __name__ == "__main__":
    main()