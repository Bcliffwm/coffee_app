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


app = Application(
    broker_address = os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    loglevel="DEBUG",
)

# def publish_event(event: dict):
#     with app.get_producer() as producer:
#         producer.produce(
#             topic=os.getenv("KAFKA_TOPIC", "coffee-orders"),
#             key="amazon_coffee_orders",
#             value= json.dumps(event)
#         )

def run_producer():
    user_data = process_user_data()
    coffee_data = process_products_data()
    topic = os.getenv("KAFKA_TOPIC")
    app.topic(topic)

    try:
        with app.get_producer() as producer:
            while True:
                order = create_order(user_data,
                                     coffee_data)
                event = create_event(order)

                producer.produce(
                    topic=topic,
                    key="amazon_coffee_orders",
                    value=json.dumps(event)
                )
    
                time.sleep(5)
    except KeyboardInterrupt:
        print("Stopping producer...")

def main():
    run_producer()

if __name__ == "__main__":
    main()