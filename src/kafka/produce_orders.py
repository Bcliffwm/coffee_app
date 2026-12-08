import requests
import json
from quixstreams import Application

from src.utils.comms import get_sqlalchemy_engine

app = Application(
    broker_address = "localhost:9092",
    loglevel="DEBUG",
)

response = requests.get(...)

order = response.json()

with app.get_producer() as producer:
    producer.producer(
        topic="coffee_orders",
        key="amazon_coffee",
        value= json.dumps(order)
    )