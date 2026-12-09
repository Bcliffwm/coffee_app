# import requests
# import json
import sqlalchemy
from sqlalchemy import text
from src.utils.comms import get_sqlalchemy_engine
import random
import secrets

engine = get_sqlalchemy_engine()

metadata = sqlalchemy.MetaData()
metadata.reflect(bind=engine)
products_table = metadata.tables["products"]
users_table = metadata.tables["users"]

for column in products_table.columns.values():
    if isinstance(column.type, sqlalchemy.Numeric):
        column.type.asdecimal = True

for column in users_table.columns.values():
    if isinstance(column.type, sqlalchemy.Numeric):
        column.type.asdecimal = True

def process_user_data() -> list:

    with engine.connect() as con:
        user_result = con.execute(
            text(
                """SELECT * FROM users
                LIMIT 100"""
            )
        )
        user_rows = user_result.mappings().fetchall()

    desired_keys = ['user_id', 'credit_card_num', 'subscription_tier']
    user_order_info = [{k: d[k] for k in desired_keys} for d in user_rows]

    return user_order_info

def process_products_data() -> list:
    with engine.connect() as con:
        coffee_result = con.execute(
            text(
                """SELECT asin, current_price FROM products
                """
            )
        )
        coffee_rows = [dict(row) for row in coffee_result.mappings().fetchall()]

    return coffee_rows

def produce_order(users_data: list, products_data: list):
    statuses = ["ORDER PENDING", "ORDERED", "SHIPPED", "DELIVERED", "CANCELLED", "DELAYED"]

    user = random.choice(users_data)
    coffee = random.choice(products_data)

    price = coffee.get('current_price')
    float_price = float(price)
    quantity = random.randint(1, 10)
    total_price = round(float_price * quantity, 2)

    order = {**user, **coffee}
    order['order_id'] = secrets.token_urlsafe(4)
    order['current_price'] = float_price
    order['quantity'] = quantity
    order['total_price'] = total_price
    order['status'] = random.choice(statuses)

    return order

def main():
    user_data = process_user_data()
    coffee_data = process_products_data()

    for i in range(5):
        print(produce_order(user_data, coffee_data))

if __name__ == "__main__":
    main()