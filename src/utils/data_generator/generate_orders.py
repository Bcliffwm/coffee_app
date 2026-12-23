# import requests
# import json
import sqlalchemy
from sqlalchemy import text
from src.utils.comms import get_sqlalchemy_engine
import random
import secrets
from datetime import datetime
from pprint import pprint

engine = get_sqlalchemy_engine()

# metadata = sqlalchemy.MetaData()
# metadata.reflect(bind=engine)
# products_table = metadata.tables["products"]
# users_table = metadata.tables["users"]

event_types = ["ORDER CREATED", "STATUS CHANGE"]

# for column in products_table.columns.values():
#     if isinstance(column.type, sqlalchemy.Numeric):
#         column.type.asdecimal = True

# for column in users_table.columns.values():
#     if isinstance(column.type, sqlalchemy.Numeric):
#         column.type.asdecimal = True

def process_user_data() -> list:

    with engine.connect() as con:
        user_result = con.execute(
            text(
                """SELECT * FROM users
                LIMIT 100"""
            )
        )
        user_rows = user_result.mappings().fetchall()

    desired_keys = ['user_id', 'credit_card_num', 'subscription_tier', 'membership_discount_rate']
    user_order_info = [{k: d[k] for k in desired_keys} for d in user_rows]

    return user_order_info

# def process_products_data() -> list:
#     with engine.connect() as con:
#         coffee_result = con.execute(
#             text(
#                 """SELECT asin, current_price FROM products
#                 """
#             )
#         )
#         coffee_rows = [dict(row) for row in coffee_result.mappings().fetchall()]

#     return coffee_rows
def process_products_data() -> list:
    """Get orderable products from both source catalogs."""
    query = text("""
        WITH latest_google_prices AS (
            SELECT DISTINCT ON (r.product_id)
                r.product_id,
                r.listed_price
            FROM google_search_results AS r
            JOIN search_metadata AS s
                ON s.search_id = r.search_id
            WHERE r.listed_price IS NOT NULL
            ORDER BY
                r.product_id,
                COALESCE(s.processed_at, s.created_at) DESC NULLS LAST,
                r.result_id DESC
        )
        SELECT
            asin,
            NULL::TEXT AS google_product_id,
            current_price
        FROM amazon_products
        WHERE current_price IS NOT NULL

        UNION ALL

        SELECT
            NULL::VARCHAR(32) AS asin,
            p.product_id AS google_product_id,
            prices.listed_price AS current_price
        FROM google_products AS p
        JOIN latest_google_prices AS prices
            ON prices.product_id = p.product_id
    """)

    with engine.connect() as con:
        result = con.execute(query)
        return [dict(row) for row in result.mappings().all()]
    
def create_order(users_data: list, products_data: list) -> dict:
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
    order['discounted_price'] = round(total_price - (total_price * user['membership_discount_rate']), 2)
    order['status'] = "ORDER PENDING"
    order['order_time_created'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return order

# def create_event(order: dict, event_type: str = "ORDER PENDING"):
#     statuses = ["ORDER PENDING","ORDER PENDING", "ORDERED", "SHIPPED", "DELIVERED", "CANCELLED", "DELAYED"]
    
#     event_type = random.choice(event_types)

#     if event_type == "STATUS CHANGE":
#         event = {
#                 "event_id": secrets.token_urlsafe(8),
#                 "event_type": event_type,
#                 'event_time_change': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
#                 "status": random.choice(statuses),
#                 "order_details": order
#             }
#     else:
#         event = {
#                 "event_id": secrets.token_urlsafe(8),
#                 "event_type": event_type,
#                 'event_time_change': "0.0.0.0.0.0",
#                 "status": "ORDER PENDING",
#                 "order_details": order
#             }

#     return event

def create_event(order: dict, event_type: str = "ORDER PENDING") -> dict:
    statuses = [
        "ORDER PENDING",
        "ORDER PENDING",
        "ORDERED",
        "SHIPPED",
        "DELIVERED",
        "CANCELLED",
        "DELAYED",
    ]

    event_type = random.choice(event_types)

    if event_type == "STATUS CHANGE":
        event = {
            **order,
            "event_id": secrets.token_urlsafe(8),
            "event_type": event_type,
            "event_time_change": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "status": random.choice(statuses),
        }
    else:
        event = {
            **order,
            "event_id": secrets.token_urlsafe(8),
            "event_type": event_type,
            "event_time_change": "0.0.0.0.0.0",
            "status": "ORDER PENDING",
        }

    return event

def main():
    user_data = process_user_data()
    coffee_data = process_products_data()

    for i in range(5):
        pprint(create_event(create_order(user_data, coffee_data)))

if __name__ == "__main__":
    main()