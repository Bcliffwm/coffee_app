import json
from sqlalchemy import text
from uuid import uuid4

from src.utils.comms import get_sqlalchemy_engine

amazon_data_manifest = {
    "search_metadata": [
        "id", "status", "created_at", "processed_at", "total_time_taken"
    ],
    "search_parameters": ["product_id", "engine"],
    "search_information": ["total_results", "query_displayed", "page"],
    "organic_results": {
        "item_keys": [
            "position",
            "asin",
            "sponsored",
            "title",
            "price",
            "rating",
            "extracted_price",
            "extracted_price_unit",
        ]
    },
    "featured_products": {
        "item_keys": [
            "position",
            "asin",
            "title",
            "rating",
            "reviews",
            "bought_last_month",  # Added the missing comma.
            "extracted_price",
            "extracted_price_unit",
            "extracted_old_price",
        ]
    },
    "serpapi_pagination": ["current", "next"],
}
google_data_manifest = {
    'search_metadata': ['id', 'status', 'created_at', 'processed_at', 'total_time_taken'],
    'search_parameters': ['engine', 'q', 'location_used'],
    'search_information': ['query_displayed', 'total_results', 'time_taken_displayed'],
    'shopping_results': ['position', 'title', 'product_id', 'source', 'price', 'extracted_price', 'rating', 'reviews'],  
}

MANIFESTS_BY_ENGINE = {
    "amazon": amazon_data_manifest,
    "google_shopping": google_data_manifest
}

def get_manifest_for_page(page: dict) -> dict:
    """Select the matching data manifest based on the SerpApi engine field."""
    engine = (
        page.get("search_parameters", {})
        .get("engine", "")
        .lower()
    )
    if engine in MANIFESTS_BY_ENGINE:
        return MANIFESTS_BY_ENGINE[engine]
    if "amazon" in engine:
        return amazon_data_manifest
    if "google" in engine:
        return google_data_manifest
    raise ValueError(f"Unsupported or missing search engine in page: {engine!r}")

def land_raw_pages(filename: str):
    """Load complete response pages into PostgreSQL."""
    with open(filename, "r", encoding="utf-8") as file:
        pages = json.load(file)

    if not isinstance(pages, list):
        raise ValueError("Expected the raw JSON file to contain a list of pages.")

    if not all(isinstance(page, dict) for page in pages):
        raise ValueError("Expected every page to be a JSON object.")

    ingestion_id = uuid4()

    rows = [
        {
            "ingestion_id": str(ingestion_id),
            "page_index": index,
            "payload": json.dumps(page),
        }
        for index, page in enumerate(pages, start=1)
    ]

    insert_statement = text("""
        INSERT INTO raw_search_pages (ingestion_id, page_index, payload)
        VALUES (:ingestion_id, :page_index, CAST(:payload AS jsonb))
    """)

    engine = get_sqlalchemy_engine()

    # Commits all page inserts together; rolls them back if an insert fails.
    with engine.begin() as connection:
        if rows:
            connection.execute(insert_statement, rows)

    return ingestion_id

def get_raw_pages(ingestion_id):
    engine = get_sqlalchemy_engine()

    query = text("""
        SELECT payload
        FROM raw_search_pages
        WHERE ingestion_id = :ingestion_id
        ORDER BY page_index
    """)

    with engine.connect() as connection:
        return connection.execute(
            query,
            {"ingestion_id": str(ingestion_id)},
        ).scalars().all()

def clean_page(page: dict, data_manifest: dict) -> dict:
    """Keep only the fields in data_manifest for one response page."""
    manifest = (
        data_manifest
        if data_manifest is not None
        else get_manifest_for_page(page)
    )
    cleaned_page = {}

    for section, spec in manifest.items():
        raw_section = page.get(section)
        if not raw_section:
            continue

        wanted_keys = spec["item_keys"] if isinstance(spec, dict) else spec

        if isinstance(raw_section, dict):
            cleaned_page[section] = {
                key: raw_section[key]
                for key in wanted_keys
                if key in raw_section
            }

        elif isinstance(raw_section, list):
            cleaned_page[section] = [
                {key: item[key] for key in wanted_keys if key in item}
                for item in raw_section
                if isinstance(item, dict)
            ]

    return cleaned_page

def convert_currencies(data_chunk: list[dict]):
    exchange_rate_to_usd = {
    "euro": 1.0674,
    "yen": 0.006171,
    "rupee": .011,
    "columbia_peso": .00029,
    "usd": 1.0
    }

    country_to_currency = {
    "italy": "euro",
    "japan": "yen",
    "india": "rupee",
    "colombia": "columbia_peso",
    "united_states": "usd"
    }
    
    for page in data_chunk:
        location = page.get('search_parameters', {}).get('location_used')
        country = location.split(",")[-1].strip().lower()
        currency_key = country_to_currency.get(country)
        rate = 1.0 if currency_key == "usd" else exchange_rate_to_usd.get(currency_key)

        if rate is None:
            print(f"Warning: No exchange rate mapped for location: {location}")
            continue
        for item in page.get('shopping_results', []):
            price = item.get('extracted_price')
            if price is not None:
                item['extracted_price'] = round(price * rate, 2)

def main():

    # # Ingesting the raw data into the Postgres database
    # amazon_ingestion_id = land_raw_pages(
    #         "./data/raw/amazon_streaming_data_raw.json"
    #     )
    google_ingestion_id = land_raw_pages(
        "./data/raw/google_streaming_data_raw.json"
    )

    # Retrieving raw data from the database based on ingest id
    # amazon_raw_pages = get_raw_pages(amazon_ingestion_id)
    google_raw_pages = get_raw_pages(google_ingestion_id)

    print(google_raw_pages[1].get('search_parameters'))
    # amazon_cleaned_pages = [clean_page(page, amazon_data_manifest) for page in amazon_raw_pages]
    google_cleaned_pages = [clean_page(page, google_data_manifest) for page in google_raw_pages]
    convert_currencies(google_cleaned_pages)

    print(google_cleaned_pages)
    # with open("./data/processed/processed_amazon_data.json", "w") as file:
    #     json.dump(amazon_cleaned_pages, file, indent=2)
    # with open("./data/processed/processed_google_data.json", "w") as file:
    #     json.dump(google_cleaned_pages, file, indent=2)

if __name__ == "__main__":
    main()