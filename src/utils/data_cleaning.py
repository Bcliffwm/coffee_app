import json

data_manifest = {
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


def clean_page(page: dict) -> dict:
    """Keep only the fields in data_manifest for one response page."""
    cleaned_page = {}

    for section, spec in data_manifest.items():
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


def main():
    with open("./data/streaming_coffee_data_raw.json", "r") as file:
        pages = json.load(file)

    cleaned_pages = [clean_page(page) for page in pages]

    with open("./data/processed_coffee_data.json", "w") as file:
        json.dump(cleaned_pages, file, indent=2)


if __name__ == "__main__":
    main()