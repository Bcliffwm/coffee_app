import json
from data_models import streaming_models

data_manifest = {
    "search_metadata": ["id", "status", "created_at", "processed_at", "total_time_taken"],
    # "product_results": ["title", "brand", "stores", "product_attributes", "price_insights"],
    "search_parameters": ["product_id", "engine"],
    "search_information": ["total_results", "query_displayed", "page"],
    "organic_results": {"item_keys": [
        "position",
        "asin",
        "sponsored",
        "title",
        "price",
        "rating",
        "extracted_price",
        "extracted_price_unit"
    ]},
    "featured_products": {"item_keys": [
        "position",
        "asin",
        "title",
        "rating",
        "reviews",
        "bought_last_month"
        "extracted_price",
        "extracted_price_unit",
        "extracted_old_price"
    ]},
    "serpapi_pagination": ["current", "next"]
}
new_dict = {}

def flatten_data(self) -> dict[str, streaming_models.Any]:
    return {
            "position": self.position,
            "asin": self.asin,
            "sponsored": self.sponsored,
            "title": self.title,
            "rating": self.rating,
            "reviews": self.reviews,
            "bought_last_month": self.bought_last_month,
            "price": self.price,
            "extracted_price": self.extracted_price,
            "price_unit": self.price_unit,
            "extracted_price_unit": self.extracted_price_unit,
            # Flattened field
            "extracted_primary_price": self.extracted_primary_price,
            "delivery_summary": " | ".join(self.delivery) if self.delivery else None,
            "tags_csv": ",".join(self.tags) if self.tags else None,
        }

# becomes a dict object for etl
def main():
    with open('./data/streaming_coffee_data_raw.json', 'r') as file:
        data = json.load(file)

    for section, spec in data_manifest.items():
        raw_section = data.get(section)
        if not raw_section:
            continue

        wanted_keys = spec["item_keys"] if isinstance(spec, dict) else spec

        if isinstance(raw_section, dict):
            new_dict[section] = {
                k: raw_section[k] for k in wanted_keys if k in raw_section
            }
        elif isinstance(raw_section, list):
            new_dict[section] = [
                {k: item[k] for k in wanted_keys if k in item}
                for item in raw_section if isinstance(item, dict)
            ]

    with open('./data/processed_coffee_data.json', mode="w") as file:
        json.dump(new_dict, file, indent=2)

if __name__ == "__main__":
    main()