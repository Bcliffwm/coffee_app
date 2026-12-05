import pandas as pd
import json
from sqlalchemy.exc import IntegrityError
from src.utils.comms import get_sqlalchemy_engine

def insert_data(table_name: str, data_df: pd.DataFrame, dtype: dict | None = None):
    eng = get_sqlalchemy_engine()

    obj_cols = data_df.select_dtypes(include=["object", "string"]).columns
    if len(obj_cols) > 0:
        transform_df = data_df.copy()
        transform_df[obj_cols] = data_df[obj_cols].where(pd.notnull(data_df[obj_cols]), None)

    try:
        transform_df.to_sql(
            name=table_name,
            con=eng,
            if_exists="append",
            index=False,
            chunksize=1000,
            method="multi",
            dtype=dtype
        )
    except IntegrityError as exc:
        raise RuntimeError(
            f"Database rejected insert into {table_name}: {exc.orig}"
        )

def retrieving_cleaned_json() -> list:
    with open("./data/processed_coffee_data.json", "r") as fh:
        cleaned_data = json.load(fh)

    return cleaned_data
    
def main():
    data = retrieving_cleaned_json()

    search_rows = []
    product_dfs = []

    for page in data:
        search_id = page.get("search_metadata", {}).get("id")

        # Match your SQL column name 'search_param_engine'
        params = page.get("search_parameters", {})

        meta_row = {
            "search_id": search_id,
            **page.get("search_metadata", {}),
            "search_param_engine": params.get("engine"),
            **page.get("search_information", {}),
        }
        meta_row.pop("id", None)  # Remove duplicate 'id' key
        search_rows.append(meta_row)

        results = page.get("organic_results", [])
        if results:
            df_page = pd.DataFrame.from_records(results)
            df_page["search_id"] = search_id
            product_dfs.append(df_page)

    # 1. DataFrame for search_metadata table
    search_metadata_df = pd.DataFrame(search_rows)
    search_metadata_df["created_at"] = pd.to_datetime(search_metadata_df["created_at"])
    search_metadata_df["processed_at"] = pd.to_datetime(search_metadata_df["processed_at"])

    # Combine raw product appearances
    all_results_df = pd.concat(product_dfs, ignore_index=True)
    all_results_df["sponsored"] = all_results_df["sponsored"].fillna(False).astype(bool)

    # 2. DataFrame for products master table (deduplicated by ASIN)
    products_df = (
        all_results_df[["asin", "title", "rating", "extracted_price", "extracted_price_unit"]]
        .drop_duplicates(subset=["asin"], keep="first")
        .rename(columns={
            "extracted_price": "current_price",
            "extracted_price_unit": "price_per_unit"
        })
    )

    # 3. DataFrame for search_results bridge table
    search_results_df = (
        all_results_df[["search_id", "asin", "position", "sponsored", "extracted_price"]]
        .rename(columns={"extracted_price": "listed_price"})
    )

    insert_data("search_metadata", search_metadata_df)
    insert_data("products", products_df)
    insert_data("search_results", search_results_df)

if __name__ == "__main__":
    main()