import argparse
from uuid import UUID

import pandas as pd
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

from src.utils.comms import get_sqlalchemy_engine
from src.utils.etl.data_cleaning import (
    clean_page,
    get_raw_pages,
    land_raw_pages,
)
from src.utils.data_generator.generate_users import generate_users

RAW_JSON_PATH = "./data/streaming_coffee_data_raw.json"


def insert_products_if_new(pd_table, connection, keys, data_iter):
    """Insert products while leaving existing ASINs unchanged."""
    rows = [dict(zip(keys, row)) for row in data_iter]

    if not rows:
        return 0

    statement = (
        pg_insert(pd_table.table)
        .values(rows)
        .on_conflict_do_nothing(index_elements=["asin"])
    )

    result = connection.execute(statement)
    return result.rowcount


def insert_data(
    table_name: str,
    data_df: pd.DataFrame,
    connection: Connection,
    dtype: dict | None = None,
    method="multi",
):
    """Insert a DataFrame using the caller's database transaction."""
    if data_df.empty:
        print(f"No rows to insert into {table_name}.")
        return

    transform_df = data_df.copy()

    object_columns = transform_df.select_dtypes(
        include=["object", "string"]
    ).columns

    if len(object_columns) > 0:
        transform_df[object_columns] = transform_df[object_columns].where(
            pd.notnull(transform_df[object_columns]),
            None,
        )

    try:
        transform_df.to_sql(
            name=table_name,
            con=connection,
            if_exists="append",
            index=False,
            chunksize=1000,
            method=method,
            dtype=dtype,
        )
    except (IntegrityError) as exc:
        orig = getattr(exc, "orig", None) or getattr(exc.__cause__, "orig", exc)
        raise RuntimeError(
            f"Database rejected insert into {table_name}: {orig}"
        ) from exc


def build_dataframes(cleaned_pages: list[dict]):
    """Transform cleaned API pages into the three database DataFrames."""
    search_rows = []
    product_dfs = []

    for page in cleaned_pages:
        metadata = page.get("search_metadata") or {}
        params = page.get("search_parameters") or {}
        information = page.get("search_information") or {}

        search_id = metadata.get("id")

        if not search_id:
            raise ValueError(
                "A page is missing search_metadata.id; "
                "it cannot be linked to search results."
            )

        # Explicitly map fields to the search_metadata table.
        search_rows.append({
            "search_id": search_id,
            "status": metadata.get("status"),
            "created_at": metadata.get("created_at"),
            "processed_at": metadata.get("processed_at"),
            "total_time_taken": metadata.get("total_time_taken"),
            "search_param_engine": params.get("engine"),
            "total_results": information.get("total_results"),
            "query_displayed": information.get("query_displayed"),
            "page": information.get("page"),
        })

        results = page.get("organic_results") or []

        if results:
            df_page = pd.DataFrame.from_records(results)
            df_page["search_id"] = search_id
            product_dfs.append(df_page)

    search_metadata_df = pd.DataFrame(search_rows)

    # Stop rather than silently choose between multiple pages with the
    # same search ID. The database schema expects one row per search ID.
    if search_metadata_df["search_id"].duplicated().any():
        raise ValueError(
            "The batch contains duplicate search IDs. "
            "Inspect the raw pages before loading."
        )

    search_metadata_df["created_at"] = pd.to_datetime(
        search_metadata_df["created_at"],
        errors="raise",
        utc=True,
    )
    search_metadata_df["processed_at"] = pd.to_datetime(
        search_metadata_df["processed_at"],
        errors="raise",
        utc=True,
    )

    product_columns = [
        "asin",
        "title",
        "rating",
        "current_price",
        "price_per_unit",
    ]

    result_columns = [
        "search_id",
        "asin",
        "position",
        "sponsored",
        "listed_price",
    ]

    # A search can be valid even when it returns no organic products.
    if not product_dfs:
        return (
            search_metadata_df,
            pd.DataFrame(columns=product_columns),
            pd.DataFrame(columns=result_columns),
        )

    all_results_df = pd.concat(product_dfs, ignore_index=True)

    # Optional fields may be absent from every result in a batch.
    for column in [
        "asin",
        "title",
        "rating",
        "position",
        "sponsored",
        "extracted_price",
        "extracted_price_unit",
    ]:
        if column not in all_results_df.columns:
            all_results_df[column] = None

    # The source is expected to provide booleans or missing values.
    # Do not use astype(bool): a string like "False" becomes True.
    sponsored_values = all_results_df["sponsored"]

    invalid_sponsored = (
        sponsored_values.notna()
        & ~sponsored_values.isin([True, False])
    )
    if invalid_sponsored.any():
        raise ValueError(
            "Found a sponsored value that is not a boolean. "
            "Inspect the source data before loading."
        )

    all_results_df["sponsored"] = sponsored_values.fillna(False)

    # Prefer a single observation containing both price fields.
    product_candidates = all_results_df.copy()

    product_candidates["has_price_pair"] = (
        product_candidates["extracted_price"].notna()
        & product_candidates["extracted_price_unit"].notna()
    )
    product_candidates["has_price"] = (
        product_candidates["extracted_price"].notna()
    )

    products_df = (
        product_candidates
        .sort_values(
            by=["has_price_pair", "has_price"],
            ascending=[False, False],
            kind="stable",
        )
        [
            [
                "asin",
                "title",
                "rating",
                "extracted_price",
                "extracted_price_unit",
            ]
        ]
        .drop_duplicates(subset=["asin"], keep="first")
        .fillna({"extracted_price": 0, "extracted_price_unit": 0})
        .rename(columns={
            "extracted_price": "current_price",
            "extracted_price_unit": "price_per_unit",
        })
    )

    # Keep the price observed for each individual search appearance.
    search_results_df = (
        all_results_df[
            [
                "search_id",
                "asin",
                "position",
                "sponsored",
                "extracted_price",
            ]
        ]
        .rename(columns={"extracted_price": "listed_price"})
    )

    return search_metadata_df, products_df, search_results_df

def build_user_dataframe():
    schema_cols = ["user_id", 
                   "name", 
                   "username", 
                   "ssn", 
                   "job_title", 
                   "email", 
                   "street_address", 
                   "city", "state_abbr", 
                   "zip_code",
                   "card_name",
                   "cardholder_name",
                   "credit_card_num",
                   "expiration_date",
                   "security_number",
                   "subscription_tier",
                   "membership_discount_rate"]
    all_users = generate_users()
    users_df = pd.DataFrame.from_dict(all_users, orient="index").reset_index(names="user_id")
    users_df = users_df.rename(columns={"job":"job_title", "mail": "email"})
    return users_df[schema_cols]

def process_ingestion(ingestion_id: UUID):
    """Clean and load one existing raw ingestion batch."""
    raw_pages = get_raw_pages(ingestion_id)

    if not raw_pages:
        raise ValueError(
            f"No raw pages found for ingestion ID {ingestion_id}"
        )

    cleaned_pages = [clean_page(page) for page in raw_pages]

    (
        search_metadata_df,
        products_df,
        search_results_df,
    ) = build_dataframes(cleaned_pages)

    users_df = build_user_dataframe()
    
    engine = get_sqlalchemy_engine()

    # The batch marker and all supporting-table inserts are committed
    # together. An exception rolls the whole transaction back.
    with engine.begin() as connection:
        claimed_id = connection.execute(
            text("""
                INSERT INTO processed_ingestions (ingestion_id)
                VALUES (:ingestion_id)
                ON CONFLICT (ingestion_id) DO NOTHING
                RETURNING ingestion_id
            """),
            {"ingestion_id": str(ingestion_id)},
        ).scalar_one_or_none()

        if claimed_id is None:
            print(f"Batch {ingestion_id} was already processed; skipping.")
            return

        insert_data(
            "search_metadata",
            search_metadata_df,
            connection,
        )

        insert_data(
            "products",
            products_df,
            connection,
            method=insert_products_if_new,
        )

        insert_data(
            "search_results",
            search_results_df,
            connection,
        )

        insert_data(
            "users",
            users_df,
            connection,
        )

    print(f"Successfully processed batch: {ingestion_id}")


def main(ingestion_id: UUID | None = None):
    if ingestion_id is None:
        # Land a new batch before processing it.
        ingestion_id = land_raw_pages(RAW_JSON_PATH)
        print(f"Landed raw batch: {ingestion_id}")

        
    else:
        print(f"Reading existing raw batch: {ingestion_id}")

    process_ingestion(ingestion_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Land and process coffee search data."
    )
    parser.add_argument(
        "--ingestion-id",
        type=UUID,
        help=(
            "Process an existing raw batch instead of landing "
            "a new raw JSON file."
        ),
    )
    parser.add_argument(
        "--db-connection",
                type=str,
                help=(
                    "Either the Docker or Localhost database connection string"
                )
    )

    args = parser.parse_args()
    main(ingestion_id=args.ingestion_id)