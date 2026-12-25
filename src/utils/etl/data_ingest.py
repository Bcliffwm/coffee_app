import argparse
from uuid import UUID

import pandas as pd
from sqlalchemy import text, func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

from src.utils.comms import get_sqlalchemy_engine
from src.utils.data_generator.generate_users import generate_users
from src.utils.etl.data_cleaning import (
    amazon_data_manifest,
    clean_page,
    convert_currencies,
    get_raw_pages,
    google_data_manifest,
    land_raw_pages,
)


SOURCE_CONFIG = {
    "amazon": {
        "engine": "amazon",
        "raw_path": "./data/raw/amazon_streaming_data_raw.json",
        "manifest": amazon_data_manifest,
        "product_key": "asin",
    },
    "google": {
        "engine": "google_shopping",
        "raw_path": "./data/raw/google_streaming_data_raw.json",
        "manifest": google_data_manifest,
        "product_key": "product_id",
    },
}


def insert_if_new(key_column: str, update_columns: list[str] | None = None):
    """
    Insert rows into PostgreSQL.

    On a key conflict:
    - Update the specified columns when update_columns is provided.
    - Otherwise, leave the existing row unchanged.
    """
    update_columns = update_columns or []

    def insert_rows(pd_table, connection, keys, data_iter):
        rows = [dict(zip(keys, row)) for row in data_iter]

        if not rows:
            return 0

        statement = pg_insert(pd_table.table).values(rows)

        if update_columns:
            updates = {
                column: func.coalesce(
                    statement.excluded[column],
                    pd_table.table.c[column],
                )
                for column in update_columns
            }

            statement = statement.on_conflict_do_update(
                index_elements=[key_column],
                set_=updates,
            )
        else:
            statement = statement.on_conflict_do_nothing(
                index_elements=[key_column]
            )

        result = connection.execute(statement)
        return result.rowcount

    return insert_rows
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
    except IntegrityError as exc:
        original_error = (
            getattr(exc, "orig", None)
            or getattr(exc.__cause__, "orig", exc)
        )

        raise RuntimeError(
            f"Database rejected insert into {table_name}: "
            f"{original_error}"
        ) from exc


def build_search_metadata_dataframe(
    cleaned_pages: list[dict],
    ingestion_id: UUID,
) -> pd.DataFrame:
    """Build shared search metadata for either source."""
    search_rows = []

    for page in cleaned_pages:
        metadata = page.get("search_metadata") or {}
        params = page.get("search_parameters") or {}
        information = page.get("search_information") or {}

        search_id = metadata.get("id")

        if not search_id:
            raise ValueError(
                "A page is missing search_metadata.id. "
                "Its results cannot be linked to a search."
            )

        search_rows.append({
            "search_id": search_id,
            "ingestion_id": str(ingestion_id),
            "status": metadata.get("status"),
            "created_at": metadata.get("created_at"),
            "processed_at": metadata.get("processed_at"),
            "total_time_taken": metadata.get("total_time_taken"),
            "search_param_engine": params.get("engine"),
            "total_results": information.get("total_results"),
            "query_displayed": information.get("query_displayed"),
            "page": information.get("page"),
        })

    search_metadata_df = pd.DataFrame(search_rows)

    if search_metadata_df.empty:
        raise ValueError("No search metadata was found in this ingestion.")

    if search_metadata_df["search_id"].duplicated().any():
        raise ValueError(
            "The batch contains duplicate search IDs. "
            "Inspect the raw pages before loading."
        )

    for column in ("created_at", "processed_at"):
        search_metadata_df[column] = pd.to_datetime(
            search_metadata_df[column],
            errors="raise",
            utc=True,
        )

    return search_metadata_df


def collect_search_results(
    cleaned_pages: list[dict],
    results_section: str,
) -> pd.DataFrame:
    """
    Collect source results and attach each page's parent search ID.
    """
    rows = []

    for page in cleaned_pages:
        metadata = page.get("search_metadata") or {}
        search_id = metadata.get("id")

        if not search_id:
            raise ValueError(
                "A page is missing search_metadata.id; "
                "its results cannot be linked to a search."
            )

        results = page.get(results_section) or []

        if not isinstance(results, list):
            raise ValueError(
                f"{results_section} must be a list "
                f"for search {search_id}."
            )

        for result in results:
            if not isinstance(result, dict):
                raise ValueError(
                    f"An item in {results_section} for search "
                    f"{search_id} is not a JSON object."
                )

            # Assign search_id last so the parent page's ID takes precedence.
            rows.append({**result, "search_id": search_id})

    return pd.DataFrame(rows)


def add_missing_columns(
    data_df: pd.DataFrame,
    columns: list[str],
) -> pd.DataFrame:
    """Add optional fields that were absent from the whole batch."""
    for column in columns:
        if column not in data_df.columns:
            data_df[column] = None

    return data_df


def build_amazon_dataframes(
    cleaned_pages: list[dict],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build Amazon product and search-result DataFrames."""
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

    results_df = collect_search_results(
        cleaned_pages,
        results_section="organic_results",
    )

    if results_df.empty:
        return (
            pd.DataFrame(columns=product_columns),
            pd.DataFrame(columns=result_columns),
        )

    results_df = add_missing_columns(
        results_df,
        [
            "asin",
            "title",
            "rating",
            "position",
            "sponsored",
            "extracted_price",
            "extracted_price_unit",
        ],
    )

    if (
        results_df["asin"].isna().any()
        or results_df["title"].isna().any()
        or results_df["asin"].eq("").any()
        or results_df["title"].eq("").any()
    ):
        raise ValueError(
            "An Amazon result is missing asin or title."
        )

    sponsored = results_df["sponsored"]

    invalid_sponsored = (
        sponsored.notna()
        & ~sponsored.isin([True, False])
    )

    if invalid_sponsored.any():
        raise ValueError(
            "An Amazon sponsored value is not a boolean."
        )

    results_df["sponsored"] = sponsored.fillna(False)

    # Preserve the previous selection rule: prefer a record containing
    # both price fields, then a record containing a price.
    product_candidates = results_df.copy()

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
        .rename(columns={
            "extracted_price": "current_price",
            "extracted_price_unit": "price_per_unit",
        })
    )

    search_results_df = (
        results_df[
            [
                "search_id",
                "asin",
                "position",
                "sponsored",
                "extracted_price",
            ]
        ]
        .rename(columns={
            "extracted_price": "listed_price",
        })
    )

    return products_df, search_results_df


def build_google_dataframes(
    cleaned_pages: list[dict],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build Google Shopping product and search-result DataFrames."""
    product_columns = [
        "product_id",
        "title",
        "rating",
        "reviews",
        "current_price"
    ]

    result_columns = [
        "search_id",
        "product_id",
        "position",
        "source",
        "displayed_price",
        "listed_price",
    ]

    results_df = collect_search_results(
        cleaned_pages,
        results_section="shopping_results",
    )

    if results_df.empty:
        return (
            pd.DataFrame(columns=product_columns),
            pd.DataFrame(columns=result_columns),
        )

    results_df = add_missing_columns(
        results_df,
        [
            "product_id",
            "title",
            "rating",
            "reviews",
            "position",
            "source",
            "price",
            "extracted_price",
        ],
    )

    if (
        results_df["product_id"].isna().any()
        or results_df["title"].isna().any()
        or results_df["product_id"].eq("").any()
        or results_df["title"].eq("").any()
    ):
        raise ValueError(
            "A Google Shopping result is missing product_id or title."
        )

    # Associate each result with its page's search timestamp.
    search_times = {}

    for page in cleaned_pages:
        metadata = page.get("search_metadata") or {}
        search_id = metadata.get("id")

        search_times[search_id] = (
            metadata.get("processed_at")
            or metadata.get("created_at")
        )

    product_candidates = results_df.copy()

    product_candidates["observed_at"] = pd.to_datetime(
        product_candidates["search_id"].map(search_times),
        errors="raise",
        utc=True,
    )

    product_candidates["has_price"] = (
        product_candidates["extracted_price"].notna()
    )

    # Prefer the latest result with an available price for each product.
    products_df = (
        product_candidates
        .sort_values(
            by=["has_price", "observed_at"],
            ascending=[False, False],
            na_position="last",
            kind="stable",
        )
        .drop_duplicates(subset=["product_id"], keep="first")
        .rename(columns={"extracted_price": "current_price"})
        [product_columns]
    )

    search_results_df = (
        results_df[
            [
                "search_id",
                "product_id",
                "position",
                "source",
                "price",
                "extracted_price"
            ]
        ]
        .rename(columns={
            "price": "displayed_price",
            "extracted_price": "listed_price"
        })
    )

    return products_df, search_results_df


def build_user_dataframe() -> pd.DataFrame:
    """Generate a DataFrame matching the users table."""
    schema_columns = [
        "user_id",
        "name",
        "username",
        "ssn",
        "job_title",
        "email",
        "street_address",
        "city",
        "state_abbr",
        "zip_code",
        "card_name",
        "cardholder_name",
        "credit_card_num",
        "expiration_date",
        "security_number",
        "subscription_tier",
        "membership_discount_rate",
    ]

    all_users = generate_users()

    users_df = (
        pd.DataFrame.from_dict(all_users, orient="index")
        .reset_index(names="user_id")
        .rename(columns={
            "job": "job_title",
            "mail": "email",
        })
    )

    return users_df[schema_columns]


def seed_users():
    """Generate users and insert any user IDs not already present."""
    users_df = build_user_dataframe()
    engine = get_sqlalchemy_engine()

    with engine.begin() as connection:
        insert_data(
            "users",
            users_df,
            connection,
            method=insert_if_new("user_id"),
        )

    print("Finished seeding users.")


def process_ingestion(ingestion_id: UUID, source_key: str):
    """Clean and load one existing raw ingestion batch."""
    config = SOURCE_CONFIG.get(source_key)

    if config is None:
        raise ValueError(f"Unsupported source: {source_key!r}")

    raw_pages = get_raw_pages(ingestion_id)

    if not raw_pages:
        raise ValueError(
            f"No raw pages found for ingestion ID {ingestion_id}."
        )

    cleaned_pages = [
        clean_page(page, config["manifest"])
        for page in raw_pages
    ]

    # Preserves your existing behavior: convert_currencies is expected
    # to modify cleaned_pages in place.
    if source_key == "google":
        convert_currencies(cleaned_pages)

    search_metadata_df = build_search_metadata_dataframe(
        cleaned_pages,
        ingestion_id,
    )

    if source_key == "amazon":
        products_df, search_results_df = build_amazon_dataframes(
            cleaned_pages
        )
    elif source_key == "google":
        products_df, search_results_df = build_google_dataframes(
            cleaned_pages
        )
    else:
        raise ValueError(f"Unsupported source: {source_key!r}")

    engine = get_sqlalchemy_engine()

    # The marker and all source-table inserts commit together.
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
            f"{source_key}_products",
            products_df,
            connection,
            method=insert_if_new(config["product_key"], update_columns=['current_price'] if source_key == "google" else None),
        )

        insert_data(
            f"{source_key}_search_results",
            search_results_df,
            connection,
        )

    print(f"Successfully processed {source_key} batch: {ingestion_id}")


def run_source(source_key: str, ingestion_id: UUID | None = None):
    """Land a source's raw file, or process an existing ingestion."""
    config = SOURCE_CONFIG[source_key]

    if ingestion_id is None:
        ingestion_id = land_raw_pages(config["raw_path"])
        print(f"Landed raw {source_key} batch: {ingestion_id}")
    else:
        print(f"Reading existing {source_key} batch: {ingestion_id}")

    process_ingestion(ingestion_id, source_key)


def main():
    parser = argparse.ArgumentParser(
        description="Land and process coffee search data."
    )

    parser.add_argument(
        "--source",
        choices=["amazon", "google", "both"],
        default="both",
        help="Source to process. Defaults to both.",
    )

    parser.add_argument(
        "--ingestion-id",
        type=UUID,
        help=(
            "Process an existing raw batch. Requires --source amazon "
            "or --source google."
        ),
    )

    parser.add_argument(
        "--seed-users",
        action="store_true",
        help="Seed users only, without running search ingestion.",
    )

    args = parser.parse_args()

    if args.seed_users:
        if args.ingestion_id is not None or args.source != "both":
            parser.error(
                "--seed-users cannot be combined with --source "
                "or --ingestion-id."
            )

        seed_users()
        return

    if args.ingestion_id is not None and args.source == "both":
        parser.error(
            "--ingestion-id requires --source amazon or --source google."
        )

    if args.source == "both":
        run_source("amazon")
        run_source("google")

        # Preserves your current default behavior.
        seed_users()
    else:
        run_source(args.source, args.ingestion_id)


if __name__ == "__main__":
    main()