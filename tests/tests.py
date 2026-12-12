import pytest
from src.utils.comms import check_schema

def test_schema():
    approved_tables = {"search_metadata", "search_results", "products", "users", "raw_search_pages", "processed_ingestions"}

    df = check_schema()

    assert set(df['table_name']) == approved_tables