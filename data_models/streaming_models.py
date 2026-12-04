from typing import Any
from pydantic import BaseModel, Field

class PurchaseOption(BaseModel):
    extracted_primary_price: float | None = None

class ProductRecord(BaseModel):
    # position: str | None = None
    # query_displayed: str | None = None
    # source_section: str  # e.g., "organic_results" or "featured_products"

    # Product fields
    position: int | None = None
    asin: str
    sponsored: bool = False
    title: str
    rating: float | None = None
    reviews: int | None = None
    bought_last_month: str | None = None
    price: str | None = None
    extracted_price: float | None = None
    price_unit: str | None = None
    extracted_price_unit: float | None = None

    # Nested fields preserved for Kafka / MongoDB / DynamoDB
    tags: list[str] = Field(default_factory=list)
    delivery: list[str] = Field(default_factory=list)