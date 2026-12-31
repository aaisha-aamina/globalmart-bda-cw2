"""Data functions for the dashboard, kept apart from the page itself.

The dashboard can read from two places:
- Cosmos DB, while it is running in Azure.
- A saved Parquet copy, after the Azure services are deleted.
"""
from pathlib import Path

import pandas as pd

from cosmos_setup import get_container, request_charge

SAVED_COPY = (Path(__file__).resolve().parent.parent / "data" / "processed"
              / "cosmos_products.parquet")

FIELDS = ["product_id", "category", "product_brand", "primary_metric",
          "secondary_metric", "target_label"]
SCORES = [1, 2, 3, 4, 5]
ALL_CATEGORIES = "All categories"


def load_from_cosmos():
    """Read every product from Cosmos DB. Return (table, RU used).

    The read-only key is enough here, so the dashboard cannot change or
    delete any data.
    """
    charges = []
    sql = "SELECT " + ", ".join(f"c.{name}" for name in FIELDS) + " FROM c"
    container = get_container("COSMOS_READ_KEY")
    documents = list(container.query_items(
        sql, enable_cross_partition_query=True,
        response_hook=lambda headers, _: charges.append(
            request_charge(headers))))
    return pd.DataFrame(documents, columns=FIELDS), sum(charges)


def load_saved_copy():
    """Read the Parquet copy made by cosmos_export.py."""
    return pd.read_parquet(SAVED_COPY, columns=FIELDS)


def filter_category(products, category):
    """Keep one category, or every product."""
    if category == ALL_CATEGORIES:
        return products
    return products[products["category"] == category]


def count_scores(products):
    """Count products at each satisfaction score, including empty scores."""
    counts = (products["secondary_metric"].astype(int).value_counts()
              .reindex(SCORES, fill_value=0))
    return pd.DataFrame({
        "score": SCORES,
        "products": counts.to_list(),
        "share": (counts / max(len(products), 1)).to_list(),
    })


def lowest_rated(products, limit=10):
    """Return the lowest-rated products.

    Many products share the same score, so ties need a rule: the higher
    price comes first, then the smaller product ID.
    """
    ordered = products.assign(id_number=products["product_id"].astype(int))
    ordered = ordered.sort_values(
        ["secondary_metric", "primary_metric", "id_number"],
        ascending=[True, False, True]).head(limit)
    return pd.DataFrame({
        "Rank": range(1, len(ordered) + 1),
        "Product ID": ordered["product_id"].to_list(),
        "Brand": ordered["product_brand"].to_list(),
        "Category": ordered["category"].to_list(),
        "Satisfaction (1 to 5)": ordered["secondary_metric"].astype(
            int).to_list(),
        "Price (published units)": ordered["primary_metric"].to_list(),
        "Purchase intent": ordered["target_label"].map(
            {1: "Yes", 0: "No"}).to_list(),
    })
