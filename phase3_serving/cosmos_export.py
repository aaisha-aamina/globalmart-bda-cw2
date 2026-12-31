"""Task 3.3: save the Cosmos DB products as a Parquet file.

The dashboard uses this copy after Cosmos DB has been deleted.
"""
from dashboard_data import SAVED_COPY, load_from_cosmos


def main():
    products, charge = load_from_cosmos()
    if products.empty:
        raise SystemExit("Cosmos DB returned no products. Nothing was saved.")
    SAVED_COPY.parent.mkdir(parents=True, exist_ok=True)
    products.sort_values("product_id").to_parquet(SAVED_COPY, index=False)
    print(f"Saved {len(products):,} products to {SAVED_COPY.name}"
          f" ({charge:.2f} RU)")


if __name__ == "__main__":
    main()
