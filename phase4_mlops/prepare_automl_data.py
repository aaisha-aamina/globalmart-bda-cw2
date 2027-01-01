"""Task 4.1: split the original Kaggle records for Azure AutoML.

- Target:   PurchaseIntent (0 = no, 1 = yes), exactly as published.
- Features: the seven native columns in FEATURES. ProductID is left out
            because it only identifies a row. No generated column is used.
- Split:    80% for training and 20% kept back for the final test.
            Whole products go to one side only (group-aware), and both
            sides keep the same share of yes and no (stratified).

There are no real dates in this dataset, so a split by time is not possible.
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RAW_FILE = ROOT / "data/raw/consumer_electronics_sales_data.csv"
TRAIN_FILE = ROOT / "data/processed/automl_train.csv"
TEST_FILE = ROOT / "data/processed/automl_test.csv"

SEED = 20521439
TEST_SHARE = 0.20
GROUP = "ProductID"
TARGET = "PurchaseIntent"
FEATURES = [
    "ProductCategory", "ProductBrand", "ProductPrice", "CustomerAge",
    "CustomerGender", "PurchaseFrequency", "CustomerSatisfaction",
]


def split_records(records):
    """Return (training rows, test rows). No product is in both."""
    # One row per product, with its first label, so we can choose products
    products = records.drop_duplicates(GROUP)
    test_products = products.groupby(TARGET)[GROUP].sample(
        frac=TEST_SHARE, random_state=SEED)
    in_test = records[GROUP].isin(test_products)
    return records[~in_test], records[in_test]


def describe(name, rows):
    """Print the size and class balance of one set of rows."""
    yes = (rows[TARGET] == "1").sum()
    print(f"{name:<9}{len(rows):>7,}{len(rows) - yes:>9,}{yes:>9,}"
          f"{yes / len(rows):>10.1%}")


def main():
    # Read everything as text so that no published value is altered
    records = pd.read_csv(RAW_FILE, dtype=str)
    train, test = split_records(records)
    shared = set(train[GROUP]) & set(test[GROUP])
    if shared:
        raise ValueError("A product is in both files.")

    for rows, path in [(train, TRAIN_FILE), (test, TEST_FILE)]:
        rows[FEATURES + [TARGET]].to_csv(path, index=False,
                                         lineterminator="\n")

    print("Original Kaggle records, split for AutoML")
    print(f"{'':<9}{'Rows':>7}{'No (0)':>9}{'Yes (1)':>9}{'Yes share':>10}")
    describe("All", records)
    describe("Training", train)
    describe("Test", test)
    print("Different products:", f"{records[GROUP].nunique():,}")
    print("Products in both files:", len(shared))
    print("Features:", ", ".join(FEATURES))
    print("Left out:", GROUP)


if __name__ == "__main__":
    main()
