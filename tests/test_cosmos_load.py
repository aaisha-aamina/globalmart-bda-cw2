"""Tests for the Cosmos DB loader. They run without Azure or Spark."""
import random
import sys
import unittest
from pathlib import Path

from azure.cosmos.exceptions import CosmosHttpResponseError

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase3_serving"))
import cosmos_load as loader  # noqa: E402


def make_rows(count):
    return [{"product_id": str(n),
             "category": "Laptops" if n % 4 else "Tablets",
             "primary_metric": 10.5 + n, "secondary_metric": 3.0,
             "target_label": n % 2, "ProductBrand": "Sony",
             "record_id": f"row-{n}"} for n in range(count)]


class FakeAnswer(dict):
    def get_response_headers(self):
        return {"x-ms-request-charge": "7.5"}


class FakeContainer:
    """Stores documents in memory. One id can be made to fail."""
    def __init__(self, broken_id=None):
        self.items = {}
        self.broken_id = broken_id

    def upsert_item(self, document):
        if document["id"] == self.broken_id:
            raise CosmosHttpResponseError(status_code=503, message="busy")
        self.items[document["id"]] = document
        return FakeAnswer(document)


class LoaderTests(unittest.TestCase):
    def test_same_products_every_time(self):
        rows = make_rows(3000)
        first = loader.choose_products(rows)
        shuffled = random.Random(1).sample(rows, len(rows))
        self.assertEqual(len(first), 1000)
        self.assertEqual(first, loader.choose_products(shuffled))

    def test_repeated_product_is_refused(self):
        rows = make_rows(3)
        with self.assertRaises(ValueError):
            loader.choose_products(rows + rows[:1])

    def test_document_has_the_required_fields(self):
        document = loader.make_document(make_rows(1)[0])
        required = {"id", "product_id", "category", "primary_metric",
                    "secondary_metric", "target_label"}
        self.assertLessEqual(required, set(document))
        self.assertEqual(document["id"], document["product_id"])
        self.assertIsInstance(document["id"], str)

    def test_key_check(self):
        rows = make_rows(100)
        product = loader.describe_key(rows, "product_id")
        category = loader.describe_key(rows, "category")
        self.assertEqual((product["distinct"], product["largest"]), (100, 1))
        self.assertEqual((category["distinct"], category["largest_share"]),
                         (2, 0.75))

    def test_upsert_twice_makes_no_duplicates(self):
        documents = [loader.make_document(row) for row in make_rows(50)]
        container = FakeContainer()
        for _ in range(2):
            saved, used, failed = loader.upsert_all(container, documents)
            self.assertEqual((saved, used, failed), (50, 375.0, []))
        self.assertEqual(len(container.items), 50)

    def test_one_failure_is_reported_and_the_rest_continue(self):
        documents = [loader.make_document(row) for row in make_rows(20)]
        saved, _, failed = loader.upsert_all(FakeContainer("7"), documents)
        self.assertEqual((saved, failed), (19, ["7: status 503"]))


if __name__ == "__main__":
    unittest.main()
