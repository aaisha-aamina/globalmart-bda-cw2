"""Tests for the RU benchmark. They run without Azure."""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase3_serving"))
import cosmos_benchmark as benchmark  # noqa: E402


class FakeDocument(dict):
    def get_response_headers(self):
        return {"x-ms-request-charge": "1"}


class FakeContainer:
    """Answers like Cosmos DB and remembers how it was asked."""
    def __init__(self):
        self.calls = []

    def read_item(self, item, partition_key):
        self.calls.append((item, partition_key))
        return FakeDocument(id=item)

    def query_items(self, sql, parameters, response_hook, **where):
        self.calls.append((sql, parameters[0]["value"], where))
        for charge in ("2.5", "3.25"):  # two pages of results
            response_hook({"x-ms-request-charge": charge}, None)
            yield {"product_id": "1"}


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.container = FakeContainer()

    def test_point_read_uses_id_and_partition_key(self):
        documents, charge = benchmark.point_read(self.container)
        self.assertEqual((len(documents), charge), (1, 1.0))
        self.assertEqual(self.container.calls,
                         [(benchmark.PRODUCT_ID, benchmark.PRODUCT_ID)])

    def test_every_page_is_charged(self):
        _, charge = benchmark.cross_partition_query(self.container)
        self.assertEqual(charge, 5.75)

    def test_each_query_looks_in_the_right_place(self):
        benchmark.single_partition_query(self.container)
        benchmark.cross_partition_query(self.container)
        single, cross = self.container.calls
        self.assertEqual(single[2], {"partition_key": benchmark.PRODUCT_ID})
        self.assertEqual(cross[2], {"enable_cross_partition_query": True})
        self.assertIn("secondary_metric <=", cross[0])

    def test_warm_up_is_not_counted(self):
        result = benchmark.measure(self.container, benchmark.point_read, 3)
        self.assertEqual(result["ru_each_run"], [1.0, 1.0, 1.0])
        self.assertEqual(len(self.container.calls), 4)


if __name__ == "__main__":
    unittest.main()
