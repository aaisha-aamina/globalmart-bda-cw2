"""Tests for the AutoML data split and results. They need no Azure account."""
import sys
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase4_mlops"))

import feature_importance  # noqa: E402
import prepare_automl_data as split  # noqa: E402


class SplitTests(unittest.TestCase):
    def setUp(self):
        self.records = pd.read_csv(split.RAW_FILE, dtype=str)
        self.train, self.test = split.split_records(self.records)

    def test_every_record_is_used_once(self):
        both = pd.concat([self.train, self.test]).sort_index()
        self.assertTrue(both.equals(self.records))

    def test_class_balance_is_the_same(self):
        shares = [(rows[split.TARGET] == "1").mean()
                  for rows in (self.train, self.test)]
        self.assertAlmostEqual(shares[0], shares[1], places=3)

    def test_same_seed_gives_the_same_split(self):
        again = split.split_records(self.records)[1]
        self.assertTrue(again.equals(self.test))

    def test_repeated_products_stay_together(self):
        repeated = pd.concat([self.records.head(100)] * 2,
                             ignore_index=True)
        train, test = split.split_records(repeated)
        self.assertFalse(set(train[split.GROUP]) & set(test[split.GROUP]))

    def test_target_and_id_are_not_features(self):
        self.assertEqual(len(split.FEATURES), 7)
        self.assertNotIn(split.TARGET, split.FEATURES)
        self.assertNotIn(split.GROUP, split.FEATURES)


class ImportanceTests(unittest.TestCase):
    def test_azure_explained_exactly_our_features(self):
        rows = feature_importance.load_importance()
        self.assertEqual({row[0] for row in rows}, set(split.FEATURES))
        self.assertAlmostEqual(sum(row[2] for row in rows), 1)


if __name__ == "__main__":
    unittest.main()
