"""Tests for the dashboard. They run without Azure."""
import sys
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd
import streamlit as st
from azure.core.exceptions import ServiceRequestError
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase3_serving"))
import dashboard_data as data  # noqa: E402

PRODUCTS = pd.DataFrame(
    [("20", "Laptops", "HP", 50.0, 1.0, 1),
     ("3", "Laptops", "Sony", 50.0, 1.0, 0),
     ("4", "Tablets", "Apple", 900.0, 1.0, 1),
     ("5", "Tablets", "Apple", 10.0, 4.0, 0),
     ("6", "Laptops", "HP", 999.0, 5.0, 1)], columns=data.FIELDS)


class DataTests(unittest.TestCase):
    def test_lowest_score_first_then_price_then_id(self):
        table = data.lowest_rated(PRODUCTS, 4)
        self.assertEqual(table["Product ID"].to_list(), ["4", "3", "20", "5"])
        self.assertEqual(table["Rank"].to_list(), [1, 2, 3, 4])
        self.assertEqual(table["Purchase intent"].to_list(),
                         ["Yes", "No", "Yes", "No"])

    def test_empty_scores_are_shown_as_zero(self):
        counts = data.count_scores(PRODUCTS)
        self.assertEqual(counts["products"].to_list(), [3, 0, 0, 1, 1])
        self.assertAlmostEqual(counts["share"].sum(), 1)

    def test_category_filter(self):
        self.assertEqual(len(data.filter_category(PRODUCTS, "Tablets")), 2)
        self.assertEqual(
            len(data.filter_category(PRODUCTS, data.ALL_CATEGORIES)), 5)


class SecurityTests(unittest.TestCase):
    def test_dashboard_asks_for_the_read_only_key(self):
        container = mock.Mock()
        container.query_items.return_value = []
        with mock.patch.object(data, "get_container",
                               return_value=container) as connect:
            data.load_from_cosmos()
        connect.assert_called_once_with("COSMOS_READ_KEY")


class PageTests(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()

    def open_page(self):
        return AppTest.from_file(str(ROOT / "phase3_serving" / "app.py"),
                                 default_timeout=30).run()

    def test_filter_changes_the_page_without_reading_again(self):
        with mock.patch.object(data, "load_from_cosmos",
                               return_value=(PRODUCTS, 30.0)) as load:
            page = self.open_page()
            self.assertFalse(page.exception)
            self.assertEqual(page.metric[0].value, "5")
            page.selectbox[0].select("Tablets").run()
            self.assertEqual(page.metric[0].value, "2")
            self.assertEqual(len(page.dataframe[0].value), 2)
            load.assert_called_once()  # the second run used the cache

    def test_connection_problem_shows_a_safe_message(self):
        with mock.patch.object(data, "load_from_cosmos",
                               side_effect=ServiceRequestError("secret-url")):
            page = self.open_page()
        self.assertFalse(page.exception)
        self.assertIn("Could not read from", page.error[0].value)
        self.assertNotIn("secret-url", page.error[0].value)


if __name__ == "__main__":
    unittest.main()
