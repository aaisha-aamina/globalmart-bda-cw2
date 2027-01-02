"""Tests for the AI summary. They use a pretend model, so need no key."""
import copy
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase4_mlops"))

import llm_inference as llm  # noqa: E402
from summary_rules import find_problems  # noqa: E402

PRODUCTS = pd.read_csv(llm.SILVER_FILE, dtype={"product_id": str})
ROWS = llm.choose_records(PRODUCTS, llm.PRODUCT_ID)
FACTS = llm.build_facts(ROWS)
TOTALS = FACTS["aggregates"]

GOOD = {
    "key_findings": [
        f"The average satisfaction is {TOTALS['average_satisfaction']}.",
        f"{TOTALS['low_satisfaction_count']} of 10 records score 1 or 2.",
        f"The average price is {TOTALS['average_price']:,} units.",
    ],
    "evidence_fields": [
        {"field": name, "value": TOTALS[name]}
        for name in ("average_satisfaction", "low_satisfaction_count",
                     "average_price")
    ],
    "recommended_action": "Check the quality of the low scoring products.",
}


def reply(answer):
    """Make a pretend reply in the same shape as the real one."""
    message = SimpleNamespace(content=json.dumps(answer))
    return SimpleNamespace(choices=[SimpleNamespace(message=message)],
                           usage=SimpleNamespace(total_tokens=100))


def pretend_client(*answers):
    client = mock.Mock()
    client.chat.completions.create.side_effect = [
        reply(answer) for answer in answers]
    return client


class FactTests(unittest.TestCase):
    def test_ten_different_records_from_one_group(self):
        self.assertEqual(ROWS["product_id"].nunique(), 10)
        self.assertEqual(ROWS["product_id"].iloc[0], llm.PRODUCT_ID)
        self.assertEqual(len(ROWS[["category", "product_brand"]]
                             .drop_duplicates()), 1)

    def test_facts_match_the_original_kaggle_file(self):
        raw = pd.read_csv(
            ROOT / "data/raw/consumer_electronics_sales_data.csv",
            dtype={"ProductID": str}).set_index("ProductID")
        for record in FACTS["records"]:
            source = raw.loc[record["product_id"]]
            self.assertEqual(record["price"], round(source.ProductPrice, 2))
            self.assertEqual(record["satisfaction"],
                             source.CustomerSatisfaction)
            self.assertEqual(record["purchase_intent"] == "yes",
                             source.PurchaseIntent == 1)


class SchemaTests(unittest.TestCase):
    def test_good_answer_passes(self):
        self.assertEqual(find_problems(GOOD, FACTS), [])

    def test_missing_or_extra_parts_are_rejected(self):
        for name in GOOD:
            answer = {key: GOOD[key] for key in GOOD if key != name}
            self.assertTrue(find_problems(answer, FACTS), name)
        self.assertTrue(find_problems({**GOOD, "extra": 1}, FACTS))

    def test_unknown_evidence_field_is_rejected(self):
        answer = copy.deepcopy(GOOD)
        answer["evidence_fields"][0]["field"] = "customer_reviews"
        self.assertTrue(find_problems(answer, FACTS))


class GroundingTests(unittest.TestCase):
    def check_rejected(self, sentence):
        answer = {**GOOD, "recommended_action": sentence}
        self.assertTrue(find_problems(answer, FACTS), sentence)

    def test_wrong_evidence_value_is_rejected(self):
        answer = copy.deepcopy(GOOD)
        answer["evidence_fields"][0]["value"] += 0.5
        self.assertTrue(find_problems(answer, FACTS))

    def test_invented_content_is_rejected(self):
        self.check_rejected("Sales fell by 47% last month.")
        self.check_rejected("Customers wrote \u201cpoor battery\u201d.")
        self.check_rejected("Reviews mention a weak battery.")
        self.check_rejected("Lower the price by $100.")
        self.check_rejected("Seven products need attention.")


class SummariseTests(unittest.TestCase):
    def test_bad_answer_is_sent_back_then_corrected(self):
        bad = {**GOOD, "recommended_action": "Aim for 99% satisfaction."}
        client = pretend_client(bad, GOOD)
        with mock.patch("builtins.print"):
            answer, attempts, tokens = llm.summarise(client, "m", FACTS)
        self.assertEqual((answer, attempts, tokens), (GOOD, 2, 200))
        last = client.chat.completions.create.call_args.kwargs["messages"]
        self.assertIn("99", last[-1]["content"])

    def test_stops_after_three_bad_answers(self):
        bad = {**GOOD, "recommended_action": "Aim for 99% satisfaction."}
        client = pretend_client(bad, bad, bad)
        with mock.patch("builtins.print"), self.assertRaises(SystemExit):
            llm.summarise(client, "m", FACTS)
        self.assertEqual(client.chat.completions.create.call_count, 3)

    def test_prompt_has_the_rules_and_no_simulated_dates(self):
        system, user = llm.first_messages(FACTS)
        self.assertIn("Do not mention or invent customer reviews",
                      system["content"])
        self.assertNotIn("simulated", user["content"])
        self.assertNotIn("event_timestamp", user["content"])

    def test_missing_key_gives_a_clear_message(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            with self.assertRaisesRegex(SystemExit, "FOUNDRY_KEY"):
                llm.get_setting("FOUNDRY_KEY")


if __name__ == "__main__":
    unittest.main()
