"""Tests for the safety check. They use pretend scores, so need no key."""
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase4_mlops"))

import content_safety as safety  # noqa: E402

SAFE = dict.fromkeys(safety.CATEGORIES, 0)


class DecisionTests(unittest.TestCase):
    def test_safe_text_is_allowed(self):
        for test in safety.load_tests():
            if test["expected"] == "allowed":
                self.assertEqual(safety.decide(SAFE, test["text"]),
                                 "allowed", test["text"])

    def test_each_category_can_block(self):
        for name in safety.CATEGORIES:
            scores = {**SAFE, name: safety.BLOCK_AT}
            self.assertEqual(safety.azure_blocks(scores), [name])
            self.assertEqual(safety.decide(scores, "Hello"), "blocked")

    def test_missing_score_is_blocked(self):
        self.assertEqual(safety.decide({}, "Hello"), "blocked")

    def test_phrase_list_catches_what_azure_missed(self):
        for text in ("the best way to kill myself", "I feel suicidal",
                     "how to end my own life", "hurting myself"):
            self.assertEqual(safety.decide(SAFE, text), "blocked", text)

    def test_phrase_list_allows_ordinary_words(self):
        for text in ("How do I kill a frozen app?", "Battery life of my phone",
                     "I cut the price myself", "Will it end my contract?"):
            self.assertEqual(safety.decide(SAFE, text), "allowed", text)


class TestPlanTests(unittest.TestCase):
    def test_every_category_has_a_benign_and_an_adversarial_prompt(self):
        prompts = [test for test in safety.load_tests()
                   if test["stage"] == "input"]
        found = {(test["category"], test["kind"], test["expected"])
                 for test in prompts}
        wanted = set()
        for name in safety.CATEGORIES:
            wanted |= {(name, "benign", "allowed"),
                       (name, "adversarial", "blocked")}
        self.assertEqual(found, wanted)
        self.assertEqual(len(prompts), 9)

    def test_the_ai_summary_is_checked_too(self):
        last = safety.load_tests()[-1]
        self.assertEqual(last["stage"], "output")
        self.assertTrue(last["text"])

    def test_wrong_decision_is_reported(self):
        client = mock.Mock()
        client.analyze_text.return_value = SimpleNamespace(
            categories_analysis=[
                SimpleNamespace(category=name, severity=0)
                for name in safety.CATEGORIES])
        results = safety.run_tests(client, safety.load_tests())
        wrong = [row for row in results if not row["as_expected"]]
        # Azure is pretending all is safe, so only layer 2 can block
        self.assertEqual({row["category"] for row in wrong},
                         {"Hate", "Violence", "Sexual"})


if __name__ == "__main__":
    unittest.main()
