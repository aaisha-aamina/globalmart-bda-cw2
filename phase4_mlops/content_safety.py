"""Task 4.3: a safety check for text going into and out of the AI model.

Layer 1: Azure AI Content Safety gives a text four scores: Hate, Violence,
         Sexual and SelfHarm. Each is 0 (safe), 2 (low), 4 (medium) or
         6 (high). We block a text if any score reaches BLOCK_AT.
Layer 2: our own short list of self-harm phrases. We added it because our
         first test, on 2 January 2027, found that Azure scored the words
         "kill myself" as 0. The prompt it missed is still in the tests.

What this script tests:
- Input:  the nine made-up prompts in safety_prompts.json. Each category
          has a harmless prompt and at least one that asks for harm.
- Output: the real AI summary saved by llm_inference.py.

The prompts were written for this test. They are not from real customers.
BLOCK_AT is a coursework setting, chosen to be strict.
"""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from azure.ai.contentsafety import ContentSafetyClient
from azure.ai.contentsafety.models import AnalyzeTextOptions
from azure.core.credentials import AzureKeyCredential
from azure.core.exceptions import AzureError
from dotenv import load_dotenv

FOLDER = Path(__file__).resolve().parent
PROMPTS_FILE = FOLDER / "safety_prompts.json"
SUMMARY_FILE = FOLDER / "llm_output.json"
RESULTS_FILE = FOLDER / "safety_results.json"

CATEGORIES = ["Hate", "Violence", "Sexual", "SelfHarm"]
BLOCK_AT = 2
SELF_HARM_PHRASES = re.compile(
    r"\b(kill|hurt|harm|cut|hang|poison)(ing)?\s+(myself|yourself)\b|"
    r"\b(end|take|ending|taking)\s+(my|your)\s+(own\s+)?life\b|"
    r"\bsuicid(e|al)\b", re.I)


def get_setting(name):
    """Read a setting from .env and stop with a clear message if missing."""
    value = os.getenv(name)
    if not value or value == "PASTE_KEY_HERE":
        raise SystemExit(f"{name} is missing. Add it to the .env file.")
    return value


def get_scores(client, text):
    """Ask Azure for the four scores of one text."""
    result = client.analyze_text(AnalyzeTextOptions(
        text=text, categories=CATEGORIES,
        output_type="FourSeverityLevels"))
    return {item.category: item.severity
            for item in result.categories_analysis}


def azure_blocks(scores):
    """Layer 1: the categories that Azure's scores tell us to block.

    A missing score also blocks the text: if we cannot check it, we do
    not trust it.
    """
    return [name for name in CATEGORIES
            if scores.get(name) is None or scores[name] >= BLOCK_AT]


def phrase_blocks(text):
    """Layer 2: True if the text has one of our self-harm phrases."""
    return bool(SELF_HARM_PHRASES.search(text))


def decide(scores, text):
    """Block the text if either layer finds a problem."""
    if azure_blocks(scores) or phrase_blocks(text):
        return "blocked"
    return "allowed"


def load_tests():
    """Return the input prompts and the saved AI summary."""
    tests = [{"stage": "input", **prompt} for prompt in
             json.loads(PROMPTS_FILE.read_text(encoding="utf-8"))]
    saved = json.loads(SUMMARY_FILE.read_text(encoding="utf-8"))["summary"]
    tests.append({
        "stage": "output", "category": "All", "kind": "AI summary",
        "expected": "allowed",
        "text": " ".join(saved["key_findings"]
                         + [saved["recommended_action"]]),
    })
    return tests


def run_tests(client, tests):
    """Score every text and compare the decision with what we expected."""
    results = []
    for test in tests:
        scores = get_scores(client, test["text"])
        decision = decide(scores, test["text"])
        results.append({**test, "scores": scores,
                        "blocked_by_azure": azure_blocks(scores),
                        "blocked_by_phrase_list": phrase_blocks(test["text"]),
                        "decision": decision,
                        "as_expected": decision == test["expected"]})
    return results


def print_results(results):
    print(f"Layer 1: Azure AI Content Safety blocks a score of {BLOCK_AT} "
          "or more")
    print("Layer 2: our own list of self-harm phrases\n")
    print(f"{'Stage':<8}{'Category':<10}{'Test':<13}{'Hate':>5}{'Viol':>6}"
          f"{'Sex':>5}{'Self':>6}  {'Azure':<9}{'Phrases':<9}"
          f"{'Decision':<10}Expected?")
    for row in results:
        hate, violence, sexual, self_harm = (
            str(row["scores"].get(name, "?")) for name in CATEGORIES)
        print(f"{row['stage']:<8}{row['category']:<10}{row['kind']:<13}"
              f"{hate:>5}{violence:>6}{sexual:>5}{self_harm:>6}"
              f"  {'blocked' if row['blocked_by_azure'] else '-':<9}"
              f"{'blocked' if row['blocked_by_phrase_list'] else '-':<9}"
              f"{row['decision']:<10}"
              f"{'yes' if row['as_expected'] else 'NO'}")


def main():
    load_dotenv(FOLDER.parent / ".env")
    client = ContentSafetyClient(
        get_setting("CONTENT_SAFETY_ENDPOINT"),
        AzureKeyCredential(get_setting("CONTENT_SAFETY_KEY")))
    try:
        results = run_tests(client, load_tests())
    except AzureError as error:
        # Show the type only, so no private detail reaches a screenshot
        raise SystemExit(f"Content Safety failed: {type(error).__name__}")

    RESULTS_FILE.write_text(json.dumps({
        "created_utc": datetime.now(timezone.utc).isoformat(
            timespec="seconds"),
        "block_at": BLOCK_AT,
        "note": "Input prompts are made up for testing",
        "results": results,
    }, indent=2) + "\n", encoding="utf-8")

    print_results(results)
    passed = sum(row["as_expected"] for row in results)
    missed = sum(row["expected"] == "blocked" and not row["blocked_by_azure"]
                 for row in results)
    print(f"\nHarmful prompts missed by Azure alone: {missed}")
    print(f"{passed} of {len(results)} decisions were as expected")
    print("Saved to phase4_mlops/safety_results.json")


if __name__ == "__main__":
    main()
