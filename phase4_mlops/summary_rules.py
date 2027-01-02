"""Task 4.2: what a good AI summary must look like, and how we check it.

This file has no Azure code, so the rules can be tested without a key.
- SCHEMA:          the JSON shape the model must return.
- find_problems(): checks the shape, then checks the answer is grounded,
                   which means it only uses facts that we supplied.
"""
import re

from jsonschema import Draft202012Validator

# Facts the model may use as evidence. We calculate all of them ourselves.
EVIDENCE_FIELDS = [
    "record_count", "average_price", "lowest_price", "highest_price",
    "average_satisfaction", "low_satisfaction_count",
    "purchase_intent_yes_count", "purchase_intent_yes_percent",
]

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["key_findings", "evidence_fields", "recommended_action"],
    "properties": {
        "key_findings": {
            "type": "array", "minItems": 3, "maxItems": 3,
            "items": {"type": "string"},
        },
        "evidence_fields": {
            "type": "array", "minItems": 3, "maxItems": 8,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["field", "value"],
                "properties": {
                    "field": {"type": "string", "enum": EVIDENCE_FIELDS},
                    "value": {"type": "number"},
                },
            },
        },
        "recommended_action": {"type": "string"},
    },
}

NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
NUMBER_WORDS = re.compile(
    r"\b(two|three|four|five|six|seven|eight|nine|ten|half)\b", re.I)
QUOTE_MARKS = re.compile("[\"\u201c\u201d\u00ab\u00bb]")
# The dataset has scores only: nobody wrote or said anything in it
INVENTED_SOURCE = re.compile(
    r"\b(reviews?|reviewers?|comment(s|ed)?|complain(s|ed|ts?)?|"
    r"said|told|testimonials?|quot(e|es|ed))\b", re.I)
CURRENCY = re.compile(r"[$\u00a3\u20ac\u20b9]|\b(USD|GBP|EUR|dollars?|"
                      r"pounds?|euros?)\b", re.I)


def allowed_numbers(facts):
    """Every number the summary may mention."""
    numbers = set(facts["aggregates"].values()) | {1, 5}  # score range
    for record in facts["records"]:
        numbers |= {record["price"], record["satisfaction"],
                    int(record["product_id"])}
    return numbers


def is_supported(text, numbers):
    """True if a supplied number, rounded the same way, equals this one."""
    decimals = len(text.split(".")[1]) if "." in text else 0
    value = float(text.replace(",", ""))
    return any(abs(round(number, decimals) - value) < 1e-9
               for number in numbers)


def find_problems(answer, facts):
    """Return a list of problems. An empty list means the answer passed."""
    errors = Draft202012Validator(SCHEMA).iter_errors(answer)
    problems = [f"schema: {error.message}" for error in errors]
    if problems:
        return problems  # the checks below need the right shape

    for item in answer["evidence_fields"]:
        supplied = facts["aggregates"][item["field"]]
        if abs(item["value"] - supplied) > 1e-9:
            problems.append(f"{item['field']} should be {supplied}, "
                            f"not {item['value']}")

    numbers = allowed_numbers(facts)
    for text in answer["key_findings"] + [answer["recommended_action"]]:
        if not text.strip():
            problems.append("a sentence is empty")
        for found in NUMBER.findall(text):
            if not is_supported(found.rstrip(","), numbers):
                problems.append(f"{found} is not in the supplied facts")
        if NUMBER_WORDS.search(text):
            problems.append("write numbers as digits so they can be checked")
        if QUOTE_MARKS.search(text):
            problems.append("quotation marks are not allowed")
        if INVENTED_SOURCE.search(text):
            problems.append("the data has no customer reviews or quotes")
        if CURRENCY.search(text):
            problems.append("the dataset does not name the currency")
    return problems
