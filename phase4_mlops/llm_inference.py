"""Task 4.2: summarise 10 real product records with a small AI model.

1. Choose one product and the nine products closest to it in price, with
   the same category and brand (each product has one record in this data).
2. Calculate the facts ourselves from the original Kaggle fields.
3. Ask gpt-4.1-mini in Microsoft Foundry for a summary in fixed JSON.
4. Check the answer with summary_rules.py. If it breaks a rule, tell the
   model what was wrong and try again, up to three times.

The simulated dates are not sent. There are no customer reviews in the
dataset, so the model is told not to invent any.

See the prompt only:  python phase4_mlops/llm_inference.py --show-prompt
Call the model:       python phase4_mlops/llm_inference.py
"""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from openai import OpenAI, OpenAIError

from summary_rules import SCHEMA, find_problems

ROOT = Path(__file__).resolve().parent.parent
SILVER_FILE = ROOT / "data/processed/electronics_silver.csv"
OUTPUT_FILE = ROOT / "phase4_mlops/llm_output.json"

PRODUCT_ID = "13350"  # the first product in the dashboard's lowest-rated list
RECORDS = 10
MAX_ATTEMPTS = 3

SYSTEM_PROMPT = """You are a careful retail data analyst for GlobalMart.
Use only the facts in the JSON the user sends. Follow these rules:
- Write exactly 3 short key findings and 1 recommended action.
- In evidence_fields, copy names and values exactly from aggregates.
- Only use numbers that appear in the facts. Write them as digits.
- Do not work out new numbers, such as differences or other percentages.
- Satisfaction is a score from 1 (low) to 5 (high). A low score is 1 or 2.
- The dataset has scores only. Do not mention or invent customer reviews,
  quotations, opinions or reasons for a score.
- Do not use quotation marks. Do not name a currency: prices are in the
  currency units published by Kaggle.
- These are only 10 records, so do not claim that one thing causes another.
"""


def get_setting(name):
    """Read a setting from .env and stop with a clear message if missing."""
    value = os.getenv(name)
    if not value or value == "PASTE_KEY_HERE":
        raise SystemExit(f"{name} is missing. Add it to the .env file.")
    return value


def choose_records(products, product_id):
    """Return the product and the nine closest in price in its group."""
    match = products[products["product_id"] == product_id]
    if match.empty:
        raise SystemExit(f"Product {product_id} is not in the data.")
    chosen = match.iloc[0]
    group = products[(products["category"] == chosen["category"])
                     & (products["product_brand"] == chosen["product_brand"])]
    gap = (group["primary_metric"] - chosen["primary_metric"]).abs()
    return (group.assign(gap=gap).sort_values(["gap", "product_id"])
            .head(RECORDS))


def build_facts(rows):
    """Turn the rows into the only facts the model is allowed to use."""
    price = rows["primary_metric"]
    satisfaction = rows["secondary_metric"]
    intent = rows["target_label"]
    return {
        "category": rows["category"].iloc[0],
        "brand": rows["product_brand"].iloc[0],
        "aggregates": {
            "record_count": len(rows),
            "average_price": round(float(price.mean()), 2),
            "lowest_price": round(float(price.min()), 2),
            "highest_price": round(float(price.max()), 2),
            "average_satisfaction": round(float(satisfaction.mean()), 2),
            "low_satisfaction_count": int((satisfaction <= 2).sum()),
            "purchase_intent_yes_count": int(intent.sum()),
            "purchase_intent_yes_percent": round(
                float(intent.mean() * 100), 1),
        },
        "records": [
            {
                "product_id": row.product_id,
                "price": round(float(row.primary_metric), 2),
                "satisfaction": int(row.secondary_metric),
                "purchase_intent": "yes" if row.target_label == 1 else "no",
                "summary_context": row.summary_context,
            }
            for row in rows.itertuples()
        ],
    }


def first_messages(facts):
    """The instructions, then the facts as JSON."""
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": json.dumps(facts, indent=1)},
    ]


def summarise(client, model, facts):
    """Ask for a summary until it passes every check.

    Return (answer, number of attempts, tokens used).
    """
    messages = first_messages(facts)
    tokens = 0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        reply = client.chat.completions.create(
            model=model, messages=messages, temperature=0, max_tokens=600,
            response_format={"type": "json_schema", "json_schema": {
                "name": "product_summary", "strict": True,
                "schema": SCHEMA}},
        )
        tokens += reply.usage.total_tokens
        text = reply.choices[0].message.content or ""
        try:
            answer = json.loads(text)
            problems = find_problems(answer, facts)
        except json.JSONDecodeError:
            problems = ["the answer is not complete JSON"]
        if not problems:
            return answer, attempt, tokens
        print(f"Attempt {attempt} rejected:", "; ".join(problems))
        messages += [
            {"role": "assistant", "content": text},
            {"role": "user", "content": "Fix these problems and answer "
             "again: " + "; ".join(problems)},
        ]
    raise SystemExit("No answer passed the checks, so nothing was saved.")


def main():
    parser = argparse.ArgumentParser(description="Summarise 10 records.")
    parser.add_argument("--show-prompt", action="store_true",
                        help="print the prompt without calling the model")
    options = parser.parse_args()

    products = pd.read_csv(SILVER_FILE, dtype={"product_id": str})
    facts = build_facts(choose_records(products, PRODUCT_ID))
    if options.show_prompt:
        for message in first_messages(facts):
            print(f"--- {message['role']} ---\n{message['content']}")
        return

    load_dotenv(ROOT / ".env")
    model = get_setting("FOUNDRY_DEPLOYMENT")
    client = OpenAI(base_url=get_setting("FOUNDRY_ENDPOINT"),
                    api_key=get_setting("FOUNDRY_KEY"),
                    timeout=60, max_retries=3)
    try:
        answer, attempts, tokens = summarise(client, model, facts)
    except OpenAIError as error:
        # Show the type only, so no private detail reaches a screenshot
        raise SystemExit(f"The model call failed: {type(error).__name__}")

    OUTPUT_FILE.write_text(json.dumps({
        "created_utc": datetime.now(timezone.utc).isoformat(
            timespec="seconds"),
        "model": model,
        "attempts": attempts,
        "total_tokens": tokens,
        "checks_passed": True,
        "facts_supplied": facts,
        "summary": answer,
    }, indent=2) + "\n", encoding="utf-8")

    print(f"{facts['brand']} {facts['category']}: {len(facts['records'])} "
          f"real records, starting from product {PRODUCT_ID}")
    print(f"Model: {model}   Attempts: {attempts}   Tokens: {tokens:,}\n")
    print(json.dumps(answer, indent=2))
    print("\nPassed: JSON schema, evidence values, and grounding rules")
    print("Saved to", OUTPUT_FILE.relative_to(ROOT).as_posix())


if __name__ == "__main__":
    main()
