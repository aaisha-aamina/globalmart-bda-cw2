"""Task 4.1: show which features mattered most to the AutoML champion.

The two files in automl_outputs/ were downloaded unchanged from Azure
Machine Learning (explanation of LightGBM, job helpful_helmet_jpvjg658).

Each value is the average size of a feature's SHAP value: how far that
feature moved the model's predictions, up or down. Importance shows what
the model used. It does not prove what causes a customer to buy.
"""
import json
from pathlib import Path

OUTPUTS = Path(__file__).resolve().parent / "automl_outputs"
BAR_WIDTH = 40


def load_importance():
    """Return (feature, value, share of the total), largest first."""
    names = json.loads((OUTPUTS / "global_names.json").read_text())
    values = json.loads((OUTPUTS / "global_values.json").read_text())
    if len(names) != len(values):
        raise ValueError("The two Azure files do not match.")
    total = sum(values)
    rows = [(name, value, value / total)
            for name, value in zip(names, values)]
    return sorted(rows, key=lambda row: row[1], reverse=True)


def main():
    rows = load_importance()
    largest = rows[0][1]
    print("Feature importance of the AutoML champion (LightGBM)")
    print("Average size of SHAP values, calculated by Azure ML\n")
    print(f"{'Feature':<22}{'Importance':>10}{'Share':>8}")
    for name, value, share in rows:
        bar = "#" * max(1, round(BAR_WIDTH * value / largest))
        print(f"{name:<22}{value:>10.3f}{share:>8.1%}  {bar}")


if __name__ == "__main__":
    main()
