"""Task 2.3: checks for the window files written by Stream Analytics.

This file has no Azure code, so the rules can be tested on any computer.
"""
import json
from datetime import datetime

# Coursework threshold set by the brief. It is NOT a real company policy.
# metric_value runs from -1 to 1, so below 0 means satisfaction below 3 of 5.
ALERT_THRESHOLD = 0
THRESHOLD_NOTE = "coursework threshold, not observed operational policy"


def is_number(value):
    """True for whole and decimal numbers (Python counts True as 1)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def find_problem(row):
    """Return what is wrong with one window row, or None if it is valid."""
    if not isinstance(row, dict):
        return "row is not a JSON object"
    if not isinstance(row.get("category"), str) or not row["category"]:
        return "category is missing"
    try:
        datetime.fromisoformat(row["WindowEnd"][:19])
    except (KeyError, TypeError, ValueError):
        return "WindowEnd is missing or not a date"
    if not is_number(row.get("EventVolume")) or row["EventVolume"] < 1:
        return "EventVolume must be 1 or more"
    average = row.get("AvgMetricValue")
    if not is_number(average) or not -1 <= average <= 1:
        return "AvgMetricValue must be from -1 to 1"
    if not is_number(row.get("MaxLatencyMs")) or row["MaxLatencyMs"] < 0:
        return "MaxLatencyMs must be 0 or more"
    return None


def make_alert(row):
    """Describe one low-satisfaction window."""
    return {
        # The same window always gets the same ID, so repeats can be spotted
        "alert_id": f"{row['category']}|{row['WindowEnd'][:19]}Z",
        "category": row["category"],
        "window_end": row["WindowEnd"],
        "avg_metric_value": row["AvgMetricValue"],
        "event_volume": row["EventVolume"],
        "max_latency_ms": row["MaxLatencyMs"],
        "threshold": ALERT_THRESHOLD,
        "threshold_note": THRESHOLD_NOTE,
        "data_origin": row.get("DataOrigin", "unknown"),
    }


def check_file(text):
    """Check every line. Return (valid row count, alerts, problems)."""
    valid, alerts, problems = 0, [], []
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            problem = find_problem(row)
        except json.JSONDecodeError:
            problem = "line is not valid JSON"
        if problem:
            problems.append({"line": number, "problem": problem})
            continue
        valid += 1
        if row["AvgMetricValue"] < ALERT_THRESHOLD:
            alerts.append(make_alert(row))
    return valid, alerts, problems
