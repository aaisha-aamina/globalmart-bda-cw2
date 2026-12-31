"""Tests for the alert function. They run on this computer, not in Azure."""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "phase2_streaming" / "alert_function"))
import function_app  # noqa: E402
from window_checks import check_file  # noqa: E402

GOOD = {
    "category": "Laptops",
    "WindowStart": "2026-12-31T08:25:00.0000000Z",
    "WindowEnd": "2026-12-31T08:25:10.0000000Z",
    "EventVolume": 16, "AvgMetricValue": 0.25, "MaxLatencyMs": 300,
    "DataOrigin": "simulated",
}


class FakeBlob:
    def __init__(self, name, text):
        self.name = name
        self.content = text.encode("utf-8")

    def read(self):
        return self.content


class RuleTests(unittest.TestCase):
    def check(self, **changes):
        return check_file(json.dumps({**GOOD, **changes}))

    def test_alert_only_below_zero(self):
        self.assertEqual(len(self.check(AvgMetricValue=-0.01)[1]), 1)
        self.assertEqual(len(self.check(AvgMetricValue=0)[1]), 0)
        self.assertEqual(len(self.check(AvgMetricValue=0.01)[1]), 0)

    def test_bad_values_are_rejected(self):
        bad = [{"category": ""}, {"WindowEnd": "soon"}, {"WindowEnd": None},
               {"EventVolume": 0}, {"EventVolume": "16"},
               {"AvgMetricValue": None}, {"AvgMetricValue": -2},
               {"AvgMetricValue": float("nan")}, {"MaxLatencyMs": -1}]
        for change in bad:
            valid, alerts, problems = self.check(**change)
            self.assertEqual((valid, len(alerts), len(problems)), (0, 0, 1),
                             change)

    def test_one_bad_line_does_not_stop_the_rest(self):
        text = "\n".join([json.dumps(GOOD), "{broken", "[]", "",
                          json.dumps({**GOOD, "AvgMetricValue": -0.5})])
        valid, alerts, problems = check_file(text)
        self.assertEqual((valid, len(alerts)), (2, 1))
        self.assertEqual([p["line"] for p in problems], [2, 3])

    def test_real_stream_analytics_file(self):
        text = (ROOT / "phase2_streaming" / "sample_windows.jsonl").read_text(
            encoding="utf-8")
        rows = [json.loads(line) for line in text.splitlines()]
        valid, alerts, problems = check_file(text)
        self.assertEqual((valid, len(problems)), (30, 0))
        self.assertEqual(len(alerts),
                         sum(row["AvgMetricValue"] < 0 for row in rows))


class FunctionTests(unittest.TestCase):
    def setUp(self):
        function_app.already_alerted.clear()
        self.run_function = (function_app.check_window_file.build()
                             .get_user_function())

    def labels(self, blob):
        with self.assertLogs(level="INFO") as logs:
            self.run_function(blob)
        return [record.getMessage().split(" ", 1)[0]
                for record in logs.records]

    def test_alert_is_logged_once_when_a_file_grows(self):
        low = json.dumps({**GOOD, "AvgMetricValue": -0.5})
        name = "streaming-sink/windows/a.json"
        self.assertEqual(self.labels(FakeBlob(name, low)),
                         ["LOW_SATISFACTION_ALERT", "WINDOW_FILE_CHECKED"])
        grown = low + "\n" + json.dumps(GOOD)
        self.assertEqual(self.labels(FakeBlob(name, grown)),
                         ["WINDOW_FILE_CHECKED"])

    def test_folders_are_ignored(self):
        with self.assertNoLogs(level="INFO"):
            self.run_function(FakeBlob("streaming-sink/windows/2026", ""))


if __name__ == "__main__":
    unittest.main()
