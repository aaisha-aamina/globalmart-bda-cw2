"""Task 2.3: Azure Function that checks each new window file.

It runs when Stream Analytics writes a file to streaming-sink. It logs to
Application Insights as a label followed by JSON, so KQL can read it:
- WINDOW_FILE_CHECKED     one summary for each run
- LOW_SATISFACTION_ALERT  a window with AvgMetricValue below 0
- INVALID_WINDOW_ROW      a line that failed validation

The threshold is a coursework one, not observed operational policy.
"""
import json
import logging

import azure.functions as func

from window_checks import check_file

app = func.FunctionApp()

# Stream Analytics adds to the same file several times a minute, and each
# change runs this function again. Remember alerts already logged. This is
# lost if Azure restarts the function, so alert_id is still needed.
already_alerted = set()


def log_event(level, label, details):
    logging.log(level, "%s %s", label, json.dumps(details))


# ADLS Gen2 needs source="EventGrid": the ordinary polling trigger does not
# support storage accounts with a hierarchical namespace.
@app.blob_trigger(arg_name="blob", path="streaming-sink/{name}",
                  connection="SINK_STORAGE_CONNECTION",
                  source=func.BlobSource.EVENT_GRID)
def check_window_file(blob: func.InputStream):
    content = blob.read()
    if not blob.name.endswith(".json") or not content:
        return  # ADLS Gen2 folders can appear as empty blobs

    text = content.decode("utf-8-sig", errors="replace")
    valid, alerts, problems = check_file(text)

    new_alerts = [alert for alert in alerts
                  if alert["alert_id"] not in already_alerted]
    for alert in new_alerts:
        log_event(logging.WARNING, "LOW_SATISFACTION_ALERT",
                  {"file": blob.name, **alert})
        already_alerted.add(alert["alert_id"])
    for problem in problems:
        log_event(logging.ERROR, "INVALID_WINDOW_ROW",
                  {"file": blob.name, **problem})

    log_event(logging.INFO, "WINDOW_FILE_CHECKED", {
        "file": blob.name,
        "valid_rows": valid,
        "invalid_rows": len(problems),
        "low_satisfaction_rows": len(alerts),
        "new_alerts": len(new_alerts),
    })
