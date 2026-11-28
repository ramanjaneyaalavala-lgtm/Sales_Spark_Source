"""Capture real, live Spark UI pages using Chrome's DevTools protocol.

Start headless Chrome with --remote-debugging-port=9222 and the Spark app before
running this helper. It does not synthesize or redraw any UI content.
"""
import base64
import json
import time
from pathlib import Path
from urllib.request import urlopen

import websocket


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "screenshots"
PAGES = json.load(urlopen("http://127.0.0.1:9222/json"))
page = next(x for x in PAGES if x["type"] == "page")
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=15)
counter = 0


def call(method, params=None):
    global counter
    counter += 1
    ws.send(json.dumps({"id": counter, "method": method, "params": params or {}}))
    while True:
        response = json.loads(ws.recv())
        if response.get("id") == counter:
            if "error" in response:
                raise RuntimeError(response["error"])
            return response.get("result", {})


def evaluate(expression):
    return call("Runtime.evaluate", {"expression": expression, "returnByValue": True})


def screenshot(name):
    image = call("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": False})
    path = OUT / name
    path.write_bytes(base64.b64decode(image["data"]))
    print(path, path.stat().st_size)


def navigate(url):
    call("Page.navigate", {"url": url})
    time.sleep(1.5)


call("Page.enable")
call("Runtime.enable")
navigate("http://localhost:4040/jobs/job/?id=88")
evaluate("if (document.querySelector('#job-dag-viz .arrow-closed')) document.querySelector('#job-dag-viz').click()")
time.sleep(1.0)
evaluate("document.querySelector('#job-dag-viz').scrollIntoView()")
time.sleep(0.3)
screenshot("dag_visualization.png")

navigate("http://localhost:4040/SQL/execution/?id=35")
evaluate("if (document.querySelector('#physical-plan-details-arrow.arrow-closed')) document.querySelector('[onclick=\"clickPhysicalPlanDetails();\"]').click()")
evaluate("document.querySelector('#physical-plan-details').scrollIntoView()")
time.sleep(0.3)
screenshot("dataframe_execution.png")

navigate("http://localhost:4040/SQL/")
screenshot("spark_sql_queries.png")

# These show the saved, unedited console/report text produced by the Spark run.
def report_shot(filename, marker, image_name):
    navigate((ROOT / "results" / filename).as_uri())
    if marker:
        evaluate("window.find(" + json.dumps(marker) + ")")
        time.sleep(0.2)
    screenshot(image_name)


report_shot("complete_execution_log.txt", "Spark version:", "console_execution.png")
report_shot("dataset_overview.txt", "First 10 source records:", "dataset_output.png")
report_shot("dataset_overview.txt", "Raw schema and data types:", "schema_output.png")
report_shot("data_quality_report.txt", None, "data_quality.png")
report_shot("dataframe_results.txt", "Category revenue:", "category_revenue.png")
report_shot("dataframe_results.txt", "Top five products by units sold:", "top_products.png")
report_shot("dataframe_results.txt", "Revenue by source sales region", "location_revenue.png")
report_shot("rdd_results.txt", None, "rdd_comparison.png")
report_shot("execution_plan.txt", "== Physical Plan ==", "execution_plan.png")

ws.close()
