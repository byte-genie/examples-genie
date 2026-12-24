"""Small REST helper for these examples. Requires Python 3.10+."""

import json
import os
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

API = "https://api.byte-genie.com"
STATUS_PATH = {
    "policy": "/principio/monitoring/logs/task/",
    "analytics": "/v1/tasks/",
}


def request(path, payload=None):
    key = os.getenv("BYTEGENIE_API_KEY")
    if not key:
        raise SystemExit("Set BYTEGENIE_API_KEY in your environment first.")
    headers = {"X-API-Key": key, "Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    try:
        with urlopen(Request(API + path, data=data, headers=headers), timeout=120) as response:
            return json.load(response)
    except HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code} for {path}. See https://docs.byte-genie.com/errors/") from exc
    except (URLError, TimeoutError) as exc:
        raise SystemExit("Connection failed. Check the last task before resubmitting.") from exc


def wait(kind, task_id, timeout=1800):
    """Resume a task using its original family and ID."""
    path = STATUS_PATH[kind] + quote(task_id, safe="")
    print(f"Polling {kind} task {task_id}", file=sys.stderr)
    deadline = time.monotonic() + timeout
    delay = 2
    while time.monotonic() < deadline:
        task = request(path)
        status = task["status"]
        if status == "completed":
            return task["result"]
        if status == "failed":
            raise SystemExit(task.get("error") or "Task failed.")
        if status not in {"running", "accepted"}:
            raise SystemExit(f"Unexpected task status {status!r}.")
        time.sleep(delay)
        delay = min(10, delay * 2)
    raise SystemExit(f"Polling timed out. Resume {kind} task {task_id} before retrying.")


def submit(path, payload):
    kind = "policy" if path.startswith("/principio/policies/") else "analytics"
    if kind == "analytics":
        path += "?async=true"
    receipt = request(path, payload)
    if receipt.get("status") != "accepted" or not receipt.get("task_id"):
        raise SystemExit("Expected a task receipt. Check the request before retrying.")
    return wait(kind, receipt["task_id"])
