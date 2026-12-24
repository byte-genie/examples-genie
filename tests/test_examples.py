"""Exercise the public scripts using simulated HTTP responses only."""

from contextlib import ExitStack
import io
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import client
import loyalty
import sales
import ontology


class Examples(unittest.TestCase):
    def setUp(self):
        mocks = ExitStack()
        self.addCleanup(mocks.close)
        self.calls = []
        self.replies = []
        mocks.enter_context(patch.dict(os.environ, BYTEGENIE_API_KEY="offline"))
        mocks.enter_context(patch("client.urlopen", self.send))
        mocks.enter_context(patch("client.time.sleep"))
        mocks.enter_context(patch("builtins.print"))

    def send(self, req, timeout):
        self.assertEqual(req.get_header("X-api-key"), "offline")
        self.calls.append((req.get_method(), req.full_url.removeprefix(client.API),
                           json.loads(req.data) if req.data else None))
        return io.BytesIO(json.dumps(self.replies.pop(0)).encode())

    def task(self, result):
        self.replies.extend([{"status": "accepted", "task_id": "sample"},
                             {"status": "running"}, {"status": "completed", "result": result}])

    def test_review_before_confirming(self):
        self.task({"definition": {}, "policy_id": "sample"})
        with patch("builtins.input", return_value="no"):
            loyalty.main()
        self.assertEqual(len(self.calls), 3)

    def test_policy(self):
        self.task({"definition": {}, "policy_id": "loyalty"})
        self.task({"confirmed": True, "policy_id": "loyalty"})
        self.task({"answer": {"status": "answered", "value": 600}})
        with patch("builtins.input", return_value="yes"):
            loyalty.main()
        self.assertEqual([path for method, path, _ in self.calls if method == "POST"],
                         ["/principio/policies/" + name for name in ("formalize", "confirm", "reason")])
        self.assertEqual(self.calls[6][2]["policy_id"], "loyalty")
        self.assertEqual(self.calls[-1][1], "/principio/monitoring/logs/task/sample")

    def test_wrong_confirmation(self):
        self.task({"definition": {}, "policy_id": "loyalty"})
        self.task({"confirmed": True, "policy_id": "wrong"})
        with patch("builtins.input", return_value="yes"), self.assertRaises(SystemExit):
            loyalty.main()
        self.assertEqual(len(self.calls), 6)

    def test_failed_task(self):
        self.replies.append({"status": "failed", "error": "sample failure"})
        with self.assertRaisesRegex(SystemExit, "sample failure"):
            client.wait("analytics", "example")

    def test_sales(self):
        self.replies.append({"models": []})
        with patch.object(sys, "argv", ["sales"]):
            sales.main()
        self.assertEqual(self.calls[0][0:2], ("GET", "/v1/semantic-models"))
        for args, endpoint in [([], "ask"), (["--plan"], "plan")]:
            self.task({"status": "needs_clarification"})
            with patch.object(sys, "argv", ["sales", "model", "sales?", *args]):
                sales.main()
            self.assertEqual(self.calls[-3][1], f"/v1/bi/{endpoint}?async=true")
            self.assertEqual(self.calls[-1][1], "/v1/tasks/sample")

    def test_build_and_verify(self):
        self.task({"model_id": "sales"})
        self.task({"status": "verified"})
        args = ["ontology", "orders", "--version", "0", "--name", "Sales",
                "--rules", "Amounts are positive.", "--verify"]
        with patch.object(sys, "argv", args), patch("builtins.input", return_value="yes"):
            ontology.main()
        self.assertEqual(self.calls[0][2]["version"], 0)
        self.assertEqual(self.calls[3], ("POST", "/v1/semantic-models/sales/verify?async=true", {}))
