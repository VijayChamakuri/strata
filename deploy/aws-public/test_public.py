from contextlib import nullcontext
from datetime import datetime, timezone
from decimal import Decimal
from http.server import HTTPServer
import json
from pathlib import Path
import tempfile
from threading import Thread
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import status

with patch.dict("sys.modules", {"boto3": Mock()}):
    import retire


class StatusTest(unittest.TestCase):
    def test_reports_leader_quorum_and_latest_ack(self):
        healthy = [
            b"strata_raft_role 2\n", b"strata_raft_term 3\n",
            b"strata_raft_commit_index 12\n", b"strata_membership_voters 3\n",
        ]
        follower = [b"strata_raft_role 0\n", *healthy[1:]]
        now = datetime.now(timezone.utc)
        with patch.object(status, "urlopen", side_effect=[
            nullcontext(healthy), nullcontext(follower), URLError("offline")
        ]):
            result = status.collect(["one", "two", "three"], now, now.isoformat(), now)
        self.assertEqual(result["health"], "healthy")
        self.assertEqual(result["leader"], 1)
        self.assertEqual(result["commit_index"], 12)
        self.assertEqual(result["members"][2]["health"], "unreachable")
        self.assertEqual(result["last_write_at"], now.isoformat())
        self.assertIn('href="status.json"', status.page(result))

    def test_serves_only_the_read_only_status_files(self):
        with tempfile.TemporaryDirectory() as path, HTTPServer(("127.0.0.1", 0), status.ReadOnly) as http:
            http.directory = Path(path)
            (http.directory / "index.html").write_text("test page")
            (http.directory / "status.json").write_text("{}")
            thread = Thread(target=http.serve_forever)
            thread.start()
            try:
                endpoint = f"http://127.0.0.1:{http.server_port}"
                with urlopen(endpoint) as response:
                    self.assertEqual(response.read(), b"test page")
                with urlopen(Request(f"{endpoint}/status.json", method="HEAD")) as response:
                    self.assertEqual(response.read(), b"")
                with self.assertRaises(HTTPError) as missing:
                    urlopen(f"{endpoint}/missing")
                self.assertEqual(missing.exception.code, 404)
                with self.assertRaises(HTTPError) as write:
                    urlopen(Request(f"{endpoint}/status.json", data=b"{}"))
                self.assertEqual(write.exception.code, 501)
            finally:
                http.shutdown()
                thread.join()


class RetirementTest(unittest.TestCase):
    @patch.dict("os.environ", {
        "STACK_ID": "test-stack",
        "PROJECT": "strata-public-test",
        "LAUNCHED_AT": datetime.now(timezone.utc).isoformat(),
        "GROSS_HOURLY_USD": "0.02",
        "CAP_USD": "40",
        "ARCHIVE_BUCKET": "test-bucket",
    })
    def test_deadline_and_spend_request_the_same_stack_deletion(self):
        cloudformation, s3 = Mock(), Mock()
        with patch.object(retire.boto3, "client", side_effect={"cloudformation": cloudformation, "s3": s3}.__getitem__), patch.object(
            retire, "cost_since", side_effect=[Decimal("39.99"), Decimal(40)]
        ) as cost:
            self.assertFalse(retire.handler({"reason": "spend"}, None)["retiring"])
            cloudformation.delete_stack.assert_not_called()
            self.assertTrue(retire.handler({"reason": "spend"}, None)["retiring"])
            cloudformation.delete_stack.assert_called_once_with(StackName="test-stack")
            self.assertEqual(json.loads(s3.put_object.call_args.kwargs["Body"])["reason"], "spend")

            cloudformation.reset_mock()
            cost.reset_mock()
            self.assertTrue(retire.handler({"reason": "deadline"}, None)["retiring"])
            cloudformation.delete_stack.assert_called_once_with(StackName="test-stack")
            cost.assert_not_called()

    def test_spend_sums_gross_billing_pages_for_the_project(self):
        billing = Mock()
        billing.get_cost_and_usage.side_effect = [
            {
                "ResultsByTime": [{"Total": {"UnblendedCost": {"Amount": "25.25"}}}],
                "NextPageToken": "next",
            },
            {"ResultsByTime": [{"Total": {"UnblendedCost": {"Amount": "14.75"}}}]},
        ]
        start = datetime(2026, 12, 9, tzinfo=timezone.utc)
        with patch.object(retire.boto3, "client", return_value=billing):
            self.assertEqual(retire.cost_since(start, start, "strata-public-test"), Decimal(40))
        first, second = billing.get_cost_and_usage.call_args_list
        self.assertEqual(first.kwargs["Filter"]["And"][0]["Tags"]["Values"], ["strata-public-test"])
        self.assertEqual(second.kwargs["NextPageToken"], "next")
