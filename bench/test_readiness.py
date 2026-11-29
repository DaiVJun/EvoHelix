import io
import unittest
import urllib.error
from unittest.mock import patch

from scenarios.common import Run


class TestReadiness(unittest.TestCase):
    def test_waits_for_http_ready_after_restart(self):
        run = Run.__new__(Run)
        run.raw = {"http": []}
        url = "http://localhost:28089/metrics"
        responses = [
            urllib.error.HTTPError(url, 502, "Bad Gateway", {}, io.BytesIO(b"")),
            urllib.error.HTTPError(url, 200, "OK", {}, io.BytesIO(b"")),
        ]
        with patch("scenarios.common.urllib.request.urlopen", side_effect=responses):
            self.assertTrue(run.wait(lambda: run.ready("gateway-b"), "cold gateway", timeout=1, interval=0))
        self.assertEqual([row["status"] for row in run.raw["http"]], [502, 200])

    def test_normal_requests_still_reject_http_errors(self):
        run = Run.__new__(Run)
        run.raw = {"http": []}
        response = urllib.error.HTTPError("http://localhost:28089/metrics", 502, "Bad Gateway", {}, io.BytesIO(b""))
        with patch("scenarios.common.urllib.request.urlopen", side_effect=response):
            with self.assertRaisesRegex(RuntimeError, "HTTP 502"):
                run.api("gateway-b", "/metrics")


if __name__ == "__main__":
    unittest.main()
