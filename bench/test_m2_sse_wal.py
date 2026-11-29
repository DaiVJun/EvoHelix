import contextlib
import types
import unittest
from unittest.mock import Mock, patch

from scenarios import m2_sse_wal


class TestCaptureFailure(unittest.TestCase):
    def test_records_missing_capture_and_continues_to_small_budget(self):
        class SmallBudgetStarted(Exception):
            pass

        def configure(services):
            if services.get("gateway", {}).get("COLLECTOR_BUDGET_BYTES") == 32 << 20:
                raise SmallBudgetStarted

        def wait(fn, description, **kwargs):
            if description == "all unique anomalies in ClickHouse":
                raise RuntimeError("timeout after 180s: " + description)

        run = types.SimpleNamespace(
            args=types.SimpleNamespace(quick=False, concurrency=1000),
            configure=configure, load=Mock(return_value={"errors": 0, "anomaly_trace_ids": ["missing"]}),
            metrics=Mock(return_value={}), goroutines=Mock(return_value=10),
            profile=Mock(), paused=lambda _: contextlib.nullcontext(),
            wait=wait, check=Mock(), raw={}, report={},
        )
        with patch.object(m2_sse_wal, "captured", return_value=0), \
                patch.object(m2_sse_wal, "metric", return_value=0), \
                patch.object(m2_sse_wal.time, "sleep"), \
                patch.object(m2_sse_wal.time, "monotonic", side_effect=[0, 181]):
            with self.assertRaises(SmallBudgetStarted):
                m2_sse_wal.run(run)
        run.check.assert_any_call("optimized-268435456_capture", False, expected=1, captured=0)


if __name__ == "__main__":
    unittest.main()
