import unittest
from unittest.mock import patch, MagicMock
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from user_data.strategies.reconciliation import (
    EntryReconciliation, ReconciliationClient, ReconciliationReport, blocked_report,
)

class TestReconciliationClient(unittest.TestCase):
    def setUp(self):
        self.client = ReconciliationClient(
            base_url="http://localhost:3000",
            api_key="test_key",
            bot_id="freqtrade-alpha-1",
        )

    @patch.object(ReconciliationClient, "fetch_wows_state")
    def test_reconciliation_passes_when_positions_match(self, mock_fetch):
        mock_fetch.return_value = {
            "botId": "freqtrade-alpha-1",
            "status": "running",
            "account": {"cash": 50000.0, "totalEquity": 51500.0, "currentExposure": 1500.0},
            "limits": {"maxAggregateExposure": 5000.0, "maxOrderNotional": 750.0},
            "positions": [
                {"symbol": "SOLUSDT", "quantity": 10.0, "avgCostNative": 150.0, "costBasisUsd": 1500.0}
            ],
            "unresolvedQuarantineCount": 0,
        }

        local_trades = [{"pair": "SOL/USDT", "amount": 10.0}]
        report = self.client.reconcile(local_trades)

        self.assertTrue(report.in_sync)
        self.assertTrue(report.can_trade)
        self.assertEqual(report.status, "running")
        self.assertEqual(report.max_order_notional, 750.0)
        self.assertIsNone(report.discrepancy_reason)

    @patch.object(ReconciliationClient, "fetch_wows_state")
    def test_reconciliation_fails_on_quantity_mismatch(self, mock_fetch):
        mock_fetch.return_value = {
            "botId": "freqtrade-alpha-1",
            "status": "running",
            "account": {"cash": 50000.0},
            "positions": [
                {"symbol": "SOLUSDT", "quantity": 10.0}
            ],
            "unresolvedQuarantineCount": 0,
        }

        # Local trade has 8.0 instead of 10.0
        local_trades = [{"pair": "SOL/USDT", "amount": 8.0}]
        report = self.client.reconcile(local_trades)

        self.assertFalse(report.in_sync)
        self.assertFalse(report.can_trade)
        self.assertEqual(report.status, "attention_required")
        self.assertIn("Quantity mismatch on SOLUSDT", report.discrepancy_reason)

    @patch.object(ReconciliationClient, "fetch_wows_state")
    def test_reconciliation_blocks_when_quarantines_exist(self, mock_fetch):
        mock_fetch.return_value = {
            "botId": "freqtrade-alpha-1",
            "status": "attention_required",
            "positions": [],
            "unresolvedQuarantineCount": 2,
        }

        local_trades = []
        report = self.client.reconcile(local_trades)

        self.assertFalse(report.can_trade)
        self.assertEqual(report.status, "attention_required")
        self.assertIn("Unresolved quarantined events present", report.discrepancy_reason)

    @patch.object(ReconciliationClient, "fetch_wows_state")
    def test_paused_or_malformed_response_cannot_allow_entries(self, fetch):
        fetch.return_value = {"status": "paused", "positions": [], "unresolvedQuarantineCount": 0}
        report = self.client.reconcile([])
        self.assertTrue(report.in_sync)
        self.assertFalse(report.can_trade)
        fetch.return_value = {"positions": [], "unresolvedQuarantineCount": 0}
        self.assertFalse(self.client.reconcile([]).can_trade)
        fetch.return_value = {"status": "running", "positions": [{"symbol": "SOLUSDT", "quantity": "NaN"}],
                              "unresolvedQuarantineCount": 0}
        self.assertFalse(self.client.reconcile([]).can_trade)


class TestEntryReconciliation(unittest.TestCase):
    def setUp(self):
        self.now = 0.0
        self.gate = EntryReconciliation(clock=lambda: self.now, jitter=lambda low, high: high)
        self.running = ReconciliationReport(True, True, "running", 100, 100, 0, 100, 0, [])

    def test_healthy_decision_expires_and_failed_local_read_blocks(self):
        check = MagicMock(return_value=self.running)
        self.assertTrue(self.gate.refresh(check).can_trade)
        self.now = 899
        self.assertTrue(self.gate.refresh(check).can_trade)
        check.assert_called_once()
        self.now = 900
        check.side_effect = RuntimeError("unavailable local trades")
        self.assertFalse(self.gate.refresh(check).can_trade)

    def test_backoff_caps_and_resets_after_success(self):
        blocked = MagicMock(return_value=blocked_report("paused", "entries paused"))
        for index, (start, end) in enumerate([(0, 60), (60, 240), (240, 540), (540, 1440), (1440, 2340)], 1):
            self.now = start
            self.assertFalse(self.gate.refresh(blocked).can_trade)
            self.now = end - 1
            self.assertFalse(self.gate.refresh(blocked).can_trade)
            self.assertEqual(blocked.call_count, index)
        self.now = 2340
        self.assertTrue(self.gate.refresh(lambda: self.running).can_trade)
        self.now = 3240
        self.assertFalse(self.gate.refresh(blocked).can_trade)
        self.now = 3300
        self.assertTrue(self.gate.refresh(lambda: self.running).can_trade)

    def test_fill_invalidates_a_healthy_decision_immediately(self):
        self.assertTrue(self.gate.refresh(lambda: self.running).can_trade)
        self.gate.invalidate()
        self.assertFalse(self.gate.refresh(lambda: blocked_report("attention_required", "pending fill")).can_trade)

    def test_concurrent_entry_checks_share_a_refresh(self):
        started = Event()
        release = Event()

        def verify():
            started.set()
            self.assertTrue(release.wait(2))
            return self.running

        check = MagicMock(side_effect=verify)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.gate.refresh, check)
            self.assertTrue(started.wait(2))
            second = pool.submit(self.gate.refresh, check)
            release.set()
            self.assertTrue(first.result(timeout=2).can_trade)
            self.assertTrue(second.result(timeout=2).can_trade)
        check.assert_called_once()


if __name__ == "__main__":
    unittest.main()
