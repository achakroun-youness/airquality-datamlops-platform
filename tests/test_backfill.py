import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from src.etl import alertes
from src.etl.backfill_window import resolve_window


class BackfillTest(unittest.TestCase):
    now = datetime(2026, 12, 31, 10, 43, tzinfo=timezone.utc)

    def test_rolling_excludes_unfinished_hour(self):
        self.assertEqual(resolve_window(1, now=self.now),
                         (datetime(2026, 12, 30, 10), datetime(2026, 12, 31, 9)))

    def test_inclusive_month_boundary(self):
        self.assertEqual(resolve_window(7, "2026-11-30", "2026-12-01", self.now),
                         (datetime(2026, 11, 30), datetime(2026, 12, 1, 23)))

    def test_invalid_dates(self):
        for start, end in [("2026-11-01", None), ("2026-11-02", "2026-11-01"),
                           ("2026-11-01", "2026-12-01"), ("2026-12-31", "2026-12-31"),
                           ("bad", "2026-11-01")]:
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                resolve_window(7, start, end, self.now)

    @patch.dict("os.environ", ALERT_WEBHOOK_URL="https://example.invalid/test")
    @patch.object(alertes, "_send_email")
    @patch.object(alertes, "_save_alert_pg")
    @patch.object(alertes.requests, "post")
    def test_failure_reaches_slack(self, post, save, email):
        task = SimpleNamespace(dag_id="eayy_backfill_historique", task_id="bronze_backfill_nord")
        alertes.alerte_echec_airflow({"task_instance": task, "run_id": "manual_test"})
        post.assert_called_once()
        message = post.call_args.kwargs["json"]["text"]
        for token in (task.dag_id, task.task_id, "manual_test"):
            self.assertIn(token, message)
        save.assert_called_once()
        email.assert_called_once()
