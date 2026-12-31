"""Backfill must never erase a previous successful replay on retry."""
from datetime import datetime
import unittest
from unittest.mock import MagicMock, patch

# Kafka is not needed for an isolated Silver replay.
with patch.dict("sys.modules", {"kafka": MagicMock()}):
    from src.etl import backfill_maroc as bf


class SilverRetryTest(unittest.TestCase):
    @patch.object(bf, "_ensure_tables")
    @patch.object(bf, "_engine")
    @patch.object(bf, "_existing_hour_buckets")
    def test_skip_existing_and_outside_hours(self, existing, engine, ensure):
        start = datetime(2026, 12, 20)
        existing.return_value = {"site": {start}}
        row = dict(sensor_id="site", latitude=30, longitude=-9, pm2_5=10, pm10=20,
                   no2=15, o3=30, humidity=60, temperature=20, status="backfill")
        conn = engine.return_value.connect.return_value.__enter__.return_value
        conn.execute.return_value.mappings.return_value.all.return_value = [
            dict(row, raw_timestamp=t) for t in (
                "2026-12-20T00:00:00Z", "2026-12-20T01:00:00Z", "2026-12-21T00:00:00Z"
            )
        ]
        result = bf.run_silver_backfill("bf_retry", window=(start, start.replace(hour=23)))
        self.assertEqual((result["duplicates"], result["silver_inserted"], result["rejected"]), (1, 1, 1))
        engine.return_value.begin.assert_called_once()
        writer = engine.return_value.begin.return_value.__enter__.return_value
        writer.execute.assert_called_once()
        sql, rows = writer.execute.call_args.args
        self.assertIn("INSERT INTO air_quality_measurements", str(sql))
        self.assertEqual([r["timestamp"] for r in rows], [start.replace(hour=1)])
