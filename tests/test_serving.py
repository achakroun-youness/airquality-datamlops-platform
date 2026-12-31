"""Exercise the bundled champion with an unavailable remote registry."""
import unittest
from unittest.mock import patch

from src.ml.api import main


class LocalChampionTest(unittest.TestCase):
    @patch.object(main, "_load_from_mlflow", side_effect=ConnectionError)
    def test_offline_registry(self, registry):
        with patch.dict(main.MODELS):
            main.load_production_models()
            health = main.health_check()
            self.assertTrue(health["anomaly_detector_loaded"])
            reading = main.SensorMeasurements(
                sensor_id="AGADIR_PORT_ANZA", timestamp="2026-12-06T21:15:28Z",
                pm2_5=19.7, pm10=44.9, no2=5.7, o3=48.0, temperature=14.1, humidity=95.0,
            )
            prediction = main.predict_anomaly(reading)
            self.assertEqual(prediction.champion_algorithm, health["champion_algorithm"])
            self.assertNotEqual(prediction.champion_algorithm, "rule_based_fallback")
            self.assertIsInstance(prediction.is_anomaly, bool)
