"""Verify the running API loads and scores with its selected production model."""
import json
import os
import unittest
from urllib.request import Request, urlopen


class ServingPipelineTest(unittest.TestCase):
    def test_production_prediction(self):
        base = os.getenv("AIRQUALITY_API_URL", "http://127.0.0.1:8012").rstrip("/")
        with urlopen(base + "/health", timeout=10) as response:
            health = json.load(response)
        self.assertTrue(health["anomaly_detector_loaded"])
        reading = dict(sensor_id="AGADIR_PORT_ANZA", timestamp="2026-12-06T21:15:28Z",
                       pm2_5=19.7, pm10=44.9, no2=5.7, o3=48.0, temperature=14.1, humidity=95.0)
        request = Request(base + "/predict/anomaly", data=json.dumps(reading).encode(),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=10) as response:
            prediction = json.load(response)
        self.assertEqual(prediction["champion_algorithm"], health["champion_algorithm"])
        self.assertNotEqual(prediction["champion_algorithm"], "rule_based_fallback")
        self.assertEqual(prediction["sensor_id"], reading["sensor_id"])
        self.assertIsInstance(prediction["is_anomaly"], bool)


if __name__ == "__main__":
    unittest.main()
