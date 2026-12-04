import tempfile
import unittest
from pathlib import Path

from etl_pipeline import (
    classify_comfort,
    extract_weather_data,
    load_to_sqlite,
    summarize_warehouse,
    transform_records,
)


class TestCloudETLPipeline(unittest.TestCase):
    def test_classify_comfort_bands(self) -> None:
        self.assertEqual(classify_comfort(5.0), "Cold")
        self.assertEqual(classify_comfort(18.5), "Mild")
        self.assertEqual(classify_comfort(25.0), "Warm")
        self.assertEqual(classify_comfort(33.0), "Hot")

    def test_transform_filters_invalid_rows(self) -> None:
        raw = [
            {"city": "Bogota", "country": "co", "temperature_c": 16.0, "windspeed_kmh": 10.0, "humidity_pct": 70},
            {"city": "", "country": "US", "temperature_c": 20.0, "windspeed_kmh": 5.0, "humidity_pct": 50},
            {"city": "Mars", "country": "XX", "temperature_c": 200.0, "windspeed_kmh": 5.0, "humidity_pct": 0},
        ]
        result = transform_records(raw)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].country, "CO")
        self.assertEqual(result[0].temperature_f, 60.8)
        self.assertEqual(result[0].comfort_level, "Mild")

    def test_end_to_end_offline_sqlite_pipeline(self) -> None:
        raw = extract_weather_data(offline=True)
        records = transform_records(raw)
        self.assertEqual(len(records), 5)

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test_warehouse.db"
            inserted = load_to_sqlite(records, db_path)
            self.assertEqual(inserted, 5)

            summary = summarize_warehouse(db_path)
            self.assertEqual(len(summary), 5)
            self.assertEqual(summary[0]["city"], "Tokyo")


if __name__ == "__main__":
    unittest.main()
