import os
import unittest
from datetime import datetime

from pyspark.sql import SparkSession

try:
    from etl.spark_job import INPUT_SCHEMA, normalize
except ModuleNotFoundError as exc:
    if exc.name != "etl":
        raise
    from spark_job import INPUT_SCHEMA, normalize


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Run explicitly in the Spark image")
class SparkNormalizationTest(unittest.TestCase):
    def test_invalid_rows_duplicates_and_optional_values(self):
        spark = (
            SparkSession.builder.master("local[2]").appName("FIRMS normalization test")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        try:
            base = {
                "_id": "valid",
                "acq_datetime_utc": "2023-07-01T04:12:00Z",
                "latitude": " 19.42 ",
                "longitude": "-99.13",
                "frp": "NaN",
                "scan": "0.52",
                "daynight": " n ",
            }
            events = spark.createDataFrame([
                base, base,
                {**base, "_id": "bad-location", "latitude": "91"},
                {**base, "_id": "bad-time", "acq_datetime_utc": "2023-02-30T04:12:00Z"},
            ], INPUT_SCHEMA)
            valid, rejected = normalize(events)
            rows = valid.collect()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].event_id, "valid")
            self.assertEqual(rows[0].latitude, 19.42)
            self.assertEqual(rows[0].scan, 0.52)
            self.assertEqual(rows[0].daynight, "N")
            self.assertEqual(rows[0].acq_datetime_utc, datetime(2023, 7, 1, 4, 12))
            self.assertEqual(rows[0].acq_month, "2023-07")
            self.assertIsNone(rows[0].frp)
            self.assertEqual(
                {row["_id"]: row.errores for row in rejected.collect()},
                {"bad-location": ["latitud_invalida"], "bad-time": ["fecha_adquisicion_invalida"]},
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
