import os
import unittest
from datetime import date, timedelta
from pathlib import Path

QUERIES = next(
    path for path in (Path(__file__).resolve().parents[1] / "etl" / "queries", Path("/opt/firms/queries"))
    if path.exists()
)
CELL_SCHEMA = (
    "acq_date date, acq_month string, cell_id long, satellite string, region_label string, "
    "country_iso3 string, country_name string, continent string, admin1_name string, biome_name string, "
    "ecoregion_name string, detections long, day_detections long, night_detections long, "
    "high_confidence_detections long, frp_sum_mw double, frp_max_mw double, frp_mean_mw double, "
    "cell_lat double, cell_lon double"
)
COUNTRY_SCHEMA = (
    "acq_date date, acq_month string, country_iso3 string, country_name string, continent string, "
    "region_label string, satellite string, detections long, frp_sum_mw double, active_cells long, "
    "high_intensity_detections long"
)


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Run explicitly in the Spark image")
class AnalyticalQueriesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]").appName("FIRMS queries test")
            .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def query(self, name):
        return self.spark.sql((QUERIES / f"{name}.sql").read_text("utf-8")).collect()

    def cells(self, rows):
        full = [
            (day, day.strftime("%Y-%m"), cell, "N21", "Canada", country, "Canada", "North America", province,
             "Boreal", "Eco", 1, 1, 0, 1, frp, frp, frp, 50.0, -120.0)
            for day, cell, country, province, frp in rows
        ]
        self.spark.createDataFrame(full, CELL_SCHEMA).createOrReplaceTempView("daily_cell_activity")

    def countries(self, rows):
        full = [(day, day.strftime("%Y-%m"), iso, iso, "X", iso, "N21", 1, frp, 1, 0) for iso, day, frp in rows]
        self.spark.createDataFrame(full, COUNTRY_SCHEMA).createOrReplaceTempView("daily_country_activity")

    def test_q3_splits_interrupted_streaks(self):
        start = date(2023, 6, 1)
        self.cells([(start + timedelta(days=offset), 7, "CAN", "Alberta", 1.0) for offset in (0, 1, 2, 4, 5)])
        streaks = sorted(row.streak_days for row in self.query("q3_persistencia") if row.cell_id == 7)
        self.assertEqual(streaks, [2, 3])

    def test_q2_has_one_peak_week_per_province(self):
        rows = []
        for province, peak in (("Alberta", date(2023, 5, 9)), ("Quebec", date(2023, 6, 8))):
            for offset in range(0, 120, 3):
                day = date(2023, 3, 1) + timedelta(days=offset)
                rows.append((day, 1, "CAN", province, 500.0 if day == peak else 1.0))
        self.cells(rows)
        result = self.query("q2_canada_2023")
        peaks = {row.admin1_name: row.week_start for row in result if row.is_peak_week}
        self.assertEqual(peaks, {"Alberta": date(2023, 5, 8), "Quebec": date(2023, 6, 5)})
        self.assertEqual(len({row.week_start for row in result}), 20)  # 27 feb a 10 jul

    def test_q5_requires_seven_days_of_history(self):
        start = date(2023, 6, 1)
        short = [("AAA", start + timedelta(days=i), 10.0 + i % 2) for i in range(5)] + [("AAA", start + timedelta(days=5), 900.0)]
        long = [("BBB", start + timedelta(days=i), 10.0 + i % 2) for i in range(10)] + [("BBB", start + timedelta(days=10), 900.0)]
        self.countries(short + long)
        anomalies = {(row.country_iso3, row.acq_date) for row in self.query("q5_anomalias")}
        self.assertEqual(anomalies, {("BBB", start + timedelta(days=10))})

    def test_q1_limits_ten_countries_per_month(self):
        self.countries([(f"C{index:02d}", date(2023, 6, 1), float(index)) for index in range(12)])
        result = self.query("q1_ranking_paises")
        self.assertEqual(len(result), 10)
        self.assertEqual(result[0].country_iso3, "C11")


if __name__ == "__main__":
    unittest.main()
