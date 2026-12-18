import os
import unittest
from datetime import date, datetime

try:
    from etl.gold_job import OCEAN_LABEL, daily_cell_activity, enrich
    from etl.firms_common import cell_index
except ModuleNotFoundError as exc:
    if exc.name != "etl":
        raise
    from gold_job import OCEAN_LABEL, daily_cell_activity, enrich
    from firms_common import cell_index


DETECTION_SCHEMA = (
    "event_id string, source_product string, satellite string, confidence string, daynight string, "
    "type int, latitude double, longitude double, frp double, acq_datetime_utc timestamp, "
    "acq_date date, acq_month string"
)
REFERENCE_SCHEMA = (
    "cell_id long, country_iso3 string, country_name string, continent string, "
    "admin1_name string, biome_name string, ecoregion_name string"
)


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Run explicitly in the Spark image")
class GoldRulesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]").appName("FIRMS gold rules test")
            .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def detection(self, event_id, lat=56.0, lon=-120.0, frp=10.0, type_=0, product="VIIRS_NOAA21_SP",
                  confidence="n", daynight="D"):
        acquired = datetime(2023, 6, 1, 20, 30)
        return (event_id, product, "N21", confidence, daynight, type_, lat, lon, frp, acquired,
                date(2023, 6, 1), "2023-06")

    def run_enrich(self, rows):
        detections = self.spark.createDataFrame(rows, DETECTION_SCHEMA)
        reference = self.spark.createDataFrame([
            (cell_index(56.0, -120.0), "CAN", "Canada", "North America", "British Columbia", "Boreal", "Eco A"),
            (cell_index(10.0, 10.0), "NGA", "Nigeria", "Africa", "Bauchi", "Savanna", "Eco B"),
        ], REFERENCE_SCHEMA)
        return detections, {row.event_id: row for row in enrich(detections, reference).collect()}

    def test_frp_classes_confidence_and_time_columns(self):
        rows = [self.detection(f"frp-{value}", frp=value) for value in (4.99, 5.0, 49.9, 50.0, 499.0, 500.0)]
        rows.append(self.detection("frp-null", frp=None, confidence="l"))
        _, result = self.run_enrich(rows)
        self.assertEqual(
            {key: row.frp_class for key, row in result.items()},
            {"frp-4.99": "bajo", "frp-5.0": "moderado", "frp-49.9": "moderado", "frp-50.0": "alto",
             "frp-499.0": "alto", "frp-500.0": "extremo", "frp-null": "sin_dato"},
        )
        self.assertTrue(result["frp-50.0"].is_high_confidence)
        self.assertFalse(result["frp-null"].is_high_confidence)
        self.assertEqual(result["frp-50.0"].acq_week, date(2023, 5, 29))
        # 20:30 UTC at -120 degrees is 12:30 local solar time.
        self.assertEqual(result["frp-50.0"].local_solar_hour, 12.5)

    def test_vegetation_rule_by_type_and_static_cells(self):
        rows = [
            self.detection("sp-veg", type_=0),
            self.detection("sp-static", lat=10.0, lon=10.0, type_=2),
            self.detection("sp-static-2", lat=10.0, lon=10.0, type_=2),
            self.detection("nrt-static-cell", lat=10.0, lon=10.0, type_=None, product="VIIRS_NOAA21_NRT"),
            self.detection("nrt-new-cell", lat=-20.0, lon=30.0, type_=None, product="VIIRS_NOAA21_NRT"),
        ]
        _, result = self.run_enrich(rows)
        self.assertTrue(result["sp-veg"].is_vegetation_fire)
        self.assertFalse(result["sp-static"].is_vegetation_fire)
        self.assertFalse(result["nrt-static-cell"].is_vegetation_fire)
        self.assertTrue(result["nrt-new-cell"].is_vegetation_fire)

    def test_ocean_rows_are_kept_and_cell_aggregate_matches(self):
        rows = [self.detection("land"), self.detection("land-2", daynight="N"),
                self.detection("ocean", lat=0.0, lon=-140.0)]
        detections, result = self.run_enrich(rows)
        self.assertEqual(len(result), detections.count())
        self.assertIsNone(result["ocean"].country_iso3)
        self.assertEqual(result["ocean"].region_label, OCEAN_LABEL)
        self.assertEqual(result["land"].admin1_name, "British Columbia")
        reference = self.spark.createDataFrame(
            [(cell_index(56.0, -120.0), "CAN", "Canada", "North America", "British Columbia", "Boreal", "Eco A")],
            REFERENCE_SCHEMA)
        enriched = enrich(detections, reference)
        cells = daily_cell_activity(enriched).collect()
        self.assertEqual(sum(row.detections for row in cells), enriched.filter("is_vegetation_fire").count())
        land = next(row for row in cells if row.country_iso3 == "CAN")
        self.assertEqual((land.day_detections, land.night_detections), (1, 1))
        self.assertEqual((land.cell_lat, land.cell_lon), (56.05, -119.95))


if __name__ == "__main__":
    unittest.main()
