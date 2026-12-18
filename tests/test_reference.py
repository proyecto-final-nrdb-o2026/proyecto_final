import unittest
from pathlib import Path

from etl.firms_common import LON_CELLS, cell_index

REFERENCE = Path(__file__).resolve().parents[1] / "data" / "reference" / "grid_0p1.parquet"


class CellIndexTest(unittest.TestCase):
    def test_documented_example(self):
        self.assertEqual(cell_index(19.42, -99.13), 1094 * 3600 + 808)

    def test_upper_edges_are_clamped(self):
        self.assertEqual(cell_index(90.0, 180.0), 1799 * LON_CELLS + 3599)
        self.assertEqual(cell_index(-90.0, -180.0), 0)


@unittest.skipUnless(REFERENCE.exists(), "Ejecuta etl/build_reference.py primero")
class ReferenceGridTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pandas as pd

        cls.grid = pd.read_parquet(REFERENCE).set_index("cell_id")

    def lookup(self, lat, lon):
        return self.grid.loc[cell_index(lat, lon)]

    def test_known_places(self):
        mexico_city = self.lookup(19.43, -99.13)
        self.assertEqual(mexico_city.country_iso3, "MEX")
        self.assertIn(mexico_city.admin1_name, {"Distrito Federal", "Ciudad de México"})
        kelowna = self.lookup(49.888, -119.496)
        self.assertEqual((kelowna.country_iso3, kelowna.admin1_name), ("CAN", "British Columbia"))
        self.assertIn("Forest", kelowna.biome_name)

    def test_open_ocean_is_absent_and_ids_unique(self):
        self.assertNotIn(cell_index(0.0, -140.0), self.grid.index)
        self.assertTrue(self.grid.index.is_unique)
        self.assertTrue(set(self.grid["assignment"].unique()) <= {"centroide", "cercania"})


if __name__ == "__main__":
    unittest.main()
