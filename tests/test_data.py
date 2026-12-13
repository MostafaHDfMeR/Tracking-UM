"""Parser, null, bbox and unit checks on the real workbook."""
import unittest
import pandas as pd
from config import settings as s
from ingestion.mendeley import find_workbook, read_context, read_traffic
from spark_jobs.common.cleaning import distance_km, travel_time_min

class Units(unittest.TestCase):
    def test_travel_time(self):
        self.assertAlmostEqual(travel_time_min(10283), 10.283)
        self.assertAlmostEqual(travel_time_min(12.583), 12.583)

    def test_distance(self):
        self.assertAlmostEqual(distance_km(9954), 9.954)
        self.assertAlmostEqual(distance_km(6.53), 6.53)

class Workbook(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.path = find_workbook(s.MENDELEY_DIR)
        cls.df = read_traffic(cls.path)
        cls.points = pd.concat([
            cls.df[[f"{p}_point", f"{p}_lat", f"{p}_lon"]].set_axis(["point", "lat", "lon"], axis=1)
            for p in ("origin", "dest")]).drop_duplicates()

    def test_shape_and_grain(self):
        self.assertEqual(self.df.shape, (73920, 13))
        self.assertFalse(self.df.duplicated(["origin_point", "dest_point", "day_index", "hour"]).any())

    def test_no_nulls(self):
        self.assertEqual(int(self.df.isna().sum().sum()), 0)

    def test_dimensions(self):
        self.assertEqual(self.df.commune.nunique(), 22)
        self.assertEqual(len(self.df[["origin_point", "dest_point"]].drop_duplicates()), 440)
        self.assertEqual((self.df.day_index.nunique(), self.df.hour.nunique()), (7, 24))

    def test_bbox(self):
        lon_min, lat_min, lon_max, lat_max = s.BBOX
        inside = self.points.lat.between(lat_min, lat_max) & self.points.lon.between(lon_min, lon_max)
        self.assertEqual((len(self.points), int(inside.sum())), (110, 110))
        self.assertEqual(int((self.points.lon > -7.45).sum()), 3)  # why -7.45 is wrong

    def test_unit_rules_give_plausible_speeds(self):
        kmh = self.df.distance_raw.map(distance_km) / self.df.travel_time_raw.map(travel_time_min) * 60
        self.assertTrue(kmh.between(5, 120).all())
        self.assertTrue(15 < kmh.median() < 40)

    def test_context_tables(self):
        tables = read_context(self.path)
        self.assertEqual(len(tables), 4)
        for table in tables.values():
            self.assertEqual(set(table.commune.str.strip()), set(self.df.commune))
            self.assertFalse(any(set(c) & set(" ()") for c in table.columns))

if __name__ == "__main__":
    unittest.main()
