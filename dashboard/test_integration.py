
import unittest

from data_loader import (
    load_kpis,
    load_cube,
    load_vigilance,
    load_road,
    load_zones,
    validate_manifest,
    ML_RUN,
    ROAD_RUN,
)


class TestR4Integration(unittest.TestCase):

    def test_01_kpi_daily(self):
        df = load_kpis("day")
        self.assertEqual(len(df), 27390)
        self.assertEqual(df["zone_id"].nunique(), 15)

    def test_02_kpi_monthly(self):
        df = load_kpis("month")
        self.assertEqual(len(df), 900)

    def test_03_cube(self):
        df = load_cube(0)
        self.assertEqual(len(df), 933)
        self.assertTrue((df["grouping_id"] == 0).all())

    def test_04_vigilance(self):
        df = load_vigilance()
        self.assertEqual(len(df), 131400)
        self.assertEqual(df["zone_id"].nunique(), 15)

    def test_05_ml_probability(self):
        df = load_vigilance()
        self.assertTrue(
            df["positive_probability"].between(0, 1).all()
        )

    def test_06_ml_decision(self):
        df = load_vigilance()
        expected = (
            df["positive_probability"]
            >= df["decision_threshold"]
        ).astype(int)

        self.assertTrue(
            (df["predicted_class"] == expected).all()
        )

    def test_07_road_zone(self):
        df = load_road("zone", "day")
        self.assertEqual(len(df), 5475)

    def test_08_road_period(self):
        df = load_road("period", "day")
        self.assertEqual(len(df), 365)

    def test_09_road_consistency(self):
        df = load_road("zone", "day")
        self.assertTrue(
            (df["exposed_segments"]
             <= df["road_segments_in_buffer"]).all()
        )

    def test_10_geographic_reference(self):
        df = load_zones()
        self.assertEqual(len(df), 15)
        self.assertTrue(df["zone_id"].is_unique)

    def test_11_ml_manifest(self):
        df = validate_manifest(
            "vigilance_manifest", ML_RUN
        )
        self.assertEqual(
            int(df.iloc[0]["row_count"]), 131400
        )

    def test_12_road_manifest(self):
        df = validate_manifest(
            "road_manifest", ROAD_RUN
        )
        self.assertEqual(
            int(df.iloc[0]["zone_rows"]), 5655
        )
        self.assertEqual(
            int(df.iloc[0]["period_rows"]), 377
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
