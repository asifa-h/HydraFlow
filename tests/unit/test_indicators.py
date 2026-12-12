from datetime import datetime, timedelta, timezone
import unittest
from backend.indicators import assess


class IndicatorsTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2020,1,1,tzinfo=timezone.utc)
        self.row = dict(source="test",site="fixture",kind="river_water_level",event_time=self.now,
                        value=2.0,unit="m",datum="synthetic-test-datum",observed_datum="synthetic-test-datum",
                        source_reference="synthetic-fixture",max_age_seconds=600,watch=1.0,elevated=2.0,high=3.0)

    def test_equality_at_boundary(self):
        self.assertEqual(assess(self.row,self.now)["status"],"ELEVATED")

    def test_unknown_when_reference_datum_or_freshness_is_missing(self):
        for change in ({"source_reference":None},{"value":None},{"datum":None},{"observed_datum":"other"},
                       {"event_time":self.now-timedelta(hours=2)},{"event_time":self.now+timedelta(hours=1)}):
            with self.subTest(change=change):
                self.assertEqual(assess({**self.row,**change},self.now)["status"],"UNKNOWN")
