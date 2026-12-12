import unittest
from datetime import datetime,timedelta,timezone
from backend.replay import virtual_time

class ReplayClockTest(unittest.TestCase):
    def test_virtual_event_time_freezes_while_paused(self):
        wall=datetime(2026,1,1,tzinfo=timezone.utc)
        event=datetime(2015,12,1,tzinfo=timezone.utc)
        session=dict(anchor_wall=wall,anchor_event=event,speed=120,status="running")
        self.assertEqual(virtual_time(session,wall+timedelta(seconds=5)),event+timedelta(minutes=10))
        session["status"]="paused"
        self.assertEqual(virtual_time(session,wall+timedelta(days=1)),event)
