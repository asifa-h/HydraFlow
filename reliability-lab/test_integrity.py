import unittest

from workload import events, ledger, reconcile


class TestIntegrity(unittest.TestCase):
    def test_reproducible_plan(self):
        c = dict(project="hydraflow-lab012345abcd", count=200, seed=33, sensors=4, late=10, duplicates=20,
                 invalid=20, rate=250, skew=100, bytes=1280)
        a, b = list(events(c)), list(events(c))
        self.assertEqual([r[:4] for r in a], [r[:4] for r in b])
        self.assertTrue(all(r[3] == 0 and len(r[4]) == c["bytes"] for r in a))
        self.assertEqual({r[1] for r in a}, {"valid","bad_unit","late","version","malformed"})
        self.assertLess(len({r[0] for r in a}), c["count"])

    def test_missing_plus_duplicate(self):
        db = ledger(":memory:")
        db.executescript("""
            INSERT INTO ack VALUES (0,'a','valid',0,1,'',0,1),(1,'b','valid',0,1,'',1,1);
            INSERT INTO output VALUES ('a','ok',0,0,2,NULL),('a','ok',0,0,2,NULL);
        """)
        report = {"start": 1, "finish": 3}
        with self.assertRaises(RuntimeError):
            reconcile(db, report)
        self.assertEqual(report["missing_examples"], ["b"])
        self.assertEqual(report["duplicate_outputs"], 1)

    def test_wrong_route_or_coordinate(self):
        db = ledger(":memory:")
        db.executescript("""
            INSERT INTO ack VALUES (0,'x','malformed',1,1,'',0,1);
            INSERT INTO output VALUES ('x','ok',2,0,2,NULL);
        """)
        report = {"start": 1, "finish": 3}
        with self.assertRaises(RuntimeError):
            reconcile(db, report)
        self.assertEqual([report[k] for k in ("unexpected","missing","coordinate_errors")], [1,1,1])


if __name__ == "__main__":
    unittest.main()
