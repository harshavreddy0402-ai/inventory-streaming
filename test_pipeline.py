import sqlite3, tempfile, unittest
from pathlib import Path
from pipeline import process, ROOT

class TestStream(unittest.TestCase):
    def test_replay_and_late_event(self):
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/"db"
            lines=(ROOT/"events.jsonl").read_text().splitlines()
            self.assertEqual(process(db,lines),{"accepted":5,"duplicate":1,"rejected":2})
            self.assertEqual(process(db,lines),{"accepted":0,"duplicate":6,"rejected":2})
            with sqlite3.connect(db) as c:
                self.assertEqual(c.execute("SELECT sku,units_on_hand,status FROM current_inventory ORDER BY sku").fetchall(),[("A10",30,"OK"),("B20",-2,"CHECK")])
                self.assertEqual(c.execute("SELECT count(*) FROM rejects").fetchone()[0],2)
                self.assertEqual(c.execute("SELECT net_units FROM inventory_hourly WHERE hour_utc LIKE '%T10:%'").fetchone()[0],-8)
