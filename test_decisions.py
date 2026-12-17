"""Boundary cases for Stockout history."""
import unittest
import portal


class DecisionTests(unittest.TestCase):
    def test_empty_snapshot(self):
        self.assertEqual(list(portal.decision_rows([])), [])

    def test_boundary_and_render(self):
        rows = [dict(sku="A", location="TX", event_time=t, event_id=t, delta=d) for t,d in [(3,7),(1,-3),(2,-2)]]
        result = list(portal.decision_rows(rows))
        self.assertEqual(result[0]["peak_shortage"], 5)
        self.assertEqual(result[0]["episodes"], 1)
        self.assertEqual(result[0]["closing_units"], 2)
        app = portal.project("Test", "", "#000", "fixture", {
            "events": portal.page("Source", "", rows=rows)})
        portal.add_analysis(app)
        self.assertIn("Stockout history", portal.render(app, {"page":"analysis"}))


if __name__ == "__main__":
    unittest.main()
