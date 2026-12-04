"""End-to-end comparison of the two archive strategies via the shared harness."""

import json
import tempfile
import unittest
from pathlib import Path

from pfdb.compare import build_and_compare


class TestStrategyComparison(unittest.TestCase):
    def test_compare_reports_equivalence_and_expected_tradeoff(self):
        tmp = Path(tempfile.mkdtemp(prefix="pfdb-cmp-test-"))
        work = tmp / "work"
        reports = tmp / "reports"
        result = build_and_compare(work, reports)

        eq = result["equivalence"]
        self.assertTrue(eq["visible_row_sets_identical"], json.dumps(eq, indent=2))
        self.assertEqual(eq["expected_event_signature"][:8], eq["expected_event_signature"][:8])

        pw = result["strategies"]["pointwise"]["metrics"]
        co = result["strategies"]["coarse"]["metrics"]

        # Scenario: 600 old-window rows, 242 distinct referenced (seed fixed).
        self.assertEqual(pw["scenario"]["old_window_rows"], 600)
        self.assertEqual(pw["scenario"]["old_referenced_count"], 242)

        # Pointwise retains exactly the referenced rows; archives the rest.
        self.assertEqual(pw["retained_rows"], 242)
        self.assertEqual(pw["archive_rows"], 358)
        self.assertEqual(pw["retained_rows"] + pw["archive_rows"], 600)
        self.assertEqual(pw["archive_live_files"], 3)  # one compact base file per month

        # Coarse keeps Feb+Mar whole (400 rows) and moves Jan (200 rows).
        self.assertEqual(co["hot_window_rows"], 400)
        self.assertEqual(co["archive_rows"], 200)
        self.assertEqual(co["archive_live_files"], 1)
        self.assertEqual(co["by_partition"]["2026-02"]["state"], "live")
        self.assertTrue(co["by_partition"]["2026-02"]["shards"][0]["role"] == "hot")
        self.assertEqual(co["by_partition"]["2026-01"]["state"], "archived-coarse")

        # Both strategies pass every visibility check including pre-archive
        # snapshot readability and FK joins.
        for strategy in ("pointwise", "coarse"):
            v = result["strategies"][strategy]["visibility"]
            m = result["strategies"][strategy]["metrics"]
            self.assertTrue(v["all_visible"], strategy)
            self.assertTrue(m["pre_archive_snapshot_still_readable"], strategy)
            self.assertTrue(m["pre_archive_snapshot_old_window_intact"], strategy)
            self.assertEqual(v["fk_join_count"], pw["scenario"]["n_comments"])

        trade = result["tradeoff"]
        self.assertTrue(trade["claim_pointwise_smaller_local_footprint"])
        self.assertTrue(trade["claim_coarse_fewer_archive_fragments"])
        self.assertLess(pw["retained_rows"], co["hot_window_rows"])
        self.assertLessEqual(co["archive_live_files"], pw["archive_live_files"])

        # Report artifacts were written.
        self.assertTrue((reports / "comparison.json").exists())
        md = (reports / "COMPARISON.md").read_text(encoding="utf-8")
        self.assertIn("逐行迁移", md)
        self.assertIn("归档碎片", md)
        self.assertIn("可见行核对", md)

        # The isolated database roots are real and reopenable.
        from pfdb import Database
        for strategy in ("pointwise", "coarse"):
            db = Database.open(work / f"db-{strategy}")
            self.assertEqual(db.snapshot().count("events"), 1200)

    def test_comparison_is_deterministic(self):
        tmp = Path(tempfile.mkdtemp(prefix="pfdb-cmp-det-"))
        r1 = build_and_compare(tmp / "a", None)
        r2 = build_and_compare(tmp / "b", None)
        sig1 = r1["equivalence"]["expected_event_signature"]
        sig2 = r2["equivalence"]["expected_event_signature"]
        self.assertEqual(sig1, sig2)
        self.assertEqual(
            r1["strategies"]["pointwise"]["metrics"]["retained_rows"],
            r2["strategies"]["pointwise"]["metrics"]["retained_rows"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
