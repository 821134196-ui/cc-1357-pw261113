"""Late queries and snapshot transparency across archival and restart."""

import tempfile
import unittest
from pathlib import Path

from pfdb import Database, ArchiveConfig, ArchiveHooks, archive
from pfdb.scenarios import build_race_fixture, race_config, race_hooks


class TestLateQueriesAndSnapshots(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pfdb-late-")
        self.root = Path(self.tmp) / "db"
        self.db = build_race_fixture(self.root)

    def test_snapshot_before_archive_stays_complete_after(self):
        snap_before = self.db.snapshot()
        before_ids = sorted(r["id"] for r in snap_before.scan("events"))
        self.assertEqual(len(before_ids), 16)

        archive(self.db, race_config(), hooks=race_hooks(self.db))

        # The old snapshot object still reads the original hot segments via its
        # pinned catalog image - migration destination never leaks into it.
        old_ids = sorted(r["id"] for r in snap_before.scan("events"))
        self.assertEqual(old_ids, before_ids)
        for pid, expected in {
            "2026-01": [1, 2, 3, 4, 5, 6],
            "2026-02": [101, 102, 103, 104],
            "2026-03": [201, 202, 203, 204],
            "2026-04": [301, 302],
        }.items():
            self.assertEqual(
                sorted(r["id"] for r in snap_before.scan("events", partition=pid)),
                expected,
            )
        # Point lookups through the old snapshot work for moved rows.
        self.assertIsNotNone(snap_before.get("events", 4))   # moved to archive
        self.assertIsNotNone(snap_before.get("events", 3))   # gained ref + promoted

    def test_snapshot_during_archive_sees_coherent_whole(self):
        mid_snaps = []

        def hook(db_, task, pid, stats):
            # Capture a snapshot at the committed version right after this
            # partition's archive batch (before reconcile / later partitions).
            mid_snaps.append((pid, db_.snapshot()))

        cfg = race_config(task_id="mid-snap")
        archive(self.db, cfg, hooks=ArchiveHooks(after_archived=hook))

        self.assertEqual([p for p, _ in mid_snaps], ["2026-01", "2026-02", "2026-03"])
        for pid, snap in mid_snaps:
            # Every intermediate snapshot sees the full logical table: each
            # partition is independently swapped atomically, never half moved.
            self.assertEqual(snap.count("events"), 16, f"mid snapshot after {pid}")
            total_partition_rows = sum(
                len(snap.scan("events", partition=p))
                for p in ("2026-01", "2026-02", "2026-03", "2026-04")
            )
            self.assertEqual(total_partition_rows, 16)

    def test_late_query_after_reopen_routes_everywhere(self):
        archive(self.db, race_config(task_id="late-reopen"), hooks=race_hooks(self.db))
        # A "late" client opens the database only after archival finished.
        late_db = Database.open(self.root)
        late_snap = late_db.snapshot()
        self.assertEqual(late_snap.count("events"), 16)
        # Rows live in three different physical roles now; all are reachable.
        loc = late_snap.locate_map("events")
        roles = {loc[k]["role"] for k in loc}
        self.assertIn("retained", roles)
        self.assertIn("archive", roles)
        self.assertIn("hot", roles)  # April window untouched
        # Late FK join works.
        self.assertEqual(len(late_snap.join("comments", "event_id", "events")), 5)

    def test_snapshot_isolation_for_child_table(self):
        child_snap = self.db.snapshot()
        self.assertEqual(child_snap.count("comments"), 5)
        self.db.insert("comments", {"id": 9999, "event_id": 1, "body": "new"})
        self.assertEqual(child_snap.count("comments"), 5)  # pinned version
        self.assertEqual(self.db.snapshot().count("comments"), 6)

    def test_archive_is_transparent_to_explicit_point_lookup_api(self):
        archive(self.db, race_config(task_id="point-lookup"), hooks=race_hooks(self.db))
        snap = self.db.snapshot()
        for eid in (1, 4, 101, 104, 201, 204, 301):
            row = snap.get("events", eid)
            self.assertIsNotNone(row, f"event {eid} vanished")
            self.assertEqual(row["id"], eid)


if __name__ == "__main__":
    unittest.main(verbosity=2)
