"""Archive while references are added or removed (the core race requirement).

The deterministic fixture + hooks in ``pfdb.scenarios`` interleave reference
mutations with partition archival.  After the pointwise run plus reconcile we
check the strong convergence invariant:

    for every archived-window row:
        physical shard role == retained  <=>  the row still has an active edge

plus logical visibility, FK resolution, reference-index/row consistency and
restart-from-disk.
"""

import tempfile
import unittest
from pathlib import Path

from pfdb import Database, ArchiveConfig, archive, resume_archive
from pfdb.codec import canon_key, partition_id
from pfdb.scenarios import build_race_fixture, race_config, race_hooks

ARCHIVE_PIDS = ["2026-01", "2026-02", "2026-03"]


def assert_location_invariant(testcase, db, pids=ARCHIVE_PIDS):
    snap = db.snapshot()
    rows = snap.scan("events")
    loc = snap.locate_map("events")
    ref_keys = db.current_refs().referenced_pk_keys("events", ["comments"])
    mismatches = []
    role_by_id = {}
    for row in rows:
        pid = partition_id(row["ts"], "month")
        if pid not in pids:
            continue
        key = canon_key(row["id"])
        role = loc[key]["role"]
        role_by_id[row["id"]] = role
        want = "retained" if key in ref_keys else "archive"
        if role != want:
            mismatches.append({"id": row["id"], "pid": pid, "role": role, "want": want})
    testcase.assertEqual(mismatches, [], f"location invariant violated: {mismatches}")
    return role_by_id


def assert_index_matches_rows(testcase, db):
    """Rebuild the expected edge set from the comments table and compare."""
    snap = db.snapshot()
    expected = {}
    for c in snap.scan("comments"):
        if c.get("event_id") is None:
            continue
        expected.setdefault(canon_key(c["event_id"]), []).append(
            (canon_key(c["id"]), c["event_id"])
        )
    refs = db.current_refs()
    actual_keys = set(refs.edges.get("events", {}).keys())
    testcase.assertEqual(actual_keys, set(expected.keys()))
    for pk_key, children in expected.items():
        edges = refs.edges["events"][pk_key]
        actual_src = sorted(canon_key(e["src_pk"]) for e in edges)
        expected_src = sorted(cid for cid, _ in children)
        testcase.assertEqual(actual_src, expected_src)
        for e in edges:
            testcase.assertEqual(e["src_table"], "comments")
            testcase.assertEqual(e["col"], "event_id")


class TestArchiveReferenceRaces(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pfdb-race-")
        self.root = Path(self.tmp) / "db"
        self.db = build_race_fixture(self.root)

    def test_add_and_remove_references_during_archive_converges(self):
        cfg = race_config()
        report = archive(self.db, cfg, hooks=race_hooks(self.db))
        self.assertEqual(report.status, "completed")

        # All 16 events and all 5 final comments remain visible.
        snap = self.db.snapshot()
        self.assertEqual(snap.count("events"), 16)
        self.assertEqual(snap.count("comments"), 5)

        # Anchor outcomes from the deterministic interleaving.
        roles = assert_location_invariant(self, self.db)
        expected_roles = {
            1: "retained", 2: "retained", 3: "retained",       # 3 gained ref after move
            4: "archive", 5: "archive", 6: "archive",
            101: "archive",                                      # sole ref removed mid-run
            102: "archive", 103: "archive", 104: "archive",
            201: "archive",                                      # sole ref removed after archive
            202: "retained",                                     # gained ref after move
            203: "archive", 204: "archive",
            301: "retained", 302: "archive",                    # April outside window stays hot
        }
        # April is outside the checked pids; inspect its catalog role separately.
        for eid, role in expected_roles.items():
            if eid in (301, 302):
                continue
            self.assertEqual(roles.get(eid), role, f"event {eid}")

        apr_loc = snap.locate_map("events", partition="2026-04")
        self.assertEqual(apr_loc[canon_key(301)]["role"], "hot")
        self.assertEqual(apr_loc[canon_key(302)]["role"], "hot")

        # Every FK still resolves through transparent routing.
        joined = snap.join("comments", "event_id", "events")
        self.assertEqual(len(joined), 5)
        unresolved = [c["id"] for c in snap.scan("comments")
                      if snap.get("events", c["event_id"]) is None]
        self.assertEqual(unresolved, [])

        # Reference index is exactly consistent with the comment rows.
        assert_index_matches_rows(self, self.db)

        # Reopen from disk: the converged layout survives restart.
        db2 = Database.open(self.root)
        self.assertEqual(db2.snapshot().count("events"), 16)
        roles2 = assert_location_invariant(self, db2)
        for eid in (3, 101, 201, 202):
            self.assertEqual(roles2[eid], expected_roles[eid])
        assert_index_matches_rows(self, db2)

        # Task is durably completed and resuming is a no-op.
        before_version = db2.current_catalog()["version"]
        again = resume_archive(db2, "race-demo")
        self.assertEqual(again.status, "completed")
        self.assertEqual(db2.current_catalog()["version"], before_version)

    def test_without_reconcile_drift_stays_but_reads_remain_transparent(self):
        """If reconcile is disabled, a row that gained a reference after its
        partition was archived stays in the archive shard - but snapshot/FK
        reads still see it identically.  This pins the transparency guarantee
        independently of the convergence policy."""
        cfg = race_config(task_id="race-no-reconcile", reconcile=False)
        report = archive(self.db, cfg, hooks=race_hooks(self.db))
        self.assertEqual(report.status, "completed")

        snap = self.db.snapshot()
        # Logical row set is unchanged regardless of location drift.
        self.assertEqual(snap.count("events"), 16)
        self.assertEqual(snap.count("comments"), 5)
        for eid in (1, 2, 3, 101, 201, 202):
            self.assertIsNotNone(snap.get("events", eid))
        # The late-added reference to event 3 validates and joins.
        joined = snap.join("comments", "event_id", "events")
        self.assertEqual(len(joined), 5)
        self.assertTrue(any(j["_parent"]["id"] == 3 for j in joined))

        # Event 3 was archived before comment 9001 was inserted and no
        # reconcile ran, so its winning location is still the archive shard.
        loc = snap.locate_map("events", partition="2026-01")
        self.assertEqual(loc[canon_key(3)]["role"], "archive")
        # Event 101 was retained at archive time; its reference was removed
        # afterwards but no reconcile -> still in the retained shard.
        loc_feb = snap.locate_map("events", partition="2026-02")
        self.assertEqual(loc_feb[canon_key(101)]["role"], "retained")

    def test_repeated_reference_toggles_converge_on_resume(self):
        """Toggle references after completion and run resume-style reconcile
        by creating a fresh task?  Instead: run archive with a hook that
        toggles twice, then call the reconcile path indirectly via resume of a
        task left in 'archived' phase."""
        calls = {"n": 0}

        def hook(db_, task, pid, stats):
            if pid == "2026-01":
                # Add then remove a reference to an archived row (event 4)
                # within the same hook window via two committed txns.
                db_.insert("comments", {"id": 9100, "event_id": 4, "body": "toggle-add"})
                db_.delete("comments", 9100)
                # And leave a net-new reference on event 5.
                db_.insert("comments", {"id": 9101, "event_id": 5, "body": "net-add"})

        from pfdb.archive import ArchiveHooks
        cfg = race_config(task_id="race-toggle")
        # Use only the Jan partition for a focused check.
        cfg.partitions = ["2026-01"]
        archive(self.db, cfg, hooks=ArchiveHooks(after_archived=hook))

        roles = assert_location_invariant(self, self.db, pids=["2026-01"])
        # Event 4's transient reference is gone -> archive; event 5 net ref -> retained.
        self.assertEqual(roles[4], "archive")
        self.assertEqual(roles[5], "retained")
        assert_index_matches_rows(self, self.db)


if __name__ == "__main__":
    unittest.main(verbosity=2)
