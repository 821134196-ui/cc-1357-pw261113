"""Task restart: interrupted archive tasks resume idempotently from the
durable task state in the catalog, with no duplicated or lost rows."""

import json
import tempfile
import unittest
from pathlib import Path

from pfdb import Database, ArchiveConfig, ArchiveHooks, archive, resume_archive, SimulatedCrash
from pfdb.codec import canon_key, partition_id
from pfdb.scenarios import build_restart_scenario

PIDS = ["2026-01", "2026-02", "2026-03", "2026-04"]


def invariant_summary(db):
    snap = db.snapshot()
    rows = snap.scan("events")
    loc = snap.locate_map("events")
    ref_keys = db.current_refs().referenced_pk_keys("events", ["comments"])
    bad = []
    for r in rows:
        pid = partition_id(r["ts"], "month")
        if pid not in PIDS:
            continue
        k = canon_key(r["id"])
        want = "retained" if k in ref_keys else "archive"
        if loc[k]["role"] != want:
            bad.append((r["id"], loc[k]["role"], want))
    unresolved = [c["id"] for c in snap.scan("comments")
                 if snap.get("events", c["event_id"]) is None]
    return {"events": len(rows), "comments": snap.count("comments"),
            "bad": bad, "unresolved": unresolved}


class TestInProcessRestart(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pfdb-restart-")
        self.root = Path(self.tmp) / "db"
        self.db = build_restart_scenario(self.root)
        self.cfg = ArchiveConfig(
            task_id="restart-inproc",
            ref_table="events",
            strategy="pointwise",
            partitions=PIDS,
            active_ref_tables=["comments"],
            archive_name="restart",
            segment_rows=1000,
        )

    def test_crash_between_partitions_then_resume(self):
        crash_pid = {"done": False}

        def after_archived(db_, task, pid, stats):
            # Crash (simulated process death) right after 2026-02's batch is
            # durable and before its reconcile; Jan is fully reconciled.
            if pid == "2026-02" and not crash_pid["done"]:
                crash_pid["done"] = True
                raise SimulatedCrash("simulated kill after 2026-02 archive")

        hooks = ArchiveHooks(after_archived=after_archived)
        with self.assertRaises(SimulatedCrash):
            archive(self.db, self.cfg, hooks=hooks)

        # Durable state after the crash: Jan reconciled, Feb archived-only,
        # Mar/Apr untouched.
        cat = self.db.current_catalog()
        prog = cat["archive_tasks"]["restart-inproc"]["progress"]
        self.assertEqual(prog["2026-01"]["phase"], "reconciled")
        self.assertEqual(prog["2026-02"]["phase"], "archived")
        self.assertNotIn("2026-03", prog)
        self.assertEqual(cat["archive_tasks"]["restart-inproc"]["status"], "running")

        # Simulate restart: brand-new handle (runs journal recovery on open).
        db2 = Database.open(self.root)
        self.assertEqual(db2.recovered_txids, [])  # every batch committed & installed
        report = resume_archive(db2, "restart-inproc")
        self.assertEqual(report.status, "completed")

        cat2 = db2.current_catalog()
        task = cat2["archive_tasks"]["restart-inproc"]
        self.assertEqual(task["status"], "completed")
        for pid in PIDS:
            self.assertEqual(task["progress"][pid]["phase"], "reconciled", pid)

        summary = invariant_summary(db2)
        self.assertEqual(summary["events"], 200)
        self.assertEqual(summary["comments"], 40)
        self.assertEqual(summary["bad"], [])
        self.assertEqual(summary["unresolved"], [])

        # No row duplication: physical live records reduce to exactly 200 rows
        # and every archived partition has the expected split counts.
        snap = db2.snapshot()
        for pid in PIDS:
            self.assertEqual(len(snap.scan("events", partition=pid)), 50)

        # Resuming a completed task is a no-op (no new commit version).
        version_before = db2.current_catalog()["version"]
        again = resume_archive(db2, "restart-inproc")
        self.assertEqual(again.status, "completed")
        self.assertEqual(db2.current_catalog()["version"], version_before)

    def test_restart_after_commit_marker_window_via_archive_txn(self):
        """A crash injected inside the commit window of an archive batch is
        recovered by the reopened handle; resuming then finishes the task."""
        # First run the task-creation + first partition with a fault that
        # crashes on the commit marker of the FIRST archive batch (txid of the
        # 2026-01 archive). We trigger by faulting every commit-marker call
        # once, but only after the task exists: simpler to fault on a specific
        # txid discovered from the catalog after setup.
        cat0 = self.db.current_catalog()
        # Setup commits: create db (v0), 2 DDL txns (events, comments),
        # insert_many events (1), insert_many comments (1) => version 4.
        self.assertEqual(cat0["version"], 4)

        db = self.db
        fired = {"n": 0}

        def fault(txid):
            fired["n"] += 1
            raise SimulatedCrash(f"commit-marker crash at txid {txid}")

        db.faults["after_commit_marker"] = fault
        with self.assertRaises(SimulatedCrash):
            archive(db, self.cfg)
        db.faults.clear()

        # The crashed transaction is the task-creation commit (txid 5) or the
        # first archive batch? Task creation is the first _commit inside
        # archive(); the fault fires there. Marker is durable -> recovery
        # installs the task catalog image.
        db2 = Database.open(self.root)
        self.assertEqual(db2.recovered_txids, [5])
        task = db2.current_catalog()["archive_tasks"].get("restart-inproc")
        self.assertIsNotNone(task)
        self.assertEqual(task["status"], "running")

        report = resume_archive(db2, "restart-inproc")
        self.assertEqual(report.status, "completed")
        summary = invariant_summary(db2)
        self.assertEqual(summary["events"], 200)
        self.assertEqual(summary["bad"], [])
        self.assertEqual(summary["unresolved"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
