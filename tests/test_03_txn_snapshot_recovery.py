"""Transaction commit connectivity, snapshot isolation and journal recovery."""

import tempfile
import unittest
from pathlib import Path

from pfdb import Database, SimulatedCrash
from pfdb.store import read_json


def fresh_db():
    tmp = tempfile.mkdtemp(prefix="pfdb-txn-")
    root = Path(tmp) / "db"
    db = Database.create(root)
    db.create_table(
        "t", [{"name": "id", "type": "int"}, {"name": "v", "type": "text"}],
        primary_key="id",
    )
    return db, root


class TestTransactionCommit(unittest.TestCase):
    def test_explicit_txn_commits_once(self):
        db, _ = fresh_db()
        with db.transaction() as txn:
            txn.insert("t", {"id": 1, "v": "a"})
            txn.insert("t", {"id": 2, "v": "b"})
        self.assertEqual(txn.txid, 2)  # DDL = 1, txn = 2
        self.assertEqual(db.snapshot().count("t"), 2)

    def test_autocommit_each_statement_is_own_txn(self):
        db, _ = fresh_db()
        tx1 = db.insert("t", {"id": 1, "v": "a"})
        tx2 = db.insert("t", {"id": 2, "v": "b"})
        self.assertEqual(tx2 - tx1, 1)
        self.assertEqual(db.current_catalog()["version"], 3)  # DDL + 2 inserts

    def test_snapshot_isolation(self):
        db, _ = fresh_db()
        db.insert("t", {"id": 1, "v": "before"})
        snap = db.snapshot()  # pinned at version 2 (DDL=1, insert=2)
        self.assertEqual(snap.count("t"), 1)
        db.insert("t", {"id": 2, "v": "after"})
        # The old snapshot is unaffected by the later commit.
        self.assertEqual(snap.count("t"), 1)
        self.assertIsNone(snap.get("t", 2))
        # A fresh snapshot sees both.
        self.assertEqual(db.snapshot().count("t"), 2)
        # The pinned catalog image is preserved on disk and reloadable.
        hist = db.root / "catalogs" / f"catalog-{snap.version:010d}.json"
        self.assertTrue(hist.exists())
        old_cat = read_json(hist)
        from pfdb import Snapshot
        old_snap = Snapshot(db.root, old_cat)
        self.assertEqual(old_snap.count("t"), 1)

    def test_commit_marker_crash_is_recovered_on_reopen(self):
        db, root = fresh_db()
        db.faults["after_commit_marker"] = lambda txid: (_ for _ in ()).throw(
            SimulatedCrash("kill right after commit marker")
        )
        with self.assertRaises(SimulatedCrash):
            db.insert("t", {"id": 1, "v": "durable-committed"})

        # The commit marker was fsynced; a brand-new handle recovers the txn.
        # fresh_db only committed the DDL (txid 1), so the crashed insert is
        # txid 2 and recovery replays exactly that journal image.
        db2 = Database.open(root)
        self.assertEqual(db2.recovered_txids, [2])
        self.assertEqual(db2.current_catalog()["version"], 2)
        self.assertEqual(db2.snapshot().get("t", 1)["v"], "durable-committed")

    def test_pre_commit_crash_leaves_nothing(self):
        db, root = fresh_db()
        db.faults["after_journal"] = lambda txid: (_ for _ in ()).throw(
            SimulatedCrash("kill before commit marker")
        )
        with self.assertRaises(SimulatedCrash):
            db.insert("t", {"id": 1, "v": "aborted"})

        db2 = Database.open(root)
        self.assertEqual(db2.recovered_txids, [])
        self.assertEqual(db2.current_catalog()["version"], 1)
        self.assertEqual(db2.snapshot().count("t"), 0)
        # Txid 2 is reused by the next successful transaction.
        txid = db2.insert("t", {"id": 1, "v": "retry"})
        self.assertEqual(txid, 2)
        self.assertEqual(db2.snapshot().get("t", 1)["v"], "retry")

    def test_crash_after_catalog_install_is_consistent(self):
        db, root = fresh_db()
        db.faults["after_catalog_install"] = lambda txid: (_ for _ in ()).throw(
            SimulatedCrash("kill after publish")
        )
        with self.assertRaises(SimulatedCrash):
            db.insert("t", {"id": 1, "v": "published"})
        # Disk catalog is already at the new version; reopen is a clean no-op.
        db2 = Database.open(root)
        self.assertEqual(db2.recovered_txids, [])
        self.assertEqual(db2.snapshot().get("t", 1)["v"], "published")


if __name__ == "__main__":
    unittest.main(verbosity=2)
